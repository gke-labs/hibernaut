// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const gangStoreRetryAfterMS = 250

func (c *Controller) handleGangAgentAction(
	ctx context.Context,
	action string,
	verifiedNode string,
	body []byte,
	writeErrorResp func(code int, resp any, errMsg string, leaderForwarded bool),
) {
	c.handleGangAgentActionTyped(ctx, action, verifiedNode, body, func(code int, resp any, _ error, errMsg string, leaderForwarded bool) {
		writeErrorResp(code, resp, errMsg, leaderForwarded)
	})
}

func (c *Controller) handleGangAgentActionTyped(
	ctx context.Context,
	action string,
	verifiedNode string,
	body []byte,
	writeTypedResp func(code int, resp any, denyErr error, errMsg string, leaderForwarded bool),
) {
	writeErrorResp := func(code int, resp any, errMsg string, leaderForwarded bool) {
		var denyErr error
		if code == http.StatusForbidden {
			denyErr = newAgentActionDenial(agentActionDenyPolicy, "%s", errMsg)
		}
		writeTypedResp(code, resp, denyErr, errMsg, leaderForwarded)
	}
	writeForbidden := func(reason, respMsg, logMsg string) {
		writeTypedResp(http.StatusForbidden, gang.RPCResponse{Error: respMsg}, newAgentActionDenial(reason, "%s", respMsg), logMsg, false)
	}
	g, degradedReason, _ := c.currentGangState()
	if g == nil || !g.enabled {
		if degradedReason != "" {
			writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{
				Error:        "multi-node coordination is temporarily degraded",
				RetryAfterMs: gangStoreRetryAfterMS,
			}, "multi-node degraded: "+degradedReason, false)
			return
		}
		writeForbidden(agentActionDenyPolicy, "forbidden: multi-node coordination is disabled", "multi-node disabled")
		return
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "kubernetes client unavailable", RetryAfterMs: gangStoreRetryAfterMS}, "kube client unavailable", false)
		return
	}

	var (
		podNS          string
		podName        string
		expectedPodUID string
		ref            gang.ActionRef
		cutReq         gang.CutRequest
		repReq         gang.ReportRequest
		isCut          bool
	)
	switch action {
	case internalauth.ActionGangCutRequest:
		if err := json.Unmarshal(body, &cutReq); err != nil {
			writeErrorResp(http.StatusBadRequest, gang.RPCResponse{Error: "malformed gang-cut-request payload"}, err.Error(), false)
			return
		}
		podNS, podName, expectedPodUID, ref = cutReq.PodNamespace, cutReq.PodName, cutReq.ExpectedPodUID, cutReq.Gang
		isCut = true
	case internalauth.ActionGangReport:
		if err := json.Unmarshal(body, &repReq); err != nil {
			writeErrorResp(http.StatusBadRequest, gang.RPCResponse{Error: "malformed gang-report payload"}, err.Error(), false)
			return
		}
		podNS, podName, expectedPodUID, ref = repReq.PodNamespace, repReq.PodName, repReq.ExpectedPodUID, repReq.Gang
	default:
		writeErrorResp(http.StatusBadRequest, gang.RPCResponse{Error: "unknown gang action"}, "unknown gang action", false)
		return
	}

	podNS = strings.TrimSpace(podNS)
	podName = strings.TrimSpace(podName)
	expectedPodUID = strings.TrimSpace(expectedPodUID)
	ref.ID = strings.TrimSpace(ref.ID)
	if podNS == "" || podName == "" || expectedPodUID == "" || ref.ID == "" || ref.Index < 0 {
		writeForbidden(agentActionDenyInvalidReq, "forbidden: incomplete gang identity fields", "incomplete gang identity")
		return
	}

	livePod, err := kubeClient.CoreV1().Pods(podNS).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			writeForbidden(agentActionDenyPolicy, "forbidden: pod not found", err.Error())
			return
		}
		writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to read pod", RetryAfterMs: gangStoreRetryAfterMS}, err.Error(), false)
		return
	}
	if strings.TrimSpace(livePod.Spec.NodeName) != verifiedNode {
		msg := fmt.Sprintf("forbidden: pod %s/%s scheduled on %q, not caller node %q", podNS, podName, livePod.Spec.NodeName, verifiedNode)
		writeForbidden(agentActionDenyNodeScope, msg, msg)
		return
	}
	if string(livePod.UID) != expectedPodUID {
		msg := fmt.Sprintf("forbidden: pod %s/%s UID mismatch", podNS, podName)
		writeForbidden(agentActionDenyInvalidReq, msg, msg)
		return
	}
	if livePod.Annotations == nil || livePod.Annotations["hibernaut.gke.io/injected"] != "true" || livePod.Annotations["hibernaut.gke.io/bypassed"] == "true" {
		msg := fmt.Sprintf("forbidden: pod %s/%s is not injected by Hibernaut", podNS, podName)
		writeForbidden(agentActionDenyPolicy, msg, msg)
		return
	}
	if strings.TrimSpace(livePod.Annotations[gang.AnnGangID]) != ref.ID {
		msg := fmt.Sprintf("forbidden: pod %s/%s gang-id mismatch", podNS, podName)
		writeForbidden(agentActionDenyInvalidReq, msg, msg)
		return
	}
	annIdx, idxErr := strconv.Atoi(strings.TrimSpace(livePod.Annotations[gang.AnnGangIndex]))
	if idxErr != nil || annIdx != ref.Index {
		msg := fmt.Sprintf("forbidden: pod %s/%s gang-index mismatch", podNS, podName)
		writeForbidden(agentActionDenyInvalidReq, msg, msg)
		return
	}

	disowned := isPodDisowned(livePod) || strings.EqualFold(strings.TrimSpace(livePod.Annotations[workload.AnnotationDisownedOnPreemption]), "true")
	rootDeleted := false
	var spec *gang.Spec
	if disowned {
		if isCut || (repReq.State != gang.MemberCommitted && repReq.State != gang.MemberFailed) {
			msg := fmt.Sprintf("forbidden: disowned pod %s/%s may only report committed or failed", podNS, podName)
			writeForbidden(agentActionDenyFenced, msg, msg)
			return
		}
	} else {
		var decline *gang.Decline
		spec, decline, err = g.registry.Resolve(ctx, controllerGangReader{c: c, useGangClient: true}, livePod)
		if (err != nil || decline != nil) && isRootDeletedAllowedRPC(isCut, repReq.State) && (err == nil || apierrors.IsNotFound(err)) {
			recovered, rootDead, rErr := c.resolveDetachedLWSWorkerSpec(ctx, livePod, verifiedNode, expectedPodUID, ref)
			if rErr != nil {
				writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify LeaderWorkerSet owner", RetryAfterMs: gangStoreRetryAfterMS}, rErr.Error(), false)
				return
			}
			if recovered == nil && !rootDead && c.multiNodeRayActive() {
				recovered, rootDead, rErr = c.resolveDetachedRayPodSpec(ctx, livePod, verifiedNode, expectedPodUID, ref)
				if rErr != nil {
					writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify Ray owner", RetryAfterMs: gangStoreRetryAfterMS}, rErr.Error(), false)
					return
				}
			}
			if recovered != nil {
				spec = recovered
				decline = nil
				err = nil
			} else if livePod.DeletionTimestamp != nil && (rootDead || (err != nil && apierrors.IsNotFound(err))) {
				rootDeleted = true
			}
		}
		if !rootDeleted {
			if err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{
					Error:        "failed to resolve gang owner chain",
					RetryAfterMs: gangStoreRetryAfterMS,
				}, err.Error(), false)
				return
			}
			if err != nil || decline != nil || spec == nil {
				msg := fmt.Sprintf("forbidden: pod %s/%s failed owner-chain gang resolution", podNS, podName)
				writeForbidden(agentActionDenyPolicy, msg, msg)
				return
			}
			if string(spec.ID) != ref.ID || spec.Index != ref.Index {
				msg := fmt.Sprintf("forbidden: pod %s/%s owner-chain gang identity differs from request", podNS, podName)
				writeForbidden(agentActionDenyPolicy, msg, msg)
				return
			}
			if maxSize := gang.MaxMembersForCIDR(g.vipCIDR); spec.Size > maxSize {
				msg := fmt.Sprintf("forbidden: gang size %d exceeds maximum supported capacity %d", spec.Size, maxSize)
				writeForbidden(agentActionDenyPolicy, msg, msg)
				return
			}
		}
	}
	detachedTerminal := disowned || rootDeleted

	// Never trust any IP from the request body; read strictly from live Pod.Status.PodIPs
	// (falling back to Pod.Status.PodIP) so IPv6-primary dual-stack Pods select their IPv4
	// address, validated against all Node PodCIDRs.
	verifiedPodIP := ""
	var verifiedPodIPv6 []string
	if !isCut && (repReq.State == gang.MemberReady || repReq.State == gang.MemberRestored) {
		podIPv4, hasIPv4 := gang.SelectPodIPv4(livePod)
		if !hasIPv4 {
			msg := fmt.Sprintf("forbidden: pod %s/%s has no assigned IPv4 PodIP", podNS, podName)
			writeForbidden(agentActionDenyInvalidReq, msg, msg)
			return
		}
		rawIP := podIPv4.String()
		podIPv6s := gang.PodIPv6Addrs(livePod)
		nodeObj := c.getCachedNodeReadOnly(verifiedNode)
		cidrs := nodePodCIDRs(nodeObj)
		needLiveNode := nodeObj == nil || !gang.IPInCIDRs(rawIP, cidrs)
		if !needLiveNode && len(podIPv6s) > 0 {
			for _, ip6 := range podIPv6s {
				if !gang.IPv6InCIDRs(ip6.String(), cidrs) {
					needLiveNode = true
					break
				}
			}
		}
		if needLiveNode {
			var nErr error
			nodeObj, nErr = kubeClient.CoreV1().Nodes().Get(ctx, verifiedNode, metav1.GetOptions{})
			if nErr != nil {
				writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to read caller node", RetryAfterMs: gangStoreRetryAfterMS}, nErr.Error(), false)
				return
			}
			cidrs = nodePodCIDRs(nodeObj)
		}
		if !gang.IPInCIDRs(rawIP, cidrs) {
			msg := fmt.Sprintf("forbidden: pod %s/%s IP %q outside node %s PodCIDRs", podNS, podName, rawIP, verifiedNode)
			writeForbidden(agentActionDenyNodeScope, msg, msg)
			return
		}
		verifiedPodIP = rawIP
		for _, ip6 := range podIPv6s {
			s := ip6.String()
			if gang.IPv6InCIDRs(s, cidrs) {
				verifiedPodIPv6 = append(verifiedPodIPv6, s)
			}
		}
	}

	// For committed reports, cross-check snapshotId against the member's own Hibernaut CR status.
	verifiedBucket := ""
	if !isCut && repReq.State == gang.MemberCommitted {
		snapID := strings.TrimSpace(repReq.SnapshotID)
		if snapID == "" {
			msg := "forbidden: committed report missing snapshotId"
			writeForbidden(agentActionDenyInvalidReq, msg, msg)
			return
		}
		bkt, ok, vErr := c.verifyMemberCommittedSnapshot(ctx, livePod, snapID, rootDeleted)
		if vErr != nil {
			writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify member Hibernaut status", RetryAfterMs: gangStoreRetryAfterMS}, vErr.Error(), false)
			return
		}
		if !ok {
			msg := fmt.Sprintf("forbidden: snapshotId %q does not match member Hibernaut status.lastSnapshotID", snapID)
			writeForbidden(agentActionDenySnapshotScope, msg, msg)
			return
		}
		verifiedBucket = bkt
	}

	if !isCut && repReq.Counters.Max > repReq.Counters.Min && repReq.Counters.Max-repReq.Counters.Min > gang.MaxCounterSpread && repReq.State != gang.MemberHeld {
		msg := fmt.Sprintf("forbidden: counter spread %d exceeds limit %d", repReq.Counters.Max-repReq.Counters.Min, gang.MaxCounterSpread)
		writeForbidden(agentActionDenyInvalidReq, msg, msg)
		return
	}

	cutReq.Reason = gang.TruncateText(cutReq.Reason, gang.MaxDetailBytes)
	repReq.Detail = gang.TruncateText(repReq.Detail, gang.MaxDetailBytes)

	var cutClass gangCutClassification
	if isCut {
		var (
			rs    gang.RootState
			rsErr error
		)
		if !rootDeleted && spec != nil {
			rs, rsErr = c.resolveGangRootStateForRecord(ctx, spec, c.getCachedGangRecord(spec.ID))
		}
		cutNode := c.getCachedNodeReadOnly(verifiedNode)
		if cutNode == nil {
			if fetched, nErr := kubeClient.CoreV1().Nodes().Get(ctx, verifiedNode, metav1.GetOptions{}); nErr == nil {
				cutNode = fetched
			}
		}
		cutClass = classifyControllerGangCut(livePod, cutNode, spec, ref.Index, rootDeleted, rs, rsErr, cutReq.Reason, c.now())
	}

	hasGPU := workload.PodRequestsGPUs(livePod)
	gpuCount := workload.PodGPUCount(livePod)
	hibernautName := ""
	logicalKey := ""
	if spec != nil {
		hibernautName, _ = gangMemberIdentity(spec, ref.Index)
		logicalKey = c.gangMemberLogicalKey(spec, ref.Index)
	}
	podRestoreSnap := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(livePod.Annotations[annRestoreFrom]), pendingRestorePrefix))

	verifiedDeadUID := ""
	checkedSuspendedUID := ""
	verifiedSuspendedReplaceUID := ""
	restoreSnapVerified := false
	restoreSnapBucket := ""
	probeSuspendedRebind := func(ns, podName, podUID string) bool {
		checkedSuspendedUID = podUID
		if livePod.DeletionTimestamp != nil {
			return true
		}
		slotStatus, _, dErr := c.isRecordedGangMemberDead(ctx, ns, podName, podUID)
		if dErr != nil {
			writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify recorded gang member pod", RetryAfterMs: gangStoreRetryAfterMS}, dErr.Error(), false)
			return false
		}
		if slotStatus == gangSlotDead || slotStatus == gangSlotTerminatingActive {
			verifiedSuspendedReplaceUID = podUID
		}
		return true
	}
	if !detachedTerminal && !isCut {
		if repReq.State == gang.MemberReady {
			curSnap, gErr := c.getGangRecord(ctx, types.UID(ref.ID))
			if gErr != nil {
				writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to read gang record", RetryAfterMs: gangStoreRetryAfterMS}, gErr.Error(), false)
				return
			}
			if curSnap != nil && ref.Index >= 0 && ref.Index < curSnap.Size {
				cm := curSnap.Members[ref.Index]
				if cm != nil && cm.PodUID != "" && cm.PodUID != expectedPodUID && (curSnap.Phase == gang.PhaseForming || curSnap.Phase == gang.PhaseRunning) {
					slotStatus, _, dErr := c.isRecordedGangMemberDead(ctx, cmp.Or(cm.Namespace, curSnap.Namespace), cm.PodName, cm.PodUID)
					if dErr != nil {
						writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify recorded gang member pod", RetryAfterMs: gangStoreRetryAfterMS}, dErr.Error(), false)
						return
					}
					if slotStatus == gangSlotDead {
						verifiedDeadUID = cm.PodUID
					}
				}
			}
		}
		if (repReq.State == gang.MemberStaged || repReq.State == gang.MemberRestored || repReq.State == gang.MemberFailed) && podRestoreSnap != "" {
			alreadyRecorded := false
			cachedRec := c.getCachedGangRecordReadOnly(types.UID(ref.ID))
			if cachedRec != nil && cachedRec.Gen == ref.Gen && ref.Index >= 0 && ref.Index < cachedRec.Size {
				if cm := cachedRec.Members[ref.Index]; cm != nil && cm.SnapshotGen == cachedRec.Gen && cm.SnapshotID == podRestoreSnap {
					alreadyRecorded = true
					restoreSnapBucket = cm.SnapshotBucket
					restoreSnapVerified = true
				}
			}
			if (repReq.State == gang.MemberStaged || repReq.State == gang.MemberRestored) &&
				gang.IsPreOpenRestoringPhase(cachedRec) && ref.Index >= 0 && ref.Index < cachedRec.Size {
				if cm := cachedRec.Members[ref.Index]; cm != nil && cm.PodUID != "" && cm.PodUID != expectedPodUID &&
					gang.IsActiveRestoringMemberState(cm.State) {
					if !probeSuspendedRebind(cmp.Or(cm.Namespace, cachedRec.Namespace), cm.PodName, cm.PodUID) {
						return
					}
				}
			}
			if !alreadyRecorded {
				bkt, ok, vErr := c.verifyMemberRestoreSnapshot(ctx, livePod, podRestoreSnap)
				if vErr != nil {
					writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "failed to verify member restore snapshot", RetryAfterMs: gangStoreRetryAfterMS}, vErr.Error(), false)
					return
				}
				restoreSnapBucket = bkt
				restoreSnapVerified = ok
			}
		}
	}
	now := c.now()
	var (
		cutDeadlineUnix int64
		cutTimeout      time.Duration
		cutSaveEst      time.Duration
		cutAlignTimeout time.Duration
	)
	if isCut {
		isSpot := cutClass.isSpot
		var podGraceSec, podDeadlineUnix int64
		if livePod.DeletionGracePeriodSeconds != nil && *livePod.DeletionGracePeriodSeconds > 0 {
			podGraceSec = *livePod.DeletionGracePeriodSeconds
		} else if livePod.Spec.TerminationGracePeriodSeconds != nil && *livePod.Spec.TerminationGracePeriodSeconds > 0 {
			podGraceSec = *livePod.Spec.TerminationGracePeriodSeconds
		}
		if livePod.DeletionTimestamp != nil {
			podDeadlineUnix = livePod.DeletionTimestamp.Add(-gang.CutGraceMargin).Unix()
		}
		cutSaveEst = gang.DefaultSaveEstimate(hasGPU)
		if cutReq.SaveEstSec > 0 {
			cutSaveEst = gang.ClampSecondsToDuration(cutReq.SaveEstSec)
		}
		cutDeadlineUnix = gang.ComputeCutDeadline(now, isSpot, podGraceSec, podDeadlineUnix, cutReq.DeadlineUnix)
		timeLeft := time.Unix(cutDeadlineUnix, 0).Sub(now)
		cutTimeout = max(time.Duration(0), timeLeft)
		cutAlignTimeout = gang.ComputeAlignBudget(timeLeft, cutSaveEst)
	}

	var (
		httpCode              = http.StatusOK
		denyReason            = agentActionDenyPolicy
		errMsg                string
		transRes              gang.TransitionResult
		finalRec              *gang.Record
		reportAdoptedCommit   bool
		reportAdoptedGen      uint64
		reportAdoptedSnap     string
		cutMetricMode         string
		cutPolicyClass        string
		cutPolicyReason       string
		cutForcedM2           bool
		becameNCCLUnprotected bool
		becameNCCLUnalignable bool
		needSuspendedProbe    bool
		probeNS               string
		probePodName          string
		probePodUID           string
		rec                   *gang.Record
		changed               bool
		storeErr              error
	)
	for rebindAttempt := 0; rebindAttempt < 2; rebindAttempt++ {
		rec, changed, storeErr = c.mutateGangRecordBatchReadOnly(ctx, types.UID(ref.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
			httpCode = http.StatusOK
			denyReason = agentActionDenyPolicy
			errMsg = ""
			transRes = gang.TransitionResult{}
			reportAdoptedCommit = false
			reportAdoptedGen = 0
			reportAdoptedSnap = ""
			cutMetricMode = ""
			cutPolicyClass = ""
			cutPolicyReason = ""
			cutForcedM2 = false
			becameNCCLUnprotected = false
			becameNCCLUnalignable = false
			needSuspendedProbe = false
			probeNS = ""
			probePodName = ""
			probePodUID = ""
			if cur == nil {
				httpCode = http.StatusForbidden
				denyReason = agentActionDenyPolicy
				errMsg = fmt.Sprintf("forbidden: gang record %s not found", ref.ID)
				return nil, false, nil
			}
			if ref.Index < 0 || ref.Index >= cur.Size {
				httpCode = http.StatusForbidden
				denyReason = agentActionDenyInvalidReq
				errMsg = fmt.Sprintf("forbidden: gang index %d out of range", ref.Index)
				return cur, false, nil
			}
			member := cur.Members[ref.Index]
			replaceDeadSlot := false
			if disowned {
				if ref.Gen != cur.Gen {
					httpCode = http.StatusConflict
					errMsg = "stale generation"
					return cur, false, nil
				}
				reqSnapID := strings.TrimSpace(repReq.SnapshotID)
				if !isCut &&
					repReq.State == gang.MemberCommitted &&
					(cur.Phase == gang.PhaseHoldM1 || cur.Phase == gang.PhaseSuspended) &&
					member != nil &&
					member.PodUID == expectedPodUID &&
					member.State == gang.MemberCommitted &&
					(member.SnapshotID == "" || reqSnapID == member.SnapshotID) {
					transRes = gang.TransitionResult{Accepted: true}
					return cur, false, nil
				}
				if (cur.Phase != gang.PhaseCutting && cur.Phase != gang.PhaseEscalating) || member == nil || member.PodUID != expectedPodUID {
					httpCode = http.StatusForbidden
					denyReason = agentActionDenyFenced
					errMsg = "forbidden: disowned pod not bound to active cutting or escalating generation"
					return cur, false, nil
				}
			} else if rootDeleted {
				if !cur.CrossCluster {
					httpCode = http.StatusForbidden
					denyReason = agentActionDenyPolicy
					errMsg = "forbidden: root-deleted pod RPC allowed only for cross-cluster gangs"
					return cur, false, nil
				}
				if ref.Gen != cur.Gen {
					httpCode = http.StatusConflict
					errMsg = "stale generation"
					return cur, false, nil
				}
				activePhase := cur.Phase == gang.PhaseRunning || cur.Phase == gang.PhaseQuiescing || cur.Phase == gang.PhaseCutting || cur.Phase == gang.PhaseEscalating || gang.IsHoldM1Active(cur, now)
				if !activePhase || member == nil || member.PodUID != expectedPodUID || (member.NodeName != "" && member.NodeName != verifiedNode) {
					httpCode = http.StatusForbidden
					if activePhase && member != nil && member.PodUID == expectedPodUID && member.NodeName != "" && member.NodeName != verifiedNode {
						denyReason = agentActionDenyNodeScope
					} else {
						denyReason = agentActionDenyFenced
					}
					errMsg = "forbidden: terminating root-deleted pod not bound to active cross-cluster gang member"
					return cur, false, nil
				}
			} else {
				if verifiedDeadUID != "" && member != nil && member.PodUID == verifiedDeadUID && !isCut && repReq.State == gang.MemberReady && (cur.Phase == gang.PhaseForming || cur.Phase == gang.PhaseRunning) {
					replaceDeadSlot = true
				} else if authErr := authorizeMemberPodUID(cur, member, expectedPodUID, podRestoreSnap, restoreSnapVerified, isCut, repReq.State); authErr != "" {
					httpCode = http.StatusForbidden
					denyReason = agentActionDenyFenced
					errMsg = authErr
					return cur, false, nil
				} else if !isCut && (repReq.State == gang.MemberStaged || repReq.State == gang.MemberRestored) &&
					gang.IsPreOpenRestoringPhase(cur) && member != nil && member.PodUID != "" && member.PodUID != expectedPodUID &&
					gang.IsActiveRestoringMemberState(member.State) {
					if livePod.DeletionTimestamp != nil {
						httpCode = http.StatusForbidden
						denyReason = agentActionDenyFenced
						errMsg = "forbidden: terminating caller pod cannot rebind active restoring gang member"
						return cur, false, nil
					}
					if verifiedSuspendedReplaceUID == member.PodUID {
						replaceDeadSlot = true
					} else if checkedSuspendedUID != member.PodUID && rebindAttempt == 0 {
						needSuspendedProbe = true
						probeNS = cmp.Or(member.Namespace, cur.Namespace)
						probePodName = member.PodName
						probePodUID = member.PodUID
						return cur, false, nil
					} else {
						httpCode = http.StatusForbidden
						denyReason = agentActionDenyFenced
						errMsg = "forbidden: caller pod UID does not match active gang member"
						return cur, false, nil
					}
				}
			}

			var ev gang.Event
			prevPhase := cur.Phase
			prevCutMode := cur.CutMode
			if isCut {
				forcedM2 := cutClass.forcedM2 || !cur.SurvivorHold ||
					cur.RootKind == workload.KindRayCluster || cur.RootKind == workload.KindRayJob ||
					(cur.RootKind == workload.KindLWS && ref.Index == 0)
				cutForcedM2 = forcedM2
				evForce := forcedM2
				var (
					evPolicyMode  string
					evHoldTimeout time.Duration
					evBindTimeout time.Duration
				)
				if cur.Phase == gang.PhaseRunning || cur.Phase == gang.PhaseQuiescing {
					dec := resolveCutHoldDecision(g.holdPolicy, cur, livePod, spec, ref.Index, hasGPU, gpuCount, cutClass.isSpot, forcedM2)
					evForce = dec.ForceFullGang
					evPolicyMode = dec.Mode
					evHoldTimeout = dec.HoldTimeout
					evBindTimeout = dec.BindTimeout
					cutPolicyClass = dec.Class
					cutPolicyReason = dec.PolicyReason
				}
				ev = gang.Event{
					Kind:            gang.EventCutRequest,
					Index:           ref.Index,
					PodUID:          expectedPodUID,
					HasGPU:          hasGPU,
					GPUCount:        gpuCount,
					Gen:             ref.Gen,
					Reason:          cutClass.reason,
					ForceFullGang:   evForce,
					PolicyMode:      evPolicyMode,
					HoldTimeout:     evHoldTimeout,
					BindTimeout:     evBindTimeout,
					CutTimeout:      cutTimeout,
					CutDeadlineUnix: cutDeadlineUnix,
					SaveEstimate:    cutSaveEst,
					AlignTimeout:    cutAlignTimeout,
				}
			} else {
				evSnapID := strings.TrimSpace(repReq.SnapshotID)
				evSnapBucket := verifiedBucket
				if repReq.State == gang.MemberRestored || repReq.State == gang.MemberStaged {
					if podRestoreSnap == "" {
						httpCode = http.StatusForbidden
						denyReason = agentActionDenySnapshotScope
						errMsg = "forbidden: restore report requires pod restore-from snapshot annotation"
						return cur, false, nil
					}
					if evSnapID != "" && evSnapID != podRestoreSnap {
						httpCode = http.StatusForbidden
						denyReason = agentActionDenySnapshotScope
						errMsg = "forbidden: reported snapshotId does not match pod restore-from snapshot"
						return cur, false, nil
					}
					hasGenSnap := member != nil && member.SnapshotGen == cur.Gen && strings.TrimSpace(member.SnapshotID) != ""
					if hasGenSnap && podRestoreSnap != member.SnapshotID {
						httpCode = http.StatusForbidden
						denyReason = agentActionDenySnapshotScope
						errMsg = "forbidden: pod restore-from snapshot does not match recorded gang member snapshot"
						return cur, false, nil
					}
					evSnapID = ""
					evSnapBucket = ""
					if !hasGenSnap {
						if !restoreSnapVerified || (member != nil && member.PriorSnapshotID != "" && podRestoreSnap == member.PriorSnapshotID) {
							httpCode = http.StatusForbidden
							denyReason = agentActionDenySnapshotScope
							errMsg = "forbidden: member restore snapshot is not verified for current generation"
							return cur, false, nil
						}
						evSnapID = podRestoreSnap
						evSnapBucket = restoreSnapBucket
					}
				}
				var evNCCLUnprotected *bool
				var evNCCLUnalignable bool
				if repReq.State == gang.MemberReady && repReq.NCCLUnprotected != nil && (!*repReq.NCCLUnprotected || hasGPU) {
					v := *repReq.NCCLUnprotected
					evNCCLUnprotected = &v
					evNCCLUnalignable = v && hasGPU && repReq.NCCLUnalignable
				}
				ev = gang.Event{
					Kind:                 gang.EventReport,
					Index:                ref.Index,
					PodUID:               expectedPodUID,
					PodName:              livePod.Name,
					Namespace:            livePod.Namespace,
					NodeName:             verifiedNode,
					PodIP:                verifiedPodIP,
					PodIPv6:              verifiedPodIPv6,
					HibernautName:        hibernautName,
					LogicalKey:           logicalKey,
					HasGPU:               hasGPU,
					GPUCount:             gpuCount,
					Gen:                  ref.Gen,
					Rev:                  ref.Rev,
					ClaimEpoch:           repReq.ClaimEpoch,
					State:                repReq.State,
					SnapshotID:           evSnapID,
					SnapshotBucket:       evSnapBucket,
					SnapshotStillValid:   repReq.SnapshotStillValid,
					WaitTimeout:          repReq.WaitTimeout,
					MidstreamBlocked:     repReq.MidstreamBlocked,
					NCCLUnprotected:      evNCCLUnprotected,
					NCCLUnalignable:      evNCCLUnalignable,
					ReplaceDeadSlot:      replaceDeadSlot,
					Detail:               repReq.Detail,
					Counters:             repReq.Counters,
					DeferSuspendedResume: true,
					RequireOpeningFence:  cur.RequiresOpeningFence(),
				}
			}

			ev.SuspendedRetention = c.effectiveGangUnclaimedTTL()
			var prevMemberState gang.MemberState
			var prevMemberHasGPU bool
			if member != nil {
				prevMemberState = member.State
				prevMemberHasGPU = member.HasGPU
			}
			prevNCCLUnprotected := cur.IsNCCLUnprotected()
			prevNCCLUnalignable := cur.IsNCCLUnalignable()
			prevManifestDigest := cur.ManifestSelectionDigest
			if cur.ManifestWritten && cur.ManifestSelectionDigest == "" {
				defaultBucket := ""
				if gcs := c.currentGCSClient(); gcs != nil {
					defaultBucket = gcs.Bucket
				}
				populateManifestSelectionDigest(cur, defaultBucket)
			}
			didChange, res := gang.AdvanceDeferredSync(cur, ev, now)
			if !didChange {
				cur.ManifestSelectionDigest = prevManifestDigest
				if member != nil {
					member.HasGPU = prevMemberHasGPU
				}
			}
			transRes = res
			if !isCut && repReq.State == gang.MemberReady && didChange {
				if !prevNCCLUnalignable && cur.IsNCCLUnalignable() {
					becameNCCLUnalignable = true
				} else if !prevNCCLUnprotected && cur.IsNCCLUnprotected() {
					becameNCCLUnprotected = true
				}
			}
			if !isCut && repReq.State == gang.MemberCommitted && didChange && prevMemberState != gang.MemberCommitted {
				reportAdoptedCommit = true
				reportAdoptedGen = ev.Gen
				reportAdoptedSnap = ev.SnapshotID
			}
			if isCut && didChange && res.Accepted && !res.Degraded &&
				(prevPhase == gang.PhaseRunning || (prevCutMode != gang.ModeFullGang && cur.CutMode == gang.ModeFullGang)) {
				cutMetricMode = cur.CutMode
			}
			if res.StaleGen {
				httpCode = http.StatusConflict
				errMsg = "stale generation"
				if didChange {
					return cur, false, errGangBatchRetryStrict
				}
				return cur, false, nil
			}
			if res.Degraded {
				httpCode = http.StatusOK
				errMsg = res.Reason
				return cur, didChange, nil
			}
			if !res.Accepted {
				httpCode = http.StatusConflict
				errMsg = res.Reason
				if didChange {
					return cur, false, errGangBatchRetryStrict
				}
				return cur, false, nil
			}
			return cur, didChange, nil
		})
		if storeErr == nil && needSuspendedProbe && rebindAttempt == 0 {
			if !probeSuspendedRebind(probeNS, probePodName, probePodUID) {
				return
			}
			continue
		}
		break
	}
	if storeErr != nil {
		writeErrorResp(http.StatusServiceUnavailable, gang.RPCResponse{Error: "gang state store error", RetryAfterMs: gangStoreRetryAfterMS}, storeErr.Error(), false)
		return
	}
	finalRec = rec
	finalRecSynced := changed
	if changed && finalRec != nil && spec != nil {
		if becameNCCLUnalignable {
			msg := cmp.Or(strings.TrimSpace(repReq.Detail),
				fmt.Sprintf("Gang %s member %d reported unalignable NCCL gate state; gang is marked unprotected until the unalignable process clears", finalRec.ID, ref.Index))
			c.emitGangEvent(ctx, nil, spec, gang.ReasonNCCLUnalignable, msg, false)
		} else if becameNCCLUnprotected {
			msg := cmp.Or(strings.TrimSpace(repReq.Detail),
				fmt.Sprintf("Gang %s member %d reported no intercepted NCCL calls after sustained busy GPU work; gang is marked unprotected until the first intercepted NCCL call", finalRec.ID, ref.Index))
			c.emitGangEvent(ctx, nil, spec, gang.ReasonNCCLNotIntercepted, msg, false)
		}
	}
	if changed && finalRec != nil && transRes.NeedsRosterValidation {
		vCtx, vCancel := context.WithTimeout(context.WithoutCancel(ctx), gangRosterValidationTimeout)
		advRec, advFanOut, vErr := c.validateAndAdvanceSuspendedRoster(vCtx, finalRec, "report")
		vCancel()
		if vErr != nil {
			c.log.Info("Deferred final suspended gang roster validation; tick loop will retry", "gang", finalRec.ID, "gen", finalRec.Gen, "error", vErr.Error())
		}
		if advRec != nil {
			finalRec = advRec
			finalRecSynced = false
		}
		if advFanOut {
			transRes.NeedsFanOut = true
		}
	}
	if transRes.NeedsOpenFence && isReadyForOpeningFence(finalRec) && finalRec.RequiresOpeningFence() {
		oCtx, oCancel := context.WithTimeout(context.WithoutCancel(ctx), gangManifestFlushTimeout)
		var (
			advRec *gang.Record
			oErr   error
		)
		if sErr := c.runGangStorageOpSync(oCtx, "openfence:"+finalRec.ID, func(opCtx context.Context) {
			target := finalRec
			if cached := c.getCachedGangRecord(types.UID(finalRec.ID)); cached != nil {
				if cached.Gen > finalRec.Gen {
					advRec = cached
					return
				}
				if cached.Gen == finalRec.Gen && cached.Rev > finalRec.Rev {
					target = cached
				}
			}
			if !isReadyForOpeningFence(target) || !target.RequiresOpeningFence() {
				advRec = target
				return
			}
			advRec, _, oErr = c.persistOpeningFenceAndAdvance(opCtx, target)
		}); sErr != nil {
			oErr = sErr
			if g := c.currentGang(); g != nil {
				g.setGangOpenFenceError(finalRec.ID, finalRec.Gen, sErr)
			}
		}
		oCancel()
		if oErr != nil {
			if errors.Is(oErr, errGangOpenFenceSuperseded) {
				c.log.Info("Skipped superseded gang opening fence attempt", "gang", finalRec.ID, "gen", finalRec.Gen, "reason", oErr.Error())
			} else {
				c.log.Error(oErr, "Halted gang resume open because opening fence CAS failed; tick loop will retry", "gang", finalRec.ID, "gen", finalRec.Gen)
			}
		}
		if advRec != nil {
			finalRec = advRec
			finalRecSynced = false
		}
	}

	var dirPtr *gang.Directive
	if finalRec != nil && ref.Index >= 0 && ref.Index < finalRec.Size {
		var (
			dir  gang.Directive
			dErr error
		)
		if finalRecSynced {
			dir, dErr = gang.DirectiveForSynced(finalRec, ref.Index)
		} else {
			dir, dErr = gang.DirectiveFor(finalRec, ref.Index)
		}
		if dErr == nil {
			dirPtr = &dir
		}
	}

	if transRes.RolledBack && changed && finalRec != nil {
		c.log.Info("Gang cut rolled back to Running",
			"gang", finalRec.ID,
			"gen", finalRec.Gen,
			"member", ref.Index,
			"reason", transRes.Reason,
			"ranks", repReq.Counters.Ranks,
			"min", repReq.Counters.Min,
			"max", repReq.Counters.Max,
			"flags", fmt.Sprintf("0x%x", repReq.Counters.Flags))
		c.emitGangEvent(ctx, livePod, spec, "GangCutRolledBack",
			fmt.Sprintf("Gang %s gen %d cut rolled back on member %d: %s (ranks=%d min=%d max=%d flags=0x%x)",
				finalRec.ID, finalRec.Gen, ref.Index, transRes.Reason,
				repReq.Counters.Ranks, repReq.Counters.Min, repReq.Counters.Max, repReq.Counters.Flags), false)
		if errMsg == "" {
			errMsg = transRes.Reason
		}
	}
	if transRes.SpreadWarning != "" && finalRec != nil {
		c.emitGangEvent(ctx, livePod, spec, "GangCounterSpreadHigh", transRes.SpreadWarning, false)
	}
	if !isCut && repReq.MidstreamBlocked && changed && finalRec != nil {
		c.emitGangEvent(ctx, livePod, spec, gang.ReasonMidstreamBlocked, transRes.Reason, false)
	}
	if transRes.Degraded && changed && finalRec != nil {
		c.emitGangEvent(ctx, livePod, spec, gang.ReasonDegraded,
			fmt.Sprintf("Gang %s exceeded %d cuts/hour and entered degraded mode until %d", finalRec.ID, gang.MaxCutsPerHour, finalRec.DegradedUntilUnix), false)
	}
	if changed && finalRec != nil {
		if cutMetricMode != "" {
			metrics.Default().RecordGangCut(cutClass.reason, cutMetricMode)
			c.log.Info("Gang cut policy applied",
				"gang", finalRec.ID,
				"gen", finalRec.Gen,
				"member", ref.Index,
				"cutReason", cutClass.reason,
				"agentReason", cutReq.Reason,
				"cutMode", cutMetricMode,
				"forcedFullGang", cutForcedM2,
				"isSpot", cutClass.isSpot,
				"policyClass", cutPolicyClass,
				"policyReason", cutPolicyReason,
				"holdTimeoutSec", int64(finalRec.EffectiveHoldTimeout()/time.Second),
				"bindTimeoutSec", finalRec.BindTimeoutSec)
		}
		if reportAdoptedCommit {
			c.logGangCommitAdopted("report", finalRec.ID, ref.Index, reportAdoptedGen, reportAdoptedSnap)
		}
		if transRes.NeedsFanOut {
			c.enqueueGangFanOut(finalRec)
		}
		if transRes.NeedsManifest || transRes.NeedsTomb {
			c.dispatchGangManifestSync(finalRec)
		}
	}

	if httpCode != http.StatusOK {
		if httpCode == http.StatusForbidden {
			writeForbidden(denyReason, errMsg, errMsg)
			return
		}
		resp := gang.RPCResponse{OK: false, Error: errMsg}
		if httpCode == http.StatusConflict {
			resp.Directive = dirPtr
		}
		writeErrorResp(httpCode, resp, errMsg, false)
		return
	}
	writeErrorResp(http.StatusOK, gang.RPCResponse{
		OK:        true,
		Error:     errMsg,
		Directive: dirPtr,
	}, "", false)
}

const (
	gangFlexStartMRDWindow               = 10 * time.Minute
	gangAnnGKEMachineTerminationDatetime = "node.gke.io/machine-termination-datetime"
)

type gangCutClassification struct {
	reason   string
	isSpot   bool
	forcedM2 bool
}

func hasSpotTerminationTaint(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for _, t := range node.Spec.Taints {
		if t.Key == "cloud.google.com/gke-spot-termination" {
			return true
		}
	}
	return false
}

func isSpotGangNode(node *corev1.Node) bool {
	if node == nil || node.Labels == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(node.Labels["cloud.google.com/gke-spot"]), "true") ||
		strings.EqualFold(strings.TrimSpace(node.Labels["cloud.google.com/gke-preemptible"]), "true") ||
		strings.EqualFold(strings.TrimSpace(node.Labels["cloud.google.com/gke-provisioning"]), "spot")
}

func isFlexStartGangNode(node *corev1.Node) bool {
	if node == nil || node.Labels == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(node.Labels["cloud.google.com/gke-flex-start"]), "true") ||
		strings.EqualFold(strings.TrimSpace(node.Labels["cloud.google.com/gke-provisioning"]), "flex-start")
}

func isExplicitNonSpotGangNode(node *corev1.Node) bool {
	if node == nil || isSpotGangNode(node) {
		return false
	}
	prov := strings.ToLower(strings.TrimSpace(node.Labels["cloud.google.com/gke-provisioning"]))
	return prov == "standard" || prov == "flex-start" || isFlexStartGangNode(node)
}

func isFlexStartMRDImminent(node *corev1.Node, now time.Time) bool {
	if !isFlexStartGangNode(node) || node.Annotations == nil {
		return false
	}
	raw := strings.TrimSpace(node.Annotations[gangAnnGKEMachineTerminationDatetime])
	if raw == "" {
		return false
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return false
	}
	return !ts.After(now.Add(gangFlexStartMRDWindow))
}

// podForcedFullGangReason inspects authoritative Pod status conditions, status reason,
// and eviction annotations for disruptions that unconditionally force full-gang mode.
func podForcedFullGangReason(pod *corev1.Pod) string {
	return podForcedFullGangReasonForRecordedLoss(pod, false)
}

// podForcedFullGangReasonForRecordedLoss behaves like podForcedFullGangReason, except
// when recordedSourceLoss is true (the Pod is positively tied to an already-recorded,
// committed source victim loss) node-cleanup conditions DeletionByPodGC and
// DeletionByTaintManager do not escalate a healthy survivor-hold cut to full-gang.
func podForcedFullGangReasonForRecordedLoss(pod *corev1.Pod, recordedSourceLoss bool) string {
	if pod == nil {
		return ""
	}
	statusReason := strings.TrimSpace(pod.Status.Reason)
	if strings.EqualFold(statusReason, "Preempted") {
		return gang.CutReasonSchedulerPreemption
	}
	hasEvictionAPI := strings.EqualFold(statusReason, "Evicted") ||
		(pod.Annotations != nil && strings.EqualFold(strings.TrimSpace(pod.Annotations["hibernaut.gke.io/evicted"]), "true"))
	hasKueueTerm := false
	hasUnknownDisruption := false
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if cond.Type == corev1.PodConditionType("TerminationTarget") {
			hasKueueTerm = true
			continue
		}
		if cond.Type != corev1.DisruptionTarget {
			continue
		}
		switch strings.TrimSpace(cond.Reason) {
		case "PreemptionByScheduler", "Preempted":
			return gang.CutReasonSchedulerPreemption
		case "EvictionByEvictionAPI":
			hasEvictionAPI = true
		case "TerminationByKubelet":
		case "DeletionByPodGC", "DeletionByTaintManager":
			if !recordedSourceLoss {
				hasUnknownDisruption = true
			}
		default:
			hasUnknownDisruption = true
		}
	}
	if hasEvictionAPI {
		return gang.CutReasonEvictionAPI
	}
	if hasKueueTerm {
		return gang.CutReasonKueueEviction
	}
	if hasUnknownDisruption {
		return gang.CutReasonUnknown
	}
	return ""
}

func podHasKubeletTerminationDisruption(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.DisruptionTarget && cond.Status == corev1.ConditionTrue && strings.TrimSpace(cond.Reason) == "TerminationByKubelet" {
			return true
		}
	}
	return false
}

func classifyControllerGangCut(
	pod *corev1.Pod,
	node *corev1.Node,
	spec *gang.Spec,
	index int,
	rootDeleted bool,
	rs gang.RootState,
	rsErr error,
	agentReason string,
	now time.Time,
) gangCutClassification {
	trimmed := strings.TrimSpace(agentReason)
	low := strings.ToLower(trimmed)
	spotTaint := hasSpotTerminationTaint(node)
	nodeSpot := isSpotGangNode(node)
	nodeExplicitNonSpot := isExplicitNonSpotGangNode(node)
	hasKubeletTerm := podHasKubeletTerminationDisruption(pod)
	shapeForced := spec != nil && (spec.IsRay() || !spec.SurvivorHold || (spec.RootKind == workload.KindLWS && index == 0))

	var out gangCutClassification
	switch {
	case rootDeleted || (spec != nil && rsErr == nil && (rs.Deleted || !rs.Exists)):
		out = gangCutClassification{reason: gang.CutReasonRootDeleted, isSpot: spotTaint, forcedM2: true}
	case spec != nil && rsErr == nil && rs.Evicted:
		out = gangCutClassification{reason: gang.CutReasonKueueEviction, isSpot: spotTaint, forcedM2: true}
	case spec != nil && rsErr == nil && rs.Suspended:
		out = gangCutClassification{reason: gang.CutReasonRootSuspended, isSpot: spotTaint, forcedM2: true}
	default:
		if podReason := podForcedFullGangReason(pod); podReason != "" {
			out = gangCutClassification{reason: podReason, isSpot: spotTaint, forcedM2: true}
		} else {
			switch {
			case strings.EqualFold(trimmed, workload.FlexStartPlannedHandoffReason) ||
				low == gang.CutReasonFlexStartMRD ||
				((low == "shutdown" || low == gang.CutReasonNodeShutdown || hasKubeletTerm) && isFlexStartMRDImminent(node, now)):
				out = gangCutClassification{reason: gang.CutReasonFlexStartMRD, isSpot: false, forcedM2: true}
			case low == gang.CutReasonSchedulerPreemption ||
				strings.Contains(low, "preemptionbyscheduler") ||
				strings.Contains(low, "scheduler") ||
				low == "preempted":
				out = gangCutClassification{reason: gang.CutReasonSchedulerPreemption, isSpot: spotTaint, forcedM2: true}
			case low == gang.CutReasonEvictionAPI || strings.Contains(low, "evictionbyevictionapi"):
				out = gangCutClassification{reason: gang.CutReasonEvictionAPI, isSpot: spotTaint, forcedM2: true}
			case strings.Contains(low, "kueue"):
				out = gangCutClassification{reason: gang.CutReasonKueueEviction, isSpot: spotTaint, forcedM2: true}
			case rsErr != nil:
				out = gangCutClassification{reason: gang.CutReasonUnknown, isSpot: spotTaint, forcedM2: true}
			case spotTaint:
				out = gangCutClassification{reason: gang.CutReasonSpot, isSpot: true}
			case low == gang.CutReasonHostMaintenance || strings.Contains(low, "terminate_on_host_maintenance"):
				if nodeSpot {
					out = gangCutClassification{reason: gang.CutReasonSpot, isSpot: true}
				} else {
					out = gangCutClassification{reason: gang.CutReasonHostMaintenance, isSpot: false}
				}
			case low == gang.CutReasonSpot || strings.HasPrefix(low, "spot:") || strings.HasPrefix(low, "spot-") ||
				strings.Contains(low, "gke-spot") || low == "preemption":
				if nodeExplicitNonSpot {
					out = gangCutClassification{reason: gang.CutReasonHostMaintenance, isSpot: false}
				} else {
					out = gangCutClassification{reason: gang.CutReasonSpot, isSpot: true}
				}
			case low == "shutdown" || low == gang.CutReasonNodeShutdown || hasKubeletTerm:
				if nodeSpot {
					out = gangCutClassification{reason: gang.CutReasonSpot, isSpot: true}
				} else {
					out = gangCutClassification{reason: gang.CutReasonNodeShutdown, isSpot: false}
				}
			default:
				out = gangCutClassification{reason: gang.CutReasonUnknown, isSpot: false, forcedM2: true}
			}
		}
	}
	if shapeForced {
		out.forcedM2 = true
	}
	return out
}

func resolveCutHoldDecision(
	policy gang.HoldPolicy,
	rec *gang.Record,
	pod *corev1.Pod,
	spec *gang.Spec,
	victimIdx int,
	victimHasGPU bool,
	victimGPUCount int64,
	isSpot bool,
	forcedM2 bool,
) gang.HoldDecision {
	isGPU := victimHasGPU || victimGPUCount > 0
	disrupted := 0
	var survivorGPUs int64
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		mHasGPU := mi != nil && (mi.HasGPU || mi.GPUCount > 0)
		if mHasGPU {
			isGPU = true
		}
		isVictim := i == victimIdx || (rec.Phase == gang.PhaseQuiescing && mi != nil && mi.Victim)
		if isVictim {
			disrupted++
			continue
		}
		if mHasGPU {
			survivorGPUs += max(int64(1), mi.GPUCount)
		}
	}
	if disrupted == 0 {
		disrupted = 1
	}

	var tplAnns, rootAnns, podAnns map[string]string
	if pod != nil {
		podAnns = pod.Annotations
	}
	if spec != nil {
		tplAnns = spec.TemplateAnnotations
		rootAnns = spec.RootAnnotations
	}

	modeOverride := ""
	modeExplicit := false
	if rawMode := firstNonEmpty(podAnns[gang.AnnGangMode], tplAnns[gang.AnnGangMode], rootAnns[gang.AnnGangMode]); rawMode != "" {
		if parsed, err := gang.ParseMode(rawMode); err == nil {
			modeOverride = parsed
			modeExplicit = true
		}
	}
	if !modeExplicit && (rec.ModeExplicit || (rec.Mode != "" && rec.Mode != gang.ModeAuto)) {
		modeOverride = rec.Mode
		modeExplicit = true
	}

	var holdOverride time.Duration
	holdExplicit := false
	if rawHold := firstNonEmpty(podAnns[gang.AnnGangHoldTimeout], tplAnns[gang.AnnGangHoldTimeout], rootAnns[gang.AnnGangHoldTimeout]); rawHold != "" {
		if parsed, err := gang.ParseHoldTimeout(rawHold); err == nil {
			holdOverride = parsed
			holdExplicit = true
		}
	}
	if !holdExplicit && rec.HoldTimeoutExplicit && rec.HoldTimeoutSec > 0 {
		holdOverride = time.Duration(rec.HoldTimeoutSec) * time.Second
		holdExplicit = true
	}

	return gang.ResolveHoldDecision(gang.HoldDecisionInput{
		Policy:              policy,
		IsSpot:              isSpot,
		IsGPU:               isGPU,
		Size:                rec.Size,
		Disrupted:           disrupted,
		SurvivorGPUs:        survivorGPUs,
		SurvivorHold:        rec.SurvivorHold,
		ForcedFullGang:      forcedM2,
		ModeOverride:        modeOverride,
		ModeExplicit:        modeExplicit,
		HoldTimeoutOverride: holdOverride,
		HoldTimeoutExplicit: holdExplicit,
	})
}

func authorizeMemberPodUID(rec *gang.Record, m *gang.MemberRecord, callerUID, podRestoreSnap string, restoreSnapVerified, isCut bool, state gang.MemberState) string {
	if m == nil {
		return "forbidden: missing gang member record"
	}
	if m.PodUID == callerUID {
		return ""
	}
	if m.PodUID == "" && rec.Phase == gang.PhaseForming && !isCut && state == gang.MemberReady {
		return ""
	}
	if !isCut && (state == gang.MemberStaged || state == gang.MemberRestored || state == gang.MemberFailed) && podRestoreSnap != "" {
		if state == gang.MemberFailed && gang.IsActiveRestoringMemberState(m.State) {
			return "forbidden: caller pod UID does not match active gang member"
		}
		preOpenResuming := rec.Phase == gang.PhaseResuming && rec.ResumeOpenRev == 0 && m.Victim &&
			(state == gang.MemberStaged || state == gang.MemberRestored)
		if m.SnapshotGen == rec.Gen && m.SnapshotID != "" {
			if podRestoreSnap == m.SnapshotID && (rec.Phase == gang.PhaseSuspended || preOpenResuming ||
				((rec.Phase == gang.PhaseCutting || rec.Phase == gang.PhaseHoldM1 || rec.Phase == gang.PhaseEscalating) && m.Victim)) {
				return ""
			}
		} else if restoreSnapVerified && (m.PriorSnapshotID == "" || podRestoreSnap != m.PriorSnapshotID) {
			if m.Victim && (rec.Phase == gang.PhaseCutting || rec.Phase == gang.PhaseHoldM1 || rec.Phase == gang.PhaseEscalating || (state == gang.MemberFailed && rec.Phase == gang.PhaseSuspended)) {
				return ""
			}
		}
	}
	return "forbidden: caller pod UID does not match active gang member"
}

func nodePodCIDRs(node *corev1.Node) []string {
	if node == nil {
		return nil
	}
	out := make([]string, 0, len(node.Spec.PodCIDRs)+1)
	for _, raw := range node.Spec.PodCIDRs {
		if c := strings.TrimSpace(raw); c != "" && !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	if c := strings.TrimSpace(node.Spec.PodCIDR); c != "" && !slices.Contains(out, c) {
		out = append(out, c)
	}
	return out
}

func isRootDeletedAllowedRPC(isCut bool, state gang.MemberState) bool {
	if isCut {
		return true
	}
	switch state {
	case gang.MemberHeld, gang.MemberAligned, gang.MemberPlugged, gang.MemberCommitted, gang.MemberFailed:
		return true
	default:
		return false
	}
}

// resolveDetachedLWSWorkerSpec recovers a terminating (or active-cut live) LWS worker's gang.Spec
// when the intermediate leader Pod or worker StatefulSet vanished or was replaced during a
// leader-victim cut, keeping rootDeleted false whenever the owning LeaderWorkerSet itself is still
// live and UID-matched. It returns rootDead=true only when the LeaderWorkerSet is confirmed absent,
// deleting, or UID-mismatched.
func (c *Controller) resolveDetachedLWSWorkerSpec(
	ctx context.Context,
	livePod *corev1.Pod,
	verifiedNode, expectedPodUID string,
	ref gang.ActionRef,
) (*gang.Spec, bool, error) {
	if c == nil || livePod == nil || ref.Index < 1 {
		return nil, false, nil
	}
	lwsName := strings.TrimSpace(livePod.Labels[workload.LabelLWSName])
	if lwsName == "" {
		return nil, false, nil
	}
	stsRef, hasSTS := workload.FindControllerOwnerRef(livePod, workload.KindStatefulSet)
	if !hasSTS || !strings.HasPrefix(stsRef.APIVersion, "apps/") || stsRef.Name == lwsName || stsRef.UID == "" {
		return nil, false, nil
	}
	rec, err := c.getGangRecord(ctx, types.UID(ref.ID))
	if err != nil {
		return nil, false, err
	}
	if rec == nil || rec.RootKind != workload.KindLWS || rec.Namespace != livePod.Namespace || rec.RootName != lwsName || rec.GroupIndex == nil || rec.RootUID == "" {
		return nil, false, nil
	}
	if livePod.DeletionTimestamp == nil {
		switch rec.Phase {
		case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating, gang.PhaseHoldM1:
		default:
			return nil, false, nil
		}
	}
	groupIdx := *rec.GroupIndex
	if gang.LWSGroupGangID(types.UID(rec.RootUID), groupIdx) != types.UID(ref.ID) || ref.Index >= rec.Size {
		return nil, false, nil
	}
	if strings.TrimSpace(livePod.Labels[workload.LabelLWSGroupIndex]) != strconv.Itoa(groupIdx) {
		return nil, false, nil
	}
	if stsRef.Name != fmt.Sprintf("%s-%d", rec.RootName, groupIdx) || livePod.Name != fmt.Sprintf("%s-%d-%d", rec.RootName, groupIdx, ref.Index) {
		return nil, false, nil
	}
	m := rec.Members[ref.Index]
	if m == nil || m.PodUID != expectedPodUID || m.PodName != livePod.Name || cmp.Or(m.Namespace, rec.Namespace) != livePod.Namespace || (m.NodeName != "" && m.NodeName != verifiedNode) {
		return nil, false, nil
	}
	migName := workload.FixedPodMigrationName(workload.KindStatefulSet, livePod.Name)
	if podMig := strings.TrimSpace(livePod.Annotations[workload.AnnotationMigrationName]); podMig != "" && podMig != migName {
		return nil, false, nil
	}
	dynClient := c.gangDynamicClient()
	if dynClient == nil {
		return nil, false, fmt.Errorf("dynamic client unavailable")
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(livePod.Namespace).Get(ctx, migName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	lwsRef, hasLWS := controllerLWSOwnerRef(sm)
	if !hasLWS || lwsRef.Name != rec.RootName || string(lwsRef.UID) != rec.RootUID {
		return nil, false, nil
	}
	lws, err := (controllerGangReader{c: c, useGangClient: true}).GetLWS(ctx, livePod.Namespace, lwsRef.Name, lwsRef.UID)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, true, nil
		}
		return nil, false, err
	}
	if lws == nil || lws.GetDeletionTimestamp() != nil || lws.GetUID() != lwsRef.UID {
		return nil, true, nil
	}
	spec := specFromRecord(rec)
	spec.Index = ref.Index
	spec.RootAnnotations = lws.GetAnnotations()
	spec.RootLabels = lws.GetLabels()
	if tplAnns, ok, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "annotations"); ok {
		spec.TemplateAnnotations = tplAnns
	}
	rootName := rec.RootName
	size := rec.Size
	spec.MemberIdentity = func(i int) (string, string) {
		if i < 0 || i >= size {
			return "", ""
		}
		pn := fmt.Sprintf("%s-%d", rootName, groupIdx)
		if i > 0 {
			pn = fmt.Sprintf("%s-%d-%d", rootName, groupIdx, i)
		}
		return workload.FixedPodMigrationName(workload.KindStatefulSet, pn), pn
	}
	return spec, false, nil
}

func (c *Controller) verifyMemberCommittedSnapshot(ctx context.Context, pod *corev1.Pod, snapID string, allowWorkloadState bool) (string, bool, error) {
	dynClient := c.gangDynamicClient()
	if dynClient == nil {
		return "", false, fmt.Errorf("dynamic client unavailable")
	}
	migName := strings.TrimSpace(pod.Annotations[workload.AnnotationMigrationName])
	if migName == "" {
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, pod); ok {
			migName = t.HibernautName
		}
	}
	if migName == "" {
		migName = strings.TrimSpace(pod.Labels[workload.LabelMigration])
	}
	if migName == "" {
		return "", false, nil
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, migName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			if allowWorkloadState {
				return c.verifyMemberCommittedWorkloadState(ctx, pod, snapID)
			}
			return "", false, nil
		}
		return "", false, err
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if strings.TrimSpace(lastID) != snapID {
		return "", false, nil
	}
	bkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	return strings.TrimSpace(bkt), true, nil
}

func (c *Controller) verifyMemberCommittedWorkloadState(ctx context.Context, pod *corev1.Pod, snapID string) (string, bool, error) {
	gcs := c.currentGCSClient()
	if gcs == nil || pod == nil {
		return "", false, nil
	}
	logicalKey := strings.TrimSpace(pod.Annotations[workload.AnnotationWorkloadKey])
	if !isValidNamespaceLogicalKey(pod.Namespace, logicalKey) {
		return "", false, nil
	}
	ws, err := gcs.LoadWorkloadState(ctx, logicalKey)
	if err != nil {
		return "", false, err
	}
	if ws == nil {
		return "", false, nil
	}
	phase := strings.TrimSpace(ws.Phase)
	if (phase != "Migrating" && phase != "Suspended") || strings.TrimSpace(ws.LastSnapshotID) != snapID {
		return "", false, nil
	}
	return strings.TrimSpace(ws.SnapshotBucket), true, nil
}

func (c *Controller) verifyMemberRestoreSnapshot(ctx context.Context, pod *corev1.Pod, snapID string) (string, bool, error) {
	if strings.TrimSpace(snapID) == "" {
		return "", false, nil
	}
	dynClient := c.gangDynamicClient()
	if dynClient == nil {
		return "", false, fmt.Errorf("dynamic client unavailable")
	}
	migName := strings.TrimSpace(pod.Annotations[workload.AnnotationMigrationName])
	if migName == "" {
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, pod); ok {
			migName = t.HibernautName
		}
	}
	if migName == "" {
		migName = strings.TrimSpace(pod.Labels[workload.LabelMigration])
	}
	if migName == "" {
		return "", false, nil
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, migName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, err
	}
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProg = strings.TrimSpace(inProg)
	lastID = strings.TrimSpace(lastID)
	if inProg != snapID && lastID != snapID {
		return "", false, nil
	}
	if inProg == snapID && lastID != snapID {
		if inProgBkt, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket"); strings.TrimSpace(inProgBkt) != "" {
			return strings.TrimSpace(inProgBkt), true, nil
		}
	}
	bkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	return strings.TrimSpace(bkt), true, nil
}

// fanOutGangDirectives enqueues each member's projected Directive onto the bounded async
// fan-out pool and waits until queued updates drain or ctx finishes.
func (c *Controller) fanOutGangDirectives(ctx context.Context, rec *gang.Record) {
	if !c.multiNodeActive() || rec == nil {
		return
	}
	c.enqueueGangFanOut(rec)
	c.waitGangFanOut(ctx)
}

func (c *Controller) hasSyncedPodCache() bool {
	if !c.listersReady() {
		return false
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	c.informersMu.RUnlock()
	return lister != nil && synced != nil && synced()
}

func matchesUnboundFormingPod(pod *corev1.Pod, gangID, memberIdxStr string) bool {
	return pod != nil &&
		pod.DeletionTimestamp == nil &&
		pod.Status.Phase == corev1.PodRunning &&
		pod.Annotations != nil &&
		pod.Annotations[gang.AnnGangID] == gangID &&
		pod.Annotations[gang.AnnGangIndex] == memberIdxStr
}
