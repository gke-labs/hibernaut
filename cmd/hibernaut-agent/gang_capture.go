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
	"fmt"
	"net/http"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	gangCommitRetryMaxDelay     = 2 * time.Second
	maxCapturedGangSocketTuples = 512
	maxReportedGangSocketTuples = 8
)

var (
	gangCutWaitTimeout                     = gang.MaxAlignTimeout + 5*time.Second
	gangFinishCommittedBeforeDeleteTimeout = 10 * time.Second
	gangCommitRetryBaseDelay               = 200 * time.Millisecond
	gangCutMaxAttempts                     = 3
	gangTransientRollbackBackoff           = 2 * time.Second
	gangDeterministicRollbackCooldown      = 30 * time.Second
	gangTransientRollbackCooldown          = 45 * time.Second
)

type gangCutSession struct {
	mgr             *gangManager
	st              *gangPodState
	pod             *corev1.Pod
	cutGen          uint64
	saveEstSec      int64
	observedSaveEst time.Duration
	manifest        *types.GangManifest
	done            chan struct{}
	err             error
	finishMu        sync.Mutex
	finished        bool
	committed       bool
	closed          bool
	runDone         bool
	activeTracked   bool
}

func (a *HibernautAgent) isGangEscalationCapture(pod *corev1.Pod) bool {
	if a == nil || a.gangMgr == nil || !isGangPod(pod) {
		return false
	}
	dir := a.gangMgr.directiveForPod(pod)
	return dir != nil && dir.Capture && (dir.Phase == gang.PhaseEscalating || dir.Phase == gang.PhaseCutting)
}

// reportOrderedGangCaptureFailed reports MemberFailed once for the exact
// (pod.UID, dir.Gen) when the controller has already ordered this Pod to
// capture (PhaseCutting or PhaseEscalating with Capture=true). Unlike
// reportGangRDMAFailed, it never retries a 409 onto a newer generation.
func (a *HibernautAgent) reportOrderedGangCaptureFailed(ctx context.Context, pod *corev1.Pod, detail string) {
	if a == nil || a.gangMgr == nil || !isGangPod(pod) {
		return
	}
	dir := a.gangMgr.directiveForPod(pod)
	if dir == nil || !dir.Capture || (dir.Phase != gang.PhaseCutting && dir.Phase != gang.PhaseEscalating) {
		return
	}
	st, err := a.gangMgr.getOrCreateState(pod)
	if err != nil || st == nil {
		return
	}
	st.mu.Lock()
	ident := st.ident
	st.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _, _ = a.gangMgr.reportAndApply(reportCtx, st, gang.ReportRequest{
		PodNamespace:   pod.Namespace,
		PodName:        pod.Name,
		ExpectedPodUID: string(pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: dir.Gen},
		State:          gang.MemberFailed,
		Detail:         detail,
	})
}

func classifyGangCutReason(pod *corev1.Pod, intent captureIntent) string {
	if intent.reasonLabel == reasonFlexStartPlannedHandoff {
		return reasonFlexStartPlannedHandoff
	}
	low := strings.ToLower(strings.TrimSpace(intent.reasonLabel))
	if strings.Contains(low, "preemptionbyscheduler") || strings.Contains(low, "scheduler") {
		return gang.CutReasonSchedulerPreemption
	}
	hasEvictionAPI := false
	hasKueueTerm := false
	if pod != nil {
		statusReason := strings.TrimSpace(pod.Status.Reason)
		if strings.EqualFold(statusReason, "Preempted") {
			return gang.CutReasonSchedulerPreemption
		}
		if strings.EqualFold(statusReason, "Evicted") ||
			(pod.Annotations != nil && strings.EqualFold(strings.TrimSpace(pod.Annotations["hibernaut.gke.io/evicted"]), "true")) {
			hasEvictionAPI = true
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Status != corev1.ConditionTrue {
				continue
			}
			if cond.Type == corev1.PodConditionType("TerminationTarget") {
				hasKueueTerm = true
				continue
			}
			if cond.Type == corev1.DisruptionTarget {
				switch strings.TrimSpace(cond.Reason) {
				case "PreemptionByScheduler", "Preempted":
					return gang.CutReasonSchedulerPreemption
				case "EvictionByEvictionAPI":
					hasEvictionAPI = true
				}
			}
		}
	}
	switch {
	case hasEvictionAPI || low == gang.CutReasonEvictionAPI || strings.Contains(low, "evictionbyevictionapi"):
		return gang.CutReasonEvictionAPI
	case low == "gangescalation":
		return "gang-escalation"
	case intent.isKueueSuspend || hasKueueTerm || strings.Contains(low, "kueue"):
		return gang.CutReasonKueueEviction
	case low == "preempted":
		return gang.CutReasonSchedulerPreemption
	case intent.isHostMaintenance || low == gang.CutReasonHostMaintenance || strings.Contains(low, "terminate_on_host_maintenance"):
		return gang.CutReasonHostMaintenance
	case intent.isPendingStop:
		return gang.CutReasonNodeShutdown
	case strings.Contains(low, "spot") || strings.Contains(low, "preempt"):
		return gang.CutReasonSpot
	case strings.Contains(low, "shutdown"):
		return "shutdown"
	default:
		return "prestop"
	}
}

func isForcedFullGangAgentReason(reason string) bool {
	switch reason {
	case reasonFlexStartPlannedHandoff,
		gang.CutReasonSchedulerPreemption,
		gang.CutReasonEvictionAPI,
		gang.CutReasonKueueEviction,
		gang.CutReasonFlexStartMRD:
		return true
	default:
		return false
	}
}

func estimateGangSaveDuration(pod *corev1.Pod, preCaptureSM *unstructured.Unstructured) (int64, time.Duration) {
	if preCaptureSM != nil {
		if raw, _, _ := unstructured.NestedString(preCaptureSM.Object, "status", "lastSnapshotDuration"); strings.TrimSpace(raw) != "" {
			if d, err := time.ParseDuration(strings.TrimSpace(raw)); err == nil && d > 0 {
				sec := int64(d / time.Second)
				if d%time.Second != 0 {
					sec++
				}
				return max(int64(1), sec), d
			}
		}
	}
	return int64(gang.DefaultSaveEstimate(workload.PodRequestsGPUs(pod)) / time.Second), 0
}

func estimateGangSaveSeconds(pod *corev1.Pod, preCaptureSM *unstructured.Unstructured) int64 {
	sec, _ := estimateGangSaveDuration(pod, preCaptureSM)
	return sec
}

func (a *HibernautAgent) gangBeginCut(ctx context.Context, pod *corev1.Pod, intent captureIntent) *gangCutSession {
	return a.gangBeginCutWithEstimate(ctx, pod, intent, nil)
}

func (a *HibernautAgent) gangBeginCutWithEstimate(ctx context.Context, pod *corev1.Pod, intent captureIntent, preCaptureSM *unstructured.Unstructured) *gangCutSession {
	if a == nil || !isGangPod(pod) {
		return nil
	}
	if a.gangMgr == nil {
		s := &gangCutSession{done: make(chan struct{}), err: fmt.Errorf("multi-node gang manager is disabled on this node")}
		close(s.done)
		return s
	}
	st, err := a.gangMgr.getOrCreateState(pod)
	if err != nil {
		s := &gangCutSession{done: make(chan struct{}), err: fmt.Errorf("init gang cut state: %w", err)}
		close(s.done)
		return s
	}
	if st == nil {
		s := &gangCutSession{done: make(chan struct{}), err: fmt.Errorf("init gang cut state: missing or invalid gang identity on pod %s/%s", pod.Namespace, pod.Name)}
		close(s.done)
		return s
	}
	st.mu.Lock()
	st.captureRefs += 2
	var freshPodDir *gang.Directive
	if podDir, ok := parsePodDirective(pod); ok {
		cur := st.directive
		if cur == nil || ((cur.Gang == "" || podDir.Gang == cur.Gang) &&
			(podDir.Gen > cur.Gen || (podDir.Gen == cur.Gen && podDir.Rev > cur.Rev))) {
			freshPodDir = podDir
		}
	}
	st.mu.Unlock()
	if freshPodDir != nil {
		a.gangMgr.applyDirective(ctx, st, freshPodDir)
	}
	saveEstSec, observedSaveEst := estimateGangSaveDuration(pod, preCaptureSM)
	sess := &gangCutSession{
		mgr:             a.gangMgr,
		st:              st,
		pod:             pod.DeepCopy(),
		saveEstSec:      saveEstSec,
		observedSaveEst: observedSaveEst,
		done:            make(chan struct{}),
		activeTracked:   true,
	}
	reason := classifyGangCutReason(pod, intent)
	a.gangMgr.setCutActive(string(pod.UID), true)
	go sess.run(ctx, reason)
	return sess
}

func (s *gangCutSession) markRunDone() {
	if s == nil {
		return
	}
	s.finishMu.Lock()
	s.runDone = true
	clearActive := s.activeTracked && s.closed
	if clearActive {
		s.activeTracked = false
	}
	s.finishMu.Unlock()
	if clearActive && s.mgr != nil && s.pod != nil {
		s.mgr.setCutActive(string(s.pod.UID), false)
	}
}

func (s *gangCutSession) run(ctx context.Context, reason string) {
	uid := string(s.pod.UID)
	defer close(s.done)
	defer s.st.releaseCaptureRef()
	defer s.markRunDone()

	initCtx, initCancel := context.WithTimeout(ctx, gangCutWaitTimeout)
	ensureFn := s.mgr.ensureDataplaneFn
	if ensureFn == nil {
		ensureFn = s.mgr.ensurePodDataplaneAndCmd
	}
	initErr := ensureFn(initCtx, s.st, s.pod, false)
	initCancel()
	if initErr != nil {
		s.err = fmt.Errorf("gang cut dataplane init failed: %w", initErr)
		return
	}

	for attempt := 0; attempt < gangCutMaxAttempts; attempt++ {
		if attempt > 0 {
			sleepWithCtx(ctx, gangTransientRollbackBackoff)
			if ctx.Err() != nil {
				s.err = fmt.Errorf("gang cut retry canceled after rollback: %w", ctx.Err())
				return
			}
		}
		rolledBack, rbReason, err := s.runAttempt(ctx, reason, attempt)
		if !rolledBack {
			s.err = err
			return
		}
		if isDeterministicRollback(rbReason) || attempt+1 >= gangCutMaxAttempts {
			s.mgr.recordCutRollback(uid, rbReason)
			s.err = err
			return
		}
	}
}

func (s *gangCutSession) runAttempt(ctx context.Context, reason string, attempt int) (bool, string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, gangCutWaitTimeout)
	defer cancel()

	s.st.mu.Lock()
	if s.st.disowned || isPodDisowned(s.pod) {
		s.st.disowned = true
		s.st.mu.Unlock()
		return false, "", fmt.Errorf("gang pod %s/%s is disowned; skipping gang-cut-request", s.pod.Namespace, s.pod.Name)
	}
	ident := s.st.ident
	startGen := ident.gen
	curDir := s.st.directive
	if curDir != nil {
		startGen = curDir.Gen
	}
	if s.st.lastRollbackGen < startGen {
		s.st.lastRollbackReason = ""
	}
	curNS := s.st.netns
	s.st.mu.Unlock()
	beforeGen := startGen
	sawCut := curDir != nil && curDir.Phase == gang.PhaseQuiescing

	alreadyCapturing := curDir != nil && (curDir.Phase == gang.PhaseCutting || curDir.Phase == gang.PhaseEscalating) && curDir.Capture
	needsForceUpgrade := curDir != nil && curDir.Phase == gang.PhaseCutting && isForcedFullGangAgentReason(reason)
	if !alreadyCapturing {
		if stillUnprotected := s.mgr.refreshNCCLProtectionBeforeCut(waitCtx, s.st, s.pod); stillUnprotected {
			s.st.mu.Lock()
			unalignable := s.st.ncclUnalignable
			s.st.mu.Unlock()
			if unalignable {
				return false, "", fmt.Errorf("gang cut declined: gang is unprotected (%s) until the unalignable process exits", gang.ReasonNCCLUnalignable)
			}
			return false, "", fmt.Errorf("gang cut declined: gang is unprotected (%s) until the first intercepted NCCL call", gang.ReasonNCCLNotIntercepted)
		}
	}
	if !alreadyCapturing || needsForceUpgrade {
		failOrderedForceUpgrade := func(detail string) {
			if !alreadyCapturing || !needsForceUpgrade {
				return
			}
			s.cutGen = startGen
			fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			s.FinishFailed(fCtx, detail)
			fCancel()
		}
		if curDir != nil && curNS != nil {
			if ipv6Err := s.mgr.checkNoDirectIPv6PeerSockets(curNS, curDir, s.pod); ipv6Err != nil {
				failOrderedForceUpgrade(ipv6Err.Error())
				return false, "", ipv6Err
			}
		}
		var deadlineUnix int64
		if dl, ok := ctx.Deadline(); ok {
			deadlineUnix = dl.Unix()
		}
		resp, code, err := s.mgr.agent.callGangCutRequestWithEstimate(waitCtx, s.pod, ident.id, ident.index, startGen, reason, deadlineUnix, s.saveEstSec)
		if resp.Error != "" && s.mgr.agent != nil {
			s.mgr.agent.log.Info("Gang cut request returned error",
				"pod", s.pod.Name, "gen", startGen, "code", code, "error", resp.Error)
		}
		if resp.Directive != nil {
			if resp.Directive.Phase == gang.PhaseQuiescing {
				sawCut = true
			}
			s.mgr.applyDirective(waitCtx, s.st, resp.Directive)
		}
		if isDisownedCutRefusal(code, resp.Error) {
			s.st.mu.Lock()
			s.st.disowned = true
			s.st.mu.Unlock()
			refErr := fmt.Errorf("gang cut refused for disowned pod: %s", resp.Error)
			failOrderedForceUpgrade(refErr.Error())
			return false, "", refErr
		}
		if err != nil && code != 409 {
			if isTerminalGangRPCStatus(code) {
				failOrderedForceUpgrade(fmt.Sprintf("gang-cut-request refused: %v", err))
			}
			return false, "", fmt.Errorf("gang-cut-request failed: %w", err)
		}
		lowErr := strings.ToLower(resp.Error)
		if strings.Contains(lowErr, "degraded") || strings.Contains(lowErr, "unprotected") ||
			strings.Contains(lowErr, "deadline expired") || strings.Contains(lowErr, "rate limit") {
			decErr := fmt.Errorf("gang cut declined: %s", resp.Error)
			failOrderedForceUpgrade(decErr.Error())
			return false, "", decErr
		}
	}

	for {
		s.st.mu.Lock()
		dir := s.st.directive
		rbGen := s.st.lastRollbackGen
		rbReason := s.st.lastRollbackReason
		ch := s.st.waitChanLocked()
		s.st.mu.Unlock()

		if dir != nil {
			if (dir.Phase == gang.PhaseCutting || dir.Phase == gang.PhaseEscalating) && dir.Capture {
				s.cutGen = dir.Gen
				if fitErr := s.checkDeadlineFit(time.Now()); fitErr != nil {
					fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
					defer fCancel()
					s.FinishFailed(fCtx, fitErr.Error())
					return false, "", fitErr
				}
				if err := s.plugAndBuildManifest(waitCtx, dir); err != nil {
					fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
					defer fCancel()
					s.FinishFailed(fCtx, err.Error())
					return false, "", err
				}
				return false, "", nil
			}
			if dir.Phase == gang.PhaseQuiescing {
				sawCut = true
			} else if dir.Phase == gang.PhaseRunning && ((sawCut && dir.Gen >= beforeGen) || dir.Gen > beforeGen) {
				if rbGen < dir.Gen {
					rbReason = ""
				}
				rbReason = cmp.Or(rbReason, dir.Reason)
				if s.mgr.agent != nil {
					s.mgr.agent.log.Info("Gang cut rolled back to Running before freeze",
						"pod", s.pod.Name, "gen", dir.Gen, "attempt", attempt+1, "reason", rbReason)
				}
				if rbReason != "" {
					return true, rbReason, fmt.Errorf("gang cut rolled back to Running before freeze: %s", rbReason)
				}
				return true, "", fmt.Errorf("gang cut rolled back to Running before freeze")
			} else if dir.Phase == gang.PhaseAborting {
				return false, "", fmt.Errorf("gang cut aborted before freeze")
			}
		}

		select {
		case <-waitCtx.Done():
			return false, "", fmt.Errorf("timed out waiting for gang cut alignment: %w", waitCtx.Err())
		case <-ch:
		}
	}
}

func (s *gangCutSession) plugAndBuildManifest(ctx context.Context, dir *gang.Directive) error {
	s.cutGen = dir.Gen
	s.st.mu.Lock()
	if s.st.cmdPage != nil {
		if err := s.st.cmdPage.Write(gate.ModeHold, dir.Gen, dir.Target, 0); err != nil {
			s.st.mu.Unlock()
			return fmt.Errorf("write hold command before dump: %w", err)
		}
	}
	pluggedDir := *dir
	pluggedPeers := make(map[string]gang.PeerEntry, len(dir.Peers))
	for k, v := range dir.Peers {
		v.Plug = true
		pluggedPeers[k] = v
	}
	pluggedDir.Peers = pluggedPeers
	if err := s.mgr.applyNFTLocked(s.st, &pluggedDir, false); err != nil {
		s.st.mu.Unlock()
		return fmt.Errorf("plug gang peers before dump: %w", err)
	}
	ns := s.st.netns
	selfVIP := s.st.vip
	cidr := s.st.cidr
	hasGPU := s.st.hasGPU
	lastAlignRanks := s.st.lastAlignRanks
	lastAlignGen := s.st.lastAlignGen
	lastAlignSilentVerified := s.st.lastAlignSilentVerified
	ident := s.st.ident
	s.st.mu.Unlock()

	peerSet := make(map[string]struct{}, ident.size)
	peerAddrSet := make(map[netipAddr]struct{}, ident.size)
	for i := 0; i < ident.size; i++ {
		if i == ident.index {
			continue
		}
		if pv, err := gang.MemberVIP(cidr, i); err == nil {
			peerSet[pv.String()] = struct{}{}
			peerAddrSet[pv] = struct{}{}
		}
	}
	if ipv6Err := s.mgr.checkNoDirectIPv6PeerSockets(ns, dir, s.pod); ipv6Err != nil {
		return ipv6Err
	}
	listSocks := dataplane.ListVIPSockets
	if s.mgr != nil && s.mgr.listVIPSocketsFn != nil {
		listSocks = s.mgr.listVIPSocketsFn
	}
	socks, err := listSocks(ns, selfVIP, peerAddrSet)
	if err != nil {
		return fmt.Errorf("list VIP sockets before dump: %w", err)
	}
	sockTuples, sockTruncated := formatGangSocketTuples(socks, maxCapturedGangSocketTuples)
	peerList := make([]string, 0, len(peerSet))
	for p := range peerSet {
		peerList = append(peerList, p)
	}
	sort.Strings(peerList)
	silentGPU := false
	if hasGPU && s.mgr.rayEnabled && dir.AllowSilentGPU {
		if lastAlignGen == dir.Gen && lastAlignRanks == 0 && lastAlignSilentVerified {
			silentGPU = true
		} else if lastAlignGen != dir.Gen {
			scan := s.mgr.scanPodGateStatuses(ctx, s.pod)
			if !scan.incomplete && len(scan.statuses) == 0 {
				if verified, _, _, _ := s.mgr.verifySilentGPUPod(ctx, s.pod, nil); verified {
					silentGPU = true
				}
			}
		}
	}
	gateHash := ""
	if hasGPU {
		hash, hErr := s.mappedGateLibrarySHA256(ctx)
		if hErr != nil {
			if silentGPU {
				verified, _, _, sReason := s.mgr.verifySilentGPUPod(ctx, s.pod, nil)
				if !verified {
					return fmt.Errorf("hash mapped gate library before dump (%v); silent-GPU re-check failed: %s", hErr, sReason)
				}
				hash = localGateLibrarySHA256()
			} else {
				return fmt.Errorf("hash mapped gate library before dump: %w", hErr)
			}
		}
		gateHash = hash
	}
	s.manifest = &types.GangManifest{
		ID:                    ident.id,
		WKey:                  dir.WKey,
		Gen:                   dir.Gen,
		VIPCIDR:               cidr.String(),
		OwnVIP:                selfVIP.String(),
		PeerVIPs:              peerList,
		SocketCount:           len(socks),
		SocketTuples:          sockTuples,
		SocketTuplesTruncated: sockTruncated,
		GateSHA256:            gateHash,
		DeferredResume:        dir.DeferredResume && s.mgr.rayEnabled,
		SilentGPU:             silentGPU,
	}

	// Peer plugging is enforced locally by VerifyPlugged before CRIU dump and
	// folded into MemberCommitted to avoid an extra per-member shard RPC round.
	return nil
}

func peerIPv6SetFromDirective(dir *gang.Directive) map[netip.Addr]struct{} {
	if dir == nil || len(dir.Peers) == 0 {
		return nil
	}
	var out map[netip.Addr]struct{}
	for _, pe := range dir.Peers {
		for _, raw := range pe.IPv6 {
			addr, err := netip.ParseAddr(strings.TrimSpace(raw))
			if err != nil || !addr.Is6() || addr.Is4In6() {
				continue
			}
			if out == nil {
				out = make(map[netip.Addr]struct{})
			}
			out[addr] = struct{}{}
		}
	}
	return out
}

func (m *gangManager) checkNoDirectIPv6PeerSockets(ns *dataplane.NetNS, dir *gang.Directive, pod *corev1.Pod) error {
	peerIPv6s := peerIPv6SetFromDirective(dir)
	if len(peerIPv6s) == 0 {
		return nil
	}
	if m == nil {
		return fmt.Errorf("gang manager unavailable to inspect direct IPv6 peer sockets")
	}
	socks, err := m.listDirectIPv6PeerSockets(ns, peerIPv6s)
	if err != nil {
		return fmt.Errorf("inspect direct IPv6 peer sockets before cut: %w", err)
	}
	if len(socks) == 0 {
		return nil
	}
	first := socks[0]
	msg := fmt.Sprintf("Declined gang cut: detected %d direct IPv6 TCP connection(s) to peer Pod IP(s) (first %s:%d -> %s:%d); use per-Pod hostnames mapped to IPv4 VIPs",
		len(socks), first.SrcIP, first.SrcPort, first.DstIP, first.DstPort)
	m.emitGangWarning(pod, gang.ReasonDirectPeerConnect, msg)
	return fmt.Errorf("%s", msg)
}

// Wait blocks until gang cut alignment and peer plugging succeed or fail (joined before memcg/executor).
func (s *gangCutSession) Wait(ctx context.Context) error {
	if s == nil {
		return nil
	}
	select {
	case <-s.done:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close releases the session capture reference on gangPodState and runs deferred delete cleanup once all refs drop.
func (s *gangCutSession) Close() {
	if s == nil || s.st == nil {
		return
	}
	s.finishMu.Lock()
	if s.closed {
		s.finishMu.Unlock()
		return
	}
	s.closed = true
	clearActive := s.activeTracked && s.runDone
	if clearActive {
		s.activeTracked = false
	}
	s.finishMu.Unlock()
	if clearActive && s.mgr != nil && s.pod != nil {
		s.mgr.setCutActive(string(s.pod.UID), false)
	}
	s.st.releaseCaptureRef()
}

// Manifest returns the GangManifest to embed into manifest.yaml once Wait returns nil.
func (s *gangCutSession) Manifest() *types.GangManifest {
	if s == nil {
		return nil
	}
	return s.manifest
}

// latestCutDeadlineUnixLocked returns the active cut directive deadline for s.cutGen, or 0.
func (s *gangCutSession) latestCutDeadlineUnixLocked() int64 {
	if s == nil || s.st == nil || s.st.directive == nil {
		return 0
	}
	dir := s.st.directive
	if s.cutGen != 0 && dir.Gen != s.cutGen {
		return 0
	}
	if dir.Phase != gang.PhaseCutting && dir.Phase != gang.PhaseEscalating {
		return 0
	}
	if dir.DeadlineUnix <= 0 {
		return 0
	}
	return dir.DeadlineUnix
}

// checkDeadlineFit rejects an expired authoritative cut deadline and, when an
// observed prior save duration exists, rejects cuts whose remaining budget is
// under half of that observed duration. Hardcoded default estimates never reject.
func (s *gangCutSession) checkDeadlineFit(now time.Time) error {
	if s == nil || s.st == nil {
		return nil
	}
	s.st.mu.Lock()
	dlUnix := s.latestCutDeadlineUnixLocked()
	s.st.mu.Unlock()
	if dlUnix <= 0 {
		return nil
	}
	dl := time.Unix(dlUnix, 0)
	rem := dl.Sub(now)
	if rem <= 0 {
		return fmt.Errorf("gang cut deadline expired (%s <= %s)", dl.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	}
	if s.observedSaveEst > 0 {
		minNeeded := s.observedSaveEst / 2
		if rem < minNeeded {
			return fmt.Errorf("gang cut remaining budget %s cannot fit observed save estimate %s (minimum %s)",
				rem.Round(time.Millisecond), s.observedSaveEst.Round(time.Millisecond), minNeeded.Round(time.Millisecond))
		}
	}
	return nil
}

// withDeadlineContext clamps parent to the latest authoritative cut directive
// deadline and tightens cancellation if a later victim shortens dir.DeadlineUnix.
func (s *gangCutSession) withDeadlineContext(parent context.Context) (context.Context, context.CancelFunc) {
	if s == nil || s.st == nil {
		return parent, func() {}
	}
	s.st.mu.Lock()
	tightest := s.latestCutDeadlineUnixLocked()
	s.st.mu.Unlock()

	base := parent
	var cancelBase context.CancelFunc
	if tightest > 0 {
		base, cancelBase = context.WithDeadline(parent, time.Unix(tightest, 0))
	}
	outCtx, cancelCause := context.WithCancelCause(base)
	cancel := func() {
		cancelCause(context.Canceled)
		if cancelBase != nil {
			cancelBase()
		}
	}
	go func() {
		var timer *time.Timer
		stopTimer := func() {
			if timer != nil {
				timer.Stop()
				timer = nil
			}
		}
		defer stopTimer()
		for {
			s.st.mu.Lock()
			cur := s.latestCutDeadlineUnixLocked()
			ch := s.st.waitChanLocked()
			s.st.mu.Unlock()
			if cur > 0 && (tightest == 0 || cur < tightest) {
				tightest = cur
				rem := time.Until(time.Unix(tightest, 0))
				if rem <= 0 {
					cancelCause(context.DeadlineExceeded)
					return
				}
				stopTimer()
				timer = time.NewTimer(rem)
			}
			var timerCh <-chan time.Time
			if timer != nil {
				timerCh = timer.C
			}
			select {
			case <-outCtx.Done():
				return
			case <-timerCh:
				cancelCause(context.DeadlineExceeded)
				return
			case <-ch:
			}
		}
	}()
	return outCtx, cancel
}

// VerifyPlugged enforces that all gang peers remain plugged and the cut deadline
// has not expired immediately prior to CRIU dump.
func (s *gangCutSession) VerifyPlugged(_ context.Context) error {
	if s == nil {
		return nil
	}
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	if dlUnix := s.latestCutDeadlineUnixLocked(); dlUnix > 0 {
		now := time.Now()
		dl := time.Unix(dlUnix, 0)
		if !now.Before(dl) {
			return fmt.Errorf("gang cut deadline expired before CRIU dump (%s <= %s)", dl.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
		}
	}
	if s.st.netns == nil || !s.st.plugged || s.st.pluggedGen != s.cutGen {
		var (
			dirPhase gang.Phase
			dirGen   uint64
			dirRev   uint64
		)
		if s.st.directive != nil {
			dirPhase = s.st.directive.Phase
			dirGen = s.st.directive.Gen
			dirRev = s.st.directive.Rev
		}
		return fmt.Errorf("gang peers are not plugged for cut generation %d; refusing CRIU dump (netnsNil=%t plugged=%t pluggedGen=%d deleted=%t dirPhase=%s dirGen=%d dirRev=%d)",
			s.cutGen, s.st.netns == nil, s.st.plugged, s.st.pluggedGen, s.st.deleted, dirPhase, dirGen, dirRev)
	}
	return nil
}

// GateHeldQuiesceOptions returns CUDA quiesce options when all GPU ranks in this
// gang cut are externally held at the NCCL gate barrier prior to destructive capture.
func (s *gangCutSession) GateHeldQuiesceOptions() (cuda.GateHeldQuiesceOptions, bool) {
	if s == nil || s.mgr == nil || s.st == nil || s.manifest == nil || s.manifest.SilentGPU || s.cutGen == 0 {
		return cuda.GateHeldQuiesceOptions{}, false
	}
	s.st.mu.Lock()
	hasGPU := s.st.hasGPU
	hasCmd := s.st.cmdPage != nil
	plugged := s.st.netns != nil && s.st.plugged && s.st.pluggedGen == s.cutGen
	expectedRanks := s.st.lastAlignRanks
	var cutDeadline time.Time
	if s.st.directive != nil && s.st.directive.DeadlineUnix > 0 {
		cutDeadline = time.Unix(s.st.directive.DeadlineUnix, 0)
	}
	s.st.mu.Unlock()
	if !hasGPU || !hasCmd || !plugged || expectedRanks <= 0 {
		return cuda.GateHeldQuiesceOptions{}, false
	}
	return cuda.GateHeldQuiesceOptions{
		CutDeadline: cutDeadline,
		AllRanksHeld: func(ctx context.Context) bool {
			return s.allRanksStillGateHeld(ctx)
		},
	}, true
}

func (s *gangCutSession) allRanksStillGateHeld(ctx context.Context) bool {
	if s == nil || s.mgr == nil || s.st == nil {
		return false
	}
	if err := s.VerifyPlugged(ctx); err != nil {
		return false
	}
	s.st.mu.Lock()
	hasCmd := s.st.cmdPage != nil
	expectedRanks := s.st.lastAlignRanks
	dir := s.st.directive
	var (
		dirOK  bool
		target uint64
	)
	if dir != nil && dir.Gen == s.cutGen && (dir.Phase == gang.PhaseCutting || dir.Phase == gang.PhaseEscalating) {
		dirOK = true
		target = dir.Target
	}
	s.st.mu.Unlock()
	if !hasCmd || !dirOK || expectedRanks <= 0 {
		return false
	}
	scan := s.mgr.scanPodGateStatuses(ctx, s.pod)
	cur := scan.statuses
	if scan.incomplete || len(cur) < expectedRanks || !allRanksIdle(cur) {
		return false
	}
	for _, st := range cur {
		if st.Flags&(gang.GateFlagCmdUnmapped|gang.GateFlagsUnalignable) != 0 {
			return false
		}
		// PhaseCutting and PhaseEscalating are only entered after TargetSet is true,
		// so target == 0 is a real selected barrier target and must be checked.
		if st.Entered != target {
			return false
		}
	}
	return true
}

// RefreshSocketSnapshot re-samples established VIP sockets right before CRIU dump
// (after GPU quiesce and cgroup freeze) so transient control-link closures between
// peer plugging and freeze are logged and do not mask real dump/restore mismatches.
func (s *gangCutSession) RefreshSocketSnapshot() {
	if s == nil || s.manifest == nil || s.st == nil {
		return
	}
	s.st.mu.Lock()
	ns := s.st.netns
	selfVIP := s.st.vip
	s.st.mu.Unlock()
	if ns == nil || !selfVIP.IsValid() {
		return
	}
	peerSet := make(map[netip.Addr]struct{}, len(s.manifest.PeerVIPs))
	for _, raw := range s.manifest.PeerVIPs {
		if ip, err := netip.ParseAddr(strings.TrimSpace(raw)); err == nil && ip.Unmap().Is4() {
			peerSet[ip.Unmap()] = struct{}{}
		}
	}
	listSocks := dataplane.ListVIPSockets
	if s.mgr != nil && s.mgr.listVIPSocketsFn != nil {
		listSocks = s.mgr.listVIPSocketsFn
	}
	socks, err := listSocks(ns, selfVIP, peerSet)
	if err != nil {
		return
	}
	prevCount := s.manifest.SocketCount
	missing, extra := diffGangSocketTuples(s.manifest.SocketTuples, s.manifest.SocketTuplesTruncated, socks)
	tuples, truncated := formatGangSocketTuples(socks, maxCapturedGangSocketTuples)
	s.manifest.SocketCount = len(socks)
	s.manifest.SocketTuples = tuples
	s.manifest.SocketTuplesTruncated = truncated
	if (len(socks) != prevCount || len(missing) > 0 || len(extra) > 0) && s.mgr != nil && s.mgr.agent != nil {
		s.mgr.agent.log.Info("Refreshed gang VIP socket snapshot before CRIU dump after pre-freeze drift",
			"pod", s.pod.Name, "atPlug", prevCount, "atFreeze", len(socks),
			"closed", sampleGangSocketTuples(missing), "opened", sampleGangSocketTuples(extra))
	}
}

func formatGangSocketTuple(s dataplane.TCPSocket) string {
	return fmt.Sprintf("%s:%d->%s:%d", s.SrcIP.Unmap(), s.SrcPort, s.DstIP.Unmap(), s.DstPort)
}

func formatGangSocketTuples(socks []dataplane.TCPSocket, limit int) ([]string, bool) {
	if len(socks) == 0 || limit <= 0 {
		return nil, len(socks) > 0
	}
	out := make([]string, 0, len(socks))
	for _, s := range socks {
		out = append(out, formatGangSocketTuple(s))
	}
	sort.Strings(out)
	if len(out) > limit {
		return out[:limit], true
	}
	return out, false
}

func diffGangSocketTuples(expected []string, expectedTruncated bool, actual []dataplane.TCPSocket) (missing, extra []string) {
	if len(expected) == 0 {
		return nil, nil
	}
	expCounts := make(map[string]int, len(expected))
	for _, t := range expected {
		expCounts[t]++
	}
	actCounts := make(map[string]int, len(actual))
	for _, s := range actual {
		actCounts[formatGangSocketTuple(s)]++
	}
	for t, ec := range expCounts {
		for i := actCounts[t]; i < ec; i++ {
			missing = append(missing, t)
		}
	}
	if !expectedTruncated {
		for t, ac := range actCounts {
			for i := expCounts[t]; i < ac; i++ {
				extra = append(extra, t)
			}
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	return missing, extra
}

func sampleGangSocketTuples(tuples []string) []string {
	if len(tuples) <= maxReportedGangSocketTuples {
		return tuples
	}
	return tuples[:maxReportedGangSocketTuples]
}

// CaptureThreadAffinities records per-thread CPU affinity masks keyed by inner container TID
// into the gang manifest right before CRIU dump so restore can re-apply thread pinning.
func (s *gangCutSession) CaptureThreadAffinities(ctx context.Context) {
	if s == nil || s.manifest == nil || s.mgr == nil {
		return
	}
	pids := s.mgr.containerHostPIDs(ctx, s.pod)
	if len(pids) == 0 {
		return
	}
	aff, truncated, count, rootPID := captureThreadAffinitiesAt(gangProcRoot(), 0, pids, maxCapturedThreadAffinities, sysGetAffinity)
	s.manifest.ThreadAffinities = aff
	if len(aff) > 0 {
		s.manifest.CPUCount, s.manifest.NUMALayout = readHostCPUTopology(gangSysRoot())
	} else {
		s.manifest.CPUCount = 0
		s.manifest.NUMALayout = ""
	}
	if s.mgr.agent != nil {
		s.mgr.agent.log.Info("Captured gang thread CPU affinities before CRIU dump",
			"pod", s.pod.Name, "rootPID", rootPID, "hostPIDs", len(pids), "captured", count,
			"cpuCount", s.manifest.CPUCount, "numaLayout", s.manifest.NUMALayout, "truncated", truncated)
		if truncated {
			s.mgr.agent.log.Info("Warning: gang thread CPU affinity capture reached cap; remaining threads omitted",
				"pod", s.pod.Name, "captured", count, "cap", maxCapturedThreadAffinities)
		}
	}
}

// mappedGateLibrarySHA256 hashes the gate library file actually mapped inside an active container rank.
func (s *gangCutSession) mappedGateLibrarySHA256(ctx context.Context) (string, error) {
	pids := s.mgr.containerHostPIDs(ctx, s.pod)
	var lastErr error
	for _, pid := range pids {
		sum, err := s.mgr.statusReader.MapFileSHA256(pid)
		if err == nil && sum != "" {
			return sum, nil
		}
		if err != nil {
			lastErr = err
		}
	}
	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("no container rank maps %s", gang.GateLibName)
}

func isTerminalGangRPCStatus(code int) bool {
	return code == http.StatusConflict || code == http.StatusBadRequest ||
		code == http.StatusForbidden || code == http.StatusUnauthorized
}

// FinishCommitted reports MemberCommitted after the member Hibernaut CR holds lastSnapshotID,
// retrying transient failures with bounded exponential backoff across ctx's remaining budget.
// It returns (committed, terminal): (true, true) when confirmed (or when no gang cut generation
// is active), (false, true) on a terminal 4xx rejection (cached so later calls are no-ops), and
// (false, false) when ctx expires on transient errors (uncached so later retries can still run).
func (s *gangCutSession) FinishCommitted(ctx context.Context, snapshotID string) (committed bool, terminal bool) {
	if s == nil || s.cutGen == 0 {
		return true, true
	}
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	if s.finished {
		return s.committed, true
	}
	s.st.mu.Lock()
	ident := s.st.ident
	s.st.mu.Unlock()
	req := gang.ReportRequest{
		PodNamespace:   s.pod.Namespace,
		PodName:        s.pod.Name,
		ExpectedPodUID: string(s.pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.cutGen},
		State:          gang.MemberCommitted,
		SnapshotID:     snapshotID,
	}
	delay := gangCommitRetryBaseDelay
	for {
		_, code, err := s.mgr.reportAndApply(ctx, s.st, req)
		if err == nil && code == http.StatusOK {
			s.finished = true
			s.committed = true
			return true, true
		}
		if isTerminalGangRPCStatus(code) {
			s.finished = true
			s.committed = false
			return false, true
		}
		if ctx.Err() != nil {
			if s.mgr != nil && s.mgr.agent != nil {
				s.mgr.agent.log.Info("Exhausted retry budget reporting gang MemberCommitted; controller tick will reconcile",
					"pod", s.pod.Name, "snapshotID", snapshotID, "code", code, "error", err)
			}
			return false, false
		}
		sleepWithCtx(ctx, delay)
		if delay < gangCommitRetryMaxDelay {
			delay = min(delay*2, gangCommitRetryMaxDelay)
		}
	}
}

// FinishFailed reports MemberFailed when capture or upload fails after entering Cutting/Escalating.
func (s *gangCutSession) FinishFailed(ctx context.Context, detail string) {
	if s == nil || s.cutGen == 0 {
		return
	}
	s.finishMu.Lock()
	defer s.finishMu.Unlock()
	if s.finished {
		return
	}
	s.finished = true
	s.st.mu.Lock()
	ident := s.st.ident
	s.st.mu.Unlock()
	_, _, _ = s.mgr.reportAndApply(ctx, s.st, gang.ReportRequest{
		PodNamespace:   s.pod.Namespace,
		PodName:        s.pod.Name,
		ExpectedPodUID: string(s.pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.cutGen},
		State:          gang.MemberFailed,
		Detail:         detail,
	})
}
