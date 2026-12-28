// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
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
	"os"
	"strings"
	"sync"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) restorePodOnce(ctx context.Context, pod *corev1.Pod, contentUID string) {
	if pod == nil || len(pod.Spec.Containers) == 0 || a.refuseUnsupportedAgentPod(pod, "restore-preflight") {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	if a.restoredPods == nil {
		a.restoredPods = make(map[string]bool)
	}
	if a.activeRestores == nil {
		a.activeRestores = make(map[string]bool)
	}
	if a.resumedAt == nil {
		a.resumedAt = make(map[string]time.Time)
	}
	if a.restoredPods[uid] || a.activeRestores[uid] {
		a.mu.Unlock()
		return
	}
	a.activeRestores[uid] = true
	a.restoreWG.Add(1)
	delete(a.unlatchRestorePods, uid)
	delete(a.loggedPendingWait, uid)
	delete(a.loggedPendingResolved, uid)
	delete(a.restoreAttemptEpochs, uid)
	delete(a.healthyResetBackoff, uid)
	delete(a.healthyResetBaseline, uid)
	resetJob := a.cancelHealthyResetLocked(uid)
	a.mu.Unlock()
	a.finishCanceledHealthyReset(resetJob)

	latchRestored := false
	defer func() {
		a.mu.Lock()
		delete(a.activeRestores, uid)
		if a.unlatchRestorePods != nil && a.unlatchRestorePods[uid] {
			delete(a.unlatchRestorePods, uid)
			delete(a.restoredPods, uid)
			delete(a.restoredSnapshotID, uid)
			delete(a.restoreDoneInFlight, uid)
			delete(a.restoreAttemptEpochs, uid)
			delete(a.healthyResetBaseline, uid)
		} else if latchRestored {
			a.restoredPods[uid] = true
		}
		a.mu.Unlock()
		a.restoreWG.Done()
	}()

	if effectiveUID, skipTerminal := a.resolveControllerlessRestoreTarget(ctx, pod, contentUID); skipTerminal {
		latchRestored = true
		return
	} else if strings.TrimSpace(effectiveUID) != "" {
		contentUID = strings.TrimSpace(effectiveUID)
	}

	a.trackActiveRestoreSnapshot(contentUID, 1)
	defer a.trackActiveRestoreSnapshot(contentUID, -1)

	containerName := pod.Spec.Containers[0].Name
	alreadyRestored, checkErr := a.checkPodAlreadyRestored(ctx, pod)
	if checkErr != nil {
		a.log.Error(checkErr, "Transient Hibernaut CR lookup error before restore; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
		return
	}
	if alreadyRestored {
		latchRestored = true
		a.log.Info("Skipping duplicate restore after agent restart because pod was already restored", "pod", pod.Name, "contentUID", contentUID)
		resolvedTS := a.resolvePodRestoredAt(ctx, pod, nil)
		if resolvedTS.IsZero() {
			resolvedTS = time.Now()
		}
		actualSnapID := ""
		if trimmed := strings.TrimSpace(contentUID); trimmed != "" && !strings.HasPrefix(trimmed, pendingRestorePrefix) {
			actualSnapID = trimmed
		}
		if actualSnapID == "" {
			if podInfoID := a.readRestoredSnapshotIDFromPodInfo(ctx, pod); podInfoID != "" && podInfoID == a.resolveRestoredSnapshotIDFromCR(ctx, pod) {
				actualSnapID = podInfoID
			}
		}
		a.mu.Lock()
		a.resumedAt[uid] = resolvedTS
		if a.restoreDoneInFlight == nil {
			a.restoreDoneInFlight = make(map[string]bool)
		}
		a.restoreDoneInFlight[uid] = true
		a.mu.Unlock()
		a.gangMgr.markPodRestoreCompleted(ctx, pod)
		a.ensureRestoredContainerIdentityFromLivePod(ctx, pod, containerName)
		accepted := a.markPodRestoreDone(ctx, pod, actualSnapID)
		a.mu.Lock()
		if accepted && actualSnapID != "" {
			if a.restoredSnapshotID == nil {
				a.restoredSnapshotID = make(map[string]string)
			}
			a.restoredSnapshotID[uid] = actualSnapID
		}
		delete(a.restoreDoneInFlight, uid)
		a.mu.Unlock()
		return
	}

	handleRestoreAuthErr := func(authErr error) {
		var expErr *expiredRestoreSnapshotError
		if errors.As(authErr, &expErr) {
			buildExpiredStatusFields := func(phase, activePod, node string) (map[string]interface{}, string, string, string, string, []string, []agentExpiredSnapshotRef) {
				activePodUID := ""
				if activePod != "" {
					activePodUID = string(pod.UID)
				}
				fields := map[string]interface{}{
					"phase":                 phase,
					"activePod":             activePod,
					"activePodUID":          activePodUID,
					"currentNode":           node,
					"targetNode":            "",
					"lastColdRestartReason": authErr.Error(),
					"message":               authErr.Error(),
				}
				if !expErr.agentDetected {
					return fields, "", "", "", "", nil, nil
				}
				coldCount := a.getColdRestartCount(ctx, pod) + 1
				fields["coldRestartCount"] = coldCount
				fields["restoreTargetSnapshotID"] = ""
				fields["activeRestoreSnapshotID"] = ""
				fields["activeRestoreStartedAt"] = ""
				remainLast, remainLastBkt, remainPrev, remainPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)
				var smBefore *unstructured.Unstructured
				if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
					if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
						smBefore = fetched
					}
				}
				var excluded []string
				var expiredRefs []agentExpiredSnapshotRef
				expSnap := strings.TrimSpace(expErr.expiredSnapID)
				expSnapBkt := ""
				if strings.TrimSpace(remainLast) == expSnap && expSnap != "" {
					expSnapBkt = remainLastBkt
					remainLast = ""
					remainLastBkt = ""
					fields["lastSnapshotID"] = ""
					fields["snapshotBucket"] = ""
					fields["lastSnapshotCreatedAt"] = ""
				}
				if strings.TrimSpace(remainPrev) == expSnap && expSnap != "" {
					if expSnapBkt == "" {
						expSnapBkt = remainPrevBkt
					}
					remainPrev = ""
					remainPrevBkt = ""
					fields["previousSnapshotID"] = ""
					fields["previousSnapshotBucket"] = ""
					fields["previousSnapshotCreatedAt"] = ""
				}
				if expSnap != "" {
					excluded = append(excluded, expSnap)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: expSnap, bucket: expSnapBkt})
				}
				if remainLast == "" && remainPrev != "" {
					if maxAge := a.effectiveAgentMaxSnapshotAge(pod, smBefore); maxAge > 0 {
						prevCreated := a.resolveAgentSnapshotCreatedAt(ctx, pod, smBefore, remainPrev, remainPrevBkt, containerName)
						if isAgentSnapshotExpiredByAge(prevCreated, maxAge, time.Now().UTC()) {
							excluded = append(excluded, remainPrev)
							expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: remainPrev, bucket: remainPrevBkt})
							remainPrev = ""
							remainPrevBkt = ""
							fields["previousSnapshotID"] = ""
							fields["previousSnapshotBucket"] = ""
							fields["previousSnapshotCreatedAt"] = ""
						}
					}
				}
				return fields, remainLast, remainLastBkt, remainPrev, remainPrevBkt, excluded, expiredRefs
			}
			if pod.Annotations[annEntrypointContainer] == "true" {
				fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Migrating (ColdRestart)", "", "")
				if isControllerlessKindPod(pod) {
					coldMsg := fmt.Sprintf("%s; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
						authErr.Error(), pod.Name)
					fields["message"] = coldMsg
					a.log.Info("Snapshot expired by maxSnapshotAge before restore on controllerless ENTRYPOINT-only container; failing placeholder without deleting pod",
						"pod", pod.Name, "contentUID", contentUID)
					sentinelConfirmed := pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
					if !sentinelConfirmed {
						if a.rt == nil {
							a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, coldMsg)
							sentinelConfirmed = true
						} else {
							if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
								if placeholderPID, _, pErr := a.rt.ResolveContainer(ctx, cid); pErr == nil && placeholderPID > 0 {
									if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(coldMsg+"\n")); wErr == nil {
										sentinelConfirmed = true
									}
								}
							}
							if !sentinelConfirmed {
								a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, coldMsg)
								sentinelConfirmed = a.podHasTerminalControlSentinel(ctx, pod)
							}
						}
					}
					if !sentinelConfirmed {
						a.log.Info("Container not yet ready to receive RestoreFailedFile for expired snapshot on controllerless ENTRYPOINT-only container; leaving pod unlatched to retry",
							"pod", pod.Name, "contentUID", contentUID)
						return
					}
					latchRestored = true
					sm := a.updateHibernaut(ctx, pod, fields, false)
					if expErr.agentDetected {
						metrics.Default().RecordColdRestart("restore")
						events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, coldMsg,
							a.eventRefsForPod(ctx, pod, sm)...)
						a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
					}
					return
				}
				latchRestored = true
				a.log.Info("Snapshot expired by maxSnapshotAge before restore on ENTRYPOINT-only container; recreating pod from step 0",
					"pod", pod.Name, "contentUID", contentUID)
				sm := a.updateHibernaut(ctx, pod, fields, false)
				if expErr.agentDetected {
					metrics.Default().RecordColdRestart("restore")
					events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, authErr.Error(),
						a.eventRefsForPod(ctx, pod, sm)...)
					a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
					a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
				}
				a.disownAndDeletePod(ctx, pod)
				return
			}
			a.log.Info("Snapshot expired by maxSnapshotAge before restore; triggering in-place ColdRestart from step 0",
				"pod", pod.Name, "contentUID", contentUID)
			if a.rt != nil {
				if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
					if crErr := a.prepareInPlaceColdRestart(ctx, pod, cid, authErr.Error(), false); crErr == nil {
						latchRestored = true
						fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Running (ColdRestart)", pod.Name, a.effectiveNodeName())
						sm := a.updateHibernaut(ctx, pod, fields, false)
						if expErr.agentDetected {
							metrics.Default().RecordColdRestart("restore")
							events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, authErr.Error(),
								a.eventRefsForPod(ctx, pod, sm)...)
							a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Running (ColdRestart)", excluded...)
							a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
						}
						return
					} else {
						if !isControllerlessKindPod(pod) && ctx.Err() == nil && !errors.Is(crErr, context.Canceled) && !errors.Is(crErr, context.DeadlineExceeded) {
							latchRestored = true
							a.log.Error(crErr, "In-place ColdRestart after snapshot expiration failed on controller-owned pod; recreating pod from step 0",
								"pod", pod.Name, "contentUID", contentUID)
							fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Migrating (ColdRestart)", "", "")
							coldMsg := fmt.Sprintf("%s and in-place ColdRestart setup failed (%v); recreating pod %s from step 0", authErr.Error(), crErr, pod.Name)
							fields["message"] = coldMsg
							sm := a.updateHibernaut(ctx, pod, fields, false)
							if expErr.agentDetected {
								metrics.Default().RecordColdRestart("restore")
								events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, coldMsg,
									a.eventRefsForPod(ctx, pod, sm)...)
								a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
								a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
							}
							a.disownAndDeletePod(ctx, pod)
							return
						}
						a.log.Error(crErr, "In-place ColdRestart after snapshot expiration failed; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
						return
					}
				}
			}
			a.log.Info("Container not yet ready for in-place ColdRestart after snapshot expiration; retrying", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		if isUnauthorizedRestoreSnapshotError(authErr) {
			a.log.Error(authErr, "Rejected unauthorized restore-from annotation on Pod", "pod", pod.Name, "contentUID", contentUID)
			if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				latchRestored = true
				return
			}
			if a.rt == nil {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, authErr.Error())
				latchRestored = true
				return
			}
			if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
				if placeholderPID, _, pErr := a.rt.ResolveContainer(ctx, cid); pErr == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(authErr.Error()+"\n")); wErr == nil {
						latchRestored = true
						return
					} else {
						a.log.Error(wErr, "Failed writing RestoreFailedFile for rejected restore-from annotation; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
						return
					}
				}
			}
			if a.podHasTerminalControlSentinel(ctx, pod) {
				latchRestored = true
				return
			}
			a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, authErr.Error())
			if a.podHasTerminalControlSentinel(ctx, pod) {
				latchRestored = true
				return
			}
			a.log.Info("Container not yet ready to receive RestoreFailedFile for rejected restore-from annotation; retrying", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		a.log.Error(authErr, "Transient Hibernaut CR lookup error during restore authorization; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
	}

	// Cross-check restore-from against the owning Hibernaut CR's authorized
	// snapshot IDs before staging or restoring any checkpoint.
	if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, contentUID); authErr != nil {
		handleRestoreAuthErr(authErr)
		return
	}

	snapBucket := a.resolveCommittedSnapshotBucket(ctx, pod, contentUID)
	stopRestoreHeartbeat := a.startPodRestoreHeartbeatLoop(ctx, pod, containerName)
	defer stopRestoreHeartbeat()

	// Acquire the regional restore bandwidth slot BEFORE starting the per-attempt
	// restoreTimeout clock, and never increment restoreAttempts while queued for a slot.
	slotQueueTimeoutSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS", 1800)
	slotWaitCtx, cancelSlotWait := context.WithTimeout(ctx, time.Duration(slotQueueTimeoutSec)*time.Second)
	releaseSlot, slotErr := a.waitForRestoreSlot(slotWaitCtx, pod, contentUID)
	cancelSlotWait()
	if slotErr != nil {
		if errors.Is(slotErr, errRestorePodTerminatedInQueue) {
			latchRestored = true
			a.log.Info("Pod deleted or terminated while queued for regional restore slot; aborting restore cleanly", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		if isPermanentControllerActionError(slotErr) {
			a.log.Error(slotErr, "Controller rejected restore-slot request; leaving pod unlatched without burning restoreAttempts", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		a.log.Info("Restore slot wait interrupted or timed out before execution started; leaving pod unlatched to retry without burning restoreAttempts",
			"pod", pod.Name, "contentUID", contentUID, "error", slotErr.Error())
		return
	}
	defer releaseSlot()

	// Re-verify snapshot authorization AFTER returning from waitForRestoreSlot so snapshots
	// that expired, became exhausted, or were superseded while queued never start restoring.
	if postSlotAuthErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, contentUID); postSlotAuthErr != nil {
		releaseSlot()
		handleRestoreAuthErr(postSlotAuthErr)
		return
	}

	if a.isAgentShutdownRestoreInterruption(ctx, nil) {
		releaseSlot()
		a.log.Info("Agent shutting down before entering Restoring phase; leaving pod unlatched for replacement agent",
			"pod", pod.Name, "contentUID", contentUID)
		return
	}

	isShutdownHandoff := false
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		preCtx, cancelPre := context.WithTimeout(ctx, 3*time.Second)
		preSM, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(preCtx, target.HibernautName, metav1.GetOptions{})
		cancelPre()
		if gErr != nil && !apierrors.IsNotFound(gErr) {
			releaseSlot()
			a.log.Error(gErr, "Transient live Hibernaut lookup error before entering Restoring phase; leaving pod unlatched to retry",
				"pod", pod.Name, "contentUID", contentUID)
			return
		}
		if gErr == nil && isAgentShutdownHandoffForPod(preSM, pod) {
			isShutdownHandoff = true
			if expired, expReason := hasHandoffPodOutlivedStartupWindow(pod, containerName, time.Now()); expired {
				latchRestored = true
				releaseSlot()
				a.log.Info("Kept restore handoff pod outlived startup window during agent rollout; classifying as interruption",
					"pod", pod.Name, "contentUID", contentUID, "reason", expReason)
				preemptActive := a.isPreemptionOrShutdownActive(ctx)
				expErr := errors.New(expReason)
				a.handlePreRestoreFailureWithGang(ctx, pod, "", contentUID, containerName, "0s", expErr, expErr, preemptActive, false, !preemptActive, false)
				return
			}
		}
	}

	start := time.Now()
	restoreBudget := a.computeRestoreDownloadTimeout(ctx, pod, snapBucket, contentUID, containerName)
	restoreCtx, cancelRestore := context.WithTimeout(ctx, restoreBudget)
	defer cancelRestore()

	// Only honor node-operator-configured Restore.SkipCompatCheck; never allow
	// untrusted pod annotations to bypass GPU/driver/kernel compatibility validation.
	skipCompat := a.cfg.Restore.SkipCompatCheck
	autoDedup := a.isAutoDedupEnabled(pod)

	nodeName := a.effectiveNodeName()
	startMsg := fmt.Sprintf("Restoring snapshot %s into pod %s on node %s", contentUID, pod.Name, nodeName)
	restoreLogMsg := "Starting CRIU + CUDA restore"
	if a.isCPUNodeClass() || !workload.PodRequestsGPUs(pod) {
		restoreLogMsg = "Starting CRIU CPU restore"
	}
	a.log.Info(restoreLogMsg, "pod", pod.Name, "contentUID", contentUID, "bucket", snapBucket, "node", nodeName, "restoreBudget", restoreBudget.String())
	statusCtx, cancelStatus := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	startFields := map[string]interface{}{
		"phase":                   "Restoring",
		"containerName":           containerName,
		"activePod":               pod.Name,
		"activePodUID":            string(pod.UID),
		"currentNode":             nodeName,
		"targetNode":              "",
		"kueueEvicted":            false,
		"activeRestoreSnapshotID": contentUID,
		"activeRestoreStartedAt":  time.Now().UTC().Format(time.RFC3339),
		"message":                 startMsg,
	}
	if !isShutdownHandoff {
		startFields["failureReason"] = ""
	}
	smStart, startErr := a.updateHibernautWithStatus(statusCtx, pod, startFields, false)
	var smStartPhase string
	if smStart != nil {
		smStartPhase, _, _ = unstructured.NestedString(smStart.Object, "status", "phase")
		smStartPhase = strings.TrimSpace(smStartPhase)
	}
	if startErr != nil || smStartPhase == "Failed" || smStartPhase == "Completed" {
		cancelStatus()
		releaseSlot()
		if smStartPhase == "Failed" || smStartPhase == "Completed" {
			a.log.Info("Aborting restore before persisting WorkloadState because Hibernaut transitioned to terminal phase",
				"pod", pod.Name, "contentUID", contentUID, "phase", smStartPhase)
			if smStartPhase == "Failed" {
				smMsg, _, _ := unstructured.NestedString(smStart.Object, "status", "message")
				handleRestoreAuthErr(&unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("Hibernaut transitioned to terminal phase %s (%s)", smStartPhase, cmp.Or(strings.TrimSpace(smMsg), "terminal state")),
				})
			} else {
				latchRestored = true
			}
			return
		}
		a.log.Error(startErr, "Aborting restore before persisting WorkloadState because Hibernaut status update was rejected",
			"pod", pod.Name, "contentUID", contentUID)
		if isPermanentControllerActionError(startErr) || apierrors.IsForbidden(startErr) {
			handleRestoreAuthErr(&unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("Hibernaut status update rejected before restore start: %w", startErr),
			})
		}
		return
	}
	if smStart != nil {
		lastID, _, _ := unstructured.NestedString(smStart.Object, "status", "lastSnapshotID")
		lastBkt, _, _ := unstructured.NestedString(smStart.Object, "status", "snapshotBucket")
		prevID, _, _ := unstructured.NestedString(smStart.Object, "status", "previousSnapshotID")
		prevBkt, _, _ := unstructured.NestedString(smStart.Object, "status", "previousSnapshotBucket")
		if strings.TrimSpace(lastID) == "" {
			lastID = contentUID
			lastBkt = snapBucket
		}
		savedStart, savedOK := a.persistWorkloadStateWithResult(statusCtx, pod, smStart, containerName, lastID, lastBkt, prevID, prevBkt, "Restoring", workloadStatePersistOpts{})
		if savedOK && savedStart != nil && savedStart.Ext != nil && strings.TrimSpace(savedStart.HMACV2) != "" {
			attemptBkt := strings.TrimSpace(lastBkt)
			if contentUID != "" && contentUID == strings.TrimSpace(prevID) && contentUID != strings.TrimSpace(lastID) {
				attemptBkt = strings.TrimSpace(prevBkt)
			}
			attemptNum, _, _ := unstructured.NestedInt64(smStart.Object, "status", "restoreAttempts")
			wsRecBkt := savedStart.SnapshotBucket
			if contentUID != "" && contentUID == strings.TrimSpace(savedStart.PreviousSnapshotID) && contentUID != strings.TrimSpace(savedStart.LastSnapshotID) {
				wsRecBkt = savedStart.PreviousSnapshotBucket
			}
			var startSlot gcsstore.WorkloadStateSlot
			if s, found := findAgentWorkloadStateSlot(savedStart.Ext, contentUID, attemptBkt, attemptBkt, wsRecBkt); found {
				startSlot = s
			}
			a.recordRestoreAttemptEpochWithSlot(uid, string(smStart.GetUID()), contentUID, attemptBkt, attemptNum, savedStart.Ext.ResetEpoch, &startSlot)
		} else {
			a.clearRestoreAttemptEpoch(uid)
		}
	}
	events.Emit(statusCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonRestoreStarted, startMsg,
		a.eventRefsForPod(statusCtx, pod, smStart)...)
	cancelStatus()

	// Fetch and HMAC-verify ~4 KiB manifest.yaml to enforce securityFingerprint matching
	// (always, even when skipCompat is enabled) and host-level compatibility checks
	// BEFORE launching any parallel 64 MiB chunk downloads!
	if a.gcsClient != nil {
		earlyCompatErr := a.preflightRemoteManifestCompatibilityForPodWithSM(restoreCtx, pod, smStart, a.clientForPodAndBucket(pod, snapBucket), contentUID, containerName)
		if earlyCompatErr != nil && (isIncompatibleOrStuckRestoreError(earlyCompatErr) || strings.Contains(strings.ToLower(earlyCompatErr.Error()), "hmac")) {
			latchRestored = true
			releaseSlot()
			var earlyCID string
			if getFallbackPolicy(pod) != workload.FallbackColdRestart && a.rt != nil {
				earlyCID, _ = resolvePodContainerID(restoreCtx, a.rt, pod, containerName)
			}
			duration := time.Since(start).Round(time.Millisecond).String()
			a.log.Error(earlyCompatErr, "Preflight remote manifest compatibility gate refused restore before chunk download",
				"pod", pod.Name, "contentUID", contentUID, "duration", duration)
			preemptActive := !isIncompatibleOrStuckRestoreError(earlyCompatErr) && a.isPreemptionOrShutdownActive(ctx)
			a.handlePreRestoreFailureWithGang(ctx, pod, earlyCID, contentUID, containerName, duration, earlyCompatErr, earlyCompatErr, preemptActive, !preemptActive, false, false)
			return
		} else if earlyCompatErr != nil && !a.isPreemptionOrShutdownActive(ctx) && a.isAgentShutdownRestoreInterruption(ctx, earlyCompatErr) {
			releaseSlot()
			duration := time.Since(start).Round(time.Millisecond).String()
			kept := a.handlePreRestoreFailureWithGang(ctx, pod, "", contentUID, containerName, duration, earlyCompatErr, earlyCompatErr, false, false, true, true)
			latchRestored = !kept
			return
		}
	}

	// Overlap container ID resolution with GCS snapshot download (or join in-flight PodPending pre-stage).
	type dlResult struct {
		stats      gcsstore.TransferStats
		usedBucket string
		joined     bool
		err        error
	}
	var dlCh chan dlResult
	if a.gcsClient != nil {
		dlCh = make(chan dlResult, 1)
		go func() {
			stats, usedBkt, joined, dlErr := a.downloadSnapshotShared(restoreCtx, pod, snapBucket, contentUID, containerName)
			dlCh <- dlResult{stats: stats, usedBucket: usedBkt, joined: joined, err: dlErr}
		}()
	}

	pollTimeout := restoreContainerPollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 45 * time.Second
	}
	pollInterval := restoreContainerPollInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	pollStart := time.Now()
	pollDeadline := pollStart.Add(pollTimeout)
	extendedForInit := false
	var containerID string
	if a.rt != nil {
		for {
			id, err := resolvePodContainerID(restoreCtx, a.rt, pod, containerName)
			if err == nil && id != "" {
				containerID = id
				break
			}
			if time.Now().After(pollDeadline) {
				if !extendedForInit && a.clientset != nil && restoreCtx.Err() == nil {
					if livePod, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(restoreCtx, pod.Name, metav1.GetOptions{}); gErr == nil && podInitContainersStillRunning(livePod) {
						extendedForInit = true
						pollDeadline = time.Now().Add(pollTimeout)
					} else {
						break
					}
				} else {
					break
				}
			}
			if sleepAgentWithContext(restoreCtx, pollInterval) != nil {
				break
			}
		}
	}
	if containerID == "" {
		a.log.Error(nil, "Timed out waiting for container ID during restore; leaving pod unlatched to retry", "pod", pod.Name, "pollTimeout", pollTimeout.String())
		cancelRestore()
		a.cancelSharedDownload(contentUID, containerName)
		if dlCh != nil {
			res := <-dlCh
			if res.err != nil && a.gcsClient != nil && a.cfg != nil {
				gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, a.gcsClient.EphemeralStagingBasePath, contentUID)
			}
		}
		releaseSlot()
		duration := time.Since(start).Round(time.Millisecond).String()
		if !a.isPreemptionOrShutdownActive(ctx) && a.isAgentShutdownRestoreInterruption(ctx, nil) {
			shutErr := errors.New("agent shutting down while waiting for container ID")
			if ctx.Err() != nil {
				shutErr = fmt.Errorf("agent shutting down while waiting for container ID: %w", ctx.Err())
			}
			kept := a.handlePreRestoreFailureWithGang(ctx, pod, "", contentUID, containerName, duration, shutErr, shutErr, false, false, true, true)
			latchRestored = !kept
			return
		}
		if isShutdownHandoff {
			checkPod := pod
			if a.clientset != nil && pod.Name != "" {
				checkCtx, cancelCheck := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				if live, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(checkCtx, pod.Name, metav1.GetOptions{}); gErr == nil && live != nil {
					checkPod = live
				}
				cancelCheck()
			}
			if expired, expReason := hasHandoffPodOutlivedStartupWindow(checkPod, containerName, time.Now()); expired {
				latchRestored = true
				preemptActive := a.isPreemptionOrShutdownActive(ctx)
				expErr := errors.New(expReason)
				a.handlePreRestoreFailureWithGang(ctx, pod, "", contentUID, containerName, duration, expErr, expErr, preemptActive, false, !preemptActive, false)
				return
			}
		}
		a.clearActiveRestoreLease(ctx, pod)
		return
	}

	latchRestored = true
	// Clean up staged tmpfs artifacts asynchronously once this terminal restore attempt completes.
	defer a.cleanupLocalSnapshotAsync(contentUID, containerName)
	if rtErr := a.verifyContainerRuntimeAllowedWithErr(restoreCtx, pod, containerID, "restore"); rtErr != nil {
		cancelRestore()
		a.cancelSharedDownload(contentUID, containerName)
		if dlCh != nil {
			<-dlCh
		}
		releaseSlot()
		duration := time.Since(start).Round(time.Millisecond).String()
		if isUnsupportedRuntimeError(rtErr) {
			a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, rtErr, rtErr, false, true, false, false)
		} else {
			preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, rtErr, true)
			kept := a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, rtErr, rtErr, preemptActive, countAttempt, agentShutdown, keepPod)
			latchRestored = !kept
		}
		return
	}
	a.logRestoreNodeBringUpTimeline(restoreCtx, pod, containerName, contentUID, time.Now())

	req := executor.RestoreRequest{
		ContentUID:               contentUID,
		BasePath:                 a.cfg.Storage.BasePath,
		ContainerID:              containerID,
		StartedAt:                start,
		PodName:                  pod.Name,
		PodNamespace:             pod.Namespace,
		TargetPodIP:              pod.Status.PodIP,
		TargetPodIPs:             podStatusIPs(pod),
		ArtifactContainerName:    containerName,
		DestinationContainerName: containerName,
		PodEmptyDirMounts:        podEmptyDirMountSpecs(pod, containerName),
		SkipCompatCheck:          skipCompat,
		WithoutProxy:             false,
		AutoDedup:                autoDedup,
		Clientset:                a.clientset,
		BeforeCUDARestore: func(hookCtx context.Context) func() {
			if a.isCPUNodeClass() {
				return nil
			}
			return a.ensureNVMLPauseManager().PauseForPhase(hookCtx, "restore", pod)
		},
	}

	var gotDlRes bool
	var dlRes dlResult
	if dlCh != nil {
		select {
		case dlRes = <-dlCh:
			gotDlRes = true
		default:
			manifestClient := a.clientForPodAndBucket(pod, snapBucket)
			manifestBytes, mErr := manifestClient.DownloadManifestBytes(restoreCtx, contentUID, containerName)
			if mErr != nil && manifestClient.Bucket != a.gcsClient.Bucket {
				manifestBytes, mErr = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(restoreCtx, contentUID, containerName)
			}
			if mErr == nil && len(manifestBytes) > 0 {
				if parsedManifest, pErr := types.ParseManifest(manifestBytes); pErr == nil {
					earlyErr := a.verifyManifestCompatibilityWithSM(restoreCtx, pod, parsedManifest, skipCompat, smStart)
					if earlyErr == nil && !skipCompat && a.rt != nil {
						earlyErr = executor.PreflightManifestCompatibility(restoreCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, parsedManifest)
					}
					if earlyErr != nil {
						cancelRestore()
						a.cancelSharedDownload(contentUID, containerName)
						<-dlCh
						releaseSlot()
						duration := time.Since(start).Round(time.Millisecond).String()
						a.log.Error(earlyErr, "Early manifest compatibility gate refused restore and aborted in-flight GCS download (Step 2c)", "pod", pod.Name, "contentUID", contentUID)
						preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, earlyErr, true)
						kept := a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, earlyErr, earlyErr, preemptActive, countAttempt, agentShutdown, keepPod)
						latchRestored = !kept
						return
					}
				}
			}
		}
	}

	usedBucket := snapBucket
	downloadSummary := ""
	var restoreDownloadedBytes int64
	if dlCh != nil {
		if !gotDlRes {
			dlRes = <-dlCh
		}
		releaseSlot()
		if dlRes.err != nil {
			duration := time.Since(start).Round(time.Millisecond).String()
			a.log.Error(dlRes.err, "Parallel GCS download failed", "pod", pod.Name, "contentUID", contentUID)
			preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, dlRes.err, true)
			kept := a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, dlRes.err, fmt.Errorf("%s download failed: %w", storageLabelForClient(a.gcsClient), dlRes.err), preemptActive, countAttempt, agentShutdown, keepPod)
			latchRestored = !kept
			return
		}
		if dlRes.usedBucket != "" {
			usedBucket = dlRes.usedBucket
		}
		stats := dlRes.stats
		prestageHit := false
		if stats.TotalBytes == 0 {
			if preInfo, ok := a.popPrestagedInfo(contentUID, containerName); ok {
				stats = preInfo.stats
				if preInfo.usedBucket != "" {
					usedBucket = preInfo.usedBucket
				}
				prestageHit = true
			}
		}
		restoreDownloadedBytes = stats.TotalBytes
		if stats.Duration > 0 {
			metrics.Default().ObservePhaseDuration("restore", "gcs_download", stats.Duration.Seconds())
		}
		storageLabel := "GCS"
		storageScheme := "gs"
		if a.gcsClient != nil && a.gcsClient.IsS3() {
			storageLabel = "S3"
			storageScheme = "s3"
		}
		if stats.TotalBytes > 0 {
			mb := float64(stats.TotalBytes) / (1024.0 * 1024.0)
			modeLabel := storageLabel + " parallel download"
			if prestageHit || dlRes.joined {
				modeLabel = storageLabel + " pre-staged download"
			}
			if usedBucket != "" {
				downloadSummary = fmt.Sprintf(" [%s: %.1f MiB across %d chunks in %s (%.1f MiB/s) from %s://%s]",
					modeLabel, mb, stats.TotalChunks, stats.Duration.Round(time.Millisecond), stats.ThroughputMBps, storageScheme, usedBucket)
			} else {
				downloadSummary = fmt.Sprintf(" [%s: %.1f MiB across %d chunks in %s (%.1f MiB/s)]",
					modeLabel, mb, stats.TotalChunks, stats.Duration.Round(time.Millisecond), stats.ThroughputMBps)
			}
		} else if usedBucket != "" {
			downloadSummary = fmt.Sprintf(" [%s staged/live-tailed locally from %s://%s]", storageLabel, storageScheme, usedBucket)
		}
	} else {
		releaseSlot()
	}

	if compatErr := a.verifyRestoreCompatibilityWithSM(restoreCtx, pod, contentUID, containerName, skipCompat, smStart); compatErr != nil {
		duration := time.Since(start).Round(time.Millisecond).String()
		a.log.Error(compatErr, "Compatibility gate refused restore", "pod", pod.Name, "contentUID", contentUID)
		preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, compatErr, true)
		kept := a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, compatErr, compatErr, preemptActive, countAttempt, agentShutdown, keepPod)
		latchRestored = !kept
		return
	}
	a.checkAndWarnDNSResolverDrift(restoreCtx, pod, containerID, contentUID, containerName, smStart)

	_ = gcsstore.InvalidateStagedMarker(a.cfg.Storage.BasePath, contentUID, containerName)

	var elevatedRestoreMemcg []memcgElevationEntry
	var cleanupRestoreMemcgOnce sync.Once
	cleanupRestoreMemcg := func() {
		cleanupRestoreMemcgOnce.Do(func() {
			a.reclaimAndRestoreElevatedMemcg(pod, elevatedRestoreMemcg)
		})
	}

	gangRestore, gangBeforeErr := a.gangBeforeRestore(restoreCtx, pod, contentUID, containerName)
	if gangBeforeErr != nil {
		cleanupRestoreMemcg()
		stopRestoreHeartbeat()
		duration := time.Since(start).Round(time.Millisecond).String()
		a.log.Error(gangBeforeErr, "Gang pre-restore check failed", "pod", pod.Name, "duration", duration)
		preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, gangBeforeErr, true)
		kept := a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, gangBeforeErr, fmt.Errorf("gang pre-restore failed: %w", gangBeforeErr), preemptActive, countAttempt, agentShutdown, keepPod)
		latchRestored = !kept
		return
	}

	defer gangRestore.Close()
	req.DeferredResume = gangRestore.DeferredResume()

	barrierCtx := ctx
	execCtx := restoreCtx
	if gangRestore != nil {
		gangRestore.isShutdownHandoff = isShutdownHandoff
		if gangRestore.proxyWaitStartedAt.IsZero() {
			gangRestore.proxyWaitStartedAt = start
		}
		var cancelBarrier context.CancelFunc
		barrierCtx, cancelBarrier = gangRestore.newBarrierContext(ctx)
		defer cancelBarrier()
		if stageErr := gangRestore.WaitForRestoreGo(barrierCtx); stageErr != nil {
			stopRestoreHeartbeat()
			duration := time.Since(start).Round(time.Millisecond).String()
			a.log.Error(stageErr, "Gang staged restore barrier failed", "pod", pod.Name, "duration", duration)
			kept := a.handleGangStagedWaitFailure(ctx, pod, containerID, contentUID, containerName, duration, isShutdownHandoff, stageErr)
			latchRestored = !kept
			return
		}
		var cancelExec context.CancelFunc
		execCtx, cancelExec = context.WithTimeout(ctx, restoreBudget)
		defer cancelExec()
	}

	if a.shouldRelaxMemcgOnEvacuate(pod) {
		elevatedRestoreMemcg = a.elevateMemcgForRestore(execCtx, pod, containerID, contentUID, containerName, restoreDownloadedBytes)
		defer cleanupRestoreMemcg()
	}

	res, err := restoreExecutorFn(execCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, a.mounter)
	recordRestorePhaseMetrics(res.Phases)
	duration := time.Since(start).Round(time.Millisecond).String()
	if err != nil {
		if executor.IsPostCRIUSecurityFailure(err) {
			_ = a.enforcePostCRIUCgroupKillBackstop(execCtx, pod, containerID, err)
		}
		if gangRestore.DeferredResume() {
			a.killDeferredStoppedContainer(ctx, pod, containerID)
		}
		cleanupRestoreMemcg()
		stopRestoreHeartbeat()
		a.log.Error(err, "Restore failed", "pod", pod.Name, "duration", duration)
		preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, err, false)
		if gangRestore != nil {
			unchargedBarrier := !countAttempt && !preemptActive && !agentShutdown && isGangUnchargedBarrierError(err)
			cpuFeatRetryable := a.isRetryableZeroGPUCPUFeaturesGangMismatch(ctx, pod, err)
			snapValid := cpuFeatRetryable || (!isGangNonRetryableRestoreError(err) &&
				(unchargedBarrier || !a.isGangRestoreAttemptTerminal(ctx, pod, preemptActive || agentShutdown || !countAttempt)))
			gangRestore.AbortBeforeRestore(ctx, err.Error(), snapValid)
		}
		a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("restore failed after %s: %w", duration, err), false, preemptActive, countAttempt, agentShutdown, keepPod)
		return
	}
	cleanupRestoreMemcg()
	if gangRestore != nil {
		gangRestore.bindPlaceholderHostPID(res.PlaceholderHostPID)
	}
	if gangAfterErr := gangRestore.AfterRestore(barrierCtx, 0); gangAfterErr != nil { // resolved inside containerHostPIDs; res.RestoredPID is container-PIDNS
		if gangRestore.DeferredResume() {
			a.killDeferredStoppedContainer(ctx, pod, containerID)
		} else if a.rt != nil {
			termCtx, termCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			_ = a.rt.TerminateContainer(termCtx, containerID)
			termCancel()
		}
		cleanupRestoreMemcg()
		stopRestoreHeartbeat()
		duration = time.Since(start).Round(time.Millisecond).String()
		a.log.Error(gangAfterErr, "Gang post-restore barrier failed", "pod", pod.Name, "duration", duration)
		preemptActive, agentShutdown, countAttempt, keepPod := a.classifyGangPostRestoreFailure(ctx, pod, containerName, isShutdownHandoff, gangAfterErr)
		a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("gang post-restore failed after %s: %w", duration, gangAfterErr), false, preemptActive, countAttempt, agentShutdown, keepPod)
		return
	}
	cleanupRestoreMemcg()
	stopRestoreHeartbeat()

	podInfoJSON := fmt.Sprintf(`{"pod":%q,"node":%q,"restored_from":%q,"restore_duration":%q,"restored_at_unix":%d}`+"\n",
		pod.Name, a.cfg.NodeName, contentUID, duration, time.Now().Unix())
	_ = writeControlSentinelFn(res.PlaceholderHostPID, "pod-info.json", []byte(podInfoJSON))

	contents := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: res.RestoredPID})
	if err := writeControlSentinelFn(res.PlaceholderHostPID, podcontract.RestoreCompleteFile, contents); err != nil {
		if a.confirmRestoredContainerCleanExitZeroOnSentinelGone(ctx, containerID, err) {
			a.log.Info("Restored workload exited cleanly (exitCode=0) before restore-complete sentinel write; treating restore as succeeded",
				"pod", pod.Name, "containerID", containerID, "restoredPID", res.RestoredPID, "duration", duration, "sentinelErr", err.Error())
		} else {
			a.log.Error(err, "Failed to write restore-complete sentinel", "pod", pod.Name)
			if gangRestore.DeferredResume() {
				a.killDeferredStoppedContainer(ctx, pod, containerID)
			}
			preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, err, false)
			a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("write restore-complete sentinel: %w", err), false, preemptActive, countAttempt, agentShutdown, keepPod)
			return
		}
	}

	a.log.Info("Restore succeeded", "pod", pod.Name, "restoredPID", res.RestoredPID, "duration", duration)
	a.mu.Lock()
	a.resumedAt[uid] = time.Now()
	if strings.TrimSpace(contentUID) != "" && !strings.HasPrefix(strings.TrimSpace(contentUID), pendingRestorePrefix) {
		if a.restoredSnapshotID == nil {
			a.restoredSnapshotID = make(map[string]string)
		}
		a.restoredSnapshotID[uid] = strings.TrimSpace(contentUID)
	}
	if a.restoreDoneInFlight == nil {
		a.restoreDoneInFlight = make(map[string]bool)
	}
	a.restoreDoneInFlight[uid] = true
	a.mu.Unlock()
	a.recordRestoredContainerIdentity(pod, containerID)

	doneCtx, cancelDone := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelDone()
	a.markPodRestoreDone(doneCtx, pod, contentUID)
	a.mu.Lock()
	delete(a.restoreDoneInFlight, uid)
	a.mu.Unlock()

	var curSM *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(doneCtx, target.HibernautName, metav1.GetOptions{}); gErr == nil && fetched != nil {
			curSM = fetched
		}
	}
	curLastID, _, curPrevID, curPrevBkt, _ := extractCommittedAndPreviousSnapshotInfo(curSM)
	var existingHostFaultRaw []interface{}
	if curSM != nil {
		existingHostFaultRaw, _, _ = unstructured.NestedSlice(curSM.Object, "status", "hostFaultRestoreNodes")
	}
	prunedHostFaultNodes := pruneHostFaultRestoreNodesOnSuccess(existingHostFaultRaw, nodeName, time.Now().UTC())
	resumedMsg := fmt.Sprintf("Resumed from snapshot %s on node %s in %s (PID %d)%s", contentUID, nodeName, duration, res.RestoredPID, downloadSummary)
	metrics.Default().ObserveRestore(time.Since(start).Seconds())
	// Keep restoreAttempts and restoreInterruptions intact on Resumed until the
	// >= 60s healthy post-restore window in ensureRunningStatus so an immediate
	// post-restore crash retains its pre-resume retry baseline.
	statusUpdate := map[string]interface{}{
		"phase":                   "Resumed",
		"failureReason":           "",
		"containerName":           containerName,
		"activePod":               pod.Name,
		"activePodUID":            string(pod.UID),
		"currentNode":             nodeName,
		"targetNode":              "",
		"preemptedNode":           "",
		"kueueEvicted":            false,
		"restoreTargetSnapshotID": "",
		"exhaustedSnapshotID":     "",
		"activeRestoreSnapshotID": "",
		"activeRestoreStartedAt":  "",
		"hostFaultRestoreNodes":   prunedHostFaultNodes,
		"lastRestoreDuration":     duration,
		"message":                 resumedMsg,
	}
	var smForState *unstructured.Unstructured
	if curSM != nil {
		smForState = curSM.DeepCopy()
		_ = unstructured.SetNestedField(smForState.Object, "", "status", "activeRestoreSnapshotID")
		_ = unstructured.SetNestedField(smForState.Object, "", "status", "activeRestoreStartedAt")
	}
	statePrevID := curPrevID
	statePrevBkt := curPrevBkt
	if curPrevID != "" && contentUID == curPrevID {
		prevCreatedAt := ""
		if curSM != nil {
			prevCreatedAt, _, _ = unstructured.NestedString(curSM.Object, "status", "previousSnapshotCreatedAt")
			prevCreatedAt = strings.TrimSpace(prevCreatedAt)
		}
		statusUpdate["lastSnapshotID"] = contentUID
		statusUpdate["lastSnapshotCreatedAt"] = prevCreatedAt
		statusUpdate["previousSnapshotID"] = ""
		statusUpdate["previousSnapshotBucket"] = ""
		statusUpdate["previousSnapshotCreatedAt"] = ""
		if smForState != nil {
			_ = unstructured.SetNestedField(smForState.Object, contentUID, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(smForState.Object, prevCreatedAt, "status", "lastSnapshotCreatedAt")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotBucket")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotCreatedAt")
		}
		statePrevID = ""
		statePrevBkt = ""
	} else if curLastID == "" && contentUID != "" {
		statusUpdate["lastSnapshotID"] = contentUID
	}
	if usedBucket != "" {
		statusUpdate["snapshotBucket"] = usedBucket
	}
	// Persist Resumed WorkloadState BEFORE publishing phase="Resumed" on the Hibernaut CR
	// so controller post-resume pruning (maxFallbackSnapshots=0) cannot race ahead and get
	// its cleared state.json overwritten by a late agent persistWorkloadState write.
	a.persistWorkloadState(doneCtx, pod, smForState, containerName, contentUID, usedBucket, statePrevID, statePrevBkt, "Resumed")
	sm := a.updateHibernaut(doneCtx, pod, statusUpdate, false)
	events.Emit(doneCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonRestoreSucceeded, resumedMsg,
		a.eventRefsForPod(doneCtx, pod, sm)...)
}

type restoredContainerIdentity struct {
	ContainerID  string
	RestartCount int32
	LastTermCID  string
}

var clearRestoreDoneRetryDelay = 150 * time.Millisecond

func (a *HibernautAgent) confirmRestoredContainerCleanExitZeroOnSentinelGone(ctx context.Context, containerID string, sentinelErr error) bool {
	if a == nil || a.rt == nil || sentinelErr == nil || strings.TrimSpace(containerID) == "" {
		return false
	}
	if !errors.Is(sentinelErr, os.ErrNotExist) && !errors.Is(sentinelErr, syscall.ENOENT) && !errors.Is(sentinelErr, syscall.ESRCH) {
		return false
	}
	exitRT, ok := a.rt.(snapshotruntime.ContainerExitStatusRuntime)
	if !ok {
		return false
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	exited, exitCode, err := exitRT.ResolveContainerExitStatus(checkCtx, containerID)
	return err == nil && exited && exitCode == 0
}

func (a *HibernautAgent) recordRestoredContainerIdentity(pod *corev1.Pod, explicitCID string) {
	if a == nil || pod == nil {
		return
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" {
		return
	}
	rc, cid, lastCID, ok := workload.ParseRestoredContainerIdentity(workload.FormatRestoredContainerIdentity(pod, explicitCID))
	if !ok {
		return
	}
	id := restoredContainerIdentity{
		ContainerID:  cid,
		RestartCount: rc,
		LastTermCID:  lastCID,
	}
	a.mu.Lock()
	if a.restoredContainers == nil {
		a.restoredContainers = make(map[string]restoredContainerIdentity)
	}
	if len(a.restoredContainers) >= 4096 {
		clear(a.restoredContainers)
	}
	a.restoredContainers[uid] = id
	a.mu.Unlock()
}

func (a *HibernautAgent) getRestoredContainerIdentity(uid string) *restoredContainerIdentity {
	if a == nil {
		return nil
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.restoredContainers == nil {
		return nil
	}
	id, ok := a.restoredContainers[uid]
	if !ok {
		return nil
	}
	cp := id
	return &cp
}

func (a *HibernautAgent) ensureRestoredContainerIdentityFromLivePod(ctx context.Context, pod *corev1.Pod, containerName string) bool {
	if a == nil || pod == nil {
		return false
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" || strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredContainer]) != "" || a.getRestoredContainerIdentity(uid) != nil {
		return false
	}
	var liveCID string
	var targetCS *corev1.ContainerStatus
	targetName := workload.RestoredTargetContainerName(pod)
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName == "" || cs.Name == targetName {
			targetCS = cs
			if cs.State.Running != nil && strings.TrimSpace(cs.ContainerID) != "" {
				liveCID = strings.TrimSpace(cs.ContainerID)
			}
			break
		}
	}
	// Only fall back to runtime CRI lookup when kubelet does not already report
	// the target container as Terminated or Waiting (for example CrashLoopBackOff),
	// so a genuine post-restore crash is never masked as the healthy restored container.
	canQueryRuntime := targetCS == nil || (targetCS.State.Terminated == nil && targetCS.State.Waiting == nil)
	if liveCID == "" && canQueryRuntime && a.rt != nil {
		if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, cmp.Or(targetName, containerName)); rErr == nil && strings.TrimSpace(cid) != "" {
			liveCID = strings.TrimSpace(cid)
		}
	}
	if liveCID != "" {
		a.recordRestoredContainerIdentity(pod, liveCID)
		return true
	}
	return false
}

func (a *HibernautAgent) markPendingClearRestoreDone(podUID, exitKey string) {
	if a == nil || podUID == "" {
		return
	}
	a.mu.Lock()
	if a.pendingClearRestoreDone == nil {
		a.pendingClearRestoreDone = make(map[string]bool)
	}
	if len(a.pendingClearRestoreDone) >= 4096 {
		clear(a.pendingClearRestoreDone)
	}
	a.pendingClearRestoreDone[podUID] = true
	if exitKey != "" {
		delete(a.exitedRestoredPods, exitKey)
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) isPendingClearRestoreDone(podUID string) bool {
	if a == nil || podUID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pendingClearRestoreDone != nil && a.pendingClearRestoreDone[podUID]
}

func (a *HibernautAgent) clearPendingClearRestoreDoneKey(podUID string) {
	if a == nil || podUID == "" {
		return
	}
	a.mu.Lock()
	delete(a.pendingClearRestoreDone, podUID)
	a.mu.Unlock()
}

func (a *HibernautAgent) hasRestoredContainerExited(pod *corev1.Pod, verifiedRestored bool) (bool, int32, string) {
	var id *restoredContainerIdentity
	if a != nil && pod != nil {
		id = a.getRestoredContainerIdentity(string(pod.UID))
	}
	return hasRestoredContainerExitedWithIdentity(pod, verifiedRestored, id)
}

func hasRestoredContainerExitedInPlace(pod *corev1.Pod) (bool, int32, string) {
	return hasRestoredContainerExitedInPlaceOrVerified(pod, pod != nil && pod.Annotations[annRestoreDone] == "true")
}

func hasRestoredContainerExitedInPlaceOrVerified(pod *corev1.Pod, verifiedRestored bool) (bool, int32, string) {
	return hasRestoredContainerExitedWithIdentity(pod, verifiedRestored, nil)
}

func hasRestoredContainerExitedWithIdentity(pod *corev1.Pod, verifiedRestored bool, inMemID *restoredContainerIdentity) (bool, int32, string) {
	if pod == nil || pod.Annotations[annRestoreFrom] == "" || !verifiedRestored || pod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" {
		return false, 0, ""
	}
	targetName := workload.RestoredTargetContainerName(pod)
	var targetCS *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName == "" || cs.Name == targetName {
			targetCS = cs
			break
		}
	}
	if targetCS == nil {
		return false, 0, ""
	}

	var id restoredContainerIdentity
	id.RestartCount = -1
	hasIdentity := false
	if inMemID != nil && (inMemID.ContainerID != "" || inMemID.RestartCount >= 0 || inMemID.LastTermCID != "") {
		id = *inMemID
		hasIdentity = true
	} else if pod.Annotations != nil {
		if rc, cid, lastCID, ok := workload.ParseRestoredContainerIdentity(pod.Annotations[workload.AnnotationRestoredContainer]); ok {
			id = restoredContainerIdentity{
				ContainerID:  cid,
				RestartCount: rc,
				LastTermCID:  lastCID,
			}
			hasIdentity = true
		}
	}

	if targetCS.State.Terminated != nil {
		if targetCS.State.Terminated.ExitCode == 0 {
			return false, 0, ""
		}
		if hasIdentity {
			if termCID := workload.StripContainerIDScheme(targetCS.State.Terminated.ContainerID); termCID != "" {
				if id.ContainerID != "" && termCID == id.ContainerID {
					return true, targetCS.State.Terminated.ExitCode, cmp.Or(targetCS.State.Terminated.Reason, "Terminated")
				}
				if id.LastTermCID != "" && termCID == id.LastTermCID {
					return false, 0, ""
				}
				if id.ContainerID != "" && termCID != id.ContainerID && id.RestartCount >= 0 && targetCS.RestartCount <= id.RestartCount {
					return false, 0, ""
				}
			}
		}
		return true, targetCS.State.Terminated.ExitCode, cmp.Or(targetCS.State.Terminated.Reason, "Terminated")
	}

	if targetCS.RestartCount > 0 {
		curCID := workload.StripContainerIDScheme(targetCS.ContainerID)
		var lastTermCID string
		if targetCS.LastTerminationState.Terminated != nil {
			lastTermCID = workload.StripContainerIDScheme(targetCS.LastTerminationState.Terminated.ContainerID)
		}
		if hasIdentity {
			exited := false
			switch {
			case id.ContainerID != "" && lastTermCID != "" && lastTermCID == id.ContainerID:
				exited = true
			case id.ContainerID != "" && curCID != "" && curCID == id.ContainerID:
				exited = false
			case id.ContainerID != "" && curCID != "" && curCID != id.ContainerID:
				exited = id.LastTermCID == "" || curCID != id.LastTermCID
			case id.RestartCount >= 0 && targetCS.RestartCount > id.RestartCount:
				exited = true
			case id.LastTermCID != "" && lastTermCID != "" && lastTermCID == id.LastTermCID && (id.RestartCount < 0 || targetCS.RestartCount <= id.RestartCount):
				exited = false
			case id.RestartCount >= 0 && targetCS.RestartCount <= id.RestartCount:
				exited = false
			default:
				exited = true
			}
			if !exited {
				return false, 0, ""
			}
		} else {
			// Legacy fallback when neither in-memory identity nor AnnotationRestoredContainer
			// is populated (for example older Pods restored before this field existed): ignore
			// a much older prior LastTerminationState (>10s before restored-at) while never
			// dropping same-second crashes or small cross-node clock skew.
			var restoredAtTS time.Time
			hasRestoredAt := false
			if pod.Annotations != nil {
				restoredAtTS, hasRestoredAt = parseTimestampRFC3339Any(pod.Annotations[workload.AnnotationRestoredAt])
			}
			if targetCS.State.Waiting == nil && hasRestoredAt &&
				targetCS.LastTerminationState.Terminated != nil &&
				!targetCS.LastTerminationState.Terminated.FinishedAt.IsZero() &&
				restoredAtTS.Truncate(time.Second).After(targetCS.LastTerminationState.Terminated.FinishedAt.Time.Add(10*time.Second)) {
				return false, 0, ""
			}
		}

		var code int32 = int32(podcontract.RestoreNotRepeatableExitCode)
		reason := "RestoreNotRepeatable"
		if targetCS.LastTerminationState.Terminated != nil {
			if targetCS.LastTerminationState.Terminated.ExitCode != 0 {
				code = targetCS.LastTerminationState.Terminated.ExitCode
			}
			if targetCS.LastTerminationState.Terminated.Reason != "" {
				reason = targetCS.LastTerminationState.Terminated.Reason
			}
		} else if targetCS.State.Waiting != nil && targetCS.State.Waiting.Reason != "" {
			reason = targetCS.State.Waiting.Reason
		}
		return true, code, reason
	}
	return false, 0, ""
}

func restoredPodExitKey(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	uid := strings.TrimSpace(string(pod.UID))
	targetName := workload.RestoredTargetContainerName(pod)
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName != "" && cs.Name != targetName {
			continue
		}
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
			cid := cmp.Or(
				strings.TrimSpace(cs.State.Terminated.ContainerID),
				strings.TrimSpace(cs.ContainerID),
				fmt.Sprintf("term-rc-%d", cs.RestartCount),
			)
			return uid + "|" + cid
		}
		if cs.RestartCount > 0 {
			var lastCID string
			if cs.LastTerminationState.Terminated != nil {
				lastCID = strings.TrimSpace(cs.LastTerminationState.Terminated.ContainerID)
			}
			cid := cmp.Or(lastCID, fmt.Sprintf("restart-%d", cs.RestartCount))
			return uid + "|" + cid
		}
		break
	}
	return uid
}

func (a *HibernautAgent) clearPodRestoreDoneForRetry(ctx context.Context, pod *corev1.Pod, containerID, containerName string) error {
	if a == nil || pod == nil {
		return nil
	}
	a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, containerName, true)
	uid := string(pod.UID)

	baseDelay := clearRestoreDoneRetryDelay
	if baseDelay <= 0 {
		baseDelay = 150 * time.Millisecond
	}
	var lastErr error
	if a.useControllerProxy() {
		for attempt := 0; attempt < 4; attempt++ {
			if attempt > 0 {
				delay := baseDelay * time.Duration(1<<(attempt-1))
				if delay > 600*time.Millisecond {
					delay = 600 * time.Millisecond
				}
				if sErr := sleepAgentWithContext(ctx, delay); sErr != nil {
					if lastErr != nil {
						return lastErr
					}
					return sErr
				}
			}
			_, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
				Action:         internalauth.ActionClearPodRestoreDone,
				PodNamespace:   pod.Namespace,
				PodName:        pod.Name,
				ExpectedPodUID: uid,
			})
			if err == nil {
				lastErr = nil
				break
			}
			lastErr = err
			if isPermanentControllerActionError(err) {
				break
			}
		}
		if lastErr != nil {
			a.log.Error(lastErr, "Controller proxy clearPodRestoreDoneForRetry failed after retries", "pod", pod.Name)
			return lastErr
		}
	} else if a.clientset != nil && strings.TrimSpace(pod.Name) != "" {
		patchPayload := map[string]interface{}{
			"metadata": map[string]interface{}{
				"annotations": map[string]interface{}{
					annRestoreDone:                       nil,
					workload.AnnotationRestoredAt:        nil,
					workload.AnnotationRestoredContainer: nil,
				},
			},
		}
		patchBytes, err := json.Marshal(patchPayload)
		if err != nil {
			return err
		}
		for attempt := 0; attempt < 4; attempt++ {
			if attempt > 0 {
				delay := baseDelay * time.Duration(1<<(attempt-1))
				if delay > 600*time.Millisecond {
					delay = 600 * time.Millisecond
				}
				if sErr := sleepAgentWithContext(ctx, delay); sErr != nil {
					if lastErr != nil {
						return lastErr
					}
					return sErr
				}
			}
			_, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, k8stypes.MergePatchType, patchBytes, metav1.PatchOptions{})
			if pErr == nil || apierrors.IsNotFound(pErr) {
				lastErr = nil
				break
			}
			lastErr = pErr
		}
		if lastErr != nil {
			a.log.Error(lastErr, "Direct pod patch clearPodRestoreDoneForRetry failed after retries", "pod", pod.Name)
			return lastErr
		}
	}

	a.mu.Lock()
	delete(a.restoredPods, uid)
	delete(a.resumedAt, uid)
	delete(a.restoredContainers, uid)
	delete(a.restoredSnapshotID, uid)
	delete(a.restoreDoneInFlight, uid)
	delete(a.lastRestoreDoneRetry, uid)
	delete(a.healthyResetPersisted, uid)
	delete(a.healthyResetBackoff, uid)
	delete(a.healthyResetBaseline, uid)
	resetJob := a.cancelHealthyResetLocked(uid)
	delete(a.restoreAttemptEpochs, uid)
	if a.pendingClearRestoreDone != nil && uid != "" {
		delete(a.pendingClearRestoreDone, uid)
	}
	if a.activeRestores != nil && a.activeRestores[uid] {
		if a.unlatchRestorePods == nil {
			a.unlatchRestorePods = make(map[string]bool)
		}
		a.unlatchRestorePods[uid] = true
	}
	a.mu.Unlock()
	a.finishCanceledHealthyReset(resetJob)

	if pod.Annotations != nil {
		delete(pod.Annotations, annRestoreDone)
		delete(pod.Annotations, workload.AnnotationRestoredAt)
		delete(pod.Annotations, workload.AnnotationRestoredContainer)
	}
	return nil
}

func snapshotExitCounterPrefix(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	ns := cmp.Or(strings.TrimSpace(pod.Namespace), "default")
	if target, ok := resolvePodMigrationTarget(pod); ok && strings.TrimSpace(target.HibernautName) != "" {
		return ns + "/" + strings.TrimSpace(target.HibernautName) + "/"
	}
	return ns + "/" + strings.TrimSpace(pod.Name) + "/"
}

func (a *HibernautAgent) recordSnapshotExitCount(pod *corev1.Pod, snapshotID string) int {
	if a == nil || pod == nil || strings.TrimSpace(snapshotID) == "" {
		return 0
	}
	key := snapshotExitCounterPrefix(pod) + strings.TrimSpace(snapshotID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.snapshotExitCounts == nil {
		a.snapshotExitCounts = make(map[string]int64)
	}
	if len(a.snapshotExitCounts) > 1024 {
		clear(a.snapshotExitCounts)
	}
	a.snapshotExitCounts[key]++
	return int(a.snapshotExitCounts[key])
}

func (a *HibernautAgent) clearSnapshotExitCountsForPod(pod *corev1.Pod) {
	if a == nil || pod == nil {
		return
	}
	prefix := snapshotExitCounterPrefix(pod)
	if prefix == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for k := range a.snapshotExitCounts {
		if strings.HasPrefix(k, prefix) {
			delete(a.snapshotExitCounts, k)
		}
	}
}

func parseTimestampRFC3339Any(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, s); err == nil && !ts.IsZero() {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, s); err == nil && !ts.IsZero() {
		return ts, true
	}
	return time.Time{}, false
}

// resolvePodRestoredAt resolves when a warm-restored Pod resumed execution, consulting
// in-memory state first, then durable pod.Annotations[workload.AnnotationRestoredAt]
// (RFC3339Nano) across agent restarts, then PodReady Condition.LastTransitionTime,
// then Hibernaut status.lastTransitionTime, and finally pod.CreationTimestamp.
func (a *HibernautAgent) resolvePodRestoredAt(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) time.Time {
	if pod == nil {
		return time.Time{}
	}
	uid := string(pod.UID)
	if a != nil && uid != "" {
		a.mu.Lock()
		ts := a.resumedAt[uid]
		a.mu.Unlock()
		if !ts.IsZero() {
			return ts
		}
	}
	if pod.Annotations != nil {
		if ts, ok := parseTimestampRFC3339Any(pod.Annotations[workload.AnnotationRestoredAt]); ok {
			return ts
		}
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	if sm == nil && a != nil && a.dynClient != nil {
		if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
			if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
				sm = fetched
			}
		}
	}
	if sm != nil {
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); ltt != "" {
			if ts, ok := parseTimestampRFC3339Any(ltt); ok {
				return ts
			}
		}
	}
	if !pod.CreationTimestamp.IsZero() {
		return pod.CreationTimestamp.Time
	}
	return time.Time{}
}

func (a *HibernautAgent) handleRestoredPodContainerExit(ctx context.Context, pod *corev1.Pod, restoreID string, exitCode int32, exitReason string, preempted bool) {
	uid := string(pod.UID)
	exitKey := restoredPodExitKey(pod)
	a.mu.Lock()
	if a.exitedRestoredPods == nil {
		a.exitedRestoredPods = make(map[string]bool)
	}
	if len(a.exitedRestoredPods) >= 4096 {
		clear(a.exitedRestoredPods)
	}
	if a.exitedRestoredPods[exitKey] || a.activeCaptures[uid] != nil || a.capturedPods[uid] {
		a.mu.Unlock()
		return
	}
	a.exitedRestoredPods[exitKey] = true
	a.mu.Unlock()
	releaseHealthyReset := a.blockAndCancelHealthyReset(uid)
	defer releaseHealthyReset()

	var sm *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		sm, _ = a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	}
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	if sm != nil {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		smPhase = strings.TrimSpace(smPhase)
		smActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		smActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		smActivePod = strings.TrimSpace(smActivePod)
		smActivePodUID = strings.TrimSpace(smActivePodUID)
		otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
			(smActivePod != "" && smActivePod != pod.Name)
		switch smPhase {
		case "Failed", "Completed", "Running (ColdRestart)":
			a.clearPendingClearRestoreDoneKey(uid)
			if smPhase == "Failed" && isControllerlessKindPod(pod) {
				smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in terminal Failed phase"))
			}
			return
		case "Running", "Resumed":
			if otherPodOwns {
				a.clearPendingClearRestoreDoneKey(uid)
				a.log.Info("Skipping handleRestoredPodContainerExit because another Pod already owns active Hibernaut phase",
					"pod", pod.Name, "phase", smPhase, "activePod", smActivePod, "activePodUID", smActivePodUID)
				return
			}
		case "Migrating (ColdRestart)":
			if isControllerlessKindPod(pod) {
				isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
				if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
					if !preempted && !a.isPreemptionOrShutdownActive(ctx) {
						retryCtx, cancelRetry := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						clearErr := a.clearPodRestoreDoneForRetry(retryCtx, pod, "", containerName)
						cancelRetry()
						if clearErr != nil {
							a.log.Error(clearErr, "Retrying clearPodRestoreDoneForRetry while Hibernaut is already in Migrating (ColdRestart) failed; rolling back exit latch", "pod", pod.Name)
							a.markPendingClearRestoreDone(uid, exitKey)
							return
						}
						a.clearSnapshotExitCountsForPod(pod)
					}
					return
				}
				a.clearPendingClearRestoreDoneKey(uid)
				smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in Migrating (ColdRestart)"))
				return
			}
			// Non-controllerless Pod exiting while Hibernaut is already in Migrating (ColdRestart):
			// disown and delete the stale Pod cleanly without re-entering handleRestoreAttemptFailure
			// or double-incrementing coldRestartCount.
			a.clearPendingClearRestoreDoneKey(uid)
			a.clearSnapshotExitCountsForPod(pod)
			if !preempted && !a.isPreemptionOrShutdownActive(ctx) {
				disownCtx, cancelDisown := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				a.disownAndDeletePod(disownCtx, pod)
				cancelDisown()
			}
			return
		}
	}
	if a.isPendingClearRestoreDone(uid) {
		if isControllerlessKindPod(pod) && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted && !a.isPreemptionOrShutdownActive(ctx) {
			retryCtx, cancelRetry := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			clearErr := a.clearPodRestoreDoneForRetry(retryCtx, pod, "", containerName)
			cancelRetry()
			if clearErr != nil {
				a.log.Error(clearErr, "Retrying pending clearPodRestoreDoneForRetry failed; keeping exit unlatched without double-counting", "pod", pod.Name)
				a.markPendingClearRestoreDone(uid, exitKey)
				return
			}
		} else {
			a.clearPendingClearRestoreDoneKey(uid)
		}
		return
	}

	resumedTime := a.resolvePodRestoredAt(ctx, pod, sm)

	runDuration := time.Since(resumedTime)

	preemptActive := preempted || a.isPreemptionOrShutdownActive(ctx)
	curLastID, curLastBkt, curPrevID, curPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)
	if curLastID == "" {
		curLastID = restoreID
	}
	snapKeyID := cmp.Or(strings.TrimSpace(restoreID), strings.TrimSpace(curLastID))
	exitCount := 0
	exitCountIncremented := false
	if !preemptActive {
		exitCount = a.recordSnapshotExitCount(pod, snapKeyID)
		exitCountIncremented = exitCount > 0
	}
	rollbackExitLatch := func() {
		a.mu.Lock()
		delete(a.exitedRestoredPods, exitKey)
		if exitCountIncremented && snapKeyID != "" && a.snapshotExitCounts != nil {
			key := snapshotExitCounterPrefix(pod) + snapKeyID
			if a.snapshotExitCounts[key] > 1 {
				a.snapshotExitCounts[key]--
			} else {
				delete(a.snapshotExitCounts, key)
			}
		}
		a.mu.Unlock()
	}

	if !preemptActive && exitCount >= 3 {
		repeatErr := fmt.Errorf("snapshot %s exited non-zero %d times after restore (last runDuration=%s, exitCode=%d, reason=%s)",
			snapKeyID, exitCount, runDuration.Round(time.Second), exitCode, exitReason)
		nodeName := strings.TrimSpace(a.effectiveNodeName())
		nowRFC := time.Now().UTC().Format(time.RFC3339)
		if getFallbackPolicy(pod) != workload.FallbackColdRestart {
			a.clearSnapshotExitCountsForPod(pod)
			failMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=Fail preserving snapshots in %s",
				snapKeyID, exitCount, repeatErr, storageLabelForClient(a.gcsClient))
			if isControllerlessKindPod(pod) {
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, failMsg)
			}
			a.updateHibernaut(ctx, pod, map[string]interface{}{
				"phase":                    "Failed",
				"lastSnapshotID":           curLastID,
				"snapshotBucket":           curLastBkt,
				"previousSnapshotID":       curPrevID,
				"previousSnapshotBucket":   curPrevBkt,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  "",
				"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"message":                  failMsg,
			}, false)
			return
		}
		coldCount := a.getColdRestartCount(ctx, pod) + 1
		backoff := computeRestoreBackoffDuration(int64(exitCount))
		if isControllerlessKindPod(pod) {
			isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
			if !isEntrypointOnly && a.rt != nil {
				prepTimeout := restoreContainerPollTimeout
				if prepTimeout <= 0 {
					prepTimeout = 45 * time.Second
				}
				prepTimeout += 5 * time.Second
				prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout)
				prepErr := a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, "", containerName, repeatErr.Error())
				cancelPrep()
				if prepErr == nil {
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancelPost()
					a.clearSnapshotExitCountsForPod(pod)
					coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=ColdRestart started controllerless pod %s in-place from step 0 while retaining snapshots in %s",
						snapKeyID, exitCount, repeatErr, pod.Name, storageLabelForClient(a.gcsClient))
					smCold := a.updateHibernaut(postCtx, pod, map[string]interface{}{
						"phase":                    "Running (ColdRestart)",
						"activePod":                pod.Name,
						"activePodUID":             string(pod.UID),
						"lastSnapshotID":           curLastID,
						"snapshotBucket":           curLastBkt,
						"previousSnapshotID":       curPrevID,
						"previousSnapshotBucket":   curPrevBkt,
						"inProgressSnapshotID":     "",
						"inProgressSnapshotBucket": "",
						"restoreTargetSnapshotID":  "",
						"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
						"restoreAttempts":          int64(0),
						"restoreInterruptions":     int64(0),
						"postRestoreCrashCount":    int64(0),
						"activeRestoreSnapshotID":  "",
						"activeRestoreStartedAt":   "",
						"incompatibleRestoreNodes": []interface{}{},
						"incompatibleAccelerators": []interface{}{},
						"targetAccelerator":        nil,
						"lastRestoreFailureTime":   nowRFC,
						"coldRestartCount":         coldCount,
						"lastColdRestartReason":    repeatErr.Error(),
						"currentNode":              nodeName,
						"targetNode":               "",
						"preemptedNode":            "",
						"message":                  coldMsg,
					}, false)
					metrics.Default().RecordColdRestart("post_restore_crash")
					events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
						a.eventRefsForPod(postCtx, pod, smCold)...)
					a.persistWorkloadState(postCtx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Running (ColdRestart)")
					return
				}
			}
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times on controllerless pod %s (%v); retaining snapshots in %s without deleting pod (no controller owner to recreate pod)",
				snapKeyID, exitCount, pod.Name, repeatErr, storageLabelForClient(a.gcsClient))
			if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(postCtx, pod, "", containerName, coldMsg)
			}
			smCold := a.updateHibernaut(postCtx, pod, map[string]interface{}{
				"phase":                    "Migrating (ColdRestart)",
				"activePod":                "",
				"activePodUID":             "",
				"lastSnapshotID":           curLastID,
				"snapshotBucket":           curLastBkt,
				"previousSnapshotID":       curPrevID,
				"previousSnapshotBucket":   curPrevBkt,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  "",
				"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
				"restoreAttempts":          int64(0),
				"restoreInterruptions":     int64(0),
				"postRestoreCrashCount":    int64(0),
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"incompatibleRestoreNodes": []interface{}{},
				"incompatibleAccelerators": []interface{}{},
				"targetAccelerator":        nil,
				"lastRestoreFailureTime":   nowRFC,
				"coldRestartCount":         coldCount,
				"lastColdRestartReason":    repeatErr.Error(),
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            "",
				"message":                  coldMsg,
			}, false)
			metrics.Default().RecordColdRestart("post_restore_crash")
			events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
				a.eventRefsForPod(postCtx, pod, smCold)...)
			a.persistWorkloadState(postCtx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating (ColdRestart)")
			if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preemptActive {
				if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, "", containerName); clearErr != nil {
					a.log.Error(clearErr, "Failed clearing restored annotation after controllerless ColdRestart timeout; rolling back exit latch to retry", "pod", pod.Name)
					rollbackExitLatch()
					a.markPendingClearRestoreDone(uid, exitKey)
					return
				}
			}
			a.clearSnapshotExitCountsForPod(pod)
			return
		}
		a.clearSnapshotExitCountsForPod(pod)
		coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=ColdRestart recreating pod from step 0 while retaining snapshots in %s",
			snapKeyID, exitCount, repeatErr, storageLabelForClient(a.gcsClient))
		a.log.Info("Triggering ColdRestart after repeated post-restore non-zero exits on same snapshot",
			"pod", pod.Name,
			"snapshotID", snapKeyID,
			"exitCount", exitCount,
			"coldRestartCount", coldCount,
			"runDuration", runDuration.Round(time.Second),
		)
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           curLastID,
			"snapshotBucket":           curLastBkt,
			"previousSnapshotID":       curPrevID,
			"previousSnapshotBucket":   curPrevBkt,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    repeatErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            "",
			"message":                  coldMsg,
		}
		smCold := a.updateHibernaut(ctx, pod, coldFields, false)
		metrics.Default().RecordColdRestart("post_restore_crash")
		events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, smCold)...)
		a.persistWorkloadState(ctx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating (ColdRestart)")
		_ = restoreBackoffSleepFn(ctx, backoff)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	if runDuration < 60*time.Second {
		crashErr := fmt.Errorf("restored pod crashed within %s of restore (exitCode=%d, reason=%s)",
			runDuration.Round(time.Second), exitCode, exitReason)
		a.handleRestoreAttemptFailure(ctx, pod, "", restoreID, containerName, runDuration.Round(time.Millisecond).String(), crashErr, true, preemptActive, !preemptActive)
		return
	}

	avoidNode := ""
	if preempted {
		avoidNode = a.effectiveNodeName()
	}
	if isControllerlessKindPod(pod) {
		a.log.Info("Restored controllerless pod container exited in-place after healthy run; retaining committed snapshot without deleting pod",
			"pod", pod.Name, "snapshotID", restoreID, "exitCode", exitCode, "reason", exitReason, "runDuration", runDuration.Round(time.Second), "snapshotExitCount", exitCount)
		sm := a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":                    "Migrating",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           curLastID,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  fmt.Sprintf("Restored controllerless pod %s container exited in-place after %s (exitCode=%d, reason=%s); retaining committed snapshot %s for replacement pod without deleting pod (no controller owner)", pod.Name, runDuration.Round(time.Second), exitCode, exitReason, curLastID),
		}, preempted)
		a.persistWorkloadState(ctx, pod, sm, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating")
		if pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preemptActive {
			if clearErr := a.clearPodRestoreDoneForRetry(ctx, pod, "", containerName); clearErr != nil {
				a.log.Error(clearErr, "Failed clearing restored annotation after controllerless healthy-run exit; marking pending retry without double-counting", "pod", pod.Name)
				a.markPendingClearRestoreDone(uid, exitKey)
			}
		}
		return
	}
	a.log.Info("Restored pod container exited in-place after healthy run (one-shot restore spent); disowning and deleting pod to re-restore in a fresh pod",
		"pod", pod.Name, "snapshotID", restoreID, "exitCode", exitCode, "reason", exitReason, "runDuration", runDuration.Round(time.Second), "snapshotExitCount", exitCount)
	a.updateHibernaut(ctx, pod, map[string]interface{}{
		"phase":                    "Migrating",
		"lastSnapshotID":           curLastID,
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"restoreAttempts":          int64(0),
		"restoreInterruptions":     int64(0),
		"postRestoreCrashCount":    int64(0),
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            avoidNode,
		"message":                  fmt.Sprintf("Restored pod %s container exited in-place after %s (exitCode=%d, reason=%s); recreating pod to restore from committed snapshot %s", pod.Name, runDuration.Round(time.Second), exitCode, exitReason, curLastID),
	}, preempted)
	_ = restoreBackoffSleepFn(ctx, computeRestoreBackoffDuration(1))
	a.disownAndDeletePod(ctx, pod)
}

const (
	healthyResetMaxConcurrency = 4
	healthyResetCancelWaitMax  = 5 * time.Second
)

var (
	healthyResetMaxTimeout  = 10 * time.Second
	healthyResetBackoffBase = 30 * time.Second
	healthyResetBackoffMax  = 5 * time.Minute
)

type healthyResetKey struct {
	podUID      string
	crUID       string
	snapshotID  string
	bucket      string
	incarnation string
}

type healthyResetJob struct {
	key       healthyResetKey // immutable after creation
	activeKey healthyResetKey // guarded by a.mu; upgraded on missing-to-present identity enrichment
	cancel    context.CancelFunc
	done      chan struct{}
	canceled  bool
}

// canonicalHealthyResetContainerIdentity normalizes the restored container
// identity for healthyResetKey without reading live Pod status, omitting mutable
// last= history and lagging rc= whenever a container ID is known.
func canonicalHealthyResetContainerIdentity(rawAnn string, fallback *restoredContainerIdentity) string {
	if raw := strings.TrimSpace(rawAnn); raw != "" {
		if rc, cid, _, ok := workload.ParseRestoredContainerIdentity(raw); ok {
			if cleanCID := strings.TrimSpace(cid); cleanCID != "" {
				return "cid=" + cleanCID
			}
			if rc >= 0 {
				return fmt.Sprintf("rc=%d", rc)
			}
		}
		return raw
	}
	if fallback != nil {
		if cleanCID := workload.StripContainerIDScheme(fallback.ContainerID); cleanCID != "" {
			return "cid=" + cleanCID
		}
		if fallback.RestartCount >= 0 {
			return fmt.Sprintf("rc=%d", fallback.RestartCount)
		}
	}
	return ""
}

// isHealthyResetKeyIdentityEnrichment reports whether next matches prev on every
// identity field and only fills in a previously empty container identity suffix
// after the restoredAt timestamp delimiter.
func isHealthyResetKeyIdentityEnrichment(prev, next healthyResetKey) bool {
	if prev.podUID != next.podUID || prev.crUID != next.crUID ||
		prev.snapshotID != next.snapshotID || prev.bucket != next.bucket {
		return false
	}
	prevTS, prevID, prevOK := strings.Cut(prev.incarnation, "|")
	nextTS, nextID, nextOK := strings.Cut(next.incarnation, "|")
	return prevOK && nextOK && prevTS == nextTS && prevID == "" && nextID != ""
}

type healthyResetBackoffEntry struct {
	key    healthyResetKey
	delay  time.Duration
	nextAt time.Time
}

type healthyResetBaselineEntry struct {
	key     healthyResetKey
	epoch   uint64
	hasSlot bool
	slot    gcsstore.WorkloadStateSlot
}

func healthyResetBucketMatches(keyBucket, stateBucket string) bool {
	kb := strings.TrimSpace(keyBucket)
	sb := strings.TrimSpace(stateBucket)
	return kb == "" || sb == "" || sb == kb
}

func healthyResetBucketAliases(keyBucket, stateBucket string) []string {
	out := make([]string, 0, 3)
	for _, raw := range []string{keyBucket, stateBucket, ""} {
		bkt := strings.TrimSpace(raw)
		dup := false
		for _, seen := range out {
			if seen == bkt {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, bkt)
		}
	}
	return out
}

func healthyResetAlreadyApplied(saved *gcsstore.WorkloadState, key healthyResetKey, expEpoch uint64) bool {
	if saved == nil || saved.Ext == nil || !saved.V2Verified {
		return false
	}
	if key.snapshotID == "" || strings.TrimSpace(saved.LastSnapshotID) != key.snapshotID {
		return false
	}
	if !healthyResetBucketMatches(key.bucket, saved.SnapshotBucket) {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(saved.Phase), "Failed") {
		return false
	}
	if saved.Ext.ResetEpoch <= expEpoch {
		return false
	}
	for _, bkt := range healthyResetBucketAliases(key.bucket, saved.SnapshotBucket) {
		slot, ok := saved.Ext.FindSlot(key.snapshotID, bkt)
		if !ok {
			continue
		}
		if slot.Exhausted || slot.Attempts != 0 || slot.Interruptions != 0 ||
			slot.PostRestoreCrashCount != 0 || strings.TrimSpace(slot.Reason) != "" {
			return false
		}
	}
	return true
}

func (a *HibernautAgent) cancelHealthyResetLocked(uid string) *healthyResetJob {
	if a == nil || uid == "" {
		return nil
	}
	job := a.healthyResetInFlight[uid]
	if job != nil {
		job.canceled = true
	}
	return job
}

func (a *HibernautAgent) finishCanceledHealthyReset(job *healthyResetJob) {
	if job == nil {
		return
	}
	if job.cancel != nil {
		job.cancel()
	}
	waitBudget := healthyResetCancelWaitMax
	if a != nil && a.agentShuttingDown.Load() {
		waitBudget = min(waitBudget, 2*time.Second)
	}
	timer := time.NewTimer(waitBudget)
	defer timer.Stop()
	select {
	case <-job.done:
	case <-timer.C:
	}
}

func (a *HibernautAgent) cancelAndWaitHealthyReset(uid string, clearPersisted bool) {
	if a == nil {
		return
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return
	}
	a.mu.Lock()
	if clearPersisted {
		delete(a.healthyResetPersisted, uid)
		delete(a.healthyResetBaseline, uid)
	}
	delete(a.healthyResetBackoff, uid)
	job := a.cancelHealthyResetLocked(uid)
	a.mu.Unlock()
	a.finishCanceledHealthyReset(job)
}

func (a *HibernautAgent) blockAndCancelHealthyReset(uid string) func() {
	if a == nil {
		return func() {}
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return func() {}
	}
	a.mu.Lock()
	if a.healthyResetBlocked == nil {
		a.healthyResetBlocked = make(map[string]int)
	}
	a.healthyResetBlocked[uid]++
	delete(a.healthyResetBackoff, uid)
	job := a.cancelHealthyResetLocked(uid)
	a.mu.Unlock()
	a.finishCanceledHealthyReset(job)
	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			if n := a.healthyResetBlocked[uid] - 1; n > 0 {
				a.healthyResetBlocked[uid] = n
			} else {
				delete(a.healthyResetBlocked, uid)
			}
			a.mu.Unlock()
		})
	}
}

func (a *HibernautAgent) waitHealthyResets() {
	if a == nil {
		return
	}
	a.healthyResetWG.Wait()
}

func (a *HibernautAgent) enqueueHealthyReset(
	ctx context.Context,
	pod *corev1.Pod,
	sm *unstructured.Unstructured,
	target workload.Target,
	containerName, lastSnap, lastBkt, prevID, prevBkt string,
	restoredAt time.Time,
	preAtt, preIntr, preCrash int64,
) {
	if a == nil || a.gcsClient == nil || pod == nil || sm == nil || pod.DeletionTimestamp != nil || a.agentShuttingDown.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	podUID := strings.TrimSpace(string(pod.UID))
	crUID := strings.TrimSpace(string(sm.GetUID()))
	lastSnap = strings.TrimSpace(lastSnap)
	lastBkt = strings.TrimSpace(lastBkt)
	if podUID == "" || lastSnap == "" || target.LogicalKey == "" {
		return
	}
	rawCtrIdent := strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredContainer])
	var fallbackIdent *restoredContainerIdentity
	if rawCtrIdent == "" {
		fallbackIdent = a.getRestoredContainerIdentity(podUID)
	}
	ctrIdent := canonicalHealthyResetContainerIdentity(rawCtrIdent, fallbackIdent)
	incarnation := restoredAt.UTC().Format(time.RFC3339Nano) + "|" + ctrIdent
	key := healthyResetKey{
		podUID:      podUID,
		crUID:       crUID,
		snapshotID:  lastSnap,
		bucket:      lastBkt,
		incarnation: incarnation,
	}
	now := a.flexNow()
	var (
		recordedEpoch    restoreAttemptEpoch
		hasRecordedEpoch bool
	)
	a.mu.Lock()
	if a.agentShuttingDown.Load() || a.healthyResetBlocked[podUID] > 0 ||
		a.activeCaptures[podUID] != nil || a.capturedPods[podUID] || a.activeRestores[podUID] {
		a.mu.Unlock()
		return
	}
	if a.healthyResetPersisted != nil && a.healthyResetPersisted[podUID] == lastSnap {
		a.mu.Unlock()
		return
	}
	if ep, ok := a.restoreAttemptEpochs[podUID]; ok && ep.observed &&
		ep.key.crUID == crUID && ep.key.snapshotID == lastSnap && ep.key.bucket == lastBkt {
		if ep.hasSlot {
			ep.slot.Attempts = max(ep.slot.Attempts, preAtt)
			ep.slot.Interruptions = max(ep.slot.Interruptions, preIntr)
			ep.slot.PostRestoreCrashCount = max(ep.slot.PostRestoreCrashCount, preCrash)
			a.restoreAttemptEpochs[podUID] = ep
		}
		recordedEpoch = ep
		hasRecordedEpoch = true
	}
	if bl, ok := a.healthyResetBaseline[podUID]; ok && bl.key != key {
		if isHealthyResetKeyIdentityEnrichment(bl.key, key) {
			bl.key = key
			a.healthyResetBaseline[podUID] = bl
		} else {
			delete(a.healthyResetBaseline, podUID)
		}
	}
	if bo, ok := a.healthyResetBackoff[podUID]; ok && bo.key != key {
		if isHealthyResetKeyIdentityEnrichment(bo.key, key) {
			bo.key = key
			a.healthyResetBackoff[podUID] = bo
		} else {
			delete(a.healthyResetBackoff, podUID)
		}
	}
	if existing := a.healthyResetInFlight[podUID]; existing != nil {
		curKey := existing.activeKey
		if curKey == (healthyResetKey{}) {
			curKey = existing.key
		}
		if (curKey == key || isHealthyResetKeyIdentityEnrichment(curKey, key)) && !existing.canceled {
			existing.activeKey = key
			a.mu.Unlock()
			return
		}
		existing.canceled = true
		cancelOld := existing.cancel
		a.mu.Unlock()
		if cancelOld != nil {
			cancelOld()
		}
		return
	}
	if bo, ok := a.healthyResetBackoff[podUID]; ok && bo.key == key && now.Before(bo.nextAt) {
		a.mu.Unlock()
		return
	}
	if len(a.healthyResetInFlight) >= healthyResetMaxConcurrency {
		a.mu.Unlock()
		return
	}
	workCtx, cancel := context.WithTimeout(ctx, healthyResetMaxTimeout)
	job := &healthyResetJob{
		key:       key,
		activeKey: key,
		cancel:    cancel,
		done:      make(chan struct{}),
	}
	if a.healthyResetInFlight == nil {
		a.healthyResetInFlight = make(map[string]*healthyResetJob)
	}
	a.healthyResetInFlight[podUID] = job
	a.healthyResetWG.Add(1)
	a.mu.Unlock()

	podCopy := pod.DeepCopy()
	smCopy := sm.DeepCopy()
	go a.runHealthyReset(workCtx, job, podCopy, smCopy, target, containerName, prevID, prevBkt, recordedEpoch, hasRecordedEpoch)
}

func (a *HibernautAgent) runHealthyReset(
	workCtx context.Context,
	job *healthyResetJob,
	pod *corev1.Pod,
	sm *unstructured.Unstructured,
	target workload.Target,
	containerName, prevID, prevBkt string,
	recordedEpoch restoreAttemptEpoch,
	hasRecordedEpoch bool,
) {
	uid := job.key.podUID
	defer func() {
		job.cancel()
		a.mu.Lock()
		if a.healthyResetInFlight[uid] == job {
			delete(a.healthyResetInFlight, uid)
		}
		a.mu.Unlock()
		close(job.done)
		a.healthyResetWG.Done()
	}()

	isCanceled := func() bool {
		if errors.Is(workCtx.Err(), context.Canceled) || a.agentShuttingDown.Load() {
			return true
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		return job.canceled || a.healthyResetBlocked[uid] > 0 ||
			a.activeCaptures[uid] != nil || a.capturedPods[uid] || a.activeRestores[uid]
	}
	activeKeyLocked := func() healthyResetKey {
		if job.activeKey != (healthyResetKey{}) {
			return job.activeKey
		}
		return job.key
	}
	recordBackoff := func() {
		now := a.flexNow()
		a.mu.Lock()
		defer a.mu.Unlock()
		if job.canceled || a.agentShuttingDown.Load() || a.healthyResetBlocked[uid] > 0 ||
			a.activeCaptures[uid] != nil || a.capturedPods[uid] || a.activeRestores[uid] {
			return
		}
		curKey := activeKeyLocked()
		delay := healthyResetBackoffBase
		if prev, ok := a.healthyResetBackoff[uid]; ok && (prev.key == curKey || isHealthyResetKeyIdentityEnrichment(curKey, prev.key)) {
			curKey = prev.key
			if prev.delay > 0 {
				delay = min(prev.delay*2, healthyResetBackoffMax)
			}
		}
		if a.healthyResetBackoff == nil {
			a.healthyResetBackoff = make(map[string]healthyResetBackoffEntry)
		}
		a.healthyResetBackoff[uid] = healthyResetBackoffEntry{
			key:    curKey,
			delay:  delay,
			nextAt: now.Add(delay),
		}
	}
	recordSuccess := func(wrote bool) {
		a.mu.Lock()
		defer a.mu.Unlock()
		noActive := a.activeCaptures[uid] == nil && !a.capturedPods[uid] && !a.activeRestores[uid]
		stillValid := !job.canceled && !errors.Is(workCtx.Err(), context.Canceled) &&
			!a.agentShuttingDown.Load() && a.healthyResetBlocked[uid] == 0 && noActive
		if noActive && (wrote || stillValid) {
			if ep, has := a.restoreAttemptEpochs[uid]; has && ep.key.snapshotID == job.key.snapshotID &&
				(stillValid || (hasRecordedEpoch && ep.key == recordedEpoch.key && ep.epoch == recordedEpoch.epoch)) {
				delete(a.restoreAttemptEpochs, uid)
			}
			curKey := activeKeyLocked()
			if bl, has := a.healthyResetBaseline[uid]; has && (bl.key == curKey || isHealthyResetKeyIdentityEnrichment(curKey, bl.key)) {
				delete(a.healthyResetBaseline, uid)
			}
		}
		if stillValid {
			if a.healthyResetPersisted == nil {
				a.healthyResetPersisted = make(map[string]string)
			}
			a.healthyResetPersisted[uid] = job.key.snapshotID
			delete(a.healthyResetBackoff, uid)
			delete(a.healthyResetBaseline, uid)
		}
	}

	if isCanceled() || a.gcsClient == nil {
		return
	}

	a.mu.Lock()
	curKey := activeKeyLocked()
	pinned, hasPinned := a.healthyResetBaseline[uid]
	if hasPinned && pinned.key != curKey && !isHealthyResetKeyIdentityEnrichment(curKey, pinned.key) {
		pinned = healthyResetBaselineEntry{}
		hasPinned = false
	}
	a.mu.Unlock()

	// Snapshot the stored epoch and slot charges BEFORE re-reading the live CR so
	// any failure landing after the CR check is rejected by the CAS-loop guard.
	stateClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).WithNamespace("")
	loaded, loadErr := stateClient.LoadWorkloadState(workCtx, target.LogicalKey)
	if loadErr != nil {
		if isCanceled() {
			return
		}
		a.log.Error(loadErr, "Failed to load cross-cluster WorkloadState before healthy reset",
			"logicalKey", target.LogicalKey, "snapshotID", job.key.snapshotID)
		a.recordWorkloadStateSyncFailure(workCtx, pod, sm, target.LogicalKey, job.key.snapshotID, loadErr, false)
		recordBackoff()
		return
	}
	if loaded == nil {
		recordSuccess(false)
		return
	}

	var expEpoch uint64
	switch {
	case hasRecordedEpoch:
		expEpoch = recordedEpoch.epoch
	case hasPinned:
		expEpoch = pinned.epoch
	case loaded.Ext != nil:
		expEpoch = loaded.Ext.ResetEpoch
	}
	var expSlot gcsstore.WorkloadStateSlot
	switch {
	case hasRecordedEpoch && recordedEpoch.hasSlot:
		expSlot = recordedEpoch.slot
	case hasPinned && pinned.hasSlot:
		expSlot = pinned.slot
	case loaded.Ext != nil:
		for _, bkt := range healthyResetBucketAliases(job.key.bucket, loaded.SnapshotBucket) {
			if s, ok := loaded.Ext.FindSlot(job.key.snapshotID, bkt); ok {
				expSlot = s
				break
			}
		}
	}
	expSlot.Exhausted = false
	if expSlot.Attempts >= gcsstore.MaxGlobalRestoreAttemptsPerSnapshot {
		expSlot.Attempts = gcsstore.MaxGlobalRestoreAttemptsPerSnapshot - 1
	}
	// Pin the first observed baseline for this reset key before the live CR read
	// and first write so retries never rebase onto a newer failure charge and can
	// recognize a committed reset whose response was lost.
	if (!hasPinned || !pinned.hasSlot) &&
		strings.TrimSpace(loaded.LastSnapshotID) == job.key.snapshotID &&
		healthyResetBucketMatches(job.key.bucket, loaded.SnapshotBucket) &&
		!strings.EqualFold(strings.TrimSpace(loaded.Phase), "Failed") {
		a.mu.Lock()
		noActive := a.activeCaptures[uid] == nil && !a.capturedPods[uid] && !a.activeRestores[uid]
		if !job.canceled && !a.agentShuttingDown.Load() && a.healthyResetBlocked[uid] == 0 && noActive {
			curKey := activeKeyLocked()
			existing, ok := a.healthyResetBaseline[uid]
			sameKey := ok && (existing.key == curKey || isHealthyResetKeyIdentityEnrichment(curKey, existing.key))
			if !sameKey || !existing.hasSlot {
				entry := healthyResetBaselineEntry{
					key:     curKey,
					epoch:   expEpoch,
					hasSlot: true,
					slot:    expSlot,
				}
				if sameKey {
					entry.key = existing.key
					entry.epoch = existing.epoch
				}
				if a.healthyResetBaseline == nil {
					a.healthyResetBaseline = make(map[string]healthyResetBaselineEntry)
				}
				a.healthyResetBaseline[uid] = entry
			}
		}
		a.mu.Unlock()
	}

	if isCanceled() || a.dynClient == nil {
		return
	}
	liveSM, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(workCtx, target.HibernautName, metav1.GetOptions{})
	if gErr != nil || liveSM == nil {
		if !apierrors.IsNotFound(gErr) && !isCanceled() {
			recordBackoff()
		}
		return
	}
	livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
	liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
	liveBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "snapshotBucket")
	liveActiveUID, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePodUID")
	liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
	liveAtt, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "restoreAttempts")
	liveIntr, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "restoreInterruptions")
	liveCrash, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "postRestoreCrashCount")
	if liveSM.GetDeletionTimestamp() != nil ||
		strings.TrimSpace(string(liveSM.GetUID())) != job.key.crUID ||
		strings.TrimSpace(livePhase) != "Resumed" ||
		strings.TrimSpace(liveLast) != job.key.snapshotID ||
		strings.TrimSpace(liveBkt) != job.key.bucket ||
		(strings.TrimSpace(liveActiveUID) != "" && strings.TrimSpace(liveActiveUID) != uid) ||
		strings.TrimSpace(liveInProg) != "" ||
		liveAtt != 0 || liveIntr != 0 || liveCrash != 0 {
		return
	}
	if anns := liveSM.GetAnnotations(); anns != nil && anns[workload.AnnotationKueuePreempted] == "true" {
		return
	}
	var (
		livePod *corev1.Pod
		pErr    error
	)
	if a.podLister != nil && (a.podInformerSynced == nil || a.podInformerSynced()) {
		livePod, pErr = a.podLister.Pods(pod.Namespace).Get(pod.Name)
	} else if a.clientset != nil {
		livePod, pErr = a.clientset.CoreV1().Pods(pod.Namespace).Get(workCtx, pod.Name, metav1.GetOptions{})
	}
	if pErr != nil {
		if !apierrors.IsNotFound(pErr) && !isCanceled() {
			recordBackoff()
		}
		return
	}
	if livePod != nil && (strings.TrimSpace(string(livePod.UID)) != uid || livePod.DeletionTimestamp != nil || !isPodNonTerminal(livePod)) {
		return
	}
	if isCanceled() {
		return
	}

	prevID, _, _ = unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
	prevBkt, _, _ = unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
	var skipped bool
	saved, ok := a.persistWorkloadStateWithResult(workCtx, pod, liveSM, containerName, job.key.snapshotID, job.key.bucket, prevID, prevBkt, "Resumed", workloadStatePersistOpts{
		bumpResetEpoch:      true,
		resetSnapshotID:     job.key.snapshotID,
		resetSnapshotBucket: job.key.bucket,
		expectedResetEpoch:  &expEpoch,
		expectedResetSlot:   &expSlot,
		resetSkipped:        &skipped,
		onlyIfExists:        true,
		respectCancel:       true,
		maxTimeout:          healthyResetMaxTimeout,
	})
	if !ok {
		if !isCanceled() {
			recordBackoff()
		}
		return
	}
	if skipped {
		if healthyResetAlreadyApplied(saved, job.key, expEpoch) {
			a.log.Info("Observed already-applied healthy-window WorkloadState reset",
				"logicalKey", target.LogicalKey, "snapshotID", job.key.snapshotID,
				"pod", pod.Name, "resetEpoch", saved.Ext.ResetEpoch)
			recordSuccess(true)
			return
		}
		a.log.Info("Skipped healthy-window WorkloadState reset because stored state changed",
			"logicalKey", target.LogicalKey, "snapshotID", job.key.snapshotID, "pod", pod.Name)
		if !isCanceled() {
			recordBackoff()
		}
		return
	}
	recordSuccess(saved != nil)
}

func (a *HibernautAgent) hasActiveOrCompletedCapture(uid string) bool {
	if a == nil || uid == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.activeCaptures[uid] != nil || a.capturedPods[uid]
}

func (a *HibernautAgent) ensureRunningStatus(ctx context.Context, pod *corev1.Pod) {
	if pod == nil || pod.DeletionTimestamp != nil || a.hasActiveOrCompletedCapture(string(pod.UID)) {
		return
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return
	}
	if pod.DeletionTimestamp != nil || a.hasActiveOrCompletedCapture(string(pod.UID)) {
		return
	}
	if inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID"); strings.TrimSpace(inProg) != "" {
		return
	}
	if anns := sm.GetAnnotations(); anns != nil && anns[workload.AnnotationKueuePreempted] == "true" {
		return
	}
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	a.warmPodGPUDiscoveryOnce(pod, containerName)
	nodeName := a.effectiveNodeName()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	crashCount, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
	restoreAttempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	restoreInterruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
	podUIDStr := strings.TrimSpace(string(pod.UID))
	activePodUID = strings.TrimSpace(activePodUID)
	if pod.Annotations[annRestoreDone] == "true" || a.hasInMemoryCompletedRestore(podUIDStr) {
		if restoredAt := a.resolvePodRestoredAt(ctx, pod, sm); !restoredAt.IsZero() && time.Since(restoredAt) >= 60*time.Second {
			smForReset := sm
			resetFields := map[string]interface{}{}
			if crashCount > 0 {
				resetFields["postRestoreCrashCount"] = int64(0)
			}
			if (activePodUID == "" || activePodUID == podUIDStr) && (phase == "Resumed" || phase == "Running") {
				if restoreAttempts > 0 {
					resetFields["restoreAttempts"] = int64(0)
				}
				if restoreInterruptions > 0 {
					resetFields["restoreInterruptions"] = int64(0)
				}
			}
			crResetOK := true
			if len(resetFields) > 0 {
				updated, uErr := a.updateHibernautWithStatus(ctx, pod, resetFields, false)
				if uErr != nil || updated == nil {
					crResetOK = false
				} else {
					smForReset = updated
					upPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
					upLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID")
					upActiveUID, _, _ := unstructured.NestedString(updated.Object, "status", "activePodUID")
					upAtt, _, _ := unstructured.NestedInt64(updated.Object, "status", "restoreAttempts")
					upIntr, _, _ := unstructured.NestedInt64(updated.Object, "status", "restoreInterruptions")
					upCrash, _, _ := unstructured.NestedInt64(updated.Object, "status", "postRestoreCrashCount")
					if (sm.GetUID() != "" && updated.GetUID() != "" && updated.GetUID() != sm.GetUID()) ||
						strings.TrimSpace(upPhase) != phase ||
						strings.TrimSpace(upLast) != strings.TrimSpace(lastSnap) ||
						(strings.TrimSpace(upActiveUID) != "" && strings.TrimSpace(upActiveUID) != podUIDStr) ||
						upAtt != 0 || upIntr != 0 || upCrash != 0 {
						crResetOK = false
					}
				}
			}
			trimmedLast := strings.TrimSpace(lastSnap)
			restoredSnap := strings.TrimSpace(pod.Annotations[annRestoreFrom])
			if crResetOK && a.gcsClient != nil && podUIDStr != "" && phase == "Resumed" && trimmedLast != "" &&
				(restoredSnap == "" || restoredSnap == trimmedLast) &&
				(activePodUID == "" || activePodUID == podUIDStr) {
				a.mu.Lock()
				alreadyReset := a.healthyResetPersisted != nil && a.healthyResetPersisted[podUIDStr] == trimmedLast
				a.mu.Unlock()
				if !alreadyReset {
					lastBkt, _, _ := unstructured.NestedString(smForReset.Object, "status", "snapshotBucket")
					prevID, _, _ := unstructured.NestedString(smForReset.Object, "status", "previousSnapshotID")
					prevBkt, _, _ := unstructured.NestedString(smForReset.Object, "status", "previousSnapshotBucket")
					a.enqueueHealthyReset(ctx, pod, smForReset, target, containerName, trimmedLast, lastBkt, prevID, prevBkt, restoredAt, restoreAttempts, restoreInterruptions, crashCount)
				}
			}
		}
	}
	if phase == "" || phase == "Pending" || (phase == "Suspended" && lastSnap == "") {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":         "Running",
			"containerName": containerName,
			"activePod":     pod.Name,
			"activePodUID":  podUIDStr,
			"currentNode":   nodeName,
			"targetNode":    "",
			"kueueEvicted":  false,
			"message":       fmt.Sprintf("Training running on Spot node %s", nodeName),
		}, false)
	} else if phase == "Migrating (ColdRestart)" && strings.TrimSpace(pod.Annotations[annRestoreFrom]) == "" && (activePod != pod.Name || (activePodUID != "" && podUIDStr != "" && activePodUID != podUIDStr) || (strings.TrimSpace(currentNode) == "" && pod.DeletionTimestamp == nil)) {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":         "Running (ColdRestart)",
			"containerName": containerName,
			"activePod":     pod.Name,
			"activePodUID":  podUIDStr,
			"currentNode":   nodeName,
			"targetNode":    "",
			"kueueEvicted":  false,
			"message":       fmt.Sprintf("Training running on Spot node %s after ColdRestart fallback (pod %s)", nodeName, pod.Name),
		}, false)
	} else if (phase == "Running" || phase == "Running (ColdRestart)" || phase == "Resumed") &&
		activePod == pod.Name && podUIDStr != "" && activePodUID != podUIDStr {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"activePodUID": podUIDStr,
		}, false)
	}
}

func (a *HibernautAgent) warmPodGPUDiscoveryOnce(pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil || a.rt == nil || workload.PodGPUCount(pod) <= 0 {
		return
	}
	uid := string(pod.UID)
	if uid == "" {
		return
	}
	if _, loaded := a.warmedGPUPods.LoadOrStore(uid, true); loaded {
		return
	}
	podCopy := pod.DeepCopy()
	go func() {
		warmCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cid, err := resolvePodContainerID(warmCtx, a.rt, podCopy, containerName)
		if err != nil || cid == "" {
			a.warmedGPUPods.Delete(uid)
			return
		}
		if _, err := executor.WarmContainerGPUDiscovery(warmCtx, a.rt, a.clientset, podCopy.Name, podCopy.Namespace, containerName, cid, a.log); err != nil {
			a.warmedGPUPods.Delete(uid)
		}
	}()
}

func (a *HibernautAgent) updateHibernaut(ctx context.Context, pod *corev1.Pod, fields map[string]interface{}, incrementPreemptions bool) *unstructured.Unstructured {
	sm, _ := a.updateHibernautWithStatus(ctx, pod, fields, incrementPreemptions)
	return sm
}

func (a *HibernautAgent) updateHibernautWithStatus(ctx context.Context, pod *corev1.Pod, fields map[string]interface{}, incrementPreemptions bool) (*unstructured.Unstructured, error) {
	if a == nil || a.dynClient == nil {
		return nil, nil
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return nil, nil
	}
	myNode := strings.TrimSpace(a.effectiveNodeName())
	clearedTrigger := false
	var lastSM *unstructured.Unstructured
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			return lastSM, err
		}
		lastSM = sm
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if curPhase == "Failed" || curPhase == "Completed" {
			if nextPhase, hasPhase := fields["phase"].(string); hasPhase && nextPhase != "" && nextPhase != curPhase {
				a.log.Info("Refusing to overwrite terminal Hibernaut phase",
					"hibernaut", target.HibernautName, "currentPhase", curPhase, "attemptedPhase", nextPhase)
				return sm, nil
			}
		}
		curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)
		if a.useControllerProxy() && myNode != "" && curCurrent != myNode && curTarget != myNode {
			if claimErr := a.claimRestoreTargetWithRetry(ctx, pod, target.HibernautName); claimErr != nil {
				return sm, claimErr
			}
			refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if rErr != nil {
				return sm, rErr
			}
			sm = refreshed
			lastSM = sm
			curPhase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
			curCurrent, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
			curTarget, _, _ = unstructured.NestedString(sm.Object, "status", "targetNode")
			curCurrent = strings.TrimSpace(curCurrent)
			curTarget = strings.TrimSpace(curTarget)
			if curPhase == "Failed" || curPhase == "Completed" {
				if nextPhase, hasPhase := fields["phase"].(string); hasPhase && nextPhase != "" && nextPhase != curPhase {
					a.log.Info("Refusing to overwrite terminal Hibernaut phase",
						"hibernaut", target.HibernautName, "currentPhase", curPhase, "attemptedPhase", nextPhase)
					return sm, nil
				}
			}
		}
		if incrementPreemptions && !clearedTrigger {
			anns := sm.GetAnnotations()
			if anns != nil && anns[annTriggerPreemption] != "" {
				clearedTrigger = true
				if a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, annTriggerPreemption) {
					if refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); rErr == nil {
						sm = refreshed
						lastSM = sm
						curCurrent, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
						curTarget, _, _ = unstructured.NestedString(sm.Object, "status", "targetNode")
						curCurrent = strings.TrimSpace(curCurrent)
						curTarget = strings.TrimSpace(curTarget)
					}
				}
			}
		}
		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		for k, v := range fields {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		// Keep status.activePodUID synchronized whenever a caller sets or clears status.activePod
		// without explicitly passing status.activePodUID so activePodUID is never left stale.
		if apRaw, hasAP := fields["activePod"]; hasAP {
			if _, hasAPUID := fields["activePodUID"]; !hasAPUID {
				if apStr, ok := apRaw.(string); ok {
					if strings.TrimSpace(apStr) == "" {
						status["activePodUID"] = ""
					} else if pod != nil && apStr == pod.Name {
						status["activePodUID"] = string(pod.UID)
					}
				}
			}
		}
		// when a departing source node clears currentNode/targetNode into a migration
		// phase while a parallel destination node already holds targetNode != myNode, preserve
		// targetNode so the destination agent retains status write authorization.
		nextPhaseStr, _ := fields["phase"].(string)
		if fields["currentNode"] == "" && fields["targetNode"] == "" &&
			(nextPhaseStr == "Migrating" || nextPhaseStr == "Migrating (ColdRestart)") &&
			curTarget != "" && myNode != "" && curTarget != myNode {
			status["targetNode"] = curTarget
		}
		if incrementPreemptions {
			count, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
			status["preemptionCount"] = count + 1
		}
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(sm.Object, status, "status")
		updated, uErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if uErr == nil {
			return updated, nil
		}
		lastErr = uErr
		if !apierrors.IsConflict(uErr) {
			return lastSM, uErr
		}
	}
	return lastSM, lastErr
}

type promoteOutcome int

const (
	promoteSucceeded promoteOutcome = iota
	promoteAbortedByWatchdog
	promoteSuperseded
	promoteNotFound
	promoteFailedTransient
)
