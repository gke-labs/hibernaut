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
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/restoreproxy"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) markPodRestoreDone(ctx context.Context, pod *corev1.Pod, contentUID string) bool {
	if pod == nil {
		return false
	}
	var explicitCID string
	if id := a.getRestoredContainerIdentity(string(pod.UID)); id != nil {
		explicitCID = id.ContainerID
	}
	if a.useControllerProxy() {
		var lastErr error
		var permErr *permanentControllerActionError
		reqCID := ""
		if workload.IsValidRestoredContainerID(explicitCID) {
			reqCID = workload.StripContainerIDScheme(explicitCID)
		}
		for attempt := 0; attempt < 4; attempt++ {
			if _, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
				Action:              internalauth.ActionMarkPodRestoreDone,
				PodNamespace:        pod.Namespace,
				PodName:             pod.Name,
				ExpectedPodUID:      string(pod.UID),
				RestoredContainerID: reqCID,
				SnapshotID:          strings.TrimSpace(contentUID),
			}); err == nil {
				return true
			} else {
				lastErr = err
				if errors.As(err, &permErr) && permErr.statusCode == http.StatusForbidden {
					break
				}
			}
			delay := 250 * time.Millisecond
			if attempt > 0 {
				delay = 500 * time.Millisecond
			}
			if sleepAgentWithContext(ctx, delay) != nil {
				break
			}
		}
		if lastErr != nil {
			if permErr != nil && permErr.statusCode == http.StatusForbidden {
				if uid := string(pod.UID); uid != "" && (permErr.denyReason == "snapshot_scope" || strings.Contains(lastErr.Error(), "snapshot_scope")) {
					a.mu.Lock()
					delete(a.restoredSnapshotID, uid)
					a.mu.Unlock()
				}
				a.log.Error(lastErr, "Controller proxy markPodRestoreDone rejected with 403; skipping retries", "pod", pod.Name, "denyReason", permErr.denyReason)
			} else {
				a.log.Error(lastErr, "Controller proxy markPodRestoreDone failed after retries", "pod", pod.Name)
			}
		}
		return false
	}
	if a.clientset == nil {
		return false
	}
	anns := map[string]string{
		annRestoreDone: "true",
	}
	if pod.Annotations == nil || strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredAt]) == "" {
		anns[workload.AnnotationRestoredAt] = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if idVal := workload.FormatRestoredContainerIdentity(pod, explicitCID); idVal != "" {
		anns[workload.AnnotationRestoredContainer] = idVal
	}
	if strings.TrimSpace(contentUID) != "" {
		anns[annRestoreFrom] = strings.TrimSpace(contentUID)
	}
	patchPayload := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": anns,
		},
	}
	patchBytes, err := json.Marshal(patchPayload)
	if err != nil {
		return false
	}
	for attempt := 0; attempt < 4; attempt++ {
		if _, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, k8stypes.MergePatchType, patchBytes, metav1.PatchOptions{}); pErr == nil {
			return true
		}
		delay := 250 * time.Millisecond
		if attempt > 0 {
			delay = 500 * time.Millisecond
		}
		if sleepAgentWithContext(ctx, delay) != nil {
			break
		}
	}
	return false
}

func (a *HibernautAgent) resolvePendingRestore(ctx context.Context, pod *corev1.Pod, pendingRestoreID string) (resolvedID string, ready bool, shouldColdFallback bool) {
	resolvedID, _, _, _, ready, shouldColdFallback = a.resolvePendingRestoreInfo(ctx, pod, pendingRestoreID)
	return resolvedID, ready, shouldColdFallback
}

func (a *HibernautAgent) resolvePendingRestoreInfo(ctx context.Context, pod *corev1.Pod, pendingRestoreID string) (resolvedID, resolvedBucket, inProgID, inProgBucket string, ready bool, shouldColdFallback bool) {
	if pod == nil || a.dynClient == nil {
		return "", "", "", "", false, false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return "", "", "", "", false, false
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", "", false, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgBkt, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	incompatSnapIDs, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs")
	inProg = strings.TrimSpace(inProg)
	inProgBkt = strings.TrimSpace(inProgBkt)
	lastSnap = strings.TrimSpace(lastSnap)
	lastBkt = strings.TrimSpace(lastBkt)
	prevSnap = strings.TrimSpace(prevSnap)
	prevBkt = strings.TrimSpace(prevBkt)
	restoreTarget = strings.TrimSpace(restoreTarget)
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)
	if inProgBkt == "" && pod.Annotations != nil {
		inProgBkt = strings.TrimSpace(pod.Annotations[annSnapshotBucket])
	}
	inProgBkt = a.sanitizeAllowedBucket(inProgBkt)
	if inProgBkt == "" {
		inProgBkt = a.localBucket
	}
	if lastBkt == "" && pod.Annotations != nil {
		lastBkt = strings.TrimSpace(pod.Annotations[annSnapshotBucket])
	}
	lastBkt = a.sanitizeAllowedBucket(lastBkt)
	prevBkt = a.sanitizeAllowedBucket(prevBkt)
	expectedSnap := strings.TrimSpace(strings.TrimPrefix(pendingRestoreID, pendingRestorePrefix))
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	abortExpectedPending := func() {
		if expectedSnap == "" {
			return
		}
		// Race 2: Immediately cancel any background prestage download or LiveTail session
		// for a pending:<snapID> capture that rolled back, failed, or was superseded.
		a.cancelSharedDownload(expectedSnap, containerName)
		if a.gcsClient != nil && a.cfg != nil {
			a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
		}
	}

	waitElapsed := time.Duration(0)
	if !pod.CreationTimestamp.IsZero() {
		waitElapsed = time.Since(pod.CreationTimestamp.Time)
	}
	maxPendingWait := time.Duration(parsePositiveIntEnv("HIBERNAUT_PENDING_CAPTURE_WAIT_SECONDS", 330)) * time.Second
	withinWaitWindow := waitElapsed < maxPendingWait
	if dlStr, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline"); strings.TrimSpace(dlStr) != "" {
		if dl, pErr := time.Parse(time.RFC3339, strings.TrimSpace(dlStr)); pErr == nil {
			// Allow 45s past captureDeadline so the controller watchdog (dl + 30s) has 15s to
			// verify and promote a committed snapshot before the destination agent times out.
			withinWaitWindow = time.Now().Before(dl.Add(45 * time.Second))
		}
	}

	if phase == "Snapshotting" && withinWaitWindow {
		if expectedSnap != "" && inProg != "" && inProg != expectedSnap {
			abortExpectedPending()
		}
		uid := string(pod.UID)
		a.mu.Lock()
		if a.loggedPendingWait == nil {
			a.loggedPendingWait = make(map[string]bool)
		}
		alreadyLogged := a.loggedPendingWait[uid]
		if !alreadyLogged {
			a.loggedPendingWait[uid] = true
		}
		a.mu.Unlock()
		if !alreadyLogged {
			a.log.Info("Replacement pod waiting for parallel preemption snapshot to commit in GCS",
				"pod", pod.Name, "podPhase", pod.Status.Phase, "node", a.cfg.NodeName, "inProgressSnapshotID", inProg, "bucket", inProgBkt, "expectedSnapshotID", expectedSnap)
		}
		return "", "", inProg, inProgBkt, false, false
	}

	// Defense-in-depth: if the wait window expired while the CR still tracks an in-progress
	// snapshot (for example if the source VM powered off immediately after writing gcs-index.json
	// and the controller watchdog has not yet promoted it), check GCS directly before failing.
	if phase == "Snapshotting" && inProg != "" && a.gcsClient != nil {
		if _, vErr := a.clientForPodAndBucket(pod, inProgBkt).VerifySnapshotCommitted(ctx, inProg, containerName); vErr == nil {
			a.log.Info("Verified in-progress preemption snapshot directly in GCS after wait deadline",
				"pod", pod.Name, "inProgressSnapshotID", inProg, "bucket", inProgBkt)
			return inProg, inProgBkt, "", "", true, false
		}
	}

	if strings.TrimSpace(phase) == "Failed" {
		abortExpectedPending()
		return "", "", "", "", true, true
	}

	effectiveSnap := lastSnap
	effectiveBkt := lastBkt
	if restoreTarget != "" && restoreTarget != exhaustedSnap && !slices.Contains(incompatSnapIDs, restoreTarget) {
		effectiveSnap = restoreTarget
		if restoreTarget == prevSnap {
			effectiveBkt = prevBkt
		}
	} else if effectiveSnap != "" && effectiveSnap != exhaustedSnap && slices.Contains(incompatSnapIDs, effectiveSnap) &&
		prevSnap != "" && prevSnap != exhaustedSnap && !slices.Contains(incompatSnapIDs, prevSnap) {
		effectiveSnap = prevSnap
		effectiveBkt = prevBkt
	}

	if (effectiveSnap == "" && lastSnap != "" && exhaustedSnap == lastSnap) ||
		(effectiveSnap != "" && (exhaustedSnap == effectiveSnap || slices.Contains(incompatSnapIDs, effectiveSnap))) {
		abortExpectedPending()
		return "", "", "", "", true, true
	}

	if effectiveSnap != "" {
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm); maxAge > 0 {
			createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, effectiveSnap, effectiveBkt, containerName)
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, time.Now().UTC()) {
				a.log.Info("Refusing expired committed snapshot during pending-restore resolution (maxSnapshotAge)",
					"pod", pod.Name, "pendingRestoreID", pendingRestoreID, "expiredSnapshotID", effectiveSnap, "maxSnapshotAge", maxAge.String())
				abortExpectedPending()
				return "", "", "", "", true, true
			}
		}
		if expectedSnap != "" && effectiveSnap != expectedSnap {
			abortExpectedPending()
		}
		uid := string(pod.UID)
		a.mu.Lock()
		if a.loggedPendingResolved == nil {
			a.loggedPendingResolved = make(map[string]bool)
		}
		alreadyLogged := a.loggedPendingResolved[uid]
		if !alreadyLogged {
			a.loggedPendingResolved[uid] = true
		}
		a.mu.Unlock()
		if !alreadyLogged {
			a.log.Info("Resolved pending-restore pod to committed GCS snapshot",
				"pod", pod.Name, "pendingRestoreID", pendingRestoreID, "resolvedSnapshotID", effectiveSnap, "bucket", effectiveBkt, "phase", phase)
		}
		return effectiveSnap, effectiveBkt, "", "", true, false
	}

	abortExpectedPending()
	return "", "", "", "", true, true
}

func (a *HibernautAgent) handlePendingCheckpointFailedFallback(ctx context.Context, pod *corev1.Pod, failedSnapID string) {
	if pod == nil {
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
	if a.restoredPods[uid] || a.activeRestores[uid] {
		a.mu.Unlock()
		return
	}
	a.activeRestores[uid] = true
	a.mu.Unlock()

	latchRestored := false
	defer func() {
		a.mu.Lock()
		delete(a.activeRestores, uid)
		unlatched := a.unlatchRestorePods != nil && a.unlatchRestorePods[uid]
		if a.unlatchRestorePods != nil {
			delete(a.unlatchRestorePods, uid)
		}
		if latchRestored && !unlatched {
			a.restoredPods[uid] = true
		}
		a.mu.Unlock()
	}()

	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	reasonMsg := fmt.Sprintf("preemption snapshot %s did not commit before node termination and no usable prior snapshot exists", failedSnapID)
	retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)

	var existingSM *unstructured.Unstructured
	var existingPhase, existingMsg, existingColdReason, expiredAnn, existingActivePod, existingActivePodUID string
	controllerAlreadyExpired := false
	expiredByMaxAge := false
	var expiredEventMsg string
	var expiredIDs []string
	var expiredRefs []agentExpiredSnapshotRef
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil && sm != nil {
			existingSM = sm
			existingPhase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
			existingPhase = strings.TrimSpace(existingPhase)
			if existingPhase == "Completed" {
				latchRestored = true
				a.log.Info("Skipping pending checkpoint fallback because Hibernaut is already Completed",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				return
			}
			existingMsg, _, _ = unstructured.NestedString(sm.Object, "status", "message")
			existingColdReason, _, _ = unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
			existingActivePod, _, _ = unstructured.NestedString(sm.Object, "status", "activePod")
			existingActivePodUID, _, _ = unstructured.NestedString(sm.Object, "status", "activePodUID")
			existingActivePod = strings.TrimSpace(existingActivePod)
			existingActivePodUID = strings.TrimSpace(existingActivePodUID)
			if anns := sm.GetAnnotations(); anns != nil {
				expiredAnn = strings.TrimSpace(anns[annExpiredSnapshotID])
			}
			trimmedFailedSnap := strings.TrimSpace(failedSnapID)
			if trimmedFailedSnap != "" && (expiredAnnotationMatchesSnapshot(expiredAnn, trimmedFailedSnap) ||
				(strings.Contains(existingColdReason, trimmedFailedSnap) && strings.Contains(existingColdReason, "exceeds maxSnapshotAge")) ||
				(existingPhase == "Failed" && strings.Contains(existingMsg, trimmedFailedSnap) && strings.Contains(existingMsg, "exceeds maxSnapshotAge"))) {
				controllerAlreadyExpired = true
				expiredByMaxAge = true
				reasonMsg = cmp.Or(
					strings.TrimSpace(existingColdReason),
					strings.TrimSpace(existingMsg),
					fmt.Sprintf("Snapshot %s expired before restore (maxSnapshotAge)", failedSnapID),
				)
			}
		}
	}

	otherPodOwnsActive := (existingActivePodUID != "" && existingActivePodUID != string(pod.UID)) ||
		(existingActivePod != "" && existingActivePod != pod.Name)
	isSupersededRunning := (existingPhase == "Running (ColdRestart)" || existingPhase == "Running" || existingPhase == "Resumed") && otherPodOwnsActive
	isTerminalFailed := existingPhase == "Failed"

	if !isTerminalFailed && !isSupersededRunning {
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, existingSM); maxAge > 0 {
			now := time.Now().UTC()
			if retainedLastID != "" {
				createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, existingSM, retainedLastID, retainedLastBkt, containerName)
				if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
					age := now.Sub(createdAt).Truncate(time.Second)
					expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", retainedLastID, age, maxAge)
					if !controllerAlreadyExpired {
						reasonMsg = expMsg
					}
					expiredByMaxAge = true
					expiredEventMsg = expMsg
					expiredIDs = append(expiredIDs, retainedLastID)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: retainedLastID, bucket: retainedLastBkt})
					retainedLastID = ""
					retainedLastBkt = ""
				}
			}
			if retainedPrevID != "" {
				prevCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, existingSM, retainedPrevID, retainedPrevBkt, containerName)
				if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
					expiredIDs = append(expiredIDs, retainedPrevID)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: retainedPrevID, bucket: retainedPrevBkt})
					retainedPrevID = ""
					retainedPrevBkt = ""
				}
			}
		}
	}
	emitExpiredEvent := func(targetSM *unstructured.Unstructured) {
		if expiredEventMsg == "" {
			return
		}
		refSM := targetSM
		if refSM == nil {
			refSM = existingSM
		}
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredEventMsg,
			a.eventRefsForPod(ctx, pod, refSM)...)
	}

	var containerID string
	if a.rt != nil {
		pollTimeout := restoreContainerPollTimeout
		if pollTimeout <= 0 {
			pollTimeout = 45 * time.Second
		}
		pollInterval := restoreContainerPollInterval
		if pollInterval <= 0 {
			pollInterval = 250 * time.Millisecond
		}
		deadline := time.Now().Add(pollTimeout)
		for {
			id, err := resolvePodContainerID(ctx, a.rt, pod, containerName)
			if err == nil && id != "" {
				containerID = id
				break
			}
			if time.Now().After(deadline) || sleepAgentWithContext(ctx, pollInterval) != nil {
				break
			}
		}
	}

	confirmControllerlessTerminalSentinel := func(msg string) bool {
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			return true
		}
		if a.rt == nil {
			a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, msg)
			return true
		}
		if containerID != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
				if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(msg+"\n")); wErr == nil {
					return true
				}
			}
		}
		a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, msg)
		return a.podHasTerminalControlSentinel(ctx, pod)
	}

	if isTerminalFailed {
		failMsg := cmp.Or(strings.TrimSpace(existingMsg), reasonMsg, "Hibernaut is already in terminal Failed phase")
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(failMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for already-Failed Hibernaut; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
		} else {
			wrote := false
			if containerID != "" && a.rt != nil {
				if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(failMsg+"\n")); wErr == nil {
						wrote = true
					}
				}
			}
			if !wrote {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, failMsg)
			}
		}
		latchRestored = true
		a.log.Info("Failing closed in handlePendingCheckpointFailedFallback because Hibernaut is already Failed",
			"pod", pod.Name, "failedSnapID", failedSnapID)
		return
	}

	if isSupersededRunning {
		supersededMsg := fmt.Sprintf("Pod %s superseded because Hibernaut is already %s on activePod %s",
			pod.Name, existingPhase, cmp.Or(existingActivePod, existingActivePodUID))
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(supersededMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for superseded pod; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID, "phase", existingPhase)
				return
			}
		} else {
			wrote := false
			if containerID != "" && a.rt != nil {
				if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(supersededMsg+"\n")); wErr == nil {
						wrote = true
					}
				}
			}
			if !wrote {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, supersededMsg)
			}
		}
		latchRestored = true
		a.log.Info("Skipping pending checkpoint fallback because another Pod already owns active Hibernaut phase",
			"pod", pod.Name, "phase", existingPhase, "activePod", existingActivePod, "activePodUID", existingActivePodUID)
		return
	}

	if getFallbackPolicy(pod) != workload.FallbackColdRestart {
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(reasonMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for pending checkpoint fallback under fallbackPolicy=Fail; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
		} else if containerID != "" && a.rt != nil {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
				_ = writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(reasonMsg+"\n"))
			}
		}
		latchRestored = true
		failFields := map[string]interface{}{
			"phase":                    "Failed",
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"message":                  reasonMsg,
		}
		if len(expiredIDs) > 0 {
			failFields["lastSnapshotID"] = retainedLastID
			failFields["snapshotBucket"] = retainedLastBkt
			failFields["previousSnapshotID"] = retainedPrevID
			failFields["previousSnapshotBucket"] = retainedPrevBkt
			failFields["restoreTargetSnapshotID"] = ""
			if retainedLastID == "" {
				failFields["lastSnapshotCreatedAt"] = ""
			}
			if retainedPrevID == "" {
				failFields["previousSnapshotCreatedAt"] = ""
			}
		}
		sm := a.updateHibernaut(ctx, pod, failFields, false)
		emitExpiredEvent(sm)
		if len(expiredIDs) > 0 {
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Failed", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		}
		return
	}

	// Check whether controller or source agent already incremented coldRestartCount on the failed
	// or maxSnapshotAge-expired checkpoint.
	coldCount := a.getColdRestartCount(ctx, pod)
	alreadyCounted := false
	if existingSM != nil {
		ph, _, _ := unstructured.NestedString(existingSM.Object, "status", "phase")
		ph = strings.TrimSpace(ph)
		if (ph == "Migrating (ColdRestart)" || controllerAlreadyExpired ||
			(ph == "Pending" && (expiredAnn != "" || strings.Contains(existingColdReason, "exceeds maxSnapshotAge")))) && coldCount > 0 {
			alreadyCounted = true
		}
	}
	commitColdCount := func() {
		if !alreadyCounted {
			coldCount++
			metrics.Default().RecordColdRestart("checkpoint")
		}
	}

	buildColdFields := func(phase, msg string, active bool) map[string]interface{} {
		fields := map[string]interface{}{
			"phase":                    phase,
			"lastSnapshotID":           retainedLastID,
			"snapshotBucket":           retainedLastBkt,
			"previousSnapshotID":       retainedPrevID,
			"previousSnapshotBucket":   retainedPrevBkt,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"restoreTargetSnapshotID":  "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    reasonMsg,
			"message":                  msg,
		}
		if retainedLastID != "" {
			fields["exhaustedSnapshotID"] = retainedLastID
		} else if len(expiredIDs) > 0 {
			fields["lastSnapshotCreatedAt"] = ""
		}
		if retainedPrevID == "" && len(expiredIDs) > 0 {
			fields["previousSnapshotCreatedAt"] = ""
		}
		if active {
			fields["activePod"] = pod.Name
			fields["activePodUID"] = string(pod.UID)
			fields["currentNode"] = a.effectiveNodeName()
			fields["targetNode"] = ""
			fields["preemptedNode"] = ""
			fields["kueueEvicted"] = false
		} else {
			fields["activePod"] = ""
			fields["activePodUID"] = ""
			fields["currentNode"] = ""
			fields["targetNode"] = ""
		}
		return fields
	}

	if pod.Annotations[annEntrypointContainer] == "true" {
		if isControllerlessKindPod(pod) {
			coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
				failedSnapID, pod.Name)
			if expiredByMaxAge {
				coldMsg = fmt.Sprintf("%s; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
					reasonMsg, pod.Name)
			}
			if !confirmControllerlessTerminalSentinel(coldMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for pending checkpoint fallback on controllerless ENTRYPOINT-only container; leaving pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
			latchRestored = true
			commitColdCount()
			sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
			emitExpiredEvent(sm)
			if !alreadyCounted {
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(ctx, pod, sm)...)
			}
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			return
		}
		latchRestored = true
		commitColdCount()
		coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot; recreating ENTRYPOINT container from step 0", failedSnapID)
		if expiredByMaxAge {
			coldMsg = fmt.Sprintf("%s; recreating ENTRYPOINT container from step 0", reasonMsg)
		}
		sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
		emitExpiredEvent(sm)
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	if isControllerlessKindPod(pod) && a.rt != nil && containerID == "" {
		a.log.Info("Container not yet started for in-place ColdRestart during pending checkpoint fallback (for example slow image pull); leaving controllerless pod unlatched to retry",
			"pod", pod.Name, "failedSnapID", failedSnapID)
		return
	}

	if prepErr := a.prepareInPlaceColdRestart(ctx, pod, containerID, reasonMsg, false); prepErr != nil {
		if isControllerlessKindPod(pod) {
			a.log.Error(prepErr, "In-place ColdRestart preparation failed on controllerless pod; failing placeholder without deleting pod", "pod", pod.Name)
			coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot and in-place ColdRestart setup failed (%v) on controllerless pod %s; failing placeholder without deleting pod (no controller owner)",
				failedSnapID, prepErr, pod.Name)
			if expiredByMaxAge {
				coldMsg = fmt.Sprintf("%s and in-place ColdRestart setup failed (%v) on controllerless pod %s; failing placeholder without deleting pod (no controller owner)",
					reasonMsg, prepErr, pod.Name)
			}
			if !confirmControllerlessTerminalSentinel(coldMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile after failed in-place ColdRestart setup on controllerless pod; leaving pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
			latchRestored = true
			commitColdCount()
			sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
			emitExpiredEvent(sm)
			if !alreadyCounted {
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(ctx, pod, sm)...)
			}
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			return
		}
		latchRestored = true
		commitColdCount()
		a.log.Error(prepErr, "In-place ColdRestart preparation failed for pending-restore fallback; recreating pod from step 0", "pod", pod.Name)
		coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot and in-place ColdRestart setup failed (%v); recreating pod %s from step 0",
			failedSnapID, prepErr, pod.Name)
		if expiredByMaxAge {
			coldMsg = fmt.Sprintf("%s and in-place ColdRestart setup failed (%v); recreating pod %s from step 0",
				reasonMsg, prepErr, pod.Name)
		}
		sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
		emitExpiredEvent(sm)
		if !alreadyCounted {
			events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
				a.eventRefsForPod(ctx, pod, sm)...)
		}
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	latchRestored = true
	commitColdCount()
	coldMsg := fmt.Sprintf("Snapshot %s interrupted before deadline with no usable prior snapshot; fallbackPolicy=ColdRestart started workload from step 0 in replacement pod %s on node %s",
		failedSnapID, pod.Name, a.effectiveNodeName())
	if expiredByMaxAge {
		coldMsg = fmt.Sprintf("%s; fallbackPolicy=ColdRestart started workload from step 0 in replacement pod %s on node %s",
			reasonMsg, pod.Name, a.effectiveNodeName())
	}
	sm := a.updateHibernaut(ctx, pod, buildColdFields("Running (ColdRestart)", coldMsg, true), false)
	emitExpiredEvent(sm)
	if !alreadyCounted {
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, sm)...)
	}
	a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Running (ColdRestart)", expiredIDs...)
	a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
}

func podInitContainersStillRunning(pod *corev1.Pod) bool {
	if pod == nil || len(pod.Spec.InitContainers) == 0 {
		return false
	}
	if len(pod.Status.InitContainerStatuses) < len(pod.Spec.InitContainers) {
		return true
	}
	for _, ics := range pod.Status.InitContainerStatuses {
		if ics.State.Terminated == nil {
			return true
		}
	}
	return false
}

var errRestorePodTerminatedInQueue = errors.New("pod deleted or entered terminal phase while queued for restore slot")

func (a *HibernautAgent) isRestoreTargetPodGoneOrTerminal(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || a.clientset == nil || pod == nil {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	livePod, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(checkCtx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return apierrors.IsNotFound(err)
	}
	if pod.UID != "" && livePod.UID != "" && livePod.UID != pod.UID {
		return true
	}
	if livePod.DeletionTimestamp != nil {
		return true
	}
	return livePod.Status.Phase == corev1.PodSucceeded || livePod.Status.Phase == corev1.PodFailed
}

func restoreSlotLeaseKey(pod *corev1.Pod, contentUID string) string {
	if pod != nil && strings.TrimSpace(string(pod.UID)) != "" {
		return strings.TrimSpace(string(pod.UID))
	}
	if pod != nil {
		return pod.Namespace + "/" + pod.Name + "/" + strings.TrimSpace(contentUID)
	}
	return strings.TrimSpace(contentUID)
}

func (a *HibernautAgent) releaseSharedRestoreSlotLease(leaseKey string) {
	a.slotMu.Lock()
	entry, ok := a.activeSlotLeases[leaseKey]
	if !ok || entry == nil {
		a.slotMu.Unlock()
		return
	}
	entry.refs--
	if entry.refs > 0 {
		a.slotMu.Unlock()
		return
	}
	delete(a.activeSlotLeases, leaseKey)
	cancelRenew := entry.cancelRenew
	releaseYield := entry.releaseYield
	entry.releaseYield = nil
	podCopy := entry.pod
	snapID := entry.snapshotID
	a.slotMu.Unlock()

	if cancelRenew != nil {
		cancelRenew()
	}
	if releaseYield != nil {
		releaseYield()
	}
	relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.releaseRestoreSlot(relCtx, podCopy, snapID)
}

func (a *HibernautAgent) startRestoreSlotLeaseRenewal(renewCtx context.Context, leaseKey string) {
	interval := restoreSlotRenewInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-renewCtx.Done():
			return
		case <-ticker.C:
			a.slotMu.Lock()
			entry := a.activeSlotLeases[leaseKey]
			var podCopy *corev1.Pod
			var snapID string
			if entry != nil && entry.refs > 0 {
				podCopy = entry.pod
				snapID = entry.snapshotID
			}
			a.slotMu.Unlock()
			if podCopy == nil {
				return
			}
			reqCtx, cancel := context.WithTimeout(renewCtx, 10*time.Second)
			resp, err := a.acquireRestoreSlot(reqCtx, podCopy, snapID)
			cancel()
			if err != nil {
				continue
			}
			a.slotMu.Lock()
			cur := a.activeSlotLeases[leaseKey]
			if cur != nil && cur.refs > 0 {
				if resp.WaveActive && cur.releaseYield == nil {
					cur.releaseYield = gcsstore.AcquireLiveTailYield()
				} else if !resp.WaveActive && cur.releaseYield != nil {
					rel := cur.releaseYield
					cur.releaseYield = nil
					rel()
				}
			}
			a.slotMu.Unlock()
		}
	}
}

func (a *HibernautAgent) waitForRestoreSlot(ctx context.Context, pod *corev1.Pod, contentUID string) (func(), error) {
	noop := func() {}
	if !a.useControllerProxy() || pod == nil {
		return noop, nil
	}
	leaseKey := restoreSlotLeaseKey(pod, contentUID)
	a.slotMu.Lock()
	if a.activeSlotLeases == nil {
		a.activeSlotLeases = make(map[string]*agentRestoreSlotLease)
	}
	if existing := a.activeSlotLeases[leaseKey]; existing != nil && existing.refs > 0 {
		existing.refs++
		a.slotMu.Unlock()
		var once sync.Once
		return func() {
			once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
		}, nil
	}
	a.slotMu.Unlock()

	var waitYield func()
	clearWaitYield := func() {
		if waitYield != nil {
			waitYield()
			waitYield = nil
		}
	}
	defer clearWaitYield()

	loggedWave := false
	for {
		if a.isRestoreTargetPodGoneOrTerminal(ctx, pod) {
			return noop, errRestorePodTerminatedInQueue
		}
		resp, err := a.acquireRestoreSlot(ctx, pod, contentUID)
		if err != nil {
			return noop, err
		}
		if resp.Granted {
			clearWaitYield()
			a.slotMu.Lock()
			if existing := a.activeSlotLeases[leaseKey]; existing != nil && existing.refs > 0 {
				existing.refs++
				a.slotMu.Unlock()
				var once sync.Once
				return func() {
					once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
				}, nil
			}
			renewCtx, cancelRenew := context.WithCancel(context.Background())
			var leaseYield func()
			if resp.WaveActive {
				leaseYield = gcsstore.AcquireLiveTailYield()
			}
			a.activeSlotLeases[leaseKey] = &agentRestoreSlotLease{
				refs:         1,
				pod:          pod.DeepCopy(),
				snapshotID:   strings.TrimSpace(contentUID),
				cancelRenew:  cancelRenew,
				releaseYield: leaseYield,
			}
			a.slotMu.Unlock()
			go a.startRestoreSlotLeaseRenewal(renewCtx, leaseKey)

			var once sync.Once
			return func() {
				once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
			}, nil
		}
		if resp.WaveActive && waitYield == nil {
			waitYield = gcsstore.AcquireLiveTailYield()
		} else if !resp.WaveActive && waitYield != nil {
			clearWaitYield()
		}
		retryWait := 2 * time.Second
		if resp.RetryAfterMs > 0 {
			retryWait = min(time.Duration(resp.RetryAfterMs)*time.Millisecond, 10*time.Second)
		}
		if !loggedWave {
			loggedWave = true
			a.log.Info("Regional restore bandwidth budget saturated; queuing snapshot download in wave",
				"pod", pod.Name,
				"contentUID", contentUID,
				"wave_active", resp.WaveActive,
				"usedGbps", resp.UsedGbps,
				"budgetGbps", resp.BudgetGbps,
				"retryAfterMs", retryWait.Milliseconds(),
			)
		}
		if sErr := restoreSlotPollSleepFn(ctx, retryWait); sErr != nil {
			return noop, sErr
		}
	}
}

func (a *HibernautAgent) clearActiveRestoreLease(ctx context.Context, pod *corev1.Pod) {
	if pod == nil || a.dynClient == nil {
		return
	}
	clearCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_ = a.updateHibernaut(clearCtx, pod, map[string]interface{}{
		"activeRestoreSnapshotID": "",
		"activeRestoreStartedAt":  "",
	}, false)
}

func resolvePodControlVolumeName(pod *corev1.Pod) string {
	if pod != nil {
		for i := range pod.Spec.Containers {
			for _, vm := range pod.Spec.Containers[i].VolumeMounts {
				if filepath.Clean(strings.TrimSpace(vm.MountPath)) == podcontract.SnapshotControlMountPath && strings.TrimSpace(vm.Name) != "" {
					return strings.TrimSpace(vm.Name)
				}
			}
		}
	}
	return podcontract.SnapshotControlVolumeName
}

func (a *HibernautAgent) computeRestoreHeartbeatCeilingSeconds() int64 {
	queueSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS",
		parsePositiveIntEnv(restoreproxy.RestoreQueueTimeoutSecondsEnv, int(restoreproxy.DefaultQueueWaitTimeout/time.Second)))
	queueTimeout := time.Duration(queueSec) * time.Second

	maxRestoreTimeout := a.resolveRestoreTimeout()
	if !parseBoolOption(nil, "", "HIBERNAUT_RESTORE_TIMEOUT_STRICT", false) && maxRestoreTimeout < restoreproxy.DefaultMaxRestoreTimeout {
		maxRestoreTimeout = restoreproxy.DefaultMaxRestoreTimeout
	}
	for _, envKey := range []string{"HIBERNAUT_MAX_RESTORE_TIMEOUT_SECONDS", restoreproxy.MaxRestoreTimeoutSecondsEnv} {
		if sec := parsePositiveIntEnv(envKey, 0); sec > 0 {
			if d := time.Duration(sec) * time.Second; d > maxRestoreTimeout {
				maxRestoreTimeout = d
			}
		}
	}

	ceiling := min(restoreproxy.ComputeMaxRestoreWaitCeiling(queueTimeout, maxRestoreTimeout), restoreproxy.MaxHardRestoreWaitCeiling)
	return int64(ceiling / time.Second)
}

func (a *HibernautAgent) computeRestoreHeartbeatCeilingSecondsForPod(pod *corev1.Pod) int64 {
	baseSec := a.computeRestoreHeartbeatCeilingSeconds()
	if !isGangPod(pod) {
		return baseSec
	}
	maxSec := int64(restoreproxy.MaxHardRestoreWaitCeiling / time.Second)
	barrier := a.effectiveGangRestoreBarrierTimeout(pod)
	if barrier <= 0 {
		return baseSec
	}
	barrierSec := int64(barrier / time.Second)
	if barrier%time.Second != 0 {
		barrierSec++
	}
	if barrierSec >= maxSec || baseSec >= maxSec || maxSec-baseSec <= 2*barrierSec {
		return maxSec
	}
	return baseSec + 2*barrierSec
}

func resolvePlaceholderContainerIDForControl(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) string {
	if pod == nil {
		return ""
	}
	if strings.TrimSpace(containerName) == "" && len(pod.Spec.Containers) > 0 {
		containerName = pod.Spec.Containers[0].Name
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName {
			if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
				return cid
			}
		}
	}
	if rt != nil && strings.TrimSpace(containerName) != "" {
		cid, _ := resolvePodContainerID(ctx, rt, pod, containerName)
		return cid
	}
	return ""
}

func (a *HibernautAgent) writePodRestoreHeartbeat(ctx context.Context, pod *corev1.Pod, containerName, stage string) {
	if a == nil || pod == nil {
		return
	}
	ceilingSec := a.computeRestoreHeartbeatCeilingSecondsForPod(pod)
	payload := []byte(fmt.Sprintf("ts=%d\nstage=%s\nceiling_seconds=%d\n", time.Now().UnixNano(), stage, ceilingSec))
	wrote := false
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && !strings.Contains(uid, "/") && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			root, err := os.OpenRoot(ctrlDir)
			if err != nil {
				continue
			}
			randSuffix, rErr := internalauth.GenerateRandomHex(8)
			if rErr != nil || randSuffix == "" {
				_ = root.Close()
				continue
			}
			tmpName := fmt.Sprintf(".restore-heartbeat.%s.tmp", randSuffix)
			if f, cErr := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); cErr == nil {
				_, wErr := f.Write(payload)
				clErr := f.Close()
				if wErr == nil && clErr == nil && root.Rename(tmpName, podcontract.RestoreHeartbeatFile) == nil {
					wrote = true
				} else {
					_ = root.Remove(tmpName)
				}
			}
			_ = root.Close()
			if wrote {
				break
			}
		}
	}
	if !wrote && a.rt != nil && writeControlSentinelFn != nil {
		if cid := resolvePlaceholderContainerIDForControl(ctx, a.rt, pod, containerName); cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid); err == nil && placeholderPID > 0 {
				_ = writeControlSentinelFn(placeholderPID, podcontract.RestoreHeartbeatFile, payload)
			}
		}
	}
}

func (a *HibernautAgent) removePodRestoreHeartbeat(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil {
		return
	}
	removed := false
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && !strings.Contains(uid, "/") && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			if root, err := os.OpenRoot(ctrlDir); err == nil {
				rmErr := root.Remove(podcontract.RestoreHeartbeatFile)
				_ = root.Close()
				if rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
					removed = true
				}
			}
		}
	}
	if !removed && a.rt != nil && removeControlSentinelFn != nil {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		rmCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 2*time.Second)
		defer cancel()
		if cid := resolvePlaceholderContainerIDForControl(rmCtx, a.rt, pod, containerName); cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(rmCtx, cid); err == nil && placeholderPID > 0 {
				_ = removeControlSentinelFn(placeholderPID, podcontract.RestoreHeartbeatFile)
			}
		}
	}
}

func (a *HibernautAgent) startPodRestoreHeartbeatLoop(ctx context.Context, pod *corev1.Pod, containerName string) func() {
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	interval := restoreHeartbeatInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	a.writePodRestoreHeartbeat(hbCtx, pod, containerName, "restore_active")
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				a.writePodRestoreHeartbeat(hbCtx, pod, containerName, "restore_active")
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
			a.removePodRestoreHeartbeat(ctx, pod, containerName)
		})
	}
}

func (a *HibernautAgent) enforcePostCRIUCgroupKillBackstop(ctx context.Context, _ *corev1.Pod, containerID string, restoreErr error) error {
	if !executor.IsPostCRIUSecurityFailure(restoreErr) {
		return nil
	}
	var cgRel string
	if a != nil && a.rt != nil && strings.TrimSpace(containerID) != "" && resolveCgroupRootFromHostPIDFn != nil {
		if hostPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && hostPID > 0 {
			cgRel, _ = resolveCgroupRootFromHostPIDFn(hostPID)
		}
	}
	relClean, vErr := snapshotruntime.ValidateContainerLeafCgroupForKill(cgRel)
	if vErr != nil {
		if a != nil {
			a.log.Error(vErr, "Host-side post-CRIU cgroup.kill backstop rejected invalid or unsafe cgroup path",
				"cgroup", cgRel, "containerID", containerID)
		}
		return vErr
	}

	cgBase := strings.TrimSpace(hostCgroupRootPath)
	if cgBase == "" || cgBase == snapshotruntime.HostCgroupPath {
		if _, err := os.Stat(filepath.Join("/host/sys/fs/cgroup", relClean)); err == nil {
			cgBase = "/host/sys/fs/cgroup"
		} else {
			cgBase = resolveEffectiveHostCgroupBase(cgRel)
		}
	}
	if err := snapshotruntime.KillContainerCgroup(cgBase, cgRel); err != nil {
		if a != nil {
			a.log.Error(err, "Host-side post-CRIU cgroup.kill backstop failed",
				"cgroupBase", cgBase, "cgroup", cgRel)
		}
		return err
	}
	if a != nil {
		a.log.Info("Enforced host-side container leaf cgroup.kill backstop after post-CRIU cleanup/security failure",
			"cgroupBase", cgBase, "cgroup", cgRel)
	}
	return nil
}
