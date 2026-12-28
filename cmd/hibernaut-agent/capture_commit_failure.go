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
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) promoteCommittedCapture(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
) {
	a.promoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, nil, nil)
}

func (a *HibernautAgent) isWorkloadCurrentlyKueueSuspended(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || pod == nil {
		return true
	}
	target, ok, _, _, _ := a.resolvePodTargetWithDeployment(ctx, pod)
	if !ok {
		target, ok = resolvePodMigrationTarget(pod)
	}
	if !ok {
		return true
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	// 1. Inspect Hibernaut CR: if already in Migrating/Restoring/Resumed or a replacement
	// destination node claimed targetNode, the workload is no longer suspended. Also recover
	// spec.workloadKind / spec.workloadName if pod was already disowned mid-capture.
	myNode := strings.TrimSpace(a.effectiveNodeName())
	if a.dynClient != nil && target.HibernautName != "" {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(checkCtx, target.HibernautName, metav1.GetOptions{}); err == nil && sm != nil {
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smPhase = strings.TrimSpace(smPhase)
			if smPhase == "Migrating" || smPhase == "Restoring" || smPhase == "Resumed" {
				return false
			}
			smTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
			smTarget = strings.TrimSpace(smTarget)
			if smTarget != "" && smTarget != myNode {
				return false
			}
			if target.WorkloadKind == workload.KindPod {
				specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
				specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
				if strings.TrimSpace(specKind) != "" && strings.TrimSpace(specName) != "" {
					target.WorkloadKind = strings.TrimSpace(specKind)
					target.WorkloadName = strings.TrimSpace(specName)
				}
			}
		}
	}

	// 2. Check if a non-terminating replacement Pod (e.g., carrying restore-from) already exists.
	if a.clientset != nil && target.HibernautName != "" {
		if podList, err := a.clientset.CoreV1().Pods(pod.Namespace).List(checkCtx, metav1.ListOptions{
			LabelSelector: workload.LabelMigration + "=" + target.HibernautName,
		}); err == nil && podList != nil {
			for i := range podList.Items {
				p := &podList.Items[i]
				if p.UID == pod.UID || p.Name == pod.Name {
					continue
				}
				if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
					continue
				}
				if p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
					continue
				}
				if strings.TrimSpace(p.Annotations[annRestoreFrom]) != "" || len(p.OwnerReferences) > 0 {
					return false
				}
			}
		}
	}

	// 3. Check live parent workload suspension state. On NotFound (such as MultiKueue worker
	// mirror eviction or tests without a parent object) or transient error, default conservatively
	// to true so genuine suspensions remain Suspended.
	switch target.WorkloadKind {
	case workload.KindJob:
		if a.clientset == nil {
			return true
		}
		job, err := a.clientset.BatchV1().Jobs(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || job == nil || job.DeletionTimestamp != nil {
			return true
		}
		return ptr.Deref(job.Spec.Suspend, false)
	case workload.KindJobSet:
		if a.dynClient == nil {
			return true
		}
		js, err := a.dynClient.Resource(jobSetGVR).Namespace(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || js == nil || js.GetDeletionTimestamp() != nil {
			return true
		}
		susp, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend")
		return susp
	case workload.KindPyTorchJob:
		if a.dynClient == nil {
			return true
		}
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || ptj == nil || ptj.GetDeletionTimestamp() != nil {
			return true
		}
		susp, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
		return susp
	case workload.KindStatefulSet:
		if a.clientset == nil {
			return true
		}
		sts, err := a.clientset.AppsV1().StatefulSets(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || sts == nil || sts.DeletionTimestamp != nil {
			return true
		}
		reps := ptr.Deref(sts.Spec.Replicas, 1)
		if ord, okOrd := parseAgentPodOrdinal(pod.Name); reps <= 0 || (okOrd && !workload.StatefulSetOrdinalInRange(sts, ord)) {
			return true
		}
		return false
	case workload.KindRayCluster, workload.KindRayJob:
		return a.isRayRootInactiveForCommitFailure(checkCtx, pod, target)
	case workload.KindDeployment:
		if a.clientset == nil {
			return true
		}
		dep, err := a.clientset.AppsV1().Deployments(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || dep == nil || dep.DeletionTimestamp != nil {
			return true
		}
		return ptr.Deref(dep.Spec.Replicas, 1) <= 0
	default:
		return true
	}
}

func (a *HibernautAgent) promoteCommittedCaptureWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) {
	_ = a.promoteCommittedCaptureWithBeforeDelete(ctx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, earlyStatusPersisted, earlyStatusDone, nil)
}

func (a *HibernautAgent) promoteCommittedCaptureWithBeforeDelete(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
	beforeDelete func(context.Context) bool,
) bool {
	deleteSkipped, _ := a.promoteCommittedCaptureDetailed(ctx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, earlyStatusPersisted, earlyStatusDone, beforeDelete, nil)
	return deleteSkipped
}

func (a *HibernautAgent) promoteCommittedCaptureDetailed(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
	beforeDelete func(context.Context) bool,
	podDeleted *bool,
) (bool, promoteOutcome) {
	recordDelete := func(ok bool) {
		if podDeleted != nil {
			*podDeleted = ok
		}
	}
	if pod != nil {
		releaseHealthyReset := a.blockAndCancelHealthyReset(string(pod.UID))
		defer releaseHealthyReset()
	}
	nodeName := a.effectiveNodeName()
	elapsed := time.Since(start)
	duration := elapsed.Round(time.Millisecond).String()
	metrics.Default().ObserveCheckpoint(elapsed.Seconds(), totalBytes, throughputMBps)
	a.cleanupLocalSnapshotAsync(contentUID, containerName)

	// If Kueue re-admitted the workload (or spawned a replacement Pod) while
	// this preemption capture was still uploading, promote directly to Migrating instead of Suspended.
	midCaptureReadmitted := false
	if intent.postPhase == "Suspended" && !a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
		intent.postPhase = "Migrating"
		intent.isKueueSuspend = false
		intent.disownPod = !isControllerlessKindPod(pod)
		midCaptureReadmitted = true
	}

	a.log.Info("Checkpoint completed and verified committed",
		"pod", pod.Name,
		"contentUID", contentUID,
		"bucket", uploadBucket,
		"postPhase", intent.postPhase,
		"midCaptureReadmitted", midCaptureReadmitted,
		"localDuration", localDuration.String(),
		"totalDuration", duration,
	)

	msg := fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; migrating workload off node %s",
		contentUID, duration, localDuration.String(), uploadSummary, nodeName)
	if midCaptureReadmitted {
		msg = fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; workload re-admitted during capture, migrating off node %s",
			contentUID, duration, localDuration.String(), uploadSummary, nodeName)
	} else if intent.isKueueSuspend {
		msg = fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; workload suspended on Kueue eviction (%s) and ready for re-admission",
			contentUID, duration, localDuration.String(), uploadSummary, intent.reasonLabel)
	} else if intent.reasonLabel == "DeploymentHibernate" {
		msg = fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; Deployment hibernated on scale-to-zero and ready to warm-restore on scale-up",
			contentUID, duration, localDuration.String(), uploadSummary)
	}

	migrationFields := map[string]interface{}{
		"phase":                    intent.postPhase,
		"lastSnapshotID":           contentUID,
		"snapshotBucket":           uploadBucket,
		"lastSnapshotCreatedAt":    time.Now().UTC().Format(time.RFC3339),
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"captureDeadline":          "",
		"containerName":            containerName,
		"lastSnapshotDuration":     duration,
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            intent.preemptedNode,
		"restoreAttempts":          int64(0),
		"restoreInterruptions":     int64(0),
		"postRestoreCrashCount":    int64(0),
		"restoreTargetSnapshotID":  "",
		"exhaustedSnapshotID":      "",
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"failedRestoreNodes":       []interface{}{},
		"incompatibleRestoreNodes": []interface{}{},
		"incompatibleAccelerators": []interface{}{},
		"targetAccelerator":        nil,
		"message":                  msg,
	}
	if !a.isCPUNodeClass() && workload.PodRequestsGPUs(pod) {
		if srcAccel := a.currentNodeGKEAccelerator(ctx); srcAccel != "" {
			migrationFields["targetAccelerator"] = srcAccel
		}
	}
	a.clearSnapshotExitCountsForPod(pod)
	if intent.isKueueSuspend {
		migrationFields["kueueEvicted"] = true
	} else if midCaptureReadmitted || intent.reasonLabel == "DeploymentHibernate" {
		migrationFields["kueueEvicted"] = false
	}
	if prevCommittedID != "" && prevCommittedID != contentUID {
		migrationFields["previousSnapshotID"] = prevCommittedID
		migrationFields["previousSnapshotBucket"] = prevCommittedBucket
	}
	sm, outcome, curLastSnap := a.casPromoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, migrationFields, earlyStatusPersisted, earlyStatusDone)
	if outcome == promoteAbortedByWatchdog {
		curLastSnap = strings.TrimSpace(curLastSnap)
		prevTrim := strings.TrimSpace(prevCommittedID)
		noNewerReplacement := (prevTrim != "" && curLastSnap == prevTrim) || (prevTrim == "" && curLastSnap == "")
		if noNewerReplacement {
			retainMsg := fmt.Sprintf("Retaining committed snapshot %s in %s after watchdog promotion abort because Hibernaut lastSnapshotID (%q) has no newer replacement; orphan GC will manage lifecycle",
				contentUID, storageLabelForClient(a.gcsClient), curLastSnap)
			a.log.Info("WARNING: "+retainMsg,
				"pod", pod.Name,
				"contentUID", contentUID,
				"bucket", uploadBucket,
				"curLastSnapshotID", curLastSnap,
				"prevCommittedID", prevTrim,
			)
			refs := a.eventRefsForPod(ctx, pod, sm)
			events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonSnapshotRetainedOnAbort, retainMsg, refs...)
			return false, outcome
		}
		a.log.Info("WARNING: Aborting late snapshot promotion because Hibernaut CR was already replaced by newer snapshot",
			"pod", pod.Name,
			"contentUID", contentUID,
			"bucket", uploadBucket,
			"curLastSnapshotID", curLastSnap,
		)
		if a.gcsClient != nil && strings.TrimSpace(contentUID) != "" {
			if shouldDeferCommittedGangSnapshotDelete(pod, sm) {
				a.log.Info("Deferring committed gang snapshot deletion to controller GC after aborted promotion",
					"pod", pod.Name, "contentUID", contentUID, "bucket", uploadBucket)
			} else {
				delCtx, cancelDel := context.WithTimeout(context.Background(), 45*time.Second)
				defer cancelDel()
				_, _ = a.deleteSnapshotFromBuckets(delCtx, pod.Namespace, contentUID, uploadBucket)
			}
		}
		return false, outcome
	}
	if outcome == promoteSuperseded {
		supReason := "SnapshotSuperseded"
		supMsg := fmt.Sprintf("Retaining committed snapshot %s in %s without overwriting Hibernaut status or state.json because another pod superseded %s",
			contentUID, storageLabelForClient(a.gcsClient), pod.Name)
		if collided, colDetail := checkActiveMigrationBindingCollision(sm, pod); collided {
			supReason = workload.EventReasonWorkloadKeyCollision
			supMsg = fmt.Sprintf("Refused to commit snapshot %s in %s onto Hibernaut status or state.json due to workload key collision (%s)",
				contentUID, storageLabelForClient(a.gcsClient), colDetail)
		}
		a.log.Info("WARNING: "+supMsg, "pod", pod.Name, "contentUID", contentUID, "bucket", uploadBucket)
		refs := a.eventRefsForPod(ctx, pod, sm)
		events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, supReason, supMsg, refs...)
		if intent.disownPod {
			recordDelete(a.disownAndDeletePod(ctx, pod))
		}
		return false, outcome
	}
	if outcome == promoteFailedTransient {
		a.log.Error(nil, "Skipping state.json overwrite and retaining committed snapshot and N-2 snapshot in GCS after transient Hibernaut status promotion error",
			"pod", pod.Name, "contentUID", contentUID, "evictedPrevID", evictedPrevID)
		if intent.disownPod {
			recordDelete(a.disownAndDeletePod(ctx, pod))
		}
		return false, outcome
	}

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	refCtx, cancelRef := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
	refs := a.eventRefsForPod(refCtx, pod, sm)
	cancelRef()

	// Section 4.2 & Persist cross-cluster WorkloadState in GCS only after status
	// promotion succeeded or confirmed NotFound (MultiKueue mirror CR deleted), never on unknown transient API failure.
	// Run this before emitting SnapshotSaved/KueueSuspended so a failed shared-state sync emits
	// WorkloadStateSyncFailed first and operators never see SnapshotSaved ahead of the pointer write.
	sharedTarget, hasSharedTarget := resolvePodMigrationTarget(pod)
	sharedStateApplies := a.gcsClient != nil && hasSharedTarget && sharedTarget.LogicalKey != ""
	savedState, statePersisted := a.persistWorkloadStateWithResult(ctx, pod, sm, containerName, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, intent.postPhase, workloadStatePersistOpts{
		newSnapshotCommit: true,
	})

	eventMsg := msg
	emitSaved := true
	if sharedStateApplies {
		wantSnapID := strings.TrimSpace(contentUID)
		wantBucket := strings.TrimSpace(uploadBucket)
		if wantBucket == "" && sm != nil {
			if b, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket"); strings.TrimSpace(b) != "" {
				wantBucket = strings.TrimSpace(b)
			}
		}
		if !statePersisted {
			if outcome != promoteSucceeded {
				a.log.Info("WARNING: Skipping SnapshotSaved event for deleted Hibernaut CR because shared WorkloadState sync failed",
					"pod", pod.Name, "contentUID", contentUID, "logicalKey", sharedTarget.LogicalKey)
				emitSaved = false
			} else {
				eventMsg = msg + " (shared WorkloadState sync failed; local Hibernaut status updated only, not ready for cross-cluster transfer)"
			}
		} else {
			var gotSnapID, gotBucket string
			if savedState != nil {
				gotSnapID = strings.TrimSpace(savedState.LastSnapshotID)
				gotBucket = strings.TrimSpace(savedState.SnapshotBucket)
			}
			if savedState == nil || gotSnapID != wantSnapID || gotBucket != wantBucket {
				mismatchErr := fmt.Errorf("shared WorkloadState selected snapshot %q (bucket %q) instead of %q (bucket %q)",
					gotSnapID, gotBucket, wantSnapID, wantBucket)
				a.log.Info("WARNING: Shared WorkloadState did not select newly committed snapshot",
					"pod", pod.Name, "logicalKey", sharedTarget.LogicalKey,
					"wantSnapshotID", wantSnapID, "wantBucket", wantBucket,
					"gotSnapshotID", gotSnapID, "gotBucket", gotBucket)
				a.recordWorkloadStateSyncFailure(baseCtx, pod, sm, sharedTarget.LogicalKey, contentUID, mismatchErr, true)
				if outcome != promoteSucceeded {
					emitSaved = false
				} else {
					eventMsg = fmt.Sprintf("%s (%s; not ready for cross-cluster transfer of this snapshot)", msg, mismatchErr.Error())
				}
			}
		}
	}

	outerCtx := postPersistOuterContext(baseCtx)
	if emitSaved {
		// Use a fresh bounded context because the shared WorkloadState write can outlast commitCtx.
		evCtx, cancelEv := a.boundedPostPersistContext(baseCtx, outerCtx, pod, 5*time.Second)
		events.Emit(evCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonSnapshotSaved, eventMsg, refs...)
		if intent.isKueueSuspend {
			events.Emit(evCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonKueueSuspended, eventMsg, refs...)
		}
		cancelEv()
	}

	deleteSkipped := false
	if intent.disownPod {
		if beforeDelete == nil {
			delCtx, cancelDel := a.boundedPostPersistContext(baseCtx, outerCtx, pod, 10*time.Second)
			recordDelete(a.disownAndDeletePod(delCtx, pod))
			cancelDel()
		} else {
			hookCtx, cancelHook := a.boundedPostPersistContext(baseCtx, outerCtx, pod, gangFinishCommittedBeforeDeleteTimeout)
			proceed := beforeDelete(hookCtx)
			cancelHook()
			if proceed {
				delCtx, cancelDel := a.boundedPostPersistContext(baseCtx, outerCtx, pod, 10*time.Second)
				recordDelete(a.disownAndDeletePod(delCtx, pod))
				cancelDel()
			} else {
				deleteSkipped = true
				a.log.Info("Skipping synchronous pod deletion until gang MemberCommitted is confirmed",
					"pod", pod.Name, "contentUID", contentUID)
			}
		}
	}

	if outcome != promoteSucceeded {
		return deleteSkipped, outcome
	}

	// Retain prevCommittedID (N-1) in GCS so can fall back to N-1 if N fails restore;
	// only garbage-collect evictedPrevID (N-2) when neither active restore lease nor 24h TTL applies.
	if a.gcsClient != nil && evictedPrevID != "" && evictedPrevID != contentUID && evictedPrevID != prevCommittedID {
		a.deleteEvictedSnapshotAfterCommit(pod, contentUID, uploadBucket, evictedPrevID, evictedPrevBucket, containerName)
	}
	return deleteSkipped, outcome
}

func (a *HibernautAgent) recordWorkloadStateSyncFailure(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, logicalKey, lastSnapID string, saveErr error, bypassRateLimit bool) {
	metrics.RecordWorkloadStateSyncFailure("agent")
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordWorkloadStateSyncFailure("agent")
	}
	if a == nil {
		return
	}
	now := time.Now()
	a.workloadStateEventMu.Lock()
	if a.lastWorkloadStateEvAt == nil {
		a.lastWorkloadStateEvAt = make(map[string]time.Time)
	}
	lastAt := a.lastWorkloadStateEvAt[logicalKey]
	if !bypassRateLimit && !lastAt.IsZero() && now.Sub(lastAt) < workloadStateSyncEventMinInterval {
		a.workloadStateEventMu.Unlock()
		return
	}
	a.lastWorkloadStateEvAt[logicalKey] = now
	a.workloadStateEventMu.Unlock()

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	evCtx, cancelEv := a.boundedPostPersistContext(baseCtx, postPersistOuterContext(baseCtx), pod, 5*time.Second)
	defer cancelEv()
	bucket := "unknown"
	if a.gcsClient != nil {
		bucket = cmp.Or(a.gcsClient.Bucket, "unknown")
	}
	msg := fmt.Sprintf("Failed to sync cross-cluster WorkloadState for %s (snapshot %s) to %s bucket %s: %v",
		logicalKey, lastSnapID, storageLabelForClient(a.gcsClient), bucket, saveErr)
	refs := a.eventRefsForPod(evCtx, pod, sm)
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, msg, refs...)
}

const (
	defaultWorkloadStatePersistTimeout = 30 * time.Second
	agentProcessShutdownPersistBudget  = 12 * time.Second
	minWorkloadStatePersistTimeout     = 2 * time.Second
	workloadStateShutdownSafetyMargin  = 2 * time.Second
)

var workloadStatePreSaveMaxTimeout = 10 * time.Second

func (a *HibernautAgent) markProcessShuttingDown() {
	if a == nil {
		return
	}
	a.agentShuttingDown.Store(true)
	var resetCancels []context.CancelFunc
	a.mu.Lock()
	if a.processShutdownAt.IsZero() {
		a.processShutdownAt = time.Now()
	}
	for _, job := range a.healthyResetInFlight {
		if job != nil {
			job.canceled = true
			if job.cancel != nil {
				resetCancels = append(resetCancels, job.cancel)
			}
		}
	}
	a.mu.Unlock()
	for _, fn := range resetCancels {
		fn()
	}
	a.cancelAllRuntimeWarms()
}

type postPersistOuterCtxKey struct{}

func withPostPersistOuterContext(ctx, outer context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if outer == nil {
		return ctx
	}
	return context.WithValue(ctx, postPersistOuterCtxKey{}, outer)
}

func postPersistOuterContext(ctx context.Context) context.Context {
	if ctx != nil {
		if outer, ok := ctx.Value(postPersistOuterCtxKey{}).(context.Context); ok && outer != nil {
			return outer
		}
	}
	return ctx
}

// hardShutdownDeadline returns the earliest active hard shutdown deadline for
// the agent or Pod without applying a minimum floor, so post-persist cleanup
// never extends past an exhausted shutdown window. It intentionally omits a
// synthetic Spot preemptionDetectedAt cap: the agent runs as
// system-node-critical, and preemptionDetectedAt is latched across multiple
// shutdown origins rather than marking kubelet shutdown start or a reliable VM
// stop time. Post-persist work remains bounded by PENDING_STOP, agent SIGTERM
// (processShutdownAt), Pod DeletionTimestamp on kubelet shutdown disruption,
// and the per-action 5-15s budgets.
func (a *HibernautAgent) hardShutdownDeadline(pod *corev1.Pod, now time.Time) (time.Time, bool) {
	var (
		best time.Time
		ok   bool
	)
	consider := func(dl time.Time) {
		if !ok || dl.Before(best) {
			best = dl
			ok = true
		}
	}
	if a != nil {
		if dl, hasPending := a.activePendingStopDeadline(now); hasPending {
			consider(dl)
		}
		a.mu.Lock()
		procStopAt := a.processShutdownAt
		a.mu.Unlock()
		if !procStopAt.IsZero() {
			consider(procStopAt.Add(agentProcessShutdownPersistBudget))
		}
	}
	if pod != nil && hasKubeletShutdownDisruption(pod) && pod.DeletionTimestamp != nil {
		consider(pod.DeletionTimestamp.Time)
	}
	return best, ok
}

// boundedPostPersistContext derives a fresh bounded context detached from
// base's cancellation so a slow WorkloadState persist outlasting commitCtx does
// not starve post-persist finalization. It caps the budget by outer's remaining
// deadline when outer is still live (and by any active hard shutdown deadline).
func (a *HibernautAgent) boundedPostPersistContext(base, outer context.Context, pod *corev1.Pod, budget time.Duration) (context.Context, context.CancelFunc) {
	if base == nil {
		base = context.Background()
	}
	now := time.Now()
	deadline := now.Add(budget)
	if outer != nil && outer.Err() == nil {
		if dl, ok := outer.Deadline(); ok && dl.After(now) && dl.Before(deadline) {
			deadline = dl
		}
	}
	if dl, ok := a.hardShutdownDeadline(pod, now); ok && dl.Before(deadline) {
		deadline = dl
	}
	return context.WithDeadline(context.WithoutCancel(base), deadline)
}

// postPreSaveContext returns a fresh bounded context detached from ctx's
// cancellation after a WorkloadState pre-save so subsequent CR status writes,
// events, and Pod deletion never inherit a spent operation deadline. When a
// hard shutdown deadline applies, it clamps to the remaining budget with a
// non-zero floor so it never returns an already-expired context.
func (a *HibernautAgent) postPreSaveContext(ctx context.Context, pod *corev1.Pod, budget time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := budget
	now := time.Now()
	if dl, ok := a.hardShutdownDeadline(pod, now); ok {
		rem := dl.Sub(now)
		floor := min(minWorkloadStatePersistTimeout, budget)
		if rem < timeout {
			timeout = max(rem, floor)
		}
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

func (a *HibernautAgent) persistWorkloadStateTimeout(pod *corev1.Pod) time.Duration {
	budget := defaultWorkloadStatePersistTimeout
	if a != nil {
		a.mu.Lock()
		detectedAt := a.preemptionDetectedAt
		procStopAt := a.processShutdownAt
		a.mu.Unlock()
		if pendingBudget, ok := a.activePendingStopCaptureBudget(); ok {
			rem := pendingBudget - workloadStateShutdownSafetyMargin
			if rem < minWorkloadStatePersistTimeout {
				rem = minWorkloadStatePersistTimeout
			}
			if rem < budget {
				budget = rem
			}
		} else if !detectedAt.IsZero() {
			grace := time.Duration(parsePositiveIntEnv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", 110)) * time.Second
			if nonCrit, ok := readHostKubeletNonCriticalGrace(); ok && nonCrit > 0 {
				grace = nonCrit
			} else {
				lookupCtx, cancelLookup := a.nodeLookupContext(context.Background())
				isFlex := a.isFlexStartHost(lookupCtx)
				cancelLookup()
				if isFlex {
					if flexCap := a.resolveFlexACPICaptureTimeout(); flexCap < grace {
						grace = flexCap
					}
				}
			}
			rem := grace - time.Since(detectedAt) - workloadStateShutdownSafetyMargin
			if rem < minWorkloadStatePersistTimeout {
				rem = minWorkloadStatePersistTimeout
			}
			if rem < budget {
				budget = rem
			}
		}
		if !procStopAt.IsZero() {
			rem := agentProcessShutdownPersistBudget - time.Since(procStopAt) - workloadStateShutdownSafetyMargin
			if rem < minWorkloadStatePersistTimeout {
				rem = minWorkloadStatePersistTimeout
			}
			if rem < budget {
				budget = rem
			}
		}
	}
	if pod != nil && hasKubeletShutdownDisruption(pod) && pod.DeletionTimestamp != nil {
		rem := time.Until(pod.DeletionTimestamp.Time) - workloadStateShutdownSafetyMargin
		if rem < minWorkloadStatePersistTimeout {
			rem = minWorkloadStatePersistTimeout
		}
		if rem < budget {
			budget = rem
		}
	}
	return budget
}

var workloadStateRetryBackoffs = []time.Duration{50 * time.Millisecond, 150 * time.Millisecond}

type restoreAttemptEpochKey struct {
	crUID      string
	snapshotID string
	bucket     string
	attempt    int64
}

type restoreAttemptEpoch struct {
	key      restoreAttemptEpochKey
	epoch    uint64
	observed bool
	slot     gcsstore.WorkloadStateSlot
	hasSlot  bool
}

type workloadStatePersistOpts struct {
	excludedSnapshotIDs   []string
	newSnapshotCommit     bool
	bumpResetEpoch        bool
	resetSnapshotID       string
	resetSnapshotBucket   string
	expectedResetEpoch    *uint64
	expectedResetSlot     *gcsstore.WorkloadStateSlot
	resetSkipped          *bool
	onlyIfExists          bool
	slotUpdate            *gcsstore.WorkloadStateSlot
	observedResetEpoch    uint64
	hasObservedResetEpoch bool
	retryOnFailure        bool
	respectCancel         bool
	maxTimeout            time.Duration
}

func (a *HibernautAgent) resolveDeploymentTemplateHashV2(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) string {
	podHash := ""
	if pod != nil && pod.Labels != nil {
		podHash = strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash])
	}
	if a != nil && a.clientset != nil && pod != nil {
		if rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet); hasRS {
			if rs, err := a.clientset.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, rsRef.Name, metav1.GetOptions{}); err == nil && rs != nil {
				uidOK := rsRef.UID == "" || rs.UID == "" || rs.UID == rsRef.UID
				rsHash := strings.TrimSpace(rs.Labels[workload.LabelPodTemplateHash])
				if uidOK && (podHash == "" || rsHash == "" || rsHash == podHash) {
					if th2, thErr := workload.ComputeTemplateHashV2(&rs.Spec.Template); thErr == nil {
						return th2
					}
				}
			}
		}
	}
	if sm != nil && sm.Object != nil {
		if storedTH2 := strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationTemplateHashV2]); workload.IsValidTemplateHashV2(storedTH2) {
			smHash, _, _ := unstructured.NestedString(sm.Object, "status", "templateHash")
			smHash = strings.TrimSpace(smHash)
			if podHash == "" || smHash == "" || smHash == podHash {
				return storedTH2
			}
		}
	}
	return ""
}

func (a *HibernautAgent) recordRestoreAttemptEpoch(podUID, crUID, snapshotID, bucket string, attempt int64, epoch uint64) {
	a.recordRestoreAttemptEpochWithSlot(podUID, crUID, snapshotID, bucket, attempt, epoch, nil)
}

func (a *HibernautAgent) recordRestoreAttemptEpochWithSlot(podUID, crUID, snapshotID, bucket string, attempt int64, epoch uint64, slot *gcsstore.WorkloadStateSlot) {
	if a == nil {
		return
	}
	podUID = strings.TrimSpace(podUID)
	snapshotID = strings.TrimSpace(snapshotID)
	if podUID == "" || snapshotID == "" {
		return
	}
	entry := restoreAttemptEpoch{
		key: restoreAttemptEpochKey{
			crUID:      strings.TrimSpace(crUID),
			snapshotID: snapshotID,
			bucket:     strings.TrimSpace(bucket),
			attempt:    attempt,
		},
		epoch:    epoch,
		observed: true,
	}
	if slot != nil {
		entry.slot = *slot
		entry.hasSlot = true
	}
	a.mu.Lock()
	if a.restoreAttemptEpochs == nil {
		a.restoreAttemptEpochs = make(map[string]restoreAttemptEpoch)
	}
	a.restoreAttemptEpochs[podUID] = entry
	a.mu.Unlock()
}

func (a *HibernautAgent) clearRestoreAttemptEpoch(podUID string) {
	if a == nil {
		return
	}
	podUID = strings.TrimSpace(podUID)
	if podUID == "" {
		return
	}
	a.mu.Lock()
	delete(a.restoreAttemptEpochs, podUID)
	a.mu.Unlock()
}

func (a *HibernautAgent) lookupRestoreAttemptEpoch(podUID, crUID, snapshotID, bucket string, attempt int64) (uint64, bool) {
	if a == nil {
		return 0, false
	}
	podUID = strings.TrimSpace(podUID)
	if podUID == "" {
		return 0, false
	}
	want := restoreAttemptEpochKey{
		crUID:      strings.TrimSpace(crUID),
		snapshotID: strings.TrimSpace(snapshotID),
		bucket:     strings.TrimSpace(bucket),
		attempt:    attempt,
	}
	a.mu.Lock()
	entry, ok := a.restoreAttemptEpochs[podUID]
	a.mu.Unlock()
	if !ok || !entry.observed || entry.key != want {
		return 0, false
	}
	return entry.epoch, true
}

func (a *HibernautAgent) workloadStateClientHasHMACKey(c *gcsstore.Client) bool {
	return c != nil && (len(c.ManifestHMACKey) > 0 || len(c.PreviousManifestHMACKey) > 0)
}

func (a *HibernautAgent) loadVerifiedWorkloadStateV2(ctx context.Context, pod *corev1.Pod) (*gcsstore.WorkloadState, error) {
	if a == nil || a.gcsClient == nil || pod == nil {
		return nil, nil
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.LogicalKey == "" {
		return nil, nil
	}
	stateClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).WithNamespace("")
	if !a.workloadStateClientHasHMACKey(stateClient) {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	loadTimeout := min(5*time.Second, a.persistWorkloadStateTimeout(pod))
	loadCtx, cancel := context.WithTimeout(ctx, loadTimeout)
	defer cancel()
	ws, err := stateClient.LoadWorkloadState(loadCtx, target.LogicalKey)
	if err != nil {
		return nil, err
	}
	if ws == nil || !ws.V2Verified || ws.Ext == nil {
		return nil, nil
	}
	return ws, nil
}

func (a *HibernautAgent) persistWorkloadState(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string) {
	a.persistWorkloadStateWithOptions(ctx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase, workloadStatePersistOpts{})
}

func (a *HibernautAgent) persistWorkloadStateExcludingSnapshots(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string, excludedSnapshotIDs ...string) {
	a.persistWorkloadStateWithOptions(ctx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase, workloadStatePersistOpts{
		excludedSnapshotIDs: excludedSnapshotIDs,
	})
}

func (a *HibernautAgent) persistWorkloadStateWithOptions(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string, opts workloadStatePersistOpts) bool {
	_, ok := a.persistWorkloadStateWithResult(ctx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase, opts)
	return ok
}

func (a *HibernautAgent) persistWorkloadStateWithResult(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string, opts workloadStatePersistOpts) (*gcsstore.WorkloadState, bool) {
	if a.gcsClient == nil {
		return nil, false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.LogicalKey == "" {
		return nil, false
	}
	if target.WorkloadKind == workload.KindPod && sm != nil && sm.Object != nil {
		if sk, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind"); strings.TrimSpace(sk) != "" {
			target.WorkloadKind = strings.TrimSpace(sk)
		}
		if sn, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName"); strings.TrimSpace(sn) != "" {
			target.WorkloadName = strings.TrimSpace(sn)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	persistTimeout := a.persistWorkloadStateTimeout(pod)
	if opts.maxTimeout > 0 && opts.maxTimeout < persistTimeout {
		persistTimeout = opts.maxTimeout
	}
	parentCtx := context.WithoutCancel(ctx)
	if opts.respectCancel {
		parentCtx = ctx
	}
	persistCtx, cancelPersist := context.WithTimeout(parentCtx, persistTimeout)
	defer cancelPersist()

	stateClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).WithNamespace("")
	if strings.TrimSpace(lastSnapID) == "" && len(opts.excludedSnapshotIDs) == 0 {
		if opts.onlyIfExists {
			return nil, true
		}
		return nil, stateClient.DeleteWorkloadState(persistCtx, target.LogicalKey) == nil
	}
	var preempts, coldRestarts int64
	var activeRestoreSnap string
	if sm != nil {
		preempts, _, _ = unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
		coldRestarts, _, _ = unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
		activeRestoreSnap, _, _ = unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
		if strings.TrimSpace(lastSnapID) != "" && strings.TrimSpace(lastSnapBucket) == "" {
			lastSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			lastSnapBucket = strings.TrimSpace(lastSnapBucket)
		}
		if strings.TrimSpace(prevSnapID) != "" && prevSnapBucket == "" {
			prevSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
		}
	}
	if preempts == 0 {
		preempts = 1
	}
	var prebuiltWorkload string
	if pod != nil && len(pod.Labels) > 0 {
		prebuiltWorkload = strings.TrimSpace(pod.Labels[workload.LabelKueuePrebuiltWorkload])
	}
	explicitWorkloadKey := workload.PodHasExplicitWorkloadKey(pod, target)
	var specFingerprint, hibUID, ownerUID string
	if sm != nil {
		hibUID = strings.TrimSpace(string(sm.GetUID()))
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Controller != nil && *ref.Controller && ref.UID != "" {
				ownerUID = strings.TrimSpace(string(ref.UID))
				break
			}
		}
		if ownerUID == "" && target.WorkloadKind == workload.KindPod && sm.GetAnnotations() != nil {
			ownerUID = strings.TrimSpace(sm.GetAnnotations()[annOwnerUID])
		}
		if smPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName"); strings.TrimSpace(smPrebuilt) != "" && prebuiltWorkload == "" {
			prebuiltWorkload = strings.TrimSpace(smPrebuilt)
		}
		if smExplicit, hasExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey"); hasExplicit {
			explicitWorkloadKey = smExplicit
		}
		if smFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint"); strings.TrimSpace(smFP) != "" {
			specFingerprint = strings.TrimSpace(smFP)
		}
	}
	if hibUID == "" && a.hibernautLister != nil && pod != nil && strings.TrimSpace(target.HibernautName) != "" {
		if obj, err := a.hibernautLister.ByNamespace(pod.Namespace).Get(target.HibernautName); err == nil {
			if u, uOK := obj.(*unstructured.Unstructured); uOK && u != nil {
				hibUID = strings.TrimSpace(string(u.GetUID()))
			}
		}
	}
	if ownerUID == "" && pod != nil && target.WorkloadKind != "" && target.WorkloadKind != workload.KindPod && target.WorkloadKind != workload.KindJobSet {
		if ref, hasRef := workload.FindControllerOwnerRef(pod, target.WorkloadKind); hasRef {
			ownerUID = strings.TrimSpace(string(ref.UID))
		}
	}
	if specFingerprint == "" && pod != nil {
		specFingerprint = workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
	}
	lastCreatedAt, prevCreatedAt := snapshotCreatedAtsForState(sm, lastSnapID, prevSnapID)
	trimmedLastBkt := strings.TrimSpace(lastSnapBucket)
	trimmedPrevBkt := strings.TrimSpace(prevSnapBucket)
	var templateHashV2 string
	if target.WorkloadKind == workload.KindDeployment && (strings.TrimSpace(lastSnapID) != "" || strings.EqualFold(strings.TrimSpace(phase), "Failed")) {
		templateHashV2 = a.resolveDeploymentTemplateHashV2(persistCtx, pod, sm)
	}
	var ext *gcsstore.WorkloadStateExt
	if opts.newSnapshotCommit || opts.bumpResetEpoch || opts.slotUpdate != nil || templateHashV2 != "" {
		var inEpoch uint64
		if opts.hasObservedResetEpoch {
			inEpoch = opts.observedResetEpoch
		}
		ext = &gcsstore.WorkloadStateExt{
			V:              gcsstore.WorkloadStateExtVersion,
			TemplateHashV2: templateHashV2,
			ResetEpoch:     inEpoch,
		}
		if opts.slotUpdate != nil && strings.TrimSpace(opts.slotUpdate.SnapshotID) != "" {
			slot := *opts.slotUpdate
			slot.SnapshotID = strings.TrimSpace(slot.SnapshotID)
			slot.Bucket = strings.TrimSpace(slot.Bucket)
			if slot.Bucket == "" {
				if slot.SnapshotID == strings.TrimSpace(lastSnapID) {
					slot.Bucket = trimmedLastBkt
				} else if slot.SnapshotID == strings.TrimSpace(prevSnapID) {
					slot.Bucket = trimmedPrevBkt
				}
			}
			ext.Slots = []gcsstore.WorkloadStateSlot{slot}
		}
	}
	statePayload := gcsstore.WorkloadState{
		LogicalKey:                target.LogicalKey,
		Namespace:                 target.Namespace,
		WorkloadKind:              target.WorkloadKind,
		WorkloadName:              target.WorkloadName,
		HibernautUID:              hibUID,
		OwnerUID:                  ownerUID,
		PrebuiltWorkloadName:      prebuiltWorkload,
		ExplicitWorkloadKey:       explicitWorkloadKey,
		SpecFingerprint:           specFingerprint,
		ContainerName:             containerName,
		LastSnapshotID:            lastSnapID,
		SnapshotBucket:            trimmedLastBkt,
		LastSnapshotCreatedAt:     lastCreatedAt,
		PreviousSnapshotID:        prevSnapID,
		PreviousSnapshotBucket:    trimmedPrevBkt,
		PreviousSnapshotCreatedAt: prevCreatedAt,
		ActiveRestoreSnapshotID:   strings.TrimSpace(activeRestoreSnap),
		Phase:                     phase,
		PreemptionCount:           preempts,
		ColdRestartCount:          coldRestarts,
		FallbackPolicy:            getFallbackPolicy(pod),
		UpdatedAt:                 time.Now().UTC(),
		Ext:                       ext,
	}
	saveOpts := gcsstore.WorkloadStateSaveOptions{
		ExcludedSnapshotIDs: opts.excludedSnapshotIDs,
		NewSnapshotCommit:   opts.newSnapshotCommit,
		BumpResetEpoch:      opts.bumpResetEpoch,
		ResetSnapshotID:     opts.resetSnapshotID,
		ResetSnapshotBucket: opts.resetSnapshotBucket,
		ExpectedResetEpoch:  opts.expectedResetEpoch,
		ExpectedResetSlot:   opts.expectedResetSlot,
		ResetSkipped:        opts.resetSkipped,
		InheritResetEpoch:   !opts.hasObservedResetEpoch,
		OnlyIfExists:        opts.onlyIfExists,
	}
	saved, saveErr := stateClient.SaveWorkloadStateWithOptions(persistCtx, statePayload, saveOpts)
	if saveErr != nil && opts.retryOnFailure {
		for _, delay := range workloadStateRetryBackoffs {
			if persistCtx.Err() != nil || a.agentShuttingDown.Load() {
				break
			}
			if delay > 0 {
				timer := time.NewTimer(delay)
				select {
				case <-persistCtx.Done():
					timer.Stop()
				case <-timer.C:
				}
				if persistCtx.Err() != nil || a.agentShuttingDown.Load() {
					break
				}
			}
			statePayload.UpdatedAt = time.Now().UTC()
			saved, saveErr = stateClient.SaveWorkloadStateWithOptions(persistCtx, statePayload, saveOpts)
			if saveErr == nil {
				break
			}
		}
	}
	if saveErr != nil {
		if opts.respectCancel && (errors.Is(ctx.Err(), context.Canceled) || a.agentShuttingDown.Load()) {
			return nil, false
		}
		a.log.Error(saveErr, "Failed to persist cross-cluster WorkloadState to GCS", "logicalKey", target.LogicalKey, "snapshotID", lastSnapID)
		a.recordWorkloadStateSyncFailure(withPostPersistOuterContext(persistCtx, postPersistOuterContext(ctx)), pod, sm, target.LogicalKey, lastSnapID, saveErr, opts.newSnapshotCommit)
		return nil, false
	}
	return saved, true
}

// snapshotCreatedAtsForState returns the commit timestamps that sm's status records for
// lastSnapID and prevSnapID, matching each ID against status.lastSnapshotID and
// status.previousSnapshotID so a stale or not-yet-promoted CR never stamps another
// snapshot's timestamp. A timestamp that sm does not record (nil sm, pre-v0.1.2 status, or
// an ID sm does not reference) is returned empty rather than guessed, so maxSnapshotAge
// hydration falls back to the snapshot index CreatedAt.
func snapshotCreatedAtsForState(sm *unstructured.Unstructured, lastSnapID, prevSnapID string) (lastCreatedAt, prevCreatedAt string) {
	if sm == nil {
		return "", ""
	}
	recorded := make(map[string]string, 2)
	for _, f := range [][2]string{
		{"previousSnapshotID", "previousSnapshotCreatedAt"},
		{"lastSnapshotID", "lastSnapshotCreatedAt"},
	} {
		id, _, _ := unstructured.NestedString(sm.Object, "status", f[0])
		createdAt, _, _ := unstructured.NestedString(sm.Object, "status", f[1])
		if id = strings.TrimSpace(id); id != "" {
			recorded[id] = strings.TrimSpace(createdAt)
		}
	}
	return recorded[strings.TrimSpace(lastSnapID)], recorded[strings.TrimSpace(prevSnapID)]
}

// startPreDumpMetadataTasks runs the initial "Snapshotting" Hibernaut status update,
// PreemptionDetected Kubernetes Event emission, and Pod OwnerReference/label disownment
// concurrently in a background goroutine so GPU quiesce and CUDA
// host evacuation start immediately.
//
// The returned waitPreDump barrier is idempotent and race-free across repeated or concurrent
// calls (e.g., both executor.CheckpointRequest.BeforeCRIUDump and post-Checkpoint join).
// Even when waitCtx expires early, waitPreDump cancels the background task context and waits
// for the goroutine to settle before returning so background status updates can never race
// with subsequent rollback/commit mutations.
func (a *HibernautAgent) startPreDumpMetadataTasks(
	parentCtx context.Context,
	pod *corev1.Pod,
	snapFields map[string]interface{},
	detectMsg string,
	disownPod bool,
) func(context.Context) error {
	return a.startPreDumpMetadataTasksWithStatus(parentCtx, pod, snapFields, detectMsg, disownPod, nil, nil)
}

func (a *HibernautAgent) startPreDumpMetadataTasksWithStatus(
	parentCtx context.Context,
	pod *corev1.Pod,
	snapFields map[string]interface{},
	detectMsg string,
	disownPod bool,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone chan struct{},
) func(context.Context) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	var podSnap *corev1.Pod
	if pod != nil {
		podSnap = pod.DeepCopy()
	}
	fieldsCopy := make(map[string]interface{}, len(snapFields))
	for k, v := range snapFields {
		fieldsCopy[k] = v
	}

	taskCtx, cancelTask := context.WithTimeout(context.WithoutCancel(parentCtx), 15*time.Second)
	done := make(chan struct{})
	var cancelOnce sync.Once
	var settleOnce sync.Once

	go func() {
		defer func() {
			if earlyStatusDone != nil {
				close(earlyStatusDone)
			}
			close(done)
		}()
		nodeName := a.effectiveNodeName()
		target, hasTarget := resolvePodMigrationTarget(podSnap)
		var smPre *unstructured.Unstructured
		snapshottingPersisted := a.dynClient == nil || !hasTarget || target.HibernautName == ""
		if !snapshottingPersisted {
			var uErr error
			for attempt := 0; attempt < 3; attempt++ {
				smPre, uErr = a.updateHibernautWithStatus(taskCtx, podSnap, fieldsCopy, false)
				if uErr == nil {
					snapshottingPersisted = true
					if earlyStatusPersisted != nil && smPre != nil {
						persistedInProg, _, _ := unstructured.NestedString(smPre.Object, "status", "inProgressSnapshotID")
						if strings.TrimSpace(persistedInProg) != "" {
							earlyStatusPersisted.Store(true)
						}
					}
					break
				}
				if apierrors.IsNotFound(uErr) {
					snapshottingPersisted = true
					break
				}
				if sleepAgentWithContext(taskCtx, 100*time.Millisecond) != nil {
					break
				}
			}
			if !snapshottingPersisted && uErr != nil {
				a.log.Error(uErr, "Failed to persist Snapshotting status before pre-dump disownment; skipping early disownment",
					"pod", podSnap.Name, "hibernaut", target.HibernautName)
			}
		}
		events.Emit(taskCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonPreemptionDetected, detectMsg,
			a.eventRefsForPod(taskCtx, podSnap, smPre)...)
		// Only perform early pre-dump Pod disownment AFTER inProgressSnapshotID
		// has been persisted on the Hibernaut CR, and NEVER disown FixedPodIdentity workloads
		// (opted-in StatefulSet) pre-dump so fixed-ordinal pod recreation waits until post-commit delete.
		if disownPod && snapshottingPersisted && (!hasTarget || !target.FixedPodIdentity) {
			a.disownPodMetadataOnly(taskCtx, podSnap)
		}
	}()

	return func(waitCtx context.Context) error {
		if waitCtx == nil {
			waitCtx = context.Background()
		}
		select {
		case <-done:
			settleOnce.Do(func() {
				cancelOnce.Do(cancelTask)
			})
			return nil
		default:
		}
		var retErr error
		select {
		case <-done:
		case <-waitCtx.Done():
			retErr = waitCtx.Err()
			cancelOnce.Do(cancelTask)
			<-done
		}
		settleOnce.Do(func() {
			cancelOnce.Do(cancelTask)
			<-done
		})
		return retErr
	}
}

var agentDisownWatchFlushDelay = 150 * time.Millisecond

func (a *HibernautAgent) disownPodMetadataOnly(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if t, ok := resolvePodMigrationTarget(pod); ok && t.FixedPodIdentity {
		return true
	}
	if a.useControllerProxy() {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionDisownPod,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
		})
		if err != nil {
			a.log.Error(err, "Controller proxy disownPodMetadataOnly failed", "pod", pod.Name)
			return false
		}
		if !resp.Skipped {
			a.log.Info("Disowned preempted Pod via controller proxy to prevent PodFailurePolicy failure and backoff", "pod", pod.Name)
		}
		return true
	}
	if a.clientset == nil {
		return false
	}
	ns := pod.Namespace
	name := pod.Name
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := a.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true
			}
			return false
		}
		if pod.UID != "" && livePod.UID != "" && livePod.UID != pod.UID {
			return true
		}
		if t, ok := resolvePodMigrationTarget(livePod); ok && t.FixedPodIdentity {
			return true
		}
		targetUID := livePod.UID

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = map[string]string{}
		}
		annChanged := false
		if t, ok := resolvePodMigrationTarget(livePod); ok && t.HibernautName != "" {
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
		}
		if livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			livePod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
			annChanged = true
		}
		if _, hasReason := livePod.Annotations[workload.AnnotationDisownedReason]; hasReason {
			delete(livePod.Annotations, workload.AnnotationDisownedReason)
			annChanged = true
		}
		strippedChanged, hadJobTracking := workload.StripControllerOwnershipKeepFinalizers(livePod)
		phase1Updated := false
		if annChanged || strippedChanged {
			updatedPod, uErr := a.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{})
			if uErr != nil {
				if apierrors.IsNotFound(uErr) {
					return true
				}
				continue
			}
			if updatedPod != nil {
				livePod = updatedPod
			}
			phase1Updated = true
		}

		if phase1Updated && hadJobTracking && livePod.DeletionTimestamp != nil && agentDisownWatchFlushDelay > 0 {
			_ = sleepAgentWithContext(ctx, agentDisownWatchFlushDelay)
		}

		// Phase 2: Remove "batch.kubernetes.io/job-tracking" in a separate
		// Pods.Update call after Phase 1 persisted the orphaned Pod metadata.
		if hadJobTracking {
			phase2Done := false
			for fAttempt := 0; fAttempt < 3; fAttempt++ {
				if fAttempt > 0 {
					refetched, gErr := a.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
					if gErr != nil {
						if apierrors.IsNotFound(gErr) {
							return true
						}
						break
					}
					if targetUID != "" && refetched.UID != targetUID {
						return true
					}
					if len(refetched.OwnerReferences) > 0 {
						break
					}
					livePod = refetched
				}
				if !workload.StripJobTrackingFinalizer(livePod) {
					phase2Done = true
					break
				}
				if _, uErr2 := a.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr2 == nil || apierrors.IsNotFound(uErr2) {
					phase2Done = true
					break
				} else if !apierrors.IsConflict(uErr2) {
					break
				}
			}
			if !phase2Done {
				continue
			}
		}

		if phase1Updated || hadJobTracking {
			a.log.Info("Disowned preempted Pod from workload controller to prevent PodFailurePolicy failure and backoff", "pod", name)
		}
		return true
	}
	return false
}

func resolvePodContainerID(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) (string, error) {
	if rt == nil || pod == nil {
		return "", fmt.Errorf("runtime or pod is nil")
	}
	podUID := strings.TrimSpace(string(pod.UID))
	if uidRT, ok := rt.(snapshotruntime.PodUIDRuntime); ok && podUID != "" {
		return uidRT.ResolveContainerIDByPodUID(ctx, pod.Name, pod.Namespace, podUID, containerName)
	}
	return rt.ResolveContainerIDByPod(ctx, pod.Name, pod.Namespace, containerName)
}

func resolvePodContainerHostPID(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) (int, error) {
	if rt == nil || pod == nil {
		return 0, fmt.Errorf("runtime or pod is nil")
	}
	podUID := strings.TrimSpace(string(pod.UID))
	if uidRT, ok := rt.(snapshotruntime.PodUIDRuntime); ok && podUID != "" {
		pid, _, err := uidRT.ResolveContainerByPodUID(ctx, pod.Name, pod.Namespace, podUID, containerName)
		return pid, err
	}
	pid, _, err := rt.ResolveContainerByPod(ctx, pod.Name, pod.Namespace, containerName)
	return pid, err
}

var (
	fixedIdentityDeleteObserveTimeout  = 2 * time.Second
	fixedIdentityDeleteObserveInterval = 50 * time.Millisecond
)

// waitForPodDeletionObserved waits until pod carries a DeletionTimestamp, is gone,
// or has been replaced by a different UID so kubelet will not respawn a
// restartPolicy=Always container once the stopped source container is killed.
func (a *HibernautAgent) waitForPodDeletionObserved(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || pod == nil {
		return false
	}
	if pod.DeletionTimestamp != nil {
		return true
	}
	wantUID := pod.UID
	hasLister := a.podLister != nil && a.podInformerSynced != nil && a.podInformerSynced()
	if !hasLister && a.clientset == nil {
		return false
	}
	check := func() bool {
		if a.podLister != nil && a.podInformerSynced != nil && a.podInformerSynced() {
			cached, err := a.podLister.Pods(pod.Namespace).Get(pod.Name)
			if apierrors.IsNotFound(err) {
				return true
			}
			if err == nil && cached != nil && ((wantUID != "" && cached.UID != wantUID) || cached.DeletionTimestamp != nil) {
				return true
			}
		}
		if a.clientset != nil {
			live, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return true
			}
			if err == nil && live != nil && ((wantUID != "" && live.UID != wantUID) || live.DeletionTimestamp != nil) {
				return true
			}
		}
		return false
	}
	if check() {
		return true
	}
	interval := fixedIdentityDeleteObserveInterval
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
			if check() {
				return true
			}
		}
	}
}

func (a *HibernautAgent) terminateFixedIdentityContainerBestEffort(ctx context.Context, pod *corev1.Pod) {
	if a == nil || a.rt == nil || pod == nil || len(pod.Spec.Containers) == 0 {
		return
	}
	containerName := pod.Spec.Containers[0].Name
	containerID := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName && strings.TrimSpace(cs.ContainerID) != "" {
			containerID = cs.ContainerID
			break
		}
	}
	termCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if containerID == "" {
		// Never resolve a FixedPodIdentity container by Pod name alone, which could
		// target a replacement Pod sharing the same ordinal name.
		if uidRT, ok := a.rt.(snapshotruntime.PodUIDRuntime); ok && strings.TrimSpace(string(pod.UID)) != "" {
			if resolved, err := uidRT.ResolveContainerIDByPodUID(termCtx, pod.Name, pod.Namespace, strings.TrimSpace(string(pod.UID)), containerName); err == nil && resolved != "" {
				containerID = resolved
			}
		}
	}
	if containerID != "" {
		_ = a.rt.TerminateContainer(termCtx, containerID)
	}
}

func (a *HibernautAgent) disownAndDeletePod(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	fixedIdentity := false
	if t, ok := resolvePodMigrationTarget(pod); ok && t.FixedPodIdentity {
		fixedIdentity = true
	}
	// For FixedPodIdentity Pods, request graceful Pod deletion first so kubelet
	// observes DeletionTimestamp and does not respawn a restartPolicy=Always
	// container. Capture callers then wait for DeletionTimestamp and run the
	// identity-checked local kill of the stopped source container; if the delete
	// itself fails, terminate the original container in CRI directly.
	if a.useControllerProxy() {
		action := internalauth.ActionDisownAndDeletePod
		if fixedIdentity {
			action = internalauth.ActionDeleteFixedIdentityPod
		}
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         action,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
		})
		if err != nil {
			a.log.Error(err, "Controller proxy pod delete failed", "pod", pod.Name, "action", action)
			if fixedIdentity {
				a.terminateFixedIdentityContainerBestEffort(ctx, pod)
			}
			return false
		}
		if fixedIdentity && resp.Skipped {
			return false
		}
		return true
	}
	if a.clientset == nil {
		if fixedIdentity {
			a.terminateFixedIdentityContainerBestEffort(ctx, pod)
		}
		return false
	}
	if !fixedIdentity && !a.disownPodMetadataOnly(ctx, pod) {
		a.log.Error(nil, "Refusing to force-delete still-owned Pod after disownment failed", "pod", pod.Name)
		return false
	}
	grace := int64(0)
	if fixedIdentity {
		grace = 5
	}
	delOpts := metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
	}
	if pod.UID != "" {
		uid := pod.UID
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	if err := a.clientset.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, delOpts); err != nil && !apierrors.IsNotFound(err) {
		a.log.Error(err, "Direct pod delete failed", "pod", pod.Name, "fixedIdentity", fixedIdentity)
		if fixedIdentity {
			a.terminateFixedIdentityContainerBestEffort(ctx, pod)
		}
		return false
	}
	return true
}

func extractCommittedAndPreviousSnapshotInfo(sm *unstructured.Unstructured) (string, string, string, string, string) {
	if sm == nil {
		return "", "", "", "", ""
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	exhaustedID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	return strings.TrimSpace(lastID), strings.TrimSpace(lastBucket), strings.TrimSpace(prevID), strings.TrimSpace(prevBucket), strings.TrimSpace(exhaustedID)
}

func (a *HibernautAgent) getCommittedAndPreviousSnapshotInfo(ctx context.Context, pod *corev1.Pod) (string, string, string, string, string) {
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" || a.dynClient == nil {
		return "", "", "", "", ""
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", "", ""
	}
	return extractCommittedAndPreviousSnapshotInfo(sm)
}

func (a *HibernautAgent) resolveCommittedSnapshotBucket(ctx context.Context, pod *corev1.Pod, snapID string) string {
	if pod != nil && pod.Annotations != nil {
		if b := strings.TrimSpace(pod.Annotations[annSnapshotBucket]); b != "" {
			if sanitized := a.sanitizeAllowedBucket(b); sanitized != "" {
				return sanitized
			}
		}
	}
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			lastBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			prevBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			if strings.TrimSpace(lastID) == snapID && strings.TrimSpace(lastBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(lastBucket); sanitized != "" {
					return sanitized
				}
			}
			if strings.TrimSpace(prevID) == snapID && strings.TrimSpace(prevBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(prevBucket); sanitized != "" {
					return sanitized
				}
			}
			if strings.TrimSpace(lastBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(lastBucket); sanitized != "" {
					return sanitized
				}
			}
		}
	}
	if a.localBucket != "" {
		return a.localBucket
	}
	if a.gcsClient != nil {
		return a.gcsClient.Bucket
	}
	return ""
}

// hasWaitingReplacementNewcomer reports whether another node holds status.targetNode
// or a live non-terminating replacement Pod exists for the same Hibernaut migration.
// Used during !disownPod capture rollback/ColdRestart to ensure an exempted waiting
// newcomer never runs concurrently with an unstopped source container.
func (a *HibernautAgent) hasWaitingReplacementNewcomer(ctx context.Context, pod *corev1.Pod, currentSM *unstructured.Unstructured) bool {
	if a == nil || pod == nil {
		return false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return false
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	myNode := strings.TrimSpace(a.effectiveNodeName())
	sm := currentSM
	if sm == nil && a.dynClient != nil {
		if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(checkCtx, target.HibernautName, metav1.GetOptions{}); err == nil && fetched != nil {
			sm = fetched
		}
	}
	if sm != nil {
		if smTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode"); strings.TrimSpace(smTarget) != "" && strings.TrimSpace(smTarget) != myNode {
			return true
		}
	}
	if a.clientset != nil {
		if podList, err := a.clientset.CoreV1().Pods(pod.Namespace).List(checkCtx, metav1.ListOptions{
			LabelSelector: workload.LabelMigration + "=" + target.HibernautName,
		}); err == nil && podList != nil {
			for i := range podList.Items {
				p := &podList.Items[i]
				if p.UID == pod.UID || p.Name == pod.Name {
					continue
				}
				if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
					continue
				}
				if p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
					continue
				}
				if strings.TrimSpace(p.Annotations[annRestoreFrom]) != "" || len(p.OwnerReferences) > 0 {
					return true
				}
			}
		}
	}
	return false
}

// terminateSourceBeforeRollbackIfNewcomerWaiting enforces single-live-Pod rollback safety
// when !intent.disownPod (for example bare/custom-controller Pods under deferSourceKill=commit).
// If a replacement newcomer is waiting (via CR targetNode or live replacement Pod), it
// terminates the unstopped source container BEFORE rollback/ColdRestart status is written,
// and on a surviving node with DeletionTimestamp==nil and RestartPolicy!=Never also deletes
// the source Pod via controller proxy so kubelet cannot respawn it. When no newcomer exists,
// ordinary capture failures keep graceful degradation untouched.
func (a *HibernautAgent) terminateSourceBeforeRollbackIfNewcomerWaiting(
	ctx context.Context,
	pod *corev1.Pod,
	currentSM *unstructured.Unstructured,
	containerName, containerID string,
	extraTargets []capturedHostPID,
	intent captureIntent,
	sourceAlreadyKilled bool,
	failErr error,
) {
	if a == nil || pod == nil || intent.disownPod {
		return
	}
	if !a.hasWaitingReplacementNewcomer(ctx, pod, currentSM) {
		return
	}
	a.log.Info("Detected waiting replacement newcomer during non-disown capture failure; terminating source before rollback/ColdRestart status write",
		"pod", pod.Name, "namespace", pod.Namespace, "sourceAlreadyKilled", sourceAlreadyKilled)
	if !sourceAlreadyKilled {
		cid := strings.TrimSpace(containerID)
		if cid == "" && a.rt != nil {
			if resolvedCID, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil {
				cid = strings.TrimSpace(resolvedCID)
			}
		}
		if cid != "" {
			a.forceKillUnsafeCheckpointedContainer(ctx, pod, cid, failErr)
		}
		for _, entry := range extraTargets {
			if sigkillHostPIDFn != nil && matchesCapturedHostPID(entry, "") {
				_ = sigkillHostPIDFn(entry.pid)
			}
		}
	}
	survivingNode := strings.TrimSpace(intent.preemptedNode) == ""
	if survivingNode && pod.DeletionTimestamp == nil && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		a.disownAndDeletePod(ctx, pod)
	}
}

func (a *HibernautAgent) handleFailedCheckpointOrUpload(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName string,
	start time.Time,
	intent captureIntent,
	failErr error,
) {
	a.handleFailedCheckpointOrUploadWithSourceState(ctx, pod, failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, "", nil, false, start, intent, failErr, nil, nil)
}

func (a *HibernautAgent) handleFailedCheckpointOrUploadWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName string,
	start time.Time,
	intent captureIntent,
	failErr error,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) {
	a.handleFailedCheckpointOrUploadWithSourceState(ctx, pod, failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, "", nil, false, start, intent, failErr, earlyStatusPersisted, earlyStatusDone)
}

func (a *HibernautAgent) handleFailedCheckpointOrUploadWithSourceState(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID string,
	extraTargets []capturedHostPID,
	sourceAlreadyKilled bool,
	start time.Time,
	intent captureIntent,
	failErr error,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) bool {
	return a.handleFailedCheckpointOrUploadWithGang(ctx, pod, failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, extraTargets, sourceAlreadyKilled, start, intent, failErr, earlyStatusPersisted, earlyStatusDone, nil)
}

func (a *HibernautAgent) handleFailedCheckpointOrUploadWithGang(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID string,
	extraTargets []capturedHostPID,
	sourceAlreadyKilled bool,
	start time.Time,
	intent captureIntent,
	failErr error,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
	gangCut *gangCutSession,
) bool {
	quotaExhausted := gcsstore.IsQuotaExhausted(failErr)
	commitVerifyUncertain := quotaExhausted
	// (#642): Before treating the capture as failed or deleting any objects, check
	// whether gcs-index.json actually committed in GCS right before the timeout/RPC error.
	// Skip the remote verification retry loop when storage quota exhaustion already fast-failed.
	if !quotaExhausted && a.gcsClient != nil && strings.TrimSpace(failedContentUID) != "" {
		verifyCtx, cancelVerify := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		failedClient := a.uploadClientForPodAndBucket(pod, failedBucket)
		idx, vErr := a.verifySnapshotCommittedWithRetry(verifyCtx, failedClient, failedContentUID, containerName)
		cancelVerify()
		if vErr == nil && idx != nil {
			a.log.Info("Recovered committed GCS snapshot despite late upload/commit error; promoting to lastSnapshotID",
				"pod", pod.Name, "contentUID", failedContentUID, "bucket", failedClient.Bucket, "originalErr", failErr.Error())
			localDur := time.Since(start).Round(time.Millisecond)
			mb := float64(idx.TotalBytes) / (1024.0 * 1024.0)
			storageLabel := "GCS"
			storageScheme := "gs"
			if failedClient != nil && failedClient.IsS3() {
				storageLabel = "S3"
				storageScheme = "s3"
			}
			summary := fmt.Sprintf(" [%s recovered commit: %.1f MiB across %d chunks to %s://%s/%s/%s]",
				storageLabel, mb, idx.TotalChunks, storageScheme, failedClient.Bucket, failedClient.Prefix, failedContentUID)
			if gangCut != nil {
				deleteSkipped, outcome := a.promoteCommittedCaptureDetailed(ctx, pod, failedContentUID, failedClient.Bucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDur, idx.TotalBytes, 0, summary, intent, earlyStatusPersisted, earlyStatusDone, gangBeforeDeleteHook(gangCut, failedContentUID), nil)
				_, _, _ = a.finishGangAfterPromotion(ctx, pod, gangCut, failedContentUID, deleteSkipped, outcome)
			} else {
				a.promoteCommittedCaptureWithEarlyStatus(ctx, pod, failedContentUID, failedClient.Bucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDur, idx.TotalBytes, 0, summary, intent, earlyStatusPersisted, earlyStatusDone)
			}
			return true
		}
		if vErr != nil {
			if isGangPod(pod) {
				if !gcsstore.IsHTTPStatusCode(vErr, http.StatusNotFound) {
					commitVerifyUncertain = true
				}
			} else if gcsstore.IsTransientVerificationError(vErr) || isTimeoutOrCancelError(vErr) {
				commitVerifyUncertain = true
			}
		}
	}

	a.cleanupLocalSnapshotAsync(failedContentUID, containerName)
	var partialNote string
	shouldDeletePartial := false
	if a.gcsClient != nil && failedContentUID != "" && failedContentUID != prevCommittedID {
		if isTimeoutOrCancelError(failErr) {
			// Skip synchronous DeleteSnapshot on timeout/deadline so preemption budget
			// goes to status rollback; controller orphan GC cleans uncommitted in-progress.json chunks.
			partialNote = " (partial uncommitted objects deferred to controller orphan GC after timeout)"
			a.log.Info("Skipping synchronous partial snapshot deletion after capture timeout/cancellation; controller orphan GC will clean uncommitted objects",
				"contentUID", failedContentUID, "bucket", failedBucket)
		} else if isGangPod(pod) && commitVerifyUncertain {
			partialNote = " (gang snapshot cleanup deferred to controller GC because commit status is unverified)"
			a.log.Info("Deferring failed gang snapshot cleanup to controller GC because commit status could not be ruled out",
				"contentUID", failedContentUID, "bucket", failedBucket)
		} else {
			// Roll back Hibernaut.status, WorkloadState, and pod disownment FIRST
			// before calling slow best-effort InspectSnapshotProgress / DeleteSnapshot.
			shouldDeletePartial = true
		}
	}
	if shouldDeletePartial {
		defer func() {
			if rawBkt := strings.TrimSpace(failedBucket); rawBkt != "" && !a.isOwnedBucket(rawBkt) {
				a.log.Info("Refusing partial uncommitted snapshot deletion against non-owned peer bucket",
					"contentUID", failedContentUID, "bucket", rawBkt)
				return
			}
			bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			failedClient := a.uploadClientForPodAndBucket(pod, failedBucket)
			if failedClient == nil || !a.isOwnedBucket(failedClient.Bucket) {
				return
			}
			if prog, pErr := failedClient.InspectSnapshotProgress(bgCtx, failedContentUID, containerName); pErr == nil && prog != nil && prog.UploadedObjects > 0 {
				progGiB := float64(prog.UploadedBytes) / (1024 * 1024 * 1024)
				elapsedUp := time.Duration(0)
				if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
					elapsedUp = prog.LastObjectAt.Sub(prog.StartedAt).Round(100 * time.Millisecond)
				}
				a.log.Info("Partial snapshot progress before interruption",
					"contentUID", failedContentUID,
					"bucket", prog.Bucket,
					"uploadedChunks", prog.UploadedChunks,
					"uploadedGiB", fmt.Sprintf("%.2f", progGiB),
					"uploadElapsed", elapsedUp.String(),
					"avgThroughputMBps", fmt.Sprintf("%.1f", prog.AvgThroughputMBps),
				)
			}
			if delStats, delErr := failedClient.DeleteSnapshot(bgCtx, failedContentUID, a.log); delErr != nil {
				a.log.Error(delErr, "Failed to clean up partial uncommitted snapshot from GCS", "contentUID", failedContentUID, "bucket", failedClient.Bucket)
			} else if delStats.DeletedObjects > 0 {
				partialGiB := float64(delStats.ReclaimedBytes) / (1024 * 1024 * 1024)
				a.log.Info("Cleaned up partial uncommitted snapshot from GCS",
					"contentUID", failedContentUID,
					"bucket", failedClient.Bucket,
					"deletedObjects", delStats.DeletedObjects,
					"reclaimedBytes", delStats.ReclaimedBytes,
					"partialGiB", fmt.Sprintf("%.2f", partialGiB),
				)
			}
		}()
	}

	var currentSM *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
			currentSM = fetched
		}
	}
	if quotaExhausted {
		bktName := strings.TrimSpace(failedBucket)
		if bktName == "" && a.gcsClient != nil {
			bktName = strings.TrimSpace(a.gcsClient.Bucket)
		}
		quotaMsg := fmt.Sprintf("Snapshot %s capture aborted because %s bucket %q exhausted storage quota (%v)",
			failedContentUID, storageLabelForClient(a.gcsClient), cmp.Or(bktName, "unknown"), failErr)
		a.log.Error(failErr, "Snapshot capture aborted due to storage quota exhaustion",
			"pod", pod.Name, "contentUID", failedContentUID, "bucket", bktName)
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
			corev1.EventTypeWarning, workload.EventReasonSnapshotQuotaExhausted, quotaMsg,
			a.eventRefsForPod(ctx, pod, currentSM)...)
	}
	maxAge := a.effectiveAgentMaxSnapshotAge(pod, currentSM)
	now := time.Now().UTC()
	var expiredIDs []string
	var expiredRefs []agentExpiredSnapshotRef
	expiredPriorMsg := ""

	if evictedPrevID != "" && maxAge > 0 {
		evCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, evictedPrevID, evictedPrevBucket, containerName)
		if isAgentSnapshotExpiredByAge(evCreatedAt, maxAge, now) {
			expiredIDs = append(expiredIDs, evictedPrevID)
			expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: evictedPrevID, bucket: evictedPrevBucket})
			evictedPrevID = ""
			evictedPrevBucket = ""
		}
	}

	if prevCommittedID != "" && prevExhaustedID != prevCommittedID {
		canRollback := true
		resolvedPrevBucket := prevCommittedBucket
		var prevIdx *gcsstore.SnapshotIndex
		if a.gcsClient != nil {
			prevClient := a.clientForPodAndBucket(pod, prevCommittedBucket)
			if idx, verifyErr := prevClient.VerifySnapshotCommitted(ctx, prevCommittedID, containerName); verifyErr != nil {
				if prevClient.Bucket != a.gcsClient.Bucket {
					if fbIdx, fbErr := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).VerifySnapshotCommitted(ctx, prevCommittedID, containerName); fbErr == nil {
						resolvedPrevBucket = a.gcsClient.Bucket
						prevIdx = fbIdx
					} else {
						a.log.Error(verifyErr, "Previous snapshot could not be verified for rollback", "previousSnapshotID", prevCommittedID)
						canRollback = false
					}
				} else {
					a.log.Error(verifyErr, "Previous snapshot could not be verified for rollback", "previousSnapshotID", prevCommittedID)
					canRollback = false
				}
			} else {
				resolvedPrevBucket = prevClient.Bucket
				prevIdx = idx
			}
		}
		if canRollback && maxAge > 0 {
			var prevCreatedAt time.Time
			if prevIdx != nil && !prevIdx.CreatedAt.IsZero() {
				prevCreatedAt = prevIdx.CreatedAt
			} else {
				prevCreatedAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, prevCommittedID, resolvedPrevBucket, containerName)
			}
			if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
				canRollback = false
				age := now.Sub(prevCreatedAt).Truncate(time.Second)
				expiredPriorMsg = fmt.Sprintf("Prior snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevCommittedID, age, maxAge)
				a.log.Info("Refusing rollback to expired prior snapshot after failed checkpoint (maxSnapshotAge)",
					"pod", pod.Name, "failedSnapshotID", failedContentUID, "expiredSnapshotID", prevCommittedID, "age", age.String(), "maxSnapshotAge", maxAge.String())
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredPriorMsg,
					a.eventRefsForPod(ctx, pod, currentSM)...)
				expiredIDs = append(expiredIDs, prevCommittedID)
				expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: prevCommittedID, bucket: resolvedPrevBucket})
				prevCommittedID = ""
				prevCommittedBucket = ""
			}
		}
		if canRollback {
			a.log.Info("Rolling back to previous verified committed snapshot after failed checkpoint",
				"pod", pod.Name,
				"failedSnapshotID", failedContentUID,
				"rollbackSnapshotID", prevCommittedID,
				"rollbackBucket", resolvedPrevBucket,
				"reason", failErr.Error(),
			)
			rbFields := map[string]interface{}{
				"phase":                    intent.postPhase,
				"lastSnapshotID":           prevCommittedID,
				"snapshotBucket":           resolvedPrevBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"captureDeadline":          "",
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            intent.preemptedNode,
				"message":                  fmt.Sprintf("Snapshot %s did not complete%s (%v); preserved and rolling back to previous committed snapshot %s", failedContentUID, partialNote, failErr, prevCommittedID),
			}
			if evictedPrevID != "" && evictedPrevID != prevCommittedID {
				rbFields["previousSnapshotID"] = evictedPrevID
				rbFields["previousSnapshotBucket"] = evictedPrevBucket
			} else if len(expiredIDs) > 0 {
				rbFields["previousSnapshotID"] = ""
				rbFields["previousSnapshotBucket"] = ""
				rbFields["previousSnapshotCreatedAt"] = ""
			}
			a.terminateSourceBeforeRollbackIfNewcomerWaiting(ctx, pod, currentSM, containerName, containerID, extraTargets, intent, sourceAlreadyKilled, failErr)
			sm := a.updateHibernaut(ctx, pod, rbFields, true)
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, resolvedPrevBucket, evictedPrevID, evictedPrevBucket, intent.postPhase, expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			if intent.disownPod {
				a.disownAndDeletePod(ctx, pod)
			}
			return false
		}
	} else if prevCommittedID != "" && maxAge > 0 {
		prevCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, prevCommittedID, prevCommittedBucket, containerName)
		if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
			age := now.Sub(prevCreatedAt).Truncate(time.Second)
			expiredPriorMsg = fmt.Sprintf("Prior snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevCommittedID, age, maxAge)
			events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredPriorMsg,
				a.eventRefsForPod(ctx, pod, currentSM)...)
			expiredIDs = append(expiredIDs, prevCommittedID)
			expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: prevCommittedID, bucket: prevCommittedBucket})
			prevCommittedID = ""
			prevCommittedBucket = ""
		}
	}

	if getFallbackPolicy(pod) == workload.FallbackColdRestart {
		coldCount := a.getColdRestartCount(ctx, pod) + 1
		nextPhase := "Migrating (ColdRestart)"
		if intent.postPhase == "Suspended" {
			nextPhase = "Suspended"
		}
		a.log.Info("Preemption checkpoint failed with no usable prior snapshot; fallbackPolicy=ColdRestart will restart replacement pod from step 0",
			"pod", pod.Name, "failedSnapshotID", failedContentUID, "reason", failErr.Error(), "coldRestartCount", coldCount)
		coldReason := failErr.Error() + partialNote
		coldMsg := fmt.Sprintf("Snapshot %s failed with no usable prior snapshot%s (%v); fallbackPolicy=ColdRestart starting replacement pod from step 0", failedContentUID, partialNote, failErr)
		if expiredPriorMsg != "" {
			coldReason = coldReason + "; " + expiredPriorMsg
			coldMsg = fmt.Sprintf("Snapshot %s failed%s (%v) and %s; fallbackPolicy=ColdRestart starting replacement pod from step 0", failedContentUID, partialNote, failErr, expiredPriorMsg)
		}
		coldFields := map[string]interface{}{
			"phase":                    nextPhase,
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           prevCommittedID,
			"snapshotBucket":           prevCommittedBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    coldReason,
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            intent.preemptedNode,
			"message":                  coldMsg,
		}
		if prevCommittedID != "" {
			coldFields["exhaustedSnapshotID"] = prevCommittedID
		} else if len(expiredIDs) > 0 {
			coldFields["lastSnapshotCreatedAt"] = ""
			coldFields["restoreTargetSnapshotID"] = ""
		}
		if evictedPrevID == "" && len(expiredIDs) > 0 {
			coldFields["previousSnapshotID"] = ""
			coldFields["previousSnapshotBucket"] = ""
			coldFields["previousSnapshotCreatedAt"] = ""
		}
		a.terminateSourceBeforeRollbackIfNewcomerWaiting(ctx, pod, currentSM, containerName, containerID, extraTargets, intent, sourceAlreadyKilled, failErr)
		sm := a.updateHibernaut(ctx, pod, coldFields, true)
		metrics.Default().RecordColdRestart("checkpoint")
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, sm)...)
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, nextPhase, expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		if intent.disownPod {
			a.disownAndDeletePod(ctx, pod)
		}
		return false
	}

	failMsg := failErr.Error() + partialNote
	if expiredPriorMsg != "" {
		failMsg = failMsg + "; " + expiredPriorMsg
	}
	failFields := map[string]interface{}{
		"phase":                    "Failed",
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"captureDeadline":          "",
		"currentNode":              "",
		"targetNode":               "",
		"message":                  failMsg,
	}
	if len(expiredIDs) > 0 {
		failFields["lastSnapshotID"] = prevCommittedID
		failFields["snapshotBucket"] = prevCommittedBucket
		if prevCommittedID == "" {
			failFields["lastSnapshotCreatedAt"] = ""
			failFields["restoreTargetSnapshotID"] = ""
		}
		if evictedPrevID == "" {
			failFields["previousSnapshotID"] = ""
			failFields["previousSnapshotBucket"] = ""
			failFields["previousSnapshotCreatedAt"] = ""
		}
	}
	sm := a.updateHibernaut(ctx, pod, failFields, false)
	if len(expiredIDs) > 0 {
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, "Failed", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
	}
	// Under fallbackPolicy=Fail, keep the pod owned by its parent Job/JobSet so
	// controller/webhook terminal enforcement halts the workload instead of hiding
	// the failure via pod disownment.
	return false
}

func getFallbackPolicy(pod *corev1.Pod) string {
	if pod != nil && pod.Annotations != nil {
		return workload.NormalizeFallbackPolicy(pod.Annotations[workload.AnnotationFallbackPolicy])
	}
	return workload.FallbackColdRestart
}

func (a *HibernautAgent) getColdRestartCount(ctx context.Context, pod *corev1.Pod) int64 {
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" || a.dynClient == nil {
		return 0
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return 0
	}
	count, _, _ := unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
	return count
}

// deleteEvictedSnapshotAfterCommit garbage-collects an evicted N-2 snapshot only after
// newCommittedID (N) is verified committed in GCS, while retaining N-1 (status.previousSnapshotID)
// for restore fallback and honoring 's 15-minute active-restore lease and 's 24h TTL.
func (a *HibernautAgent) deleteEvictedSnapshotAfterCommit(pod *corev1.Pod, newCommittedID, newCommittedBucket, evictedSnapshotID, evictedSnapshotBucket, containerName string) {
	if a.gcsClient == nil || evictedSnapshotID == "" || evictedSnapshotID == newCommittedID {
		return
	}
	if shouldDeferCommittedGangSnapshotDelete(pod, nil) {
		a.log.Info("Deferring evicted N-2 gang snapshot deletion to controller GC",
			"pod", pod.Name, "evictedSnapshotID", evictedSnapshotID, "bucket", evictedSnapshotBucket)
		return
	}
	bgCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var sm *unstructured.Unstructured
	target, hasTarget := resolvePodMigrationTarget(pod)
	if hasTarget && target.HibernautName != "" && a.dynClient != nil {
		fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(bgCtx, target.HibernautName, metav1.GetOptions{})
		if gErr != nil {
			// Fail closed when Hibernaut.Get returns an error so transient apiserver
			// outages or NotFound races never blindly delete an N-2 snapshot that may still be
			// referenced by status or an active restore lease.
			a.log.Error(gErr, "Skipping N-2 snapshot deletion because Hibernaut CR lookup failed (fail-closed)",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
		sm = fetched
		if shouldDeferCommittedGangSnapshotDelete(pod, sm) {
			a.log.Info("Deferring evicted N-2 gang snapshot deletion to controller GC",
				"evictedSnapshotID", evictedSnapshotID, "bucket", evictedSnapshotBucket, "hibernaut", target.HibernautName)
			return
		}
		now := time.Now()
		lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		if strings.TrimSpace(lastID) == evictedSnapshotID || strings.TrimSpace(prevID) == evictedSnapshotID {
			return
		}
		if isAgentSnapshotActivelyRestoring(sm, evictedSnapshotID, now) {
			a.log.Info("Skipping N-2 snapshot deletion because snapshot has an active restore lease",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
		if isAgentWithinFailedSnapshotTTL(sm, now) {
			a.log.Info("Skipping N-2 snapshot deletion within failed-snapshot retention TTL",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
	}

	// Double-check that newCommittedID is durably committed in GCS before deleting evictedSnapshotID.
	newClient := a.clientForPodAndBucket(pod, newCommittedBucket)
	if _, err := newClient.VerifySnapshotCommitted(bgCtx, newCommittedID, containerName); err != nil {
		a.log.Error(err, "Skipping N-2 snapshot deletion because new snapshot commit check failed", "newSnapshotID", newCommittedID, "evictedSnapshotID", evictedSnapshotID)
		return
	}

	podNS := ""
	if pod != nil {
		podNS = pod.Namespace
	}
	delStats, err := a.deleteSnapshotFromBuckets(bgCtx, podNS, evictedSnapshotID, evictedSnapshotBucket)
	if err != nil {
		a.log.Error(err, "Failed to delete evicted N-2 snapshot in GCS (controller will retry)", "evictedSnapshotID", evictedSnapshotID)
		return
	}

	if !hasTarget || target.HibernautName == "" || a.dynClient == nil {
		return
	}
	gcNote := fmt.Sprintf("[GC: deleted superseded N-2 snapshot %s (%d objects, %.1f MiB)]",
		evictedSnapshotID, delStats.DeletedObjects, float64(delStats.ReclaimedBytes)/(1024*1024))
	a.recordAgentSnapshotGCStats(bgCtx, pod, target.HibernautName, []string{evictedSnapshotID}, delStats.DeletedObjects, delStats.ReclaimedBytes, gcNote)
}

func (a *HibernautAgent) cleanupLocalSnapshotAsync(contentUID, containerName string) {
	if a.gcsClient == nil {
		return
	}
	a.dlMu.Lock()
	if a.prestagedStats != nil {
		delete(a.prestagedStats, downloadKey(contentUID, containerName))
	}
	a.dlMu.Unlock()
	var basePath string
	if a.cfg != nil {
		basePath = a.cfg.Storage.BasePath
	}
	ephemeralBase := a.gcsClient.EphemeralStagingBasePath
	spilloverBase := a.candidateCaptureSpilloverDir()
	go func(base, ephem, spill, uid, ctr string) {
		cleanExtraSpill := strings.TrimSpace(spill) != "" &&
			(strings.TrimSpace(base) == "" || filepath.Clean(spill) != filepath.Clean(base)) &&
			(strings.TrimSpace(ephem) == "" || filepath.Clean(spill) != filepath.Clean(ephem))
		if strings.TrimSpace(uid) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(base, ephem, uid)
			if cleanExtraSpill {
				gcsstore.CleanupSnapshotArtifactRoot(spill, "", uid)
			}
		} else if strings.TrimSpace(ctr) != "" {
			gcsstore.CleanupContainerArtifact(base, ephem, uid, ctr)
			if cleanExtraSpill {
				gcsstore.CleanupContainerArtifact(spill, "", uid, ctr)
			}
		}
	}(basePath, ephemeralBase, spilloverBase, contentUID, containerName)
}

func latestSubtreeModTime(root string) (time.Time, error) {
	var newest time.Time
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, iErr := d.Info()
		if iErr != nil {
			return iErr
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	return newest, err
}

func (a *HibernautAgent) isSnapshotActiveInMemory(snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return false
	}
	a.mu.Lock()
	inCap := a.activeCaptureSnapshots[snapID] > 0
	inRes := a.activeRestoreSnapshots[snapID] > 0
	a.mu.Unlock()
	if inCap || inRes {
		return true
	}
	prefix := snapID + "/"
	a.dlMu.Lock()
	defer a.dlMu.Unlock()
	for k := range a.inflightDownloads {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	for k := range a.activePrestages {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

// gcOrphanLocalArtifacts sweeps node-local tmpfs /checkpoints/artifacts directories and
// active LiveTail sessions that are no longer referenced by any local Pending/Running pod
// or in-flight capture/restore operation (for example when a Pending replacement pod was
// cancelled, preempted, or rescheduled to another node before reaching PodRunning).
func (a *HibernautAgent) gcOrphanLocalArtifacts(ctx context.Context, orphanMinAge time.Duration) int {
	if a != nil {
		a.recoverStrandedNVMLCollectorsIfIdle(ctx)
	}
	if a == nil || a.gcsClient == nil || a.cfg == nil || a.clientset == nil {
		return 0
	}
	basePath := strings.TrimSpace(a.cfg.Storage.BasePath)
	if basePath == "" {
		return 0
	}
	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		a.log.V(1).Info("Skipping orphan local artifact GC because pod listing failed", "error", err)
		return 0
	}

	referenced := make(map[string]bool)
	a.mu.Lock()
	for snapID, cnt := range a.activeCaptureSnapshots {
		if cnt > 0 {
			referenced[snapID] = true
		}
	}
	for snapID, cnt := range a.activeRestoreSnapshots {
		if cnt > 0 {
			referenced[snapID] = true
		}
	}
	a.mu.Unlock()

	a.dlMu.Lock()
	for k := range a.inflightDownloads {
		if snapID, _, ok := strings.Cut(k, "/"); ok && snapID != "" {
			referenced[snapID] = true
		}
	}
	for k := range a.activePrestages {
		if snapID, _, ok := strings.Cut(k, "/"); ok && snapID != "" {
			referenced[snapID] = true
		}
	}
	a.dlMu.Unlock()

	for i := range pods {
		pod := &pods[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.Annotations[annRestoreDone] == "true" {
			continue
		}
		rawRestore := strings.TrimSpace(pod.Annotations[annRestoreFrom])
		if rawRestore == "" {
			continue
		}
		isPendingRef := strings.HasPrefix(rawRestore, pendingRestorePrefix)
		if stripped := strings.TrimSpace(strings.TrimPrefix(rawRestore, pendingRestorePrefix)); stripped != "" {
			referenced[stripped] = true
		}
		target, ok := resolvePodMigrationTarget(pod)
		if !ok || target.HibernautName == "" {
			continue
		}
		if a.dynClient == nil {
			if isPendingRef {
				return 0
			}
			continue
		}
		sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if gErr != nil {
			if !apierrors.IsNotFound(gErr) {
				a.log.V(1).Info("Skipping orphan local artifact GC because Hibernaut CR lookup failed", "hibernaut", target.HibernautName, "error", gErr)
				return 0
			}
			continue
		}
		for _, field := range []string{"inProgressSnapshotID", "lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "activeRestoreSnapshotID"} {
			if val, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(val) != "" {
				referenced[strings.TrimSpace(val)] = true
			}
		}
	}

	reclaimed := a.gcsClient.AbortOrphanLiveTails(basePath, referenced, orphanMinAge, a.log)
	ephemBase := strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)

	sweepDir := func(artifactsDir string, detachBindMounts bool) {
		entries, rErr := os.ReadDir(artifactsDir)
		if rErr != nil {
			return
		}
		now := time.Now()
		for _, entry := range entries {
			name := entry.Name()
			snapKey := name
			if idx := strings.Index(snapKey, ".cleanup-"); idx > 0 {
				snapKey = snapKey[:idx]
			}
			if idx := strings.Index(snapKey, ".gc-"); idx > 0 {
				snapKey = snapKey[:idx]
			}
			if referenced[name] || referenced[snapKey] {
				continue
			}
			fullPath := filepath.Join(artifactsDir, name)
			newestMod, mErr := latestSubtreeModTime(fullPath)
			if mErr != nil {
				continue
			}
			if orphanMinAge > 0 && !newestMod.IsZero() && now.Sub(newestMod) < orphanMinAge {
				continue
			}
			if a.isSnapshotActiveInMemory(snapKey) {
				continue
			}
			if detachBindMounts && name == snapKey {
				gcsstore.CleanupSnapshotArtifactRoot(basePath, ephemBase, snapKey)
			}
			if _, statErr := os.Stat(fullPath); statErr == nil {
				trashPath := fmt.Sprintf("%s.gc-%d", fullPath, time.Now().UnixNano())
				if err := os.Rename(fullPath, trashPath); err == nil {
					_ = os.RemoveAll(trashPath)
				} else {
					_ = os.RemoveAll(fullPath)
				}
			}
			prefix := snapKey + "/"
			a.dlMu.Lock()
			for k := range a.prestagedStats {
				if strings.HasPrefix(k, prefix) {
					delete(a.prestagedStats, k)
				}
			}
			a.dlMu.Unlock()
			reclaimed++
			a.log.Info("Garbage-collected orphaned local snapshot directory",
				"artifactsDir", artifactsDir,
				"snapshotDir", name,
				"age", now.Sub(newestMod).Round(time.Second).String(),
			)
		}
	}

	sweepDir(filepath.Join(basePath, "artifacts"), true)
	if ephemBase != "" && filepath.Clean(ephemBase) != filepath.Clean(basePath) {
		sweepDir(filepath.Join(ephemBase, "artifacts"), false)
	}
	return reclaimed
}

var (
	writeControlSentinelFn  = snapshotruntime.WriteControlSentinel
	removeControlSentinelFn = func(hostPID int, name string) error {
		return snapshotruntime.RemoveContainerControlSentinelAt(agentProcRootPath, hostPID, name)
	}
)

func (a *HibernautAgent) prepareInPlaceColdRestart(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	sentinelReason string,
	killChildren bool,
) error {
	if containerID == "" {
		return fmt.Errorf("empty containerID for in-place ColdRestart")
	}
	if a.rt == nil {
		return fmt.Errorf("container runtime is nil for in-place ColdRestart")
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil {
		return fmt.Errorf("resolve placeholder PID: %w", err)
	}
	if placeholderPID <= 0 {
		return fmt.Errorf("invalid placeholder PID %d", placeholderPID)
	}
	if killChildren {
		for _, childPID := range snapshotruntime.ProcessTreePIDs(placeholderPID) {
			if childPID != placeholderPID && childPID > 1 {
				_ = syscall.Kill(childPID, syscall.SIGKILL)
			}
		}
	}
	if isCuInterposeEnabled(pod) {
		if a.mounter == nil {
			return fmt.Errorf("nsmount mounter is nil for CuInterpose in-place ColdRestart")
		}
		// Mount /tmp/snapshot-cuda directly by PID via MountCuInterposePID and
		// never call MountBundle / bundleMount.Unmount, because self-locks /tmp
		// inside MountBundle and detaches /tmp (including /tmp/snapshot-cuda) on Unmount.
		shimMount, sErr := a.mounter.MountCuInterposePID(ctx, placeholderPID)
		if sErr != nil {
			return fmt.Errorf("mount CuInterpose binaries for ColdRestart: %w", sErr)
		}
		if rErr := shimMount.Release(); rErr != nil {
			_ = shimMount.Unmount(ctx)
			return fmt.Errorf("release CuInterpose mount for ColdRestart: %w", rErr)
		}
	}
	// Stamp cold-restarted="true" and strip restore-from BEFORE writing the control
	// sentinel so no concurrent reconcile tick can observe an unpatched Pod running step-0
	// processes or race with duplicate pod recreation.
	if !a.markPodColdRestarted(ctx, pod, sentinelReason) {
		return fmt.Errorf("mark pod cold-restarted before sentinel write")
	}
	if killChildren {
		ctrName := ""
		if pod != nil && len(pod.Spec.Containers) > 0 {
			ctrName = pod.Spec.Containers[0].Name
		}
		a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, ctrName, false)
	}
	sentinelBytes := []byte(fmt.Sprintf("%s: %s\n", podcontract.ColdRestartSentinelPrefix, sentinelReason))
	if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, sentinelBytes); wErr != nil {
		return fmt.Errorf("write ColdRestart sentinel: %w", wErr)
	}
	return nil
}

func (a *HibernautAgent) prepareControllerlessInPlaceColdRestart(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	containerName string,
	sentinelReason string,
) error {
	if a == nil || a.rt == nil {
		return fmt.Errorf("container runtime is nil for controllerless in-place ColdRestart")
	}
	if pod == nil {
		return fmt.Errorf("pod is nil for controllerless in-place ColdRestart")
	}
	if strings.TrimSpace(containerName) == "" && len(pod.Spec.Containers) > 0 {
		containerName = pod.Spec.Containers[0].Name
	}
	// Clear stale restore-complete / non-cold-restart restore-failed immediately so
	// any container restarted by kubelet (OnFailure/Always) enters waitForRestore
	// instead of exiting 70 on the previous attempt's marker.
	a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, containerName, true)

	deadCID := ""
	if cid := strings.TrimSpace(containerID); cid != "" {
		if pid, _, rErr := a.rt.ResolveContainer(ctx, cid); rErr == nil && pid > 0 {
			return a.prepareInPlaceColdRestart(ctx, pod, cid, sentinelReason, true)
		}
		deadCID = snapshotruntime.StripCRIScheme(cid)
	}

	if pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
		liveCID, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName)
		if rErr != nil || liveCID == "" || (deadCID != "" && snapshotruntime.StripCRIScheme(liveCID) == deadCID) {
			if rErr != nil {
				return fmt.Errorf("resolve running container for RestartPolicy=Never ColdRestart: %w", rErr)
			}
			return fmt.Errorf("container %q already exited under RestartPolicy=Never", containerID)
		}
		return a.prepareInPlaceColdRestart(ctx, pod, liveCID, sentinelReason, true)
	}

	pollTimeout := restoreContainerPollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 45 * time.Second
	}
	pollInterval := restoreContainerPollInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	deadline := time.Now().Add(pollTimeout)
	var lastErr error
	for {
		a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, true)
		liveCID, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName)
		if rErr != nil {
			lastErr = rErr
		} else if liveCID != "" && (deadCID == "" || snapshotruntime.StripCRIScheme(liveCID) != deadCID) {
			if pid, _, pidErr := a.rt.ResolveContainer(ctx, liveCID); pidErr == nil && pid > 0 {
				return a.prepareInPlaceColdRestart(ctx, pod, liveCID, sentinelReason, true)
			} else if pidErr != nil {
				lastErr = pidErr
			}
		}
		if time.Now().After(deadline) || sleepAgentWithContext(ctx, pollInterval) != nil {
			break
		}
	}
	if lastErr != nil {
		return fmt.Errorf("timed out waiting for restarted container on controllerless pod %s: %w", pod.Name, lastErr)
	}
	return fmt.Errorf("timed out waiting for restarted container on controllerless pod %s", pod.Name)
}

func podHasLocalRestoreCompleteSentinel(pod *corev1.Pod) bool {
	if pod == nil || string(pod.UID) == "" {
		return false
	}
	volName := resolvePodControlVolumeName(pod)
	for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
		if strings.TrimSpace(baseDir) == "" {
			continue
		}
		sentinelPath := filepath.Join(baseDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", volName, podcontract.RestoreCompleteFile)
		if regularSentinelExists(sentinelPath) {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) checkPodAlreadyRestored(ctx context.Context, pod *corev1.Pod) (bool, error) {
	if pod == nil {
		return false, nil
	}
	if pod.Annotations[annRestoreDone] == "true" {
		return true, nil
	}
	if a != nil && a.hasInMemoryCompletedRestore(string(pod.UID)) {
		return true, nil
	}
	// gap 1: Check both local restore-complete filesystem sentinels BEFORE
	// performing any remote dynamic client Get so transient apiserver errors cannot
	// re-trigger restore on an already-restored container.
	if podHasLocalRestoreCompleteSentinel(pod) {
		return true, nil
	}
	if a != nil && a.rt != nil && len(pod.Spec.Containers) > 0 {
		if hostPID, rErr := resolvePodContainerHostPID(ctx, a.rt, pod, pod.Spec.Containers[0].Name); rErr == nil && hostPID > 0 {
			procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
			ctrSentinel := filepath.Join(procRoot, strconv.Itoa(hostPID), "root", podcontract.SnapshotControlMountPath, podcontract.RestoreCompleteFile)
			if regularSentinelExists(ctrSentinel) {
				return true, nil
			}
		}
	}
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return false, err
			}
		} else {
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
			// For FixedPodIdentity workloads (opt-in StatefulSet), require a matching
			// status.activePodUID so recreated pods with the same ordinal name rely strictly
			// on pod-UID-matched identity and local sentinel checks.
			activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
			if phase == "Resumed" && activePod == pod.Name {
				if activePodUID != "" && activePodUID != string(pod.UID) {
					return false, nil
				}
				if isUnrestoredPlaceholderPod(pod, false) || (target.FixedPodIdentity && (activePodUID == "" || string(pod.UID) == "")) {
					return false, nil
				}
				return true, nil
			}
		}
	}
	return false, nil
}

func (a *HibernautAgent) isPodAlreadyRestored(ctx context.Context, pod *corev1.Pod) bool {
	already, _ := a.checkPodAlreadyRestored(ctx, pod)
	return already
}

func readRestoredSnapshotIDFromOpenFD(fd int, name string) string {
	f := os.NewFile(uintptr(fd), name)
	if f == nil {
		_ = syscall.Close(fd)
		return ""
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return ""
	}
	raw, err := io.ReadAll(io.LimitReader(f, 16<<10))
	if err != nil || len(raw) == 0 {
		return ""
	}
	var info struct {
		RestoredFrom string `json:"restored_from"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return ""
	}
	id := strings.TrimSpace(info.RestoredFrom)
	if id == "" || strings.HasPrefix(id, pendingRestorePrefix) || !gcsstore.IsValidSnapshotID(id) {
		return ""
	}
	return id
}

func readRestoredSnapshotIDFromControlDir(ctrlDir, fileName string) string {
	dirFD, err := syscall.Open(ctrlDir, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return ""
	}
	defer syscall.Close(dirFD)
	var preSt unix.Stat_t
	if err := unix.Fstatat(dirFD, fileName, &preSt, unix.AT_SYMLINK_NOFOLLOW); err != nil || (preSt.Mode&unix.S_IFMT) != unix.S_IFREG {
		return ""
	}
	fd, err := syscall.Openat(dirFD, fileName, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return ""
	}
	var postSt unix.Stat_t
	if err := unix.Fstat(fd, &postSt); err != nil || (postSt.Mode&unix.S_IFMT) != unix.S_IFREG || postSt.Dev != preSt.Dev || postSt.Ino != preSt.Ino {
		_ = syscall.Close(fd)
		return ""
	}
	return readRestoredSnapshotIDFromOpenFD(fd, filepath.Join(ctrlDir, fileName))
}

// readRestoredSnapshotIDFromPodInfo recovers the actual restored snapshot ID recorded in
// /snapshot-control/pod-info.json during restore completion (for agent-restart recovery
// when pod.Annotations[hibernaut.gke.io/restore-from] still carries a pending: prefix).
// It pre-checks Fstatat(AT_SYMLINK_NOFOLLOW) for a regular file, opens from the host
// kubelet emptyDir fd with O_NOFOLLOW | O_NONBLOCK | O_NOCTTY | O_CLOEXEC, and re-verifies
// (dev, ino) and regular-file mode post-open, never traversing /proc/<pid>/root.
func (a *HibernautAgent) readRestoredSnapshotIDFromPodInfo(_ context.Context, pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" || strings.Contains(uid, "/") || uid == "." || uid == ".." {
		return ""
	}
	volName := strings.TrimSpace(resolvePodControlVolumeName(pod))
	if volName == "" || strings.Contains(volName, "/") || volName == "." || volName == ".." {
		return ""
	}
	for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
		if strings.TrimSpace(baseDir) == "" {
			continue
		}
		ctrlDir := filepath.Join(baseDir, uid, "volumes", "kubernetes.io~empty-dir", volName)
		if id := readRestoredSnapshotIDFromControlDir(ctrlDir, "pod-info.json"); id != "" {
			return id
		}
	}
	return ""
}
