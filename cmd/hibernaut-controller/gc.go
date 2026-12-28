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
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func isPodNodeConditionsAlive(node *corev1.Node, snapElapsed time.Duration) bool {
	if node == nil {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			// When GKE kubelet begins GracefulNodeShutdown on Spot preemption, it immediately
			// sets NodeReady to ConditionFalse (Reason: KubeletNotReady, "node is shutting down")
			// while continuing to run preStop hooks for up to 133s. Only ConditionUnknown
			// (kubelet stopped heartbeating after physical VM power-off) indicates a dead node.
			if cond.Status == corev1.ConditionUnknown && snapElapsed > 15*time.Second {
				return false
			}
			return true
		}
	}
	return true
}

func (c *Controller) isPodNodeAlive(ctx context.Context, nodeName string, snapElapsed time.Duration) bool {
	if nodeName == "" || c.clientset == nil {
		return true
	}
	if cached := c.getCachedNodeReadOnly(nodeName); cached != nil && isPodNodeConditionsAlive(cached, snapElapsed) {
		return true
	}
	return c.isPodNodeAliveLive(ctx, nodeName, snapElapsed)
}

func (c *Controller) isPodNodeAliveLive(ctx context.Context, nodeName string, snapElapsed time.Duration) bool {
	if nodeName == "" || c.clientset == nil {
		return true
	}
	node, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) && snapElapsed > 5*time.Second {
			return false
		}
		return true
	}
	return isPodNodeConditionsAlive(node, snapElapsed)
}

// disownActiveCapturePodOnReadmission detaches a terminating
// capturing source Pod's metadata from its parent controller (without force-deleting
// the Pod) when Kueue re-admits the workload mid-capture (!dm.Suspended &&
// !dm.KueueEvicted && inProgressSnapshotID != ""). Disowning metadata immediately
// clears Job.status.terminating so job-controller, jobset, or pytorchjob spawns the
// replacement Pod (restore-from=pending:<inProgressSnapshotID>) for parallel LiveTail
// while the source Pod continues uploading chunks inside terminationGracePeriodSeconds.
func (c *Controller) disownActiveCapturePodOnReadmission(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, inProgSnapID string) {
	if c == nil || c.clientset == nil || sm == nil || inProgSnapID == "" || dm.Suspended || dm.KueueEvicted || dm.Completed {
		return
	}
	if dm.WorkloadKind == workload.KindStatefulSet || dm.WorkloadKind == workload.KindPod {
		return
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	activePod = strings.TrimSpace(activePod)
	currentNode = strings.TrimSpace(currentNode)

	var candidates []*corev1.Pod
	seenNames := make(map[string]bool)
	if listed, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name); err == nil {
		for _, p := range listed {
			if p != nil && p.Name != "" && !seenNames[p.Name] {
				seenNames[p.Name] = true
				candidates = append(candidates, p)
			}
		}
	}
	if activePod != "" && !seenNames[activePod] {
		if cached := c.getCachedPodReadOnly(dm.Namespace, activePod); cached != nil {
			seenNames[activePod] = true
			candidates = append(candidates, cached)
		} else if fetched, gErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, activePod, metav1.GetOptions{}); gErr == nil && fetched != nil {
			seenNames[activePod] = true
			candidates = append(candidates, fetched)
		}
	}

	pendingTag := pendingRestorePrefix + inProgSnapID
	for _, p := range candidates {
		if p == nil || p.DeletionTimestamp == nil || len(p.OwnerReferences) == 0 {
			continue
		}
		if strings.TrimSpace(p.Annotations[annRestoreFrom]) == pendingTag {
			continue
		}
		matchesActive := activePod != "" && p.Name == activePod
		matchesNode := podMatchesMigration(p, dm.Name) && (currentNode == "" || strings.TrimSpace(p.Spec.NodeName) == currentNode)
		if !matchesActive && !matchesNode {
			continue
		}
		if disowned, _, fixed := c.disownPodMetadataOnly(ctx, dm.Namespace, p.Name, p.UID, true); disowned && !fixed {
			c.log.Info("Disowned mid-capture source Pod after Kueue re-admission to unlock parallel LiveTail replacement Pod",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", p.Name,
				"inProgressSnapshotID", inProgSnapID,
			)
		}
	}
}

func (c *Controller) disownPodMetadataOnly(
	ctx context.Context,
	ns, name string,
	expectedUID types.UID,
	requireTerminating bool,
) (disownedOK bool, targetUID types.UID, fixedIdentity bool) {
	return c.disownPodMetadataOnlyIf(ctx, ns, name, expectedUID, requireTerminating, nil, "")
}

// podMetadataAlreadyDisowned reports whether a previous Phase 1 already stripped every
// OwnerReference from pod and marked it hibernaut.gke.io/disowned-on-preemption.
func podMetadataAlreadyDisowned(pod *corev1.Pod) bool {
	return pod != nil && len(pod.OwnerReferences) == 0 &&
		pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true"
}

// disownPodMetadataOnlyIf runs the two-phase disownPodMetadataOnly sequence, but first
// requires precondition(livePod) on every live Pod read that still precedes Phase 1.
// Phase 1 sends the exact ResourceVersion that precondition inspected, so if the Pod
// changes in between (for example, kube-scheduler binds it), kube-apiserver rejects
// Phase 1 with a Conflict and the retry re-evaluates precondition on the fresh object.
// A Pod that Phase 1 already orphaned skips precondition so Phase 2 can always finish.
// A non-empty disownReason is stamped as hibernaut.gke.io/disowned-reason in Phase 1.
func (c *Controller) disownPodMetadataOnlyIf(
	ctx context.Context,
	ns, name string,
	expectedUID types.UID,
	requireTerminating bool,
	precondition func(*corev1.Pod) bool,
	disownReason string,
) (disownedOK bool, targetUID types.UID, fixedIdentity bool) {
	if name == "" || c.clientset == nil {
		return false, "", false
	}
	var (
		parentJobName string
		wokeParentJob bool
	)
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := c.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				if parentJobName != "" && !wokeParentJob {
					wakeParentBatchJobAfterDisown(ctx, c.log, c.clientset, ns, parentJobName, name)
				}
				return true, targetUID, false
			}
			return false, "", false
		}
		if expectedUID != "" && livePod.UID != expectedUID {
			return false, "", false
		}
		if requireTerminating && livePod.DeletionTimestamp == nil {
			return false, livePod.UID, false
		}
		alreadyDisowned := podMetadataAlreadyDisowned(livePod)
		alreadyDisownedForReason := alreadyDisowned && disownReason != "" && livePod.Annotations[workload.AnnotationDisownedReason] == disownReason
		if disownReason != "" && !alreadyDisownedForReason && metav1.GetControllerOfNoCopy(livePod) == nil {
			// Another actor (for example, hibernaut-agent mid-capture on preemption) already
			// disowned the Pod without disownReason; never stamp disownReason onto it.
			return false, livePod.UID, false
		}
		bypassPrecond := alreadyDisowned
		if disownReason != "" {
			bypassPrecond = alreadyDisownedForReason
		}
		if precondition != nil && !bypassPrecond && !precondition(livePod) {
			return false, livePod.UID, false
		}
		targetUID = livePod.UID
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok && t.FixedPodIdentity {
			// Never strip OwnerReferences from FixedPodIdentity pods (StatefulSet);
			// delete directly with UID precondition when deleting so parent controller recreates <name>-<ord>.
			return true, targetUID, true
		}
		if jn := workload.ParentBatchJobName(livePod); jn != "" {
			parentJobName = jn
		}
		hadControllerBefore := metav1.GetControllerOfNoCopy(livePod) != nil

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = map[string]string{}
		}
		annChanged := false
		if t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, livePod); ok && t.HibernautName != "" {
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
		}
		if livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			livePod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
			annChanged = true
		}
		if disownReason == "" {
			if _, hasReason := livePod.Annotations[workload.AnnotationDisownedReason]; hasReason {
				delete(livePod.Annotations, workload.AnnotationDisownedReason)
				annChanged = true
			}
		} else if (hadControllerBefore || alreadyDisownedForReason) && livePod.Annotations[workload.AnnotationDisownedReason] != disownReason {
			livePod.Annotations[workload.AnnotationDisownedReason] = disownReason
			annChanged = true
		}
		strippedChanged, hadJobTracking := workload.StripControllerOwnershipKeepFinalizers(livePod)
		phase1Updated := false
		if annChanged || strippedChanged {
			updatedPod, uErr := c.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{})
			if uErr != nil {
				if apierrors.IsNotFound(uErr) {
					if parentJobName != "" && !wokeParentJob {
						wakeParentBatchJobAfterDisown(ctx, c.log, c.clientset, ns, parentJobName, name)
					}
					return true, targetUID, false
				}
				continue
			}
			if updatedPod != nil {
				livePod = updatedPod
			}
			phase1Updated = true
		}

		if parentJobName != "" && !wokeParentJob {
			wakeParentBatchJobAfterDisown(ctx, c.log, c.clientset, ns, parentJobName, name)
			wokeParentJob = true
		}
		if phase1Updated && hadJobTracking && livePod.DeletionTimestamp != nil {
			sleepDisownWatchFlush(ctx)
		}

		// Phase 2: Remove "batch.kubernetes.io/job-tracking" in a separate
		// Pods.Update call after Phase 1 persisted the orphaned Pod metadata.
		if hadJobTracking {
			phase2Done := false
			for fAttempt := 0; fAttempt < 3; fAttempt++ {
				if fAttempt > 0 {
					refetched, gErr := c.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
					if gErr != nil {
						if apierrors.IsNotFound(gErr) {
							return true, targetUID, false
						}
						break
					}
					if targetUID != "" && refetched.UID != targetUID {
						return false, "", false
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
				if _, uErr2 := c.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr2 == nil || apierrors.IsNotFound(uErr2) {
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
			c.log.Info("Disowned preempted Pod from workload controller", "pod", name, "namespace", ns)
		}
		return true, targetUID, false
	}
	return false, targetUID, false
}

func (c *Controller) disownAndDeletePod(ctx context.Context, ns, name string) {
	if name == "" || c.clientset == nil {
		return
	}
	disownedOK, targetUID, fixedIdentity := c.disownPodMetadataOnly(ctx, ns, name, "", false)
	if !disownedOK {
		c.log.Info("Skipping force-delete of Pod because ownerReference disownment did not succeed", "pod", name, "namespace", ns)
		return
	}
	if !fixedIdentity {
		sleepDisownWatchFlush(ctx)
	}
	grace := int64(0)
	delOpts := metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
	}
	if targetUID != "" {
		delOpts.Preconditions = &metav1.Preconditions{UID: &targetUID}
	}
	_ = c.clientset.CoreV1().Pods(ns).Delete(ctx, name, delOpts)
}

func (c *Controller) deleteSnapshotsForMigration(ctx context.Context, sm *unstructured.Unstructured) (int, int64) {
	deletedCount, reclaimedBytes, _ := c.deleteSnapshotsForMigrationChecked(ctx, sm)
	return deletedCount, reclaimedBytes
}

// deleteSnapshotsForMigrationChecked deletes every snapshot recorded on Hibernaut sm across
// the candidate buckets and returns the first owned-bucket deletion error (already-deleted
// snapshots and peer allowedBucket errors are not blocking errors).
func (c *Controller) deleteSnapshotsForMigrationChecked(ctx context.Context, sm *unstructured.Unstructured) (int, int64, error) {
	return c.deleteSnapshotsForMigrationCheckedExcept(ctx, sm, nil)
}

func (c *Controller) collectMigrationGCSnapshotTargets(sm *unstructured.Unstructured, skipSnapIDs map[string]bool) ([]string, []string) {
	abandoned := parseAbandonedSnapshotsFromSM(sm)
	owned := c.ownedBuckets()
	var recordedOwned []string
	seenRecorded := make(map[string]bool)
	addRecorded := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" && owned[b] && !seenRecorded[b] {
			seenRecorded[b] = true
			recordedOwned = append(recordedOwned, b)
		}
	}
	hasUnattributed := false
	var candidateSnaps []string
	seen := make(map[string]bool)
	for _, pair := range []struct {
		idField     string
		bucketField string
	}{
		{"lastSnapshotID", "snapshotBucket"},
		{"previousSnapshotID", "previousSnapshotBucket"},
		{"inProgressSnapshotID", "inProgressSnapshotBucket"},
	} {
		snapID, _, _ := unstructured.NestedString(sm.Object, "status", pair.idField)
		snapID = strings.TrimSpace(snapID)
		bkt, _, _ := unstructured.NestedString(sm.Object, "status", pair.bucketField)
		bkt = strings.TrimSpace(bkt)
		if bkt != "" {
			addRecorded(bkt)
		}
		if snapID != "" && !seen[snapID] && !skipSnapIDs[snapID] {
			seen[snapID] = true
			candidateSnaps = append(candidateSnaps, snapID)
			if bkt == "" {
				hasUnattributed = true
			}
		}
	}
	for _, rec := range abandoned {
		if rec.bucket != "" {
			addRecorded(rec.bucket)
		}
		if rec.snapID != "" && !seen[rec.snapID] && !skipSnapIDs[rec.snapID] {
			seen[rec.snapID] = true
			candidateSnaps = append(candidateSnaps, rec.snapID)
			if rec.bucket == "" {
				hasUnattributed = true
			}
		}
	}
	// Target recordedBuckets ∩ O synchronously (avoiding O(|O|) fan-out across unrelated
	// zonal/retired buckets); fall back to {primary, local} ∩ O only when any candidate
	// snapshot lacks a recorded bucket (legacy CR records). Orphan sweep reclaims strays.
	targetBuckets := append([]string(nil), recordedOwned...)
	if hasUnattributed {
		for _, b := range c.primaryAndLocalBucketList() {
			if owned[b] && !seenRecorded[b] {
				seenRecorded[b] = true
				targetBuckets = append(targetBuckets, b)
			}
		}
	}
	return candidateSnaps, targetBuckets
}

func (c *Controller) deleteSnapshotsForMigrationCheckedExcept(ctx context.Context, sm *unstructured.Unstructured, skipSnapIDs map[string]bool) (int, int64, error) {
	return c.deleteSnapshotsForMigrationCheckedExceptWithPolicy(ctx, sm, skipSnapIDs, false)
}

func (c *Controller) deleteSnapshotsForMigrationCheckedExceptWithPolicy(ctx context.Context, sm *unstructured.Unstructured, skipSnapIDs map[string]bool, deferOnActivePin bool) (int, int64, error) {
	if c == nil || sm == nil {
		return 0, 0, nil
	}
	abandoned := parseAbandonedSnapshotsFromSM(sm)
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
		if snapID, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(snapID) != "" {
			if !skipSnapIDs[strings.TrimSpace(snapID)] {
				c.invalidateCommittedSnapshotCache(snapID)
			}
		}
	}
	for _, rec := range abandoned {
		if !skipSnapIDs[rec.snapID] {
			c.invalidateCommittedSnapshotCache(rec.snapID)
		}
	}
	if c.currentGCSClient() == nil {
		return 0, 0, nil
	}
	candidateSnaps, targetBuckets := c.collectMigrationGCSnapshotTargets(sm, skipSnapIDs)
	var deletedCount int
	var reclaimedBytes int64
	var firstErr error
	var firstActivePinSnap string
	for _, snapID := range candidateSnaps {
		stats, pinnedSkipped, err := c.deleteSnapshotInOwnedBucketsWithPinStatus(ctx, sm.GetNamespace(), snapID, targetBuckets)
		if err != nil {
			var pinDeferred *gangPinDeferredDeleteError
			if errors.As(err, &pinDeferred) {
				if deferOnActivePin && pinnedSkipped && firstActivePinSnap == "" {
					firstActivePinSnap = snapID
				}
				enqueued := c.enqueueDeferredPinnedSnapshotDelete(sm.GetNamespace(), snapID, targetBuckets)
				if c.allowRateLimitedWarning("gang-pin-delete-deferred:"+sm.GetNamespace()+"/"+sm.GetName(), time.Minute) {
					msg := fmt.Sprintf("Deferred snapshot %s deletion for Hibernaut %s/%s because gang pin verification failed (%v); snapshot retained for async retry or orphan sweep (enqueued=%t)",
						snapID, sm.GetNamespace(), sm.GetName(), pinDeferred.err, enqueued)
					c.log.Info("WARNING: "+msg, "hibernaut", sm.GetName(), "namespace", sm.GetNamespace(), "snapshotID", snapID, "enqueued", enqueued)
					if c.canEmitEvents() {
						c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonGCSCleanupIncomplete, msg,
							events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
						)
					}
				}
				if stats.DeletedObjects > 0 {
					deletedCount++
					reclaimedBytes += stats.ReclaimedBytes
				}
				continue
			}
			c.log.Error(err, "Failed to delete snapshot in owned bucket during Hibernaut GC", "snapshotID", snapID)
			if firstErr == nil {
				firstErr = fmt.Errorf("delete snapshot %s: %w", snapID, err)
			}
			continue
		}
		if pinnedSkipped {
			if deferOnActivePin {
				if firstActivePinSnap == "" {
					firstActivePinSnap = snapID
				}
			} else {
				enqueued := c.enqueueDeferredPinnedSnapshotDelete(sm.GetNamespace(), snapID, targetBuckets)
				if c.allowRateLimitedWarning("gang-pin-active-deferred:"+sm.GetNamespace()+"/"+sm.GetName(), time.Minute) {
					c.log.Info("Deferred snapshot deletion during Hibernaut GC because snapshot is pinned by active gang state; retained for async retry or orphan sweep",
						"hibernaut", sm.GetName(), "namespace", sm.GetNamespace(), "snapshotID", snapID, "enqueued", enqueued)
				}
			}
		}
		if stats.DeletedObjects > 0 {
			deletedCount++
			reclaimedBytes += stats.ReclaimedBytes
		}
	}
	if firstErr != nil {
		return deletedCount, reclaimedBytes, firstErr
	}
	if firstActivePinSnap != "" {
		return deletedCount, reclaimedBytes, &gangPinActiveDeleteError{snapshotID: firstActivePinSnap}
	}
	return deletedCount, reclaimedBytes, nil
}

func collectHibernautRecordedSnapshots(sm *unstructured.Unstructured) map[string]bool {
	out := make(map[string]bool)
	if sm == nil {
		return out
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
			out[strings.TrimSpace(id)] = true
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		if rec.snapID != "" {
			out[rec.snapID] = true
		}
	}
	return out
}

func collectWorkloadStateSnapshots(ws *gcsstore.WorkloadState) []string {
	if ws == nil {
		return nil
	}
	var out []string
	for _, raw := range []string{ws.LastSnapshotID, ws.PreviousSnapshotID, ws.ActiveRestoreSnapshotID} {
		if s := strings.TrimSpace(raw); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

func workloadStateBelongsToOtherOwner(sm *unstructured.Unstructured, ws *gcsstore.WorkloadState) (bool, string) {
	if sm == nil || ws == nil {
		return false, ""
	}
	smUID := strings.TrimSpace(string(sm.GetUID()))
	_, _, smOwnerUIDVal := hibernautParentWorkload(sm)
	smOwnerUID := strings.TrimSpace(string(smOwnerUIDVal))
	rawHydratedUID, _, _ := unstructured.NestedString(sm.Object, "status", "hydratedStateUID")
	hydratedUID := strings.TrimSpace(rawHydratedUID)

	wsHibUID := strings.TrimSpace(ws.HibernautUID)
	wsOwnerUID := strings.TrimSpace(ws.OwnerUID)

	if wsHibUID != "" {
		if smUID != "" && wsHibUID != smUID && (hydratedUID == "" || wsHibUID != hydratedUID) {
			return true, fmt.Sprintf("hibernautUID mismatch (state=%s, deleting=%s)", wsHibUID, smUID)
		}
		if smUID == "" && wsOwnerUID != "" && smOwnerUID != "" && wsOwnerUID != smOwnerUID {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		if wsOwnerUID != "" && smOwnerUID != "" && wsOwnerUID != smOwnerUID && (hydratedUID == "" || wsHibUID != hydratedUID) {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		return false, ""
	}
	if wsOwnerUID != "" {
		if smOwnerUID != "" && wsOwnerUID != smOwnerUID {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		return false, ""
	}

	wsSnaps := collectWorkloadStateSnapshots(ws)
	if len(wsSnaps) > 0 {
		smSnaps := collectHibernautRecordedSnapshots(sm)
		overlap := false
		for _, s := range wsSnaps {
			if smSnaps[s] {
				overlap = true
				break
			}
		}
		if !overlap {
			return true, fmt.Sprintf("legacy state snapshots %v are disjoint from deleting Hibernaut snapshots", wsSnaps)
		}
	}
	return false, ""
}

func (c *Controller) deleteOwnedWorkloadStateInBucket(ctx context.Context, bktClient *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, foreignProtected map[string]bool) error {
	if bktClient == nil {
		return nil
	}
	ws, gen, loadErr := bktClient.LoadWorkloadStateWithGeneration(ctx, logicalKey)
	if loadErr != nil {
		return loadErr
	}
	if ws == nil {
		return nil
	}
	if foreign, reason := workloadStateBelongsToOtherOwner(sm, ws); foreign {
		for _, snap := range collectWorkloadStateSnapshots(ws) {
			if foreignProtected != nil {
				foreignProtected[snap] = true
			}
		}
		smName, smNS := "", ""
		if sm != nil {
			smName = sm.GetName()
			smNS = sm.GetNamespace()
		}
		c.log.Info("Skipping WorkloadState deletion during Hibernaut GC because a newer or shared workload owns state.json",
			"hibernaut", smName,
			"namespace", smNS,
			"logicalKey", logicalKey,
			"bucket", bktClient.Bucket,
			"reason", reason,
		)
		return nil
	}
	if strings.TrimSpace(gen) == "" || strings.TrimSpace(gen) == "0" {
		return bktClient.DeleteWorkloadState(ctx, logicalKey)
	}
	delErr := bktClient.DeleteWorkloadStateIfGenerationMatch(ctx, logicalKey, gen)
	if delErr != nil && errors.Is(delErr, gcsstore.ErrPreconditionFailed) {
		c.log.Info("Concurrent WorkloadState replacement detected during generation-matched GC delete; keeping replacement state.json intact",
			"logicalKey", logicalKey,
			"bucket", bktClient.Bucket,
			"expectedGeneration", gen,
		)
		return nil
	}
	return delErr
}

func (c *Controller) deleteOwnedWorkloadState(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) error {
	_, err := c.deleteOwnedWorkloadStateCollectingForeign(ctx, gcs, sm, logicalKey, validKey)
	return err
}

func (c *Controller) deleteOwnedWorkloadStateCollectingForeign(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) (map[string]bool, error) {
	if c == nil || gcs == nil {
		return nil, nil
	}
	if !validKey {
		if sm != nil {
			rawKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
			c.log.Info("Refusing to delete WorkloadState for cross-namespace or invalid logicalKey during GC",
				"hibernaut", sm.GetName(),
				"namespace", sm.GetNamespace(),
				"logicalKey", rawKey,
			)
		}
		return nil, nil
	}
	foreignProtected := make(map[string]bool)
	stateBuckets := c.workloadStateOwnedBucketList()
	if len(stateBuckets) == 0 {
		if err := c.deleteOwnedWorkloadStateInBucket(ctx, gcs, sm, logicalKey, foreignProtected); err != nil {
			return nil, err
		}
		return foreignProtected, nil
	}
	for _, bkt := range stateBuckets {
		if err := c.deleteOwnedWorkloadStateInBucket(ctx, gcs.WithBucket(bkt), sm, logicalKey, foreignProtected); err != nil {
			return nil, err
		}
	}
	return foreignProtected, nil
}

// garbageCollectHibernautStorage deletes the GCS WorkloadState of Hibernaut sm in owned
// state bucket(s) ({primary, local} U retiredBuckets) FIRST, so a failure can never leave
// a state.json behind that references snapshots deleted after it, and then deletes every
// snapshot recorded on sm strictly in owned buckets O (peer buckets in A \ O are strictly
// read-only and never receive delete calls). An invalid or cross-namespace logicalKey is
// never deleted. Snapshots skipped due to an active gang pin or pin-check error are
// enqueued for non-blocking async retry so finalizer removal and KindPod resets never stall.
func (c *Controller) garbageCollectHibernautStorage(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) (int, int64, error) {
	return c.garbageCollectHibernautStorageWithPinPolicy(ctx, gcs, sm, logicalKey, validKey, false)
}

// garbageCollectCompletedHibernautStorage runs the same WorkloadState-first GC as
// garbageCollectHibernautStorage for a live completed Hibernaut CR, except that when any
// recorded snapshot is actively pinned by gang state (pinned && err == nil) in an owned
// bucket, it returns *gangPinActiveDeleteError before deleting WorkloadState (and without
// enqueueing an async delete) so the CR retains its snapshot references and retries on
// the next reconcile pass once the pin clears. Pin-check errors (err != nil) keep the
// non-blocking async deferral path.
func (c *Controller) garbageCollectCompletedHibernautStorage(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) (int, int64, error) {
	return c.garbageCollectHibernautStorageWithPinPolicy(ctx, gcs, sm, logicalKey, validKey, true)
}

func (c *Controller) garbageCollectHibernautStorageWithPinPolicy(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey, deferOnActivePin bool) (int, int64, error) {
	if c == nil || gcs == nil || sm == nil {
		return 0, 0, nil
	}
	if deferOnActivePin && (c.multiNodeConfigured() || c.gangPinCheckFn != nil) {
		candidateSnaps, targetBuckets := c.collectMigrationGCSnapshotTargets(sm, nil)
		checkBuckets := targetBuckets
		if c.gangPinCheckFn == nil && len(checkBuckets) > 1 {
			// The default gang pin check scans all owned and peer buckets globally per snapshot ID.
			checkBuckets = checkBuckets[:1]
		}
		ns := sm.GetNamespace()
		seenSnaps := make(map[string]bool, len(candidateSnaps))
		for _, snapID := range candidateSnaps {
			if snapID == "" || seenSnaps[snapID] {
				continue
			}
			seenSnaps[snapID] = true
			for _, bkt := range checkBuckets {
				if pinned, pinErr := c.isSnapshotPinnedByGangWithClient(ctx, gcs, bkt, ns, snapID); pinned && pinErr == nil {
					return 0, 0, &gangPinActiveDeleteError{snapshotID: snapID}
				}
			}
		}
	}
	foreignProtected, err := c.deleteOwnedWorkloadStateCollectingForeign(ctx, gcs, sm, logicalKey, validKey)
	if err != nil {
		return 0, 0, fmt.Errorf("delete WorkloadState %s: %w", logicalKey, err)
	}
	return c.deleteSnapshotsForMigrationCheckedExceptWithPolicy(ctx, sm, foreignProtected, deferOnActivePin)
}

func (c *Controller) describeHibernautGCSPaths(gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) string {
	if c == nil || gcs == nil || sm == nil {
		return ""
	}
	var paths []string
	ownedList := c.ownedBucketList()
	if validKey {
		for _, bkt := range ownedList {
			if uri := gcs.WithBucket(bkt).WorkloadStateURI(logicalKey); uri != "" && !slices.Contains(paths, uri) {
				paths = append(paths, uri)
			}
		}
	}
	ns := sm.GetNamespace()
	seenSnaps := make(map[string]bool)
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
		snapID, _, _ := unstructured.NestedString(sm.Object, "status", field)
		snapID = strings.TrimSpace(snapID)
		if snapID == "" || seenSnaps[snapID] {
			continue
		}
		seenSnaps[snapID] = true
		for _, bkt := range ownedList {
			if uri := gcs.WithBucket(bkt).WithNamespace(ns).SnapshotPrefixURI(snapID); uri != "" && !slices.Contains(paths, uri) {
				paths = append(paths, uri)
			}
		}
	}
	return strings.Join(paths, ", ")
}

func (c *Controller) isMigrationDesiredLiveInAPIServer(ctx context.Context, sm *unstructured.Unstructured) (bool, error) {
	if c == nil || sm == nil {
		return false, nil
	}
	ns := strings.TrimSpace(sm.GetNamespace())
	smName := strings.TrimSpace(sm.GetName())
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	wlName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	wlKind = strings.TrimSpace(wlKind)
	wlName = strings.TrimSpace(wlName)
	if (wlKind == "" || wlName == "") && len(sm.GetOwnerReferences()) > 0 {
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Controller != nil && *ref.Controller {
				if wlKind == "" {
					wlKind = strings.TrimSpace(ref.Kind)
				}
				if wlName == "" {
					wlName = strings.TrimSpace(ref.Name)
				}
				break
			}
		}
	}
	switch wlKind {
	case workload.KindJob:
		if c.clientset == nil || wlName == "" {
			return false, nil
		}
		job, err := c.clientset.BatchV1().Jobs(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return true, err
		}
		if job == nil || job.DeletionTimestamp != nil {
			return false, nil
		}
		if job.Labels[labelEnabled] != "true" && job.Spec.Template.Labels[labelEnabled] != "true" {
			return false, nil
		}
		if c.multiNodeConfigured() && hasJobMultiNodeIndependentTasksConflict(job) {
			return false, nil
		}
		multiJob, _ := isMultiPodJob(job)
		multiOptedJob := multiJob && c.isMultiNodeOptedInJob(job)
		if (multiJob && !multiOptedJob) || podSpecUsesHostNamespaces(&job.Spec.Template.Spec) {
			return false, nil
		}
		jobPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Labels:          mergeStringMaps(job.Labels, job.Spec.Template.Labels),
				Annotations:     mergeStringMaps(job.Annotations, job.Spec.Template.Annotations),
				OwnerReferences: job.OwnerReferences,
			},
			Spec: job.Spec.Template.Spec,
		}
		if evReason, _ := c.detectSlurmOrPrivilegedBypassWithGang(&jobPodSynth, multiOptedJob); evReason != "" {
			return false, nil
		}
		completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
		isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
		count := 1
		if isIndexed && completions > 1 {
			count = completions
		}
		for comp := 0; comp < count; comp++ {
			if workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp) == smName {
				return true, nil
			}
		}
		return false, nil

	case workload.KindStatefulSet:
		if lwsRef, hasLWSRef := controllerLWSOwnerRef(sm); hasLWSRef {
			if c.listersReady() {
				if st := c.optionalCRDStateForGVR(lwsGVR); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
					return true, nil
				}
			}
			if !c.multiNodeConfigured() || c.dynClient == nil || lwsRef.Name == "" || wlName == "" {
				return false, nil
			}
			lws, err := c.dynClient.Resource(lwsGVR).Namespace(ns).Get(ctx, lwsRef.Name, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
					return false, nil
				}
				return true, err
			}
			if lws == nil || lws.GetDeletionTimestamp() != nil {
				return false, nil
			}
			if lwsRef.UID != "" && lws.GetUID() != "" && lws.GetUID() != lwsRef.UID {
				return false, nil
			}
			groupIdx, inReplicas, valid := gang.LWSWorkerMigrationGroup(lws, wlName, smName, labelEnabled)
			if !valid {
				return false, nil
			}
			if inReplicas {
				return true, nil
			}
			if gang.LWSReplicas(lws) == 0 && (gang.IsLWSSuspended(lws) || c.hasActiveGangRecordForLWS(ctx, ns, lws.GetUID(), groupIdx)) {
				return true, nil
			}
			return false, nil
		}
		if c.clientset == nil || wlName == "" {
			return false, nil
		}
		sts, err := c.clientset.AppsV1().StatefulSets(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if sts == nil || sts.DeletionTimestamp != nil {
			return false, nil
		}
		if sts.Labels[labelEnabled] != "true" && sts.Spec.Template.Labels[labelEnabled] != "true" {
			return false, nil
		}
		mergedLabels := mergeStringMaps(sts.Labels, sts.Spec.Template.Labels)
		mergedAnns := mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations)
		if c.multiNodeConfigured() && c.listersReady() &&
			(hasOwnerRefKind(sts.OwnerReferences, workload.KindLeaderWorkerSet) ||
				(hasOwnerRefKind(sts.OwnerReferences, workload.KindPod) && strings.TrimSpace(mergedLabels[workload.LabelLWSName]) != "")) {
			if st := c.optionalCRDStateForGVR(lwsGVR); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		ownerLWS, isWorkerLWS, lwsErr := c.resolveMultiNodeOptedInLWSStatefulSet(ctx, sts)
		if lwsErr != nil {
			return true, lwsErr
		}
		isMultiLWS := ownerLWS != nil
		if isMultiLWS {
			mergedLabels = mergeStringMaps(ownerLWS.GetLabels(), mergedLabels)
			mergedAnns = mergeStringMaps(ownerLWS.GetAnnotations(), mergedAnns)
			if !gang.IsMultiNodeOptedIn(mergedAnns) {
				mergedAnns = mergeStringMaps(mergedAnns, map[string]string{gang.AnnMultiNode: "true"})
			}
		}
		startOrd := workload.StatefulSetStartOrdinal(sts)
		_, isNativeSingleLWS := workload.LWSMigrationNameForStatefulSetOrdinal(sts, startOrd)
		if isMultiLWS {
			isNativeSingleLWS = false
		}
		if (!isMultiLWS && !isNativeSingleLWS && !workload.IsStatefulSetAllowed(mergedLabels, mergedAnns)) || podSpecUsesHostNamespaces(&sts.Spec.Template.Spec) {
			return false, nil
		}
		stsPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Labels:          mergedLabels,
				Annotations:     mergedAnns,
				OwnerReferences: sts.OwnerReferences,
			},
			Spec: sts.Spec.Template.Spec,
		}
		if evReason, _ := c.detectSlurmOrPrivilegedBypassWithGang(&stsPodSynth, isMultiLWS); evReason != "" {
			return false, nil
		}
		replicas := int(ptr.Deref(sts.Spec.Replicas, 1))
		for i := 0; i < replicas; i++ {
			ord := startOrd + i
			candName := workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", sts.Name, ord))
			if isNativeSingleLWS {
				if lwsMig, ok := workload.LWSMigrationNameForStatefulSetOrdinal(sts, ord); ok {
					candName = lwsMig
				}
			}
			if candName == smName {
				return true, nil
			}
		}
		if isMultiLWS && !isWorkerLWS && replicas == 0 && (gang.IsLWSSuspended(ownerLWS) || c.hasActiveGangRecordForLWSLeaderSM(ctx, ns, ownerLWS.GetName(), ownerLWS.GetUID(), smName)) {
			return true, nil
		}
		return false, nil

	case workload.KindDeployment:
		if c.clientset == nil || wlName == "" {
			return false, nil
		}
		dep, err := c.clientset.AppsV1().Deployments(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if dep == nil || dep.DeletionTimestamp != nil {
			return false, nil
		}
		if dep.Labels[labelEnabled] != "true" && dep.Spec.Template.Labels[labelEnabled] != "true" {
			return false, nil
		}
		if eligible, _ := workload.IsEligibleHibernateDeployment(dep); !eligible || podSpecUsesHostNamespaces(&dep.Spec.Template.Spec) {
			return false, nil
		}
		mergedLabels := mergeStringMaps(dep.Labels, dep.Spec.Template.Labels)
		mergedAnns := mergeStringMaps(dep.Annotations, dep.Spec.Template.Annotations)
		depPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Labels:          mergedLabels,
				Annotations:     mergedAnns,
				OwnerReferences: dep.OwnerReferences,
			},
			Spec: dep.Spec.Template.Spec,
		}
		if evReason, _ := c.detectSlurmOrPrivilegedBypass(&depPodSynth); evReason != "" {
			return false, nil
		}
		if workload.DeploymentMigrationName(dep.Name) != smName {
			return false, nil
		}
		replicas := int(ptr.Deref(dep.Spec.Replicas, 1))
		if replicas == 1 {
			return true, nil
		}
		if replicas == 0 && c.shouldRetainHibernatedDeploymentWithObj(ctx, sm, dep, c.now()) {
			return true, nil
		}
		return false, nil

	case workload.KindTrainJob, workload.KindLeaderWorkerSet:
		if c.listersReady() {
			if st := c.optionalCRDStateForWorkloadKind(wlKind); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		return false, nil

	case workload.KindRayCluster, workload.KindRayJob:
		if c.listersReady() {
			if st := c.optionalCRDStateForWorkloadKind(wlKind); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		return c.isRayMigrationOwnerAlive(ctx, wlKind, ns, wlName, smName, sm)

	case workload.KindJobSet:
		if c.listersReady() {
			if st := c.optionalCRDStateForGVR(jobSetGVR); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		if c.dynClient == nil || wlName == "" {
			return false, nil
		}
		js, err := c.dynClient.Resource(jobSetGVR).Namespace(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if js == nil || js.GetDeletionTimestamp() != nil {
			return false, nil
		}
		if c.multiNodeConfigured() && c.listersReady() && hasOwnerRefKind(js.GetOwnerReferences(), workload.KindTrainJob) {
			if st := c.optionalCRDStateForGVR(trainJobGVR); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		ownerTJ, tjErr := c.owningTrainJobForJobSet(ctx, js)
		if tjErr != nil {
			return true, tjErr
		}
		var tjLabels, tjAnns map[string]string
		if ownerTJ != nil {
			tjLabels = ownerTJ.GetLabels()
			tjAnns = ownerTJ.GetAnnotations()
		}
		var optedMultiRJs map[string]bool
		if c.multiNodeConfigured() {
			optedMultiRJs = gang.JobSetOptedInReplicatedJobs(js, tjAnns)
		}
		if multi, _ := isMultiPodJobSet(js); multi && len(optedMultiRJs) == 0 {
			return false, nil
		}
		if c.multiNodeConfigured() {
			if conflict, _ := gang.JobSetHasIndependentTasksConflict(js, tjAnns); conflict {
				return false, nil
			}
		}
		baseLabels := mergeStringMaps(tjLabels, js.GetLabels())
		baseAnns := mergeStringMaps(tjAnns, js.GetAnnotations())
		topEnabled := js.GetLabels()[labelEnabled] == "true"
		if len(optedMultiRJs) > 0 {
			topEnabled = baseLabels[labelEnabled] == "true"
		}
		repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
		for _, rawRJ := range repJobs {
			rj, ok := rawRJ.(map[string]interface{})
			if !ok {
				continue
			}
			repName, _ := rj["name"].(string)
			podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
			podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
			if !topEnabled && podLabels[labelEnabled] != "true" {
				continue
			}
			if len(optedMultiRJs) > 0 && !optedMultiRJs[repName] {
				continue
			}
			if unstructuredPodSpecUsesHostNamespaces(rj, "template", "spec", "template", "spec") {
				continue
			}
			jsAnns := mergeStringMaps(baseAnns, podAnns)
			if len(optedMultiRJs) > 0 && !gang.IsMultiNodeOptedIn(jsAnns) {
				jsAnns = mergeStringMaps(jsAnns, map[string]string{gang.AnnMultiNode: "true"})
			}
			jsPodSynth := syntheticPodFromUnstructuredSpec(mergeStringMaps(baseLabels, podLabels), map[string]string{
				workload.LabelJobSetName:        wlName,
				workload.LabelReplicatedJobName: repName,
			}, rj, "template", "spec", "template", "spec")
			jsPodSynth.Annotations = jsAnns
			jsPodSynth.OwnerReferences = js.GetOwnerReferences()
			if evReason, _ := c.detectSlurmOrPrivilegedBypassWithGang(&jsPodSynth, len(optedMultiRJs) > 0); evReason != "" {
				continue
			}
			replicas64, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
			if !hasRep || replicas64 <= 0 {
				replicas64 = 1
			}
			completions64, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
			if !hasComp || completions64 <= 0 {
				completions64 = 1
			}
			for r := 0; r < int(replicas64); r++ {
				for comp := 0; comp < int(completions64); comp++ {
					if workload.ReplicaMigrationName(workload.KindJobSet, wlName, repName, r, comp) == smName {
						return true, nil
					}
				}
			}
		}
		return false, nil

	case workload.KindPyTorchJob:
		if c.listersReady() {
			if st := c.optionalCRDStateForGVR(pyTorchJobGVR); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
				return true, nil
			}
		}
		if c.dynClient == nil || wlName == "" {
			return false, nil
		}
		ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if ptj == nil || ptj.GetDeletionTimestamp() != nil {
			return false, nil
		}
		multiOptedPTJ := c.isMultiNodeOptedInPyTorchJob(ptj)
		if multi, _ := isMultiPodPyTorchJob(ptj); multi && !multiOptedPTJ {
			return false, nil
		}
		topEnabled := ptj.GetLabels()[labelEnabled] == "true"
		repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
		for rType, rawSpec := range repSpecs {
			specMap, ok := rawSpec.(map[string]interface{})
			if !ok {
				continue
			}
			podLabels, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "labels")
			podAnns, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "annotations")
			if !topEnabled && podLabels[labelEnabled] != "true" {
				continue
			}
			if unstructuredPodSpecUsesHostNamespaces(specMap, "template", "spec") {
				continue
			}
			ptjAnns := mergeStringMaps(ptj.GetAnnotations(), podAnns)
			if multiOptedPTJ && !gang.IsMultiNodeOptedIn(ptjAnns) {
				ptjAnns = mergeStringMaps(ptjAnns, map[string]string{gang.AnnMultiNode: "true"})
			}
			ptjPodSynth := syntheticPodFromUnstructuredSpec(mergeStringMaps(ptj.GetLabels(), podLabels), nil, specMap, "template", "spec")
			ptjPodSynth.Annotations = ptjAnns
			ptjPodSynth.OwnerReferences = ptj.GetOwnerReferences()
			if evReason, _ := c.detectSlurmOrPrivilegedBypassWithGang(&ptjPodSynth, multiOptedPTJ); evReason != "" {
				continue
			}
			replicas64, hasRep, _ := unstructured.NestedInt64(specMap, "replicas")
			if !hasRep {
				replicas64 = 1
			} else if replicas64 <= 0 {
				if multiOptedPTJ {
					continue
				}
				replicas64 = 1
			}
			rtLower := strings.ToLower(rType)
			for r := 0; r < int(replicas64); r++ {
				if workload.ReplicaMigrationName(workload.KindPyTorchJob, wlName, rtLower, r, 0) == smName {
					return true, nil
				}
			}
		}
		return false, nil

	case workload.KindPod:
		if c.clientset == nil {
			return false, nil
		}
		if wlName != "" {
			if p, err := c.clientset.CoreV1().Pods(ns).Get(ctx, wlName, metav1.GetOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return true, err
			} else if p != nil && p.DeletionTimestamp == nil &&
				p.Annotations[workload.AnnotationBypassed] != "true" &&
				p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
				if evReason, _ := c.detectSlurmOrPrivilegedBypass(p); evReason == "" {
					if t, ok := workload.ResolvePodTarget(p); ok && t.HibernautName == smName {
						return true, nil
					}
				}
			}
		}
		podList, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			LabelSelector: labelEnabled + "=true",
		})
		if err != nil {
			return true, err
		}
		for i := range podList.Items {
			p := &podList.Items[i]
			if p.DeletionTimestamp != nil ||
				p.Annotations[workload.AnnotationBypassed] == "true" ||
				p.Status.Phase == corev1.PodSucceeded ||
				p.Status.Phase == corev1.PodFailed {
				continue
			}
			if evReason, _ := c.detectSlurmOrPrivilegedBypass(p); evReason != "" {
				continue
			}
			if t, ok := workload.ResolvePodTarget(p); ok && t.WorkloadKind == workload.KindPod && t.HibernautName == smName {
				return true, nil
			}
		}
		if c.shouldRetainSuspendedKindPod(ctx, sm, c.now()) {
			return true, nil
		}
		return false, nil
	}
	return false, nil
}

func (c *Controller) reconcileHibernautsAndGC(ctx context.Context, activeMigrations map[string]bool) {
	if !c.informersReadyForGC() {
		c.log.Info("Skipping Hibernaut GC and orphan sweep until informer caches are synced")
		return
	}
	smItems, err := c.listHibernautsReadOnly(ctx)
	if err != nil {
		return
	}
	now := c.now()
	failedTTL := c.effectiveFailedSnapshotTTL()
	statusSnapFields := []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	}
	recordReferenced := func(sm *unstructured.Unstructured, into map[string]bool, intoBuckets map[string]bool) {
		if sm == nil {
			return
		}
		for _, field := range statusSnapFields {
			if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
				into[strings.TrimSpace(id)] = true
			}
		}
		for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
			if now.Before(rec.expiry) && rec.snapID != "" {
				into[rec.snapID] = true
			}
		}
		collectHibernautReferencedBuckets(sm, now, intoBuckets)
	}
	if c.missingDesiredPasses == nil {
		c.missingDesiredPasses = make(map[string]int)
	}
	if c.missingDesiredSince == nil {
		c.missingDesiredSince = make(map[string]time.Time)
	}
	seenCRs := make(map[string]bool, len(smItems))
	seenGCUIDs := make(map[string]bool, len(smItems))
	nsMigrationPods := make(map[string][]*corev1.Pod)
	referencedSnapshots := make(map[string]bool)
	referencedBuckets := make(map[string]bool)
	phaseCounts := make(map[string]int64)
	lastSnapshotAges := make(map[metrics.HibernautKey]float64)
	for _, sm := range smItems {
		if ctx.Err() != nil {
			return
		}
		if sm == nil {
			continue
		}
		ns := sm.GetNamespace()
		name := sm.GetName()
		migKey := ns + "/" + name
		uidKey := gcRetryKey(sm)
		seenCRs[migKey] = true
		if uidKey != "" {
			seenGCUIDs[uidKey] = true
		}
		c.recordFailedSnapshotProtection(sm, now)
		if activeMigrations[migKey] {
			delete(c.missingDesiredPasses, migKey)
			delete(c.missingDesiredSince, migKey)
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smCleanedUp, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			if smPhase != "Completed" || smCleanedUp {
				c.clearGCRetryBackoff(uidKey)
			}
		}
		explicitDelete := sm.GetDeletionTimestamp() != nil
		if explicitDelete && !slices.Contains(sm.GetFinalizers(), gcFinalizer) {
			recordReferenced(sm, referencedSnapshots, referencedBuckets)
			continue
		}
		deleting := explicitDelete || !activeMigrations[migKey]
		if !deleting {
			ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			if ph == "" {
				ph = "Pending"
			}
			phaseCounts[ph]++
			if ph != "Completed" && ph != "Failed" {
				if lastSnapID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastSnapID) != "" {
					if rawCreated, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); strings.TrimSpace(rawCreated) != "" {
						if ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawCreated)); err == nil {
							age := now.Sub(ts).Seconds()
							if age < 0 {
								age = 0
							}
							lastSnapshotAges[metrics.HibernautKey{Namespace: ns, Name: name}] = age
						}
					}
				}
			}
		}
		if deleting {
			if !explicitDelete && !activeMigrations[migKey] && c.listersReady() {
				specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
				if st := c.optionalCRDStateForWorkloadKind(specKind); st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
					delete(c.missingDesiredPasses, migKey)
					delete(c.missingDesiredSince, migKey)
					recordReferenced(sm, referencedSnapshots, referencedBuckets)
					continue
				}
				if specKind == workload.KindPod {
					if kwSt := c.kueueWorkloadCRDState(); kwSt == optionalCRDStateUnsynced || kwSt == optionalCRDStateForbidden {
						delete(c.missingDesiredPasses, migKey)
						delete(c.missingDesiredSince, migKey)
						recordReferenced(sm, referencedSnapshots, referencedBuckets)
						continue
					}
				}
			}
			// Expire stale snapshots on suspended/migrating/pending CRs before retention or
			// missing-desired orphan GC runs so a KindPod whose maxSnapshotAge has elapsed
			// always emits SnapshotExpired, clears WorkloadState, and deletes the expired
			// snapshot instead of falling straight into preserve-on-delete with stale state.
			if !explicitDelete && !activeMigrations[migKey] {
				smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
				smKueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
				smLastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
				smPrevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
				if (strings.TrimSpace(smLastSnap) != "" || strings.TrimSpace(smPrevSnap) != "") &&
					(smPhase == "Suspended" || smPhase == "Migrating" || smPhase == "Pending" || smKueueEvicted) {
					if done, _ := c.hibernautWorkloadCompleted(ctx, sm); !done {
						updatedSM, _, _, _, expErr := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, ns, nil, nil, false)
						if errors.Is(expErr, errHibernautUIDReplaced) || apierrors.IsNotFound(expErr) || (updatedSM != nil && hibernautUIDChanged(sm.GetUID(), updatedSM.GetUID())) {
							delete(c.missingDesiredPasses, migKey)
							delete(c.missingDesiredSince, migKey)
							recordReferenced(sm, referencedSnapshots, referencedBuckets)
							if updatedSM != nil {
								recordReferenced(updatedSM, referencedSnapshots, referencedBuckets)
							}
							if repSM := observedReplacementOr(expErr); repSM != nil {
								recordReferenced(repSM, referencedSnapshots, referencedBuckets)
							}
							continue
						}
						if updatedSM != nil {
							sm = updatedSM
						}
					}
				}
				updatedSM, abiReplaced := c.reconcileClusterWideABISkewGCChecked(ctx, sm, nil)
				if abiReplaced || (updatedSM != nil && hibernautUIDChanged(sm.GetUID(), updatedSM.GetUID())) {
					delete(c.missingDesiredPasses, migKey)
					delete(c.missingDesiredSince, migKey)
					recordReferenced(sm, referencedSnapshots, referencedBuckets)
					if updatedSM != nil {
						recordReferenced(updatedSM, referencedSnapshots, referencedBuckets)
					}
					continue
				}
				if updatedSM != nil {
					sm = updatedSM
				}
			}

			// Protect Kueue-evicted / suspended KindPod Hibernaut CRs (or those with an active
			// unfinished Kueue Workload) from the 60s standalone missing-desired orphan GC while
			// waiting for quota to recreate the Pod, up to effectiveOrphanGracePeriod.
			if !explicitDelete && !activeMigrations[migKey] && (c.shouldRetainSuspendedKindPod(ctx, sm, now) || c.shouldRetainHibernatedDeployment(ctx, sm, now)) {
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
				recordReferenced(sm, referencedSnapshots, referencedBuckets)
				continue
			}

			// Require at least 2 consecutive reconcile passes AND a 60s
			// wall-clock floor before garbage-collecting a non-DeletionTimestamp Hibernaut CR
			// solely because it was absent from desired.
			if !explicitDelete && !activeMigrations[migKey] {
				if _, seen := c.missingDesiredSince[migKey]; !seen {
					c.missingDesiredSince[migKey] = now
				}
				c.missingDesiredPasses[migKey]++
				if c.missingDesiredPasses[migKey] < 2 || now.Sub(c.missingDesiredSince[migKey]) < 60*time.Second {
					recordReferenced(sm, referencedSnapshots, referencedBuckets)
					continue
				}
			}

			// Respect per-UID exponential backoff after an owned-bucket GC error so a GCS
			// outage cannot hammer GCS every 2s or stall the single-goroutine reconcile loop.
			if c.shouldBackoffGCRetry(uidKey, now) {
				recordReferenced(sm, referencedSnapshots, referencedBuckets)
				continue
			}

			// Never delete snapshots or strip finalizers while an active Snapshotting
			// capture is within its captureDeadline + 30s window (even after criu dump kills PID 1
			// and transitions the evicted pod to PodFailed while tail chunks are still uploading)
			// or while any matching Pod is still terminating/running.
			ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(inProgSnap) != "" && ph != "Completed" && ph != "Failed" {
				if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 185*time.Second); !hasDL || now.Before(dl) {
					recordReferenced(sm, referencedSnapshots, referencedBuckets)
					continue
				}
			}
			// Orphans disowned for stuck-Pending recreation have no owner
			// reference, so deleting the parent never cascades to them; delete them here.
			c.sweepDisownedStuckPendingPodsInPass(ctx, ns, name, sm, nsMigrationPods)
			if c.hasTerminatingPodForMigration(ctx, ns, name) {
				recordReferenced(sm, referencedSnapshots, referencedBuckets)
				continue
			}

			// safety invariant: confirm via fresh live apiserver Get before any destructive GC
			// action so watch-cache lag never deletes an active Hibernaut CR or its GCS snapshots.
			liveSM, liveErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if liveErr != nil {
				if apierrors.IsNotFound(liveErr) {
					delete(c.missingDesiredPasses, migKey)
					delete(c.missingDesiredSince, migKey)
					c.clearGCRetryBackoff(uidKey)
					c.pruneRateLimitedWarningsForHibernaut(ns, name)
					continue
				}
				recordReferenced(sm, referencedSnapshots, referencedBuckets)
				continue
			}
			if sm.GetUID() != "" && liveSM.GetUID() != "" && liveSM.GetUID() != sm.GetUID() {
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
				c.clearGCRetryBackoff(uidKey)
				recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
				continue
			}
			liveUIDKey := gcRetryKey(liveSM)
			if liveUIDKey != "" {
				seenGCUIDs[liveUIDKey] = true
			}
			c.recordFailedSnapshotProtection(liveSM, now)
			liveExplicitDelete := liveSM.GetDeletionTimestamp() != nil
			if liveExplicitDelete && !slices.Contains(liveSM.GetFinalizers(), gcFinalizer) {
				recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
				continue
			}
			livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(liveInProg) != "" && livePhase != "Completed" && livePhase != "Failed" {
				if dl, hasDL := effectiveCaptureWatchdogDeadline(liveSM, 185*time.Second); !hasDL || now.Before(dl) {
					recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
					continue
				}
			}
			if !liveExplicitDelete {
				if stillDesired, dErr := c.isMigrationDesiredLiveInAPIServer(ctx, liveSM); stillDesired {
					if dErr == nil {
						delete(c.missingDesiredPasses, migKey)
						delete(c.missingDesiredSince, migKey)
						c.clearGCRetryBackoff(liveUIDKey)
					}
					recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
					continue
				}
			}
			if c.hasTerminatingPodForMigrationLive(ctx, ns, name) {
				recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
				continue
			}

			logicalKey, validKey := validatedCRLogicalKey(liveSM, migKey)
			forcePurge := liveSM.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || liveSM.GetLabels()[workload.AnnotationPurgeOnDelete] == "true"
			preserve, completedReason := c.shouldPreserveSnapshotsOnDelete(ctx, liveSM)
			protectFailed := !forcePurge && completedReason == "" && isWithinFailedSnapshotTTL(liveSM, failedTTL, now)
			if completedReason != "" {
				// Preservation for MultiKueue continuation, failed-snapshot
				// TTL retention, and completed-workload GC are mutually exclusive. A completed run's
				// snapshots and WorkloadState are always garbage-collected across retries so a later
				// hydration can never warm-restore a completed run or chase a deleted snapshot.
				protectFailed = false
				c.clearFailedSnapshotProtectionForHibernaut(liveSM)
				c.log.Info("Garbage-collecting committed GCS snapshot and WorkloadState of a completed workload instead of preserving them for MultiKueue continuation",
					"hibernaut", name,
					"namespace", ns,
					"logicalKey", logicalKey,
					"reason", completedReason,
				)
				// Persist the completion before anything is deleted: a GC pass retried after a
				// failure or a controller restart, when the in-memory and informer
				// completion signals may be gone, must never flip to preservation and rewrite a
				// WorkloadState that references the snapshots deleted below.
				if livePhase != "Completed" {
					updated, uErr := c.updateCompletedHibernautStatus(ctx, liveSM, map[string]interface{}{
						"phase":              "Completed",
						"message":            fmt.Sprintf("Workload completed (%s); garbage-collecting its snapshots and WorkloadState", completedReason),
						"lastTransitionTime": now.UTC().Format(time.RFC3339),
					})
					if uErr != nil || updated == nil {
						if uErr != nil {
							c.log.Error(uErr, "Failed to persist completion before Hibernaut GC; retrying on the next reconcile",
								"hibernaut", name, "namespace", ns)
						}
						recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
						continue
					}
					liveSM = updated
				}
			}
			if gcs := c.currentGCSClient(); gcs != nil {
				if preserve {
					lastSnap, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
					inProgBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotBucket")
					prevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
					restoreTargetSnap, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
					referencedSnapshots[strings.TrimSpace(lastSnap)] = true
					if validKey {
						curPhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
						// Normalize preserved WorkloadState.Phase (for example when deleted while in
						// "Resumed") to "Migrating" via phaseOverride so GCS orphan GC applies the
						// 7-day preserved-state retention while slot reconstruction still evaluates
						// liveSM's original status.phase.
						phaseOverride := ""
						if !strings.EqualFold(strings.TrimSpace(curPhase), "Suspended") && !strings.EqualFold(strings.TrimSpace(curPhase), "Migrating") {
							phaseOverride = "Migrating"
						}
						syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, liveSM, logicalKey, workloadStateSyncOptions{
							phaseOverride: phaseOverride,
						})
						if syncRes.notFound || syncRes.logicalKeyMismatch || (syncRes.liveSM != nil && hibernautUIDChanged(liveSM.GetUID(), syncRes.liveSM.GetUID())) {
							delete(c.missingDesiredPasses, migKey)
							delete(c.missingDesiredSince, migKey)
							c.clearGCRetryBackoff(liveUIDKey)
							recordReferenced(sm, referencedSnapshots, referencedBuckets)
							recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
							if syncRes.liveSM != nil {
								recordReferenced(syncRes.liveSM, referencedSnapshots, referencedBuckets)
							}
							continue
						}
						if syncErr != nil {
							persistedFirst := parsePersistedGCFirstFailedAt(liveSM)
							expired, retryAge, nextDelay := c.recordGCFailureWithSeed(liveUIDKey, now, true, persistedFirst)
							if !expired {
								seedAt := persistedFirst
								if seedAt.IsZero() {
									seedAt = now
								}
								liveSM = c.persistGCFirstFailedAtStatus(ctx, liveSM, seedAt)
								if c.allowRateLimitedWarning("hibernaut-gc-preserve-retry:"+migKey, time.Minute) {
									c.log.Error(syncErr, "Keeping the Hibernaut GC finalizer because preserving WorkloadState failed; retrying with exponential backoff",
										"hibernaut", name,
										"namespace", ns,
										"logicalKey", logicalKey,
										"retryAge", retryAge.Round(time.Second).String(),
										"nextDelay", nextDelay.Round(time.Second).String(),
									)
								}
								recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
								continue
							}
							incMsg := fmt.Sprintf("Releasing %s finalizer on Hibernaut %s/%s after %s (>= %s max retry age) of WorkloadState preservation sync errors (%v)",
								gcFinalizer, ns, name, retryAge.Round(time.Second), c.effectiveGCMaxRetryAge().Round(time.Second), syncErr)
							c.log.Error(syncErr, incMsg, "hibernaut", name, "namespace", ns, "logicalKey", logicalKey)
							if c.canEmitEvents() {
								c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, incMsg,
									events.RefFromUnstructured(liveSM, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
									c.controllerEventObjectRef(),
								)
							}
						} else {
							c.clearGCRetryBackoff(liveUIDKey)
							if !syncRes.skipped && !syncRes.epochSuperseded {
								c.clearWorkloadStateSyncRetry(migKey)
							}
						}
					} else {
						c.clearGCRetryBackoff(liveUIDKey)
						rawKey, _, _ := unstructured.NestedString(liveSM.Object, "spec", "logicalKey")
						c.log.Info("Refusing to sync WorkloadState for cross-namespace or invalid logicalKey during GC preservation",
							"hibernaut", name,
							"namespace", ns,
							"logicalKey", rawKey,
						)
					}
					for _, extraField := range []string{"inProgressSnapshotID", "previousSnapshotID"} {
						extraID, _, _ := unstructured.NestedString(liveSM.Object, "status", extraField)
						extraID = strings.TrimSpace(extraID)
						if extraID == "" || extraID == lastSnap {
							continue
						}
						if extraField == "previousSnapshotID" && (protectFailed || strings.TrimSpace(restoreTargetSnap) == extraID || isSnapshotActivelyRestoring(liveSM, extraID, now)) {
							referencedSnapshots[extraID] = true
							continue
						}
						c.enqueueAsyncSnapshotDelete(ctx, ns, extraID, inProgBkt, prevBkt)
					}
					if validKey {
						c.log.Info("Preserved committed GCS snapshot and WorkloadState across cluster eviction for MultiKueue continuation",
							"hibernaut", name,
							"namespace", ns,
							"logicalKey", logicalKey,
							"snapshotID", lastSnap,
						)
					}
				} else if protectFailed {
					c.clearGCRetryBackoff(liveUIDKey)
					recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
					c.log.Info("Retaining snapshots under failed-snapshot post-mortem TTL protection",
						"hibernaut", name,
						"namespace", ns,
						"ttlHours", failedTTL.Hours(),
					)
				} else if _, _, gcErr := c.garbageCollectHibernautStorage(ctx, gcs, liveSM, logicalKey, validKey); gcErr != nil {
					persistedFirst := parsePersistedGCFirstFailedAt(liveSM)
					expired, retryAge, nextDelay := c.recordGCFailureWithSeed(liveUIDKey, now, true, persistedFirst)
					if !expired {
						seedAt := persistedFirst
						if seedAt.IsZero() {
							seedAt = now
						}
						liveSM = c.persistGCFirstFailedAtStatus(ctx, liveSM, seedAt)
						// Keep the GC finalizer and back off exponentially up to
						// HIBERNAUT_GC_MAX_RETRY_AGE; never leave a WorkloadState behind that
						// references deleted snapshots during transient owned-bucket outages.
						if c.allowRateLimitedWarning("hibernaut-gc-retry:"+migKey, time.Minute) {
							c.log.Error(gcErr, "Keeping the Hibernaut GC finalizer because garbage-collecting its GCS WorkloadState or snapshots failed; retrying with exponential backoff",
								"hibernaut", name,
								"namespace", ns,
								"logicalKey", logicalKey,
								"retryAge", retryAge.Round(time.Second).String(),
								"nextDelay", nextDelay.Round(time.Second).String(),
							)
						}
						recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
						continue
					}
					pathsDesc := c.describeHibernautGCSPaths(gcs, liveSM, logicalKey, validKey)
					incMsg := fmt.Sprintf("Releasing %s finalizer on Hibernaut %s/%s after %s (>= %s max retry age) of owned-bucket %s cleanup errors (%v); manual cleanup or orphan sweep required for [%s]",
						gcFinalizer, ns, name, retryAge.Round(time.Second), c.effectiveGCMaxRetryAge().Round(time.Second), storageLabelForClient(gcs), gcErr, pathsDesc)
					c.log.Error(gcErr, incMsg, "hibernaut", name, "namespace", ns, "logicalKey", logicalKey, "paths", pathsDesc)
					if c.canEmitEvents() {
						c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonGCSCleanupIncomplete, incMsg,
							events.RefFromUnstructured(liveSM, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
							c.controllerEventObjectRef(),
						)
					}
				} else {
					c.clearGCRetryBackoff(liveUIDKey)
				}
			}
			finals := liveSM.GetFinalizers()
			if slices.Contains(finals, gcFinalizer) {
				var updatedFinals []string
				for _, f := range finals {
					if f != gcFinalizer {
						updatedFinals = append(updatedFinals, f)
					}
				}
				smCopy := liveSM.DeepCopy()
				smCopy.SetFinalizers(updatedFinals)
				if _, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr != nil {
					if !apierrors.IsNotFound(uErr) {
						c.log.Error(uErr, "Failed to remove GC finalizer from Hibernaut; retrying on next reconcile without deleting CR",
							"hibernaut", name, "namespace", ns)
						recordReferenced(liveSM, referencedSnapshots, referencedBuckets)
					} else {
						c.pruneRateLimitedWarningsForHibernaut(ns, name)
					}
					continue
				}
				c.pruneRateLimitedWarningsForHibernaut(ns, name)
			}
			if !liveExplicitDelete && !activeMigrations[migKey] {
				delOpts := metav1.DeleteOptions{}
				if smUID := liveSM.GetUID(); smUID != "" {
					delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
				}
				_ = c.dynClient.Resource(hibernautGVR).Namespace(ns).Delete(ctx, name, delOpts)
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
			}
			continue
		}

		recordReferenced(sm, referencedSnapshots, referencedBuckets)
	}
	for k := range c.missingDesiredPasses {
		if !seenCRs[k] {
			delete(c.missingDesiredPasses, k)
			delete(c.missingDesiredSince, k)
		}
	}
	c.pruneGCRetryBackoff(seenGCUIDs)
	c.prunePendingRecreateBackoff(seenCRs)
	metrics.Default().SetActiveMigrationsByPhase(phaseCounts)
	if ctx.Err() == nil {
		metrics.Default().ReplaceLastSnapshotAges(lastSnapshotAges)
	}

	if gcs := c.currentGCSClient(); gcs != nil {
		// Publish an immutable reference snapshot for the decoupled leader-only orphanSweeper
		// goroutine. Protect every non-terminal Pod's hibernaut.gke.io/restore-from snapshot ID
		// (stripping pending:) and referenced bucket annotations, failing closed (not publishing
		// a new snapshot) if Pod listing fails.
		refsComplete := true
		for i := range c.lastManagedPods {
			p := &c.lastManagedPods[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
				continue
			}
			rf := normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom])
			if rf != "" {
				referencedSnapshots[rf] = true
				if strings.TrimSpace(p.Annotations["hibernaut.gke.io/restored"]) != "true" {
					if sb := strings.TrimSpace(p.Annotations[annSnapshotBucket]); sb != "" {
						referencedBuckets[sb] = true
					}
				}
			}
		}
		if liveRefs, liveBuckets, rErr := c.collectAllLivePodRestoreRefsAndBuckets(ctx); rErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "pod-list", fmt.Sprintf("Skipping orphan snapshot reference publication due to Pod list error while collecting live restore-from references: %v", rErr), rErr)
			refsComplete = false
		} else {
			for snapID := range liveRefs {
				referencedSnapshots[snapID] = true
			}
			for bkt := range liveBuckets {
				referencedBuckets[bkt] = true
			}
		}
		if refsComplete {
			passDur := c.now().Sub(now)
			if passDur < 0 {
				passDur = 0
			}
			c.publishOrphanRefSnapshotWithDuration(referencedSnapshots, referencedBuckets, now, passDur)
		}
	}
}

func (c *Controller) collectAllLivePodRestoreRefs(ctx context.Context) (map[string]bool, error) {
	refs, _, err := c.collectAllLivePodRestoreRefsAndBuckets(ctx)
	return refs, err
}

func (c *Controller) collectAllLivePodRestoreRefsAndBuckets(ctx context.Context) (map[string]bool, map[string]bool, error) {
	refs := make(map[string]bool)
	buckets := make(map[string]bool)
	if c == nil {
		return refs, buckets, nil
	}
	collectPod := func(p *corev1.Pod) {
		// Disowned Pods are excluded from orphan reference pinning (matching v0.2.0 parity)
		// so stuck terminating disowned Pods cannot hold snapshots alive indefinitely.
		if p == nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
			return
		}
		rf := normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom])
		if rf != "" {
			refs[rf] = true
			if strings.TrimSpace(p.Annotations["hibernaut.gke.io/restored"]) != "true" {
				if sb := strings.TrimSpace(p.Annotations[annSnapshotBucket]); sb != "" {
					buckets[sb] = true
				}
			}
		}
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		disLister := c.disownedPodLister
		disSynced := c.disownedPodInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			ptrs, err := lister.List(labels.Everything())
			if err != nil {
				return nil, nil, err
			}
			for _, p := range ptrs {
				collectPod(p)
			}
			if disLister != nil && disSynced != nil && disSynced() {
				disPtrs, dErr := disLister.List(labels.Everything())
				if dErr != nil {
					return nil, nil, dErr
				}
				for _, p := range disPtrs {
					collectPod(p)
				}
			}
			return refs, buckets, nil
		}
	}
	if c.clientset == nil {
		return refs, buckets, nil
	}
	list, err := c.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, nil, err
	}
	for i := range list.Items {
		collectPod(&list.Items[i])
	}
	return refs, buckets, nil
}

func (c *Controller) isSnapshotReferencedLiveInAPIServer(ctx context.Context, ns, snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if c == nil || snapID == "" {
		return false
	}
	ns = strings.TrimSpace(ns)
	now := c.now()
	if c.isSnapshotReferencedInInformers(ns, snapID, now) {
		return true
	}
	if c.dynClient != nil {
		smList, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return true
		}
		for i := range smList.Items {
			if hibernautObjectReferencesSnapshot(&smList.Items[i], snapID, now) {
				return true
			}
		}
	}
	if c.clientset != nil {
		podList, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			LabelSelector: labelEnabled + "=true",
		})
		if err != nil {
			return true
		}
		for i := range podList.Items {
			p := &podList.Items[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
				continue
			}
			if normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom]) == snapID {
				return true
			}
		}
	}
	return false
}
