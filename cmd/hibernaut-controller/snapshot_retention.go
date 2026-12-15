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
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func parseMaxFallbackSnapshotsValue(raw string) (int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	v, err := strconv.Atoi(raw)
	if err != nil || (v != 0 && v != 1) {
		return 0, false
	}
	return v, true
}

func parseDefaultMaxFallbackSnapshotsEnv() (int, bool) {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_DEFAULT_MAX_FALLBACK_SNAPSHOTS"))
	if raw == "" {
		return defaultMaxFallbackSnapshots, true
	}
	if v, ok := parseMaxFallbackSnapshotsValue(raw); ok {
		return v, true
	}
	return defaultMaxFallbackSnapshots, true
}

// minMaxSnapshotAge is the documented floor for controller.maxSnapshotAge and the
// hibernaut.gke.io/max-snapshot-age annotation.
const minMaxSnapshotAge = time.Minute

// parseMaxSnapshotAgeValue parses a maxSnapshotAge setting. It reports ok=false for an
// empty or invalid value (including positive durations below minMaxSnapshotAge) so the
// caller falls through to the next precedence level, and (0, true) for an explicit
// disable: "off", "disabled", "none", or any zero duration such as "0", "0s", or "0m".
func parseMaxSnapshotAgeValue(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if strings.EqualFold(raw, "off") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "none") {
		return 0, true
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, false
	}
	if d == 0 {
		return 0, true
	}
	if d < minMaxSnapshotAge {
		return 0, false
	}
	return d, true
}

func parseDefaultMaxSnapshotAgeEnv() time.Duration {
	if d, ok := parseMaxSnapshotAgeValue(os.Getenv("HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE")); ok {
		return d
	}
	return 0
}

func parseSuspendedPodRetentionEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_SUSPENDED_POD_RETENTION_SECONDS"))
	if raw == "" {
		return defaultSuspendedPodRetention
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	return defaultSuspendedPodRetention
}

// isSnapshotExpiredByAge reports whether a snapshot created at createdAt is strictly
// older than maxAge at wall-clock time now.
func isSnapshotExpiredByAge(createdAt time.Time, maxAge time.Duration, now time.Time) bool {
	if maxAge <= 0 || createdAt.IsZero() {
		return false
	}
	return now.Sub(createdAt) > maxAge
}

func (c *Controller) effectiveMaxFallbackSnapshots(sm *unstructured.Unstructured, dm desiredMigration) int {
	if dm.Annotations != nil {
		if v, ok := parseMaxFallbackSnapshotsValue(dm.Annotations[workload.AnnotationMaxFallbackSnapshots]); ok {
			return v
		}
	}
	if sm != nil && sm.GetAnnotations() != nil {
		if v, ok := parseMaxFallbackSnapshotsValue(sm.GetAnnotations()[workload.AnnotationMaxFallbackSnapshots]); ok {
			return v
		}
	}
	if c != nil && c.defaultMaxFallbackSnapshotsSet {
		return c.defaultMaxFallbackSnapshots
	}
	return defaultMaxFallbackSnapshots
}

func (c *Controller) effectiveMaxSnapshotAge(sm *unstructured.Unstructured, podAnns, dmAnns map[string]string) time.Duration {
	if podAnns != nil {
		if d, ok := parseMaxSnapshotAgeValue(podAnns[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if dmAnns != nil {
		if d, ok := parseMaxSnapshotAgeValue(dmAnns[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if sm != nil && sm.GetAnnotations() != nil {
		if d, ok := parseMaxSnapshotAgeValue(sm.GetAnnotations()[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if c != nil && c.defaultMaxSnapshotAge > 0 {
		return c.defaultMaxSnapshotAge
	}
	return 0
}

func (c *Controller) effectiveOrphanGracePeriod(sm *unstructured.Unstructured) time.Duration {
	grace := defaultSuspendedPodRetention
	if c != nil && c.suspendedPodRetention > 0 {
		grace = c.suspendedPodRetention
	}
	explicitOrphanGrace := false
	if sm != nil && sm.GetAnnotations() != nil {
		if raw := strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationOrphanGracePeriod]); raw != "" {
			if d, err := time.ParseDuration(raw); err == nil && d > 0 {
				grace = d
				explicitOrphanGrace = true
			}
		}
	}
	fb := ""
	if sm != nil {
		fb, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
		if strings.TrimSpace(fb) == "" && sm.GetAnnotations() != nil {
			fb = sm.GetAnnotations()[workload.AnnotationFallbackPolicy]
		}
	}
	if !explicitOrphanGrace && workload.NormalizeFallbackPolicy(fb) != workload.FallbackFail {
		if maxAge := c.effectiveMaxSnapshotAge(sm, nil, nil); maxAge > 0 && maxAge < grace {
			grace = maxAge
		}
	}
	return grace
}

func (c *Controller) resolveSnapshotCreatedAt(
	ctx context.Context,
	ns string,
	sm *unstructured.Unstructured,
	snapID, snapBucket, containerName string,
	isPrevious bool,
) time.Time {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return time.Time{}
	}
	if sm != nil {
		field := "lastSnapshotCreatedAt"
		if isPrevious {
			field = "previousSnapshotCreatedAt"
		}
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(raw) != "" {
			if ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw)); err == nil {
				return ts.UTC()
			}
		}
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return time.Time{}
	}
	var extraBuckets []string
	if b := strings.TrimSpace(snapBucket); b != "" && c.isAllowedBucket(b) {
		extraBuckets = append(extraBuckets, b)
	}
	buckets := c.candidateBuckets(extraBuckets...)
	if len(buckets) == 0 {
		return time.Time{}
	}
	cands := make([]string, 0, 5)
	if cn := strings.TrimSpace(containerName); cn != "" {
		cands = append(cands, cn)
	}
	for _, fallback := range []string{"trainer", "pytorch", "worker", "main"} {
		found := false
		for _, existing := range cands {
			if existing == fallback {
				found = true
				break
			}
		}
		if !found {
			cands = append(cands, fallback)
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	trimmedNS := strings.TrimSpace(ns)
	for _, bkt := range buckets {
		if !c.isAllowedBucket(bkt) {
			continue
		}
		client := gcs.WithBucket(bkt).WithNamespace(trimmedNS)
		for _, cand := range cands {
			if idx, err := client.VerifySnapshotCommitted(probeCtx, snapID, cand); err == nil && idx != nil && !idx.CreatedAt.IsZero() {
				return idx.CreatedAt.UTC()
			}
			objName := client.SnapshotIndexObjectName(snapID, cand)
			if meta, err := client.GetObjectMetadata(probeCtx, objName); err == nil && meta != nil && !meta.TimeCreated.IsZero() {
				return meta.TimeCreated.UTC()
			}
		}
	}
	return time.Time{}
}

// podHasEvictionSignal reports whether pod is already being evicted or preempted before
// its DeletionTimestamp is set: a DisruptionTarget or Kueue TerminationTarget condition is
// True, or the pod carries the hibernaut.gke.io/evicted=true annotation that the agent's
// eviction checks also honor.
func podHasEvictionSignal(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations["hibernaut.gke.io/evicted"]), "true") {
		return true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if cond.Type == corev1.DisruptionTarget || cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func (c *Controller) pruneFallbackSnapshotIfZeroOnResume(
	ctx context.Context,
	sm *unstructured.Unstructured,
	dm desiredMigration,
) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || c.clientset == nil || c.currentGCSClient() == nil || sm == nil {
		return sm
	}
	if c.effectiveMaxFallbackSnapshots(sm, dm) != 0 {
		return sm
	}
	ns := sm.GetNamespace()
	name := sm.GetName()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	lastSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	previousSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	inProgressSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	restoreTargetSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	lastSnapshotID = strings.TrimSpace(lastSnapshotID)
	activePod = strings.TrimSpace(activePod)
	activePodUID = strings.TrimSpace(activePodUID)
	now := c.now()

	if phase != "Resumed" ||
		lastSnapshotID == "" ||
		strings.TrimSpace(inProgressSnapshotID) != "" ||
		activePod == "" ||
		strings.TrimSpace(restoreTargetSnapshotID) == lastSnapshotID ||
		isSnapshotActivelyRestoring(sm, lastSnapshotID, now) ||
		isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
		return sm
	}

	// Confirm the restored Pod is genuinely live, Running, Ready, non-terminating,
	// without an active DisruptionTarget/TerminationTarget/evicted signal, and
	// scheduled on a healthy (non-preempting) node via fresh apiserver Get.
	livePod, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{})
	if pErr != nil || livePod == nil || livePod.DeletionTimestamp != nil || livePod.Status.Phase != corev1.PodRunning || podHasEvictionSignal(livePod) || isPodDisowned(livePod) {
		return sm
	}
	if strings.TrimSpace(livePod.Annotations[annRestoreFrom]) != "" && livePod.Annotations["hibernaut.gke.io/restored"] != "true" {
		return sm
	}
	if activePodUID != "" && livePod.UID != "" && string(livePod.UID) != activePodUID {
		return sm
	}
	if len(livePod.Status.ContainerStatuses) == 0 ||
		(len(livePod.Spec.Containers) > 0 && len(livePod.Status.ContainerStatuses) < len(livePod.Spec.Containers)) {
		return sm
	}
	for i := range livePod.Status.ContainerStatuses {
		if !livePod.Status.ContainerStatuses[i].Ready {
			return sm
		}
	}
	nodeName := strings.TrimSpace(livePod.Spec.NodeName)
	if nodeName == "" {
		return sm
	}
	// Fail closed on any Nodes().Get error, cordoned/draining node (Unschedulable),
	// or confirmed preemption/shutdown signal before deleting the last snapshot.
	liveNode, nErr := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if nErr != nil || liveNode == nil || liveNode.DeletionTimestamp != nil || liveNode.Spec.Unschedulable || c.isNodeDeletedOrConfirmedPreempted(ctx, nodeName) {
		return sm
	}

	// Perform a fresh live Get on Hibernaut to close watch-cache races before clearing.
	liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if lErr != nil || liveSM == nil {
		return sm
	}
	livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
	liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
	liveSnapBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "snapshotBucket")
	livePrev, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
	livePrevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
	liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
	liveActivePod, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePod")
	liveActivePodUID, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePodUID")
	liveRT, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
	liveLast = strings.TrimSpace(liveLast)
	livePrev = strings.TrimSpace(livePrev)
	liveActivePodUID = strings.TrimSpace(liveActivePodUID)

	if livePhase != "Resumed" ||
		liveLast != lastSnapshotID ||
		strings.TrimSpace(liveInProg) != "" ||
		strings.TrimSpace(liveActivePod) != activePod ||
		(liveActivePodUID != "" && livePod.UID != "" && liveActivePodUID != string(livePod.UID)) ||
		strings.TrimSpace(liveRT) == liveLast ||
		isSnapshotActivelyRestoring(liveSM, liveLast, now) ||
		isWithinFailedSnapshotTTL(liveSM, c.effectiveFailedSnapshotTTL(), now) {
		return liveSM
	}

	smCopy := liveSM.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
	deleteCount := int64(1)
	if livePrev != "" && livePrev != liveLast {
		deleteCount++
	}
	curMsg, _, _ := unstructured.NestedString(smCopy.Object, "status", "message")
	pruneTag := fmt.Sprintf("[GC: pruned restored fallback snapshot %s (maxFallbackSnapshots=0)]", liveLast)
	if !strings.Contains(curMsg, pruneTag) {
		if curMsg != "" {
			curMsg += " "
		}
		curMsg += pruneTag
	}
	status["lastSnapshotID"] = ""
	status["snapshotBucket"] = ""
	status["lastSnapshotCreatedAt"] = ""
	status["previousSnapshotID"] = ""
	status["previousSnapshotBucket"] = ""
	status["previousSnapshotCreatedAt"] = ""
	status["gcDeletedSnapshots"] = prevDeleted + deleteCount
	if liveActivePodUID == "" && livePod.UID != "" {
		status["activePodUID"] = string(livePod.UID)
	}
	status["message"] = curMsg
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")

	updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
	if uErr != nil {
		return liveSM
	}
	if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, nodeName, liveLast, livePrev); refreshed != nil {
		updated = refreshed
	}
	c.syncWorkloadStateToGCSAllowEmpty(ctx, updated, dm.LogicalKey, true, liveLast, livePrev)
	c.enqueueAsyncSnapshotDelete(ctx, ns, liveLast, cmp.Or(strings.TrimSpace(liveSnapBkt), strings.TrimSpace(snapshotBucket)))
	if livePrev != "" && livePrev != liveLast {
		c.enqueueAsyncSnapshotDelete(ctx, ns, livePrev, cmp.Or(strings.TrimSpace(livePrevBkt), strings.TrimSpace(previousSnapshotBucket)))
	}
	c.log.Info("Pruned fallback snapshot after healthy Resumed verification (maxFallbackSnapshots=0)",
		"hibernaut", name,
		"namespace", ns,
		"deletedSnapshotID", liveLast,
		"activePod", activePod,
		"node", nodeName,
	)
	return updated
}

// formatExpiredSnapshotAnnotation returns a deduplicated comma-separated list of
// non-empty expired snapshot IDs for annExpiredSnapshotID (preserving the single-ID
// format when only one snapshot expired).
func formatExpiredSnapshotAnnotation(ids ...string) string {
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		dup := false
		for _, existing := range out {
			if existing == id {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, id)
		}
	}
	return strings.Join(out, ",")
}

// expireStaleSnapshotsIfNeeded checks candidate restore snapshots on sm against
// maxSnapshotAge. When all usable candidate snapshots are expired, it emits SnapshotExpired,
// clears status + WorkloadState, enqueues async storage GC, and enforces fallback-policy
// (ColdRestart vs Fail). When lastSnapshotID is fresh but previousSnapshotID is expired,
// it prunes the expired previousSnapshotID (or enforces fallback-policy if
// restoreTargetSnapshotID explicitly targeted the expired previousSnapshotID).
func (c *Controller) expireStaleSnapshotsIfNeeded(
	ctx context.Context,
	sm *unstructured.Unstructured,
	ns string,
	pod *corev1.Pod,
	dm *desiredMigration,
	isDryRun bool,
) (*unstructured.Unstructured, bool, bool, string) {
	if c == nil || sm == nil {
		return sm, false, false, ""
	}
	var podAnns, dmAnns map[string]string
	if pod != nil {
		podAnns = pod.Annotations
	}
	if dm != nil {
		dmAnns = dm.Annotations
	}
	maxAge := c.effectiveMaxSnapshotAge(sm, podAnns, dmAnns)
	if maxAge <= 0 {
		return sm, false, false, ""
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if phase == "Snapshotting" || phase == "Restoring" || phase == "Completed" || phase == "Failed" || strings.TrimSpace(inProg) != "" {
		return sm, false, false, ""
	}
	if pod != nil && pod.Status.Phase == corev1.PodRunning &&
		(strings.TrimSpace(pod.Annotations[annRestoreFrom]) == "" ||
			phase == "Resumed" || phase == "Running" || strings.HasPrefix(phase, "Running ")) {
		return sm, false, false, ""
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	restoreTargetSnap, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	lastSnap = strings.TrimSpace(lastSnap)
	prevSnap = strings.TrimSpace(prevSnap)
	restoreTargetSnap = strings.TrimSpace(restoreTargetSnap)
	if lastSnap == "" && prevSnap == "" {
		return sm, false, false, ""
	}

	now := c.now()
	if (lastSnap != "" && isSnapshotActivelyRestoring(sm, lastSnap, now)) ||
		(prevSnap != "" && isSnapshotActivelyRestoring(sm, prevSnap, now)) {
		return sm, false, false, ""
	}
	// Writes go through the webhook client on the Pod admission path (pod set without dm).
	dynClient := c.dynClient
	if dynClient == nil || (pod != nil && dm == nil) {
		dynClient = c.webhookDynamicClient()
	}

	lastExpired := lastSnap == ""
	var lastCreatedAt time.Time
	if lastSnap != "" {
		lastCreatedAt = c.resolveSnapshotCreatedAt(ctx, ns, sm, lastSnap, snapBucket, containerName, false)
		lastExpired = isSnapshotExpiredByAge(lastCreatedAt, maxAge, now)
	}
	prevExpired := prevSnap == "" || prevSnap == lastSnap
	var prevCreatedAt time.Time
	if !prevExpired {
		prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, ns, sm, prevSnap, prevBucket, containerName, true)
		prevExpired = isSnapshotExpiredByAge(prevCreatedAt, maxAge, now)
	}

	if !lastExpired {
		if prevSnap == "" || prevSnap == lastSnap || !prevExpired {
			return sm, false, false, ""
		}
		// lastSnapshotID is still fresh, but previousSnapshotID has exceeded maxSnapshotAge.
		prevAge := now.Sub(prevCreatedAt).Round(time.Second)
		if restoreTargetSnap == prevSnap {
			// Restore already fell back from lastSnapshotID to previousSnapshotID, which is now
			// expired; do not silently retry the previously rejected lastSnapshotID.
			effectiveFB := ""
			if podAnns != nil && strings.TrimSpace(podAnns[workload.AnnotationFallbackPolicy]) != "" {
				effectiveFB = strings.TrimSpace(podAnns[workload.AnnotationFallbackPolicy])
			} else if dm != nil && strings.TrimSpace(dm.FallbackPolicy) != "" {
				effectiveFB = strings.TrimSpace(dm.FallbackPolicy)
			} else {
				effectiveFB, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
			}
			effectiveFB = workload.NormalizeFallbackPolicy(effectiveFB)
			isFailClosed := effectiveFB == workload.FallbackFail
			msg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnap, prevAge, maxAge)
			denyMsg := fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart", ns, sm.GetName(), msg)
			if !isDryRun {
				if c.canEmitEvents() {
					var refs []events.ObjectRef
					refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
					if pod != nil && pod.Name != "" {
						refs = append(refs, events.RefFromPod(pod))
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, msg, refs...)
				}
				statusUpdated := dynClient == nil
				if dynClient != nil {
					if !isFailClosed {
						annCopy := sm.DeepCopy()
						anns := annCopy.GetAnnotations()
						if anns == nil {
							anns = make(map[string]string, 1)
						}
						if anns[annExpiredSnapshotID] != prevSnap {
							anns[annExpiredSnapshotID] = prevSnap
							annCopy.SetAnnotations(anns)
							if annUpdated, aErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, annCopy, metav1.UpdateOptions{}); aErr == nil && annUpdated != nil {
								sm = annUpdated
							}
						}
					}
					smCopy := sm.DeepCopy()
					status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
					if status == nil {
						status = map[string]interface{}{}
					}
					prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
					prevLTT, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastTransitionTime")
					isFreshPodAdmission := pod != nil && (dm == nil || strings.TrimSpace(pod.Annotations[annRestoreFrom]) == "")
					status["previousSnapshotID"] = ""
					status["previousSnapshotBucket"] = ""
					status["previousSnapshotCreatedAt"] = ""
					status["restoreTargetSnapshotID"] = ""
					if !isFreshPodAdmission {
						status["activePod"] = ""
						status["activePodUID"] = ""
					}
					status["gcDeletedSnapshots"] = prevDeleted + 1
					if isFailClosed {
						status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
						status["phase"] = "Failed"
						status["targetNode"] = ""
						status["message"] = denyMsg
					} else {
						coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
						status["coldRestartCount"] = coldCount + 1
						status["lastColdRestartReason"] = msg
						status["exhaustedSnapshotID"] = lastSnap
						status["kueueEvicted"] = false
						if !isFreshPodAdmission {
							status["phase"] = "Migrating (ColdRestart)"
							if strings.TrimSpace(prevLTT) == "" {
								status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
							}
						} else {
							status["phase"] = "Pending"
							status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
						}
						status["message"] = msg + "; falling back to ColdRestart from step 0"
					}
					_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
					if updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
						sm = updated
						statusUpdated = true
						if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, sm.GetName(), "", prevSnap); refreshed != nil {
							sm = refreshed
						}
						logicalKey := ""
						if dm != nil {
							logicalKey = dm.LogicalKey
						}
						c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false, prevSnap)
					}
				}
				if statusUpdated {
					c.enqueueAsyncSnapshotDelete(ctx, ns, prevSnap, prevBucket)
				}
			}
			return sm, true, isFailClosed, denyMsg
		}

		// Prune expired previousSnapshotID while preserving fresh lastSnapshotID so a later
		// uncommitted-last rollback cannot resurrect an expired N-1 snapshot.
		smCopy := sm.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
		status["gcDeletedSnapshots"] = prevDeleted + 1
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if isDryRun {
			return smCopy, false, false, ""
		}
		if c.canEmitEvents() {
			expMsg := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s); pruning stale fallback while keeping %s",
				prevSnap, prevAge, maxAge, lastSnap)
			var refs []events.ObjectRef
			refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			if pod != nil && pod.Name != "" {
				refs = append(refs, events.RefFromPod(pod))
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expMsg, refs...)
		}
		if dynClient != nil {
			if updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
				sm = updated
				if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, sm.GetName(), "", prevSnap); refreshed != nil {
					sm = refreshed
				}
				logicalKey := ""
				if dm != nil {
					logicalKey = dm.LogicalKey
				}
				c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false, prevSnap)
				c.enqueueAsyncSnapshotDelete(ctx, ns, prevSnap, prevBucket)
			}
		}
		return sm, false, false, ""
	}
	if !prevExpired && prevSnap != "" {
		smCopy := sm.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["lastSnapshotID"] = prevSnap
		status["snapshotBucket"] = prevBucket
		if !prevCreatedAt.IsZero() {
			status["lastSnapshotCreatedAt"] = prevCreatedAt.UTC().Format(time.RFC3339)
		} else {
			status["lastSnapshotCreatedAt"] = ""
		}
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
		if restoreTargetSnap == lastSnap {
			status["restoreTargetSnapshotID"] = ""
		}
		if lastSnap != "" {
			prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
			status["gcDeletedSnapshots"] = prevDeleted + 1
		}
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if isDryRun {
			return smCopy, false, false, ""
		}
		if lastSnap != "" && c.canEmitEvents() {
			expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s); falling back to previous snapshot %s",
				lastSnap, now.Sub(lastCreatedAt).Round(time.Second), maxAge, prevSnap)
			var refs []events.ObjectRef
			refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			if pod != nil && pod.Name != "" {
				refs = append(refs, events.RefFromPod(pod))
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expMsg, refs...)
		}
		if dynClient != nil {
			if updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
				sm = updated
				if lastSnap != "" {
					if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, sm.GetName(), "", lastSnap); refreshed != nil {
						sm = refreshed
					}
				}
				logicalKey := ""
				if dm != nil {
					logicalKey = dm.LogicalKey
				}
				c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false, lastSnap)
				if lastSnap != "" {
					c.enqueueAsyncSnapshotDelete(ctx, ns, lastSnap, snapBucket)
				}
			}
		}
		return sm, false, false, ""
	}

	// All candidate snapshots are expired.
	effectiveFB := ""
	if podAnns != nil && strings.TrimSpace(podAnns[workload.AnnotationFallbackPolicy]) != "" {
		effectiveFB = strings.TrimSpace(podAnns[workload.AnnotationFallbackPolicy])
	} else if dm != nil && strings.TrimSpace(dm.FallbackPolicy) != "" {
		effectiveFB = strings.TrimSpace(dm.FallbackPolicy)
	} else {
		effectiveFB, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	}
	effectiveFB = workload.NormalizeFallbackPolicy(effectiveFB)
	isFailClosed := effectiveFB == workload.FallbackFail

	expiredID := cmp.Or(lastSnap, prevSnap)
	expiredAge := now.Sub(lastCreatedAt)
	if lastCreatedAt.IsZero() && !prevCreatedAt.IsZero() {
		expiredAge = now.Sub(prevCreatedAt)
	}
	if restoreTargetSnap != "" && restoreTargetSnap == prevSnap && !prevCreatedAt.IsZero() {
		expiredID = prevSnap
		expiredAge = now.Sub(prevCreatedAt)
	}
	expiredAnnVal := formatExpiredSnapshotAnnotation(expiredID, lastSnap, prevSnap)
	msg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)",
		expiredID, expiredAge.Round(time.Second), maxAge)
	denyMsg := fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart",
		ns, sm.GetName(), msg)

	if !isDryRun {
		if c.canEmitEvents() {
			var refs []events.ObjectRef
			refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			if pod != nil && pod.Name != "" {
				refs = append(refs, events.RefFromPod(pod))
			}
			if dm != nil && dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
				refs = append(refs, events.ObjectRef{
					APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(dm.WorkloadKind)),
					Kind:       dm.WorkloadKind,
					Namespace:  dm.Namespace,
					Name:       dm.WorkloadName,
					UID:        dm.OwnerUID,
				})
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, msg, refs...)
		}

		statusUpdated := dynClient == nil
		if dynClient != nil {
			// Record all controller-expired snapshot IDs on the Hibernaut CR annotations under
			// ColdRestart so an already-admitted Pending Pod whose restore-from snapshot expired
			// while waiting for capacity (whether targeting lastSnapshotID or previousSnapshotID)
			// can cleanly trigger in-place ColdRestart in hibernaut-agent.
			if !isFailClosed && expiredAnnVal != "" {
				annCopy := sm.DeepCopy()
				anns := annCopy.GetAnnotations()
				if anns == nil {
					anns = make(map[string]string, 1)
				}
				if anns[annExpiredSnapshotID] != expiredAnnVal {
					anns[annExpiredSnapshotID] = expiredAnnVal
					annCopy.SetAnnotations(anns)
					if annUpdated, aErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, annCopy, metav1.UpdateOptions{}); aErr == nil && annUpdated != nil {
						sm = annUpdated
					}
				}
			}
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
			delInc := int64(0)
			if lastSnap != "" {
				delInc++
			}
			if prevSnap != "" && prevSnap != lastSnap {
				delInc++
			}
			prevLTT, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastTransitionTime")
			isFreshPodAdmission := pod != nil && (dm == nil || strings.TrimSpace(pod.Annotations[annRestoreFrom]) == "")
			status["lastSnapshotID"] = ""
			status["snapshotBucket"] = ""
			status["lastSnapshotCreatedAt"] = ""
			status["previousSnapshotID"] = ""
			status["previousSnapshotBucket"] = ""
			status["previousSnapshotCreatedAt"] = ""
			status["restoreTargetSnapshotID"] = ""
			if !isFreshPodAdmission {
				status["activePod"] = ""
				status["activePodUID"] = ""
			}
			status["gcDeletedSnapshots"] = prevDeleted + delInc
			if isFailClosed {
				status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				status["phase"] = "Failed"
				status["targetNode"] = ""
				status["message"] = denyMsg
			} else {
				coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
				status["coldRestartCount"] = coldCount + 1
				status["lastColdRestartReason"] = msg
				status["kueueEvicted"] = false
				if !isFreshPodAdmission {
					status["phase"] = "Migrating (ColdRestart)"
					if strings.TrimSpace(prevLTT) == "" {
						status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
					}
				} else {
					status["phase"] = "Pending"
					status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				}
				status["message"] = msg + "; falling back to ColdRestart from step 0"
			}
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
				sm = updated
				statusUpdated = true
				if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, dynClient, ns, sm.GetName(), "", lastSnap, prevSnap); refreshed != nil {
					sm = refreshed
				}
				logicalKey := ""
				if dm != nil {
					logicalKey = dm.LogicalKey
				}
				c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, true, lastSnap, prevSnap)
			}
		}
		if statusUpdated {
			if lastSnap != "" {
				c.enqueueAsyncSnapshotDelete(ctx, ns, lastSnap, snapBucket)
			}
			if prevSnap != "" && prevSnap != lastSnap {
				c.enqueueAsyncSnapshotDelete(ctx, ns, prevSnap, prevBucket)
			}
		}
		c.log.Info("Expired stale snapshot exceeding maxSnapshotAge",
			"hibernaut", sm.GetName(),
			"namespace", ns,
			"snapshotID", expiredID,
			"age", expiredAge.Round(time.Second).String(),
			"maxSnapshotAge", maxAge.String(),
			"fallbackPolicy", effectiveFB,
		)
	}
	return sm, true, isFailClosed, denyMsg
}

type parentOwnerRefsFunc func(ns, kind, name string, wantUID types.UID) []metav1.OwnerReference

func hasOwnerRefKind(refs []metav1.OwnerReference, kind string) bool {
	for _, ref := range refs {
		if strings.TrimSpace(ref.Kind) == kind {
			return true
		}
	}
	return false
}

func filterOutOwnerRefKind(refs []metav1.OwnerReference, kind string) []metav1.OwnerReference {
	if !hasOwnerRefKind(refs, kind) {
		return refs
	}
	out := make([]metav1.OwnerReference, 0, len(refs))
	for _, ref := range refs {
		if strings.TrimSpace(ref.Kind) == kind {
			continue
		}
		out = append(out, ref)
	}
	return out
}

// lookupMultiGroupLWSOrdinalEviction resolves Kueue eviction strictly for a single ordinal
// Pod of a multi-group (replicas > 1) LeaderWorkerSet StatefulSet using only keys registered
// in kueueEvictionIndex (ns/Pod/<name>, ns/uid/<uid>, and ns/workload/<prebuilt-label>).
func lookupMultiGroupLWSOrdinalEviction(kueueEvictions map[string]kueueEvictionInfo, ns, podName string, ordPod *corev1.Pod) kueueEvictionInfo {
	if len(kueueEvictions) == 0 || ns == "" || podName == "" {
		return kueueEvictionInfo{}
	}
	if info, ok := kueueEvictions[fmt.Sprintf("%s/Pod/%s", ns, podName)]; ok {
		return info
	}
	if ordPod == nil {
		return kueueEvictionInfo{}
	}
	if ordPod.UID != "" {
		if info, ok := kueueEvictions[fmt.Sprintf("%s/uid/%s", ns, string(ordPod.UID))]; ok {
			return info
		}
	}
	if prebuilt := strings.TrimSpace(ordPod.Labels[workload.LabelKueuePrebuiltWorkload]); prebuilt != "" {
		if info, ok := kueueEvictions[ns+"/workload/"+prebuilt]; ok {
			return info
		}
	}
	return kueueEvictionInfo{}
}

func (c *Controller) ownerRefsForCachedParent(ns, kind, name string, wantUID types.UID) []metav1.OwnerReference {
	if c == nil || ns == "" || name == "" {
		return nil
	}
	switch strings.TrimSpace(kind) {
	case workload.KindStatefulSet:
		if sts := c.getCachedStatefulSetReadOnly(ns, name); sts != nil && (wantUID == "" || sts.UID == wantUID) {
			if ptr.Deref(sts.Spec.Replicas, 1) > 1 {
				return filterOutOwnerRefKind(sts.OwnerReferences, workload.KindLeaderWorkerSet)
			}
			return sts.OwnerReferences
		}
	case workload.KindJobSet:
		if js := c.getCachedJobSetReadOnly(ns, name); js != nil && (wantUID == "" || js.GetUID() == wantUID) {
			return js.GetOwnerReferences()
		}
	case workload.KindJob:
		if job := c.getCachedJobReadOnly(ns, name); job != nil && (wantUID == "" || job.UID == wantUID) {
			return job.OwnerReferences
		}
	case workload.KindReplicaSet:
		if rs := c.getCachedReplicaSetReadOnly(ns, name); rs != nil && (wantUID == "" || rs.UID == wantUID) {
			return rs.OwnerReferences
		}
	case workload.KindDeployment:
		if dep := c.getCachedDeploymentReadOnly(ns, name); dep != nil && (wantUID == "" || dep.UID == wantUID) {
			return dep.OwnerReferences
		}
	}
	return nil
}

// lookupOwnerRefsKueueEviction performs up to a 2-hop walk over ownerReferences using
// already-cached intermediate objects (no extra RBAC or live API reads) to match Kueue
// Workload evictions registered on parent or grandparent owners (such as LeaderWorkerSet,
// TrainJob, or RayJob).
func lookupOwnerRefsKueueEviction(
	kueueEvictions map[string]kueueEvictionInfo,
	ns string,
	refs []metav1.OwnerReference,
	resolveParent parentOwnerRefsFunc,
) kueueEvictionInfo {
	if len(kueueEvictions) == 0 || len(refs) == 0 {
		return kueueEvictionInfo{}
	}
	matchRefs := func(list []metav1.OwnerReference) (kueueEvictionInfo, bool) {
		for _, ref := range list {
			kind := strings.TrimSpace(ref.Kind)
			name := strings.TrimSpace(ref.Name)
			if kind != "" && name != "" {
				if info, ok := kueueEvictions[fmt.Sprintf("%s/%s/%s", ns, kind, name)]; ok {
					return info, true
				}
			}
			if ref.UID != "" {
				if info, ok := kueueEvictions[fmt.Sprintf("%s/uid/%s", ns, string(ref.UID))]; ok {
					return info, true
				}
			}
		}
		return kueueEvictionInfo{}, false
	}
	if info, ok := matchRefs(refs); ok {
		return info
	}
	if resolveParent == nil {
		return kueueEvictionInfo{}
	}
	for _, ref := range refs {
		kind := strings.TrimSpace(ref.Kind)
		name := strings.TrimSpace(ref.Name)
		if kind == "" || name == "" {
			continue
		}
		if parentRefs := resolveParent(ns, kind, name, ref.UID); len(parentRefs) > 0 {
			if info, ok := matchRefs(parentRefs); ok {
				return info
			}
		}
	}
	return kueueEvictionInfo{}
}

func lookupKindPodKueueEviction(kueueEvictions map[string]kueueEvictionInfo, p *corev1.Pod, ownerUID types.UID) kueueEvictionInfo {
	return lookupKindPodKueueEvictionWithResolver(kueueEvictions, p, ownerUID, nil)
}

func lookupKindPodKueueEvictionWithResolver(
	kueueEvictions map[string]kueueEvictionInfo,
	p *corev1.Pod,
	ownerUID types.UID,
	resolveParent parentOwnerRefsFunc,
) kueueEvictionInfo {
	if len(kueueEvictions) == 0 || p == nil {
		return kueueEvictionInfo{}
	}
	ns := p.Namespace
	if info, ok := kueueEvictions[fmt.Sprintf("%s/Pod/%s", ns, p.Name)]; ok {
		return info
	}
	if p.UID != "" {
		if info, ok := kueueEvictions[fmt.Sprintf("%s/uid/%s", ns, string(p.UID))]; ok {
			return info
		}
	}
	if pgName := strings.TrimSpace(p.Labels[workload.LabelKueuePodGroupName]); pgName != "" {
		if info, ok := kueueEvictions[ns+"/pod-group/"+pgName]; ok {
			return info
		}
	}
	if ownerUID != "" {
		if info, ok := kueueEvictions[fmt.Sprintf("%s/uid/%s", ns, string(ownerUID))]; ok {
			return info
		}
	}
	return lookupOwnerRefsKueueEviction(kueueEvictions, ns, p.OwnerReferences, resolveParent)
}

func (c *Controller) hasUnfinishedKueueWorkloadForHibernaut(ctx context.Context, sm *unstructured.Unstructured) bool {
	if c == nil || sm == nil {
		return false
	}
	if c.dynClient == nil && c.webhookDynamicClient() == nil {
		return false
	}
	ns := sm.GetNamespace()
	wlKind, wlName, ownerUID := hibernautParentWorkload(sm)
	if ownerUID == "" && sm.GetAnnotations() != nil {
		if rawUID := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); rawUID != "" {
			ownerUID = types.UID(rawUID)
		}
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	dm := desiredMigration{
		Namespace:     ns,
		Name:          sm.GetName(),
		WorkloadKind:  wlKind,
		WorkloadName:  wlName,
		OwnerUID:      ownerUID,
		ActivePodName: strings.TrimSpace(activePod),
		ActivePodUID:  types.UID(strings.TrimSpace(activePodUID)),
		Labels:        sm.GetLabels(),
		Annotations:   sm.GetAnnotations(),
	}
	for _, wl := range c.listKueueWorkloadsReadOnly(ctx, ns) {
		if wl == nil || wl.GetNamespace() != ns || wl.GetDeletionTimestamp() != nil {
			continue
		}
		if isUnstructuredConditionTrue(wl, "Finished") {
			continue
		}
		if matchesKueueWorkload(wl, dm) {
			return true
		}
	}
	return false
}

// shouldRetainSuspendedKindPod protects Kueue-evicted or preempted KindPod Hibernaut
// CRs from the 60s standalone missing-desired orphan GC while the parent controller or
// Kueue waits for quota to recreate the Pod, up to effectiveOrphanGracePeriod.
// Completed (PodSucceeded) workloads and explicit deletes are never retained here.
func (c *Controller) shouldRetainSuspendedKindPod(ctx context.Context, sm *unstructured.Unstructured, now time.Time) bool {
	if c == nil || sm == nil || sm.GetDeletionTimestamp() != nil {
		return false
	}
	if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
		return false
	}
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	if strings.TrimSpace(wlKind) != workload.KindPod {
		return false
	}
	if done, _ := c.hibernautWorkloadCompleted(ctx, sm); done {
		return false
	}
	if c.hasUnfinishedKueueWorkloadForHibernaut(ctx, sm) {
		return true
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	hasAnySnapshot := strings.TrimSpace(lastSnap) != "" || strings.TrimSpace(prevSnap) != "" || strings.TrimSpace(inProgSnap) != ""
	fb, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	statusMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	expiredFailClosed := phase == "Failed" &&
		workload.NormalizeFallbackPolicy(fb) == workload.FallbackFail &&
		strings.Contains(statusMsg, "exceeds maxSnapshotAge")
	retainedState := expiredFailClosed ||
		phase == "Migrating (ColdRestart)" ||
		phase == "Suspended" ||
		(kueueEvicted && hasAnySnapshot) ||
		((phase == "Migrating" || phase == "Snapshotting") && hasAnySnapshot)
	if !retainedState {
		return false
	}
	grace := c.effectiveOrphanGracePeriod(sm)
	if grace <= 0 {
		return false
	}
	var refTime time.Time
	if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(ltt) != "" {
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(ltt)); err == nil {
			refTime = parsed
		}
	}
	if refTime.IsZero() {
		if ct := sm.GetCreationTimestamp(); !ct.IsZero() {
			refTime = ct.Time
		}
	}
	if refTime.IsZero() {
		return true
	}
	return now.Sub(refTime) < grace
}

// shouldRetainHibernatedDeployment protects a scaled-to-zero single-replica Deployment's
// Hibernaut CR from missing-desired orphan GC while the Deployment remains alive at
// replicas == 0, bounded by effectiveOrphanGracePeriod (default suspendedPodRetentionSeconds).
func (c *Controller) shouldRetainHibernatedDeployment(ctx context.Context, sm *unstructured.Unstructured, now time.Time) bool {
	if c == nil || sm == nil || sm.GetDeletionTimestamp() != nil {
		return false
	}
	wlKind, wlName, ownerUID := hibernautParentWorkload(sm)
	if strings.TrimSpace(wlKind) != workload.KindDeployment || strings.TrimSpace(wlName) == "" {
		return false
	}
	ns := sm.GetNamespace()
	dep := c.getCachedDeploymentReadOnly(ns, wlName)
	if dep != nil && ownerUID != "" && dep.UID != ownerUID {
		return false
	}
	if dep == nil && c.clientset != nil {
		fetched, err := c.clientset.AppsV1().Deployments(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false
			}
			// Fail safe on transient API errors so hibernated snapshots are not deleted mid-blip.
			return true
		}
		dep = fetched
	}
	return c.shouldRetainHibernatedDeploymentWithObj(ctx, sm, dep, now)
}

func (c *Controller) shouldRetainHibernatedDeploymentWithObj(ctx context.Context, sm *unstructured.Unstructured, dep *appsv1.Deployment, now time.Time) bool {
	if c == nil || sm == nil || dep == nil || sm.GetDeletionTimestamp() != nil || dep.DeletionTimestamp != nil {
		return false
	}
	if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
		return false
	}
	if dep.Annotations[workload.AnnotationPurgeOnDelete] == "true" || dep.Labels[workload.AnnotationPurgeOnDelete] == "true" {
		return false
	}
	wlKind, _, ownerUID := hibernautParentWorkload(sm)
	if strings.TrimSpace(wlKind) != workload.KindDeployment {
		return false
	}
	if ownerUID != "" && dep.UID != "" && dep.UID != ownerUID {
		return false
	}
	if ptr.Deref(dep.Spec.Replicas, 1) != 0 {
		return false
	}
	if eligible, _ := workload.IsEligibleHibernateDeployment(dep); !eligible {
		return false
	}
	if c.hasUnfinishedKueueWorkloadForHibernaut(ctx, sm) {
		return true
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	hasAnySnapshot := strings.TrimSpace(lastSnap) != "" || strings.TrimSpace(prevSnap) != "" || strings.TrimSpace(inProgSnap) != ""
	fb, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	statusMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	expiredFailClosed := phase == "Failed" &&
		workload.NormalizeFallbackPolicy(fb) == workload.FallbackFail &&
		strings.Contains(statusMsg, "exceeds maxSnapshotAge")
	retainedState := expiredFailClosed ||
		(hasAnySnapshot && (phase == "Suspended" || phase == "Migrating" || phase == "Snapshotting" || kueueEvicted))
	if !retainedState {
		return false
	}
	grace := c.effectiveOrphanGracePeriod(sm)
	if grace <= 0 {
		return false
	}
	var refTime time.Time
	if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(ltt) != "" {
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(ltt)); err == nil {
			refTime = parsed
		}
	}
	if refTime.IsZero() {
		if ct := sm.GetCreationTimestamp(); !ct.IsZero() {
			refTime = ct.Time
		}
	}
	if refTime.IsZero() {
		return true
	}
	return now.Sub(refTime) < grace
}
