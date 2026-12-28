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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func podMatchesMigration(p *corev1.Pod, smName string) bool {
	if p == nil || strings.TrimSpace(smName) == "" {
		return false
	}
	if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
		return false
	}
	smName = strings.TrimSpace(smName)
	if p.Labels != nil && strings.TrimSpace(p.Labels[workload.LabelMigration]) == smName {
		return true
	}
	if p.Annotations != nil {
		if strings.TrimSpace(p.Annotations[workload.LabelMigration]) == smName ||
			strings.TrimSpace(p.Annotations["hibernaut.gke.io/migration-name"]) == smName ||
			strings.TrimSpace(p.Annotations["hibernaut.gke.io/original-migration"]) == smName {
			return true
		}
	}
	if t, ok := workload.ResolvePodTarget(p); ok && t.HibernautName == smName {
		return true
	}
	return false
}

func podHasHardHostnameAntiAffinity(p *corev1.Pod) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn && len(expr.Values) > 0 {
				return true
			}
		}
	}
	return false
}

func (c *Controller) listNamespaceEnabledPods(ctx context.Context, ns string) ([]corev1.Pod, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			sel := labels.SelectorFromSet(labels.Set{labelEnabled: "true"})
			ptrs, err := lister.Pods(ns).List(sel)
			if err == nil {
				out := make([]corev1.Pod, 0, len(ptrs))
				for _, p := range ptrs {
					if p != nil {
						out = append(out, *p.DeepCopy())
					}
				}
				return out, nil
			}
		}
	}
	kubeClient := c.clientset
	if kubeClient == nil {
		kubeClient = c.webhookKubeClient()
	}
	if kubeClient == nil {
		return nil, nil
	}
	list, err := kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (c *Controller) activeScheduledReplacementNode(ctx context.Context, ns, smName, excludeNode string) string {
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil {
		return ""
	}
	excludeNode = strings.TrimSpace(excludeNode)
	var bestPod *corev1.Pod
	for _, p := range pods {
		if p == nil ||
			p.DeletionTimestamp != nil ||
			p.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		n := strings.TrimSpace(p.Spec.NodeName)
		if n == "" || (excludeNode != "" && n == excludeNode) || !podMatchesMigration(p, smName) {
			continue
		}
		if bestPod == nil || p.CreationTimestamp.After(bestPod.CreationTimestamp.Time) {
			bestPod = p
		}
	}
	if bestPod == nil {
		return ""
	}
	return strings.TrimSpace(bestPod.Spec.NodeName)
}

func (c *Controller) syncScheduledTargetNode(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	out, _ := c.syncScheduledTargetNodeChecked(ctx, sm, dm)
	return out
}

func (c *Controller) syncScheduledTargetNodeChecked(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) (*unstructured.Unstructured, bool) {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || dm.Completed || dm.Suspended {
		return sm, false
	}
	origUID := sm.GetUID()
	initPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	initPhase = strings.TrimSpace(initPhase)
	if initPhase == "Completed" || initPhase == "Failed" {
		c.clearMigrationSourceMachineFamily(dm.Namespace, dm.Name)
		if anns := sm.GetAnnotations(); anns != nil && strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != "" {
			if cleared := c.persistSourceMachineFamilyOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, ""); cleared != nil {
				return cleared, hibernautUIDChanged(origUID, cleared.GetUID())
			}
		}
		return sm, false
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm, false
	}
	var liveMatching []*corev1.Pod
	var bestPod *corev1.Pod
	for _, p := range pods {
		if p == nil ||
			p.DeletionTimestamp != nil ||
			isPodDisowned(p) ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		if strings.TrimSpace(p.Spec.NodeName) == "" || !podMatchesMigration(p, dm.Name) {
			continue
		}
		liveMatching = append(liveMatching, p)
		if bestPod == nil || p.CreationTimestamp.After(bestPod.CreationTimestamp.Time) {
			bestPod = p
		}
	}
	if bestPod == nil {
		if initPhase == "Migrating (ColdRestart)" {
			c.clearMigrationSourceMachineFamily(dm.Namespace, dm.Name)
			if anns := sm.GetAnnotations(); anns != nil && strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != "" {
				if cleared := c.persistSourceMachineFamilyOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, ""); cleared != nil {
					return cleared, hibernautUIDChanged(origUID, cleared.GetUID())
				}
			}
		}
		return sm, false
	}
	if bestPod.Status.Phase == corev1.PodRunning {
		c.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, sm, dm, bestPod)
	}
	curPhaseCheck, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if curPhaseCheck == "Migrating" || curPhaseCheck == "Pending" || curPhaseCheck == "Suspended" {
		updatedSM, expired, failClosed, _, expErr := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, dm.Namespace, bestPod, &dm, false)
		if errors.Is(expErr, errHibernautUIDReplaced) || apierrors.IsNotFound(expErr) || (updatedSM != nil && hibernautUIDChanged(origUID, updatedSM.GetUID())) {
			return observedReplacementOr(expErr, updatedSM, sm), true
		}
		if updatedSM != nil {
			sm = updatedSM
		}
		if expired && failClosed {
			return sm, false
		}
	}
	targetNode := strings.TrimSpace(bestPod.Spec.NodeName)
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
	curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	curPhase = strings.TrimSpace(curPhase)
	if curPhase == "Completed" || curPhase == "Failed" {
		c.clearMigrationSourceMachineFamily(dm.Namespace, dm.Name)
		if anns := sm.GetAnnotations(); anns != nil && strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != "" {
			if cleared := c.persistSourceMachineFamilyOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, ""); cleared != nil {
				return cleared, hibernautUIDChanged(origUID, cleared.GetUID())
			}
		}
		return sm, false
	}
	curInProg = strings.TrimSpace(curInProg)
	curCurrent = strings.TrimSpace(curCurrent)
	curTarget = strings.TrimSpace(curTarget)
	curActivePod = strings.TrimSpace(curActivePod)
	curActivePodUID = strings.TrimSpace(curActivePodUID)
	activeParallelSnap := false
	if curPhase == "Snapshotting" && curInProg != "" {
		if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); !hasDL || c.now().Before(dl) {
			activeParallelSnap = true
		}
	}
	bestPodUID := strings.TrimSpace(string(bestPod.UID))
	bestIsUnrestoredPlaceholder := strings.TrimSpace(bestPod.Annotations[annRestoreFrom]) != "" &&
		bestPod.Annotations["hibernaut.gke.io/restored"] != "true"
	needActivePodUIDSync := !activeParallelSnap && bestPodUID != "" && curActivePod == bestPod.Name && curActivePodUID != bestPodUID &&
		(curActivePodUID == "" || curPhase != "Resumed") &&
		!(curPhase == "Resumed" && bestIsUnrestoredPlaceholder)
	needKindPodActiveSync := !activeParallelSnap && dm.WorkloadKind == workload.KindPod && curActivePod == "" && bestPod.Name != "" &&
		(curPhase == "" || curPhase == "Pending" || curPhase == "Running" || curPhase == "Running (ColdRestart)" || (curPhase == "Resumed" && !bestIsUnrestoredPlaceholder))
	needMigratingActivePodSync := !activeParallelSnap && len(liveMatching) == 1 && bestPod.Name != "" &&
		(curPhase == "Migrating" || curPhase == "Migrating (ColdRestart)" || curPhase == "Suspended") &&
		(curActivePod != bestPod.Name || (bestPodUID != "" && curActivePodUID != bestPodUID))
	needRunningActivePodRebind := false
	if !activeParallelSnap && len(liveMatching) == 1 && bestPod.Name != "" &&
		(curPhase == "Running" || curPhase == "Resumed" || curPhase == "Running (ColdRestart)") &&
		!(curPhase == "Resumed" && bestIsUnrestoredPlaceholder) &&
		curActivePod != "" && curActivePod != bestPod.Name {
		oldPod, oldErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, curActivePod, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(oldErr):
			needRunningActivePodRebind = true
		case oldErr == nil && oldPod != nil:
			if oldPod.DeletionTimestamp != nil ||
				isPodDisowned(oldPod) ||
				oldPod.Status.Phase == corev1.PodSucceeded ||
				oldPod.Status.Phase == corev1.PodFailed ||
				(curActivePodUID != "" && string(oldPod.UID) != curActivePodUID) {
				needRunningActivePodRebind = true
			}
		}
	}
	if curTarget == targetNode && (activeParallelSnap || curCurrent == "" || curCurrent == targetNode) && !needActivePodUIDSync && !needKindPodActiveSync && !needMigratingActivePodSync && !needRunningActivePodRebind {
		prevSM := sm
		if curCurrent != "" && curCurrent == targetNode {
			sm = c.refreshActiveHolderGCAuthIfNeeded(ctx, c.dynClient, sm, curCurrent)
		} else if curCurrent == "" && curTarget == targetNode {
			sm = c.refreshActiveHolderGCAuthIfNeeded(ctx, c.dynClient, sm, curTarget)
		}
		if sm == nil || hibernautUIDChanged(origUID, sm.GetUID()) {
			return cmp.Or(sm, prevSM), true
		}
		out := c.syncSourceMachineFamilyAfterStatus(ctx, sm, dm, curPhase, bestPod, targetNode, bestIsUnrestoredPlaceholder, activeParallelSnap)
		return out, out != nil && hibernautUIDChanged(origUID, out.GetUID())
	}
	hasOtherReachableLivePod := false
	for _, p := range liveMatching {
		if p.UID == bestPod.UID {
			continue
		}
		if c.isNodeReachableForRunningPod(ctx, strings.TrimSpace(p.Spec.NodeName), 20*time.Second) {
			hasOtherReachableLivePod = true
			break
		}
	}
	holderless := (curCurrent == "" && curTarget == "") || isHolderlessMigrationPhase(curPhase)
	if !holderless && hasOtherReachableLivePod && curCurrent != targetNode && curTarget != targetNode {
		return sm, false
	}
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["targetNode"] = targetNode
	// Preserve currentNode while the disowned source pod's node is still streaming an
	// active Snapshotting capture in parallel with the pending-restore destination pod;
	// casPromoteCommittedCapture clears currentNode on source departure.
	if !activeParallelSnap && curCurrent != "" && curCurrent != targetNode {
		status["currentNode"] = ""
	}
	if needKindPodActiveSync || needMigratingActivePodSync || needRunningActivePodRebind {
		status["activePod"] = bestPod.Name
		if bestPodUID != "" {
			status["activePodUID"] = bestPodUID
		} else {
			status["activePodUID"] = ""
		}
	} else if needActivePodUIDSync {
		status["activePodUID"] = bestPodUID
	}
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
		resSM := updated
		if refreshed, replaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, origUID, targetNode, podRestoreFromSnapshotID(bestPod)); replaced {
			return cmp.Or(refreshed, resSM), true
		} else if refreshed != nil {
			resSM = refreshed
		} else if refreshed, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{}); gErr == nil && refreshed != nil {
			if hibernautUIDChanged(origUID, refreshed.GetUID()) {
				return refreshed, true
			}
			resSM = refreshed
		}
		out := c.syncSourceMachineFamilyAfterStatus(ctx, resSM, dm, curPhase, bestPod, targetNode, bestIsUnrestoredPlaceholder, activeParallelSnap)
		return out, out != nil && hibernautUIDChanged(origUID, out.GetUID())
	}
	return sm, false
}

// syncSourceMachineFamilyAfterStatus runs strictly AFTER UpdateStatus (or on the
// no-status-change return path) so metadata updates never bump sm's resourceVersion
// ahead of UpdateStatus and bypass optimistic concurrency checks against concurrent
// agent status writes.
func (c *Controller) syncSourceMachineFamilyAfterStatus(
	ctx context.Context,
	curSM *unstructured.Unstructured,
	dm desiredMigration,
	curPhase string,
	bestPod *corev1.Pod,
	targetNode string,
	bestIsUnrestoredPlaceholder, activeParallelSnap bool,
) *unstructured.Unstructured {
	if curSM == nil {
		return curSM
	}
	if curPhase == "Migrating (ColdRestart)" {
		c.clearMigrationSourceMachineFamily(dm.Namespace, dm.Name)
		if anns := curSM.GetAnnotations(); anns != nil && strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != "" {
			if cleared := c.persistSourceMachineFamilyOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, ""); cleared != nil {
				return cleared
			}
		}
		return curSM
	}
	if workload.PodRequestsGPUs(bestPod) ||
		bestPod.Status.Phase != corev1.PodRunning ||
		targetNode == "" ||
		bestIsUnrestoredPlaceholder ||
		activeParallelSnap {
		return curSM
	}
	if restoreInterruptions, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreInterruptions"); restoreInterruptions != 0 {
		return curSM
	}
	if fam := c.lookupNodeMachineFamily(ctx, targetNode); fam != "" {
		c.recordMigrationSourceMachineFamily(dm.Namespace, dm.Name, fam)
		if anns := curSM.GetAnnotations(); anns == nil || strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != fam {
			if updated := c.persistSourceMachineFamilyOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, fam); updated != nil {
				return updated
			}
		}
	}
	return curSM
}

func podHasRelaxableHardHostnameAntiAffinity(p *corev1.Pod, hardKeep []string) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	keepSet := make(map[string]bool, len(hardKeep))
	for _, n := range hardKeep {
		if t := strings.TrimSpace(n); t != "" {
			keepSet[t] = true
		}
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn {
				for _, v := range expr.Values {
					if vt := strings.TrimSpace(v); vt != "" && !keepSet[vt] {
						return true
					}
				}
			}
		}
	}
	return false
}

// stuckPendingPodIsUnscheduled reports whether pod is still the unscheduled, Pending,
// non-terminating Pod with UID uid (any UID when uid is empty) that a stuck-Pending
// recovery path decided to recreate.
func stuckPendingPodIsUnscheduled(pod *corev1.Pod, uid types.UID) bool {
	return pod != nil &&
		(uid == "" || pod.UID == uid) &&
		pod.DeletionTimestamp == nil &&
		strings.TrimSpace(pod.Spec.NodeName) == "" &&
		pod.Status.Phase == corev1.PodPending
}

// podUnschedulableFor returns how long Pod p has been PodScheduled=False with reason
// Unschedulable, and whether that is at least minDur. When fallbackToCreation is set, a
// zero LastTransitionTime falls back to the Pod creationTimestamp.
func podUnschedulableFor(p *corev1.Pod, now time.Time, minDur time.Duration, fallbackToCreation bool) (time.Duration, bool) {
	if p == nil {
		return 0, false
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type != corev1.PodScheduled || cond.Status != corev1.ConditionFalse || cond.Reason != corev1.PodReasonUnschedulable {
			continue
		}
		since := cond.LastTransitionTime.Time
		if since.IsZero() && fallbackToCreation && !p.CreationTimestamp.IsZero() {
			since = p.CreationTimestamp.Time
		}
		if since.IsZero() || now.Before(since) {
			return 0, false
		}
		waited := now.Sub(since)
		return waited, waited >= minDur
	}
	return 0, false
}

const (
	// pendingRecreateReasonAntiAffinity is the status.pendingRecreateReason recorded by
	// checkPendingAntiAffinityRelaxation.
	pendingRecreateReasonAntiAffinity = "AntiAffinityRelaxation"
	// pendingRecreateReasonIncompatibleAccel is the status.pendingRecreateReason recorded by
	// checkPendingIncompatibleAcceleratorFallback.
	pendingRecreateReasonIncompatibleAccel = reasonIncompatibleAcceleratorFallback
	// stuckPendingRecreateTimeout bounds one disown-then-delete sequence, which runs on a
	// context detached from leader-election cancellation.
	stuckPendingRecreateTimeout = 30 * time.Second
)

// stuckPendingRecreateResult is the outcome of one attempt to remove a stuck Pending
// replacement Pod so that its workload controller recreates it.
type stuckPendingRecreateResult int

const (
	// stuckPendingRecreateRetry means the Pod was not removed yet (a disown or delete call
	// failed, the Pod was re-adopted, or the bounded timeout expired). The caller keeps
	// status.pendingRecreatePodUID and the next reconcile retries.
	stuckPendingRecreateRetry stuckPendingRecreateResult = iota
	// stuckPendingRecreateDone means the Pod was deleted, is already being deleted, or is gone.
	stuckPendingRecreateDone
	// stuckPendingRecreateKept means the Pod is intentionally kept: it was scheduled while
	// still owned on the anti-affinity path, it already terminated, or no workload
	// controller would recreate it.
	stuckPendingRecreateKept
)

// stuckPendingRecreateTarget identifies a stuck Pending replacement Pod being recreated.
type stuckPendingRecreateTarget struct {
	ns      string
	smName  string
	podName string
	podUID  types.UID
	// reason is pendingRecreateReasonAntiAffinity, pendingRecreateReasonIncompatibleAccel, or DisownedSweep.
	reason string
	// gracePeriodSeconds is passed to Pods.Delete for unscheduled Pods; nil keeps the API server default.
	// Bound Pods (Spec.NodeName != "") always use nil regardless of this field.
	gracePeriodSeconds *int64
	// sm is the optional Hibernaut CR for staleness and active-capture sweep guards.
	sm *unstructured.Unstructured
}

func newStuckPendingRecreateTargetWithSM(dm desiredMigration, sm *unstructured.Unstructured, pod *corev1.Pod, reason string) stuckPendingRecreateTarget {
	t := stuckPendingRecreateTarget{ns: dm.Namespace, smName: dm.Name, reason: reason, sm: sm}
	if pod != nil {
		t.podName, t.podUID = pod.Name, pod.UID
	}
	if reason != pendingRecreateReasonIncompatibleAccel && (pod == nil || strings.TrimSpace(pod.Spec.NodeName) == "") {
		grace := int64(0)
		t.gracePeriodSeconds = &grace
	}
	return t
}

func newStuckPendingRecreateTarget(dm desiredMigration, pod *corev1.Pod, reason string) stuckPendingRecreateTarget {
	return newStuckPendingRecreateTargetWithSM(dm, nil, pod, reason)
}

func podHasJobTrackingFinalizer(pod *corev1.Pod) bool {
	return pod != nil && slices.Contains(pod.Finalizers, workload.JobTrackingFinalizer)
}

// podDisownedForStuckPendingRecreate reports whether pod is a stuck Pending replacement Pod
// that hibernaut-controller already disowned in order to recreate it: it carries
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate and has no controller owner. A
// Pod that its workload controller re-adopted is owned again and never matches.
func podDisownedForStuckPendingRecreate(pod *corev1.Pod) bool {
	return pod != nil &&
		pod.Annotations[workload.AnnotationDisownedReason] == workload.DisownedReasonStuckPendingRecreate &&
		metav1.GetControllerOfNoCopy(pod) == nil
}

// podRecreatableByController reports whether deleting pod makes its workload controller
// create a replacement, or pod is an orphan that an earlier recovery already disowned (its
// controller already replaced it). Standalone workload-key Pods and every other Pod without
// a controller owner are never deleted, because nothing would recreate them.
func podRecreatableByController(pod *corev1.Pod) bool {
	return pod != nil && (metav1.GetControllerOfNoCopy(pod) != nil || podDisownedForStuckPendingRecreate(pod))
}

func podHasStaleDisownMarkers(pod *corev1.Pod) bool {
	return pod != nil &&
		(pod.Annotations[workload.AnnotationDisownedReason] != "" ||
			pod.Annotations[workload.AnnotationDisownedOnPreemption] != "" ||
			pod.Annotations[workload.AnnotationOriginalMigration] != "")
}

// clearStaleDisownMarkersOnOwnedPod strips hibernaut.gke.io/disowned-reason,
// hibernaut.gke.io/disowned-on-preemption, and hibernaut.gke.io/original-migration from an
// owned Pod (for example, after a manualSelector Job re-adopted a disowned Pod) and restores
// hibernaut.gke.io/enabled: "true" when disown stripped it on a non-bypassed Pod of smName,
// using RV-preconditioned Pods.Update with Conflict retry while verifying on every read that
// the Pod still has a controller owner. It is a zero-write no-op when the Pod has no
// stale disown annotations or is no longer controller-owned.
func (c *Controller) clearStaleDisownMarkersOnOwnedPod(ctx context.Context, ns, smName, podName string, expectedUID types.UID, initial *corev1.Pod) *corev1.Pod {
	if c == nil || c.clientset == nil || ns == "" || podName == "" {
		return initial
	}
	if initial != nil && (!podHasStaleDisownMarkers(initial) || metav1.GetControllerOfNoCopy(initial) == nil || initial.DeletionTimestamp != nil) {
		return initial
	}
	pods := c.clientset.CoreV1().Pods(ns)
	cur := initial
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 || cur == nil {
			latest, err := pods.Get(ctx, podName, metav1.GetOptions{})
			if err != nil || latest == nil {
				return cur
			}
			cur = latest
		}
		if (expectedUID != "" && cur.UID != expectedUID) || cur.DeletionTimestamp != nil || metav1.GetControllerOfNoCopy(cur) == nil {
			return cur
		}
		if !podHasStaleDisownMarkers(cur) {
			return cur
		}
		belongsToMigration := smName != "" && podMatchesMigration(cur, smName)
		upd := cur.DeepCopy()
		delete(upd.Annotations, workload.AnnotationDisownedReason)
		delete(upd.Annotations, workload.AnnotationDisownedOnPreemption)
		delete(upd.Annotations, workload.AnnotationOriginalMigration)
		if len(upd.Annotations) == 0 {
			upd.Annotations = nil
		}
		_, hasEnabledLabel := upd.Labels[labelEnabled]
		if belongsToMigration &&
			cur.Annotations["hibernaut.gke.io/injected"] == "true" &&
			cur.Annotations[workload.AnnotationBypassed] != "true" &&
			!hasEnabledLabel {
			if upd.Labels == nil {
				upd.Labels = make(map[string]string, 1)
			}
			upd.Labels[labelEnabled] = "true"
		}
		updated, uErr := pods.Update(ctx, upd, metav1.UpdateOptions{})
		if uErr == nil {
			if updated != nil {
				return updated
			}
			return upd
		}
		if !apierrors.IsConflict(uErr) {
			return cur
		}
	}
	return cur
}

// isIncompatibleAccelRetryStale reports whether an owned target Pod of an
// IncompatibleAcceleratorFallback pendingRecreate intent should be kept rather than killed:
// either status.lastSnapshotID advanced since the fallback intent was recorded, or the Pod
// has been Running or Ready for longer than effectiveIncompatibleAccelRetryMaxRunningAge().
func (c *Controller) isIncompatibleAccelRetryStale(sm *unstructured.Unstructured, pod *corev1.Pod, now time.Time) bool {
	if pod == nil || metav1.GetControllerOfNoCopy(pod) == nil || podDisownedForStuckPendingRecreate(pod) {
		return false
	}
	if sm != nil {
		curSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		curSnap = strings.TrimSpace(curSnap)
		podRestoreFrom := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(pod.Annotations[annRestoreFrom]), pendingRestorePrefix))
		if curSnap != "" && curSnap != podRestoreFrom {
			return true
		}
	}
	maxAge := c.effectiveIncompatibleAccelRetryMaxRunningAge()
	if maxAge <= 0 {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() && now.Sub(cond.LastTransitionTime.Time) > maxAge {
			return true
		}
	}
	if pod.Status.Phase == corev1.PodRunning {
		if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() && now.Sub(pod.Status.StartTime.Time) > maxAge {
			return true
		}
		for i := range pod.Status.ContainerStatuses {
			if r := pod.Status.ContainerStatuses[i].State.Running; r != nil && !r.StartedAt.IsZero() && now.Sub(r.StartedAt.Time) > maxAge {
				return true
			}
		}
	}
	return false
}

func sweepShouldSkipPodForHibernaut(sm *unstructured.Unstructured, pod *corev1.Pod) bool {
	if sm == nil || pod == nil {
		return false
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	if strings.TrimSpace(activePod) != "" && pod.Name == strings.TrimSpace(activePod) {
		return true
	}
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if strings.TrimSpace(inProg) != "" && strings.TrimSpace(pod.Spec.NodeName) != "" && pod.Status.Phase == corev1.PodRunning {
		return true
	}
	return false
}

// stuckPendingPodDeleteOpts returns Pods.Delete options with UID and ResourceVersion
// preconditions taken from pod, the live object read right before the delete, so
// kube-apiserver rejects the delete if the Pod changed in between (for example, if
// kube-scheduler bound it or job-controller re-adopted it). Whenever the live Pod is bound
// to a node (Spec.NodeName != ""), GracePeriodSeconds is forced to nil (the API server
// default grace, never 0) so kubelet tears down the container cleanly without a GPU
// double-allocation window.
func stuckPendingPodDeleteOpts(pod *corev1.Pod, gracePeriodSeconds *int64) metav1.DeleteOptions {
	effectiveGrace := gracePeriodSeconds
	if pod != nil && strings.TrimSpace(pod.Spec.NodeName) != "" {
		effectiveGrace = nil
	}
	delOpts := metav1.DeleteOptions{GracePeriodSeconds: effectiveGrace}
	var pre metav1.Preconditions
	if pod.UID != "" {
		uid := pod.UID
		pre.UID = &uid
	}
	if pod.ResourceVersion != "" {
		rv := pod.ResourceVersion
		pre.ResourceVersion = &rv
	}
	if pre.UID != nil || pre.ResourceVersion != nil {
		delOpts.Preconditions = &pre
	}
	return delOpts
}

// logStuckPendingRecreateRetry logs, at most once per minute per Pod, that a stuck Pending
// replacement Pod was not removed yet and that status.pendingRecreatePodUID keeps the intent.
func (c *Controller) logStuckPendingRecreateRetry(t stuckPendingRecreateTarget, why string, err error) {
	if c == nil || !c.allowRateLimitedWarning("pending-recreate-retry:"+t.ns+"/"+t.smName+"/"+t.podName, time.Minute) {
		return
	}
	kv := []interface{}{"hibernaut", t.smName, "namespace", t.ns, "pod", t.podName, "pendingRecreateReason", t.reason, "why", why}
	if err != nil {
		kv = append(kv, "error", err.Error())
	}
	c.log.Info("Stuck Pending replacement pod not removed yet; status.pendingRecreatePodUID keeps the intent and the next reconcile retries", kv...)
}

// removeStuckPendingReplacementPod removes the stuck Pending replacement Pod t after the
// caller persisted the relaxed or fallback decision together with
// status.pendingRecreatePodUID, so the Pod that the workload controller creates next is
// admitted with that state (mutatePod reads Hibernaut.status live). The whole sequence runs
// on a context detached from ctx cancellation and bounded by stuckPendingRecreateTimeout, so
// a leader handover or ctx cancel cannot stop it between the disown and the delete. It
// returns the outcome and the last live Pod it read (nil when none).
//
// The deletion mechanics are keyed on the actual cause of the spurious
// Job.status.failed: the batch.kubernetes.io/job-tracking finalizer keeps a deleted
// unscheduled Pod alive long enough for PodGC (gcUnscheduledTerminating) to mark it Failed,
// and job-controller then counts it against spec.backoffLimit. A Pod that carries
// job-tracking is therefore disowned first with the two-phase disownPodMetadataOnlyIf
// (Phase 1 strips OwnerReferences and controller labels, keeps every finalizer, and stamps
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate; parent Job wakeup; watch flush;
// Phase 2 removes job-tracking) and deleted only while it is still disowned. Every other
// controller-owned Pod (StatefulSet, PyTorchJob training-operator, or any Pod without
// job-tracking) is deleted directly. Both deletes carry UID and ResourceVersion
// preconditions from a live read. A Pod without a controller owner that hibernaut never
// disowned is never deleted.
func (c *Controller) removeStuckPendingReplacementPod(ctx context.Context, t stuckPendingRecreateTarget) (stuckPendingRecreateResult, *corev1.Pod) {
	if c == nil || c.clientset == nil || t.ns == "" || t.podName == "" {
		return stuckPendingRecreateRetry, nil
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
	defer cancel()
	pods := c.clientset.CoreV1().Pods(t.ns)
	cur, err := pods.Get(rctx, t.podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return stuckPendingRecreateDone, nil
		}
		c.logStuckPendingRecreateRetry(t, "reading the Pod failed", err)
		return stuckPendingRecreateRetry, nil
	}
	if (t.podUID != "" && cur.UID != t.podUID) || cur.DeletionTimestamp != nil {
		return stuckPendingRecreateDone, cur
	}
	if podDisownedForStuckPendingRecreate(cur) {
		// An earlier, interrupted attempt already disowned it and its workload controller
		// already created the replacement, so it is deleted even if it got bound since.
		return c.deleteDisownedStuckPendingPod(rctx, t, cur.UID), cur
	}
	if metav1.GetControllerOfNoCopy(cur) == nil {
		return stuckPendingRecreateKept, cur
	}
	if cur.Status.Phase == corev1.PodSucceeded || cur.Status.Phase == corev1.PodFailed {
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if t.reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(cur, cur.UID) {
		// AntiAffinityRelaxation: kube-scheduler bound the still-owned Pod, which was the goal.
		// IncompatibleAcceleratorFallback already committed the fallback (lastSnapshotID was
		// cleared or the Hibernaut Failed), so its Pod is recreated even if it got bound.
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if t.reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(t.sm, cur, c.now()) {
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if rctx.Err() != nil {
		c.logStuckPendingRecreateRetry(t, "the bounded recreate timeout expired", rctx.Err())
		return stuckPendingRecreateRetry, cur
	}
	if !podHasJobTrackingFinalizer(cur) {
		return c.deleteStuckPendingPodDirectly(rctx, t, cur), cur
	}
	uid := cur.UID
	precondition := func(p *corev1.Pod) bool {
		if p == nil || p.UID != uid || p.DeletionTimestamp != nil {
			return false
		}
		return t.reason == pendingRecreateReasonIncompatibleAccel || stuckPendingPodIsUnscheduled(p, uid)
	}
	disowned, _, fixedIdentity := c.disownPodMetadataOnlyIf(rctx, t.ns, t.podName, uid, false, precondition, workload.DisownedReasonStuckPendingRecreate)
	if !disowned {
		latest, gErr := pods.Get(rctx, t.podName, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(gErr):
			return stuckPendingRecreateDone, nil
		case gErr != nil:
			c.logStuckPendingRecreateRetry(t, "the disown did not complete and re-reading the Pod failed", gErr)
			return stuckPendingRecreateRetry, cur
		case latest.UID != uid || latest.DeletionTimestamp != nil:
			return stuckPendingRecreateDone, latest
		case podDisownedForStuckPendingRecreate(latest):
			// Phase 1 persisted but Phase 2 did not: the Pod is already an orphan that its
			// workload controller replaced, so finish it now.
			return c.deleteDisownedStuckPendingPod(rctx, t, uid), latest
		case metav1.GetControllerOfNoCopy(latest) == nil:
			// Another actor (for example, hibernaut-agent mid-capture on preemption) disowned
			// the Pod without the stuck-pending-recreate marker; keep it undisturbed.
			return stuckPendingRecreateKept, latest
		case t.reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(latest, uid):
			latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
			return stuckPendingRecreateKept, latest
		case t.reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(t.sm, latest, c.now()):
			latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
			return stuckPendingRecreateKept, latest
		}
		latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
		c.logStuckPendingRecreateRetry(t, "the disown from its workload controller did not complete", nil)
		return stuckPendingRecreateRetry, latest
	}
	if fixedIdentity {
		// Never true for a Pod carrying job-tracking; kept so a FixedPodIdentity Pod is never orphaned.
		latest, gErr := pods.Get(rctx, t.podName, metav1.GetOptions{})
		if gErr != nil || latest.UID != uid {
			return stuckPendingRecreateRetry, cur
		}
		return c.deleteStuckPendingPodDirectly(rctx, t, latest), latest
	}
	sleepDisownWatchFlush(rctx)
	return c.deleteDisownedStuckPendingPod(rctx, t, uid), cur
}

// deleteStuckPendingPodDirectly deletes a controller-owned stuck Pending Pod that does not
// carry batch.kubernetes.io/job-tracking (StatefulSet, PyTorchJob training-operator, and
// other controllers that do no failure accounting for a deleted Pending Pod and recreate it,
// often under the same deterministic name), with UID and ResourceVersion preconditions from
// the live read pod.
func (c *Controller) deleteStuckPendingPodDirectly(ctx context.Context, t stuckPendingRecreateTarget, pod *corev1.Pod) stuckPendingRecreateResult {
	err := c.clientset.CoreV1().Pods(t.ns).Delete(ctx, pod.Name, stuckPendingPodDeleteOpts(pod, t.gracePeriodSeconds))
	if err == nil || apierrors.IsNotFound(err) {
		return stuckPendingRecreateDone
	}
	c.logStuckPendingRecreateRetry(t, "deleting the Pod failed", err)
	return stuckPendingRecreateRetry
}

// deleteDisownedStuckPendingPod deletes a stuck replacement Pod that was disowned for
// recreation. Right before every delete attempt it re-reads the Pod and re-checks that it is
// still disowned: a Pod that its workload controller re-adopted (for example, a Job
// with manualSelector whose selector labels Phase 1 does not strip) is never deleted while
// owned, and the next reconcile retries the disown. It finishes an interrupted Phase 2
// (job-tracking removal) on a best-effort basis; job-controller no longer owns the orphan,
// so it never counts it even if that finalizer is still present. The delete carries UID
// and ResourceVersion preconditions from the re-read, and the Pod is deleted even if
// kube-scheduler bound it after the disown, because its workload controller already created
// the replacement and it would otherwise run as an untracked duplicate of the workload.
func (c *Controller) deleteDisownedStuckPendingPod(ctx context.Context, t stuckPendingRecreateTarget, uid types.UID) stuckPendingRecreateResult {
	pods := c.clientset.CoreV1().Pods(t.ns)
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			c.logStuckPendingRecreateRetry(t, "the bounded recreate timeout expired", ctx.Err())
			return stuckPendingRecreateRetry
		}
		cur, err := pods.Get(ctx, t.podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return stuckPendingRecreateDone
			}
			c.logStuckPendingRecreateRetry(t, "re-reading the disowned Pod failed", err)
			return stuckPendingRecreateRetry
		}
		if (uid != "" && cur.UID != uid) || cur.DeletionTimestamp != nil {
			return stuckPendingRecreateDone
		}
		if !podDisownedForStuckPendingRecreate(cur) {
			if metav1.GetControllerOfNoCopy(cur) != nil {
				_ = c.clearStaleDisownMarkersOnOwnedPod(ctx, t.ns, t.smName, t.podName, cur.UID, cur)
			}
			c.logStuckPendingRecreateRetry(t, "the Pod was re-adopted by its workload controller after the disown, so it is not deleted while owned", nil)
			return stuckPendingRecreateRetry
		}
		if t.reason == "DisownedSweep" && sweepShouldSkipPodForHibernaut(t.sm, cur) {
			return stuckPendingRecreateKept
		}
		if podHasJobTrackingFinalizer(cur) {
			stripped := cur.DeepCopy()
			if workload.StripJobTrackingFinalizer(stripped) {
				updated, uErr := pods.Update(ctx, stripped, metav1.UpdateOptions{})
				switch {
				case uErr == nil && updated != nil:
					cur = updated
				case apierrors.IsNotFound(uErr):
					return stuckPendingRecreateDone
				case apierrors.IsConflict(uErr):
					continue
				}
			}
		}
		if !stuckPendingPodIsUnscheduled(cur, uid) {
			c.log.Info("Deleting disowned replacement pod that changed after it was disowned; its workload controller already created a replacement",
				"hibernaut", t.smName, "namespace", t.ns, "pod", t.podName, "node", cur.Spec.NodeName, "phase", string(cur.Status.Phase))
		}
		dErr := pods.Delete(ctx, t.podName, stuckPendingPodDeleteOpts(cur, t.gracePeriodSeconds))
		if dErr == nil || apierrors.IsNotFound(dErr) {
			return stuckPendingRecreateDone
		}
		if apierrors.IsConflict(dErr) {
			continue
		}
		c.logStuckPendingRecreateRetry(t, "deleting the disowned Pod failed", dErr)
		return stuckPendingRecreateRetry
	}
	c.logStuckPendingRecreateRetry(t, "the disowned Pod kept changing", nil)
	return stuckPendingRecreateRetry
}

// pendingRecreateIntent returns status.pendingRecreatePodUID and status.pendingRecreateReason.
func pendingRecreateIntent(sm *unstructured.Unstructured) (types.UID, string) {
	if sm == nil {
		return "", ""
	}
	uid, _, _ := unstructured.NestedString(sm.Object, "status", "pendingRecreatePodUID")
	reason, _, _ := unstructured.NestedString(sm.Object, "status", "pendingRecreateReason")
	return types.UID(strings.TrimSpace(uid)), strings.TrimSpace(reason)
}

// finishPendingRecreate clears status.pendingRecreatePodUID and status.pendingRecreateReason
// once res reports that the Pod was removed or intentionally kept. It re-reads the live
// Hibernaut on conflicts, never clears a newer intent recorded for another Pod, and returns
// the latest Hibernaut it observed.
func (c *Controller) finishPendingRecreate(ctx context.Context, sm *unstructured.Unstructured, podUID types.UID, res stuckPendingRecreateResult) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil || podUID == "" || res == stuckPendingRecreateRetry {
		return sm
	}
	ns, name, smUID := sm.GetNamespace(), sm.GetName(), sm.GetUID()
	c.clearPendingRecreateBackoff(ns + "/" + name)
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			latest, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil || latest == nil || (smUID != "" && latest.GetUID() != "" && latest.GetUID() != smUID) {
				return sm
			}
			cur = latest
		}
		if curUID, _ := pendingRecreateIntent(cur); curUID != podUID {
			return cur
		}
		obj := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(obj.Object, "status")
		if status == nil {
			return cur
		}
		delete(status, "pendingRecreatePodUID")
		delete(status, "pendingRecreateReason")
		_ = unstructured.SetNestedMap(obj.Object, status, "status")
		updated, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
		if err == nil && updated != nil {
			return updated
		}
		if !apierrors.IsConflict(err) {
			return cur
		}
	}
	return sm
}

// listPodsForMigrationIncludingDisowned lists the Pods of Hibernaut ns/smName including Pods
// disowned from their workload controller, which lose hibernaut.gke.io/enabled but keep (or
// are backfilled with) hibernaut.gke.io/migration. The informer byMigration index covers
// both; without it, the hibernaut.gke.io/enabled=true list is merged with a
// hibernaut.gke.io/migration=<smName> list, and either list failing fails the call.
func (c *Controller) listPodsForMigrationIncludingDisowned(ctx context.Context, ns, smName string) ([]*corev1.Pod, error) {
	ns, smName = strings.TrimSpace(ns), strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		indexer := c.podIndexer
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if indexer != nil && synced != nil && synced() {
			return c.listPodsForMigrationReadOnly(ctx, ns, smName)
		}
	}
	out, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil || c.clientset == nil {
		return out, err
	}
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration + "=" + smName})
	if err != nil {
		return nil, err
	}
	seen := make(map[types.UID]bool, len(out))
	for _, p := range out {
		if p != nil {
			seen[p.UID] = true
		}
	}
	for i := range list.Items {
		p := &list.Items[i]
		if !seen[p.UID] && podMatchesMigration(p, smName) {
			seen[p.UID] = true
			out = append(out, p)
		}
	}
	return out, nil
}

func (c *Controller) recordPendingRecreateRetryAndMaybeWarn(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, podUID types.UID, reason string) {
	if c == nil || sm == nil || podUID == "" {
		return
	}
	migKey := dm.Namespace + "/" + dm.Name
	failures, delay := c.recordPendingRecreateBackoff(migKey, sm.GetUID(), podUID, c.now())
	if failures < pendingRecreateWarnAfterFailures || !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("pending-recreate-warn:"+migKey+"/"+string(podUID), 10*time.Minute) {
		return
	}
	podName := string(podUID)
	if pod != nil && pod.Name != "" {
		podName = pod.Name
	}
	msg := fmt.Sprintf("Replacement Pod %s/%s recorded in status.pendingRecreatePodUID (%s) could not be removed after %d attempts (for example, manualSelector re-adoption or apiserver contention); backing off retries (%s next delay)",
		dm.Namespace, podName, reason, failures, delay.Round(time.Second))
	var refs []events.ObjectRef
	refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	if pod != nil && pod.Name != "" {
		refs = append(refs, events.RefFromPod(pod))
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, reasonPendingPodRecreateRetrying, msg, refs...)
}

// retryPendingRecreate resumes the stuck-Pending recreation recorded in
// status.pendingRecreatePodUID. It finds that Pod by UID among the
// migration's Pods (owned or ownerless): a Pod that is gone clears the intent immediately,
// an owned Pod that already settled as Kept (scheduled on AntiAffinityRelaxation, terminal,
// or stale on IncompatibleAcceleratorFallback) clears stale disown markers and the intent
// without waiting for retry backoff, and a Pod that still needs removal respects per-CR
// exponential backoff (2s -> 2m cap).
func (c *Controller) retryPendingRecreate(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, podUID types.UID, reason string) *unstructured.Unstructured {
	if ctx.Err() != nil {
		return sm
	}
	if dm.Completed {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
	}
	pods, err := c.listPodsForMigrationIncludingDisowned(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	var target *corev1.Pod
	for _, p := range pods {
		if p != nil && p.UID == podUID {
			target = p
			break
		}
	}
	if target == nil {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateDone)
	}
	if target.DeletionTimestamp != nil {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateDone)
	}
	now := c.now()
	if !podDisownedForStuckPendingRecreate(target) {
		if metav1.GetControllerOfNoCopy(target) == nil {
			if target.Annotations[workload.AnnotationDisownedOnPreemption] != "true" && stuckPendingPodIsUnscheduled(target, target.UID) {
				waited, _ := podUnschedulableFor(target, now, 0, true)
				c.warnStuckPendingPodNotRecreated(ctx, sm, dm, target, waited, "Pod without a controller owner", pendingRecreateConstraint(reason))
			}
			return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
		}
		if target.Status.Phase == corev1.PodSucceeded || target.Status.Phase == corev1.PodFailed ||
			(reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(target, target.UID)) ||
			(reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(sm, target, now)) {
			if ctx.Err() == nil {
				rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
				_ = c.clearStaleDisownMarkersOnOwnedPod(rctx, dm.Namespace, dm.Name, target.Name, target.UID, target)
				cancel()
			}
			return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
		}
	}
	if dm.Suspended && metav1.GetControllerOfNoCopy(target) != nil {
		// Suspension makes the workload controller delete its own active Pods; keep the
		// intent until the Pod is gone or the workload resumes.
		return sm
	}
	migKey := dm.Namespace + "/" + dm.Name
	if inBackoff, _ := c.shouldBackoffPendingRecreate(migKey, sm.GetUID(), podUID, now); inBackoff {
		return sm
	}
	if ctx.Err() != nil {
		return sm
	}
	res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, target, reason))
	switch {
	case res == stuckPendingRecreateRetry:
		c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, target), podUID, reason)
		return sm
	case res == stuckPendingRecreateDone:
		c.log.Info("Removed stuck Pending replacement pod recorded in status.pendingRecreatePodUID",
			"hibernaut", dm.Name, "namespace", dm.Namespace, "pod", target.Name, "pendingRecreateReason", reason)
	case res == stuckPendingRecreateKept && live != nil && !podRecreatableByController(live) &&
		live.Annotations[workload.AnnotationDisownedOnPreemption] != "true" && stuckPendingPodIsUnscheduled(live, live.UID):
		waited, _ := podUnschedulableFor(live, c.now(), 0, true)
		c.warnStuckPendingPodNotRecreated(ctx, sm, dm, live, waited, "Pod without a controller owner", pendingRecreateConstraint(reason))
	}
	return c.finishPendingRecreate(ctx, sm, podUID, res)
}

func pendingRecreateConstraint(reason string) string {
	if reason == pendingRecreateReasonIncompatibleAccel {
		return "incompatibleAccelerators nodeAffinity"
	}
	return "transient node anti-affinity"
}

func (c *Controller) listMigrationTaggedPodsForSweep(ctx context.Context, ns, smName string, nsCache map[string][]*corev1.Pod) ([]*corev1.Pod, error) {
	ns, smName = strings.TrimSpace(ns), strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		indexer := c.podIndexer
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if indexer != nil && synced != nil && synced() {
			return c.listPodsForMigrationReadOnly(ctx, ns, smName)
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	if nsCache != nil {
		cached, ok := nsCache[ns]
		if !ok {
			// Phase 1 of StripControllerOwnershipKeepFinalizers always sets hibernaut.gke.io/migration,
			// so listing that label once per namespace per pass avoids 2x apiserver LISTs per Hibernaut
			// when informers are not synced.
			list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration})
			if err != nil {
				return nil, err
			}
			cached = make([]*corev1.Pod, 0, len(list.Items))
			for i := range list.Items {
				cached = append(cached, &list.Items[i])
			}
			nsCache[ns] = cached
		}
		var out []*corev1.Pod
		for _, p := range cached {
			if p != nil && podMatchesMigration(p, smName) {
				out = append(out, p)
			}
		}
		return out, nil
	}
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration + "=" + smName})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if podMatchesMigration(p, smName) {
			out = append(out, p)
		}
	}
	return out, nil
}

// sweepDisownedStuckPendingPods deletes every non-terminating Pod of Hibernaut ns/smName
// that hibernaut-controller disowned in order to recreate it (it carries
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate) and that has no controller
// owner, whether or not it is bound. Its workload controller already replaced it, so it
// would otherwise hold a node or run as an untracked duplicate of the workload. This is the
// defense in depth for a recreation whose status.pendingRecreatePodUID was lost. Pods
// disowned for any other reason, or matching status.activePod or Running during an active
// inProgressSnapshotID capture, are never touched.
func (c *Controller) sweepDisownedStuckPendingPods(ctx context.Context, ns, smName string) {
	var sm *unstructured.Unstructured
	if c != nil && (c.listersReady() || c.dynClient != nil) {
		if fetched, err := c.getHibernautReadOnly(ctx, ns, smName); err == nil {
			sm = fetched
		}
	}
	c.sweepDisownedStuckPendingPodsInPass(ctx, ns, smName, sm, nil)
}

func (c *Controller) sweepDisownedStuckPendingPodsInPass(ctx context.Context, ns, smName string, sm *unstructured.Unstructured, nsCache map[string][]*corev1.Pod) {
	if c == nil || c.clientset == nil || ctx.Err() != nil {
		return
	}
	pods, err := c.listMigrationTaggedPodsForSweep(ctx, ns, smName, nsCache)
	if err != nil {
		return
	}
	for _, p := range pods {
		if ctx.Err() != nil {
			return
		}
		if p == nil || p.DeletionTimestamp != nil || !podDisownedForStuckPendingRecreate(p) {
			continue
		}
		if sweepShouldSkipPodForHibernaut(sm, p) {
			continue
		}
		t := stuckPendingRecreateTarget{ns: ns, smName: smName, podName: p.Name, podUID: p.UID, reason: "DisownedSweep", sm: sm}
		if strings.TrimSpace(p.Spec.NodeName) == "" {
			grace := int64(0)
			t.gracePeriodSeconds = &grace
		}
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
		res := c.deleteDisownedStuckPendingPod(rctx, t, p.UID)
		cancel()
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted orphaned stuck Pending replacement pod that an earlier recovery disowned; its workload controller already replaced it",
				"hibernaut", smName, "namespace", ns, "pod", p.Name, "node", p.Spec.NodeName)
		}
	}
}

// warnStuckPendingPodNotRecreated logs and emits a rate-limited Warning Event when a stuck
// Pending Pod would have to be deleted to pick up relaxed or fallback scheduling state but
// no workload controller would recreate it.
func (c *Controller) warnStuckPendingPodNotRecreated(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration, podKind, constraint string) {
	if c == nil || pod == nil {
		return
	}
	if !c.allowRateLimitedWarning("pending-pod-not-recreated:"+dm.Namespace+"/"+dm.Name+"/"+pod.Name+"/"+string(pod.UID), 10*time.Minute) {
		return
	}
	waitedStr := waited.Round(time.Second).String()
	msg := fmt.Sprintf("%s %s/%s has been Pending (Unschedulable) for %s with %s; Hibernaut does not delete it because no workload controller would recreate it, so delete and recreate the Pod manually to reschedule it",
		podKind, dm.Namespace, pod.Name, waitedStr, constraint)
	c.log.Info("Skipped deleting stuck Pending pod that no workload controller would recreate",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"pod", pod.Name,
		"waited", waitedStr,
		"constraint", constraint,
	)
	if !c.canEmitEvents() {
		return
	}
	var refs []events.ObjectRef
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	refs = append(refs, events.RefFromPod(pod))
	c.emitEvent(ctx, corev1.EventTypeWarning, reasonPendingPodNotRecreated, msg, refs...)
}

// recordAntiAffinityRelaxed persists status.antiAffinityRelaxed=true. When podUID is
// non-empty it records status.pendingRecreatePodUID (reason AntiAffinityRelaxation) in the
// same status update, before the stuck Pod is disowned or deleted, so a crash, leader
// handover, or failed call can never lose the recreation intent.
func (c *Controller) recordAntiAffinityRelaxed(ctx context.Context, sm *unstructured.Unstructured, podName string, waited time.Duration, podUID types.UID) (*unstructured.Unstructured, bool) {
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["antiAffinityRelaxed"] = true
	var msg string
	if podUID != "" {
		status["pendingRecreatePodUID"] = string(podUID)
		status["pendingRecreateReason"] = pendingRecreateReasonAntiAffinity
		msg = fmt.Sprintf("Relaxed transient node anti-affinity after %s Unschedulable while keeping incompatible nodes/accelerators hard-avoided; recreating Pending pod %s", waited.Round(time.Second), podName)
	} else {
		msg = fmt.Sprintf("Relaxed transient node anti-affinity after %s Unschedulable; Pending pod %s only prefers to avoid those nodes, so it is not recreated", waited.Round(time.Second), podName)
	}
	if phase, _, _ := unstructured.NestedString(smCopy.Object, "status", "phase"); phase == "Snapshotting" {
		status["message"] = preservePlannedFlexStartHandoffPrefix(smCopy, msg)
	} else {
		status["message"] = msg
	}
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	updated, err := c.dynClient.Resource(hibernautGVR).Namespace(sm.GetNamespace()).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
	if err != nil || updated == nil {
		return sm, false
	}
	return updated, true
}

func (c *Controller) checkPendingAntiAffinityRelaxation(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || ctx.Err() != nil {
		return sm
	}
	if podUID, reason := pendingRecreateIntent(sm); podUID != "" {
		if reason == pendingRecreateReasonIncompatibleAccel {
			return sm
		}
		return c.retryPendingRecreate(ctx, sm, dm, podUID, pendingRecreateReasonAntiAffinity)
	}
	if dm.Completed || dm.Suspended {
		return sm
	}
	incompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
	rawHostFaultNodes, _, _ := unstructured.NestedSlice(sm.Object, "status", "hostFaultRestoreNodes")
	failedNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
	preemptedNode, _, _ := unstructured.NestedString(sm.Object, "status", "preemptedNode")
	relaxed, _, _ := unstructured.NestedBool(sm.Object, "status", "antiAffinityRelaxed")
	now := c.now()
	activeHostFaultNodes := c.resolveActiveHostFaultAvoidNodes(rawHostFaultNodes, now)
	hardAvoidNodes := dedupTrimmedStrings(append(append([]string(nil), incompat...), activeHostFaultNodes...)...)
	hasTransientAvoid := len(dedupTrimmedStrings(append(failedNodes, preemptedNode)...)) > 0
	var allHostFaultNodes []string
	for _, ent := range workload.ParseHostFaultRestoreNodes(rawHostFaultNodes) {
		allHostFaultNodes = append(allHostFaultNodes, ent.Node)
	}
	hasExpiredHostFault := len(dedupTrimmedStrings(allHostFaultNodes...)) > len(activeHostFaultNodes)
	if !hasTransientAvoid && !relaxed && !hasExpiredHostFault {
		return sm
	}
	relaxAfter := c.effectiveAntiAffinityRelaxAfter()
	if relaxAfter <= 0 {
		return sm
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	standaloneWorkload := cmp.Or(strings.TrimSpace(dm.WorkloadKind), strings.TrimSpace(specKind)) == workload.KindPod
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	for _, p := range pods {
		if ctx.Err() != nil {
			return sm
		}
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodPending || strings.TrimSpace(p.Spec.NodeName) != "" {
			continue
		}
		if !podMatchesMigration(p, dm.Name) || podDisownedForStuckPendingRecreate(p) {
			continue
		}
		unschedDur, isUnsched := podUnschedulableFor(p, now, relaxAfter, false)
		if !isUnsched {
			continue
		}
		if !podHasRelaxableHardHostnameAntiAffinity(p, hardAvoidNodes) {
			// this release injects failedRestoreNodes and preemptedNode
			// avoidance as preferred terms only, and a preferred term never makes a Pod
			// Unschedulable, so recreating this Pod cannot help. Leave it alone and only record
			// the relaxation, so later replacement Pods are admitted without that preference.
			if !relaxed && hasTransientAvoid {
				if updated, ok := c.recordAntiAffinityRelaxed(ctx, sm, p.Name, unschedDur, ""); ok {
					sm, relaxed = updated, true
				}
			}
			continue
		}
		livePod, gErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if gErr != nil || !stuckPendingPodIsUnscheduled(livePod, p.UID) {
			return sm
		}
		if !podRecreatableByController(livePod) {
			podDesc := "Pod without a controller owner"
			if standaloneWorkload {
				podDesc = "Standalone workload-key Pod"
			}
			c.warnStuckPendingPodNotRecreated(ctx, sm, dm, livePod, unschedDur, podDesc, "transient node anti-affinity")
			return sm
		}
		// Keep status.incompatibleRestoreNodes and status.incompatibleAccelerators intact
		// as hard RequiredDuringSchedulingIgnoredDuringExecution constraints; only relax transient
		// failedRestoreNodes and preemptedNode avoidance. The relaxation and the recreation
		// intent are persisted in one status update before the Pod is disowned or deleted:
		// job-controller creates the replacement right after Phase 1, and mutatePod reads
		// Hibernaut.status live when admitting it.
		updated, ok := c.recordAntiAffinityRelaxed(ctx, sm, livePod.Name, unschedDur, livePod.UID)
		if !ok {
			return sm
		}
		sm = updated
		res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, livePod, pendingRecreateReasonAntiAffinity))
		if res == stuckPendingRecreateRetry {
			c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, livePod), livePod.UID, pendingRecreateReasonAntiAffinity)
			return sm
		}
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted stuck Pending replacement pod after relaxing transient node anti-affinity",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", livePod.Name,
				"waited", unschedDur.Round(time.Second).String(),
			)
		}
		return c.finishPendingRecreate(ctx, sm, livePod.UID, res)
	}
	return sm
}

func podHasHardIncompatibleAcceleratorAntiAffinity(p *corev1.Pod) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "cloud.google.com/gke-accelerator" && expr.Operator == corev1.NodeSelectorOpNotIn && len(expr.Values) > 0 {
				return true
			}
		}
	}
	return false
}

// podHasHardHostnameNotInCovering reports whether every required nodeSelectorTerm on p
// excludes all non-empty hostnames in nodes via kubernetes.io/hostname NotIn expressions.
func podHasHardHostnameNotInCovering(p *corev1.Pod, nodes []string) bool {
	if p == nil || len(nodes) == 0 || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	terms := p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		return false
	}
	required := dedupTrimmedStrings(nodes...)
	if len(required) == 0 {
		return false
	}
	for _, term := range terms {
		excluded := make(map[string]struct{}, len(required))
		for _, expr := range term.MatchExpressions {
			if expr.Key != "kubernetes.io/hostname" || expr.Operator != corev1.NodeSelectorOpNotIn {
				continue
			}
			for _, v := range expr.Values {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					excluded[trimmed] = struct{}{}
				}
			}
		}
		for _, node := range required {
			if _, ok := excluded[node]; !ok {
				return false
			}
		}
	}
	return true
}

func (c *Controller) checkPendingIncompatibleAcceleratorFallback(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || ctx.Err() != nil {
		return sm
	}
	// A committed fallback whose Pod removal did not finish is retried on every
	// reconcile, even after the fallback cleared incompatibleAccelerators or Failed the
	// Hibernaut.
	if podUID, reason := pendingRecreateIntent(sm); podUID != "" {
		if reason != pendingRecreateReasonIncompatibleAccel {
			return sm
		}
		return c.retryPendingRecreate(ctx, sm, dm, podUID, reason)
	}
	if dm.Completed || dm.Suspended {
		return sm
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	standaloneWorkload := cmp.Or(strings.TrimSpace(dm.WorkloadKind), strings.TrimSpace(specKind)) == workload.KindPod
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if curPhase == "Completed" || curPhase == "Failed" {
		return sm
	}
	rawIncompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
	incompatAccels := dedupTrimmedStrings(rawIncompat...)
	rawIncompatNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
	incompatNodes := dedupTrimmedStrings(rawIncompatNodes...)
	if len(incompatAccels) == 0 && len(incompatNodes) == 0 {
		return sm
	}
	cpuNodeFallback := len(incompatAccels) == 0 && len(incompatNodes) > 0
	timeout := c.effectiveIncompatibleAccelPendingTimeout()
	if timeout <= 0 {
		return sm
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	now := c.now()
	for _, p := range pods {
		if ctx.Err() != nil {
			return sm
		}
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodPending || strings.TrimSpace(p.Spec.NodeName) != "" {
			continue
		}
		if !podMatchesMigration(p, dm.Name) || podDisownedForStuckPendingRecreate(p) {
			continue
		}
		restoreFrom := strings.TrimSpace(p.Annotations[annRestoreFrom])
		if restoreFrom == "" || strings.HasPrefix(restoreFrom, pendingRestorePrefix) {
			continue
		}
		if cpuNodeFallback {
			if workload.PodRequestsGPUs(p) || !podHasHardHostnameNotInCovering(p, incompatNodes) {
				continue
			}
		} else if !podHasHardIncompatibleAcceleratorAntiAffinity(p) {
			continue
		}
		unschedDur, isUnsched := podUnschedulableFor(p, now, timeout, true)
		if !isUnsched {
			continue
		}

		livePod, pErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if pErr != nil || !stuckPendingPodIsUnscheduled(livePod, p.UID) {
			return sm
		}
		liveRestoreFrom := strings.TrimSpace(livePod.Annotations[annRestoreFrom])
		if liveRestoreFrom == "" || strings.HasPrefix(liveRestoreFrom, pendingRestorePrefix) {
			return sm
		}
		if cpuNodeFallback {
			if workload.PodRequestsGPUs(livePod) || !podHasHardHostnameNotInCovering(livePod, incompatNodes) {
				return sm
			}
		} else if !podHasHardIncompatibleAcceleratorAntiAffinity(livePod) {
			return sm
		}
		// Decide before mutating Hibernaut.status whether the stuck Pod can
		// be recreated at all; a standalone workload-key Pod or any other Pod without a
		// controller owner would never come back.
		if !podRecreatableByController(livePod) {
			podDesc := "Pod without a controller owner"
			if standaloneWorkload {
				podDesc = "Standalone workload-key Pod"
			}
			affinityDesc := "incompatibleAccelerators nodeAffinity"
			if cpuNodeFallback {
				affinityDesc = "incompatibleRestoreNodes nodeAffinity"
			}
			c.warnStuckPendingPodNotRecreated(ctx, sm, dm, livePod, unschedDur, podDesc, affinityDesc)
			return sm
		}

		origUID := sm.GetUID()
		liveSM, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
		if gErr != nil || liveSM == nil {
			return sm
		}
		if hibernautUIDChanged(origUID, liveSM.GetUID()) {
			return liveSM
		}
		if liveUID, _ := pendingRecreateIntent(liveSM); liveUID != "" {
			return liveSM
		}
		livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
		if livePhase == "Completed" || livePhase == "Failed" {
			return liveSM
		}
		liveRawIncompat, _, _ := unstructured.NestedStringSlice(liveSM.Object, "status", "incompatibleAccelerators")
		liveIncompatAccels := dedupTrimmedStrings(liveRawIncompat...)
		liveRawIncompatNodes, _, _ := unstructured.NestedStringSlice(liveSM.Object, "status", "incompatibleRestoreNodes")
		liveIncompatNodes := dedupTrimmedStrings(liveRawIncompatNodes...)
		if cpuNodeFallback {
			if len(liveIncompatAccels) != 0 || len(liveIncompatNodes) == 0 || !podHasHardHostnameNotInCovering(livePod, liveIncompatNodes) {
				return liveSM
			}
		} else if len(liveIncompatAccels) == 0 {
			return liveSM
		}
		targetAccel, _, _ := unstructured.NestedString(liveSM.Object, "status", "targetAccelerator")
		targetAccel = strings.TrimSpace(targetAccel)
		accelDesc := "compatible accelerator"
		if targetAccel != "" {
			accelDesc = fmt.Sprintf("matching targetAccelerator %q", targetAccel)
		}

		effectiveFB := dm.FallbackPolicy
		if effectiveFB == "" {
			effectiveFB, _, _ = unstructured.NestedString(liveSM.Object, "spec", "fallbackPolicy")
		}
		if livePod.Annotations != nil && strings.TrimSpace(livePod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
			effectiveFB = strings.TrimSpace(livePod.Annotations[workload.AnnotationFallbackPolicy])
		}
		isFailClosed := workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail

		var refs []events.ObjectRef
		refs = append(refs, events.RefFromUnstructured(liveSM, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		if livePod.Name != "" {
			refs = append(refs, events.RefFromPod(livePod))
		}
		var ownerRef events.ObjectRef
		if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
			ownerRef = events.ObjectRef{
				APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(dm.WorkloadKind)),
				Kind:       dm.WorkloadKind,
				Namespace:  dm.Namespace,
				Name:       dm.WorkloadName,
				UID:        dm.OwnerUID,
			}
			refs = append(refs, ownerRef)
		} else if ctrlRef := metav1.GetControllerOfNoCopy(livePod); ctrlRef != nil && ctrlRef.Name != "" && ctrlRef.Kind != "" {
			ownerRef = events.ObjectRef{
				APIVersion: cmp.Or(ctrlRef.APIVersion, "v1"),
				Kind:       ctrlRef.Kind,
				Namespace:  dm.Namespace,
				Name:       ctrlRef.Name,
				UID:        ctrlRef.UID,
			}
			refs = append(refs, ownerRef)
		}

		smCopy := liveSM.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		nowStr := now.UTC().Format(time.RFC3339)
		// Record the recreation intent in the same status update that commits the
		// fallback, before the Pod is disowned or deleted.
		status["pendingRecreatePodUID"] = string(livePod.UID)
		status["pendingRecreateReason"] = pendingRecreateReasonIncompatibleAccel

		if isFailClosed {
			msg := fmt.Sprintf("Warm-restore replacement Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleAccelerators [%s] and no schedulable %s capacity; transitioning to Failed under fallbackPolicy=Fail",
				dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatAccels, ", "), accelDesc)
			failReason := failureReasonIncompatibleAccelUnschedulable
			if cpuNodeFallback {
				msg = fmt.Sprintf("Warm-restore replacement 0-GPU Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleRestoreNodes [%s] and no schedulable compatible CPU node; transitioning to Failed under fallbackPolicy=Fail",
					dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatNodes, ", "))
				failReason = failureReasonIncompatibleRestoreNodeUnschedulable
				status["restoreAttempts"] = int64(0)
				status["restoreInterruptions"] = int64(0)
				status["incompatibleRestoreNodes"] = []interface{}{}
			}
			status["phase"] = "Failed"
			status["failureReason"] = failReason
			status["message"] = msg
			status["activePod"] = ""
			status["activePodUID"] = ""
			status["targetNode"] = ""
			status["currentNode"] = ""
			status["lastTransitionTime"] = nowStr
			status["lastRestoreFailureTime"] = nowStr
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			if uErr != nil || updated == nil {
				return liveSM
			}
			if hibernautUIDChanged(origUID, updated.GetUID()) {
				return updated
			}
			sm = updated
			c.recordFailedSnapshotProtection(sm, now)
			eventReason := reasonIncompatibleAcceleratorFallback
			if cpuNodeFallback {
				eventReason = failureReasonIncompatibleRestoreNodeUnschedulable
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, eventReason, msg, refs...)
			if live, stop := c.syncWorkloadStateToGCSChecked(ctx, sm, origUID, dm.LogicalKey); stop && (live == nil || hibernautUIDChanged(origUID, live.GetUID())) {
				return live
			}
		} else {
			// Persist abandoned snapshot IDs + expiry atomically in
			// Hibernaut.status before clearing status.lastSnapshotID / previousSnapshotID so
			// failedSnapshotProtectedTill survives controller leader failover without trusting CR annotations.
			abandTTL := c.effectiveFailedSnapshotTTL()
			if abandTTL > 0 {
				abandExp := now.Add(abandTTL)
				if expFromStatus, okExp := failedSnapshotExpiryFromHibernaut(liveSM, abandTTL); okExp && expFromStatus.After(abandExp) {
					abandExp = expFromStatus
				}
				if abandCSV := buildAbandonedSnapshotsAnnotationForSM(liveSM, abandExp, now); abandCSV != "" {
					status["abandonedSnapshots"] = abandCSV
				}
			}
			c.recordFailedSnapshotProtection(liveSM, now)
			coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
			msg := fmt.Sprintf("Warm-restore replacement Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleAccelerators [%s] and no schedulable %s capacity; clearing incompatibleAccelerators and falling back to step-0 ColdRestart",
				dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatAccels, ", "), accelDesc)
			coldRestartReason := reasonIncompatibleAcceleratorFallback
			if cpuNodeFallback {
				msg = fmt.Sprintf("Warm-restore replacement 0-GPU Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleRestoreNodes [%s] and no schedulable compatible CPU node; clearing incompatibleRestoreNodes and falling back to step-0 ColdRestart",
					dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatNodes, ", "))
				coldRestartReason = failureReasonIncompatibleRestoreNodeUnschedulable
				status["restoreAttempts"] = int64(0)
				status["restoreInterruptions"] = int64(0)
			}
			status["phase"] = "Migrating (ColdRestart)"
			status["coldRestartCount"] = coldCount + 1
			status["activePod"] = ""
			status["activePodUID"] = ""
			status["targetNode"] = ""
			status["currentNode"] = ""
			delete(status, "targetAccelerator")
			status["incompatibleAccelerators"] = []interface{}{}
			status["incompatibleRestoreNodes"] = []interface{}{}
			status["failedRestoreNodes"] = []interface{}{}
			status["antiAffinityRelaxed"] = false
			status["lastSnapshotID"] = ""
			status["snapshotBucket"] = ""
			status["lastSnapshotCreatedAt"] = ""
			status["previousSnapshotID"] = ""
			status["previousSnapshotBucket"] = ""
			status["previousSnapshotCreatedAt"] = ""
			status["restoreTargetSnapshotID"] = ""
			status["exhaustedSnapshotID"] = ""
			status["activeRestoreSnapshotID"] = ""
			status["lastColdRestartReason"] = coldRestartReason
			status["message"] = msg
			status["lastTransitionTime"] = nowStr
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			if uErr != nil || updated == nil {
				return liveSM
			}
			if hibernautUIDChanged(origUID, updated.GetUID()) {
				return updated
			}
			sm = updated
			c.recordFailedSnapshotProtection(sm, now)
			metrics.Default().RecordColdRestart("compat")
			eventReason := reasonIncompatibleAcceleratorFallback
			if cpuNodeFallback {
				eventReason = failureReasonIncompatibleRestoreNodeUnschedulable
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, eventReason, msg, refs...)
			var coldRefs []events.ObjectRef
			coldRefs = append(coldRefs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			if ownerRef.Name != "" {
				coldRefs = append(coldRefs, ownerRef)
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonColdRestartFallback, msg, coldRefs...)
			if live, stop := c.syncWorkloadStateToGCSChecked(ctx, sm, origUID, dm.LogicalKey); stop && (live == nil || hibernautUIDChanged(origUID, live.GetUID())) {
				return live
			}
		}

		// Hibernaut.status (Failed, or ColdRestart with cleared incompatibleAccelerators) and the
		// recreation intent are persisted above, before removeStuckPendingReplacementPod
		// disowns or deletes the Pod, so the replacement Pod that the workload controller
		// creates is admitted with them.
		res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, livePod, pendingRecreateReasonIncompatibleAccel))
		if res == stuckPendingRecreateRetry {
			c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, livePod), livePod.UID, pendingRecreateReasonIncompatibleAccel)
			return sm
		}
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted stuck Pending replacement pod after IncompatibleAcceleratorFallback",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", livePod.Name,
				"fallbackPolicy", workload.NormalizeFallbackPolicy(effectiveFB),
				"waited", unschedDur.Round(time.Second).String(),
			)
		}
		return c.finishPendingRecreate(ctx, sm, livePod.UID, res)
	}
	return sm
}
