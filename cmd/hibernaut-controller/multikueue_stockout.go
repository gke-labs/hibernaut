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
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) isNodeReachableForRunningPod(ctx context.Context, nodeName string, unknownThreshold time.Duration) bool {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" || c == nil || c.clientset == nil {
		return true
	}
	node := c.getCachedNode(nodeName)
	if node == nil {
		var err error
		node, err = c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return !apierrors.IsNotFound(err)
		}
	}
	now := c.now()
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			if cond.Status == corev1.ConditionUnknown {
				if cond.LastTransitionTime.IsZero() {
					return false
				}
				return now.Sub(cond.LastTransitionTime.Time) < unknownThreshold
			}
			return true
		}
	}
	return true
}

// reconcileDeadNodePods force-cleans lingering managed Pods (especially FixedPodIdentity
// StatefulSet pods that cannot recreate <name>-<ord> until the old Pod object disappears)
// when their assigned Spot VM is confirmed dead (Node NotFound or NodeReady=Unknown >= 20s) and
// their companion Hibernaut CR has already transitioned to Migrating or Restoring ((1)).
func (c *Controller) reconcileDeadNodePods(ctx context.Context, desired map[string]desiredMigration) {
	if c == nil || c.clientset == nil || c.dynClient == nil || len(c.lastManagedPods) == 0 {
		return
	}
	for i := range c.lastManagedPods {
		p := &c.lastManagedPods[i]
		if p.Annotations[workload.AnnotationBypassed] == "true" ||
			p.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		nodeName := strings.TrimSpace(p.Spec.NodeName)
		if nodeName == "" {
			continue
		}
		// Deployment Pods never have fixed pod identity, so skip RS-owned Pods on reachable
		// nodes before resolving their owning Deployment.
		if _, hasRS := workload.FindControllerOwnerRef(p, workload.KindReplicaSet); hasRS {
			if c.isNodeReachableForRunningPod(ctx, nodeName, 20*time.Second) {
				continue
			}
		}
		target, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, p)
		if !ok {
			continue
		}
		unreachThreshold := 20 * time.Second
		if target.FixedPodIdentity {
			// Require >= 60s node unreachability or NodeNotFound before force-deleting
			// FixedPodIdentity StatefulSet pods so brief kubelet heartbeats never split-brain ordinals.
			unreachThreshold = 60 * time.Second
		}
		if c.isNodeReachableForRunningPod(ctx, nodeName, unreachThreshold) {
			continue
		}
		dm, exists := desired[p.Namespace+"/"+target.HibernautName]
		if !exists || dm.Suspended || dm.Completed {
			continue
		}
		sm, err := c.getHibernautReadOnly(ctx, p.Namespace, target.HibernautName)
		if err != nil || sm == nil {
			continue
		}
		phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if phase == "Migrating" || phase == "Migrating (ColdRestart)" || phase == "Restoring" {
			// For FixedPodIdentity (StatefulSet) pods in Restoring phase, never
			// force-delete with GracePeriodSeconds: 0 solely because NodeReady=Unknown >= 60s
			// unless the Node object is deleted or bears a confirmed GCE preemption/shutdown
			// condition or taint, preventing dual-ordinal split-brain during transient partitions.
			if target.FixedPodIdentity && phase == "Restoring" && !c.isNodeDeletedOrConfirmedPreempted(ctx, nodeName) {
				continue
			}
			if !podRecreatableByController(p) {
				continue
			}
			c.log.Info("Cleaning up lingering Pod on dead unreachable node so replacement Pod can start",
				"pod", p.Name, "namespace", p.Namespace, "deadNode", nodeName, "hibernaut", target.HibernautName, "phase", phase)
			c.disownAndDeletePod(ctx, p.Namespace, p.Name)
		}
	}
}

func (c *Controller) isNodeDeletedOrConfirmedPreempted(ctx context.Context, nodeName string) bool {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" || c == nil || c.clientset == nil {
		return false
	}
	node, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return apierrors.IsNotFound(err)
	}
	if node == nil || node.DeletionTimestamp != nil {
		return true
	}
	for _, cond := range node.Status.Conditions {
		ctLower := strings.ToLower(strings.TrimSpace(string(cond.Type)))
		reasonLower := strings.ToLower(strings.TrimSpace(cond.Reason))
		if cond.Status == corev1.ConditionTrue && (strings.Contains(ctLower, "preempt") ||
			strings.Contains(ctLower, "shutdown") ||
			strings.Contains(ctLower, "shuttingdown") ||
			strings.Contains(ctLower, "terminat") ||
			strings.Contains(ctLower, "maintenance")) {
			return true
		}
		if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue &&
			(strings.Contains(reasonLower, "preempt") || strings.Contains(reasonLower, "shutdown") || strings.Contains(reasonLower, "terminat")) {
			return true
		}
	}
	for _, taint := range node.Spec.Taints {
		tk := strings.ToLower(strings.TrimSpace(taint.Key))
		if tk == "cloud.google.com/impending-node-termination" ||
			tk == "cloud.google.com/gke-spot-termination" ||
			tk == "cloud.google.com/gke-preempted" ||
			tk == "node.kubernetes.io/out-of-service" ||
			tk == "hibernaut.gke.io/node-preempted" ||
			tk == "karpenter.sh/disrupted" ||
			strings.Contains(tk, "preempt") ||
			strings.Contains(tk, "shutdown") ||
			strings.Contains(tk, "impending-node-termination") {
			return true
		}
	}
	if node.Labels != nil {
		if node.Labels["hibernaut.gke.io/preempted"] == "true" || node.Labels["cloud.google.com/gke-nodepool-preempted"] == "true" {
			return true
		}
	}
	if node.Annotations != nil && node.Annotations["hibernaut.gke.io/preempted"] == "true" {
		return true
	}
	return false
}

func hasCrossClusterMetadata(labels, annotations map[string]string) bool {
	if labels != nil {
		if strings.EqualFold(strings.TrimSpace(labels[workload.LabelCrossCluster]), "true") ||
			strings.TrimSpace(labels[workload.LabelKueueMultiKueueOrigin]) != "" {
			return true
		}
	}
	if annotations != nil {
		if strings.EqualFold(strings.TrimSpace(annotations[workload.AnnotationCrossCluster]), "true") ||
			strings.TrimSpace(annotations[workload.LabelKueueMultiKueueOrigin]) != "" {
			return true
		}
	}
	return false
}

func isCrossClusterOrMultiKueueMigration(dm desiredMigration) bool {
	return dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
}

func (c *Controller) resolveEffectiveStockoutTimeout(dm desiredMigration) (time.Duration, bool) {
	rawDur := strings.TrimSpace(dm.Annotations[workload.AnnotationStockoutEvict])
	if rawDur != "" {
		if rawDur == "0" || rawDur == "0s" || strings.EqualFold(rawDur, "false") || strings.EqualFold(rawDur, "off") || strings.EqualFold(rawDur, "disabled") {
			return 0, false
		}
		if strings.EqualFold(rawDur, "true") {
			if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
				return c.defaultCrossClusterStockoutEvict, true
			}
			return defaultCrossClusterStockoutEvictAfter, true
		}
		if strings.EqualFold(rawDur, "auto") {
			if c != nil && c.defaultCrossClusterStockoutEvictDisable {
				return 0, false
			}
			if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
				return c.defaultCrossClusterStockoutEvict, true
			}
			return defaultCrossClusterStockoutEvictAfter, true
		}
		timeout, err := time.ParseDuration(rawDur)
		if err != nil || timeout <= 0 {
			return 0, false
		}
		return timeout, true
	}
	if !isCrossClusterOrMultiKueueMigration(dm) {
		return 0, false
	}
	if c != nil && c.defaultCrossClusterStockoutEvictDisable {
		return 0, false
	}
	if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
		return c.defaultCrossClusterStockoutEvict, true
	}
	return defaultCrossClusterStockoutEvictAfter, true
}

func hasKueueQueueOrPrebuiltLabel(dm desiredMigration) bool {
	return strings.TrimSpace(dm.Labels[workload.LabelKueueQueueName]) != "" ||
		strings.TrimSpace(dm.Annotations[workload.LabelKueueQueueName]) != "" ||
		strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload]) != ""
}

func hasKueueWorkloadMetadata(dm desiredMigration) bool {
	return hasKueueQueueOrPrebuiltLabel(dm) ||
		strings.TrimSpace(dm.Labels[workload.LabelKueuePodGroupName]) != ""
}

// kueueMatchView returns a copy of dm with match-only Kueue owner identity
// applied (used for multi-group LWS leaders so CR ownerReferences stay on the
// StatefulSet while Kueue Workload matching checks the owning LeaderWorkerSet).
func kueueMatchView(dm desiredMigration) desiredMigration {
	if dm.KueueOwnerKind == "" && dm.KueueOwnerName == "" && dm.KueueOwnerUID == "" {
		return dm
	}
	out := dm
	if dm.KueueOwnerKind != "" {
		out.OwnerKind = dm.KueueOwnerKind
	}
	if dm.KueueOwnerName != "" {
		out.OwnerName = dm.KueueOwnerName
	}
	out.OwnerUID = dm.KueueOwnerUID
	return out
}

// kueueParentMatchView returns a match-only copy of dm targeting the verified
// parent root (TrainJob for a TrainJob-owned JobSet, or LeaderWorkerSet for a
// single-group LWS leader) without replacing the child owner identity.
func kueueParentMatchView(dm desiredMigration) (desiredMigration, bool) {
	if dm.KueueParentOwnerKind == "" && dm.KueueParentOwnerName == "" && dm.KueueParentOwnerUID == "" {
		return desiredMigration{}, false
	}
	out := dm
	out.KueueOwnerKind = ""
	out.KueueOwnerName = ""
	out.KueueOwnerUID = ""
	out.KueueParentOwnerKind = ""
	out.KueueParentOwnerName = ""
	out.KueueParentOwnerUID = ""
	if dm.KueueParentOwnerKind != "" {
		out.WorkloadKind = dm.KueueParentOwnerKind
		out.OwnerKind = dm.KueueParentOwnerKind
	}
	if dm.KueueParentOwnerName != "" {
		out.WorkloadName = dm.KueueParentOwnerName
		out.OwnerName = dm.KueueParentOwnerName
	}
	out.OwnerUID = dm.KueueParentOwnerUID
	return out, true
}

func stockoutMatchMigrationForPod(dm desiredMigration, pod *corev1.Pod) desiredMigration {
	if !dm.MultiGroupLWS || pod == nil {
		return dm
	}
	out := dm
	if out.ActivePodUID == "" && pod.UID != "" {
		out.ActivePodUID = pod.UID
	}
	if pg := strings.TrimSpace(pod.Labels[workload.LabelKueuePodGroupName]); pg != "" &&
		strings.TrimSpace(out.Labels[workload.LabelKueuePodGroupName]) != pg {
		lbls := maps.Clone(out.Labels)
		if lbls == nil {
			lbls = make(map[string]string, 1)
		}
		lbls[workload.LabelKueuePodGroupName] = pg
		out.Labels = lbls
	}
	return out
}

func (c *Controller) hasMatchingKueueWorkload(ctx context.Context, dm desiredMigration) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	return c.matchKueueWorkloads(ctx, dm).state == kueueMatchStateMatch
}

func (c *Controller) hasMultiKueueOriginWorkload(ctx context.Context, dm desiredMigration) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	res := c.matchKueueWorkloads(ctx, dm)
	if res.state != kueueMatchStateMatch {
		return false
	}
	for _, wl := range res.matches {
		if strings.TrimSpace(wl.GetLabels()[workload.LabelKueueMultiKueueOrigin]) != "" {
			return true
		}
	}
	return false
}

func smIsCrossCluster(sm *unstructured.Unstructured) bool {
	if sm == nil {
		return false
	}
	if cc, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster"); cc {
		return true
	}
	return hasCrossClusterMetadata(sm.GetLabels(), sm.GetAnnotations())
}

func (c *Controller) emitStockoutAnnotationIgnoredOnce(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod) {
	if c == nil {
		return
	}
	warnKey := fmt.Sprintf("stockout-ignored:%s/%s/%s", dm.Namespace, cmp.Or(dm.WorkloadKind, "Workload"), cmp.Or(dm.WorkloadName, dm.Name))
	if !c.allowRateLimitedWarning(warnKey, 1*time.Hour) {
		return
	}
	msg := fmt.Sprintf("Annotation %s is ignored because no Kueue Workload manages %s %s/%s; %s applies only to MultiKueue / cross-cluster Kueue workloads",
		workload.AnnotationStockoutEvict,
		cmp.Or(dm.WorkloadKind, "Workload"),
		dm.Namespace,
		cmp.Or(dm.WorkloadName, dm.Name),
		workload.AnnotationStockoutEvict,
	)
	c.log.Info("Ignoring stockout-evict-after annotation on non-Kueue workload (rate-limited 1h)",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"workloadKind", dm.WorkloadKind,
		"workloadName", dm.WorkloadName,
	)
	if c.canEmitEvents() {
		var refs []events.ObjectRef
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		if sm != nil {
			refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if dm.WorkloadName != "" {
			refs = append(refs, events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID})
		}
		c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStockoutAnnotationIgnored, msg, refs...)
	}
}

func (c *Controller) checkStockoutFailover(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) {
	_ = c.checkStockoutFailoverChecked(ctx, sm, dm)
}

func (c *Controller) checkStockoutFailoverChecked(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) bool {
	if dm.Suspended || dm.Completed {
		return false
	}
	timeout, ok := c.resolveEffectiveStockoutTimeout(dm)
	if !ok || timeout <= 0 {
		return false
	}
	if strings.TrimSpace(dm.Annotations[workload.AnnotationStockoutEvict]) != "" &&
		!hasKueueWorkloadMetadata(dm) && !dm.MultiGroupLWS && !c.hasMatchingKueueWorkload(ctx, dm) {
		c.emitStockoutAnnotationIgnoredOnce(ctx, sm, dm, nil)
		return false
	}
	if sm != nil {
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if curPhase == "Suspended" || curPhase == "Snapshotting" || curPhase == "Failed" || strings.TrimSpace(inProg) != "" {
			return false
		}
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return false
	}
	for _, p := range pods {
		if p == nil {
			continue
		}
		t, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, p)
		if !ok || t.HibernautName != dm.Name {
			continue
		}
		if p.Status.Phase != corev1.PodPending {
			continue
		}
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
				if !cond.LastTransitionTime.IsZero() && time.Since(cond.LastTransitionTime.Time) >= timeout {
					return c.evictWorkloadOnStockoutChecked(ctx, sm, dm, p.DeepCopy(), time.Since(cond.LastTransitionTime.Time))
				}
			}
		}
	}
	return false
}

func (c *Controller) evictWorkloadOnStockout(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration) {
	_ = c.evictWorkloadOnStockoutChecked(ctx, sm, dm, pod, waited)
}

func (c *Controller) evictWorkloadOnStockoutChecked(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration) bool {
	stockoutMsg := fmt.Sprintf("Regional Spot capacity stockout after %s; suspending workload for MultiKueue failover", waited.Round(time.Second))

	// Only evict workloads managed by a Kueue Workload CR. Never fall back to raw
	// spec.suspend=true on non-Kueue workloads because nothing would ever resume them,
	// which would permanently wedge plain annotated Jobs/JobSets/PyTorchJobs in Suspended.
	// Omit status.requeueState.requeueAt for single-cluster Kueue workloads and when the
	// LocalQueue stopPolicy=Hold mechanism is enabled, so UpdateStatus does not assign
	// field-manager ownership of requeueAt to hibernaut-controller against Kueue SSA.
	matchDM := stockoutMatchMigrationForPod(dm, pod)
	isCrossCluster := isCrossClusterOrMultiKueueMigration(matchDM) || c.hasMultiKueueOriginWorkload(ctx, matchDM) || smIsCrossCluster(sm)
	var origUID types.UID
	var origLastSnap, smMigKey string
	if sm != nil {
		origUID = sm.GetUID()
		origLastSnap, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		origLastSnap = strings.TrimSpace(origLastSnap)
		smMigKey = cmp.Or(hibernautMigKey(sm), dm.Namespace+"/"+dm.Name)
	}
	gotLiveSM := false
	if sm != nil && (isCrossCluster || c.currentGCSClient() != nil) {
		if c.dynClient != nil {
			preEntry, hadPreEntry := c.getPendingNewSnapshotCommit(smMigKey)
			liveSM, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					c.clearContradictedPendingNewSnapshotCommit(smMigKey, origUID, preEntry, hadPreEntry, "")
					return true
				}
				if isCrossCluster {
					c.log.Error(gErr, "Deferring voluntary cross-cluster stockout eviction because live Hibernaut GET failed",
						"hibernaut", sm.GetName(), "namespace", dm.Namespace)
					return false
				}
			} else if liveSM == nil {
				if isCrossCluster {
					return false
				}
			} else {
				liveUID := liveSM.GetUID()
				if hibernautUIDChanged(origUID, liveUID) {
					c.clearContradictedPendingNewSnapshotCommit(smMigKey, origUID, preEntry, hadPreEntry, "")
					c.log.Info("Aborting voluntary stockout eviction because Hibernaut UID changed",
						"hibernaut", sm.GetName(), "namespace", dm.Namespace,
						"expectedUID", string(origUID), "liveUID", string(liveUID))
					return true
				}
				liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
				liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
				if origLastSnap != "" && strings.TrimSpace(liveLast) == "" {
					c.clearContradictedPendingNewSnapshotCommit(smMigKey, origUID, preEntry, hadPreEntry, liveInProg)
				}
				if isCrossCluster || smIsCrossCluster(liveSM) {
					isCrossCluster = true
					livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
					if livePhase == "Suspended" || livePhase == "Snapshotting" || livePhase == "Failed" || livePhase == "Completed" || strings.TrimSpace(liveInProg) != "" {
						return false
					}
				}
				sm = liveSM
				gotLiveSM = true
			}
		} else if isCrossCluster {
			return false
		}
	}
	includeRequeueBackoff := c != nil && !c.multiKueueStockoutHoldEnabled && isCrossCluster
	if sm != nil {
		liveLastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		liveLastSnap = strings.TrimSpace(liveLastSnap)
		livePrevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		livePrevSnap = strings.TrimSpace(livePrevSnap)
		nowSync := c.now()
		gcs := c.currentGCSClient()
		hasSigningKey := gcs != nil && len(gcs.ManifestHMACKey) > 0
		hasPendingSlot := isCrossCluster && hasSigningKey && workloadStateSlotSignature(sm, nowSync) != ""
		if isCrossCluster && (liveLastSnap != "" || hasPendingSlot) {
			keyToCheck := strings.TrimSpace(dm.LogicalKey)
			var crKey string
			var keyOK bool
			if keyToCheck != "" {
				crKey, keyOK = validatedCRLogicalKey(sm, keyToCheck)
				keyOK = keyOK && crKey == keyToCheck
			} else {
				keyToCheck, keyOK = validatedCRLogicalKey(sm, "")
				crKey = keyToCheck
			}
			if !keyOK {
				if crKey == "" {
					raw, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
					crKey = strings.TrimSpace(raw)
				}
				if c.allowRateLimitedWarning("workload-state-sync:"+smMigKey+"/stockout-key-mismatch", 10*time.Minute) {
					c.log.Info("Deferring voluntary cross-cluster stockout eviction because logicalKey is invalid or does not match CR logicalKey",
						"hibernaut", sm.GetName(), "namespace", sm.GetNamespace(),
						"logicalKey", keyToCheck, "crLogicalKey", crKey)
				}
				return false
			}
		}
		if gcs != nil {
			migKey := dm.Namespace + "/" + dm.Name
			pendingPrevOnly := liveLastSnap == "" && livePrevSnap != "" && hasPendingSlot
			syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, workloadStateSyncOptions{
				pendingPrevSlotOnly: pendingPrevOnly,
				verifyLiveSelection: !gotLiveSM,
			})
			if syncRes.notFound {
				c.log.Info("Aborting voluntary stockout eviction because Hibernaut was not found during sync",
					"hibernaut", sm.GetName(), "namespace", dm.Namespace)
				return true
			}
			if syncRes.liveSM != nil {
				liveUID := syncRes.liveSM.GetUID()
				if hibernautUIDChanged(origUID, liveUID) {
					c.log.Info("Aborting voluntary stockout eviction because Hibernaut UID changed during sync",
						"hibernaut", syncRes.liveSM.GetName(), "namespace", dm.Namespace,
						"expectedUID", string(origUID), "liveUID", string(liveUID))
					return true
				}
			}
			if syncErr != nil {
				c.markWorkloadStateSyncRetry(migKey, nowSync)
				if isCrossCluster {
					c.log.Error(syncErr, "Deferring voluntary cross-cluster stockout eviction because WorkloadState sync failed",
						"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey)
					return false
				}
			} else if isCrossCluster && (liveLastSnap != "" || hasPendingSlot) && (syncRes.skipped || syncRes.epochSuperseded) {
				delete(c.lastStateSlotSig, migKey)
				c.log.Info("Deferring voluntary cross-cluster stockout eviction because WorkloadState sync was skipped or superseded",
					"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey,
					"skipped", syncRes.skipped, "epochSuperseded", syncRes.epochSuperseded)
				return false
			} else if !syncRes.skipped && !syncRes.epochSuperseded {
				c.clearWorkloadStateSyncRetry(migKey)
				if syncRes.signed && syncRes.syncedSlotSig != "" {
					if c.lastStateSlotSig == nil {
						c.lastStateSlotSig = make(map[string]string)
					}
					c.lastStateSlotSig[migKey] = syncRes.syncedSlotSig
				} else {
					delete(c.lastStateSlotSig, migKey)
				}
			} else if gotLiveSM && liveLastSnap == "" && !hasPendingSlot {
				c.clearWorkloadStateSyncRetryIfNoPendingCommit(migKey, sm.GetUID())
			}
			if syncRes.liveSM != nil {
				sm = syncRes.liveSM
				if isCrossCluster || smIsCrossCluster(sm) {
					isCrossCluster = true
					includeRequeueBackoff = c != nil && !c.multiKueueStockoutHoldEnabled && isCrossCluster
					if syncErr != nil || syncRes.epochSuperseded || (syncRes.skipped && (liveLastSnap != "" || hasPendingSlot)) {
						return false
					}
					livePhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
					liveInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
					livePhase = strings.TrimSpace(livePhase)
					if livePhase == "Suspended" || livePhase == "Snapshotting" || livePhase == "Failed" || livePhase == "Completed" || strings.TrimSpace(liveInProg) != "" {
						return false
					}
				}
			}
		}
	}
	matchRes := c.matchKueueWorkloads(ctx, matchDM)
	if matchRes.isAmbiguousOrUnavailable() {
		if c.allowRateLimitedWarning("kueue-stockout-ambiguous:"+dm.Namespace+"/"+dm.Name, time.Minute) {
			c.log.Info("Deferring stockout eviction because Kueue Workload match is ambiguous or unavailable",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "workloadKind", dm.WorkloadKind, "workloadName", dm.WorkloadName)
		}
		return false
	}
	var gangID string
	var observedGangClaim *gangClaimRef
	if pod != nil && c.multiNodeActive() {
		gangID = strings.TrimSpace(pod.Annotations[gang.AnnGangID])
	}
	if isCrossCluster && gangID != "" && matchRes.state == kueueMatchStateMatch {
		rec, gErr := c.getGangRecord(ctx, types.UID(gangID))
		if gErr != nil {
			c.log.Info("Deferring voluntary cross-cluster gang stockout eviction because gang record read failed",
				"gang", gangID, "hibernaut", dm.Name, "namespace", dm.Namespace, "error", gErr.Error())
			return false
		}
		if rec != nil {
			if rec.ClaimClusterID != "" {
				ref := gangClaimRefFromRecord(rec)
				observedGangClaim = &ref
			}
			if reason := c.gangStockoutDirtySiblingReason(ctx, rec, dm.Namespace, dm.Name, sm); reason != "" {
				c.log.Info("Deferring voluntary cross-cluster gang stockout eviction because a gang sibling is not ready",
					"gang", gangID, "hibernaut", dm.Name, "namespace", dm.Namespace, "reason", reason)
				return false
			}
		}
	}
	if matchRes.state != kueueMatchStateMatch || !c.evictKueueWorkloadForMigrationWithBackoff(ctx, matchDM, stockoutMsg, includeRequeueBackoff) {
		c.emitStockoutAnnotationIgnoredOnce(ctx, sm, dm, pod)
		if sm != nil && c.dynClient != nil {
			curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			if curPhase == "Suspended" && !dm.Suspended {
				smCopy := sm.DeepCopy()
				status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
				if status == nil {
					status = map[string]interface{}{}
				}
				lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
				if strings.TrimSpace(lastSnap) != "" {
					status["phase"] = "Migrating"
				} else {
					status["phase"] = "Pending"
				}
				status["kueueEvicted"] = false
				preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
				status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
					if hibernautUIDChanged(origUID, updated.GetUID()) {
						return true
					}
					c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
				}
			}
		}
		return false
	}

	if gangID != "" && observedGangClaim != nil {
		if rErr := c.releaseGangClaimPreOpenFor(ctx, types.UID(gangID), observedGangClaim, "stockout"); rErr != nil {
			c.log.Info("Failed to release gang claim on stockout; tick loop will retry", "gang", gangID, "error", rErr.Error())
		}
	}

	c.log.Info("Triggering regional Spot stockout suspension/eviction for MultiKueue failover",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"waited", waited.Round(time.Second).String(),
	)
	postReplaced := false
	if sm != nil && c.dynClient != nil {
		smCopy := sm.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["kueueEvicted"] = true
		status["phase"] = "Suspended"
		status["currentNode"] = ""
		status["targetNode"] = ""
		status["message"] = stockoutMsg
		preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
		status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
			if hibernautUIDChanged(origUID, updated.GetUID()) {
				postReplaced = true
			} else {
				preSyncOpts := c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
				sm = updated
				migKey := dm.Namespace + "/" + dm.Name
				syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, preSyncOpts)
				if syncRes.notFound || (syncRes.liveSM != nil && hibernautUIDChanged(origUID, syncRes.liveSM.GetUID())) {
					postReplaced = true
				} else if syncErr != nil {
					c.markWorkloadStateSyncRetry(migKey, c.now())
				} else if !syncRes.skipped {
					c.clearWorkloadStateSyncRetry(migKey)
				} else if syncRes.liveSM == nil || syncRes.liveSM.GetUID() == sm.GetUID() {
					c.clearWorkloadStateSyncRetryIfNoPendingCommit(migKey, sm.GetUID())
				}
			}
		}
	}
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, events.RefFromPod(pod))
	}
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	if dm.WorkloadName != "" {
		refs = append(refs, events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID})
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStockoutSuspended, stockoutMsg, refs...)
	return postReplaced
}

const (
	gangStockoutSiblingGetConcurrency = 6
	gangStockoutSiblingGetTimeout     = 3 * time.Second
	gangStockoutMaxInlineSyncsPerPass = 8
)

var errGangStockoutSiblingVeto = errors.New("gang stockout sibling veto")

func canInlineSyncGangStockoutSibling(hasDesired, inDesired bool, sibSM *unstructured.Unstructured) bool {
	if hasDesired && !inDesired {
		return true
	}
	if !hasDesired {
		if _, hasLWS := controllerLWSOwnerRef(sibSM); hasLWS {
			return true
		}
	}
	if !smIsCrossCluster(sibSM) {
		return true
	}
	lastSnap, _, _ := unstructured.NestedString(sibSM.Object, "status", "lastSnapshotID")
	prevSnap, _, _ := unstructured.NestedString(sibSM.Object, "status", "previousSnapshotID")
	return strings.TrimSpace(lastSnap) == "" && strings.TrimSpace(prevSnap) != ""
}

func (c *Controller) gangStockoutDirtySiblingReason(
	ctx context.Context,
	rec *gang.Record,
	selfNS, selfName string,
	selfSM *unstructured.Unstructured,
) string {
	if c == nil || rec == nil {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if c.passGangStockoutChecks != nil && rec.ID != "" {
		if prevReason, ok := c.passGangStockoutChecks[rec.ID]; ok && prevReason != "" {
			return prevReason
		}
	}
	finish := func(reason string) string {
		if c.passGangStockoutChecks != nil && rec.ID != "" {
			c.passGangStockoutChecks[rec.ID] = reason
		}
		return reason
	}
	now := c.now()
	gcs := c.currentGCSClient()
	checkSlotSig := gcs != nil && len(gcs.ManifestHMACKey) > 0
	hasDesired := c.passDesiredKeys != nil
	selfSMName := ""
	if selfSM != nil {
		selfSMName = strings.TrimSpace(selfSM.GetName())
	}

	type sibTarget struct {
		index      int
		ns         string
		name       string
		key        string
		logicalKey string
		lastSig    string
		inDesired  bool
		isRetained bool
		retryDue   bool
	}
	targets := make([]sibTarget, 0, len(rec.Members))
	needsPass2 := false
	// Pass 1: fast 0-RPC cached veto and snapshot of reconcile-owned maps.
	for idx, m := range rec.Members {
		if m == nil {
			continue
		}
		sibName := strings.TrimSpace(m.HibernautName)
		if sibName == "" {
			continue
		}
		sibNS := cmp.Or(strings.TrimSpace(m.Namespace), strings.TrimSpace(rec.Namespace), selfNS)
		if sibNS == selfNS && (sibName == selfName || (selfSMName != "" && sibName == selfSMName)) {
			continue
		}
		sibKey := sibNS + "/" + sibName
		inDesired := hasDesired && c.passDesiredKeys[sibKey]
		sibSM, cachedOK := c.getCachedHibernautReadOnly(sibNS, sibName)
		isRetained := hasDesired && !inDesired
		if !hasDesired && cachedOK && sibSM != nil {
			_, isRetained = controllerLWSOwnerRef(sibSM)
		}
		cachedLastSnap := ""
		if cachedOK && sibSM != nil {
			cachedLastSnap, _, _ = unstructured.NestedString(sibSM.Object, "status", "lastSnapshotID")
		}
		canCheckDueRetry := isRetained || !cachedOK || sibSM == nil || strings.TrimSpace(cachedLastSnap) == ""
		pending, due := c.workloadStateSyncRetryState(sibKey, now)
		if pending && (!due || !canCheckDueRetry) {
			return finish(fmt.Sprintf("sibling %s has a pending WorkloadState sync retry", sibKey))
		}
		retryDue := pending && due && canCheckDueRetry
		if retryDue {
			if _, drained := c.passDrainedEmptySiblings[sibKey]; !drained {
				needsPass2 = true
			}
		}
		lastSig := c.lastStateSlotSig[sibKey]
		if cachedOK && sibSM != nil {
			sibPhase, _, _ := unstructured.NestedString(sibSM.Object, "status", "phase")
			sibInProg, _, _ := unstructured.NestedString(sibSM.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(sibPhase) == "Snapshotting" || strings.TrimSpace(sibInProg) != "" {
				return finish(fmt.Sprintf("sibling %s has an active snapshot capture", sibKey))
			}
			if checkSlotSig {
				if sibSig := workloadStateSlotSignature(sibSM, now); sibSig != "" && lastSig != sibSig {
					if !canInlineSyncGangStockoutSibling(hasDesired, inDesired, sibSM) {
						return finish(fmt.Sprintf("sibling %s has an unsynced WorkloadState slot charge", sibKey))
					}
					needsPass2 = true
				}
			}
		}
		targets = append(targets, sibTarget{
			index:      idx,
			ns:         sibNS,
			name:       sibName,
			key:        sibKey,
			logicalKey: strings.TrimSpace(m.LogicalKey),
			lastSig:    lastSig,
			inDesired:  inDesired,
			isRetained: isRetained,
			retryDue:   retryDue,
		})
	}
	if len(targets) == 0 {
		return finish("")
	}
	if !needsPass2 && c.passGangStockoutChecks != nil && rec.ID != "" {
		if prevReason, ok := c.passGangStockoutChecks[rec.ID]; ok && prevReason == "" {
			return ""
		}
	}
	if c.dynClient == nil {
		return finish(fmt.Sprintf("dynamic client unavailable to verify gang %s siblings", rec.ID))
	}
	slices.SortFunc(targets, func(a, b sibTarget) int { return cmp.Compare(a.index, b.index) })

	// Pass 2: bounded concurrent live GETs with a per-GET timeout (never one
	// short overall timeout, so 254-member gangs fit under client QPS limits).
	// Workers never touch reconcile-owned maps; dirty inline-sync candidates are
	// collected and flushed sequentially after g.Wait().
	dirty := make([]*unstructured.Unstructured, len(targets))
	notFound := make([]bool, len(targets))
	var (
		vetoMu    sync.Mutex
		firstVeto string
	)
	recordVeto := func(msg string) error {
		vetoMu.Lock()
		if firstVeto == "" {
			firstVeto = msg
		}
		vetoMu.Unlock()
		return errGangStockoutSiblingVeto
	}
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(gangStockoutSiblingGetConcurrency)
	for i := range targets {
		tgt := targets[i]
		g.Go(func() error {
			if gCtx.Err() != nil {
				return nil
			}
			getCtx, cancelGet := context.WithTimeout(gCtx, gangStockoutSiblingGetTimeout)
			fetched, gErr := c.dynClient.Resource(hibernautGVR).Namespace(tgt.ns).Get(getCtx, tgt.name, metav1.GetOptions{})
			cancelGet()
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					notFound[i] = true
					return nil
				}
				return recordVeto(fmt.Sprintf("sibling %s read failed: %v", tgt.key, gErr))
			}
			if fetched == nil {
				return nil
			}
			sibPhase, _, _ := unstructured.NestedString(fetched.Object, "status", "phase")
			sibInProg, _, _ := unstructured.NestedString(fetched.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(sibPhase) == "Snapshotting" || strings.TrimSpace(sibInProg) != "" {
				return recordVeto(fmt.Sprintf("sibling %s has an active snapshot capture", tgt.key))
			}
			if tgt.retryDue {
				isRetained := tgt.isRetained
				if !isRetained && !hasDesired {
					_, isRetained = controllerLWSOwnerRef(fetched)
				}
				liveLast, _, _ := unstructured.NestedString(fetched.Object, "status", "lastSnapshotID")
				if !isRetained && strings.TrimSpace(liveLast) != "" {
					return recordVeto(fmt.Sprintf("sibling %s has a pending WorkloadState sync retry", tgt.key))
				}
			}
			if checkSlotSig {
				if sibSig := workloadStateSlotSignature(fetched, now); sibSig != "" && sibSig != tgt.lastSig {
					if !canInlineSyncGangStockoutSibling(hasDesired, tgt.inDesired, fetched) {
						return recordVeto(fmt.Sprintf("sibling %s has an unsynced WorkloadState slot charge", tgt.key))
					}
					dirty[i] = fetched
					return nil
				}
			}
			if tgt.retryDue {
				dirty[i] = fetched
			}
			return nil
		})
	}
	_ = g.Wait()
	if firstVeto != "" {
		return finish(firstVeto)
	}
	if err := ctx.Err(); err != nil {
		return finish(fmt.Sprintf("sibling verification canceled: %v", err))
	}
	if c.passDrainedEmptySiblings != nil {
		for i, nf := range notFound {
			if nf {
				c.passDrainedEmptySiblings[targets[i].key] = struct{}{}
			}
		}
	}

	localInlineSyncs := 0
	for i, dirtySM := range dirty {
		if dirtySM == nil {
			continue
		}
		tgt := targets[i]
		if pending, due := c.workloadStateSyncRetryState(tgt.key, c.now()); pending && (!due || !tgt.retryDue) {
			return finish(fmt.Sprintf("sibling %s has a pending WorkloadState sync retry", tgt.key))
		}
		sibLast, _, _ := unstructured.NestedString(dirtySM.Object, "status", "lastSnapshotID")
		sibPrev, _, _ := unstructured.NestedString(dirtySM.Object, "status", "previousSnapshotID")
		sibLast = strings.TrimSpace(sibLast)
		sibPrev = strings.TrimSpace(sibPrev)
		if sibLast == "" && (!checkSlotSig || sibPrev == "" || workloadStateSlotSignature(dirtySM, now) == "") {
			c.clearWorkloadStateSyncRetryIfNoPendingCommit(tgt.key, dirtySM.GetUID())
			if c.passDrainedEmptySiblings != nil {
				c.passDrainedEmptySiblings[tgt.key] = struct{}{}
			}
			continue
		}
		used := localInlineSyncs
		if c.passGangStockoutChecks != nil {
			used = c.passGangStockoutInlineSyncs
		}
		if used >= gangStockoutMaxInlineSyncsPerPass {
			return finish(fmt.Sprintf("sibling %s has an unsynced WorkloadState slot charge (inline sync limit reached)", tgt.key))
		}
		sibKey, keyOK := validatedCRLogicalKey(dirtySM, tgt.logicalKey)
		if !keyOK {
			return finish(fmt.Sprintf("sibling %s has an invalid logicalKey for WorkloadState sync", tgt.key))
		}
		if c.passGangStockoutChecks != nil {
			c.passGangStockoutInlineSyncs++
		} else {
			localInlineSyncs++
		}
		syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, dirtySM, sibKey, workloadStateSyncOptions{
			pendingPrevSlotOnly: sibLast == "" && sibPrev != "",
		})
		if syncErr != nil {
			c.markWorkloadStateSyncRetry(tgt.key, c.now())
			return finish(fmt.Sprintf("sibling %s inline WorkloadState sync failed: %v", tgt.key, syncErr))
		}
		if syncRes.skipped || syncRes.epochSuperseded || (checkSlotSig && !syncRes.signed) {
			delete(c.lastStateSlotSig, tgt.key)
			return finish(fmt.Sprintf("sibling %s inline WorkloadState sync was skipped or superseded", tgt.key))
		}
		c.clearWorkloadStateSyncRetry(tgt.key)
		if syncRes.signed && syncRes.syncedSlotSig != "" {
			if c.lastStateSlotSig == nil {
				c.lastStateSlotSig = make(map[string]string)
			}
			c.lastStateSlotSig[tgt.key] = syncRes.syncedSlotSig
		} else {
			delete(c.lastStateSlotSig, tgt.key)
		}
		if syncRes.liveSM != nil {
			if dirtySM.GetUID() != "" && syncRes.liveSM.GetUID() != dirtySM.GetUID() {
				return finish(fmt.Sprintf("sibling %s UID changed during WorkloadState sync", tgt.key))
			}
			livePhase, _, _ := unstructured.NestedString(syncRes.liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(syncRes.liveSM.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(livePhase) == "Snapshotting" || strings.TrimSpace(liveInProg) != "" {
				return finish(fmt.Sprintf("sibling %s has an active snapshot capture", tgt.key))
			}
		}
	}
	return finish("")
}

func isKueueShortHexHash(s string) bool {
	if len(s) != 5 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

// podGroupNameFromKueueWorkloadName returns the pod group name embedded in an upstream
// Kueue PodGroup Workload name of the form "pod-<podGroupName>-<5 hex chars>".
func podGroupNameFromKueueWorkloadName(wlName string) (string, bool) {
	rest, ok := strings.CutPrefix(wlName, "pod-")
	if !ok {
		return "", false
	}
	dash := strings.LastIndexByte(rest, '-')
	if dash <= 0 || !isKueueShortHexHash(rest[dash+1:]) {
		return "", false
	}
	return rest[:dash], true
}

type kueueWorkloadMatchTier uint8

const (
	kueueMatchNone kueueWorkloadMatchTier = iota
	kueueMatchPrebuilt
	kueueMatchPodGroup
	kueueMatchOwnerUID
)

func ownerRefMatchesDesiredMigration(ref metav1.OwnerReference, dm desiredMigration) bool {
	matchPair := func(kind, name string) bool {
		if ref.Kind != "" && kind != "" && ref.Kind != kind {
			return false
		}
		if ref.Name != "" && name != "" && ref.Name != name {
			return false
		}
		return true
	}
	if matchPair(dm.WorkloadKind, dm.WorkloadName) {
		return true
	}
	if dm.OwnerKind != "" || dm.OwnerName != "" {
		return matchPair(dm.OwnerKind, dm.OwnerName)
	}
	return false
}

func kueueWorkloadReferencesOwnerUID(wl *unstructured.Unstructured, uid types.UID) bool {
	if wl == nil || uid == "" {
		return false
	}
	want := string(uid)
	if jobUID := strings.TrimSpace(wl.GetLabels()["kueue.x-k8s.io/job-uid"]); jobUID != "" && jobUID != "unknown" && jobUID == want {
		return true
	}
	for _, ref := range wl.GetOwnerReferences() {
		if ref.UID == uid {
			return true
		}
	}
	return false
}

func kueueWorkloadReferencesLWSOwnerName(wl *unstructured.Unstructured, dm desiredMigration) bool {
	if wl == nil {
		return false
	}
	for _, ref := range wl.GetOwnerReferences() {
		if ref.Kind != workload.KindLWS || ref.Name == "" {
			continue
		}
		if dm.WorkloadKind == workload.KindLWS && dm.WorkloadName != "" && ref.Name == dm.WorkloadName {
			return true
		}
		if dm.OwnerKind == workload.KindLWS && dm.OwnerName != "" && ref.Name == dm.OwnerName {
			return true
		}
	}
	return false
}

func matchesKueuePodGroup(wl *unstructured.Unstructured, podGroupName, wlJobUID string, hasPodOwnerRef bool, dm desiredMigration) bool {
	if podGroupName == "" {
		return false
	}
	// Reject Workloads explicitly bound to another Job or standalone Pod UID
	// (Kueue PodGroup Workloads carry job-uid="unknown" or omit job-uid).
	foreignJobUID := wlJobUID != "" &&
		wlJobUID != "unknown" &&
		(dm.ActivePodUID == "" || wlJobUID != string(dm.ActivePodUID)) &&
		(dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID))
	if foreignJobUID {
		return false
	}
	wlName := wl.GetName()
	if strings.TrimSpace(wl.GetLabels()[workload.LabelKueuePodGroupName]) == podGroupName ||
		strings.TrimSpace(wl.GetAnnotations()[workload.LabelKueuePodGroupName]) == podGroupName {
		return true
	}
	// A single-Pod Workload owned exclusively by another Pod (without job-uid="unknown"
	// PodGroup marker or pod-group-name metadata) must not be hijacked by a forged
	// pod-group-name label on a different Pod.
	if hasPodOwnerRef && wlJobUID != "unknown" {
		return false
	}
	if wlName == podGroupName {
		return true
	}
	if suffix, ok := strings.CutPrefix(wlName, "pod-"+podGroupName+"-"); ok && isKueueShortHexHash(suffix) {
		return true
	}
	return false
}

// matchKueueWorkloadTier classifies how wl matches dm in strict precedence order:
// (1) owner-verified prebuilt-workload-name, (2) pod-group-name, (3) ownerUID
// (disallowed for multi-group LeaderWorkerSet).
func matchKueueWorkloadTier(wl *unstructured.Unstructured, dm desiredMigration) kueueWorkloadMatchTier {
	if wl == nil {
		return kueueMatchNone
	}
	dm = kueueMatchView(dm)
	wlJobUID := strings.TrimSpace(wl.GetLabels()["kueue.x-k8s.io/job-uid"])
	prebuilt := strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload])
	podGroupName := ""
	if dm.Labels != nil {
		podGroupName = strings.TrimSpace(dm.Labels[workload.LabelKueuePodGroupName])
	}

	// Kueue Pod and PodGroup matching: prebuilt Workloads without a verified
	// OwnerReference remain blocked for KindPod so standalone Pods cannot forge
	// prebuilt-workload-name to evict an unrelated Workload.
	if dm.WorkloadKind == workload.KindPod {
		hasVerifiedOwnerMatch := false
		hasForeignNonPodOwner := false
		hasPodOwnerRef := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
				if dm.ActivePodUID != "" && ref.UID != "" {
					if ref.UID == dm.ActivePodUID || (dm.OwnerUID != "" && ref.UID == dm.OwnerUID) {
						hasVerifiedOwnerMatch = true
						break
					}
					continue
				}
				if (dm.ActivePodUID != "" && ref.UID == dm.ActivePodUID) ||
					(dm.OwnerUID != "" && ref.UID == dm.OwnerUID) ||
					(dm.ActivePodName != "" && ref.Name == dm.ActivePodName) ||
					(dm.WorkloadName != "" && ref.Name == dm.WorkloadName) {
					hasVerifiedOwnerMatch = true
					break
				}
			} else if dm.OwnerUID != "" && ref.UID == dm.OwnerUID {
				hasVerifiedOwnerMatch = true
				break
			} else {
				hasForeignNonPodOwner = true
			}
		}
		if prebuilt != "" && wl.GetName() == prebuilt {
			if hasVerifiedOwnerMatch {
				return kueueMatchPrebuilt
			}
			return kueueMatchNone
		}
		if podGroupName != "" && !hasForeignNonPodOwner && matchesKueuePodGroup(wl, podGroupName, wlJobUID, hasPodOwnerRef, dm) {
			return kueueMatchPodGroup
		}
		if dm.MultiGroupLWS {
			return kueueMatchNone
		}
		if hasVerifiedOwnerMatch {
			return kueueMatchOwnerUID
		}
		if wlJobUID != "" {
			if (dm.ActivePodUID != "" && wlJobUID == string(dm.ActivePodUID)) ||
				(dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID)) {
				return kueueMatchOwnerUID
			}
		}
		return kueueMatchNone
	}

	if prebuilt != "" && wl.GetName() == prebuilt {
		if wlJobUID != "" && (dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID)) {
			return kueueMatchNone
		}
		for _, ref := range wl.GetOwnerReferences() {
			if ref.UID != "" && dm.OwnerUID != "" && ref.UID != dm.OwnerUID {
				return kueueMatchNone
			}
			if !ownerRefMatchesDesiredMigration(ref, dm) {
				return kueueMatchNone
			}
		}
		return kueueMatchPrebuilt
	}
	if podGroupName != "" {
		hasForeignNonPodOwner := false
		hasPodOwnerRef := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
				continue
			}
			if dm.OwnerUID != "" && ref.UID != "" {
				if ref.UID != dm.OwnerUID {
					hasForeignNonPodOwner = true
				}
				continue
			}
			if !ownerRefMatchesDesiredMigration(ref, dm) {
				hasForeignNonPodOwner = true
			}
		}
		if !hasForeignNonPodOwner && matchesKueuePodGroup(wl, podGroupName, wlJobUID, hasPodOwnerRef, dm) {
			return kueueMatchPodGroup
		}
	}
	if dm.MultiGroupLWS {
		return kueueMatchNone
	}
	if dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID) {
		return kueueMatchOwnerUID
	}
	for _, ref := range wl.GetOwnerReferences() {
		if dm.OwnerUID != "" && ref.UID != "" {
			if ref.UID == dm.OwnerUID {
				return kueueMatchOwnerUID
			}
			continue
		}
		if dm.OwnerUID != "" && wlJobUID != "" && wlJobUID != "unknown" && wlJobUID != string(dm.OwnerUID) {
			continue
		}
		if ref.Kind == dm.WorkloadKind && ref.Name == dm.WorkloadName && dm.WorkloadName != "" {
			return kueueMatchOwnerUID
		}
		if dm.OwnerKind != "" && dm.OwnerName != "" && ref.Kind == dm.OwnerKind && ref.Name == dm.OwnerName {
			return kueueMatchOwnerUID
		}
	}
	return kueueMatchNone
}

func matchesKueueWorkload(wl *unstructured.Unstructured, dm desiredMigration) bool {
	return matchKueueWorkloadTier(wl, dm) != kueueMatchNone
}

type kueueMatchState int

const (
	kueueMatchStateNone kueueMatchState = iota
	kueueMatchStateMatch
	kueueMatchStateAmbiguous
	kueueMatchStateUnavailable
)

type kueueMatchResult struct {
	state      kueueMatchState
	tier       kueueWorkloadMatchTier
	matches    []*unstructured.Unstructured
	candidates []*unstructured.Unstructured
}

func (r kueueMatchResult) isAmbiguousOrUnavailable() bool {
	return r.state == kueueMatchStateAmbiguous || r.state == kueueMatchStateUnavailable
}

// selectMatchingKueueWorkloadsTriState resolves matching Kueue Workloads from
// the full (evicted and non-evicted) candidate set in strict order:
// (1) owner-verified prebuilt-workload-name (keeping the no-conflicting-owner
// rule for ownerless prebuilt Workloads), (2) pod-group-name, (3) ownerUID only
// when total matching Workloads is exactly 1 and dm is not a multi-group
// LeaderWorkerSet.
func selectMatchingKueueWorkloadsTriState(items []*unstructured.Unstructured, dm desiredMigration) kueueMatchResult {
	dm = kueueMatchView(dm)
	var (
		prebuiltMatches    []*unstructured.Unstructured
		podGroupMatches    []*unstructured.Unstructured
		ownerMatches       []*unstructured.Unstructured
		ownerUIDCandidates []*unstructured.Unstructured
	)
	for _, wl := range items {
		if wl == nil {
			continue
		}
		if dm.Namespace != "" && wl.GetNamespace() != dm.Namespace {
			continue
		}
		if dm.OwnerUID != "" && kueueWorkloadReferencesOwnerUID(wl, dm.OwnerUID) {
			ownerUIDCandidates = append(ownerUIDCandidates, wl)
		} else if dm.MultiGroupLWS && dm.OwnerUID == "" && kueueWorkloadReferencesLWSOwnerName(wl, dm) {
			ownerUIDCandidates = append(ownerUIDCandidates, wl)
		}
		switch matchKueueWorkloadTier(wl, dm) {
		case kueueMatchPrebuilt:
			prebuiltMatches = append(prebuiltMatches, wl)
		case kueueMatchPodGroup:
			podGroupMatches = append(podGroupMatches, wl)
		case kueueMatchOwnerUID:
			ownerMatches = append(ownerMatches, wl)
		}
	}
	if len(prebuiltMatches) == 1 {
		return kueueMatchResult{state: kueueMatchStateMatch, tier: kueueMatchPrebuilt, matches: prebuiltMatches}
	}
	if len(prebuiltMatches) > 1 {
		return kueueMatchResult{state: kueueMatchStateAmbiguous, candidates: prebuiltMatches}
	}
	if len(podGroupMatches) == 1 {
		return kueueMatchResult{state: kueueMatchStateMatch, tier: kueueMatchPodGroup, matches: podGroupMatches}
	}
	if len(podGroupMatches) > 1 {
		return kueueMatchResult{state: kueueMatchStateAmbiguous, candidates: podGroupMatches}
	}
	if dm.MultiGroupLWS {
		if len(ownerUIDCandidates) > 0 {
			return kueueMatchResult{state: kueueMatchStateAmbiguous, candidates: ownerUIDCandidates}
		}
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	if len(ownerMatches) == 1 && (dm.OwnerUID == "" || len(ownerUIDCandidates) <= 1) {
		return kueueMatchResult{state: kueueMatchStateMatch, tier: kueueMatchOwnerUID, matches: ownerMatches}
	}
	if len(ownerMatches) > 1 || (dm.OwnerUID != "" && len(ownerUIDCandidates) > 1) {
		cands := append([]*unstructured.Unstructured(nil), ownerUIDCandidates...)
		for _, wl := range ownerMatches {
			if !slices.Contains(cands, wl) {
				cands = append(cands, wl)
			}
		}
		return kueueMatchResult{state: kueueMatchStateAmbiguous, candidates: cands}
	}
	return kueueMatchResult{state: kueueMatchStateNone}
}

// selectMatchingKueueWorkloads returns the unambiguous matching Kueue Workloads
// from selectMatchingKueueWorkloadsTriState, or nil on none/ambiguity.
func selectMatchingKueueWorkloads(items []*unstructured.Unstructured, dm desiredMigration) []*unstructured.Unstructured {
	res := selectMatchingKueueWorkloadsTriState(items, dm)
	if res.state != kueueMatchStateMatch {
		return nil
	}
	return res.matches
}

func (c *Controller) evictKueueWorkloadForMigration(ctx context.Context, dm desiredMigration, stockoutMsg string) bool {
	return c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, stockoutMsg, true)
}

func sameKueueWorkloadIdentity(a, b *unstructured.Unstructured) bool {
	if a == nil || b == nil {
		return false
	}
	if a.GetUID() != "" || b.GetUID() != "" {
		return a.GetUID() == b.GetUID()
	}
	return a.GetNamespace() == b.GetNamespace() && a.GetName() == b.GetName()
}

func mergeUniqueKueueWorkloads(lists ...[]*unstructured.Unstructured) []*unstructured.Unstructured {
	var out []*unstructured.Unstructured
	for _, list := range lists {
		for _, wl := range list {
			if wl == nil {
				continue
			}
			dup := false
			for _, existing := range out {
				if existing == wl || sameKueueWorkloadIdentity(existing, wl) {
					dup = true
					break
				}
			}
			if !dup {
				out = append(out, wl)
			}
		}
	}
	return out
}

func combineKueueMatchResults(child, parent kueueMatchResult) kueueMatchResult {
	if child.state == kueueMatchStateUnavailable || parent.state == kueueMatchStateUnavailable {
		return kueueMatchResult{state: kueueMatchStateUnavailable}
	}
	if child.state == kueueMatchStateAmbiguous || parent.state == kueueMatchStateAmbiguous {
		return kueueMatchResult{
			state:      kueueMatchStateAmbiguous,
			candidates: mergeUniqueKueueWorkloads(child.candidates, child.matches, parent.candidates, parent.matches),
		}
	}
	if child.state == kueueMatchStateMatch && parent.state == kueueMatchStateMatch {
		if len(child.matches) == 1 && len(parent.matches) == 1 && sameKueueWorkloadIdentity(child.matches[0], parent.matches[0]) {
			tier := child.tier
			if parent.tier != kueueMatchNone && (tier == kueueMatchNone || parent.tier < tier) {
				tier = parent.tier
			}
			return kueueMatchResult{state: kueueMatchStateMatch, tier: tier, matches: child.matches}
		}
		return kueueMatchResult{
			state:      kueueMatchStateAmbiguous,
			candidates: mergeUniqueKueueWorkloads(child.matches, parent.matches),
		}
	}
	if child.state == kueueMatchStateMatch {
		return child
	}
	if parent.state == kueueMatchStateMatch {
		return parent
	}
	return kueueMatchResult{state: kueueMatchStateNone}
}

func selectMatchingKueueWorkloadsWithParent(items []*unstructured.Unstructured, dm desiredMigration) kueueMatchResult {
	child := selectMatchingKueueWorkloadsTriState(items, dm)
	parentDM, ok := kueueParentMatchView(dm)
	if !ok {
		return child
	}
	return combineKueueMatchResults(child, selectMatchingKueueWorkloadsTriState(items, parentDM))
}

func matchKueueWorkloadTierWithParent(wl *unstructured.Unstructured, dm desiredMigration) kueueWorkloadMatchTier {
	childTier := matchKueueWorkloadTier(wl, dm)
	parentDM, ok := kueueParentMatchView(dm)
	if !ok {
		return childTier
	}
	parentTier := matchKueueWorkloadTier(wl, parentDM)
	if childTier == kueueMatchNone {
		return parentTier
	}
	if parentTier != kueueMatchNone && parentTier < childTier {
		return parentTier
	}
	return childTier
}

func (c *Controller) forEachMatchingKueueWorkloadForMutation(ctx context.Context, dm desiredMigration, fn func(gvr schema.GroupVersionResource, wl *unstructured.Unstructured) bool) {
	_ = c.forEachMatchingKueueWorkloadForMutationWithStatus(ctx, dm, fn)
}

func (c *Controller) forEachMatchingKueueWorkloadForMutationWithStatus(ctx context.Context, dm desiredMigration, fn func(gvr schema.GroupVersionResource, wl *unstructured.Unstructured) bool) (deferred bool) {
	if c == nil || c.dynClient == nil || fn == nil {
		return false
	}
	if c.listersReady() || c.informerGen.Load() > 0 || c.isStandby() {
		res := c.matchKueueWorkloads(ctx, dm)
		if res.state == kueueMatchStateAmbiguous {
			return true
		}
		if res.state == kueueMatchStateUnavailable {
			return hasKueueWorkloadMetadata(dm)
		}
		if res.state != kueueMatchStateMatch {
			return false
		}
		for _, item := range res.matches {
			wantTier := res.tier
			gvr := kueueWorkloadV1Beta2GVR
			if strings.HasSuffix(item.GetAPIVersion(), "/v1beta1") {
				gvr = kueueWorkloadV1Beta1GVR
			}
			live, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Get(ctx, item.GetName(), metav1.GetOptions{})
			if err != nil {
				if !apierrors.IsNotFound(err) {
					deferred = true
				}
				continue
			}
			if live == nil {
				continue
			}
			if item.GetUID() != "" && live.GetUID() != "" && live.GetUID() != item.GetUID() {
				continue
			}
			liveTier := matchKueueWorkloadTierWithParent(live, dm)
			if liveTier == kueueMatchNone || (liveTier == kueueMatchOwnerUID && wantTier != kueueMatchOwnerUID) {
				continue
			}
			if fn(gvr, live.DeepCopy()) {
				return deferred
			}
		}
		return deferred
	}
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) && hasKueueWorkloadMetadata(dm) {
				deferred = true
			}
			continue
		}
		if len(list.Items) == 0 {
			if gvr == kueueWorkloadV1Beta2GVR {
				return deferred
			}
			continue
		}
		ptrs := make([]*unstructured.Unstructured, len(list.Items))
		for i := range list.Items {
			ptrs[i] = &list.Items[i]
		}
		res := selectMatchingKueueWorkloadsWithParent(ptrs, dm)
		if res.state != kueueMatchStateMatch {
			if res.state == kueueMatchStateAmbiguous {
				return true
			}
			if res.state == kueueMatchStateUnavailable {
				return hasKueueWorkloadMetadata(dm)
			}
			continue
		}
		for _, wl := range res.matches {
			if fn(gvr, wl.DeepCopy()) {
				return deferred
			}
		}
	}
	return deferred
}

func (c *Controller) evictKueueWorkloadForMigrationWithBackoff(ctx context.Context, dm desiredMigration, stockoutMsg string, includeRequeueBackoff bool) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	nowTime := c.now().UTC()
	now := nowTime.Format(time.RFC3339)
	requeueAt := nowTime.Add(90 * time.Second).Format(time.RFC3339)
	evicted := false
	c.forEachMatchingKueueWorkloadForMutation(ctx, dm, func(gvr schema.GroupVersionResource, wl *unstructured.Unstructured) bool {
		// Apply opt-in LocalQueue stopPolicy=Hold BEFORE patching Evicted=True
		// onto the Kueue Workload so MultiKueue manager cannot recreate and re-admit a
		// replacement Workload in the gap before the hold lands; roll back if UpdateStatus fails.
		rollbackHold := c.applyLocalQueueStockoutHold(ctx, dm, wl)

		conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
		evictedCond := map[string]interface{}{
			"type":               "Evicted",
			"status":             "True",
			"reason":             "PodsReadyTimeout",
			"message":            stockoutMsg,
			"lastTransitionTime": now,
			"observedGeneration": wl.GetGeneration(),
		}
		replaced := false
		for idx, raw := range conds {
			if cm, ok := raw.(map[string]interface{}); ok {
				if t, _ := cm["type"].(string); t == "Evicted" {
					conds[idx] = evictedCond
					replaced = true
					break
				}
			}
		}
		if !replaced {
			conds = append(conds, evictedCond)
		}
		_ = unstructured.SetNestedSlice(wl.Object, conds, "status", "conditions")

		// Set status.requeueState.requeueAt in the future ONLY when includeRequeueBackoff is
		// true (matching Kueue's own WaitForPodsReady eviction path) so the local worker Kueue
		// scheduler holds Evicted=True in backoff long enough for MultiKueue Manager to observe
		// it across cross-region WAN links and reset AdmissionCheck to Retry.
		// Single-cluster and held-LocalQueue workloads omit status.requeueState entirely and
		// leave any existing Kueue-managed entry untouched: writing requeueAt via UpdateStatus
		// assigns field-manager ownership to hibernaut-controller, preventing Kueue's SSA
		// PatchAdmissionStatus from clearing it via omitempty once elapsed.
		if includeRequeueBackoff {
			// Preserve existing requeueState.count (capped at max(prevCount, 1)) instead of
			// incrementing on every stockout probe cycle so Kueue backoffLimitCount never permanently
			// deactivates long-running Spot waits.
			prevCount, _, _ := unstructured.NestedInt64(wl.Object, "status", "requeueState", "count")
			nextCount := max(prevCount, int64(1))
			_ = unstructured.SetNestedMap(wl.Object, map[string]interface{}{
				"count":     nextCount,
				"requeueAt": requeueAt,
			}, "status", "requeueState")
		}

		if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).UpdateStatus(ctx, wl, metav1.UpdateOptions{}); uErr == nil {
			if includeRequeueBackoff {
				c.log.Info("Evicted Kueue Workload on stockout for MultiKueue failover",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
					"gvr", gvr.Version,
					"requeueAt", requeueAt,
				)
			} else {
				c.log.Info("Evicted Kueue Workload on stockout for MultiKueue failover",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
					"gvr", gvr.Version,
					"includeRequeueBackoff", false,
				)
			}
			evicted = true
			return true
		} else {
			if rollbackHold != nil {
				rollbackHold()
			}
			c.log.Error(uErr, "Failed to update Kueue Workload status for stockout eviction; attempted LocalQueue hold rollback",
				"workload", wl.GetName(),
				"namespace", dm.Namespace,
			)
		}
		return false
	})
	return evicted
}

func (c *Controller) applyLocalQueueStockoutHold(ctx context.Context, dm desiredMigration, wl *unstructured.Unstructured) func() {
	if c == nil || !c.multiKueueStockoutHoldEnabled || c.dynClient == nil {
		return nil
	}
	isMultiKueue := isCrossClusterOrMultiKueueMigration(dm) ||
		(wl != nil && strings.TrimSpace(wl.GetLabels()[workload.LabelKueueMultiKueueOrigin]) != "")
	if !isMultiKueue {
		return nil
	}
	var queueName string
	if wl != nil {
		queueName, _, _ = unstructured.NestedString(wl.Object, "spec", "queueName")
	}
	queueName = cmp.Or(strings.TrimSpace(queueName), strings.TrimSpace(dm.Labels[workload.LabelKueueQueueName]), strings.TrimSpace(dm.Annotations[workload.LabelKueueQueueName]))
	if queueName == "" {
		return nil
	}
	baseHoldDur, _ := clampMultiKueueStockoutHoldDuration(c.multiKueueStockoutHoldDuration)
	maxHoldDur, _ := clampMultiKueueStockoutMaxHoldDuration(baseHoldDur, c.multiKueueStockoutMaxHoldDuration)
	backoffFactor := c.multiKueueStockoutBackoffFactor
	if backoffFactor < 1.0 {
		backoffFactor = 1.0
	}
	now := c.now().UTC()

	for _, gvr := range []schema.GroupVersionResource{kueueLocalQueueV1Beta2GVR, kueueLocalQueueV1Beta1GVR} {
		lq, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Get(ctx, queueName, metav1.GetOptions{})
		if err != nil || lq == nil {
			continue
		}
		origAnns := make(map[string]string, len(lq.GetAnnotations()))
		for k, v := range lq.GetAnnotations() {
			origAnns[k] = v
		}
		origStopPolicy, hadOrigStopPolicy, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy")
		trimmedStop := strings.TrimSpace(origStopPolicy)
		existingHoldUntil := strings.TrimSpace(lq.GetAnnotations()[annStockoutHoldUntil])
		if trimmedStop == "HoldAndDrain" || (trimmedStop == "Hold" && existingHoldUntil == "") {
			c.log.Info("Preserving operator-owned LocalQueue stopPolicy during MultiKueue stockout eviction",
				"localQueue", queueName, "namespace", dm.Namespace, "stopPolicy", trimmedStop)
			return nil
		}
		if trimmedStop == "Hold" && existingHoldUntil != "" {
			if existingUntil, pErr := time.Parse(time.RFC3339, existingHoldUntil); pErr == nil && now.Before(existingUntil) {
				c.invalidateStockoutHoldIdleScan()
				c.log.Info("LocalQueue already under active Hibernaut stockout hold; preserving current hold window and backoff streak",
					"localQueue", queueName, "namespace", dm.Namespace, "holdUntil", existingHoldUntil)
				return nil
			}
		}

		stockoutEvictAfter, okEvict := c.resolveEffectiveStockoutTimeout(dm)
		if !okEvict || stockoutEvictAfter <= 0 {
			if c.defaultCrossClusterStockoutEvict > 0 {
				stockoutEvictAfter = c.defaultCrossClusterStockoutEvict
			} else {
				stockoutEvictAfter = defaultCrossClusterStockoutEvictAfter
			}
		}
		holdDur, nextStreak := computeStockoutHoldBackoffWithEvictAfter(baseHoldDur, maxHoldDur, backoffFactor, stockoutEvictAfter, origAnns, now)
		holdUntil := now.Add(holdDur).Format(time.RFC3339)

		lqCopy := lq.DeepCopy()
		anns := lqCopy.GetAnnotations()
		if anns == nil {
			anns = make(map[string]string, 4)
		}
		if strings.TrimSpace(anns[annStockoutHoldUntil]) == "" {
			prev := strings.TrimSpace(origStopPolicy)
			if prev == "" {
				prev = "None"
			}
			anns[annStockoutPrevStopPolicy] = prev
		}
		anns[annStockoutHoldUntil] = holdUntil
		delete(anns, annStockoutLastReleasedAt)
		if backoffFactor > 1.0 {
			anns[annStockoutHoldStreak] = strconv.Itoa(nextStreak)
			anns[annStockoutPrevHoldDuration] = holdDur.String()
		} else {
			delete(anns, annStockoutHoldStreak)
			delete(anns, annStockoutPrevHoldDuration)
		}
		lqCopy.SetAnnotations(anns)
		_ = unstructured.SetNestedField(lqCopy.Object, "Hold", "spec", "stopPolicy")
		if updated, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
			c.disabledStockoutHoldCleaned.Store(false)
			c.invalidateStockoutHoldIdleScan()
			if backoffFactor > 1.0 {
				c.stockoutStreakMu.Lock()
				if c.activeStockoutStreaks == nil {
					c.activeStockoutStreaks = make(map[string]bool)
				}
				c.activeStockoutStreaks[dm.Namespace+"/"+queueName] = true
				c.stockoutStreakMu.Unlock()
			}
			c.log.Info("Applied temporary LocalQueue stopPolicy=Hold before MultiKueue stockout eviction",
				"localQueue", queueName, "namespace", dm.Namespace, "holdUntil", holdUntil,
				"holdDuration", holdDur.String(), "streak", nextStreak)
			capturedGVR := gvr
			appliedObj := updated
			if appliedObj == nil {
				appliedObj = lqCopy
			}
			appliedUID := cmp.Or(appliedObj.GetUID(), lq.GetUID())
			appliedRV := appliedObj.GetResourceVersion()
			appliedHoldUntil := holdUntil
			stockoutKeys := []string{
				annStockoutHoldUntil,
				annStockoutPrevStopPolicy,
				annStockoutLastReleasedAt,
				annStockoutHoldStreak,
				annStockoutPrevHoldDuration,
			}
			appliedRawAnns := appliedObj.GetAnnotations()
			appliedStockoutAnns := make(map[string]string, len(stockoutKeys))
			for _, k := range stockoutKeys {
				if v, ok := appliedRawAnns[k]; ok {
					appliedStockoutAnns[k] = v
				}
			}
			return func() {
				curLQ, gErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Get(ctx, queueName, metav1.GetOptions{})
				if gErr != nil || curLQ == nil {
					return
				}
				if curLQ.GetUID() != appliedUID || curLQ.GetDeletionTimestamp() != nil {
					c.log.Info("Skipping LocalQueue stockout hold rollback because queue identity changed or is deleting",
						"localQueue", queueName, "namespace", dm.Namespace,
						"appliedUID", appliedUID, "currentUID", curLQ.GetUID(), "appliedRV", appliedRV)
					return
				}
				curRV := curLQ.GetResourceVersion()
				if appliedRV != "" && curRV == "" {
					c.log.Info("Skipping LocalQueue stockout hold rollback because current resourceVersion is empty",
						"localQueue", queueName, "namespace", dm.Namespace, "appliedRV", appliedRV)
					return
				}
				curStop, _, _ := unstructured.NestedString(curLQ.Object, "spec", "stopPolicy")
				curAnns := curLQ.GetAnnotations()
				if strings.TrimSpace(curStop) != "Hold" || strings.TrimSpace(curAnns[annStockoutHoldUntil]) != appliedHoldUntil {
					c.log.Info("Skipping LocalQueue stockout hold rollback due to concurrent stopPolicy or hold change",
						"localQueue", queueName, "namespace", dm.Namespace,
						"appliedRV", appliedRV, "currentRV", curRV,
						"currentStopPolicy", curStop, "appliedHoldUntil", appliedHoldUntil)
					return
				}
				for _, k := range stockoutKeys {
					curVal, curOK := curAnns[k]
					appVal, appOK := appliedStockoutAnns[k]
					if curOK != appOK || curVal != appVal {
						c.log.Info("Skipping LocalQueue stockout hold rollback due to concurrent stockout annotation change",
							"localQueue", queueName, "namespace", dm.Namespace,
							"annotation", k, "appliedRV", appliedRV, "currentRV", curRV)
						return
					}
				}
				revert := curLQ.DeepCopy()
				if rv := cmp.Or(curRV, appliedRV); rv != "" {
					revert.SetResourceVersion(rv)
				}
				revertAnns := revert.GetAnnotations()
				if revertAnns == nil {
					revertAnns = make(map[string]string, len(stockoutKeys))
				}
				for _, k := range stockoutKeys {
					if v, ok := origAnns[k]; ok {
						revertAnns[k] = v
					} else {
						delete(revertAnns, k)
					}
				}
				if len(revertAnns) == 0 {
					revert.SetAnnotations(nil)
				} else {
					revert.SetAnnotations(revertAnns)
				}
				if hadOrigStopPolicy {
					_ = unstructured.SetNestedField(revert.Object, origStopPolicy, "spec", "stopPolicy")
				} else {
					unstructured.RemoveNestedField(revert.Object, "spec", "stopPolicy")
				}
				if _, rErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Update(ctx, revert, metav1.UpdateOptions{}); rErr == nil {
					c.log.Info("Rolled back LocalQueue stopPolicy=Hold after Kueue Workload UpdateStatus failure",
						"localQueue", queueName, "namespace", dm.Namespace, "appliedRV", appliedRV, "currentRV", curRV)
				} else if apierrors.IsConflict(rErr) {
					c.log.Info("Skipping LocalQueue stockout hold rollback after concurrent update conflict",
						"localQueue", queueName, "namespace", dm.Namespace, "appliedRV", appliedRV, "currentRV", curRV)
				} else {
					c.log.Error(rErr, "Failed to roll back LocalQueue stopPolicy=Hold after Kueue Workload UpdateStatus failure",
						"localQueue", queueName, "namespace", dm.Namespace, "appliedRV", appliedRV, "currentRV", curRV)
				}
			}
		}
	}
	return nil
}

const localQueueIdleStockoutScanInterval = 30 * time.Second

func (c *Controller) invalidateStockoutHoldIdleScan() {
	if c == nil {
		return
	}
	c.stockoutHoldIdleScanMu.Lock()
	c.stockoutHoldLastIdleScan = time.Time{}
	c.stockoutHoldIdleScanGen++
	c.stockoutHoldNeedConsistentScan = true
	c.stockoutHoldIdleScanMu.Unlock()
}

func (c *Controller) releaseExpiredLocalQueueStockoutHolds(ctx context.Context) {
	if c == nil || c.dynClient == nil {
		return
	}
	if !c.multiKueueStockoutHoldEnabled && c.disabledStockoutHoldCleaned.Load() {
		return
	}
	now := c.now().UTC()
	var startIdleGen uint64
	needConsistentScan := false
	c.stockoutHoldIdleScanMu.Lock()
	lastIdle := c.stockoutHoldLastIdleScan
	startIdleGen = c.stockoutHoldIdleScanGen
	needConsistentScan = c.stockoutHoldNeedConsistentScan
	c.stockoutHoldIdleScanMu.Unlock()
	if c.multiKueueStockoutHoldEnabled && !needConsistentScan && !lastIdle.IsZero() {
		elapsed := now.Sub(lastIdle)
		if elapsed >= 0 && elapsed < localQueueIdleStockoutScanInterval {
			return
		}
	}
	listOpts := metav1.ListOptions{ResourceVersion: "0"}
	if needConsistentScan {
		listOpts.ResourceVersion = ""
	}
	anyPendingOrFailed := false
	probedAny := false
	for _, gvr := range []schema.GroupVersionResource{kueueLocalQueueV1Beta2GVR, kueueLocalQueueV1Beta1GVR} {
		list, err := listOptionalDynamicResourceWithOptions(ctx, c.dynClient, gvr, listOpts)
		if err != nil {
			if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				anyPendingOrFailed = true
			}
			continue
		}
		if list == nil {
			continue
		}
		probedAny = true
		for i := range list.Items {
			lq := &list.Items[i]
			anns := lq.GetAnnotations()
			rawUntil := strings.TrimSpace(anns[annStockoutHoldUntil])
			if rawUntil == "" {
				continue
			}
			if c.multiKueueStockoutHoldEnabled {
				until, pErr := time.Parse(time.RFC3339, rawUntil)
				if pErr == nil && now.Before(until) {
					anyPendingOrFailed = true
					continue
				}
			}
			curStop, _, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy")
			lqCopy := lq.DeepCopy()
			prev := strings.TrimSpace(anns[annStockoutPrevStopPolicy])
			if prev == "" {
				prev = "None"
			}
			copyAnns := lqCopy.GetAnnotations()
			delete(copyAnns, annStockoutHoldUntil)
			delete(copyAnns, annStockoutPrevStopPolicy)
			if c.multiKueueStockoutHoldEnabled {
				if strings.TrimSpace(copyAnns[annStockoutHoldStreak]) != "" {
					copyAnns[annStockoutLastReleasedAt] = now.Format(time.RFC3339)
				}
			} else {
				delete(copyAnns, annStockoutHoldStreak)
				delete(copyAnns, annStockoutLastReleasedAt)
				delete(copyAnns, annStockoutPrevHoldDuration)
			}
			if len(copyAnns) == 0 {
				lqCopy.SetAnnotations(nil)
			} else {
				lqCopy.SetAnnotations(copyAnns)
			}
			trimmedCurStop := strings.TrimSpace(curStop)
			restored := prev
			if trimmedCurStop != "Hold" {
				restored = cmp.Or(trimmedCurStop, "None")
			} else {
				_ = unstructured.SetNestedField(lqCopy.Object, prev, "spec", "stopPolicy")
			}
			if _, uErr := c.dynClient.Resource(gvr).Namespace(lqCopy.GetNamespace()).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
				c.log.Info("Released LocalQueue stockout hold",
					"localQueue", lqCopy.GetName(),
					"namespace", lqCopy.GetNamespace(),
					"restoredStopPolicy", restored,
					"holdFeatureEnabled", c.multiKueueStockoutHoldEnabled,
				)
			} else {
				anyPendingOrFailed = true
				remediationCmd := fmt.Sprintf(
					`kubectl patch localqueue -n %s %s --type=merge -p '{"metadata":{"annotations":{"%s":null,"%s":null}},"spec":{"stopPolicy":%q}}'`,
					lqCopy.GetNamespace(), lqCopy.GetName(), annStockoutHoldUntil, annStockoutPrevStopPolicy, restored,
				)
				warnKey := "stockout-hold-release:" + lqCopy.GetNamespace() + "/" + lqCopy.GetName()
				if c.allowRateLimitedWarning(warnKey, 5*time.Minute) {
					c.log.Error(uErr, "Failed to release expired LocalQueue stockout hold; remediate manually if LocalQueue update permission was removed",
						"localQueue", lqCopy.GetName(),
						"namespace", lqCopy.GetNamespace(),
						"remediation", remediationCmd,
					)
					if c.canEmitEvents() {
						baseCtx := ctx
						if baseCtx == nil {
							baseCtx = context.Background()
						}
						evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
						msg := fmt.Sprintf("Failed to release expired stockout hold on LocalQueue %s/%s (%v); remediate with: %s",
							lqCopy.GetNamespace(), lqCopy.GetName(), uErr, remediationCmd)
						c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonStockoutHoldReleaseFailed, msg,
							events.RefFromUnstructured(lq, gvr.Group+"/"+gvr.Version, "LocalQueue"))
						cancelEv()
					}
				}
			}
		}
		// Break immediately once the first LocalQueue API version succeeds (even with 0 items)
		// because v1beta2 and v1beta1 serve the same CRD storage; querying v1beta1 redundantly
		// doubles cluster-wide LISTs and emits v1beta1 deprecation warnings.
		break
	}
	if !c.multiKueueStockoutHoldEnabled && probedAny && !anyPendingOrFailed {
		c.disabledStockoutHoldCleaned.Store(true)
		c.stockoutHoldIdleScanMu.Lock()
		if c.stockoutHoldIdleScanGen == startIdleGen {
			c.stockoutHoldNeedConsistentScan = false
		}
		c.stockoutHoldIdleScanMu.Unlock()
	}
	if c.multiKueueStockoutHoldEnabled {
		c.stockoutHoldIdleScanMu.Lock()
		if !anyPendingOrFailed && c.stockoutHoldIdleScanGen == startIdleGen {
			if needConsistentScan || !c.stockoutHoldNeedConsistentScan {
				c.stockoutHoldNeedConsistentScan = false
				c.stockoutHoldLastIdleScan = now
			}
		} else if anyPendingOrFailed {
			c.stockoutHoldLastIdleScan = time.Time{}
		}
		c.stockoutHoldIdleScanMu.Unlock()
	}
}

const (
	hibernautControllerFieldManager = "hibernaut-controller"
	maxRequeueAtClearAttempts       = 3
)

func parseRFC3339Timestamp(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t, true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	return time.Time{}, false
}

func kueueWorkloadGVRForObject(wl *unstructured.Unstructured) schema.GroupVersionResource {
	if wl != nil && strings.TrimSpace(wl.GetAPIVersion()) == "kueue.x-k8s.io/v1beta1" {
		return kueueWorkloadV1Beta1GVR
	}
	return kueueWorkloadV1Beta2GVR
}

// managedFieldsOwnsRequeueAt reports whether the given manager holds ownership of
// status.requeueState.requeueAt in Kubernetes server-side apply managedFields.
func managedFieldsOwnsRequeueAt(entries []metav1.ManagedFieldsEntry, manager string) bool {
	if manager == "" || len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		if entry.Manager != manager {
			continue
		}
		if entry.Subresource != "status" {
			continue
		}
		if entry.FieldsV1 == nil || len(entry.FieldsV1.Raw) == 0 {
			continue
		}
		var fields map[string]interface{}
		if err := json.Unmarshal(entry.FieldsV1.Raw, &fields); err != nil {
			continue
		}
		statusFields, ok := fields["f:status"].(map[string]interface{})
		if !ok {
			continue
		}
		requeueFields, ok := statusFields["f:requeueState"].(map[string]interface{})
		if !ok {
			continue
		}
		if _, owned := requeueFields["f:requeueAt"]; owned {
			return true
		}
	}
	return false
}

const (
	kueueRequeueAtCallTimeout = 5 * time.Second
	maxRequeueAtMemoEntries   = 4096
)

type requeueAtBackoffEntry struct {
	until time.Time
	step  int
}

var requeueAtErrorBackoffSchedule = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	60 * time.Second,
	5 * time.Minute,
}

func requeueAtErrorBackoff(step int) time.Duration {
	if step <= 0 {
		return requeueAtErrorBackoffSchedule[0]
	}
	if step >= len(requeueAtErrorBackoffSchedule) {
		return requeueAtErrorBackoffSchedule[len(requeueAtErrorBackoffSchedule)-1]
	}
	return requeueAtErrorBackoffSchedule[step]
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

func (c *Controller) resetRequeueAtMemo() {
	if c == nil {
		return
	}
	c.requeueAtSkipMu.Lock()
	c.requeueAtForeignRV = nil
	c.requeueAtErrBackoff = nil
	c.requeueAtSkipMu.Unlock()
}

func (c *Controller) shouldSkipRequeueAtClear(uid types.UID, rv string, now time.Time) bool {
	if c == nil || uid == "" {
		return false
	}
	c.requeueAtSkipMu.Lock()
	defer c.requeueAtSkipMu.Unlock()
	if rv != "" && c.requeueAtForeignRV != nil && c.requeueAtForeignRV[uid] == rv {
		return true
	}
	if c.requeueAtErrBackoff != nil {
		if be, ok := c.requeueAtErrBackoff[uid]; ok && now.Before(be.until) {
			return true
		}
	}
	return false
}

func (c *Controller) recordRequeueAtForeignRV(uid types.UID, rv string) {
	if c == nil || uid == "" || rv == "" {
		return
	}
	c.requeueAtSkipMu.Lock()
	if c.requeueAtForeignRV == nil {
		c.requeueAtForeignRV = make(map[types.UID]string)
	}
	if _, exists := c.requeueAtForeignRV[uid]; !exists && len(c.requeueAtForeignRV) >= maxRequeueAtMemoEntries {
		clear(c.requeueAtForeignRV)
	}
	c.requeueAtForeignRV[uid] = rv
	if c.requeueAtErrBackoff != nil {
		delete(c.requeueAtErrBackoff, uid)
	}
	c.requeueAtSkipMu.Unlock()
}

func (c *Controller) recordRequeueAtErrorBackoff(uid types.UID, now time.Time) {
	if c == nil || uid == "" {
		return
	}
	c.requeueAtSkipMu.Lock()
	if c.requeueAtErrBackoff == nil {
		c.requeueAtErrBackoff = make(map[types.UID]requeueAtBackoffEntry)
	}
	if _, exists := c.requeueAtErrBackoff[uid]; !exists && len(c.requeueAtErrBackoff) >= maxRequeueAtMemoEntries {
		clear(c.requeueAtErrBackoff)
	}
	cur := c.requeueAtErrBackoff[uid]
	c.requeueAtErrBackoff[uid] = requeueAtBackoffEntry{
		until: now.Add(requeueAtErrorBackoff(cur.step)),
		step:  cur.step + 1,
	}
	c.requeueAtSkipMu.Unlock()
}

func (c *Controller) clearRequeueAtMemoForUID(uid types.UID) {
	if c == nil || uid == "" {
		return
	}
	c.requeueAtSkipMu.Lock()
	if c.requeueAtForeignRV != nil {
		delete(c.requeueAtForeignRV, uid)
	}
	if c.requeueAtErrBackoff != nil {
		delete(c.requeueAtErrBackoff, uid)
	}
	c.requeueAtSkipMu.Unlock()
}

func (c *Controller) candidateEvictedKueueWorkloads(ctx context.Context) []*unstructured.Unstructured {
	if c.listersReady() && c.kueueEvictionIdxReady.Load() {
		c.informersMu.RLock()
		evIdx := c.kueueEvictionIdx
		lister := c.kueueWorkloadLister
		synced := c.kueueWorkloadInformerSynced
		c.informersMu.RUnlock()
		if evIdx != nil && lister != nil && synced != nil && synced() {
			keys := evIdx.EvictedWorkloadKeys()
			if len(keys) == 0 {
				return nil
			}
			out := make([]*unstructured.Unstructured, 0, len(keys))
			for _, key := range keys {
				ns, name, ok := strings.Cut(key, "/")
				if !ok || name == "" {
					continue
				}
				obj, err := lister.ByNamespace(ns).Get(name)
				if err != nil || obj == nil {
					continue
				}
				if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
					out = append(out, u)
				}
			}
			return out
		}
	}
	return c.listKueueWorkloadsReadOnly(ctx, "")
}

// reconcileExpiredControllerRequeueAt clears expired status.requeueState.requeueAt values
// that were written by hibernaut-controller during unheld MultiKueue stockout eviction.
// Kueue's SSA PatchAdmissionStatus cannot clear a field owned by a different manager via
// omitempty, so this path reads the live Workload (retaining managedFields stripped from
// the informer cache) and removes requeueAt via conflict-retried UpdateStatus only when
// managedFields attributes it to hibernaut-controller.
func (c *Controller) reconcileExpiredControllerRequeueAt(ctx context.Context) {
	if c == nil || c.dynClient == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	if c.informerGen.Load() > 0 && !c.listersReady() {
		return
	}
	if c.listersReady() && c.kueueWorkloadCRDState() != optionalCRDStateSynced {
		return
	}
	workloads := c.candidateEvictedKueueWorkloads(ctx)
	if len(workloads) == 0 {
		return
	}
	now := c.now().UTC()
	for _, wl := range workloads {
		if ctx.Err() != nil {
			return
		}
		if wl == nil || !isUnstructuredConditionTrue(wl, "Evicted") {
			continue
		}
		rawRQ, _, _ := unstructured.NestedString(wl.Object, "status", "requeueState", "requeueAt")
		rqTime, ok := parseRFC3339Timestamp(rawRQ)
		if !ok || !now.After(rqTime) {
			continue
		}
		uid := wl.GetUID()
		rv := wl.GetResourceVersion()
		if c.shouldSkipRequeueAtClear(uid, rv, now) {
			continue
		}
		c.clearExpiredControllerRequeueAt(ctx, kueueWorkloadGVRForObject(wl), wl.GetNamespace(), wl.GetName(), uid)
	}
}

func (c *Controller) clearExpiredControllerRequeueAt(ctx context.Context, gvr schema.GroupVersionResource, ns, name string, cachedUID types.UID) {
	for attempt := 0; attempt < maxRequeueAtClearAttempts; attempt++ {
		if ctx.Err() != nil {
			return
		}
		getCtx, cancelGet := withDefaultTimeout(ctx, kueueRequeueAtCallTimeout)
		wl, err := c.dynClient.Resource(gvr).Namespace(ns).Get(getCtx, name, metav1.GetOptions{})
		cancelGet()
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				c.clearRequeueAtMemoForUID(cachedUID)
				return
			}
			c.recordRequeueAtErrorBackoff(cachedUID, c.now().UTC())
			c.log.V(1).Info("Failed to read live Kueue Workload while checking expired requeueAt",
				"workload", name, "namespace", ns, "gvr", gvr.Version, "error", err.Error())
			return
		}
		if wl == nil {
			c.clearRequeueAtMemoForUID(cachedUID)
			return
		}
		wlUID := cmp.Or(wl.GetUID(), cachedUID)
		if !isUnstructuredConditionTrue(wl, "Evicted") {
			c.clearRequeueAtMemoForUID(wlUID)
			return
		}
		rawRQ, _, _ := unstructured.NestedString(wl.Object, "status", "requeueState", "requeueAt")
		rqTime, ok := parseRFC3339Timestamp(rawRQ)
		if !ok || !c.now().UTC().After(rqTime) {
			c.clearRequeueAtMemoForUID(wlUID)
			return
		}
		if !managedFieldsOwnsRequeueAt(wl.GetManagedFields(), hibernautControllerFieldManager) {
			c.recordRequeueAtForeignRV(wlUID, wl.GetResourceVersion())
			return
		}
		wl = wl.DeepCopy()
		unstructured.RemoveNestedField(wl.Object, "status", "requeueState", "requeueAt")
		if rqMap, found, _ := unstructured.NestedMap(wl.Object, "status", "requeueState"); found && len(rqMap) == 0 {
			unstructured.RemoveNestedField(wl.Object, "status", "requeueState")
		}
		updCtx, cancelUpd := withDefaultTimeout(ctx, kueueRequeueAtCallTimeout)
		_, uErr := c.dynClient.Resource(gvr).Namespace(ns).UpdateStatus(updCtx, wl, metav1.UpdateOptions{})
		cancelUpd()
		if uErr == nil {
			c.clearRequeueAtMemoForUID(wlUID)
			c.log.Info("Cleared expired controller-owned Kueue Workload requeueAt",
				"workload", name, "namespace", ns, "gvr", gvr.Version, "expiredRequeueAt", rawRQ)
			return
		} else if apierrors.IsConflict(uErr) {
			continue
		} else if apierrors.IsNotFound(uErr) {
			c.clearRequeueAtMemoForUID(wlUID)
			return
		} else {
			c.recordRequeueAtErrorBackoff(wlUID, c.now().UTC())
			c.log.Error(uErr, "Failed to clear expired controller-owned Kueue Workload requeueAt",
				"workload", name, "namespace", ns, "gvr", gvr.Version)
			return
		}
	}
	c.log.V(1).Info("Exhausted conflict retries clearing expired controller-owned Kueue Workload requeueAt",
		"workload", name, "namespace", ns, "gvr", gvr.Version)
}

func (c *Controller) deactivateKueueWorkloadForMigration(ctx context.Context, dm desiredMigration) (matched bool, deactivated bool) {
	matched, deactivated, _ = c.deactivateKueueWorkloadForMigrationDetailed(ctx, dm)
	return matched, deactivated
}

func (c *Controller) deactivateKueueWorkloadForMigrationDetailed(ctx context.Context, dm desiredMigration) (matched bool, deactivated bool, deferred bool) {
	if c == nil || c.dynClient == nil {
		return false, false, false
	}
	deferred = c.forEachMatchingKueueWorkloadForMutationWithStatus(ctx, dm, func(gvr schema.GroupVersionResource, wl *unstructured.Unstructured) bool {
		matched = true
		if active, found, _ := unstructured.NestedBool(wl.Object, "spec", "active"); found && !active {
			deactivated = true
			return true
		}
		_ = unstructured.SetNestedField(wl.Object, false, "spec", "active")
		if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, wl, metav1.UpdateOptions{}); uErr == nil {
			c.log.Info("Deactivated Kueue Workload after terminal Hibernaut failure under fallback-policy=Fail",
				"workload", wl.GetName(),
				"namespace", dm.Namespace,
				"gvr", gvr.Version,
			)
			deactivated = true
			return true
		} else {
			c.log.Error(uErr, "Failed to set spec.active=false on Kueue Workload after terminal failure",
				"workload", wl.GetName(),
				"namespace", dm.Namespace,
			)
		}
		return false
	})
	return matched, deactivated, deferred
}

var rc15RequiredStatusSchemaKeys = []string{
	"crossCluster",
	"abandonedSnapshots",
	"gcFirstFailedAt",
	"hydratedStateUID",
	"activePodUID",
	"lastSnapshotCreatedAt",
	"previousSnapshotCreatedAt",
	"hostFaultRestoreNodes",
	"collision",
	"collisionPods",
	"coldRestartCause",
	"incompatibleSnapshotIDs",
	"uploadBucketOverride",
	"templateHash",
}

func isStatusFieldNonEmptyForCRDCheck(val interface{}) bool {
	switch v := val.(type) {
	case nil:
		return false
	case bool:
		return true
	case string:
		return strings.TrimSpace(v) != ""
	case []interface{}:
		return len(v) > 0
	case []string:
		return len(v) > 0
	default:
		return true
	}
}

func (c *Controller) detectAndWarnStaleCRDSchema(
	ctx context.Context,
	ns, name string,
	desiredStatus map[string]interface{},
	updated *unstructured.Unstructured,
) {
	if c == nil || updated == nil || len(desiredStatus) == 0 {
		return
	}
	gotStatus, _, _ := unstructured.NestedMap(updated.Object, "status")
	var dropped []string
	for _, k := range rc15RequiredStatusSchemaKeys {
		wantVal, hasWant := desiredStatus[k]
		if !hasWant || !isStatusFieldNonEmptyForCRDCheck(wantVal) {
			continue
		}
		if gotStatus == nil {
			dropped = append(dropped, k)
			continue
		}
		if _, exists := gotStatus[k]; !exists {
			dropped = append(dropped, k)
		}
	}
	if len(dropped) == 0 {
		return
	}

	warnKey := ns + "/" + name
	c.warnMu.Lock()
	if c.staleCRDWarned == nil {
		c.staleCRDWarned = make(map[string]time.Time)
	}
	now := c.now()
	if last, seen := c.staleCRDWarned[warnKey]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.staleCRDWarned[warnKey] = now
	c.warnMu.Unlock()

	msg := fmt.Sprintf(
		"Hibernaut %s/%s status write dropped fields %v on API server read-back due to an outdated CustomResourceDefinition schema (Helm v3 does not upgrade crds/ during helm upgrade); apply the current CRD immediately with: kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml",
		ns, name, dropped,
	)
	c.log.Error(nil, "Detected stale Hibernaut CRD schema pruning controller status fields",
		"namespace", ns,
		"hibernaut", name,
		"droppedStatusFields", dropped,
		"remediation", "kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml",
	)
	if c.canEmitEvents() {
		c.emitEvent(
			ctx,
			corev1.EventTypeWarning,
			events.ReasonStaleHibernautCRDSchema,
			msg,
			events.RefFromUnstructured(updated, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
		)
	}
}

func (c *Controller) emitFallbackFailHaltedOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	c.warnMu.Lock()
	if c.fallbackFailHaltedWarned == nil {
		c.fallbackFailHaltedWarned = make(map[string]time.Time)
	}
	last, seen := c.fallbackFailHaltedWarned[key]
	now := c.now()
	if seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.fallbackFailHaltedWarned[key] = now
	c.warnMu.Unlock()
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonFallbackFailHalted, msg, refs...)
}

func (c *Controller) haltParentWorkloadOnTerminalFailure(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, allDesired map[string]desiredMigration) {
	if c == nil || sm == nil || dm.Completed || dm.Suspended {
		return
	}
	failReason, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	ownerRef := events.ObjectRef{
		APIVersion: dm.OwnerAPIVer,
		Kind:       cmp.Or(dm.OwnerKind, dm.WorkloadKind),
		Namespace:  dm.Namespace,
		Name:       cmp.Or(dm.OwnerName, dm.WorkloadName),
		UID:        dm.OwnerUID,
	}
	isMultiNodeLWS := dm.WorkloadKind == workload.KindStatefulSet &&
		(dm.MultiNodeLWS ||
			(c.multiNodeConfigured() && gang.IsMultiNodeOptedIn(dm.Annotations) &&
				(dm.OwnerKind == workload.KindLWS || dm.KueueOwnerKind == workload.KindLWS || dm.KueueParentOwnerKind == workload.KindLWS)))

	// FixedPodIdentity workloads (opt-in StatefulSet) and
	// multi-replica independent-tasks workloads (JobSet, Indexed Job) isolate
	// terminal failures per replica: mutatePod denies replacement pods for this failed
	// replica CR while healthy sibling replicas continue running uninterrupted.
	if (dm.WorkloadKind == workload.KindStatefulSet && !isMultiNodeLWS) || dm.WorkloadKind == workload.KindDeployment {
		isoMsg := fmt.Sprintf("Isolated terminal Failed state on %s replica %s/%s under fallback-policy=Fail (%s); healthy sibling ordinals continue running",
			dm.WorkloadKind, dm.Namespace, dm.Name, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name, isoMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
		return
	}

	if c.hasActiveIndependentSiblingReplica(ctx, dm, allDesired) {
		isoMsg := fmt.Sprintf("Isolated terminal Failed state on independent-tasks replica %s/%s of %s %s (%s); replacement pods for this replica are blocked while active sibling replicas continue",
			dm.Namespace, dm.Name, dm.WorkloadKind, dm.WorkloadName, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name+"/isolated", isoMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
		return
	}

	haltMsg := fmt.Sprintf("Halting %s %s/%s via spec.suspend=true because Hibernaut entered terminal Failed phase under fallback-policy=Fail (%s)",
		dm.WorkloadKind, dm.Namespace, dm.WorkloadName, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))

	matchedKueue, kueueDeactivated, kueueDeferred := c.deactivateKueueWorkloadForMigrationDetailed(ctx, dm)
	suspendedParent := false
	// Only mutate spec.suspend directly when either no Kueue Workload CR owns this workload
	// (and lookup was not deferred by ambiguity, unavailability, or a live Get error)
	// or Kueue deactivation (spec.active=false) succeeded, preventing admission-loop fights.
	if (!matchedKueue && !kueueDeferred) || kueueDeactivated {
		switch dm.WorkloadKind {
		case workload.KindJobSet:
			if c.dynClient != nil {
				if js, err := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if cur, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend"); !cur {
						jsCopy := js.DeepCopy()
						_ = unstructured.SetNestedField(jsCopy.Object, true, "spec", "suspend")
						if _, uErr := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Update(ctx, jsCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		case workload.KindPyTorchJob:
			if c.dynClient != nil {
				if ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if cur, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend"); !cur {
						ptjCopy := ptj.DeepCopy()
						_ = unstructured.SetNestedField(ptjCopy.Object, true, "spec", "runPolicy", "suspend")
						if _, uErr := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Update(ctx, ptjCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		case workload.KindJob:
			if c.clientset != nil {
				if job, err := c.clientset.BatchV1().Jobs(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if job.Spec.Suspend == nil || !*job.Spec.Suspend {
						jobCopy := job.DeepCopy()
						jobCopy.Spec.Suspend = ptr.To(true)
						if _, uErr := c.clientset.BatchV1().Jobs(dm.Namespace).Update(ctx, jobCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		}
	}

	isReadOnlyGangParent := isMultiNodeLWS ||
		dm.WorkloadKind == workload.KindRayCluster ||
		dm.WorkloadKind == workload.KindRayJob ||
		dm.WorkloadKind == workload.KindLWS
	if suspendedParent || kueueDeactivated {
		if kueueDeactivated && !suspendedParent && isReadOnlyGangParent {
			haltMsg = fmt.Sprintf("Halting %s %s/%s via Kueue Workload spec.active=false because Hibernaut entered terminal Failed phase under fallback-policy=Fail (%s)",
				cmp.Or(dm.OwnerKind, dm.WorkloadKind), dm.Namespace, cmp.Or(dm.OwnerName, dm.WorkloadName), cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))
		}
		c.log.Info("Halted parent workload after terminal Hibernaut failure under fallback-policy=Fail",
			"hibernaut", dm.Name,
			"namespace", dm.Namespace,
			"workloadKind", dm.WorkloadKind,
			"workloadName", dm.WorkloadName,
			"kueueDeactivated", kueueDeactivated,
			"suspendedParent", suspendedParent,
		)
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name, haltMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
	} else if kueueDeferred {
		if c.allowRateLimitedWarning("halt-kueue-defer:"+dm.Namespace+"/"+dm.Name, time.Minute) {
			c.log.Info("Deferring direct parent suspension because Kueue Workload lookup is ambiguous, unavailable, or failed",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "workloadKind", dm.WorkloadKind, "workloadName", dm.WorkloadName)
		}
	} else if !matchedKueue && isReadOnlyGangParent {
		parentKind := cmp.Or(dm.OwnerKind, dm.WorkloadKind)
		parentName := cmp.Or(dm.OwnerName, dm.WorkloadName)
		if isMultiNodeLWS {
			parentKind = workload.KindLWS
			parentName = cmp.Or(dm.KueueParentOwnerName, dm.KueueOwnerName, dm.OwnerName, dm.WorkloadName)
		}
		manualMsg := fmt.Sprintf("Hibernaut %s/%s entered terminal Failed phase under fallback-policy=Fail (%s); replacement pods are blocked, and Hibernaut has read-only RBAC on %s %s/%s (suspend, scale down, or delete it manually to stop remaining members)",
			dm.Namespace, dm.Name, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"), parentKind, dm.Namespace, parentName)
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name, manualMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
	}
}

func (c *Controller) hasActiveIndependentSiblingReplica(ctx context.Context, dm desiredMigration, allDesired map[string]desiredMigration) bool {
	if c == nil || c.dynClient == nil || len(allDesired) <= 1 || dm.WorkloadName == "" {
		return false
	}
	isIndep := dm.Annotations[annIndependentTasks] == "true"
	siblingCount := 0
	for _, sib := range allDesired {
		if sib.Namespace == dm.Namespace && sib.WorkloadKind == dm.WorkloadKind && sib.WorkloadName == dm.WorkloadName {
			siblingCount++
			if sib.Annotations[annIndependentTasks] == "true" {
				isIndep = true
			}
		}
	}
	if !isIndep || siblingCount <= 1 {
		return false
	}
	for _, sib := range allDesired {
		if sib.Namespace != dm.Namespace || sib.WorkloadKind != dm.WorkloadKind || sib.WorkloadName != dm.WorkloadName || sib.Name == dm.Name {
			continue
		}
		if sib.Completed {
			continue
		}
		sibSM, err := c.getHibernautReadOnly(ctx, sib.Namespace, sib.Name)
		if err != nil {
			// Sibling CR not yet created or transiently unreadable -> treat sibling as still active.
			return true
		}
		sibPhase, _, _ := unstructured.NestedString(sibSM.Object, "status", "phase")
		if sibPhase != "Failed" && sibPhase != "Completed" {
			return true
		}
	}
	return false
}
