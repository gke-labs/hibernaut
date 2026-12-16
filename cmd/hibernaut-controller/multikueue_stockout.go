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
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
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

func (c *Controller) hasMatchingKueueWorkload(ctx context.Context, dm desiredMigration) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	for _, wl := range c.listKueueWorkloadsReadOnly(ctx, dm.Namespace) {
		if wl != nil && wl.GetNamespace() == dm.Namespace && matchesKueueWorkload(wl, dm) {
			return true
		}
	}
	return false
}

func (c *Controller) hasMultiKueueOriginWorkload(ctx context.Context, dm desiredMigration) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	for _, wl := range c.listKueueWorkloadsReadOnly(ctx, dm.Namespace) {
		if wl != nil && wl.GetNamespace() == dm.Namespace && matchesKueueWorkload(wl, dm) &&
			strings.TrimSpace(wl.GetLabels()[workload.LabelKueueMultiKueueOrigin]) != "" {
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
	if dm.Suspended || dm.Completed {
		return
	}
	timeout, ok := c.resolveEffectiveStockoutTimeout(dm)
	if !ok || timeout <= 0 {
		return
	}
	if strings.TrimSpace(dm.Annotations[workload.AnnotationStockoutEvict]) != "" &&
		!hasKueueQueueOrPrebuiltLabel(dm) && !c.hasMatchingKueueWorkload(ctx, dm) {
		c.emitStockoutAnnotationIgnoredOnce(ctx, sm, dm, nil)
		return
	}
	if sm != nil {
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if curPhase == "Suspended" || curPhase == "Snapshotting" || curPhase == "Failed" || strings.TrimSpace(inProg) != "" {
			return
		}
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return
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
					c.evictWorkloadOnStockout(ctx, sm, dm, p.DeepCopy(), time.Since(cond.LastTransitionTime.Time))
					return
				}
			}
		}
	}
}

func (c *Controller) evictWorkloadOnStockout(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration) {
	stockoutMsg := fmt.Sprintf("Regional Spot capacity stockout after %s; suspending workload for MultiKueue failover", waited.Round(time.Second))

	// Only evict workloads managed by a Kueue Workload CR. Never fall back to raw
	// spec.suspend=true on non-Kueue workloads because nothing would ever resume them,
	// which would permanently wedge plain annotated Jobs/JobSets/PyTorchJobs in Suspended.
	// Omit status.requeueState.requeueAt for single-cluster Kueue workloads and when the
	// LocalQueue stopPolicy=Hold mechanism is enabled, so UpdateStatus does not assign
	// field-manager ownership of requeueAt to hibernaut-controller against Kueue SSA.
	includeRequeueBackoff := c != nil && !c.multiKueueStockoutHoldEnabled &&
		(isCrossClusterOrMultiKueueMigration(dm) || c.hasMultiKueueOriginWorkload(ctx, dm) || smIsCrossCluster(sm))
	if !c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, stockoutMsg, includeRequeueBackoff) {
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
				status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				_, _ = c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			}
		}
		return
	}

	c.log.Info("Triggering regional Spot stockout suspension/eviction for MultiKueue failover",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"waited", waited.Round(time.Second).String(),
	)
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
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
			sm = updated
			c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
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

func matchesKueueWorkload(wl *unstructured.Unstructured, dm desiredMigration) bool {
	if wl == nil {
		return false
	}
	wlJobUID := strings.TrimSpace(wl.GetLabels()["kueue.x-k8s.io/job-uid"])
	prebuilt := strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload])

	// Kueue Pod and PodGroup matching: match by verified Pod or custom-CRD OwnerReference,
	// PodGroup name (refusing Workloads bound to another controller/Job or another standalone Pod),
	// or job-uid. Prebuilt Workloads without a verified OwnerReference remain blocked for KindPod
	// so standalone Pods cannot forge prebuilt-workload-name to evict an unrelated Workload.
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
		if hasVerifiedOwnerMatch {
			return true
		}
		podGroupName := ""
		if dm.Labels != nil {
			podGroupName = strings.TrimSpace(dm.Labels[workload.LabelKueuePodGroupName])
		}
		if podGroupName != "" && !hasForeignNonPodOwner {
			// Reject Workloads explicitly bound to another Job or standalone Pod UID
			// (Kueue PodGroup Workloads carry job-uid="unknown" or omit job-uid).
			foreignJobUID := wlJobUID != "" &&
				wlJobUID != "unknown" &&
				(dm.ActivePodUID == "" || wlJobUID != string(dm.ActivePodUID)) &&
				(dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID))
			if !foreignJobUID {
				wlName := wl.GetName()
				hasPGMetadata := strings.TrimSpace(wl.GetLabels()[workload.LabelKueuePodGroupName]) == podGroupName ||
					strings.TrimSpace(wl.GetAnnotations()[workload.LabelKueuePodGroupName]) == podGroupName
				if hasPGMetadata {
					return true
				}
				// A single-Pod Workload owned exclusively by another Pod (without job-uid="unknown"
				// PodGroup marker or pod-group-name metadata) must not be hijacked by a forged
				// pod-group-name label on a different Pod.
				foreignSinglePodOwner := hasPodOwnerRef && wlJobUID != "unknown"
				if !foreignSinglePodOwner {
					if wlName == podGroupName {
						return true
					}
					if suffix, ok := strings.CutPrefix(wlName, "pod-"+podGroupName+"-"); ok && isKueueShortHexHash(suffix) {
						return true
					}
				}
			}
		}
		if prebuilt != "" && wl.GetName() == prebuilt {
			return false
		}
		if wlJobUID != "" {
			if (dm.ActivePodUID != "" && wlJobUID == string(dm.ActivePodUID)) ||
				(dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID)) {
				return true
			}
		}
		return false
	}

	if prebuilt != "" && wl.GetName() == prebuilt {
		if wlJobUID != "" && (dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID)) {
			return false
		}
		for _, ref := range wl.GetOwnerReferences() {
			if ref.UID != "" && dm.OwnerUID != "" && ref.UID != dm.OwnerUID {
				return false
			}
			if (ref.Kind != "" && dm.WorkloadKind != "" && ref.Kind != dm.WorkloadKind) ||
				(ref.Name != "" && dm.WorkloadName != "" && ref.Name != dm.WorkloadName) {
				return false
			}
		}
		return true
	}
	if dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID) {
		return true
	}
	for _, ref := range wl.GetOwnerReferences() {
		if dm.OwnerUID != "" && ref.UID != "" {
			if ref.UID == dm.OwnerUID {
				return true
			}
			continue
		}
		if ref.Kind == dm.WorkloadKind && ref.Name == dm.WorkloadName && dm.WorkloadName != "" {
			return true
		}
	}
	return false
}

func (c *Controller) evictKueueWorkloadForMigration(ctx context.Context, dm desiredMigration, stockoutMsg string) bool {
	return c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, stockoutMsg, true)
}

func (c *Controller) evictKueueWorkloadForMigrationWithBackoff(ctx context.Context, dm desiredMigration, stockoutMsg string, includeRequeueBackoff bool) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	nowTime := c.now().UTC()
	now := nowTime.Format(time.RFC3339)
	requeueAt := nowTime.Add(90 * time.Second).Format(time.RFC3339)
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		if len(list.Items) == 0 {
			if gvr == kueueWorkloadV1Beta2GVR {
				return false
			}
			continue
		}
		for i := range list.Items {
			wl := list.Items[i].DeepCopy()
			if !matchesKueueWorkload(wl, dm) {
				continue
			}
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
				return true
			} else {
				if rollbackHold != nil {
					rollbackHold()
				}
				c.log.Error(uErr, "Failed to update Kueue Workload status for stockout eviction; rolled back LocalQueue hold",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
				)
			}
		}
	}
	return false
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
		if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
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
			return func() {
				curLQ, gErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Get(ctx, queueName, metav1.GetOptions{})
				if gErr != nil || curLQ == nil {
					return
				}
				revert := curLQ.DeepCopy()
				if len(origAnns) == 0 {
					revert.SetAnnotations(nil)
				} else {
					revert.SetAnnotations(origAnns)
				}
				if hadOrigStopPolicy {
					_ = unstructured.SetNestedField(revert.Object, origStopPolicy, "spec", "stopPolicy")
				} else {
					unstructured.RemoveNestedField(revert.Object, "spec", "stopPolicy")
				}
				if _, rErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Update(ctx, revert, metav1.UpdateOptions{}); rErr == nil {
					c.log.Info("Rolled back LocalQueue stopPolicy=Hold after Kueue Workload UpdateStatus failure",
						"localQueue", queueName, "namespace", dm.Namespace)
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
	if c == nil || c.dynClient == nil {
		return false, false
	}
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		if len(list.Items) == 0 {
			if gvr == kueueWorkloadV1Beta2GVR {
				return false, false
			}
			continue
		}
		for i := range list.Items {
			wl := list.Items[i].DeepCopy()
			if !matchesKueueWorkload(wl, dm) {
				continue
			}
			matched = true
			if active, found, _ := unstructured.NestedBool(wl.Object, "spec", "active"); found && !active {
				return true, true
			}
			_ = unstructured.SetNestedField(wl.Object, false, "spec", "active")
			if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, wl, metav1.UpdateOptions{}); uErr == nil {
				c.log.Info("Deactivated Kueue Workload after terminal Hibernaut failure under fallback-policy=Fail",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
					"gvr", gvr.Version,
				)
				return true, true
			} else {
				c.log.Error(uErr, "Failed to set spec.active=false on Kueue Workload after terminal failure",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
				)
			}
		}
	}
	return matched, false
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
	ownerRef := events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID}

	// FixedPodIdentity workloads (opt-in StatefulSet) and
	// multi-replica independent-tasks workloads (JobSet, Indexed Job) isolate
	// terminal failures per replica: mutatePod denies replacement pods for this failed
	// replica CR while healthy sibling replicas continue running uninterrupted.
	if dm.WorkloadKind == workload.KindStatefulSet || dm.WorkloadKind == workload.KindDeployment {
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

	matchedKueue, kueueDeactivated := c.deactivateKueueWorkloadForMigration(ctx, dm)
	suspendedParent := false
	// Only mutate spec.suspend directly when either no Kueue Workload CR owns this workload
	// or Kueue deactivation (spec.active=false) succeeded, preventing admission-loop fights.
	if !matchedKueue || kueueDeactivated {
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

	if suspendedParent || kueueDeactivated {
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
			events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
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
