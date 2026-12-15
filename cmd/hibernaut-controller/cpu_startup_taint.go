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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	cpuAgentAppLabelSelector         = "app=hibernaut-agent-cpu"
	defaultCPUStartupTaintStuckAfter = 10 * time.Minute
	cpuStartupTaintPatchMaxAttempts  = 3
)

func (c *Controller) effectiveCPUStartupTaintStuckAfter() time.Duration {
	if c != nil && c.cpuStartupTaintStuckAfter > 0 {
		return c.cpuStartupTaintStuckAfter
	}
	return defaultCPUStartupTaintStuckAfter
}

func isCPUStartupTaint(t corev1.Taint) bool {
	return t.Key == workload.CPUStartupTaintKey &&
		t.Value == workload.CPUStartupTaintValue &&
		t.Effect == workload.CPUStartupTaintEffect
}

func nodeHasCPUStartupTaint(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	for _, t := range node.Spec.Taints {
		if isCPUStartupTaint(t) {
			return true
		}
	}
	return false
}

// nodeMismatchedCPUStartupTaint returns the first taint carrying CPUStartupTaintKey
// whose value or effect does not match pending:NoSchedule, if any.
func nodeMismatchedCPUStartupTaint(node *corev1.Node) (corev1.Taint, bool) {
	if node == nil {
		return corev1.Taint{}, false
	}
	for _, t := range node.Spec.Taints {
		if t.Key == workload.CPUStartupTaintKey && !isCPUStartupTaint(t) {
			return t, true
		}
	}
	return corev1.Taint{}, false
}

func isPodReadyConditionTrue(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (c *Controller) enqueueCPUStartupTaintNode(nodeName string) {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || nodeName == "" || c.cpuTaintNodeCh == nil {
		return
	}
	select {
	case c.cpuTaintNodeCh <- nodeName:
	default:
		// Periodic reconcileCPUStartupTaints sweep will still pick up the node.
		c.triggerReconcile()
	}
}

func (c *Controller) runCPUStartupTaintWorker(ctx context.Context) {
	if c == nil || c.cpuTaintNodeCh == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case nodeName := <-c.cpuTaintNodeCh:
			if strings.TrimSpace(nodeName) == "" {
				continue
			}
			c.reconcileCPUStartupTaintByNodeName(ctx, nodeName)
		}
	}
}

func (c *Controller) hasReadyCPUAgentPodOnNode(ctx context.Context, nodeName string) (bool, error) {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || nodeName == "" {
		return false, nil
	}
	ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")

	c.informersMu.RLock()
	lister := c.cpuAgentPodLister
	synced := c.cpuAgentPodInformerSynced
	c.informersMu.RUnlock()
	if lister != nil && synced != nil && synced() {
		pods, err := lister.Pods(ns).List(labels.Everything())
		if err == nil {
			for _, p := range pods {
				if p != nil && strings.TrimSpace(p.Spec.NodeName) == nodeName && isPodReadyConditionTrue(p) {
					return true, nil
				}
			}
			return false, nil
		}
	}

	if c.clientset == nil {
		return false, nil
	}
	podList, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: cpuAgentAppLabelSelector,
	})
	if err != nil {
		return false, err
	}
	for i := range podList.Items {
		p := &podList.Items[i]
		if strings.TrimSpace(p.Spec.NodeName) == nodeName && isPodReadyConditionTrue(p) {
			return true, nil
		}
	}
	return false, nil
}

// removeCPUStartupTaintFromNode removes ONLY the opt-in hibernaut-agent-cpu startup taint
// from nodeName using a conflict-safe RFC 6902 JSON Patch guarded by a "test" operation
// on /spec/taints so concurrent taint mutations by GKE/autoscaler are never overwritten.
func (c *Controller) removeCPUStartupTaintFromNode(ctx context.Context, nodeName string) (bool, error) {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || c.clientset == nil || nodeName == "" {
		return false, nil
	}
	var lastErr error
	for attempt := 0; attempt < cpuStartupTaintPatchMaxAttempts; attempt++ {
		liveNode, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				c.clearCPUStartupTaintFirstSeen(nodeName)
				return false, nil
			}
			return false, err
		}
		if !nodeHasCPUStartupTaint(liveNode) {
			c.clearCPUStartupTaintFirstSeen(nodeName)
			return false, nil
		}
		remaining := make([]corev1.Taint, 0, len(liveNode.Spec.Taints)-1)
		for _, t := range liveNode.Spec.Taints {
			if isCPUStartupTaint(t) {
				continue
			}
			remaining = append(remaining, t)
		}
		ops := []patchOp{
			{
				Op:    "test",
				Path:  "/spec/taints",
				Value: liveNode.Spec.Taints,
			},
		}
		if len(remaining) == 0 {
			ops = append(ops, patchOp{
				Op:   "remove",
				Path: "/spec/taints",
			})
		} else {
			ops = append(ops, patchOp{
				Op:    "replace",
				Path:  "/spec/taints",
				Value: remaining,
			})
		}
		patchBytes, mErr := json.Marshal(ops)
		if mErr != nil {
			return false, fmt.Errorf("marshal CPU startup taint JSON patch for node %s: %w", nodeName, mErr)
		}
		_, pErr := c.clientset.CoreV1().Nodes().Patch(ctx, nodeName, types.JSONPatchType, patchBytes, metav1.PatchOptions{})
		if pErr == nil {
			c.clearCPUStartupTaintFirstSeen(nodeName)
			metrics.Default().RecordCPUStartupTaintRemoval()
			c.log.Info("Removed opt-in hibernaut-agent-cpu startup taint after CPU agent Pod became Ready",
				"node", nodeName,
				"taint", workload.CPUStartupTaintKey+"="+workload.CPUStartupTaintValue+":"+string(workload.CPUStartupTaintEffect),
			)
			return true, nil
		}
		if apierrors.IsNotFound(pErr) {
			c.clearCPUStartupTaintFirstSeen(nodeName)
			return false, nil
		}
		lastErr = pErr
		if apierrors.IsConflict(pErr) || apierrors.IsInvalid(pErr) || strings.Contains(strings.ToLower(pErr.Error()), "test") {
			continue
		}
		return false, pErr
	}
	return false, lastErr
}

func (c *Controller) recordCPUStartupTaintFirstSeen(nodeName string, now time.Time) time.Time {
	c.cpuStartupTaintMu.Lock()
	defer c.cpuStartupTaintMu.Unlock()
	if c.cpuStartupTaintFirstSeen == nil {
		c.cpuStartupTaintFirstSeen = make(map[string]time.Time)
	}
	first, ok := c.cpuStartupTaintFirstSeen[nodeName]
	if !ok || first.IsZero() {
		c.cpuStartupTaintFirstSeen[nodeName] = now
		return now
	}
	return first
}

func (c *Controller) clearCPUStartupTaintFirstSeen(nodeName string) {
	c.cpuStartupTaintMu.Lock()
	delete(c.cpuStartupTaintFirstSeen, nodeName)
	c.cpuStartupTaintMu.Unlock()
}

func (c *Controller) resetCPUStartupTaintState() {
	c.cpuStartupTaintMu.Lock()
	c.cpuStartupTaintFirstSeen = make(map[string]time.Time)
	c.cpuStartupTaintMu.Unlock()
}

func (c *Controller) reconcileCPUStartupTaintByNodeName(ctx context.Context, nodeName string) {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || nodeName == "" {
		return
	}
	node := c.getCachedNodeReadOnly(nodeName)
	if node == nil && c.clientset != nil {
		fetched, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return
		}
		node = fetched
	}
	if node == nil || !nodeHasCPUStartupTaint(node) {
		c.clearCPUStartupTaintFirstSeen(nodeName)
		return
	}
	c.reconcileCPUStartupTaintForNode(ctx, node)
}

func (c *Controller) reconcileCPUStartupTaintForNode(ctx context.Context, node *corev1.Node) {
	if c == nil || node == nil {
		return
	}
	if badTaint, mismatched := nodeMismatchedCPUStartupTaint(node); mismatched && !nodeHasCPUStartupTaint(node) {
		if c.allowRateLimitedWarning("cpu-startup-taint-mismatch:"+node.Name, 10*time.Minute) {
			msg := fmt.Sprintf(
				"Node %s carries taint key %s with mismatched value/effect %q:%s (expected %s=%s:%s); controller will not remove it automatically",
				node.Name,
				badTaint.Key,
				badTaint.Value,
				badTaint.Effect,
				workload.CPUStartupTaintKey,
				workload.CPUStartupTaintValue,
				workload.CPUStartupTaintEffect,
			)
			c.log.Info("WARNING: "+msg, "node", node.Name)
			if c.canEmitEvents() {
				c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonCPUStartupTaintStuck, msg, events.RefFromNode(node.Name))
			}
		}
		return
	}
	if !nodeHasCPUStartupTaint(node) {
		return
	}
	now := c.now()
	firstSeen := c.recordCPUStartupTaintFirstSeen(node.Name, now)

	ready, err := c.hasReadyCPUAgentPodOnNode(ctx, node.Name)
	var patchErr error
	if err != nil {
		c.log.Error(err, "Failed checking hibernaut-agent-cpu Pod readiness for startup taint removal", "node", node.Name)
	} else if ready {
		if _, pErr := c.removeCPUStartupTaintFromNode(ctx, node.Name); pErr == nil {
			return
		} else {
			patchErr = pErr
			c.log.Error(pErr, "Failed to remove opt-in hibernaut-agent-cpu startup taint from node", "node", node.Name)
		}
	}

	threshold := c.effectiveCPUStartupTaintStuckAfter()
	if now.Sub(firstSeen) >= threshold {
		if c.allowRateLimitedWarning("cpu-startup-taint-stuck:"+node.Name, 10*time.Minute) {
			ns := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
			var msg string
			if patchErr != nil {
				msg = fmt.Sprintf(
					"Node %s has carried opt-in startup taint %s=%s:%s for %s (>= %s) despite a Ready hibernaut-agent-cpu Pod in namespace %s because Node patch failed: %v",
					node.Name,
					workload.CPUStartupTaintKey,
					workload.CPUStartupTaintValue,
					workload.CPUStartupTaintEffect,
					now.Sub(firstSeen).Round(time.Second),
					threshold.Round(time.Second),
					ns,
					patchErr,
				)
			} else {
				msg = fmt.Sprintf(
					"Node %s has carried opt-in startup taint %s=%s:%s for %s (>= %s) without a Ready hibernaut-agent-cpu Pod in namespace %s; verify agent-cpu DaemonSet scheduling, tolerations, host seccomp profile installation, and Workload Identity / GCS token readiness (required by /readyz)",
					node.Name,
					workload.CPUStartupTaintKey,
					workload.CPUStartupTaintValue,
					workload.CPUStartupTaintEffect,
					now.Sub(firstSeen).Round(time.Second),
					threshold.Round(time.Second),
					ns,
				)
			}
			c.log.Info("WARNING: "+msg, "node", node.Name)
			if c.canEmitEvents() {
				c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonCPUStartupTaintStuck, msg, events.RefFromNode(node.Name))
			}
		}
	}
}

// reconcileCPUStartupTaints inspects cluster Nodes carrying the opt-in
// startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu=pending:NoSchedule
// taint, removing it once hibernaut-agent-cpu is Ready on that node and warning if it
// remains stuck for >= 10 minutes.
func (c *Controller) reconcileCPUStartupTaints(ctx context.Context) {
	if c == nil || c.clientset == nil {
		return
	}
	var nodes []*corev1.Node
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.nodeLister
		synced := c.nodeInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			if listed, err := lister.List(labels.Everything()); err == nil {
				nodes = listed
			}
		}
	}
	if nodes == nil {
		list, err := c.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
		if err != nil {
			return
		}
		nodes = make([]*corev1.Node, 0, len(list.Items))
		for i := range list.Items {
			nodes = append(nodes, &list.Items[i])
		}
	}

	taintedNodes := make(map[string]bool)
	for _, n := range nodes {
		if ctx.Err() != nil {
			return
		}
		if n == nil {
			continue
		}
		hasExact := nodeHasCPUStartupTaint(n)
		_, hasMismatch := nodeMismatchedCPUStartupTaint(n)
		if !hasExact && !hasMismatch {
			continue
		}
		if hasExact {
			taintedNodes[n.Name] = true
			// Offload live Node GET/PATCH work to the async worker goroutine when started
			// so periodic reconcile passes stay non-blocking; fall back inline when nil.
			if c.cpuTaintNodeCh != nil {
				c.enqueueCPUStartupTaintNode(n.Name)
				continue
			}
		}
		c.reconcileCPUStartupTaintForNode(ctx, n)
	}

	c.cpuStartupTaintMu.Lock()
	for nodeName := range c.cpuStartupTaintFirstSeen {
		if !taintedNodes[nodeName] {
			delete(c.cpuStartupTaintFirstSeen, nodeName)
		}
	}
	c.cpuStartupTaintMu.Unlock()
}
