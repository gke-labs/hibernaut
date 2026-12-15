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
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func cpuStartupTaintObj() corev1.Taint {
	return corev1.Taint{
		Key:    workload.CPUStartupTaintKey,
		Value:  workload.CPUStartupTaintValue,
		Effect: workload.CPUStartupTaintEffect,
	}
}

func makeCPUAgentPod(ns, name, nodeName string, ready bool) *corev1.Pod {
	condStatus := corev1.ConditionFalse
	if ready {
		condStatus = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels: map[string]string{
				"app": "hibernaut-agent-cpu",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: condStatus,
				},
			},
		},
	}
}

func TestCPUStartupTaintRemovalPreservesOtherTaintsAndUsesTestPatch(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()

	unrelatedTaint := corev1.Taint{
		Key:    "cloud.google.com/gke-spot",
		Value:  "true",
		Effect: corev1.TaintEffectNoSchedule,
	}
	nodeMulti := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-multi"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{unrelatedTaint, cpuStartupTaintObj()},
		},
	}
	nodeSingle := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-single"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{cpuStartupTaintObj()},
		},
	}
	nodeNotReady := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-notready"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{cpuStartupTaintObj()},
		},
	}

	podMulti := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-1", "cpu-node-multi", true)
	podSingle := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-2", "cpu-node-single", true)
	podNotReady := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-3", "cpu-node-notready", false)

	k8sClient := k8sfake.NewSimpleClientset(nodeMulti, nodeSingle, nodeNotReady, podMulti, podSingle, podNotReady)

	var sawTestOp atomic.Int32
	k8sClient.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pa, ok := action.(k8stesting.PatchAction)
		if !ok {
			return false, nil, nil
		}
		if pa.GetPatchType() != types.JSONPatchType {
			t.Errorf("expected JSONPatchType for startup taint removal, got %s", pa.GetPatchType())
		}
		var ops []patchOp
		if err := json.Unmarshal(pa.GetPatch(), &ops); err != nil {
			t.Errorf("unmarshal JSON patch: %v", err)
		}
		if len(ops) < 2 || ops[0].Op != "test" || ops[0].Path != "/spec/taints" {
			t.Errorf("expected conflict-safe test op on /spec/taints first, got %+v", ops)
		} else {
			sawTestOp.Add(1)
		}
		return false, nil, nil
	})

	baseNow := time.Unix(1795000000, 0).UTC()
	curNow := baseNow
	ctrl := &Controller{
		clientset:    k8sClient,
		podNamespace: "hibernaut-system",
		nowFn:        func() time.Time { return curNow },
		log:          logr.Discard(),
	}

	beforeRemovals := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_cpu_startup_taint_removals_total")
	ctrl.reconcileCPUStartupTaints(ctx)

	if sawTestOp.Load() != 2 {
		t.Fatalf("expected 2 conflict-safe JSON patches with test op, got %d", sawTestOp.Load())
	}
	afterRemovals := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_cpu_startup_taint_removals_total")
	if afterRemovals != beforeRemovals+2 {
		t.Fatalf("expected hibernaut_cpu_startup_taint_removals_total to increment by 2, got %d -> %d", beforeRemovals, afterRemovals)
	}

	// cpu-node-multi retains unrelatedTaint and drops ONLY the startup taint.
	gotMulti, err := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-multi", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotMulti.Spec.Taints) != 1 || gotMulti.Spec.Taints[0] != unrelatedTaint {
		t.Fatalf("expected cpu-node-multi to retain only unrelated taint %+v, got %+v", unrelatedTaint, gotMulti.Spec.Taints)
	}

	// cpu-node-single has zero taints remaining.
	gotSingle, err := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-single", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotSingle.Spec.Taints) != 0 {
		t.Fatalf("expected cpu-node-single to have 0 taints, got %+v", gotSingle.Spec.Taints)
	}

	// cpu-node-notready MUST keep its startup taint while hibernaut-agent-cpu is not Ready.
	gotNotReady, err := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-notready", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !nodeHasCPUStartupTaint(gotNotReady) {
		t.Fatalf("expected cpu-node-notready to retain startup taint while agent pod is not Ready")
	}

	// At +9m: still no stuck Warning Event.
	curNow = baseNow.Add(9 * time.Minute)
	ctrl.reconcileCPUStartupTaints(ctx)
	evsEarly, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	for _, ev := range evsEarly.Items {
		if ev.Reason == events.ReasonCPUStartupTaintStuck {
			t.Fatalf("unexpected early %s event before 10m threshold: %+v", events.ReasonCPUStartupTaintStuck, ev)
		}
	}

	// At +10m: Node Warning Event CPUStartupTaintStuck MUST be emitted.
	curNow = baseNow.Add(10 * time.Minute)
	ctrl.reconcileCPUStartupTaints(ctx)
	evsStuck, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	foundWarn := false
	for _, ev := range evsStuck.Items {
		if ev.Reason == events.ReasonCPUStartupTaintStuck && ev.Type == corev1.EventTypeWarning &&
			ev.InvolvedObject.Kind == "Node" && ev.InvolvedObject.Name == "cpu-node-notready" {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Fatalf("expected Warning Event %s on Node cpu-node-notready at >= 10m, got %+v", events.ReasonCPUStartupTaintStuck, evsStuck.Items)
	}
}

func TestCPUStartupTaintRemovalRetriesConcurrentMutationConflict(t *testing.T) {
	ctx := context.Background()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-race"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{cpuStartupTaintObj()},
		},
	}
	pod := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-race", "cpu-node-race", true)
	k8sClient := k8sfake.NewSimpleClientset(node, pod)

	extraTaint := corev1.Taint{
		Key:    "custom.example.com/added-concurrently",
		Value:  "yes",
		Effect: corev1.TaintEffectNoSchedule,
	}
	var patchCalls atomic.Int32
	k8sClient.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		n := patchCalls.Add(1)
		if n == 1 {
			// Simulate concurrent autoscaler taint addition causing the JSON Patch test op to fail with 422 Invalid.
			// Mutate the underlying ObjectTracker directly because client-go's Fake client holds its mutex inside reactors.
			gvr := corev1.SchemeGroupVersion.WithResource("nodes")
			raw, gErr := k8sClient.Tracker().Get(gvr, "", "cpu-node-race")
			if gErr == nil {
				cur := raw.(*corev1.Node).DeepCopy()
				cur.Spec.Taints = append(cur.Spec.Taints, extraTaint)
				_ = k8sClient.Tracker().Update(gvr, cur, "")
			}
			return true, nil, apierrors.NewInvalid(
				schema.GroupKind{Kind: "Node"},
				"cpu-node-race",
				nil,
			)
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:    k8sClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}

	removed, err := ctrl.removeCPUStartupTaintFromNode(ctx, "cpu-node-race")
	if err != nil || !removed {
		t.Fatalf("expected retry to succeed after concurrent taint conflict, got removed=%v err=%v", removed, err)
	}
	if patchCalls.Load() != 2 {
		t.Fatalf("expected 2 patch attempts (1 conflict + 1 retry), got %d", patchCalls.Load())
	}
	finalNode, err := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-race", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(finalNode.Spec.Taints) != 1 || finalNode.Spec.Taints[0] != extraTaint {
		t.Fatalf("expected concurrently added taint preserved after retry, got %+v", finalNode.Spec.Taints)
	}
}

func TestCPUStartupTaintInformerEventDrivenRemoval(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-event"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{cpuStartupTaintObj()},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(node)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)
	ctrl := &Controller{
		clientset:    k8sClient,
		dynClient:    dynClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}
	ctrl.startLeaderInformers(ctx)
	waitForInformersReadyForTest(t, ctrl)

	// Create Ready hibernaut-agent-cpu Pod in hibernaut-system; event handler should remove taint quickly.
	readyPod := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-ev", "cpu-node-event", true)
	if _, err := k8sClient.CoreV1().Pods("hibernaut-system").Create(ctx, readyPod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n, err := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-event", metav1.GetOptions{})
		if err == nil && !nodeHasCPUStartupTaint(n) {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	n, _ := k8sClient.CoreV1().Nodes().Get(ctx, "cpu-node-event", metav1.GetOptions{})
	t.Fatalf("timed out waiting for event-driven removal of CPU startup taint; taints=%s", fmt.Sprintf("%+v", n.Spec.Taints))
}

func TestCPUStartupTaintPersistentPatchFailureEmitsStuckWarning(t *testing.T) {
	ctx := context.Background()
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-patch-fail"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{cpuStartupTaintObj()},
		},
	}
	pod := makeCPUAgentPod("hibernaut-system", "hibernaut-agent-cpu-pf", "cpu-node-patch-fail", true)
	k8sClient := k8sfake.NewSimpleClientset(node, pod)
	k8sClient.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(
			schema.GroupResource{Resource: "nodes"},
			"cpu-node-patch-fail",
			fmt.Errorf("simulated RBAC denial"),
		)
	})

	baseNow := time.Unix(1795500000, 0).UTC()
	curNow := baseNow
	ctrl := &Controller{
		clientset:    k8sClient,
		podNamespace: "hibernaut-system",
		nowFn:        func() time.Time { return curNow },
		log:          logr.Discard(),
	}

	// First pass with Ready pod and failing patch must record firstSeen.
	ctrl.reconcileCPUStartupTaints(ctx)
	ctrl.cpuStartupTaintMu.Lock()
	firstSeen := ctrl.cpuStartupTaintFirstSeen["cpu-node-patch-fail"]
	ctrl.cpuStartupTaintMu.Unlock()
	if !firstSeen.Equal(baseNow) {
		t.Fatalf("expected firstSeen recorded on initial patch failure (%s), got %s", baseNow, firstSeen)
	}

	// At +10m, persistent patch failure MUST emit CPUStartupTaintStuck Warning with patch-failure context.
	curNow = baseNow.Add(10 * time.Minute)
	ctrl.reconcileCPUStartupTaints(ctx)
	evs, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	found := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonCPUStartupTaintStuck &&
			ev.Type == corev1.EventTypeWarning &&
			ev.InvolvedObject.Kind == "Node" &&
			ev.InvolvedObject.Name == "cpu-node-patch-fail" &&
			strings.Contains(ev.Message, "Node patch failed") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected CPUStartupTaintStuck Warning with patch-failure context after 10m, got %+v", evs.Items)
	}
}

func TestCPUStartupTaintMismatchWarningAndAsyncQueueOffload(t *testing.T) {
	ctx := context.Background()
	mismatchedValueTaint := corev1.Taint{
		Key:    workload.CPUStartupTaintKey,
		Value:  "ready",
		Effect: corev1.TaintEffectNoSchedule,
	}
	mismatchedEffectTaint := corev1.Taint{
		Key:    workload.CPUStartupTaintKey,
		Value:  workload.CPUStartupTaintValue,
		Effect: corev1.TaintEffectNoExecute,
	}
	nodeBadVal := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-bad-val"},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{mismatchedValueTaint}},
	}
	nodeBadEff := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-bad-eff"},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{mismatchedEffectTaint}},
	}
	nodeExact := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-node-queued"},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{cpuStartupTaintObj()}},
	}
	k8sClient := k8sfake.NewSimpleClientset(
		nodeBadVal, nodeBadEff, nodeExact,
		makeCPUAgentPod("hibernaut-system", "agent-1", "cpu-node-bad-val", true),
		makeCPUAgentPod("hibernaut-system", "agent-2", "cpu-node-bad-eff", true),
		makeCPUAgentPod("hibernaut-system", "agent-3", "cpu-node-queued", true),
	)
	var patchCalls atomic.Int32
	k8sClient.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patchCalls.Add(1)
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:      k8sClient,
		podNamespace:   "hibernaut-system",
		cpuTaintNodeCh: make(chan string, 8),
		log:            logr.Discard(),
	}

	ctrl.reconcileCPUStartupTaints(ctx)

	// Exact-tainted node MUST be offloaded to cpuTaintNodeCh with 0 inline Node patches.
	if patchCalls.Load() != 0 {
		t.Fatalf("expected 0 inline Node patches when cpuTaintNodeCh is initialized, got %d", patchCalls.Load())
	}
	select {
	case got := <-ctrl.cpuTaintNodeCh:
		if got != "cpu-node-queued" {
			t.Fatalf("expected cpu-node-queued enqueued on cpuTaintNodeCh, got %q", got)
		}
	default:
		t.Fatal("expected cpu-node-queued to be enqueued onto cpuTaintNodeCh")
	}

	// Mismatched-value and mismatched-effect nodes MUST keep their taints and emit Warning events.
	for _, nodeName := range []string{"cpu-node-bad-val", "cpu-node-bad-eff"} {
		n, err := k8sClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(n.Spec.Taints) != 1 {
			t.Fatalf("expected mismatched taint preserved on %s, got %+v", nodeName, n.Spec.Taints)
		}
	}
	evs, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	warned := map[string]bool{}
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonCPUStartupTaintStuck && ev.Type == corev1.EventTypeWarning && strings.Contains(ev.Message, "mismatched") {
			warned[ev.InvolvedObject.Name] = true
		}
	}
	if !warned["cpu-node-bad-val"] || !warned["cpu-node-bad-eff"] {
		t.Fatalf("expected mismatched taint Warnings for both nodes, got %+v", warned)
	}
}
