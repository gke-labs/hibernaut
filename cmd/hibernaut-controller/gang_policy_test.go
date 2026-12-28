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
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestClassifyControllerGangCut(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	jobSpec := &gang.Spec{RootKind: workload.KindJob, Size: 4, SurvivorHold: true}
	raySpec := &gang.Spec{RootKind: workload.KindRayCluster, Size: 2, SurvivorHold: false}
	lwsDefSpec := &gang.Spec{RootKind: workload.KindLWS, Size: 3, SurvivorHold: false}
	lwsNoneSpec := &gang.Spec{RootKind: workload.KindLWS, Size: 3, SurvivorHold: true}
	alive := gang.RootState{Exists: true}
	spotNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "s0", Labels: map[string]string{"cloud.google.com/gke-spot": "true"}}}
	stdNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n0", Labels: map[string]string{"cloud.google.com/gke-provisioning": "standard"}}}
	flexNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:        "f0",
		Labels:      map[string]string{"cloud.google.com/gke-provisioning": "flex-start"},
		Annotations: map[string]string{gangAnnGKEMachineTerminationDatetime: now.Add(2 * time.Minute).Format(time.RFC3339)},
	}}
	condPod := func(ct corev1.PodConditionType, reason string) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: ct, Status: corev1.ConditionTrue, Reason: reason}}}}
	}

	cases := []struct {
		name        string
		pod         *corev1.Pod
		node        *corev1.Node
		spec        *gang.Spec
		idx         int
		rootDeleted bool
		rs          gang.RootState
		rsErr       error
		agentReason string
		want        gangCutClassification
	}{
		{"sched_cond", condPod(corev1.DisruptionTarget, "PreemptionByScheduler"), spotNode, jobSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSchedulerPreemption, false, true}},
		{"sched_status_preempted", &corev1.Pod{Status: corev1.PodStatus{Reason: "Preempted"}}, spotNode, jobSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSchedulerPreemption, false, true}},
		{"sched_agent_preempted", &corev1.Pod{}, spotNode, jobSpec, 0, false, alive, nil, "Preempted", gangCutClassification{gang.CutReasonSchedulerPreemption, false, true}},
		{"kueue_evicted", &corev1.Pod{}, spotNode, jobSpec, 0, false, gang.RootState{Exists: true, Evicted: true}, nil, "spot", gangCutClassification{gang.CutReasonKueueEviction, false, true}},
		{"root_suspended", &corev1.Pod{}, spotNode, jobSpec, 0, false, gang.RootState{Exists: true, Suspended: true}, nil, "spot", gangCutClassification{gang.CutReasonRootSuspended, false, true}},
		{"eviction_api", condPod(corev1.DisruptionTarget, "EvictionByEvictionAPI"), spotNode, jobSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonEvictionAPI, false, true}},
		{"root_deleted", &corev1.Pod{}, spotNode, nil, 0, true, gang.RootState{}, nil, "spot", gangCutClassification{gang.CutReasonRootDeleted, false, true}},
		{"flex_start_reason", &corev1.Pod{}, flexNode, jobSpec, 0, false, alive, nil, workload.FlexStartPlannedHandoffReason, gangCutClassification{gang.CutReasonFlexStartMRD, false, true}},
		{"flex_start_imminent_shutdown", &corev1.Pod{}, flexNode, jobSpec, 0, false, alive, nil, "shutdown", gangCutClassification{gang.CutReasonFlexStartMRD, false, true}},
		{"flex_start_imminent_node_shutdown", &corev1.Pod{}, flexNode, jobSpec, 0, false, alive, nil, gang.CutReasonNodeShutdown, gangCutClassification{gang.CutReasonFlexStartMRD, false, true}},
		{"ray_spot_forced", &corev1.Pod{}, spotNode, raySpec, 1, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSpot, true, true}},
		{"lws_default_forced", &corev1.Pod{}, spotNode, lwsDefSpec, 1, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSpot, true, true}},
		{"lws_none_leader_forced", &corev1.Pod{}, spotNode, lwsNoneSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSpot, true, true}},
		{"lws_none_worker_m1", &corev1.Pod{}, spotNode, lwsNoneSpec, 1, false, alive, nil, "spot", gangCutClassification{gang.CutReasonSpot, true, false}},
		{"unknown_prestop", &corev1.Pod{}, spotNode, jobSpec, 0, false, alive, nil, "prestop", gangCutClassification{gang.CutReasonUnknown, false, true}},
		{"unknown_empty", &corev1.Pod{}, spotNode, jobSpec, 0, false, alive, nil, "", gangCutClassification{gang.CutReasonUnknown, false, true}},
		{"unknown_disruption_cond", condPod(corev1.DisruptionTarget, "DeletionByTaintManager"), spotNode, jobSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonUnknown, false, true}},
		{"unknown_root_err", &corev1.Pod{}, spotNode, jobSpec, 0, false, gang.RootState{}, errors.New("boom"), "spot", gangCutClassification{gang.CutReasonUnknown, false, true}},
		{"host_maint_nonspot", &corev1.Pod{}, stdNode, jobSpec, 0, false, alive, nil, "host-maintenance", gangCutClassification{gang.CutReasonHostMaintenance, false, false}},
		{"host_maint_on_spot_node", &corev1.Pod{}, spotNode, jobSpec, 0, false, alive, nil, "host-maintenance", gangCutClassification{gang.CutReasonSpot, true, false}},
		{"spot_reason_on_standard_node", &corev1.Pod{}, stdNode, jobSpec, 0, false, alive, nil, "spot", gangCutClassification{gang.CutReasonHostMaintenance, false, false}},
	}
	for _, tc := range cases {
		got := classifyControllerGangCut(tc.pod, tc.node, tc.spec, tc.idx, tc.rootDeleted, tc.rs, tc.rsErr, tc.agentReason, now)
		if got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestGangPolicyRPCForcedM2AndNonSpotHostMaintenanceAndBindTimeout(t *testing.T) {
	ctx := context.Background()
	indexed := batchv1.IndexedCompletion
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "train", Namespace: "default", UID: "job-pol",
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
		},
		Spec: batchv1.JobSpec{
			CompletionMode: &indexed,
			Completions:    ptr.To(int32(2)),
			Parallelism:    ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Subdomain:     "train",
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "app", Image: "img:1"}},
				},
			},
		},
	}
	makePod := func(name, uid, node, idx string, anns map[string]string, gpu bool) *corev1.Pod {
		a := map[string]string{
			"hibernaut.gke.io/injected": "true",
			gang.AnnMultiNode:           "true",
			gang.AnnGangID:              "job-pol",
			gang.AnnGangIndex:           idx,
			gang.AnnGangSize:            "2",
			gang.AnnGangGen:             "1",
		}
		for k, v := range anns {
			a[k] = v
		}
		var res corev1.ResourceRequirements
		if gpu {
			res.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", UID: metav1.ObjectMeta{}.UID,
				Labels:      map[string]string{batchv1.JobCompletionIndexAnnotation: idx},
				Annotations: a,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "job-pol", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "app", Image: "img:1", Resources: res}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.116.0.1" + idx},
		}
	}

	p0 := makePod("train-0", "u0", "n0", "0", map[string]string{gang.AnnGangMode: gang.ModeSurvivorHold}, true)
	p0.UID = "u0"
	p0.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "PreemptionByScheduler"}}
	p1 := makePod("train-1", "u1", "n1", "1", nil, true)
	p1.UID = "u1"
	n0 := makeTestNode("n0", "10.116.0.0/24")
	n0.Labels = map[string]string{"cloud.google.com/gke-provisioning": "standard"}
	n1 := makeTestNode("n1", "10.116.1.0/24")
	n1.Labels = map[string]string{"cloud.google.com/gke-provisioning": "standard"}

	kube := k8sfake.NewSimpleClientset(job, p0, p1, n0, n1)
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	now := c.now()
	pol, err := gang.ParseHoldPolicy(`{"nonSpotGPU":{"mode":"auto","bindTimeout":"240s","holdTimeout":"720s","maxHoldNodes":8}}`)
	if err != nil {
		t.Fatal(err)
	}
	c.gang.holdPolicy = pol

	seed := func(mode string, modeExplicit bool) {
		_, _, err := c.mutateGangRecord(ctx, "job-pol", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(&gang.Spec{ID: "job-pol", WKey: "default/train", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 2, SurvivorHold: true}, gang.DefaultVIPCIDR, mode, gang.DefaultHoldTimeout, "fp", false, now)
			r.ModeExplicit = modeExplicit
			r.Phase = gang.PhaseRunning
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u0", PodName: "train-0", Namespace: "default", NodeName: "n0", PodIP: "10.116.0.10", HasGPU: true, GPUCount: 1, State: gang.MemberReady}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u1", PodName: "train-1", Namespace: "default", NodeName: "n1", PodIP: "10.116.0.11", HasGPU: true, GPUCount: 1, State: gang.MemberReady}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// 1. PreemptionByScheduler overrides explicit gang-mode=survivor-hold and captures PreemptedIndexes=[0].
	seed(gang.ModeSurvivorHold, true)
	body, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "train-0", ExpectedPodUID: "u0",
		Gang: gang.ActionRef{ID: "job-pol", Index: 0, Gen: 1}, Reason: "spot",
	})
	code := 0
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "n0", body, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("cut status = %d", code)
	}
	rec := mustGetGang(t, c, "job-pol")
	if rec.CutMode != gang.ModeFullGang || !slices.Equal(rec.PreemptedIndexes, []int{0}) || rec.LastReason != gang.CutReasonSchedulerPreemption {
		t.Fatalf("forced cut: mode=%s preempted=%v reason=%s", rec.CutMode, rec.PreemptedIndexes, rec.LastReason)
	}

	// Verify cut-reason telemetry metric emitted.
	metrics.Default().EnableControllerMetrics()
	rr := httptest.NewRecorder()
	metrics.Default().Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rr.Body.String(), `hibernaut_gang_cuts_total{reason="scheduler-preemption",mode="full-gang"}`) {
		t.Fatalf("expected hibernaut_gang_cuts_total in metrics output")
	}

	// 2. Non-Spot host maintenance on p1 selects nonSpotGPU (bind=240s, hold=720s, survivor-hold).
	seed(gang.ModeAuto, false)
	body1, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "train-1", ExpectedPodUID: "u1",
		Gang: gang.ActionRef{ID: "job-pol", Index: 1, Gen: 1}, Reason: gang.CutReasonHostMaintenance,
	})
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "n1", body1, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("host-maint cut status = %d", code)
	}
	rec = mustGetGang(t, c, "job-pol")
	if rec.CutMode != gang.ModeSurvivorHold || rec.CutHoldTimeoutSec != 720 || rec.BindTimeoutSec != 240 {
		t.Fatalf("nonSpotGPU cut: mode=%s hold=%d bind=%d", rec.CutMode, rec.CutHoldTimeoutSec, rec.BindTimeoutSec)
	}

	// 3. unboundHoldM1Victims ignores old victim Pod, detects unbound replacement, and accepts bound replacement.
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	c.informersMu.Lock()
	c.podLister = corelisters.NewPodLister(idx)
	c.podInformerSynced = func() bool { return true }
	c.informersMu.Unlock()
	c.informersSynced.Store(true)

	holdRec := &gang.Record{
		ID: "job-pol", Namespace: "default", Size: 2, Phase: gang.PhaseHoldM1,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodUID: "u0", Victim: false, State: gang.MemberAligned},
			1: {Index: 1, PodUID: "u1", Victim: true, State: gang.MemberCommitted},
		},
	}
	_ = idx.Add(p1) // original committed victim still bound to n1
	if len(c.unboundHoldM1Victims(holdRec)) == 0 {
		t.Fatal("expected old committed victim Pod not to count as bound replacement")
	}
	repl := makePod("train-1-new", "u1-new", "", "1", nil, true)
	repl.UID = "u1-new"
	repl.Status.Phase = corev1.PodPending
	_ = idx.Add(repl)
	if len(c.unboundHoldM1Victims(holdRec)) == 0 {
		t.Fatal("expected pending unbound replacement to be reported unbound")
	}
	replBound := repl.DeepCopy()
	replBound.Spec.NodeName = "n2"
	_ = idx.Update(replBound)
	if len(c.unboundHoldM1Victims(holdRec)) > 0 {
		t.Fatal("expected bound replacement to satisfy bind check")
	}

	// 4. Huge SaveEstSec clamps cleanly without overflowing int64 (align budget stays MinAlignTimeout).
	now = time.Now().UTC().Truncate(time.Second)
	c.nowFn = func() time.Time { return now }
	seed(gang.ModeAuto, false)
	bodyHuge, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "train-1", ExpectedPodUID: "u1",
		Gang: gang.ActionRef{ID: "job-pol", Index: 1, Gen: 1}, Reason: gang.CutReasonHostMaintenance,
		SaveEstSec: math.MaxInt64,
	})
	var rpcResp gang.RPCResponse
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "n1", bodyHuge, func(sc int, r any, _ string, _ bool) {
		code = sc
		if rr, ok := r.(gang.RPCResponse); ok {
			rpcResp = rr
		}
	})
	if code != http.StatusOK || !rpcResp.OK {
		t.Fatalf("MaxInt64 SaveEstSec cut failed: code=%d resp=%+v", code, rpcResp)
	}
	rec = mustGetGang(t, c, "job-pol")
	if wantAlign := now.Add(gang.MinAlignTimeout).Unix(); rec.AlignDeadlineUnix != wantAlign {
		t.Fatalf("expected clamped AlignDeadlineUnix=%d, got %d", wantAlign, rec.AlignDeadlineUnix)
	}

	// 5. Expired DeletionTimestamp cut request is declined instead of extended to now+5s.
	seed(gang.ModeAuto, false)
	expPod := p1.DeepCopy()
	expTS := metav1.NewTime(now.Add(-2 * time.Second))
	expPod.DeletionTimestamp = &expTS
	if _, err := kube.CoreV1().Pods("default").Update(ctx, expPod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = idx.Update(expPod)
	rpcResp = gang.RPCResponse{}
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "n1", body1, func(sc int, r any, _ string, _ bool) {
		code = sc
		if rr, ok := r.(gang.RPCResponse); ok {
			rpcResp = rr
		}
	})
	if rpcResp.OK || !strings.Contains(strings.ToLower(rpcResp.Error), "deadline expired") {
		t.Fatalf("expected expired DeletionTimestamp cut declined, got code=%d resp=%+v", code, rpcResp)
	}
	if rec = mustGetGang(t, c, "job-pol"); rec.Phase != gang.PhaseRunning {
		t.Fatalf("expected gang to remain Running after expired cut decline, got %s", rec.Phase)
	}

	// 6. findLateForcedFullGangVictim ignores PodGC/TaintManager only for an already-committed
	// source victim Pod on the recorded node, and still escalates otherwise.
	setVictimCond := func(reason, node, restoreFrom string) {
		vp := p1.DeepCopy()
		vp.Spec.NodeName = node
		if restoreFrom != "" {
			vp.Annotations[annRestoreFrom] = restoreFrom
		}
		vp.Status.Conditions = []corev1.PodCondition{{
			Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: reason,
		}}
		_ = idx.Update(vp)
	}
	lateRec := &gang.Record{
		ID: "job-pol", Namespace: "default", Size: 2, Gen: 2,
		Phase: gang.PhaseHoldM1, CutMode: gang.ModeSurvivorHold,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodName: "train-0", PodUID: "u0", NodeName: "n0", Victim: false, State: gang.MemberAligned},
			1: {Index: 1, PodName: "train-1", PodUID: "u1", NodeName: "n1", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-1"},
		},
	}
	for _, reason := range []string{"DeletionByPodGC", "DeletionByTaintManager"} {
		setVictimCond(reason, "n1", "")
		if vi, vr, ok := c.findLateForcedFullGangVictim(lateRec); ok {
			t.Fatalf("expected %s ignored on committed source victim, got idx=%d reason=%q", reason, vi, vr)
		}
	}
	// PreemptionByScheduler still escalates even on a committed source victim.
	setVictimCond("PreemptionByScheduler", "n1", "")
	if vi, vr, ok := c.findLateForcedFullGangVictim(lateRec); !ok || vi != 1 || vr != gang.CutReasonSchedulerPreemption {
		t.Fatalf("expected PreemptionByScheduler escalation, got idx=%d reason=%q ok=%v", vi, vr, ok)
	}
	// Replacement Pod carrying restore-from=snap-1 still escalates on DeletionByTaintManager.
	setVictimCond("DeletionByTaintManager", "n1", "snap-1")
	if _, _, ok := c.findLateForcedFullGangVictim(lateRec); !ok {
		t.Fatal("expected DeletionByTaintManager to escalate on replacement Pod")
	}
	// Different node still escalates.
	setVictimCond("DeletionByTaintManager", "n2", "")
	if _, _, ok := c.findLateForcedFullGangVictim(lateRec); !ok {
		t.Fatal("expected DeletionByTaintManager to escalate when node differs from recorded source")
	}
	// Uncommitted victim still escalates.
	lateRec.Members[1].State = gang.MemberAligned
	setVictimCond("DeletionByPodGC", "n1", "")
	if _, _, ok := c.findLateForcedFullGangVictim(lateRec); !ok {
		t.Fatal("expected DeletionByPodGC to escalate on uncommitted victim")
	}
}

func TestGangPolicySpotCPUDefaultAndBindTimeoutRevGuard(t *testing.T) {
	ctx := context.Background()
	indexed := batchv1.IndexedCompletion
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-train", Namespace: "default", UID: "job-spot-cpu",
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
		},
		Spec: batchv1.JobSpec{
			CompletionMode: &indexed,
			Completions:    ptr.To(int32(2)),
			Parallelism:    ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Subdomain:     "cpu-train",
					RestartPolicy: corev1.RestartPolicyNever,
					Containers:    []corev1.Container{{Name: "app", Image: "img:1"}},
				},
			},
		},
	}
	makeCPUPod := func(name, node, idx string, anns map[string]string) *corev1.Pod {
		a := map[string]string{
			"hibernaut.gke.io/injected": "true",
			gang.AnnMultiNode:           "true",
			gang.AnnGangID:              "job-spot-cpu",
			gang.AnnGangIndex:           idx,
			gang.AnnGangSize:            "2",
			gang.AnnGangGen:             "1",
		}
		for k, v := range anns {
			a[k] = v
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				Labels:      map[string]string{batchv1.JobCompletionIndexAnnotation: idx},
				Annotations: a,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "cpu-train", UID: "job-spot-cpu", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "app", Image: "img:1"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.116.0.2" + idx},
		}
	}

	p0 := makeCPUPod("cpu-train-0", "s0", "0", nil)
	p0.UID = "cu0"
	p1 := makeCPUPod("cpu-train-1", "s1", "1", map[string]string{gang.AnnGangMode: gang.ModeFullGang})
	p1.UID = "cu1"
	s0 := makeTestNode("s0", "10.116.0.0/24")
	s0.Labels = map[string]string{"cloud.google.com/gke-spot": "true"}
	s1 := makeTestNode("s1", "10.116.1.0/24")
	s1.Labels = map[string]string{"cloud.google.com/gke-spot": "true"}

	kube := k8sfake.NewSimpleClientset(job, p0, p1, s0, s1)
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	now := c.now()
	spec := &gang.Spec{
		ID: "job-spot-cpu", WKey: "default/cpu-train", Namespace: "default",
		RootKind: workload.KindJob, RootName: "cpu-train", Size: 2, SurvivorHold: true,
	}
	seedRunning := func() {
		_, _, err := c.mutateGangRecord(ctx, "job-spot-cpu", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultCPUHoldTimeout, "fp", false, now)
			r.Phase = gang.PhaseRunning
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "cu0", PodName: "cpu-train-0", Namespace: "default", NodeName: "s0", PodIP: "10.116.0.20", State: gang.MemberReady}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "cu1", PodName: "cpu-train-1", Namespace: "default", NodeName: "s1", PodIP: "10.116.0.21", State: gang.MemberReady}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// 1. Default spotCPU policy (auto) routes an eligible unannotated Spot CPU cut to survivor-hold (180s/300s).
	seedRunning()
	body0, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "cpu-train-0", ExpectedPodUID: "cu0",
		Gang: gang.ActionRef{ID: "job-spot-cpu", Index: 0, Gen: 1}, Reason: gang.CutReasonSpot,
	})
	code := 0
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "s0", body0, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("spotCPU default cut status = %d", code)
	}
	rec := mustGetGang(t, c, "job-spot-cpu")
	if rec.CutMode != gang.ModeSurvivorHold || rec.CutHoldTimeoutSec != 300 || rec.BindTimeoutSec != 180 ||
		!rec.Members[0].Victim || rec.Members[1].Victim || rec.LastReason != gang.CutReasonSpot {
		t.Fatalf("spotCPU default cut: mode=%s hold=%d bind=%d v0=%v v1=%v reason=%s",
			rec.CutMode, rec.CutHoldTimeoutSec, rec.BindTimeoutSec, rec.Members[0].Victim, rec.Members[1].Victim, rec.LastReason)
	}

	// 2. Explicit gang-mode=full-gang override routes Spot CPU cut to full-gang keeping original victim index.
	seedRunning()
	body1, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "cpu-train-1", ExpectedPodUID: "cu1",
		Gang: gang.ActionRef{ID: "job-spot-cpu", Index: 1, Gen: 1}, Reason: gang.CutReasonSpot,
	})
	c.handleGangAgentAction(ctx, internalauth.ActionGangCutRequest, "s1", body1, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("spotCPU full-gang override cut status = %d", code)
	}
	rec = mustGetGang(t, c, "job-spot-cpu")
	if rec.CutMode != gang.ModeFullGang || !slices.Equal(rec.PreemptedIndexes, []int{1}) || rec.LastReason != gang.CutReasonSpot {
		t.Fatalf("spotCPU full-gang override cut: mode=%s preempted=%v reason=%s",
			rec.CutMode, rec.PreemptedIndexes, rec.LastReason)
	}

	// 3. Stale-revision HoldM1 bind-timeout observation does not escalate after a concurrent Rev bump.
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = idx.Add(p0)
	_ = idx.Add(p1) // original committed victim only; no bound replacement in cache
	c.informersMu.Lock()
	c.podLister = corelisters.NewPodLister(idx)
	c.podInformerSynced = func() bool { return true }
	c.informersMu.Unlock()
	c.informersSynced.Store(true)

	seeded, _, err := c.mutateGangRecord(ctx, "job-spot-cpu", func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeSurvivorHold, gang.DefaultCPUHoldTimeout, "fp", false, now)
		r.ModeExplicit = true
		r.Gen = 2
		r.Rev = 10
		r.Phase = gang.PhaseHoldM1
		r.CutMode = gang.ModeSurvivorHold
		r.BindDeadlineUnix = now.Add(-10 * time.Second).Unix()
		r.HoldDeadlineUnix = now.Add(200 * time.Second).Unix()
		r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "cu0", PodName: "cpu-train-0", Namespace: "default", NodeName: "s0", PodIP: "10.116.0.20", State: gang.MemberAligned}
		r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "cu1", PodName: "cpu-train-1", Namespace: "default", NodeName: "s1", PodIP: "10.116.0.21", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-1"}
		return r, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stale := seeded.Clone()
	current, _, err := c.mutateGangRecord(ctx, "job-spot-cpu", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Members[1].State = gang.MemberStaged
		cur.Members[1].PodUID = "cu1-new"
		cur.Rev++
		return cur, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	c.runGangLeaderTickRecord(ctx, stale, now, 0)
	if got := mustGetGang(t, c, "job-spot-cpu"); got.Phase != gang.PhaseHoldM1 {
		t.Fatalf("expected stale-rev bind timeout tick to stay in HoldM1, got %s", got.Phase)
	}
	// Once re-observed at the current Rev with no bound replacement, bind timeout escalates.
	_ = idx.Delete(p1)
	c.runGangLeaderTickRecord(ctx, current, now, 0)
	if got := mustGetGang(t, c, "job-spot-cpu"); got.Phase != gang.PhaseEscalating {
		t.Fatalf("expected current-rev unbound bind timeout tick to escalate, got %s", got.Phase)
	}

	// 4. Stalled shard watch with a single Rev bump (victim transitioned to Staged in live CM
	//    while informer stays frozen at Rev 10) refreshes lastShardCM on the no-op tick and
	//    escalates on the bind deadline (not hold deadline) on the next tick; an unrelated
	//    Rev bump escalates immediately on the bind deadline.
	t.Run("stalled_shard_watch_refreshes_and_escalates_on_bind_deadline", func(t *testing.T) {
		shardName := gang.ShardName("job-spot-cpu")
		shardIdx := gang.ShardIndex("job-spot-cpu")
		r10 := seeded.Clone()
		r10.Rev = 10
		raw10, mErr := marshalGangRecord(r10, "job-spot-cpu")
		if mErr != nil {
			t.Fatal(mErr)
		}
		r11 := r10.Clone()
		r11.Rev = 11
		r11.Members[1].State = gang.MemberStaged
		r11.Members[1].PodUID = "cu1-gone"
		raw11, mErr := marshalGangRecord(r11, "job-spot-cpu")
		if mErr != nil {
			t.Fatal(mErr)
		}
		cm10 := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: "hibernaut-system", UID: "shard-u1", ResourceVersion: "10"},
			Data:       map[string]string{"job-spot-cpu": string(raw10)},
		}
		cm11 := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: "hibernaut-system", UID: "shard-u1", ResourceVersion: "11"},
			Data:       map[string]string{"job-spot-cpu": string(raw11)},
		}
		sKube := k8sfake.NewSimpleClientset(job, p0, s0, s1, cm11)
		sc := newTestGangController(t, sKube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		sc.nowFn = func() time.Time { return now }
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = podIdx.Add(p0)
		sc.informersMu.Lock()
		sc.podLister = corelisters.NewPodLister(podIdx)
		sc.podInformerSynced = func() bool { return true }
		sc.informersMu.Unlock()
		sc.informersSynced.Store(true)
		cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = cmIdx.Add(cm10) // frozen at RV 10
		sc.gang.shardInfStarted = true
		sc.gang.shardLister = corelisters.NewConfigMapLister(cmIdx)
		sc.gang.shardSynced = func() bool { return true }

		// First tick sees cached r10, defers (no-op) because victim 1 changed in live r11,
		// and records cm11 (RV 11) into lastShardCM despite !anyPersist.
		sc.runGangLeaderTickRecord(ctx, sc.getCachedGangRecord("job-spot-cpu"), now, 0)
		cached := sc.getCachedGangRecord("job-spot-cpu")
		if cached == nil || cached.Rev != 11 {
			t.Fatalf("expected !anyPersist to refresh shard %d cache to rev 11, got %+v", shardIdx, cached)
		}
		if got := mustGetGang(t, sc, "job-spot-cpu"); got.Phase != gang.PhaseHoldM1 {
			t.Fatalf("expected first tick to defer while victim 1 transitioned, got %s", got.Phase)
		}
		// Next tick (+1s, still well before HoldDeadlineUnix +200s) escalates on bind deadline.
		sc.runGangLeaderTickRecord(ctx, cached, now.Add(time.Second), 0)
		got := mustGetGang(t, sc, "job-spot-cpu")
		if got.Phase != gang.PhaseEscalating || got.LastReason != "hold replacement bind deadline expired" {
			t.Fatalf("expected bind-deadline escalation, got phase=%s reason=%q", got.Phase, got.LastReason)
		}
	})

	// 5. Repeated MemberFailed(WaitTimeout) stays idempotent and does not starve bind deadline.
	t.Run("repeated_wait_timeout_does_not_starve_bind_deadline", func(t *testing.T) {
		resetRec, _, rErr := c.mutateGangRecord(ctx, "job-spot-cpu", func(*gang.Record) (*gang.Record, bool, error) {
			r := seeded.Clone()
			ch, res := gang.Advance(r, gang.Event{
				Kind: gang.EventReport, Index: 1, Gen: 2, State: gang.MemberFailed,
				PodUID: "cu1", SnapshotStillValid: true, WaitTimeout: true, Detail: "wait-1",
			}, now)
			if !ch || !res.Accepted {
				return nil, false, fmt.Errorf("initial WaitTimeout failed: ch=%v res=%+v", ch, res)
			}
			return r, true, nil
		})
		if rErr != nil {
			t.Fatal(rErr)
		}
		obs := resetRec.Clone()
		for i := 0; i < 3; i++ {
			after, changed, mErr := c.mutateGangRecord(ctx, "job-spot-cpu", func(cur *gang.Record) (*gang.Record, bool, error) {
				ch, res := gang.Advance(cur, gang.Event{
					Kind: gang.EventReport, Index: 1, Gen: 2, State: gang.MemberFailed,
					PodUID: "cu1", SnapshotStillValid: true, WaitTimeout: true, Detail: "wait-repeat",
				}, now.Add(time.Duration(i+1)*time.Second))
				if !res.Accepted {
					return cur, false, fmt.Errorf("repeated WaitTimeout rejected: %+v", res)
				}
				return cur, ch, nil
			})
			if mErr != nil {
				t.Fatal(mErr)
			}
			if changed || after == nil || after.Rev != obs.Rev {
				t.Fatalf("expected idempotent WaitTimeout, got changed=%v after=%+v wantRev=%d", changed, after, obs.Rev)
			}
		}
		c.runGangLeaderTickRecord(ctx, obs, now.Add(4*time.Second), 0)
		got := mustGetGang(t, c, "job-spot-cpu")
		if got.Phase != gang.PhaseEscalating || got.LastReason != "hold replacement bind deadline expired" {
			t.Fatalf("expected bind-deadline escalation after repeated WaitTimeout, got phase=%s reason=%q", got.Phase, got.LastReason)
		}
	})

	// 6. Observed victim B still unbound escalates even while unrelated victim A transitions.
	t.Run("victim_b_unbound_while_victim_a_transitions", func(t *testing.T) {
		job3 := job.DeepCopy()
		job3.Name = "cpu-train-3"
		job3.UID = "job-spot-cpu-3"
		job3.Spec.Completions = ptr.To(int32(3))
		job3.Spec.Parallelism = ptr.To(int32(3))
		spec3 := &gang.Spec{
			ID: "job-spot-cpu-3", WKey: "default/cpu-train-3", Namespace: "default",
			RootKind: workload.KindJob, RootName: "cpu-train-3", Size: 3, SurvivorHold: true,
		}
		k3 := k8sfake.NewSimpleClientset(job3, s0, s1)
		c3 := newTestGangController(t, k3, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c3.nowFn = func() time.Time { return now }
		podIdx3 := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		c3.informersMu.Lock()
		c3.podLister = corelisters.NewPodLister(podIdx3)
		c3.podInformerSynced = func() bool { return true }
		c3.informersMu.Unlock()
		c3.informersSynced.Store(true)

		obs3, _, sErr := c3.mutateGangRecord(ctx, "job-spot-cpu-3", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(spec3, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultCPUHoldTimeout, "fp", false, now)
			r.Gen = 2
			r.Rev = 10
			r.Phase = gang.PhaseHoldM1
			r.CutMode = gang.ModeSurvivorHold
			r.BindDeadlineUnix = now.Add(-5 * time.Second).Unix()
			r.HoldDeadlineUnix = now.Add(200 * time.Second).Unix()
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u0", PodName: "p0", Namespace: "default", NodeName: "s0", PodIP: "10.116.0.10", State: gang.MemberAligned}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u1", PodName: "p1", Namespace: "default", NodeName: "s1", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-1"}
			r.Members[2] = &gang.MemberRecord{Index: 2, PodUID: "u2", PodName: "p2", Namespace: "default", NodeName: "s1", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-2"}
			return r, true, nil
		})
		if sErr != nil {
			t.Fatal(sErr)
		}
		// Victim A (index 1) transitions to Staged and bumps Rev; victim B (index 2) stays unbound.
		if _, _, uErr := c3.mutateGangRecord(ctx, "job-spot-cpu-3", func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.Members[1].State = gang.MemberStaged
			cur.Members[1].PodUID = "u1-new"
			cur.Rev++
			return cur, true, nil
		}); uErr != nil {
			t.Fatal(uErr)
		}
		c3.runGangLeaderTickRecord(ctx, obs3.Clone(), now, 0)
		got := mustGetGang(t, c3, "job-spot-cpu-3")
		if got.Phase != gang.PhaseEscalating || got.LastReason != "hold replacement bind deadline expired" {
			t.Fatalf("expected victim B to trigger bind-deadline escalation, got phase=%s reason=%q", got.Phase, got.LastReason)
		}
	})
}
