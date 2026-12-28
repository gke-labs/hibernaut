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
	"math"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestDriveGangEscalationDedupPerCutGenAndRetryAfter60s(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	wl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]any{
			"name": "wl-job", "namespace": "default", "uid": "wl-1",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "batch/v1", "kind": "Job", "name": "j1", "uid": "job-1", "controller": true,
			}},
		},
	}}
	kube := k8sfake.NewSimpleClientset()
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		hibernautGVR:            "HibernautList",
	}, wl)
	evictUpdates := 0
	dyn.PrependReactor("update", "workloads", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "status" {
			evictUpdates++
		}
		return false, nil, nil
	})
	c := newTestGangController(t, kube, dyn, nil, true)
	c.nowFn = func() time.Time { return now }

	rec, _, err := c.mutateGangRecord(ctx, "job-1", func(*gang.Record) (*gang.Record, bool, error) {
		return &gang.Record{
			SchemaVersion: 1, ID: "job-1", RootUID: "job-1", Namespace: "default",
			RootKind: workload.KindJob, RootName: "j1", Size: 2, Gen: 3, Rev: 1,
			Phase: gang.PhaseEscalating, CutMode: gang.ModeFullGang, LastReason: "hold expired",
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, HibernautName: "j1"},
				1: {Index: 1, HibernautName: "j1-1"},
			},
		}, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	spec := specFromRecord(rec)
	rs := gang.RootState{Exists: true}

	c.driveGangEscalation(ctx, rec, spec, rs)
	if evictUpdates != 1 {
		t.Fatalf("expected 1 eviction on first tick, got %d", evictUpdates)
	}
	rec, _ = c.getGangRecord(ctx, "job-1")
	if rec.EvictedGen != 3 || rec.EvictedAtUnix != now.Unix() {
		t.Fatalf("expected EvictedGen=3 EvictedAtUnix=%d, got %d/%d", now.Unix(), rec.EvictedGen, rec.EvictedAtUnix)
	}

	// Repeated ticks within 60s do not re-evict.
	for _, delta := range []time.Duration{time.Second, 30 * time.Second, 59 * time.Second} {
		c.nowFn = func() time.Time { return now.Add(delta) }
		c.driveGangEscalation(ctx, rec, spec, rs)
	}
	if evictUpdates != 1 {
		t.Fatalf("expected dedup within 60s (1 eviction), got %d", evictUpdates)
	}

	// After 60s while root is still not evicted/suspended/deleted, retry once.
	c.nowFn = func() time.Time { return now.Add(60 * time.Second) }
	c.driveGangEscalation(ctx, rec, spec, rs)
	if evictUpdates != 2 {
		t.Fatalf("expected retry eviction after 60s (2 total), got %d", evictUpdates)
	}
}

func TestGangRPCSuspendedStalePodRebindAndNCCLUnprotected(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	indexed := batchv1.IndexedCompletion
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gjob", Namespace: "default", UID: "gjob-uid",
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
		},
		Spec: batchv1.JobSpec{
			CompletionMode: &indexed,
			Completions:    ptr.To(int32(2)),
			Parallelism:    ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       corev1.PodSpec{Subdomain: "gjob", Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}}},
			},
		},
	}
	makePod := func(name, uid, ip string, idx int, snap string, gpu bool) *corev1.Pod {
		anns := map[string]string{
			"hibernaut.gke.io/injected": "true",
			gang.AnnMultiNode:           "true",
			gang.AnnGangID:              "gjob-uid",
			gang.AnnGangIndex:           strconv.Itoa(idx),
			gang.AnnGangSize:            "2",
			gang.AnnGangGen:             "2",
			gang.AnnGangVIP:             "198.18.0." + strconv.Itoa(idx+1),
		}
		if snap != "" {
			anns[annRestoreFrom] = snap
		}
		var res corev1.ResourceRequirements
		if gpu {
			res.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", UID: types.UID(uid),
				Labels: map[string]string{
					labelEnabled:                  "true",
					workload.LabelBatchJobName:    "gjob",
					workload.LabelCompletionIndex: strconv.Itoa(idx),
				},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "gjob", UID: "gjob-uid",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Subdomain:  "gjob",
				Containers: []corev1.Container{{Name: "trainer", Image: "img:v1", Resources: res}},
			},
			Status: corev1.PodStatus{
				Phase:  corev1.PodRunning,
				PodIP:  ip,
				PodIPs: []corev1.PodIP{{IP: ip}},
			},
		}
	}
	snap0 := workload.FormatShardedSnapshotID("gjob-0", time.Unix(1797000500, 0))
	snap1 := workload.FormatShardedSnapshotID("gjob-1", time.Unix(1797000501, 0))
	liveBound := makePod("gjob-0-live", "u-live", "10.116.0.10", 0, snap0, true)
	otherCaller := makePod("gjob-0-other", "u-other", "10.116.0.11", 0, snap0, true)
	termCaller := makePod("gjob-0-term", "u-term", "10.116.0.12", 0, snap0, true)
	delTS := metav1.NewTime(now)
	termCaller.DeletionTimestamp = &delTS

	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"), job, liveBound, otherCaller, termCaller)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	})
	c := newTestGangController(t, kube, dyn, nil, true)
	c.nowFn = func() time.Time { return now }

	_, _, err := c.mutateGangRecord(ctx, "gjob-uid", func(*gang.Record) (*gang.Record, bool, error) {
		return &gang.Record{
			SchemaVersion: 1, ID: "gjob-uid", RootUID: "gjob-uid", Namespace: "default",
			RootKind: workload.KindJob, RootName: "gjob", Size: 2, VIPCIDR: gang.DefaultVIPCIDR,
			Gen: 2, Rev: 5, Phase: gang.PhaseSuspended, SurvivorHold: true,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "default", PodName: "gjob-0-live", PodUID: "u-live", PodIP: "10.116.0.10", State: gang.MemberRestored, SnapshotID: snap0, SnapshotGen: 2},
				1: {Index: 1, Namespace: "default", PodName: "gjob-1-old", PodUID: "u1-old", State: gang.MemberCommitted, SnapshotID: snap1, SnapshotGen: 2},
			},
		}, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	callRPC := func(action string, payload any) (int, gang.RPCResponse) {
		t.Helper()
		raw, _ := json.Marshal(payload)
		var gotCode int
		var gotResp gang.RPCResponse
		c.handleGangAgentAction(ctx, action, "n1", raw, func(code int, resp any, _ string, _ bool) {
			gotCode = code
			if r, ok := resp.(gang.RPCResponse); ok {
				gotResp = r
			}
		})
		return gotCode, gotResp
	}

	// While u-live is alive and not terminating, both otherCaller and termCaller are rejected.
	code, resp := callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberRestored, SnapshotID: snap0,
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 while bound pod is alive, got code=%d resp=%+v", code, resp)
	}
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-term", ExpectedPodUID: "u-term",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberRestored, SnapshotID: snap0,
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for terminating caller while bound pod is alive, got code=%d resp=%+v", code, resp)
	}

	// Mark u-live terminating: terminating caller is still rejected, live replacement succeeds.
	liveBound.DeletionTimestamp = &delTS
	if _, err := kube.CoreV1().Pods("default").Update(ctx, liveBound, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-term", ExpectedPodUID: "u-term",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberRestored, SnapshotID: snap0,
	})
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for terminating caller rebind, got code=%d resp=%+v", code, resp)
	}
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberRestored, SnapshotID: snap0,
	})
	if code != http.StatusOK || !resp.OK {
		t.Fatalf("expected 200 rebind once bound pod is terminating, got code=%d resp=%+v", code, resp)
	}

	// Transition to Running and verify reversible NCCLUnprotected RPC, cause upgrade to
	// GangNCCLUnalignable, root workload events, healthy peer cut refusal, and recovery.
	peer1 := makePod("gjob-1-live", "u1-live", "10.116.0.20", 1, "", true)
	if _, err := kube.CoreV1().Pods("default").Create(ctx, peer1, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, _, _ = c.mutateGangRecord(ctx, "gjob-uid", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Phase = gang.PhaseRunning
		cur.Members[0].State = gang.MemberReady
		cur.Members[0].HasGPU = true
		cur.Members[1].State = gang.MemberReady
		cur.Members[1].PodName = "gjob-1-live"
		cur.Members[1].PodUID = "u1-live"
		cur.Members[1].NodeName = "n1"
		cur.Members[1].HasGPU = true
		cur.Members[1].PodIP = "10.116.0.20"
		return cur, true, nil
	})
	countRootEvents := func(reason string) int {
		n := 0
		for _, act := range kube.Actions() {
			if act.GetVerb() != "create" || act.GetResource().Resource != "events" {
				continue
			}
			ca, ok := act.(k8stesting.CreateAction)
			if !ok {
				continue
			}
			ev, ok := ca.GetObject().(*corev1.Event)
			if ok && ev.Reason == reason && ev.Type == corev1.EventTypeWarning &&
				ev.InvolvedObject.Kind == "Job" && ev.InvolvedObject.Name == "gjob" {
				n++
			}
		}
		return n
	}
	waitRootEvents := func(reason string, want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if countRootEvents(reason) == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("root Job Warning %s create count = %d, want %d", reason, countRootEvents(reason), want)
	}
	kube.ClearActions()
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberReady,
		NCCLUnprotected: ptr.To(true),
	})
	if code != http.StatusOK {
		t.Fatalf("expected 200 marking unprotected, got %d %+v", code, resp)
	}
	waitRootEvents(gang.ReasonNCCLNotIntercepted, 1)
	if got := countRootEvents(gang.ReasonNCCLUnalignable); got != 0 {
		t.Fatalf("unexpected %s events: %d", gang.ReasonNCCLUnalignable, got)
	}
	code, resp = callRPC(internalauth.ActionGangCutRequest, gang.CutRequest{
		Action: internalauth.ActionGangCutRequest, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, Reason: gang.CutReasonSpot,
	})
	if code != http.StatusOK || !strings.Contains(resp.Error, gang.ReasonNCCLNotIntercepted) {
		t.Fatalf("expected cut declined with %s, got code=%d resp=%+v", gang.ReasonNCCLNotIntercepted, code, resp)
	}
	// Upgrade NotIntercepted -> Unalignable while already unprotected.
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberReady,
		NCCLUnprotected: ptr.To(true), NCCLUnalignable: true,
		Detail: "detected multiple NCCL providers",
	})
	if code != http.StatusOK || !resp.OK {
		t.Fatalf("expected 200 upgrading to unalignable, got %d %+v", code, resp)
	}
	if rec := mustGetGang(t, c, "gjob-uid"); !rec.IsNCCLUnalignable() {
		t.Fatalf("expected persisted IsNCCLUnalignable=true, got %+v", rec.Members[0])
	}
	waitRootEvents(gang.ReasonNCCLUnalignable, 1)
	// Healthy peer cut request is declined with GangNCCLUnalignable, not "no NCCL calls intercepted".
	code, resp = callRPC(internalauth.ActionGangCutRequest, gang.CutRequest{
		Action: internalauth.ActionGangCutRequest, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-1-live", ExpectedPodUID: "u1-live",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 1, Gen: 2}, Reason: gang.CutReasonSpot,
	})
	if code != http.StatusOK || !strings.Contains(resp.Error, gang.ReasonNCCLUnalignable) ||
		strings.Contains(resp.Error, "no NCCL calls intercepted") {
		t.Fatalf("expected healthy peer cut declined with %s, got code=%d resp=%+v", gang.ReasonNCCLUnalignable, code, resp)
	}
	code, _ = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberReady,
		NCCLUnprotected: ptr.To(false),
	})
	if code != http.StatusOK {
		t.Fatalf("expected 200 clearing unprotected, got %d", code)
	}
	if rec := mustGetGang(t, c, "gjob-uid"); rec.IsNCCLUnprotected() || rec.IsNCCLUnalignable() {
		t.Fatalf("expected both unprotected and unalignable cleared, got %+v", rec.Members[0])
	}
	// Direct transition into unalignable emits only GangNCCLUnalignable (not GangNCCLNotIntercepted).
	code, resp = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberReady,
		NCCLUnprotected: ptr.To(true), NCCLUnalignable: true,
	})
	if code != http.StatusOK || !resp.OK {
		t.Fatalf("expected 200 direct unalignable, got %d %+v", code, resp)
	}
	waitRootEvents(gang.ReasonNCCLUnalignable, 2)
	if got := countRootEvents(gang.ReasonNCCLNotIntercepted); got != 1 {
		t.Fatalf("expected direct unalignable not to emit %s, got %d", gang.ReasonNCCLNotIntercepted, got)
	}
	code, _ = callRPC(internalauth.ActionGangReport, gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, State: gang.MemberReady,
		NCCLUnprotected: ptr.To(false),
	})
	if code != http.StatusOK {
		t.Fatalf("expected 200 clearing unalignable, got %d", code)
	}
	code, resp = callRPC(internalauth.ActionGangCutRequest, gang.CutRequest{
		Action: internalauth.ActionGangCutRequest, NodeName: "n1",
		PodNamespace: "default", PodName: "gjob-0-other", ExpectedPodUID: "u-other",
		Gang: gang.ActionRef{ID: "gjob-uid", Index: 0, Gen: 2}, Reason: gang.CutReasonSpot,
	})
	if code != http.StatusOK || resp.Error != "" || resp.Directive == nil || resp.Directive.Phase != gang.PhaseQuiescing {
		t.Fatalf("expected cut accepted after recovery, got code=%d resp=%+v", code, resp)
	}
}

func TestZeroWorkerRayAdmissionAndUnnamedPodDeclineParentEvent(t *testing.T) {
	ctx := context.Background()

	// 1. 0-worker RayCluster head: bypassed when ray=false; admitted non-gang with loopback + dashboard-host + clamped ghost limit when both enabled.
	solo := makeCtrlRayCluster("ml", "solo-ray", "rc-solo", 0, true, false)
	_ = unstructured.SetNestedSlice(solo.Object, []interface{}{}, "spec", "workerGroupSpecs")
	_ = unstructured.SetNestedField(solo.Object, strconv.FormatUint(5<<30, 10), "spec", "headGroupSpec", "rayStartParams", "object-store-memory")
	pod := makeCtrlRayPod("ml", "solo-ray", "rc-solo", "head", workload.RayHeadGroupName, true, false)
	pod.Spec.Containers[0].Args = []string{"ulimit -n 65536; ray start --head --node-ip-address=$MY_POD_IP --block"}
	pod.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: gang.RayGenStartCmdEnvName, Value: "ray start --head --block"},
		{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
	}

	kubeOff := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dynOff := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), solo.DeepCopy())
	cOff := newTestRayGangController(t, kubeOff, dynOff, true, false)
	raw, _ := json.Marshal(pod)
	respOff := cOff.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	mutOff := applyGangTestJSONPatch(t, pod, respOff.Patch)
	if mutOff.Annotations[workload.AnnotationBypassed] != "true" {
		t.Fatalf("expected 0-worker Ray bypassed when rayEnabled=false, anns=%v", mutOff.Annotations)
	}

	kubeOn := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dynOn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), solo.DeepCopy())
	cOn := newTestRayGangController(t, kubeOn, dynOn, true, true)
	respOn := cOn.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	if !respOn.Allowed {
		t.Fatalf("expected 0-worker Ray head admitted, got %+v", respOn)
	}
	mutOn := applyGangTestJSONPatch(t, pod, respOn.Patch)
	if mutOn.Annotations["hibernaut.gke.io/injected"] != "true" || mutOn.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected injected non-gang 0-worker head without gang-id, anns=%v", mutOn.Annotations)
	}
	if mutOn.Annotations[gang.AnnGangGhostLimit] != strconv.FormatUint(math.MaxUint32, 10) {
		t.Fatalf("expected clamped ghost limit %d, got %q", uint64(math.MaxUint32), mutOn.Annotations[gang.AnnGangGhostLimit])
	}
	if !strings.Contains(strings.Join(respOn.Warnings, " "), "clamping") {
		t.Fatalf("expected ghost-limit clamp warning, got %v", respOn.Warnings)
	}
	arg0 := mutOn.Spec.Containers[0].Args[0]
	if !strings.Contains(arg0, "--node-ip-address=127.0.0.2") || !strings.Contains(arg0, "--dashboard-host=0.0.0.0") {
		t.Fatalf("expected loopback + dashboard-host rewrite, got %q", arg0)
	}
	if ev, ok := findTestEnvVar(mutOn.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.2:6379" {
		t.Fatalf("expected %s=127.0.0.2:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}
	if rec, _ := cOn.getGangRecord(ctx, "rc-solo"); rec != nil {
		t.Fatalf("expected no singleton gang record for 0-worker Ray head, got %+v", rec)
	}
	desired := map[string]desiredMigration{}
	if err := cOn.collectRayDesiredMigrations(ctx, desired, func(string, string, string, types.UID, []metav1.OwnerReference, map[string]string, map[string]string) kueueEvictionInfo {
		return kueueEvictionInfo{}
	}); err != nil || len(desired) != 1 {
		t.Fatalf("expected 1 desired migration for 0-worker Ray head, got len=%d err=%v", len(desired), err)
	}

	// 2. Unnamed (generateName-only) Ray Pod declined for Redis FT emits Warning on parent RayCluster AND AdmissionResponse.Warnings.
	ftRC := makeCtrlRayCluster("ml", "ft-ray", "rc-ft", 1, true, true)
	_ = unstructured.SetNestedField(ftRC.Object, "true", "metadata", "annotations", "ray.io/ft-enabled")
	ftPod := makeCtrlRayPod("ml", "ft-ray", "rc-ft", "head", workload.RayHeadGroupName, true, true)
	ftPod.Name = ""
	kubeFT := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dynFT := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), ftRC)
	cFT := newTestRayGangController(t, kubeFT, dynFT, true, true)
	ftRaw, _ := json.Marshal(ftPod)
	ftResp := cFT.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: ftRaw}})
	if !ftResp.Allowed || len(ftResp.Warnings) == 0 {
		t.Fatalf("expected allowed bypass with AdmissionResponse warning, got %+v", ftResp)
	}
	evs, _ := kubeFT.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawParent := false
	for _, ev := range evs.Items {
		if ev.Reason == gang.ReasonConfigConflict && ev.InvolvedObject.Kind == workload.KindRayCluster && ev.InvolvedObject.Name == "ft-ray" {
			sawParent = true
		}
	}
	if !sawParent {
		t.Fatalf("expected Warning event on parent RayCluster ft-ray for unnamed pod decline, got %+v", evs.Items)
	}

	// 3. NCCL_RAS_ENABLE=0 is pinned and warns on override.
	ctr := &corev1.Container{Env: []corev1.EnvVar{{Name: "NCCL_RAS_ENABLE", Value: "1"}}}
	warns := applyGangEnvVars(ctr, map[string]string{}, &gangAdmissionContext{
		spec: &gang.Spec{Index: 0, Size: 2}, vip: "198.18.0.1", hasGPU: true,
	})
	if !strings.Contains(strings.Join(warns, " "), "NCCL_RAS_ENABLE") {
		t.Fatalf("expected NCCL_RAS_ENABLE override warning, got %v", warns)
	}
	for _, e := range ctr.Env {
		if e.Name == "NCCL_RAS_ENABLE" && e.Value != "0" {
			t.Fatalf("expected NCCL_RAS_ENABLE=0, got %q", e.Value)
		}
	}
}

func TestDeferredRestoringAndUnsyncedFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	delTS := metav1.NewTime(now)
	sm := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"phase": "Pending"}}}

	// Unsynced / standby controller fails closed (treated as actively restoring).
	unsynced := &Controller{log: logr.Discard()}
	if !unsynced.isOwnedSnapshotActivelyRestoring(sm, "default", "snap-1", now) {
		t.Fatal("expected unsynced controller to fail closed as actively restoring")
	}

	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	c := &Controller{
		podIndexer:        idx,
		podInformerSynced: func() bool { return true },
		log:               logr.Discard(),
	}
	c.informersSynced.Store(true)

	// Terminating pod with restored=true is skipped.
	pRestored := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p1", Namespace: "default", DeletionTimestamp: &delTS,
		Annotations: map[string]string{annRestoreFrom: "snap-1", "hibernaut.gke.io/restored": "true"},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	// Terminating pod with cold-restarted=true is skipped.
	pCold := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p2", Namespace: "default", DeletionTimestamp: &delTS,
		Annotations: map[string]string{annRestoreFrom: "snap-2", "hibernaut.gke.io/cold-restarted": "true"},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	// Terminating pod still mid-restore (neither flag) is NOT skipped.
	pMid := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p3", Namespace: "default", DeletionTimestamp: &delTS,
		Annotations: map[string]string{annRestoreFrom: "snap-3"},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	// Non-terminating restored pod is NOT skipped.
	pLive := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "p4", Namespace: "default",
		Annotations: map[string]string{annRestoreFrom: "snap-4", "hibernaut.gke.io/restored": "true"},
	}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	for _, p := range []*corev1.Pod{pRestored, pCold, pMid, pLive} {
		if err := idx.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	if c.isOwnedSnapshotActivelyRestoring(sm, "default", "snap-1", now) {
		t.Fatal("expected terminating restored pod skipped")
	}
	if c.isOwnedSnapshotActivelyRestoring(sm, "default", "snap-2", now) {
		t.Fatal("expected terminating cold-restarted pod skipped")
	}
	if !c.isOwnedSnapshotActivelyRestoring(sm, "default", "snap-3", now) {
		t.Fatal("expected terminating mid-restore pod retained")
	}
	if !c.isOwnedSnapshotActivelyRestoring(sm, "default", "snap-4", now) {
		t.Fatal("expected live restored pod retained")
	}
}

func TestStrictKueueWorkloadMatchingOrderAndOwnerUIDUniqueness(t *testing.T) {
	makeWL := func(name, ownerKind, ownerName, ownerUID, pg string, evicted bool) *unstructured.Unstructured {
		lbls := map[string]any{}
		if pg != "" {
			lbls[workload.LabelKueuePodGroupName] = pg
		}
		meta := map[string]any{"name": name, "namespace": "default", "labels": lbls}
		if ownerUID != "" {
			meta["ownerReferences"] = []any{map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": ownerKind, "name": ownerName, "uid": ownerUID, "controller": true,
			}}
		}
		obj := map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload", "metadata": meta}
		if evicted {
			obj["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"}}}
		}
		return &unstructured.Unstructured{Object: obj}
	}

	wlEvicted := makeWL("wl-0", workload.KindLWS, "lws", "uid-lws", "pg-0", true)
	wlActive := makeWL("wl-1", workload.KindLWS, "lws", "uid-lws", "pg-1", false)
	wlForeign := makeWL("wl-victim", workload.KindJob, "other", "uid-other", "", false)
	all := []*unstructured.Unstructured{wlEvicted, wlActive, wlForeign}

	// 2 Workloads sharing ownerUID (only 1 evicted) -> ownerUID match rejected.
	dmBase := desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindStatefulSet, WorkloadName: "lws-0",
		OwnerKind: workload.KindLWS, OwnerName: "lws", OwnerUID: "uid-lws",
	}
	if got := selectMatchingKueueWorkloads(all, dmBase); len(got) != 0 {
		t.Fatalf("expected 0 matches when 2 Workloads share ownerUID, got %d", len(got))
	}
	// Eviction index counts BOTH evicted and non-evicted Workloads.
	evIdx := &kueueEvictionIndex{}
	evIdx.Upsert(wlEvicted)
	evIdx.Upsert(wlActive)
	counts := evIdx.OwnerUIDCountsSnapshot()
	if counts["default/uid/uid-lws"] != 2 {
		t.Fatalf("expected total ownerUID count 2 (1 evicted + 1 active), got %d", counts["default/uid/uid-lws"])
	}
	if info := lookupOwnerRefsKueueEvictionWithCounts(evIdx.Snapshot(), counts, "default",
		[]metav1.OwnerReference{{Kind: workload.KindLWS, Name: "lws", UID: "uid-lws"}}, nil); info.evicted {
		t.Fatal("expected ambiguous ownerUID eviction skipped when total count == 2")
	}

	// Single Workload sharing ownerUID -> accepted unless MultiGroupLWS=true.
	if got := selectMatchingKueueWorkloads([]*unstructured.Unstructured{wlEvicted}, dmBase); len(got) != 1 || got[0].GetName() != "wl-0" {
		t.Fatalf("expected unique ownerUID match, got %v", got)
	}
	dmMulti := dmBase
	dmMulti.MultiGroupLWS = true
	if got := selectMatchingKueueWorkloads([]*unstructured.Unstructured{wlEvicted}, dmMulti); len(got) != 0 {
		t.Fatalf("expected multi-group LWS ownerUID match rejected, got %d", len(got))
	}

	// pod-group-name takes precedence over ownerUID (and works for multi-group LWS).
	dmPG := dmMulti
	dmPG.Labels = map[string]string{workload.LabelKueuePodGroupName: "pg-1"}
	if got := selectMatchingKueueWorkloads(all, dmPG); len(got) != 1 || got[0].GetName() != "wl-1" {
		t.Fatalf("expected pod-group-name match wl-1, got %v", got)
	}

	// Owner-verified prebuilt-workload-name takes precedence over pod-group-name.
	dmPrebuilt := dmMulti
	dmPrebuilt.Labels = map[string]string{
		workload.LabelKueuePrebuiltWorkload: "wl-0",
		workload.LabelKueuePodGroupName:     "pg-1",
	}
	if got := selectMatchingKueueWorkloads(all, dmPrebuilt); len(got) != 1 || got[0].GetName() != "wl-0" {
		t.Fatalf("expected prebuilt match wl-0, got %v", got)
	}

	// Forged prebuilt-workload-name pointing at foreign owner is rejected.
	dmForged := dmBase
	dmForged.Labels = map[string]string{workload.LabelKueuePrebuiltWorkload: "wl-victim"}
	if got := selectMatchingKueueWorkloads(all, dmForged); len(got) != 0 {
		t.Fatalf("expected forged prebuilt rejected, got %d", len(got))
	}
}

func TestUnifiedTriStateKueueMatcherAndRetention(t *testing.T) {
	ctx := context.Background()
	makeWL := func(name, ownerKind, ownerName, ownerUID, jobUID, pg string, evicted, finished bool) *unstructured.Unstructured {
		lbls := map[string]any{}
		if jobUID != "" {
			lbls["kueue.x-k8s.io/job-uid"] = jobUID
		}
		if pg != "" {
			lbls[workload.LabelKueuePodGroupName] = pg
		}
		meta := map[string]any{"name": name, "namespace": "default", "uid": "uid-" + name, "labels": lbls}
		if ownerKind != "" && ownerName != "" {
			ref := map[string]any{"apiVersion": "batch/v1", "kind": ownerKind, "name": ownerName, "controller": true}
			if ownerUID != "" {
				ref["uid"] = ownerUID
			}
			meta["ownerReferences"] = []any{ref}
		}
		var conds []any
		if evicted {
			conds = append(conds, map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"})
		}
		if finished {
			conds = append(conds, map[string]any{"type": "Finished", "status": "True", "reason": "Succeeded"})
		}
		obj := map[string]any{"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload", "metadata": meta}
		if len(conds) > 0 {
			obj["status"] = map[string]any{"conditions": conds}
		}
		return &unstructured.Unstructured{Object: obj}
	}

	// 1. Index lookup: recreated Job UID, job-uid-only, forged prebuilt, ownerless prebuilt.
	idx := &kueueEvictionIndex{}
	idx.Upsert(makeWL("wl-old-job", workload.KindJob, "train", "uid-old", "", "", true, false))
	idx.Upsert(makeWL("wl-old-nouid", workload.KindJob, "train2", "", "uid-old-2", "", true, false))
	idx.Upsert(makeWL("wl-jobuid-only", "", "", "", "uid-ju", "", true, false))
	idx.Upsert(makeWL("wl-foreign", workload.KindJob, "other", "uid-other", "", "", true, false))
	idx.Upsert(makeWL("wl-ownerless", "", "", "", "", "", true, false))
	idx.Upsert(makeWL("wl-lws-0", workload.KindLWS, "lws-m", "uid-lws-m", "", "lws-m-pg0", true, false))
	idx.Upsert(makeWL("wl-lws-1", workload.KindLWS, "lws-m", "uid-lws-m", "", "lws-m-pg1", false, false))

	if info := lookupEvictionFromIndex(idx, desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "train", OwnerUID: "uid-new",
	}, nil, nil); info.evicted {
		t.Fatal("expected recreated Job UID not to match old evicted Workload")
	}
	if info := lookupEvictionFromIndex(idx, desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "train2", OwnerUID: "uid-new-2",
	}, nil, nil); info.evicted {
		t.Fatal("expected conflicting job-uid to block ownerRef-without-UID match")
	}
	if info := lookupEvictionFromIndex(idx, desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "ju", OwnerUID: "uid-ju",
	}, nil, nil); !info.evicted {
		t.Fatal("expected job-uid-only evicted Workload to match")
	}
	if info := lookupEvictionFromIndex(idx, desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "attacker", OwnerUID: "uid-att",
		Labels: map[string]string{workload.LabelKueuePrebuiltWorkload: "wl-foreign"},
	}, nil, nil); info.evicted {
		t.Fatal("expected forged prebuilt pointing at foreign Workload to be rejected")
	}
	if info := lookupEvictionFromIndex(idx, desiredMigration{
		Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "mk", OwnerUID: "uid-mk",
		Labels: map[string]string{workload.LabelKueuePrebuiltWorkload: "wl-ownerless"},
	}, nil, nil); !info.evicted {
		t.Fatal("expected ownerless prebuilt Workload (no conflicting owner) to match")
	}

	// 2. gangRootMetadataReadOnly for Job/JobSet/PyTorchJob/TrainJob/LWS + UID check + LWS group pod-group-name.
	newIdx := func(objs ...runtime.Object) cache.Indexer {
		ix := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		for _, o := range objs {
			if err := ix.Add(o); err != nil {
				t.Fatal(err)
			}
		}
		return ix
	}
	makeRootU := func(apiVer, kind, name, uid, prebuilt string, replicas int64) *unstructured.Unstructured {
		obj := map[string]any{
			"apiVersion": apiVer, "kind": kind,
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": uid,
				"labels": map[string]any{workload.LabelKueuePrebuiltWorkload: prebuilt},
			},
		}
		if replicas > 0 {
			obj["spec"] = map[string]any{"replicas": replicas}
		}
		return &unstructured.Unstructured{Object: obj}
	}
	jobObj := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
		Name: "j1", Namespace: "default", UID: "uid-j1",
		Labels: map[string]string{workload.LabelKueuePrebuiltWorkload: "pb-j1"},
	}}
	jsObj := makeRootU("jobset.x-k8s.io/v1alpha2", workload.KindJobSet, "js1", "uid-js1", "pb-js1", 0)
	ptjObj := makeRootU("kubeflow.org/v1", workload.KindPyTorchJob, "pt1", "uid-pt1", "pb-pt1", 0)
	tjObj := makeRootU("trainer.kubeflow.org/v1alpha1", workload.KindTrainJob, "tj1", "uid-tj1", "pb-tj1", 0)
	lwsObj := makeRootU("leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws-m", "uid-lws-m", "", 2)
	leader0 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "lws-m-0", Namespace: "default", UID: "uid-l0",
		Labels: map[string]string{
			workload.LabelLWSName:           "lws-m",
			workload.LabelLWSGroupIndex:     "0",
			workload.LabelKueuePodGroupName: "lws-m-pg0",
		},
	}}
	leader1 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "lws-m-1", Namespace: "default", UID: "uid-l1",
		Labels: map[string]string{
			workload.LabelLWSName:           "lws-m",
			workload.LabelLWSGroupIndex:     "1",
			workload.LabelKueuePodGroupName: "lws-m-pg1",
		},
	}}
	alwaysSynced := func() bool { return true }
	cMeta := &Controller{log: logr.Discard()}
	cMeta.informersMu.Lock()
	cMeta.jobLister = batchlisters.NewJobLister(newIdx(jobObj))
	cMeta.jobInformerSynced = alwaysSynced
	cMeta.jobSetLister = cache.NewGenericLister(newIdx(jsObj), jobSetGVR.GroupResource())
	cMeta.jobSetInformerSynced = alwaysSynced
	cMeta.pyTorchJobLister = cache.NewGenericLister(newIdx(ptjObj), pyTorchJobGVR.GroupResource())
	cMeta.pyTorchJobInformerSynced = alwaysSynced
	cMeta.trainJobLister = cache.NewGenericLister(newIdx(tjObj), trainJobGVR.GroupResource())
	cMeta.trainJobInformerSynced = alwaysSynced
	cMeta.lwsLister = cache.NewGenericLister(newIdx(lwsObj), lwsGVR.GroupResource())
	cMeta.lwsInformerSynced = alwaysSynced
	cMeta.podLister = corelisters.NewPodLister(newIdx(leader0, leader1))
	cMeta.podInformerSynced = alwaysSynced
	cMeta.kueueEvictionIdx = idx
	cMeta.kueueWorkloadInformerSynced = alwaysSynced
	cMeta.informersMu.Unlock()
	cMeta.informersSynced.Store(true)
	cMeta.kueueEvictionIdxReady.Store(true)

	for _, tc := range []struct {
		kind, name, uid, wantPB string
	}{
		{workload.KindJob, "j1", "uid-j1", "pb-j1"},
		{workload.KindJobSet, "js1", "uid-js1", "pb-js1"},
		{workload.KindPyTorchJob, "pt1", "uid-pt1", "pb-pt1"},
		{workload.KindTrainJob, "tj1", "uid-tj1", "pb-tj1"},
	} {
		lbls, _ := cMeta.gangRootMetadataReadOnly(&gang.Spec{Namespace: "default", RootKind: tc.kind, RootName: tc.name, RootUID: types.UID(tc.uid)})
		if lbls[workload.LabelKueuePrebuiltWorkload] != tc.wantPB {
			t.Fatalf("%s: expected cached prebuilt %q, got %v", tc.kind, tc.wantPB, lbls)
		}
		badLbls, _ := cMeta.gangRootMetadataReadOnly(&gang.Spec{Namespace: "default", RootKind: tc.kind, RootName: tc.name, RootUID: "uid-stale"})
		if len(badLbls) != 0 {
			t.Fatalf("%s: expected mismatched UID rejected, got %v", tc.kind, badLbls)
		}
	}
	g0, g1 := 0, 1
	specG0 := &gang.Spec{Namespace: "default", RootKind: workload.KindLWS, RootName: "lws-m", RootUID: "uid-lws-m", GroupIndex: &g0}
	specG1 := &gang.Spec{Namespace: "default", RootKind: workload.KindLWS, RootName: "lws-m", RootUID: "uid-lws-m", GroupIndex: &g1}
	if !cMeta.isGangRootKueueEvicted(ctx, specG0, nil) {
		t.Fatal("expected multi-group LWS group 0 to match evicted LWS-owned pod-group-name Workload")
	}
	if cMeta.isGangRootKueueEvicted(ctx, specG1, nil) {
		t.Fatal("expected multi-group LWS group 1 to remain non-evicted")
	}

	// 3. driveGangEscalation and evictWorkloadOnStockout fail closed to no-op on ambiguity.
	ambA := makeWL("wl-amb-a", workload.KindJob, "amb", "uid-amb", "", "", false, false)
	ambB := makeWL("wl-amb-b", workload.KindJob, "amb", "uid-amb", "", "", false, false)
	ambPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "amb-0", Namespace: "default", UID: "uid-amb-p0"}}
	ambSM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": "amb", "namespace": "default"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "amb"},
	}}
	ambKube := k8sfake.NewSimpleClientset(ambPod)
	var podDeletes, wlUpdates int
	ambKube.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		podDeletes++
		return false, nil, nil
	})
	ambDyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		hibernautGVR:            "HibernautList",
	}, ambA, ambB, ambSM)
	ambDyn.PrependReactor("update", "workloads", func(k8stesting.Action) (bool, runtime.Object, error) {
		wlUpdates++
		return false, nil, nil
	})
	cAmb := newTestGangController(t, ambKube, ambDyn, nil, true)
	ambRec := &gang.Record{
		SchemaVersion: 1, ID: "uid-amb", RootUID: "uid-amb", Namespace: "default",
		RootKind: workload.KindJob, RootName: "amb", Size: 2, Gen: 2, Rev: 1,
		Phase: gang.PhaseEscalating, CutMode: gang.ModeFullGang, LastReason: "hold expired",
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "default", PodName: "amb-0", PodUID: "uid-amb-p0", HibernautName: "amb", State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "s0"},
			1: {Index: 1, Namespace: "default", PodName: "amb-1", PodUID: "uid-amb-p1", HibernautName: "amb-1", State: gang.MemberAligned},
		},
	}
	cAmb.driveGangEscalation(ctx, ambRec, specFromRecord(ambRec), gang.RootState{Exists: true})
	cAmb.evictWorkloadOnStockout(ctx, ambSM, desiredMigration{
		Namespace: "default", Name: "amb", WorkloadKind: workload.KindJob, WorkloadName: "amb", OwnerUID: "uid-amb",
	}, ambPod, 5*time.Minute)
	if wlUpdates != 0 || podDeletes != 0 {
		t.Fatalf("expected ambiguous Kueue match to no-op, got wlUpdates=%d podDeletes=%d", wlUpdates, podDeletes)
	}

	// 4. hasUnfinishedKueueWorkloadForHibernaut fails closed to retain on ambiguity/unavailable,
	// and returns false when all ambiguous candidates are Finished=True.
	makeSM := func(kind, name, uid string, lbls map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "labels": lbls,
				"annotations": map[string]any{annOwnerUID: uid},
			},
			"spec": map[string]any{"workloadKind": kind, "workloadName": name},
		}}
	}
	if !cAmb.hasUnfinishedKueueWorkloadForHibernaut(ctx, makeSM(workload.KindJob, "amb", "uid-amb", nil)) {
		t.Fatal("expected retention=true on ambiguous ownerUID with unfinished candidate")
	}
	if !cMeta.hasUnfinishedKueueWorkloadForHibernaut(ctx, makeSM(workload.KindLWS, "lws-m", "uid-lws-m", nil)) {
		t.Fatal("expected retention=true on multi-group LWS without pod-group-name")
	}
	finIdx := &kueueEvictionIndex{}
	finIdx.Upsert(makeWL("wl-fin-a", workload.KindJob, "fin", "uid-fin", "", "", false, true))
	finIdx.Upsert(makeWL("wl-fin-b", workload.KindJob, "fin", "uid-fin", "", "", false, true))
	cFin := &Controller{log: logr.Discard()}
	cFin.kueueEvictionIdx = finIdx
	cFin.kueueWorkloadInformerSynced = alwaysSynced
	cFin.informersSynced.Store(true)
	cFin.kueueEvictionIdxReady.Store(true)
	if cFin.hasUnfinishedKueueWorkloadForHibernaut(ctx, makeSM(workload.KindJob, "fin", "uid-fin", nil)) {
		t.Fatal("expected retention=false when all ambiguous candidates are Finished=True")
	}
	cUnavail := &Controller{dynClient: ambDyn, log: logr.Discard()}
	cUnavail.kueueWorkloadInformerSynced = func() bool { return false }
	cUnavail.informersSynced.Store(true)
	if !cUnavail.hasUnfinishedKueueWorkloadForHibernaut(ctx, makeSM(workload.KindJob, "amb", "uid-amb", nil)) {
		t.Fatal("expected retention=true when Kueue Workload informer is unsynced/unavailable")
	}
}

func TestZeroWorkerCrossClusterRayJobTerminatingClaim(t *testing.T) {
	ctx := context.Background()
	delTS := metav1.NewTime(time.Now().UTC().Add(30 * time.Second))
	makeRC := func(ownerUID string) *unstructured.Unstructured {
		rc := makeCtrlRayCluster("ml", "rj-rc", "uid-rc", 0, true, false)
		rc.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "rj0",
			UID: types.UID(ownerUID), Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
		}})
		return rc
	}
	makeRJ := func(terminating bool) *unstructured.Unstructured {
		rc := makeCtrlRayCluster("ml", "rj-rc", "uid-rc", 0, true, false)
		rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
		rj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "ray.io/v1", "kind": workload.KindRayJob,
			"metadata": map[string]any{
				"name": "rj0", "namespace": "ml", "uid": "uid-rj0",
				"annotations": map[string]any{"ray.io/ft-enabled": "false"},
			},
			"spec": map[string]any{
				"submissionMode": "HTTPMode",
				"rayClusterSpec": rcSpec,
			},
		}}
		if terminating {
			rj.SetDeletionTimestamp(&delTS)
		}
		return rj
	}
	headPod := makeCtrlRayPod("ml", "rj-rc", "uid-rc", "head", workload.RayHeadGroupName, true, false)
	headPod.Name = "rj-rc-head-0"
	headPod.UID = "uid-head-0"
	headPod.DeletionTimestamp = &delTS
	headPod.Spec.NodeName = "node-1"
	headPod.Annotations["hibernaut.gke.io/injected"] = "true"
	headPod.Annotations[workload.AnnotationGangSlot] = workload.FormatRayGangSlotAnnotation(workload.KindRayJob, "rj0", workload.RayHeadGroupName, 0)
	headPod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: "rj-rc",
		UID: "uid-rc", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}}
	specFP := workload.ComputePodSpecFingerprint(workload.KindRayJob, &headPod.Spec)
	target := workload.Target{
		Namespace:     "ml",
		WorkloadKind:  workload.KindRayJob,
		WorkloadName:  "rj0",
		HibernautName: "rj0-head",
	}
	makeSM := func(crossCluster bool, activeUID, fp string) *unstructured.Unstructured {
		anns := map[string]any{}
		if crossCluster {
			anns[workload.AnnotationCrossCluster] = "true"
			anns[workload.AnnotationWorkloadKey] = "wk-rj0"
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "rj0-head", "namespace": "ml", "annotations": anns,
				"ownerReferences": []any{map[string]any{
					"apiVersion": "ray.io/v1", "kind": workload.KindRayJob, "name": "rj0",
					"uid": "uid-rj0", "controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind":    workload.KindRayJob,
				"workloadName":    "rj0",
				"specFingerprint": fp,
			},
			"status": map[string]any{"activePodUID": activeUID},
		}}
	}
	runCase := func(node string, sm *unstructured.Unstructured, objs ...runtime.Object) (string, error) {
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), objs...)
		c := newTestRayGangController(t, k8sfake.NewSimpleClientset(headPod.DeepCopy()), dyn, true, true)
		return c.verifyTerminatingMissingOwnerClaim(ctx, target, headPod.DeepCopy(), sm, node, "uid-head-0")
	}

	if reason, err := runCase("node-1", makeSM(true, "uid-head-0", specFP), makeRJ(true), makeRC("uid-rj0")); err != nil || reason != "" {
		t.Fatalf("expected terminating 0-worker RayJob allowed, got reason=%q err=%v", reason, err)
	}
	if reason, err := runCase("node-1", makeSM(true, "uid-head-0", specFP), makeRC("uid-rj0")); err != nil || reason != "" {
		t.Fatalf("expected NotFound RayJob with matching RayCluster allowed, got reason=%q err=%v", reason, err)
	}
	if reason, err := runCase("node-1", makeSM(true, "uid-head-0", specFP)); err != nil || reason != "" {
		t.Fatalf("expected NotFound RayJob and NotFound RayCluster allowed, got reason=%q err=%v", reason, err)
	}
	for _, bad := range []struct {
		name string
		node string
		sm   *unstructured.Unstructured
		objs []runtime.Object
	}{
		{"non_cross_cluster", "node-1", makeSM(false, "uid-head-0", specFP), []runtime.Object{makeRJ(true)}},
		{"mismatched_active_uid", "node-1", makeSM(true, "uid-other", specFP), []runtime.Object{makeRJ(true)}},
		{"empty_active_uid", "node-1", makeSM(true, "", specFP), []runtime.Object{makeRJ(true)}},
		{"empty_spec_fp", "node-1", makeSM(true, "uid-head-0", ""), []runtime.Object{makeRJ(true)}},
		{"conflicting_rc_owner", "node-1", makeSM(true, "uid-head-0", specFP), []runtime.Object{makeRC("uid-rj-other")}},
		{"wrong_node", "node-2", makeSM(true, "uid-head-0", specFP), []runtime.Object{makeRJ(true)}},
	} {
		if reason, err := runCase(bad.node, bad.sm, bad.objs...); err == nil && reason == "" {
			t.Fatalf("%s: expected rejection, got allowed", bad.name)
		}
	}
}
