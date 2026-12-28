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
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func mutatePodForTest(t *testing.T, c *Controller, pod *corev1.Pod, dryRun bool) (*admissionv1.AdmissionResponse, *corev1.Pod) {
	t.Helper()
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("marshal pod: %v", err)
	}
	req := &admissionv1.AdmissionRequest{
		UID:       "req-test",
		Operation: admissionv1.Create,
		Namespace: pod.Namespace,
		DryRun:    ptr.To(dryRun),
		Object:    runtime.RawExtension{Raw: raw},
	}
	resp := c.mutatePod(context.Background(), req)
	if !resp.Allowed || len(resp.Patch) == 0 {
		return resp, pod.DeepCopy()
	}
	return resp, applyGangTestJSONPatch(t, pod, resp.Patch)
}

func hasEventReasonInNS(t *testing.T, kube *k8sfake.Clientset, ns, reason string) bool {
	t.Helper()
	evs, err := kube.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	for _, ev := range evs.Items {
		if ev.Reason == reason {
			return true
		}
	}
	return false
}

func TestRayAdmissionWorkloadKeyIsolationAndReinvocation(t *testing.T) {
	ctx := context.Background()

	t.Run("pod_only_override_ignored", func(t *testing.T) {
		rc := makeCtrlRayCluster("default", "rc", "rc-uid-1", 1, true, true)
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)

		pod := makeCtrlRayPod("default", "rc", "rc-uid-1", "head", workload.RayHeadGroupName, true, false)
		pod.Annotations[workload.AnnotationWorkloadKey] = "default/pod-override"
		resp, mut := mutatePodForTest(t, c, pod, false)
		if !resp.Allowed {
			t.Fatalf("expected allowed, got %+v", resp.Result)
		}
		rec, err := c.getGangRecord(ctx, "rc-uid-1")
		if err != nil || rec == nil {
			t.Fatalf("getGangRecord: rec=%v err=%v", rec, err)
		}
		if rec.WKey != "default/raycluster/rc" || rec.ExplicitWKey {
			t.Fatalf("expected default WKey and ExplicitWKey=false, got WKey=%q explicit=%v", rec.WKey, rec.ExplicitWKey)
		}
		wantTarget := workload.BuildMultiNodeRayPodTarget("default", workload.KindRayCluster, "rc", workload.RayHeadGroupName, 0, "")
		if mut.Annotations[workload.AnnotationWorkloadKey] != wantTarget.LogicalKey {
			t.Fatalf("expected stamped member key %q, got %q", wantTarget.LogicalKey, mut.Annotations[workload.AnnotationWorkloadKey])
		}
	})

	t.Run("508_byte_explicit_key_admission_and_gang_report_rpc", func(t *testing.T) {
		rootKey := "default/" + strings.Repeat("k", 500)
		if len(rootKey) != 508 {
			t.Fatalf("unexpected rootKey len %d", len(rootKey))
		}
		rc := makeCtrlRayCluster("default", "rc-long", "rc-long-uid", 1, true, true)
		anns := rc.GetAnnotations()
		anns[workload.AnnotationWorkloadKey] = rootKey
		rc.SetAnnotations(anns)

		kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"))
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)

		pod := makeCtrlRayPod("default", "rc-long", "rc-long-uid", "head", workload.RayHeadGroupName, true, false)
		resp, mut := mutatePodForTest(t, c, pod, false)
		if !resp.Allowed {
			t.Fatalf("expected 508-byte explicit key admission allowed, got %+v", resp.Result)
		}
		if got := len(mut.Annotations[workload.AnnotationWorkloadKey]); got <= gang.MaxExplicitWKeyBytes {
			t.Fatalf("expected stamped member key > %d bytes, got %d", gang.MaxExplicitWKeyBytes, got)
		}
		mut.UID = "pod-head-uid"
		mut.Spec.NodeName = "n0"
		mut.Status.PodIP = "10.116.0.10"
		mut.Status.Phase = corev1.PodRunning
		if _, err := kube.CoreV1().Pods("default").Create(ctx, mut, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create live pod: %v", err)
		}
		rec, err := c.getGangRecord(ctx, "rc-long-uid")
		if err != nil || rec == nil {
			t.Fatalf("getGangRecord: rec=%v err=%v", rec, err)
		}
		repRaw, _ := json.Marshal(gang.ReportRequest{
			PodNamespace:   "default",
			PodName:        mut.Name,
			ExpectedPodUID: "pod-head-uid",
			Gang:           gang.ActionRef{ID: "rc-long-uid", Index: 0, Gen: rec.Gen},
			State:          gang.MemberReady,
		})
		var code int
		var body any
		c.handleGangAgentAction(ctx, "gang-report", "n0", repRaw, func(sc int, b any, _ string, _ bool) {
			code = sc
			body = b
		})
		if code != http.StatusOK {
			t.Fatalf("expected 200 OK from gang-report with 508-byte explicit key, got %d (%+v)", code, body)
		}
	})

	t.Run("pass2_reinvocation_dryrun_and_claim_fenced_query_default_wkey", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		var (
			getMu    sync.Mutex
			gangGets []string
		)
		srv.onGet = func(_ *http.Request, name string) int {
			if strings.Contains(name, "/gangs/") {
				getMu.Lock()
				gangGets = append(gangGets, name)
				getMu.Unlock()
			}
			return 0
		}
		wantObj := gcs.GangStateObjectName("default/raycluster/rc")

		rc := makeCtrlRayCluster("default", "rc", "rc-uid-2", 1, true, true)
		anns := rc.GetAnnotations()
		anns[workload.AnnotationCrossCluster] = "true"
		rc.SetAnnotations(anns)

		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		c.gcsClient = gcs
		c.gcsClientPtr.Store(gcs)

		pod := makeCtrlRayPod("default", "rc", "rc-uid-2", "head", workload.RayHeadGroupName, true, false)
		resp1, mut1 := mutatePodForTest(t, c, pod, false)
		if !resp1.Allowed {
			t.Fatalf("pass 1 failed: %+v", resp1.Result)
		}
		// Pass-2 reinvocation must keep ExplicitWKey=false.
		resp2, mut2 := mutatePodForTest(t, c, mut1, false)
		if !resp2.Allowed {
			t.Fatalf("pass 2 failed: %+v", resp2.Result)
		}
		rec, err := c.getGangRecord(ctx, "rc-uid-2")
		if err != nil || rec == nil {
			t.Fatalf("getGangRecord: rec=%v err=%v", rec, err)
		}
		if rec.ExplicitWKey || rec.WKey != "default/raycluster/rc" {
			t.Fatalf("pass 2 latched wrong WKey/explicit: WKey=%q explicit=%v", rec.WKey, rec.ExplicitWKey)
		}

		// Mark ClaimFenced (needSeed=true) and test both dry-run and live pass-2 reinvocation.
		if _, _, err := c.mutateGangRecord(ctx, "rc-uid-2", func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.ClaimFenced = true
			cur.ClaimOpening = false
			cur.ClaimReleasePending = false
			return cur, true, nil
		}); err != nil {
			t.Fatalf("fence record: %v", err)
		}

		getMu.Lock()
		gangGets = nil
		getMu.Unlock()
		dryResp, _ := mutatePodForTest(t, c, mut2, true)
		if !dryResp.Allowed {
			t.Fatalf("dry-run ClaimFenced pass 2 failed: %+v", dryResp.Result)
		}
		getMu.Lock()
		dryGets := slices.Clone(gangGets)
		gangGets = nil
		getMu.Unlock()
		if len(dryGets) == 0 {
			t.Fatal("expected dry-run ClaimFenced needSeed to query GCS gang manifest")
		}
		for _, g := range dryGets {
			if g != wantObj {
				t.Fatalf("dry-run queried %q, want %q", g, wantObj)
			}
		}

		liveResp, _ := mutatePodForTest(t, c, mut2, false)
		if !liveResp.Allowed {
			t.Fatalf("live ClaimFenced pass 2 failed: %+v", liveResp.Result)
		}
		getMu.Lock()
		liveGets := slices.Clone(gangGets)
		getMu.Unlock()
		if len(liveGets) == 0 {
			t.Fatal("expected live ClaimFenced needSeed to query GCS gang manifest")
		}
		for _, g := range liveGets {
			if g != wantObj {
				t.Fatalf("live ClaimFenced queried %q, want %q", g, wantObj)
			}
		}
		recAfter, _ := c.getGangRecord(ctx, "rc-uid-2")
		if recAfter == nil || recAfter.ExplicitWKey || recAfter.WKey != "default/raycluster/rc" {
			t.Fatalf("reseeded record wrong: %+v", recAfter)
		}
	})

	t.Run("label_only_member_key_per_slot_not_explicit_wkey", func(t *testing.T) {
		rc := makeCtrlRayCluster("default", "rc-lbl", "rc-lbl-uid", 1, true, true)
		if err := unstructured.SetNestedField(rc.Object, "head-only-key", "spec", "headGroupSpec", "template", "metadata", "labels", workload.LabelWorkloadKey); err != nil {
			t.Fatal(err)
		}
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)

		headPod := makeCtrlRayPod("default", "rc-lbl", "rc-lbl-uid", "head", workload.RayHeadGroupName, true, false)
		headPod.Labels[workload.LabelWorkloadKey] = "head-only-key"
		spec, dec, err := c.gang.registry.Resolve(ctx, controllerGangReader{c: c}, headPod)
		if err != nil || dec != nil || spec == nil {
			t.Fatalf("resolve: spec=%v dec=%+v err=%v", spec, dec, err)
		}
		if hasExplicitGangWKey(headPod, spec) {
			t.Fatal("label-only member key must not make hasExplicitGangWKey true")
		}
		wantHead := workload.BuildMultiNodeRayPodTarget("default", workload.KindRayCluster, "rc-lbl", workload.RayHeadGroupName, 0, "head-only-key").LogicalKey
		wantWorker := workload.BuildMultiNodeRayPodTarget("default", workload.KindRayCluster, "rc-lbl", "workers", 1, "").LogicalKey
		if got := c.gangMemberLogicalKey(spec, 0); got != wantHead {
			t.Fatalf("slot 0 logicalKey=%q, want %q", got, wantHead)
		}
		if got := c.gangMemberLogicalKey(spec, 1); got != wantWorker {
			t.Fatalf("slot 1 logicalKey=%q, want %q (must not inherit head template label)", got, wantWorker)
		}
		resp, mut := mutatePodForTest(t, c, headPod, false)
		if !resp.Allowed {
			t.Fatalf("admit head failed: %+v", resp.Result)
		}
		if mut.Annotations[workload.AnnotationWorkloadKey] != wantHead {
			t.Fatalf("stamped key=%q, want %q", mut.Annotations[workload.AnnotationWorkloadKey], wantHead)
		}
		rec, _ := c.getGangRecord(ctx, "rc-lbl-uid")
		if rec == nil || rec.ExplicitWKey || rec.WKey != "default/raycluster/rc-lbl" || rec.Members[0].LogicalKey != wantHead {
			t.Fatalf("unexpected record: %+v", rec)
		}
	})
}

func TestNonRayWholeGangStaticTemplateEligibility(t *testing.T) {
	ctx := context.Background()

	makeContainerMap := func(gpu bool, env map[string]string, args ...string) map[string]any {
		c := map[string]any{
			"name":    "trainer",
			"image":   "example.invalid/train:1",
			"command": []any{"python3", "train.py"},
		}
		if len(args) > 0 {
			rawArgs := make([]any, len(args))
			for i, a := range args {
				rawArgs[i] = a
			}
			c["args"] = rawArgs
		}
		if gpu {
			c["resources"] = map[string]any{
				"limits":   map[string]any{"nvidia.com/gpu": "1"},
				"requests": map[string]any{"nvidia.com/gpu": "1"},
			}
		}
		if len(env) > 0 {
			var list []any
			for k, v := range env {
				list = append(list, map[string]any{"name": k, "value": v})
			}
			c["env"] = list
		}
		return c
	}
	makePodSpec := func(gpu bool, env map[string]string, args ...string) corev1.PodSpec {
		res := corev1.ResourceRequirements{}
		if gpu {
			q := resource.MustParse("1")
			res.Limits = corev1.ResourceList{"nvidia.com/gpu": q}
			res.Requests = corev1.ResourceList{"nvidia.com/gpu": q}
		}
		var envs []corev1.EnvVar
		for k, v := range env {
			envs = append(envs, corev1.EnvVar{Name: k, Value: v})
		}
		return corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer", Image: "example.invalid/train:1",
				Command: []string{"python3", "train.py"}, Args: args,
				Env: envs, Resources: res,
			}},
		}
	}
	assertBypassed := func(t *testing.T, label string, resp *admissionv1.AdmissionResponse, mut *corev1.Pod) {
		t.Helper()
		if !resp.Allowed {
			t.Fatalf("%s: expected fail-open bypass, got denied %+v", label, resp.Result)
		}
		if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" || len(mut.Spec.HostAliases) != 0 {
			t.Fatalf("%s: expected bypassed without gang stamp/hostAliases, got anns=%v aliases=%v", label, mut.Annotations, mut.Spec.HostAliases)
		}
	}

	// 1. PyTorchJob: Master NCCL_IB_DISABLE=0 + clean Worker, and CPU Master + GPU Worker, both orders.
	for _, scenario := range []struct {
		name      string
		masterGPU bool
		masterEnv map[string]string
	}{
		{name: "ib_master", masterGPU: true, masterEnv: map[string]string{"NCCL_IB_DISABLE": "0"}},
		{name: "cpu_master_gpu_worker", masterGPU: false},
	} {
		for _, firstBad := range []bool{true, false} {
			t.Run(fmt.Sprintf("pytorchjob_%s_firstBad=%v", scenario.name, firstBad), func(t *testing.T) {
				ptj := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "kubeflow.org/v1",
					"kind":       workload.KindPyTorchJob,
					"metadata": map[string]any{
						"name": "ptj", "namespace": "default", "uid": "ptj-uid",
						"annotations": map[string]any{gang.AnnMultiNode: "true"},
					},
					"spec": map[string]any{
						"pytorchReplicaSpecs": map[string]any{
							"Master": map[string]any{
								"replicas": int64(1),
								"template": map[string]any{
									"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
									"spec":     map[string]any{"containers": []any{makeContainerMap(scenario.masterGPU, scenario.masterEnv)}},
								},
							},
							"Worker": map[string]any{
								"replicas": int64(1),
								"template": map[string]any{
									"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
									"spec":     map[string]any{"containers": []any{makeContainerMap(true, nil)}},
								},
							},
						},
					},
				}}
				mkPod := func(rt string, gpu bool, env map[string]string) *corev1.Pod {
					return &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{
							Name: "ptj-" + rt + "-0", Namespace: "default",
							Labels: map[string]string{
								labelEnabled:                      "true",
								workload.LabelPyTorchJobName:      "ptj",
								workload.LabelPyTorchReplicaType:  rt,
								workload.LabelPyTorchReplicaIndex: "0",
							},
							OwnerReferences: []metav1.OwnerReference{{
								APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Name: "ptj", UID: "ptj-uid",
								Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
							}},
						},
						Spec: makePodSpec(gpu, env),
					}
				}
				kube := k8sfake.NewSimpleClientset()
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), ptj)
				c := newTestGangController(t, kube, dyn, nil, true)
				pods := []*corev1.Pod{mkPod("master", scenario.masterGPU, scenario.masterEnv), mkPod("worker", true, nil)}
				if !firstBad {
					pods[0], pods[1] = pods[1], pods[0]
				}
				for _, p := range pods {
					resp, mut := mutatePodForTest(t, c, p, false)
					assertBypassed(t, p.Name, resp, mut)
				}
				if rec, _ := c.getGangRecord(ctx, "ptj-uid"); rec != nil {
					t.Fatalf("expected no gang record seeded, got %+v", rec)
				}
				desired, _, err := c.collectDesiredMigrations(ctx)
				if err != nil || len(desired) != 0 {
					t.Fatalf("expected 0 desired CRs, got %d err=%v", len(desired), err)
				}
			})
		}
	}

	// 2. LWS: leader NCCL_IB_DISABLE=0 + clean worker, both orders.
	for _, firstBad := range []bool{true, false} {
		t.Run(fmt.Sprintf("lws_ib_leader_firstBad=%v", firstBad), func(t *testing.T) {
			lws := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1",
				"kind":       workload.KindLWS,
				"metadata": map[string]any{
					"name": "lws", "namespace": "default", "uid": "lws-uid",
					"annotations": map[string]any{gang.AnnMultiNode: "true"},
				},
				"spec": map[string]any{
					"replicas": int64(1),
					"leaderWorkerTemplate": map[string]any{
						"size": int64(2),
						"leaderTemplate": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
							"spec":     map[string]any{"containers": []any{makeContainerMap(true, map[string]string{"NCCL_IB_DISABLE": "0"})}},
						},
						"workerTemplate": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
							"spec":     map[string]any{"containers": []any{makeContainerMap(true, nil)}},
						},
					},
				},
			}}
			leaderSTS := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "lws", Namespace: "default", UID: "lsts-uid",
					Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "lws", UID: "lws-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws", workload.LabelLWSWorkerIndex: "0"}},
						Spec:       makePodSpec(true, map[string]string{"NCCL_IB_DISABLE": "0"}),
					},
				},
			}
			leaderPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "lws-0", Namespace: "default", UID: "lpod-uid",
					Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws", workload.LabelLWSGroupIndex: "0", workload.LabelLWSWorkerIndex: "0"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "lws", UID: "lsts-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: makePodSpec(true, map[string]string{"NCCL_IB_DISABLE": "0"}),
			}
			workerSTS := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name: "lws-0", Namespace: "default", UID: "wsts-uid",
					Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws", workload.LabelLWSGroupIndex: "0"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "v1", Kind: workload.KindPod, Name: "lws-0", UID: "lpod-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: appsv1.StatefulSetSpec{
					Replicas: ptr.To(int32(1)),
					Ordinals: &appsv1.StatefulSetOrdinals{Start: 1},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws", workload.LabelLWSGroupIndex: "0"}},
						Spec:       makePodSpec(true, nil),
					},
				},
			}
			workerPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "lws-0-1", Namespace: "default",
					Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws", workload.LabelLWSGroupIndex: "0", workload.LabelLWSWorkerIndex: "1"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "lws-0", UID: "wsts-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: makePodSpec(true, nil),
			}
			kube := k8sfake.NewSimpleClientset(leaderSTS, leaderPod, workerSTS)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), lws)
			c := newTestGangController(t, kube, dyn, nil, true)
			inLeader := leaderPod.DeepCopy()
			inLeader.UID = ""
			pods := []*corev1.Pod{inLeader, workerPod}
			if !firstBad {
				pods[0], pods[1] = pods[1], pods[0]
			}
			for _, p := range pods {
				resp, mut := mutatePodForTest(t, c, p, false)
				assertBypassed(t, p.Name, resp, mut)
			}
			if rec, _ := c.getGangRecord(ctx, gang.LWSGroupGangID("lws-uid", 0)); rec != nil {
				t.Fatalf("expected no LWS gang record seeded, got %+v", rec)
			}
			desired, _, err := c.collectDesiredMigrations(ctx)
			if err != nil || len(desired) != 0 {
				t.Fatalf("expected 0 desired CRs for LWS, got %d err=%v", len(desired), err)
			}
		})
	}

	// 3. JobSet: CPU driver + GPU worker (both orders), IB driver + clean worker (both orders),
	// dependsOn: Complete initializer with NCCL_IB_DISABLE=0 still allowed, and root-only --nnodes=2.
	makeJSChild := func(jsName, rjName string, comp int32, gpu bool, env map[string]string, args ...string) (*batchv1.Job, *corev1.Pod) {
		jName := fmt.Sprintf("%s-%s-0", jsName, rjName)
		jUID := types.UID("uid-" + jName)
		j := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: jName, Namespace: "default", UID: jUID,
				Labels: map[string]string{workload.LabelJobSetName: jsName, workload.LabelReplicatedJobName: rjName, workload.LabelJobIndex: "0"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: jsName, UID: "js-uid",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: batchv1.JobSpec{
				Completions: ptr.To(comp), Parallelism: ptr.To(comp), CompletionMode: ptr.To(batchv1.IndexedCompletion),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec:       makePodSpec(gpu, env, args...),
				},
			},
		}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: jName + "-0", Namespace: "default",
				Labels: map[string]string{
					labelEnabled:                         "true",
					workload.LabelJobSetName:             jsName,
					workload.LabelReplicatedJobName:      rjName,
					workload.LabelJobIndex:               "0",
					batchv1.JobNameLabel:                 jName,
					batchv1.JobCompletionIndexAnnotation: "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: jName, UID: jUID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: makePodSpec(gpu, env, args...),
		}
		return j, p
	}
	makeRJ := func(name string, comp int64, gpu bool, env map[string]string, deps []any, args ...string) map[string]any {
		rj := map[string]any{
			"name":     name,
			"replicas": int64(1),
			"template": map[string]any{
				"spec": map[string]any{
					"completionMode": "Indexed",
					"parallelism":    comp,
					"completions":    comp,
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
						"spec":     map[string]any{"containers": []any{makeContainerMap(gpu, env, args...)}},
					},
				},
			},
		}
		if len(deps) > 0 {
			rj["dependsOn"] = deps
		}
		return rj
	}
	for _, scenario := range []struct {
		name      string
		driverGPU bool
		driverEnv map[string]string
	}{
		{name: "ib_driver", driverGPU: true, driverEnv: map[string]string{"NCCL_IB_DISABLE": "0"}},
		{name: "cpu_driver_gpu_worker", driverGPU: false},
	} {
		for _, firstBad := range []bool{true, false} {
			t.Run(fmt.Sprintf("jobset_%s_firstBad=%v", scenario.name, firstBad), func(t *testing.T) {
				js := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": workload.KindJobSet,
					"metadata": map[string]any{"name": "js", "namespace": "default", "uid": "js-uid", "annotations": map[string]any{gang.AnnMultiNode: "true"}},
					"spec": map[string]any{"replicatedJobs": []any{
						makeRJ("driver", 1, scenario.driverGPU, scenario.driverEnv, nil),
						makeRJ("worker", 1, true, nil, nil),
					}},
				}}
				dj, dp := makeJSChild("js", "driver", 1, scenario.driverGPU, scenario.driverEnv)
				wj, wp := makeJSChild("js", "worker", 1, true, nil)
				kube := k8sfake.NewSimpleClientset(dj, wj)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), js)
				c := newTestGangController(t, kube, dyn, nil, true)
				pods := []*corev1.Pod{dp, wp}
				if !firstBad {
					pods[0], pods[1] = pods[1], pods[0]
				}
				for _, p := range pods {
					resp, mut := mutatePodForTest(t, c, p, false)
					assertBypassed(t, p.Name, resp, mut)
				}
				if rec, _ := c.getGangRecord(ctx, "js-uid"); rec != nil {
					t.Fatalf("expected no JobSet gang record seeded, got %+v", rec)
				}
				desired, _, err := c.collectDesiredMigrations(ctx)
				if err != nil || len(desired) != 0 {
					t.Fatalf("expected 0 desired CRs for JobSet, got %d err=%v", len(desired), err)
				}
			})
		}
	}

	t.Run("jobset_complete_initializer_ib_allowed_and_root_only_nnodes", func(t *testing.T) {
		js := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": workload.KindJobSet,
			"metadata": map[string]any{"name": "js", "namespace": "default", "uid": "js-uid", "annotations": map[string]any{gang.AnnMultiNode: "true"}},
			"spec": map[string]any{"replicatedJobs": []any{
				makeRJ("init", 1, false, map[string]string{"NCCL_IB_DISABLE": "0"}, nil),
				makeRJ("worker", 2, true, nil, []any{map[string]any{"name": "init", "status": "Complete"}}, "--nnodes=2"),
			}},
		}}
		wj, wp := makeJSChild("js", "worker", 2, true, nil, "--nnodes=2")
		kube := k8sfake.NewSimpleClientset(wj)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), js)
		c := newTestGangController(t, kube, dyn, nil, true)
		resp, mut := mutatePodForTest(t, c, wp, false)
		if !resp.Allowed || mut.Annotations[gang.AnnGangID] != "js-uid" {
			t.Fatalf("expected worker enrolled despite IB Complete initializer and --nnodes=2, got allowed=%v result=%+v anns=%v", resp.Allowed, resp.Result, mut.Annotations)
		}
		desired, _, err := c.collectDesiredMigrations(ctx)
		if err != nil || len(desired) != 2 {
			t.Fatalf("expected 2 desired worker CRs, got %d err=%v", len(desired), err)
		}
	})

	t.Run("all_cpu_gang_unaffected_by_mixed_check", func(t *testing.T) {
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
		tplA := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "driver"}, Spec: makePodSpec(false, nil)}
		tplB := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker"}, Spec: makePodSpec(false, nil)}
		if reason, msg := c.validateNonRayGangMemberTemplates(workload.KindJobSet, "default", "cpu-js", nil, nil, []*corev1.Pod{tplA, tplB}); reason != "" {
			t.Fatalf("expected all-CPU gang unaffected by mixed GPU/CPU check, got %s: %s", reason, msg)
		}
	})
}

func TestGangSizeCapCIDRRetentionAndRayClamp(t *testing.T) {
	ctx := context.Background()

	// /30 holds 2 members: 2 admitted, 3 declined; shrinking /24 -> /30 retains active 3-member CRs.
	job2, pod2 := makeIndexedGangJobAndPod("default", "j2", "j2-uid", 2, 0, "", "j2-0", "", "", true)
	job3, pod3 := makeIndexedGangJobAndPod("default", "j3", "j3-uid", 3, 0, "", "j3-0", "", "", true)
	kube := k8sfake.NewSimpleClientset(job2, job3)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
	c := newTestGangController(t, kube, dyn, nil, true)
	c.gang.vipCIDR = netip.MustParsePrefix("198.18.0.0/30")

	resp2, mut2 := mutatePodForTest(t, c, pod2, false)
	if !resp2.Allowed || mut2.Annotations[gang.AnnGangID] != "j2-uid" {
		t.Fatalf("expected size 2 allowed on /30, got allowed=%v anns=%v", resp2.Allowed, mut2.Annotations)
	}
	resp3, mut3 := mutatePodForTest(t, c, pod3, false)
	if !resp3.Allowed || mut3.Annotations[workload.AnnotationBypassed] != "true" || mut3.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected size 3 declined fail-open on /30, got allowed=%v anns=%v", resp3.Allowed, mut3.Annotations)
	}
	if !hasEventReasonInNS(t, kube, "default", gang.ReasonOptInDeclined) {
		t.Fatal("expected GangOptInDeclined event for size 3 on /30")
	}
	desired, _, err := c.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	if len(desired) != 5 {
		t.Fatalf("expected 2 + 3 = 5 desired CRs retained under /30 (capped at MaxGangSize, not CIDR), got %d", len(desired))
	}
	sm3 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": workload.ReplicaMigrationName(workload.KindJob, "j3", "", 0, 2), "namespace": "default"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "j3"},
	}}
	if alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, sm3); err != nil || !alive {
		t.Fatalf("expected active 3-member CR retained after /24 -> /30 shrink, got alive=%v err=%v", alive, err)
	}

	// RayCluster grown past 254 (1 head + 300 workers = 301) clamps at 254 without dropping layout.
	rc := makeCtrlRayCluster("default", "rc-big", "rc-big-uid", 300, true, true)
	rDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rc)
	rcCtrl := newTestRayGangController(t, k8sfake.NewSimpleClientset(), rDyn, true, true)
	rDesired, _, err := rcCtrl.collectDesiredMigrations(ctx)
	if err != nil || len(rDesired) != gang.MaxGangSize {
		t.Fatalf("expected Ray desired CRs clamped to %d, got %d err=%v", gang.MaxGangSize, len(rDesired), err)
	}
	mkRaySM := func(group string, slot int) *unstructured.Unstructured {
		name := workload.BuildMultiNodeRayPodTarget("default", workload.KindRayCluster, "rc-big", group, slot, "").HibernautName
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default"},
			"spec":     map[string]any{"workloadKind": workload.KindRayCluster, "workloadName": "rc-big"},
		}}
	}
	for _, tc := range []struct {
		group string
		slot  int
		want  bool
	}{
		{workload.RayHeadGroupName, 0, true},
		{"workers", 253, true},
		{"workers", 254, false},
	} {
		sm := mkRaySM(tc.group, tc.slot)
		alive, err := rcCtrl.isRayMigrationOwnerAlive(ctx, workload.KindRayCluster, "default", "rc-big", sm.GetName(), sm)
		if err != nil || alive != tc.want {
			t.Fatalf("slot %d: expected alive=%v, got %v err=%v", tc.slot, tc.want, alive, err)
		}
	}
}

func TestUserGangInitContainerPreservedOnSingleNodeAndDeclinedOnGang(t *testing.T) {
	ctx := context.Background()
	userInit := corev1.Container{Name: gang.InitContainerName, Image: "example.invalid/user-init:1", Command: []string{"echo", "hi"}}
	hasUserInit := func(p *corev1.Pod) bool {
		for _, ic := range p.Spec.InitContainers {
			if ic.Name == gang.InitContainerName && ic.Image == "example.invalid/user-init:1" {
				return true
			}
		}
		return false
	}

	for _, multiNode := range []bool{false, true} {
		t.Run(fmt.Sprintf("single_node_multiNode=%v", multiNode), func(t *testing.T) {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "sn", Namespace: "default", UID: "sn-uid"},
				Spec: batchv1.JobSpec{
					Completions: ptr.To(int32(1)), Parallelism: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
						Spec: corev1.PodSpec{
							InitContainers: []corev1.Container{userInit},
							Containers: []corev1.Container{{
								Name: "trainer", Image: "example.invalid/train:1", Command: []string{"python3"},
								Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
							}},
						},
					},
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: "sn-0", Namespace: "default",
					Labels: map[string]string{labelEnabled: "true", batchv1.JobNameLabel: "sn"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: workload.KindJob, Name: "sn", UID: "sn-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: *job.Spec.Template.Spec.DeepCopy(),
			}
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
			c := newTestGangController(t, kube, dyn, nil, multiNode)
			c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")

			resp1, mut1 := mutatePodForTest(t, c, pod, false)
			if !resp1.Allowed || mut1.Annotations["hibernaut.gke.io/injected"] != "true" || !hasUserInit(mut1) {
				t.Fatalf("pass 1: expected injected with user init kept, got allowed=%v anns=%v inits=%+v", resp1.Allowed, mut1.Annotations, mut1.Spec.InitContainers)
			}
			resp2, mut2 := mutatePodForTest(t, c, mut1, false)
			if !resp2.Allowed || mut2.Annotations["hibernaut.gke.io/injected"] != "true" || !hasUserInit(mut2) {
				t.Fatalf("pass 2: expected injected with user init kept, got allowed=%v anns=%v inits=%+v", resp2.Allowed, mut2.Annotations, mut2.Spec.InitContainers)
			}
		})
	}

	t.Run("gang_pod_declines_fail_open", func(t *testing.T) {
		job, pod := makeIndexedGangJobAndPod("default", "g", "g-uid", 2, 0, "", "g-0", "", "", true)
		job.Spec.Template.Spec.InitContainers = []corev1.Container{userInit}
		pod.Spec.InitContainers = []corev1.Container{userInit}
		kube := k8sfake.NewSimpleClientset(job)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
		c := newTestGangController(t, kube, dyn, nil, true)
		resp, mut := mutatePodForTest(t, c, pod, false)
		if !resp.Allowed || mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" || !hasUserInit(mut) {
			t.Fatalf("expected fail-open bypass preserving user init, got allowed=%v anns=%v inits=%+v", resp.Allowed, mut.Annotations, mut.Spec.InitContainers)
		}
		if !hasEventReasonInNS(t, kube, "default", gang.ReasonOptInDeclined) {
			t.Fatal("expected GangOptInDeclined event")
		}
		if rec, _ := c.getGangRecord(ctx, "g-uid"); rec != nil {
			t.Fatalf("expected no gang record, got %+v", rec)
		}
	})
}

func TestMultiNodeIndependentTasksConflictBypass(t *testing.T) {
	ctx := context.Background()

	for _, multiNode := range []bool{true, false} {
		t.Run(fmt.Sprintf("indexed_job_multiNode=%v", multiNode), func(t *testing.T) {
			job, pod := makeIndexedGangJobAndPod("default", "ij", "ij-uid", 2, 0, "", "ij-0", "", "", true)
			job.Annotations[gang.AnnIndependentTasks] = "true"
			job.Spec.Template.Annotations[gang.AnnIndependentTasks] = "true"
			pod.Annotations[gang.AnnIndependentTasks] = "true"
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
			c := newTestGangController(t, kube, dyn, nil, multiNode)

			resp, mut := mutatePodForTest(t, c, pod, false)
			if !resp.Allowed {
				t.Fatalf("expected allowed, got %+v", resp.Result)
			}
			desired, _, err := c.collectDesiredMigrations(ctx)
			if err != nil {
				t.Fatalf("collectDesiredMigrations: %v", err)
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": workload.ReplicaMigrationName(workload.KindJob, "ij", "", 0, 0), "namespace": "default"},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "ij"},
			}}
			alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, sm)
			if err != nil {
				t.Fatalf("isMigrationDesiredLiveInAPIServer: %v", err)
			}
			if multiNode {
				if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations["hibernaut.gke.io/injected"] != "" || mut.Annotations[annRestoreFrom] != "" {
					t.Fatalf("expected bypassed without injection/restore, got anns=%v", mut.Annotations)
				}
				if !hasEventReasonInNS(t, kube, "default", gang.ReasonConfigConflict) {
					t.Fatal("expected GangConfigConflict event")
				}
				if len(desired) != 0 || alive {
					t.Fatalf("expected 0 desired CRs and alive=false, got desired=%d alive=%v", len(desired), alive)
				}
			} else {
				if mut.Annotations["hibernaut.gke.io/injected"] != "true" || len(desired) != 2 || !alive {
					t.Fatalf("expected multiNode=false unchanged, got anns=%v desired=%d alive=%v", mut.Annotations, len(desired), alive)
				}
			}
		})

		t.Run(fmt.Sprintf("jobset_multiNode=%v", multiNode), func(t *testing.T) {
			js := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": workload.KindJobSet,
				"metadata": map[string]any{
					"name": "js", "namespace": "default", "uid": "js-uid",
					"annotations": map[string]any{gang.AnnMultiNode: "true", gang.AnnIndependentTasks: "true"},
				},
				"spec": map[string]any{"replicatedJobs": []any{map[string]any{
					"name": "w", "replicas": int64(1),
					"template": map[string]any{"spec": map[string]any{
						"completionMode": "Indexed", "parallelism": int64(2), "completions": int64(2),
						"template": map[string]any{
							"metadata": map[string]any{
								"labels":      map[string]any{labelEnabled: "true"},
								"annotations": map[string]any{gang.AnnMultiNode: "true", gang.AnnIndependentTasks: "true"},
							},
							"spec": map[string]any{"containers": []any{map[string]any{
								"name": "trainer", "image": "example.invalid/train:1",
								"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
							}}},
						},
					}},
				}}},
			}}
			childJob, pod := makeIndexedGangJobAndPod("default", "js-w-0", "js-w-0-uid", 2, 0, "", "js-w-0-0", "", "", true)
			childJob.Labels = map[string]string{workload.LabelJobSetName: "js", workload.LabelReplicatedJobName: "w", workload.LabelJobIndex: "0"}
			childJob.Annotations[gang.AnnIndependentTasks] = "true"
			childJob.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: "js", UID: "js-uid",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}}
			pod.Labels[workload.LabelJobSetName] = "js"
			pod.Labels[workload.LabelReplicatedJobName] = "w"
			pod.Labels[workload.LabelJobIndex] = "0"
			pod.Annotations[gang.AnnIndependentTasks] = "true"

			kube := k8sfake.NewSimpleClientset(childJob)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), js)
			c := newTestGangController(t, kube, dyn, nil, multiNode)

			resp, mut := mutatePodForTest(t, c, pod, false)
			if !resp.Allowed {
				t.Fatalf("expected allowed, got %+v", resp.Result)
			}
			desired, _, err := c.collectDesiredMigrations(ctx)
			if err != nil {
				t.Fatalf("collectDesiredMigrations: %v", err)
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": workload.ReplicaMigrationName(workload.KindJobSet, "js", "w", 0, 0), "namespace": "default"},
				"spec":     map[string]any{"workloadKind": workload.KindJobSet, "workloadName": "js"},
			}}
			alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, sm)
			if err != nil {
				t.Fatalf("isMigrationDesiredLiveInAPIServer: %v", err)
			}
			if multiNode {
				if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations["hibernaut.gke.io/injected"] != "" || mut.Annotations[annRestoreFrom] != "" {
					t.Fatalf("expected JobSet bypassed, got anns=%v", mut.Annotations)
				}
				if !hasEventReasonInNS(t, kube, "default", gang.ReasonConfigConflict) {
					t.Fatal("expected GangConfigConflict event")
				}
				if len(desired) != 0 || alive {
					t.Fatalf("expected 0 desired CRs and alive=false, got desired=%d alive=%v", len(desired), alive)
				}
			} else {
				if mut.Annotations["hibernaut.gke.io/injected"] != "true" || len(desired) != 2 || !alive {
					t.Fatalf("expected JobSet multiNode=false unchanged, got anns=%v desired=%d alive=%v", mut.Annotations, len(desired), alive)
				}
			}
		})
	}
}

func TestGangCommitAdmitRejectsSameUIDResizeAndUnacceptedAdvance(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name    string
		oldSize int
		newSize int
		idx     int
		dryRun  bool
	}{
		{name: "grow_2_to_3_new_idx", oldSize: 2, newSize: 3, idx: 2},
		{name: "grow_2_to_3_in_range", oldSize: 2, newSize: 3, idx: 0},
		{name: "shrink_3_to_2_in_range", oldSize: 3, newSize: 2, idx: 0},
		{name: "grow_2_to_3_dry_run", oldSize: 2, newSize: 3, idx: 2, dryRun: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job, pod0 := makeIndexedGangJobAndPod("default", "rz", "rz-uid", tc.oldSize, 0, "", "rz-0", "", "", true)
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
			c := newTestGangController(t, kube, dyn, nil, true)
			c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")

			resp0, mut0 := mutatePodForTest(t, c, pod0, false)
			if !resp0.Allowed {
				t.Fatalf("initial admit failed: %+v", resp0.Result)
			}
			before, _ := c.getGangRecord(ctx, "rz-uid")

			// Resize same-UID Job in place.
			job.Spec.Completions = ptr.To(int32(tc.newSize))
			job.Spec.Parallelism = ptr.To(int32(tc.newSize))
			if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			var inPod *corev1.Pod
			if tc.name == "grow_2_to_3_in_range" {
				// Also verify pass-2 early return and config update are blocked.
				inPod = mut0.DeepCopy()
				inPod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackFail
			} else {
				_, inPod = makeIndexedGangJobAndPod("default", "rz", "rz-uid", tc.newSize, tc.idx, "", "rz-"+strconv.Itoa(tc.idx), "", "", true)
			}
			resp, _ := mutatePodForTest(t, c, inPod, tc.dryRun)
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusConflict {
				t.Fatalf("expected 409 Conflict on resize, got allowed=%v result=%+v", resp.Allowed, resp.Result)
			}
			after, _ := c.getGangRecord(ctx, "rz-uid")
			if after.Size != tc.oldSize || after.Rev != before.Rev || after.FallbackPolicy != before.FallbackPolicy {
				t.Fatalf("expected record unchanged, before=%+v after=%+v", before, after)
			}
			gotEv := hasEventReasonInNS(t, kube, "default", gang.ReasonConfigConflict)
			if tc.dryRun && gotEv {
				t.Fatal("dry-run must not emit GangConfigConflict event")
			}
			if !tc.dryRun && !gotEv {
				t.Fatal("expected GangConfigConflict event on resize")
			}
		})
	}

	t.Run("concurrent_readmit_and_unaccepted_phase", func(t *testing.T) {
		job, pod0 := makeIndexedGangJobAndPod("default", "cr", "cr-uid", 2, 0, "", "cr-0", "", "", true)
		kube := k8sfake.NewSimpleClientset(job)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
		c := newTestGangController(t, kube, dyn, nil, true)
		if resp, _ := mutatePodForTest(t, c, pod0, false); !resp.Allowed {
			t.Fatalf("seed admit failed: %+v", resp.Result)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, p := makeIndexedGangJobAndPod("default", "cr", "cr-uid", 2, idx%2, "", fmt.Sprintf("cr-%d", idx%2), "", "", true)
				sp := &gang.Spec{ID: "cr-uid", RootUID: "cr-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "cr", WKey: "default/cr", Size: 2, Index: idx % 2}
				gctx := &gangAdmissionContext{spec: sp, mode: gang.ModeAuto, holdTimeout: gang.DefaultHoldTimeout, vip: "198.18.0.1"}
				errs <- c.gangCommitAdmit(ctx, gctx, p, false, false)
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent same-size re-admit failed: %v", err)
			}
		}

		// Unknown phase causes gang.Advance to return Accepted=false -> 409.
		if _, _, err := c.mutateGangRecord(ctx, "cr-uid", func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.Phase = gang.Phase("Unknown")
			return cur, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		resp, _ := mutatePodForTest(t, c, pod0, false)
		if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusConflict {
			t.Fatalf("expected 409 when gang.Advance returns !Accepted, got allowed=%v result=%+v", resp.Allowed, resp.Result)
		}
	})
}

func TestRayPartialOptInAdmissionBothOrders(t *testing.T) {
	ctx := context.Background()
	for _, embedded := range []bool{false, true} {
		for _, headFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("embedded=%v_headFirst=%v", embedded, headFirst), func(t *testing.T) {
				rc := makeCtrlRayCluster("default", "rc-p", "rc-p-uid", 1, true, false)
				if err := unstructured.SetNestedField(rc.Object, "true", "spec", "headGroupSpec", "template", "metadata", "annotations", gang.AnnMultiNode); err != nil {
					t.Fatal(err)
				}
				objs := []runtime.Object{rc}
				if embedded {
					rc.SetOwnerReferences([]metav1.OwnerReference{{
						APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "rj-p", UID: "rj-p-uid",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}})
					rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
					rj := &unstructured.Unstructured{Object: map[string]any{
						"apiVersion": "ray.io/v1", "kind": workload.KindRayJob,
						"metadata": map[string]any{
							"name": "rj-p", "namespace": "default", "uid": "rj-p-uid",
							"labels": map[string]any{workload.LabelKueueQueueName: "q"},
						},
						"spec": map[string]any{"submissionMode": "K8sJobMode", "rayClusterSpec": rcSpec},
					}}
					objs = append(objs, rj)
				}
				kube := k8sfake.NewSimpleClientset()
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), objs...)
				c := newTestRayGangController(t, kube, dyn, true, true)
				head := makeCtrlRayPod("default", "rc-p", "rc-p-uid", "head", workload.RayHeadGroupName, true, true)
				worker := makeCtrlRayPod("default", "rc-p", "rc-p-uid", "worker", "workers", true, false)
				pods := []*corev1.Pod{head, worker}
				if !headFirst {
					pods[0], pods[1] = pods[1], pods[0]
				}
				for _, p := range pods {
					resp, mut := mutatePodForTest(t, c, p, false)
					if !resp.Allowed || mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
						t.Fatalf("pod %s: expected bypassed, got allowed=%v anns=%v", p.Labels[workload.LabelRayNodeType], resp.Allowed, mut.Annotations)
					}
				}
				desired, _, err := c.collectDesiredMigrations(ctx)
				if err != nil || len(desired) != 0 {
					t.Fatalf("expected 0 desired CRs, got %d err=%v", len(desired), err)
				}
			})
		}
	}
}

func TestPyTorchJobZeroReplicaMasterSkippedWhenOptedIn(t *testing.T) {
	ctx := context.Background()
	snap := workload.FormatShardedSnapshotID("ptj-master-0", time.Unix(1797002000, 0))
	gcs, _ := newSignedRetryCarryGCS(t, snap)
	masterName := workload.ReplicaMigrationName(workload.KindPyTorchJob, "ptj", "master", 0, 0)
	worker0Name := workload.ReplicaMigrationName(workload.KindPyTorchJob, "ptj", "worker", 0, 0)
	masterKey := workload.BuildLogicalKey("default", masterName, "master-0", "")

	// Seed a stale exhausted Fail WorkloadState pointer for master-0.
	if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     masterKey,
		Namespace:      "default",
		WorkloadKind:   workload.KindPyTorchJob,
		WorkloadName:   "ptj",
		Phase:          "Failed",
		FallbackPolicy: workload.FallbackFail,
		LastSnapshotID: snap,
		SnapshotBucket: "mk-bkt",
		UpdatedAt:      time.Now().UTC(),
		Ext: &gcsstore.WorkloadStateExt{
			V: gcsstore.WorkloadStateExtVersion,
			Slots: []gcsstore.WorkloadStateSlot{{
				SnapshotID: snap,
				Bucket:     "mk-bkt",
				Attempts:   gcsstore.MaxGlobalRestoreAttemptsPerSnapshot,
				Exhausted:  true,
				Reason:     "global-attempts-exhausted",
			}},
		},
	}); err != nil {
		t.Fatalf("SaveWorkloadState: %v", err)
	}

	gpuTpl := map[string]any{
		"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
		"spec": map[string]any{"containers": []any{map[string]any{
			"name": "trainer", "image": "example.invalid/train:1",
			"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
		}}},
	}
	ptj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kubeflow.org/v1", "kind": workload.KindPyTorchJob,
		"metadata": map[string]any{
			"name": "ptj", "namespace": "default", "uid": "ptj-uid",
			"annotations": map[string]any{
				gang.AnnMultiNode:                 "true",
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
				workload.AnnotationCrossCluster:   "true",
			},
		},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{"replicas": int64(0), "template": gpuTpl},
				"Worker": map[string]any{"replicas": int64(2), "template": gpuTpl},
			},
		},
	}}
	// Omitted replicas on Master defaults to 1 (1 Master + 1 Worker = 2).
	ptjOmit := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kubeflow.org/v1", "kind": workload.KindPyTorchJob,
		"metadata": map[string]any{
			"name": "ptj-omit", "namespace": "default", "uid": "ptj-omit-uid",
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{"template": gpuTpl},
				"Worker": map[string]any{"replicas": int64(1), "template": gpuTpl},
			},
		},
	}}
	// Non-opted-in single-role PyTorchJob with explicit replicas: 0 preserves v0.2.2 default of 1.
	ptjLegacy := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kubeflow.org/v1", "kind": workload.KindPyTorchJob,
		"metadata": map[string]any{"name": "ptj-leg", "namespace": "default", "uid": "ptj-leg-uid"},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{"replicas": int64(0), "template": gpuTpl},
			},
		},
	}}

	kube := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), ptj, ptjOmit, ptjLegacy)
	c := newTestGangController(t, kube, dyn, gcs, true)
	c.reconcileWorkloads(ctx)

	if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, masterName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no master-0 CR for Master:0, err=%v", err)
	}
	if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, worker0Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("expected worker-0 CR created, err=%v", err)
	}
	gotPTJ, err := dyn.Resource(pyTorchJobGVR).Namespace("default").Get(ctx, "ptj", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if susp, _, _ := unstructured.NestedBool(gotPTJ.Object, "spec", "runPolicy", "suspend"); susp {
		t.Fatal("expected PyTorchJob not suspended by stale master-0 pointer")
	}

	mkSM := func(wl, name string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default"},
			"spec":     map[string]any{"workloadKind": workload.KindPyTorchJob, "workloadName": wl},
		}}
	}
	if alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, mkSM("ptj", masterName)); err != nil || alive {
		t.Fatalf("expected master-0 not desired live, got alive=%v err=%v", alive, err)
	}
	if alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, mkSM("ptj", worker0Name)); err != nil || !alive {
		t.Fatalf("expected worker-0 desired live, got alive=%v err=%v", alive, err)
	}
	omitMaster := workload.ReplicaMigrationName(workload.KindPyTorchJob, "ptj-omit", "master", 0, 0)
	if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, omitMaster, metav1.GetOptions{}); err != nil {
		t.Fatalf("expected omitted-replicas master-0 CR created, err=%v", err)
	}
	if alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, mkSM("ptj-omit", omitMaster)); err != nil || !alive {
		t.Fatalf("expected omitted-replicas master-0 desired live, got alive=%v err=%v", alive, err)
	}
	legMaster := workload.ReplicaMigrationName(workload.KindPyTorchJob, "ptj-leg", "master", 0, 0)
	if alive, err := c.isMigrationDesiredLiveInAPIServer(ctx, mkSM("ptj-leg", legMaster)); err != nil || !alive {
		t.Fatalf("expected non-opted-in legacy master-0 desired live, got alive=%v err=%v", alive, err)
	}
}
