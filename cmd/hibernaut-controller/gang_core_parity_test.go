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
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type stubGangResolver struct {
	spec *gang.Spec
	dec  *gang.Decline
	err  error
}

func (s stubGangResolver) Kind() string           { return "Stub" }
func (s stubGangResolver) Match(*corev1.Pod) bool { return true }
func (s stubGangResolver) Resolve(context.Context, gang.Reader, *corev1.Pod) (*gang.Spec, *gang.Decline, error) {
	return s.spec, s.dec, s.err
}
func (s stubGangResolver) RootState(context.Context, gang.Reader, *gang.Spec) (gang.RootState, error) {
	return gang.RootState{Exists: true}, nil
}

func TestGangGCLiveDesiredHonorsMultiNodeOptedInJob(t *testing.T) {
	ctx := context.Background()
	job, _ := makeIndexedGangJobAndPod("default", "train", "uid-job-1", 2, 0, "u0", "train-0-a", "n0", "10.116.0.5", true)
	job.Labels = map[string]string{labelEnabled: "true"}
	smName := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 0)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      smName,
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1",
					"kind":       workload.KindJob,
					"name":       "train",
					"uid":        "uid-job-1",
					"controller": true,
				}},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "train",
			},
		},
	}

	cOn := newTestGangController(t, k8sfake.NewSimpleClientset(job.DeepCopy()), nil, nil, true)
	if desired, err := cOn.isMigrationDesiredLiveInAPIServer(ctx, sm); err != nil || !desired {
		t.Fatalf("opted-in IndexedJob with multiNode=true: got (%v, %v), want (true, nil)", desired, err)
	}

	cOff := newTestGangController(t, k8sfake.NewSimpleClientset(job.DeepCopy()), nil, nil, false)
	if desired, err := cOff.isMigrationDesiredLiveInAPIServer(ctx, sm); err != nil || desired {
		t.Fatalf("opted-in IndexedJob with multiNode=false: got (%v, %v), want (false, nil)", desired, err)
	}

	plain := job.DeepCopy()
	delete(plain.Annotations, gang.AnnMultiNode)
	delete(plain.Spec.Template.Annotations, gang.AnnMultiNode)
	cPlain := newTestGangController(t, k8sfake.NewSimpleClientset(plain), nil, nil, true)
	if desired, err := cPlain.isMigrationDesiredLiveInAPIServer(ctx, sm); err != nil || desired {
		t.Fatalf("non-opted-in IndexedJob: got (%v, %v), want (false, nil)", desired, err)
	}

	indep := job.DeepCopy()
	indep.Annotations[gang.AnnIndependentTasks] = "true"
	if cOn.isMultiNodeOptedInJob(indep) {
		t.Fatal("expected isMultiNodeOptedInJob=false when independent-tasks=true")
	}
}

func TestGangPreflightDegradesNonFatallyAndPreservesSingleNode(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		vipCIDR string
		node    *corev1.Node
	}{
		{
			name:    "ipv6_only_cluster",
			vipCIDR: "198.18.0.0/24",
			node: &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n-v6"},
				Spec:       corev1.NodeSpec{PodCIDR: "fd00:10::/112", PodCIDRs: []string{"fd00:10::/112"}},
			},
		},
		{
			name:    "invalid_vip_cidr",
			vipCIDR: "not-a-cidr",
			node:    makeTestNode("n-v4", "10.116.0.0/24"),
		},
		{
			name:    "overlapping_vip_cidr",
			vipCIDR: "10.116.0.0/24",
			node:    makeTestNode("n-v4", "10.116.0.0/24"),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(gang.EnvMultiNodeEnabled, "true")
			t.Setenv(gang.EnvMultiNodeVIPCIDR, tc.vipCIDR)

			gangJob, gangPod := makeIndexedGangJobAndPod("default", "train", "uid-g", 2, 0, "u-g0", "train-0-a", "", "", true)
			singleJob, singlePod := makeIndexedGangJobAndPod("default", "solo", "uid-s", 1, 0, "u-s0", "solo-0-a", "", "", true)
			delete(singleJob.Annotations, gang.AnnMultiNode)
			delete(singleJob.Spec.Template.Annotations, gang.AnnMultiNode)
			delete(singlePod.Annotations, gang.AnnMultiNode)

			kube := k8sfake.NewSimpleClientset(tc.node, gangJob, singleJob)
			scheme, listKinds := newAdmissionFencingDynamicScheme(t)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
			c := newTestGangController(t, kube, dyn, nil, false)

			start := time.Now()
			err := c.initMultiNodeWithRetry(ctx)
			if err == nil {
				t.Fatal("expected initMultiNodeWithRetry error")
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("expected permanent preflight error without retry backoff, took %s", elapsed)
			}
			c.recordMultiNodeInitDegraded(ctx, err)
			if c.multiNodeActive() || c.gangDegradedReason == "" {
				t.Fatalf("expected degraded gang controller, active=%v reason=%q", c.multiNodeActive(), c.gangDegradedReason)
			}

			evs, lErr := kube.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
			if lErr != nil {
				t.Fatalf("list events: %v", lErr)
			}
			sawDegraded := false
			for _, ev := range evs.Items {
				if ev.Type == corev1.EventTypeWarning && ev.Reason == gang.ReasonDegraded && ev.InvolvedObject.Name == "ctrl-0" {
					sawDegraded = true
				}
			}
			if !sawDegraded {
				t.Fatalf("expected %s Warning event on ctrl-0, got %+v", gang.ReasonDegraded, evs.Items)
			}

			// Opted-in multi-node Pod is declined cleanly with GangDegraded event and bypassed.
			rawGang, _ := json.Marshal(gangPod)
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "default",
				Object:    runtime.RawExtension{Raw: rawGang},
			})
			if !resp.Allowed {
				t.Fatalf("expected degraded gang pod admitted unmutated, got %+v", resp.Result)
			}
			patchedGang := applyGangTestJSONPatch(t, gangPod, resp.Patch)
			if patchedGang.Annotations[workload.AnnotationBypassed] != "true" || patchedGang.Annotations[gang.AnnGangID] != "" {
				t.Fatalf("expected bypassed without gang stamp, got %v", patchedGang.Annotations)
			}
			podEvs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
			sawPodDegraded := false
			for _, ev := range podEvs.Items {
				if ev.Reason == gang.ReasonDegraded {
					sawPodDegraded = true
				}
			}
			if !sawPodDegraded {
				t.Fatalf("expected %s event for declined opted-in pod, got %+v", gang.ReasonDegraded, podEvs.Items)
			}

			// Single-node GPU Job Pod remains protected.
			rawSingle, _ := json.Marshal(singlePod)
			sResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "default",
				Object:    runtime.RawExtension{Raw: rawSingle},
			})
			if !sResp.Allowed {
				t.Fatalf("expected single-node pod admitted, got %+v", sResp.Result)
			}
			patchedSingle := applyGangTestJSONPatch(t, singlePod, sResp.Patch)
			if patchedSingle.Annotations["hibernaut.gke.io/injected"] != "true" {
				t.Fatalf("expected single-node pod injected while gang mode degraded, got %v", patchedSingle.Annotations)
			}
		})
	}
}

func TestGangPass2UnwindHostAliasesPreservesNonGangAndRestoresDisplaced(t *testing.T) {
	ctx := context.Background()
	singleJob, singlePod := makeIndexedGangJobAndPod("default", "solo", "uid-solo", 1, 0, "u-solo", "solo-0-a", "", "", true)
	delete(singleJob.Annotations, gang.AnnMultiNode)
	delete(singleJob.Spec.Template.Annotations, gang.AnnMultiNode)
	delete(singlePod.Annotations, gang.AnnMultiNode)
	singlePod.Spec.HostAliases = []corev1.HostAlias{{IP: "198.18.0.50", Hostnames: []string{"bench.internal"}}}

	gangJob, gangPod := makeIndexedGangJobAndPod("default", "train", "uid-gang", 2, 0, "u-g0", "train-0-a", "", "", true)
	gangPod.Spec.HostAliases = []corev1.HostAlias{
		{IP: "198.18.0.50", Hostnames: []string{"bench.internal"}},
		{IP: "10.9.9.9", Hostnames: []string{"train-0.headless"}},
		{IP: "10.8.8.8", Hostnames: []string{"keep.internal"}},
	}

	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), singleJob, gangJob)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	c := newTestGangController(t, kube, dyn, nil, true)

	// Non-gang Pod: pass-1 inject, then pass-2 unwind triggered by HostNetwork=true.
	rawS1, _ := json.Marshal(singlePod)
	s1 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawS1}})
	if !s1.Allowed {
		t.Fatalf("single pass-1 failed: %+v", s1.Result)
	}
	sPod2 := applyGangTestJSONPatch(t, singlePod, s1.Patch)
	sPod2.Spec.HostNetwork = true
	rawS2, _ := json.Marshal(sPod2)
	s2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Update, Namespace: "default", Object: runtime.RawExtension{Raw: rawS2}})
	if !s2.Allowed {
		t.Fatalf("single pass-2 failed: %+v", s2.Result)
	}
	if strings.Contains(string(s2.Patch), `"/spec/hostAliases"`) {
		t.Fatalf("non-gang pass-2 unwind must not patch /spec/hostAliases, patch=%s", string(s2.Patch))
	}
	sFinal := applyGangTestJSONPatch(t, sPod2, s2.Patch)
	if len(sFinal.Spec.HostAliases) != 1 || sFinal.Spec.HostAliases[0].IP != "198.18.0.50" {
		t.Fatalf("non-gang user hostAlias inside VIP CIDR was lost: %+v", sFinal.Spec.HostAliases)
	}

	// Gang Pod: pass-1 stamps gang and records displaced user aliases; pass-2 unwind restores them.
	rawG1, _ := json.Marshal(gangPod)
	g1 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawG1}})
	if !g1.Allowed {
		t.Fatalf("gang pass-1 failed: %+v", g1.Result)
	}
	gPod2 := applyGangTestJSONPatch(t, gangPod, g1.Patch)
	if gPod2.Annotations[gang.AnnGangID] == "" {
		t.Fatalf("expected gang stamp on pass-1, got %v", gPod2.Annotations)
	}
	gPod2.Spec.HostNetwork = true
	rawG2, _ := json.Marshal(gPod2)
	g2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Update, Namespace: "default", Object: runtime.RawExtension{Raw: rawG2}})
	if !g2.Allowed {
		t.Fatalf("gang pass-2 failed: %+v", g2.Result)
	}
	gFinal := applyGangTestJSONPatch(t, gPod2, g2.Patch)
	byIP := make(map[string][]string, len(gFinal.Spec.HostAliases))
	for _, ha := range gFinal.Spec.HostAliases {
		byIP[ha.IP] = ha.Hostnames
	}
	if _, hasVIP0 := byIP["198.18.0.1"]; hasVIP0 {
		t.Fatalf("expected gang VIP 198.18.0.1 stripped on pass-2 unwind, got %+v", gFinal.Spec.HostAliases)
	}
	if _, hasVIP1 := byIP["198.18.0.2"]; hasVIP1 {
		t.Fatalf("expected gang VIP 198.18.0.2 stripped on pass-2 unwind, got %+v", gFinal.Spec.HostAliases)
	}
	if !slices.Equal(byIP["198.18.0.50"], []string{"bench.internal"}) ||
		!slices.Equal(byIP["10.9.9.9"], []string{"train-0.headless"}) ||
		!slices.Equal(byIP["10.8.8.8"], []string{"keep.internal"}) {
		t.Fatalf("expected displaced and kept user hostAliases restored, got %+v", gFinal.Spec.HostAliases)
	}
	if gFinal.Annotations[gang.AnnGangID] != "" || gFinal.Annotations[annGangOrigEnv] != "" {
		t.Fatalf("expected gang annotations cleared on pass-2 unwind, got %v", gFinal.Annotations)
	}
}

func TestGangRetryableResolverErrorOnRootOnlyMultiPodChains(t *testing.T) {
	ctx := context.Background()
	err500 := apierrors.NewInternalError(errors.New("apiserver boom"))
	errNotFound := apierrors.NewNotFound(schema.GroupResource{Group: "trainer.kubeflow.org", Resource: "trainjobs"}, "tj")
	errNoMatch := &meta.NoResourceMatchError{PartialResource: schema.GroupVersionResource{Group: "trainer.kubeflow.org", Resource: "trainjobs"}}

	// Real IndexedJobResolver with root-only opt-in (no Pod annotation) returning 500.
	_, idxPod := makeIndexedGangJobAndPod("default", "train", "uid-ij", 2, 0, "u0", "train-0-a", "", "", true)
	delete(idxPod.Annotations, gang.AnnMultiNode)
	kube := k8sfake.NewSimpleClientset()
	kube.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	cIdx := newTestGangController(t, kube, nil, nil, true)
	if _, _, _, err := cIdx.gangValidateOptInDetailed(ctx, idxPod, captureGangRawPodShape(idxPod), false); err == nil {
		t.Fatal("expected retryable error for root-only indexed Job on 500")
	}

	makePod := func(labels, anns map[string]string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "p-0", Namespace: "default", UID: "u-p",
				Labels: labels, Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "j", UID: "uid-j",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
		}
	}

	cases := []struct {
		name    string
		labels  map[string]string
		anns    map[string]string
		resErr  error
		wantErr bool
	}{
		{name: "trainjob_500", labels: map[string]string{"trainer.kubeflow.org/trainjob-name": "tj"}, resErr: err500, wantErr: true},
		{name: "jobset_500", labels: map[string]string{workload.LabelJobSetName: "js"}, resErr: err500, wantErr: true},
		{name: "trainjob_not_found", labels: map[string]string{"trainer.kubeflow.org/trainjob-name": "tj"}, resErr: errNotFound, wantErr: false},
		{name: "trainjob_no_match", labels: map[string]string{"trainer.kubeflow.org/trainjob-name": "tj"}, resErr: errNoMatch, wantErr: false},
		{name: "standalone_non_indexed_500", labels: map[string]string{batchv1.JobNameLabel: "j"}, resErr: err500, wantErr: false},
		{name: "trainjob_explicit_false_500", labels: map[string]string{"trainer.kubeflow.org/trainjob-name": "tj"}, anns: map[string]string{gang.AnnMultiNode: "false"}, resErr: err500, wantErr: false},
		{name: "trainjob_independent_500", labels: map[string]string{"trainer.kubeflow.org/trainjob-name": "tj"}, anns: map[string]string{gang.AnnIndependentTasks: "true"}, resErr: err500, wantErr: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
			c.gang.registry = gang.NewRegistry(stubGangResolver{err: tc.resErr})
			pod := makePod(tc.labels, tc.anns)
			_, _, _, err := c.gangValidateOptInDetailed(ctx, pod, captureGangRawPodShape(pod), false)
			if (err != nil) != tc.wantErr {
				t.Fatalf("got err=%v, wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestGangMemberRuntimeClassValidationAndSecurityFingerprintStability(t *testing.T) {
	ctx := context.Background()
	job, pod := makeIndexedGangJobAndPod("default", "train", "uid-rc", 2, 0, "u0", "train-0-a", "", "", true)
	c := newTestGangController(t, k8sfake.NewSimpleClientset(job), nil, nil, true)

	spec := &gang.Spec{
		ID:              "uid-rc",
		Namespace:       "default",
		RootKind:        workload.KindJob,
		RootName:        "train",
		Size:            2,
		Index:           0,
		RootAnnotations: map[string]string{gang.AnnMultiNode: "true"},
		MemberTemplates: []*corev1.Pod{
			{ObjectMeta: metav1.ObjectMeta{Name: "leader"}, Spec: corev1.PodSpec{RuntimeClassName: ptr.To("runc")}},
			{ObjectMeta: metav1.ObjectMeta{Name: "worker"}, Spec: corev1.PodSpec{RuntimeClassName: ptr.To("gvisor")}},
		},
	}
	c.gang.registry = gang.NewRegistry(stubGangResolver{spec: spec})
	gctx, dec, _, err := c.gangValidateOptInDetailed(ctx, pod, captureGangRawPodShape(pod), false)
	if err != nil || gctx != nil || dec == nil || dec.Reason != workload.EventReasonRuntimeClassUnsupported || !strings.Contains(dec.Message, "worker") {
		t.Fatalf("expected whole-gang runtimeClass decline citing worker, got gctx=%v dec=%+v err=%v", gctx, dec, err)
	}

	c.allowedRuntimeClasses = []string{"custom-runc"}
	spec.MemberTemplates[1].Spec.RuntimeClassName = ptr.To("custom-runc")
	if reason, msg := c.validateGangMemberRuntimeClasses(pod, spec); reason != "" {
		t.Fatalf("expected allowlisted custom-runc accepted, got (%q, %q)", reason, msg)
	}

	// Verify gang injection preserves ComputePodSecurityFingerprint relative to an identical single-node injection.
	singleJob, singlePod := makeIndexedGangJobAndPod("default", "solo", "uid-s", 1, 0, "u-s", "solo-0-a", "", "", true)
	delete(singleJob.Annotations, gang.AnnMultiNode)
	delete(singleJob.Spec.Template.Annotations, gang.AnnMultiNode)
	delete(singlePod.Annotations, gang.AnnMultiNode)
	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), job, singleJob)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	cAdm := newTestGangController(t, kube, dyn, nil, true)

	rawS, _ := json.Marshal(singlePod)
	sResp := cAdm.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawS}})
	rawG, _ := json.Marshal(pod)
	gResp := cAdm.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawG}})
	if !sResp.Allowed || !gResp.Allowed {
		t.Fatalf("expected both admitted: single=%+v gang=%+v", sResp.Result, gResp.Result)
	}
	sPatched := applyGangTestJSONPatch(t, singlePod, sResp.Patch)
	gPatched := applyGangTestJSONPatch(t, pod, gResp.Patch)
	if gPatched.Annotations[gang.AnnGangID] == "" {
		t.Fatal("expected gang pod stamped")
	}
	if fpS, fpG := workload.ComputePodSecurityFingerprint(&sPatched.Spec), workload.ComputePodSecurityFingerprint(&gPatched.Spec); fpS != fpG {
		t.Fatalf("gang injection altered securityFingerprint: single=%s gang=%s", fpS, fpG)
	}
}

func TestGangRPCDualStackIPv6PrimaryAndNodePodCIDRUnion(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	gangID := types.UID("uid-ds-job")
	job, p0 := makeIndexedGangJobAndPod("default", "train", gangID, 2, 0, "u0", "train-0-a", "n0", "fd00:10::5", false)
	_, p1 := makeIndexedGangJobAndPod("default", "train", gangID, 2, 1, "u1", "train-1-a", "n1", "fd00:20::6", false)
	p0.Annotations["hibernaut.gke.io/injected"] = "true"
	p0.Annotations[gang.AnnGangID] = string(gangID)
	p0.Annotations[gang.AnnGangIndex] = "0"
	p0.Annotations[gang.AnnGangSize] = "2"
	p0.Annotations[gang.AnnGangVIP] = "198.18.0.1"
	p0.Annotations[gang.AnnGangGen] = "1"
	p0.Status.Phase = corev1.PodRunning
	p0.Status.PodIPs = []corev1.PodIP{
		{IP: "fd00:10::5"},
		{IP: "10.116.0.5"},
		{IP: "fd00:99::9"}, // outside node n0 PodCIDRs; must be dropped
	}
	p1.Annotations["hibernaut.gke.io/injected"] = "true"
	p1.Annotations[gang.AnnGangID] = string(gangID)
	p1.Annotations[gang.AnnGangIndex] = "1"
	p1.Annotations[gang.AnnGangSize] = "2"
	p1.Annotations[gang.AnnGangVIP] = "198.18.0.2"
	p1.Annotations[gang.AnnGangGen] = "1"
	p1.Status.Phase = corev1.PodRunning
	p1.Status.PodIPs = []corev1.PodIP{
		{IP: "fd00:20::6"},
		{IP: "10.116.1.6"},
	}
	// Put IPv4 only in PodCIDR and IPv6 only in PodCIDRs to verify union handling.
	n0 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n0"},
		Spec:       corev1.NodeSpec{PodCIDR: "10.116.0.0/24", PodCIDRs: []string{"fd00:10::/112"}},
	}
	n1 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Spec:       corev1.NodeSpec{PodCIDR: "fd00:20::/112", PodCIDRs: []string{"fd00:20::/112", "10.116.1.0/24"}},
	}
	kube := k8sfake.NewSimpleClientset(n0, n1, job, p0, p1)
	c := newTestGangController(t, kube, nil, nil, true)

	spec := &gang.Spec{ID: gangID, Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 2, SurvivorHold: true}
	_, _, err := c.mutateGangRecord(ctx, gangID, func(_ *gang.Record) (*gang.Record, bool, error) {
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		_, _ = gang.Advance(rec, gang.Event{Kind: gang.EventAdmit, Index: 0, PodUID: "u0", PodName: "train-0-a"}, now)
		_, _ = gang.Advance(rec, gang.Event{Kind: gang.EventAdmit, Index: 1, PodUID: "u1", PodName: "train-1-a"}, now)
		return rec, true, nil
	})
	if err != nil {
		t.Fatalf("seed gang: %v", err)
	}

	callReady := func(node string, pod *corev1.Pod, idx int) (int, gang.RPCResponse) {
		body, _ := json.Marshal(gang.ReportRequest{
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			Gang:           gang.ActionRef{ID: string(gangID), Index: idx, Gen: 1},
			State:          gang.MemberReady,
		})
		var gotCode int
		var gotResp gang.RPCResponse
		c.handleGangAgentAction(ctx, internalauth.ActionGangReport, node, body, func(code int, resp any, _ string, _ bool) {
			gotCode = code
			if r, ok := resp.(gang.RPCResponse); ok {
				gotResp = r
			}
		})
		return gotCode, gotResp
	}

	if code, resp := callReady("n0", p0, 0); code != http.StatusOK {
		t.Fatalf("p0 ready = %d (%+v), want 200", code, resp)
	}
	code, resp := callReady("n1", p1, 1)
	if code != http.StatusOK || resp.Directive == nil {
		t.Fatalf("p1 ready = %d (%+v), want 200 with directive", code, resp)
	}
	peer0 := resp.Directive.Peers["0"]
	if peer0.IP != "10.116.0.5" || !slices.Equal(peer0.IPv6, []string{"fd00:10::5"}) {
		t.Fatalf("peer0 = %+v, want IP=10.116.0.5 IPv6=[fd00:10::5]", peer0)
	}
}

func TestGangAdmissionCollisionRecheckRunsBeforeGangCommitAdmit(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)

	gcsCli, _ := newFakeControllerGCS(t, "gang-recheck-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	snapID := workload.FormatShardedSnapshotID("gang-recheck-snap", time.Unix(1796004000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapID, "trainer")

	for _, mode := range []string{"colliding", "api_error"} {
		t.Run(mode, func(t *testing.T) {
			jobUID := types.UID("uid-gang-col-" + mode)
			job, srcPod := makeIndexedGangJobAndPod("default", "train", jobUID, 2, 0, "u-src", "train-0-old", "n0", "10.116.0.5", true)
			_, replPod := makeIndexedGangJobAndPod("default", "train", jobUID, 2, 0, "u-repl", "train-0-new", "", "", true)
			srcPod.Status.Phase = corev1.PodRunning
			replPod.Status.Phase = corev1.PodPending

			target, ok := workload.ResolvePodTarget(srcPod)
			if !ok {
				t.Fatal("resolve target failed")
			}
			srcPod.Labels[workload.LabelMigration] = target.HibernautName
			srcPod.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName

			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      target.HibernautName,
						"namespace": "default",
						"ownerReferences": []interface{}{map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       workload.KindJob,
							"name":       job.Name,
							"uid":        string(jobUID),
							"controller": true,
						}},
					},
					"spec": map[string]interface{}{
						"workloadKind": workload.KindJob,
						"workloadName": job.Name,
						"logicalKey":   target.LogicalKey,
					},
					"status": map[string]interface{}{
						"phase":                    "Snapshotting",
						"activePod":                srcPod.Name,
						"activePodUID":             string(srcPod.UID),
						"inProgressSnapshotID":     snapID,
						"inProgressSnapshotBucket": "gang-recheck-bkt",
						"captureDeadline":          baseNow.Add(60 * time.Second).Format(time.RFC3339),
						"containerName":            "trainer",
					},
				},
			}

			podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
				cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
				podByMigrationIndex:  podMigrationIndexFunc,
			})
			_ = podIdx.Add(srcPod.DeepCopy())

			var clockMu sync.Mutex
			curNow := baseNow
			scheme, listKinds := newAdmissionFencingDynamicScheme(t)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
			var smGets atomic.Int32
			dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				if smGets.Add(1) >= 2 {
					if mode == "api_error" {
						return true, nil, apierrors.NewInternalError(errors.New("recheck get failed"))
					}
					clockMu.Lock()
					curNow = baseNow.Add(5 * time.Minute)
					clockMu.Unlock()
				}
				return false, nil, nil
			})

			kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), job, srcPod.DeepCopy())
			c := newTestGangController(t, kube, dyn, gcsCli, true)
			c.localBucket = "gang-recheck-bkt"
			c.standbyPodIndexer = podIdx
			c.standbyPodInformerSynced = func() bool { return true }
			c.nowFn = func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return curNow
			}

			rawRepl, _ := json.Marshal(replPod)
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
				Operation: admissionv1.Create,
				Namespace: "default",
				Object:    runtime.RawExtension{Raw: rawRepl},
			})
			if mode == "colliding" {
				if !resp.Allowed {
					t.Fatalf("expected colliding newcomer bypassed (Allowed=true), got %+v", resp.Result)
				}
				patched := applyGangTestJSONPatch(t, replPod, resp.Patch)
				if patched.Annotations[workload.AnnotationBypassed] != "true" {
					t.Fatalf("expected bypassed=true, got %v", patched.Annotations)
				}
			} else {
				if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
					t.Fatalf("expected 500 on recheck error, got allowed=%v result=%+v", resp.Allowed, resp.Result)
				}
			}
			cms, err := kube.CoreV1().ConfigMaps("hibernaut-system").List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list configmaps: %v", err)
			}
			if len(cms.Items) != 0 {
				t.Fatalf("expected zero gang ConfigMap shards written before collision recheck, got %d", len(cms.Items))
			}
		})
	}
}
