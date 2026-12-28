// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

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
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newTestRayListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		rayClusterGVR:           "RayClusterList",
		rayJobGVR:               "RayJobList",
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
}

func newTestRayGangController(t *testing.T, kube *k8sfake.Clientset, dyn *fake.FakeDynamicClient, multiNode, rayEnabled bool) *Controller {
	t.Helper()
	c := newTestGangController(t, kube, dyn, nil, multiNode)
	c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")
	if multiNode && rayEnabled {
		c.gang.rayEnabled = true
		c.gang.registry = gang.NewDefaultRegistryWithRay()
	}
	return c
}

func makeCtrlRayCluster(ns, name, uid string, workers int64, headGPU bool, optedIn bool) *unstructured.Unstructured {
	headRes := map[string]interface{}{}
	if headGPU {
		headRes = map[string]interface{}{
			"limits":   map[string]interface{}{"nvidia.com/gpu": "1"},
			"requests": map[string]interface{}{"nvidia.com/gpu": "1"},
		}
	}
	workerRes := map[string]interface{}{
		"limits":   map[string]interface{}{"nvidia.com/gpu": "1"},
		"requests": map[string]interface{}{"nvidia.com/gpu": "1"},
	}
	anns := map[string]interface{}{"ray.io/ft-enabled": "false"}
	if optedIn {
		anns[gang.AnnMultiNode] = "true"
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata": map[string]interface{}{
			"name":        name,
			"namespace":   ns,
			"uid":         uid,
			"annotations": anns,
		},
		"spec": map[string]interface{}{
			"headGroupSpec": map[string]interface{}{
				"rayStartParams": map[string]interface{}{"object-store-memory": "1073741824"},
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{
							"name":      "ray-head",
							"image":     "example.invalid/ray:1",
							"resources": headRes,
						}},
					},
				},
			},
			"workerGroupSpecs": []interface{}{map[string]interface{}{
				"groupName":      "workers",
				"replicas":       workers,
				"rayStartParams": map[string]interface{}{},
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{
							"name":      "ray-worker",
							"image":     "example.invalid/ray:1",
							"resources": workerRes,
						}},
					},
				},
			}},
		},
	}}
}

func makeCtrlRayPod(ns, rcName, rcUID, nodeType, group string, gpu bool, optedIn bool) *corev1.Pod {
	cname := "ray-worker"
	genName := rcName + "-" + group + "-worker-"
	startCmd := "ulimit -n 65536; ray start  --address=" + rcName + "-head-svc." + ns + ".svc.cluster.local:6379  --block "
	genEnv := "ray start  --address=" + rcName + "-head-svc." + ns + ".svc.cluster.local:6379  --block "
	if nodeType == "head" {
		cname = "ray-head"
		genName = rcName + "-head-"
		startCmd = "ulimit -n 65536; ray start --head  --block  --dashboard-host=0.0.0.0 "
		genEnv = "ray start --head  --block  --dashboard-host=0.0.0.0 "
	}
	res := corev1.ResourceRequirements{}
	if gpu {
		q := resource.MustParse("1")
		res.Limits = corev1.ResourceList{"nvidia.com/gpu": q}
		res.Requests = corev1.ResourceList{"nvidia.com/gpu": q}
	}
	anns := map[string]string{
		"ray.io/ft-enabled": "false",
	}
	if optedIn {
		anns[gang.AnnMultiNode] = "true"
	}
	var inits []corev1.Container
	if nodeType == "worker" {
		inits = []corev1.Container{{
			Name:    gang.RayWaitGCSInitContainerName,
			Image:   "example.invalid/ray:1",
			Command: []string{"/bin/sh", "-c", "ray health-check"},
		}}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: genName,
			Namespace:    ns,
			Labels: map[string]string{
				labelEnabled:              "true",
				workload.LabelRayCluster:  rcName,
				workload.LabelRayNodeType: nodeType,
				workload.LabelRayGroup:    group,
			},
			Annotations: anns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: rcName, UID: types.UID(rcUID),
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			InitContainers: inits,
			Containers: []corev1.Container{{
				Name:      cname,
				Image:     "example.invalid/ray:1",
				Command:   []string{"/bin/bash", "-c", "--"},
				Args:      []string{startCmd},
				Env:       []corev1.EnvVar{{Name: gang.RayGenStartCmdEnvName, Value: genEnv}},
				Resources: res,
				LivenessProbe: &corev1.Probe{
					ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}},
					InitialDelaySeconds: 10,
					PeriodSeconds:       5,
					FailureThreshold:    3,
				},
			}},
		},
	}
}

func TestRayAdmissionFlagOffAndNonOptedIn(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 1, true, true)
	pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", "head", workload.RayHeadGroupName, true, true)
	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)

	// Flag off -> bypassed with stock RayUnsupported (no gang annotations).
	cOff := newTestRayGangController(t, kube, dyn, true, false)
	raw, _ := json.Marshal(pod)
	resp := cOff.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	if !resp.Allowed {
		t.Fatalf("expected allowed bypass, got %+v", resp)
	}
	mut := applyGangTestJSONPatch(t, pod, resp.Patch)
	if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected bypassed without gang ID when ray disabled, anns=%v", mut.Annotations)
	}
	evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawRayUnsup := false
	for _, e := range evs.Items {
		if e.Reason == workload.EventReasonRayUnsupported {
			sawRayUnsup = true
		}
	}
	if !sawRayUnsup {
		t.Fatalf("expected %s event when ray flag off, got %+v", workload.EventReasonRayUnsupported, evs.Items)
	}

	// Flag on, non-opted-in -> bypassed without gang ID.
	rcNoOpt := makeCtrlRayCluster("ml", "plain-ray", "rc-2", 1, true, false)
	podNoOpt := makeCtrlRayPod("ml", "plain-ray", "rc-2", "head", workload.RayHeadGroupName, true, false)
	kube2 := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn2 := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rcNoOpt)
	cOn := newTestRayGangController(t, kube2, dyn2, true, true)
	raw2, _ := json.Marshal(podNoOpt)
	resp2 := cOn.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw2}})
	mut2 := applyGangTestJSONPatch(t, podNoOpt, resp2.Patch)
	if mut2.Annotations[workload.AnnotationBypassed] != "true" || mut2.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected non-opted-in Ray pod bypassed, anns=%v", mut2.Annotations)
	}
}

func TestRayAdmissionOptionAAndPass2AndSquatAndCPUHead(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 1, true, true)
	head := makeCtrlRayPod("ml", "demo-ray", "rc-1", "head", workload.RayHeadGroupName, true, true)
	// Inject spoofed slot label/annotation on incoming pod.
	head.Labels[gang.LabelGangSlot] = "99"
	head.Annotations[gang.AnnGangSlot] = "RayCluster|other|headgroup|99"

	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	c := newTestRayGangController(t, kube, dyn, true, true)

	raw, _ := json.Marshal(head)
	resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	if !resp.Allowed || len(resp.Patch) == 0 {
		t.Fatalf("head admission failed: %+v", resp)
	}
	var ops []patchOp
	if err := json.Unmarshal(resp.Patch, &ops); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	sawNameAdd := false
	for _, op := range ops {
		if op.Path == "/metadata/name" && op.Op == "add" && op.Value == "demo-ray-head-h0g1" {
			sawNameAdd = true
		}
	}
	if !sawNameAdd {
		t.Fatalf("expected op=add /metadata/name=demo-ray-head-h0g1, patch=%s", string(resp.Patch))
	}
	mut := applyGangTestJSONPatch(t, head, resp.Patch)
	if mut.Labels[gang.LabelGangSlot] != "0" || mut.Annotations[gang.AnnGangSlot] != "RayCluster|demo-ray|headgroup|0" {
		t.Fatalf("unexpected slot stamp: label=%q ann=%q", mut.Labels[gang.LabelGangSlot], mut.Annotations[gang.AnnGangSlot])
	}
	wantGhost := strconv.FormatUint((1<<30)+gang.RayGhostLimitHeadroomBytes, 10)
	if mut.Annotations[gang.AnnGangGhostLimit] != wantGhost {
		t.Fatalf("expected ghost limit %s, got %q", wantGhost, mut.Annotations[gang.AnnGangGhostLimit])
	}
	// Verify zero RAY_* env vars injected by webhook.
	var origCmd rayOrigCommandSnapshot
	if err := json.Unmarshal([]byte(mut.Annotations[gang.AnnGangRayOrig]), &origCmd); err != nil {
		t.Fatalf("missing/invalid AnnGangRayOrig: %v", err)
	}
	for _, e := range mut.Spec.Containers[0].Env {
		if strings.HasPrefix(e.Name, "RAY_") {
			t.Fatalf("unexpected injected RAY_* env var %s=%s", e.Name, e.Value)
		}
	}
	// Verify KUBERAY_GEN_RAY_START_CMD and args rewritten with VIP 198.18.0.1.
	if !strings.Contains(mut.Annotations[gang.AnnGangVIP], "198.18.0.1") {
		t.Fatalf("unexpected head VIP %q", mut.Annotations[gang.AnnGangVIP])
	}
	if !strings.Contains(mut.Spec.Containers[0].Env[0].Value, "--node-ip-address=198.18.0.1") {
		t.Fatalf("expected KUBERAY_GEN_RAY_START_CMD rewritten, got %q", mut.Spec.Containers[0].Env[0].Value)
	}

	// Pass-2 reinvocation reuses slot 0 and keeps assigned name.
	raw2, _ := json.Marshal(mut)
	resp2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw2}})
	mut2 := applyGangTestJSONPatch(t, mut, resp2.Patch)
	if mut2.Annotations[workload.AnnotationBypassed] == "true" || mut2.Name != "demo-ray-head-h0g1" || mut2.Labels[gang.LabelGangSlot] != "0" {
		t.Fatalf("pass-2 failed: name=%q slot=%q bypassed=%q", mut2.Name, mut2.Labels[gang.LabelGangSlot], mut2.Annotations[workload.AnnotationBypassed])
	}

	// Foreign Pod squatting canonical worker name triggers deterministic suffix + Warning event; wait-gcs-ready kept on cold start.
	squatter := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "demo-ray-workers-worker-h1g1", Namespace: "ml", UID: "foreign-1"}}
	_, _ = kube.CoreV1().Pods("ml").Create(ctx, squatter, metav1.CreateOptions{})
	worker := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, true)
	rawW, _ := json.Marshal(worker)
	respW := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: rawW}})
	mutW := applyGangTestJSONPatch(t, worker, respW.Patch)
	if mutW.Name == "demo-ray-workers-worker-h1g1" || !strings.HasPrefix(mutW.Name, "demo-ray-workers-worker-h1g1-") {
		t.Fatalf("expected suffixed worker name on squat, got %q", mutW.Name)
	}
	hasWaitGCS := false
	for _, ic := range mutW.Spec.InitContainers {
		if ic.Name == gang.RayWaitGCSInitContainerName {
			hasWaitGCS = true
		}
	}
	if !hasWaitGCS {
		t.Fatalf("cold-start worker must keep %s initContainer", gang.RayWaitGCSInitContainerName)
	}
	evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawSquat := false
	for _, e := range evs.Items {
		if e.Reason == gang.ReasonRaySlotNameSquatted {
			sawSquat = true
		}
	}
	if !sawSquat {
		t.Fatalf("expected %s warning event", gang.ReasonRaySlotNameSquatted)
	}

	// Resize rejects with 409 Conflict (no bypass) when RayCluster replicas change after record creation.
	rcResized := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 2, true, true)
	_, _ = dyn.Resource(rayClusterGVR).Namespace("ml").Update(ctx, rcResized, metav1.UpdateOptions{})
	w2 := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, true)
	rawW2, _ := json.Marshal(w2)
	respW2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: rawW2}})
	if respW2.Allowed || respW2.Result == nil || respW2.Result.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on RayCluster resize, got allowed=%v result=%+v", respW2.Allowed, respW2.Result)
	}
	if !hasWarningEvent(t, kube, "ml", gang.ReasonConfigConflict) {
		t.Fatalf("expected %s warning event on RayCluster resize", gang.ReasonConfigConflict)
	}

	// Whole-gang 0-GPU CPU-Head decline rejects GPU worker too when CPU-only agent unavailable.
	rcCPUHead := makeCtrlRayCluster("ml", "cpu-head-ray", "rc-cpu", 1, false, true)
	wGPU := makeCtrlRayPod("ml", "cpu-head-ray", "rc-cpu", "worker", "workers", true, true)
	kube3 := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn3 := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rcCPUHead)
	c3 := newTestRayGangController(t, kube3, dyn3, true, true)
	rawG, _ := json.Marshal(wGPU)
	respG := c3.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: rawG}})
	mutG := applyGangTestJSONPatch(t, wGPU, respG.Patch)
	if mutG.Annotations[workload.AnnotationBypassed] != "true" {
		t.Fatalf("expected GPU worker declined alongside 0-GPU CPU head, anns=%v", mutG.Annotations)
	}
}

func TestRayRestorePatchHelpersSubmitterDetachedAndDesired(t *testing.T) {
	ctx := context.Background()
	rj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayJob,
		"metadata": map[string]interface{}{
			"name":        "demo-rj",
			"namespace":   "ml",
			"uid":         "rj-1",
			"labels":      map[string]interface{}{workload.LabelKueueQueueName: "lq-main"},
			"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]interface{}{
			"submissionMode": "K8sJobMode",
			"rayClusterSpec": makeCtrlRayCluster("ml", "demo-rj-c1", "rc-c1", 1, true, true).Object["spec"],
		},
	}}
	submitterJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo-rj",
			Namespace: "ml",
			UID:       "job-sub-1",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "demo-rj", UID: "rj-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "submitter", Image: "example.invalid/ray:1"}},
		}}},
	}
	kube := k8sfake.NewSimpleClientset(submitterJob)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rj)
	c := newTestRayGangController(t, kube, dyn, true, true)

	if !c.isOptedInKueueRayJobSubmitter(ctx, submitterJob) {
		t.Fatalf("expected opted-in Kueue RayJob K8sJobMode submitter recognized")
	}

	// amendRayPatch strips wait-gcs-ready on restore and appends previous head-svc aliases to VIP 0.
	gctx := &gangAdmissionContext{
		spec: &gang.Spec{RootKind: workload.KindRayJob, Namespace: "ml", Index: 1, DeferredResume: true},
		rec:  &gang.Record{PreviousHeadServiceNames: []string{"demo-rj-old-head-svc"}},
	}
	worker := makeCtrlRayPod("ml", "demo-rj-c2", "rc-c2", "worker", "workers", true, true)
	ops := []patchOp{
		{Op: "replace", Path: "/spec/initContainers", Value: worker.Spec.InitContainers},
		{Op: "replace", Path: "/spec/hostAliases", Value: []corev1.HostAlias{{IP: "198.18.0.1", Hostnames: []string{"demo-rj-c2-head-svc"}}}},
	}
	out := c.amendRayPatch(gctx, worker, "snap-1", ops)
	for _, op := range out {
		if op.Path == "/spec/initContainers" && len(op.Value.([]corev1.Container)) != 0 {
			t.Fatalf("expected wait-gcs-ready stripped on restore, got %+v", op.Value)
		}
		if op.Path == "/spec/hostAliases" {
			aliases := op.Value.([]corev1.HostAlias)
			joined := strings.Join(aliases[0].Hostnames, ",")
			if !strings.Contains(joined, "demo-rj-old-head-svc.ml.svc.cluster.local") {
				t.Fatalf("expected previous head svc alias retained, got %v", aliases[0].Hostnames)
			}
		}
	}
	if win := rayWarmRestoreProbeWindowSec(gctx); win < minRestoreStartupWindowSec {
		t.Fatalf("unexpected warm restore probe window %d", win)
	}

	// collectRayDesiredMigrations & isRayMigrationOwnerAlive.
	desired := map[string]desiredMigration{}
	if err := c.collectRayDesiredMigrations(ctx, desired, func(string, string, string, types.UID, []metav1.OwnerReference, map[string]string, map[string]string) kueueEvictionInfo {
		return kueueEvictionInfo{}
	}); err != nil {
		t.Fatalf("collectRayDesiredMigrations failed: %v", err)
	}
	if len(desired) != 2 {
		t.Fatalf("expected 2 desired RayJob slot migrations, got %d (%v)", len(desired), desired)
	}
	for _, dm := range desired {
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{
				"name":      dm.Name,
				"namespace": "ml",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "ray.io/v1", "kind": workload.KindRayJob, "name": "demo-rj", "uid": "rj-1",
				}},
			},
		}}
		alive, err := c.isRayMigrationOwnerAlive(ctx, workload.KindRayJob, "ml", "demo-rj", dm.Name, sm)
		if err != nil || !alive {
			t.Fatalf("expected migration %s alive, got alive=%v err=%v", dm.Name, alive, err)
		}
	}

	// resolveDetachedRayPodSpec recovers terminating RayJob Pod after ephemeral child RayCluster deletion.
	rec := &gang.Record{
		ID:            "rj-1",
		Namespace:     "ml",
		RootKind:      workload.KindRayJob,
		RootName:      "demo-rj",
		RootUID:       "rj-1",
		ChildRootName: "demo-rj-c1",
		ChildRootUID:  "rc-c1",
		Gen:           1,
		Size:          2,
		Members: map[int]*gang.MemberRecord{
			1: {Index: 1, PodUID: "pod-u1", PodName: "demo-rj-c1-workers-worker-h1g1", NodeName: "n1"},
		},
	}
	if _, _, err := c.mutateGangRecord(ctx, "rj-1", func(*gang.Record) (*gang.Record, bool, error) {
		return rec, true, nil
	}); err != nil {
		t.Fatalf("seed gang record: %v", err)
	}
	now := metav1.NewTime(time.Unix(1700000000, 0))
	termPod := makeCtrlRayPod("ml", "demo-rj-c1", "rc-c1", "worker", "workers", true, true)
	termPod.Name = "demo-rj-c1-workers-worker-h1g1"
	termPod.UID = "pod-u1"
	termPod.DeletionTimestamp = &now
	spec, gone, err := c.resolveDetachedRayPodSpec(ctx, termPod, "n1", "pod-u1", gang.ActionRef{ID: "rj-1", Index: 1, Gen: 1})
	if err != nil || gone || spec == nil || spec.RootKind != workload.KindRayJob || spec.Index != 1 {
		t.Fatalf("resolveDetachedRayPodSpec: spec=%+v gone=%v err=%v", spec, gone, err)
	}
}

func findTestEnvVar(envs []corev1.EnvVar, name string) (corev1.EnvVar, bool) {
	for _, e := range envs {
		if e.Name == name {
			return e, true
		}
	}
	return corev1.EnvVar{}, false
}

func collectTestEnvVars(envs []corev1.EnvVar, name string) []corev1.EnvVar {
	var out []corev1.EnvVar
	for _, e := range envs {
		if e.Name == name {
			out = append(out, *e.DeepCopy())
		}
	}
	return out
}

func callMutatePodsWebhook(t *testing.T, c *Controller, ns string, pod *corev1.Pod) *admissionv1.AdmissionResponse {
	t.Helper()
	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatalf("marshal pod: %v", err)
	}
	review := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
		Request: &admissionv1.AdmissionRequest{
			UID:       "req-ray-addr",
			Operation: admissionv1.Create,
			Namespace: ns,
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	}
	body, err := json.Marshal(review)
	if err != nil {
		t.Fatalf("marshal review: %v", err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/mutate", bytes.NewReader(body))
	c.handleMutatePods(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("handleMutatePods status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out admissionv1.AdmissionReview
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Response == nil {
		t.Fatalf("decode AdmissionReview: err=%v body=%s", err, rec.Body.String())
	}
	return out.Response
}

func TestRayAddressRewriteRollbackMetadataAndWebhookHandler(t *testing.T) {
	ctx := context.Background()

	// 1. Full admission webhook handler for 0-worker RayCluster head: rewrite, pass-2 idempotency, and fail-open rollback.
	solo := makeCtrlRayCluster("ml", "solo-addr", "rc-solo-addr", 0, true, false)
	_ = unstructured.SetNestedSlice(solo.Object, []interface{}{}, "spec", "workerGroupSpecs")
	origArg := "ulimit -n 65536; ray start --head --node-ip-address=$MY_POD_IP --block"
	origGenEnv := "ray start --head --node-ip-address=$MY_POD_IP --block"
	soloPod := makeCtrlRayPod("ml", "solo-addr", "rc-solo-addr", "head", workload.RayHeadGroupName, true, false)
	soloPod.Spec.Containers[0].Args = []string{origArg}
	soloPod.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: gang.RayGenStartCmdEnvName, Value: origGenEnv},
		{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
	}

	kubeSolo := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dynSolo := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), solo)
	cSolo := newTestRayGangController(t, kubeSolo, dynSolo, true, true)

	resp1 := callMutatePodsWebhook(t, cSolo, "ml", soloPod)
	if !resp1.Allowed || resp1.PatchType == nil || *resp1.PatchType != admissionv1.PatchTypeJSONPatch {
		t.Fatalf("expected allowed JSONPatch response, got %+v", resp1)
	}
	var ops []patchOp
	if err := json.Unmarshal(resp1.Patch, &ops); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	sawContainersPatch := false
	for _, op := range ops {
		if op.Path == "/spec/containers" {
			sawContainersPatch = true
		}
	}
	if !sawContainersPatch {
		t.Fatalf("expected /spec/containers op in emitted JSON patch: %s", string(resp1.Patch))
	}
	mut1 := applyGangTestJSONPatch(t, soloPod, resp1.Patch)
	if !strings.Contains(mut1.Spec.Containers[0].Args[0], "--node-ip-address=127.0.0.2") ||
		!strings.Contains(mut1.Spec.Containers[0].Args[0], "--dashboard-host=0.0.0.0") {
		t.Fatalf("unexpected 0-worker head args: %q", mut1.Spec.Containers[0].Args[0])
	}
	if ev, ok := findTestEnvVar(mut1.Spec.Containers[0].Env, gang.RayGenStartCmdEnvName); !ok || !strings.Contains(ev.Value, "--node-ip-address=127.0.0.2") {
		t.Fatalf("expected rewritten %s, got %+v ok=%v", gang.RayGenStartCmdEnvName, ev, ok)
	}
	if ev, ok := findTestEnvVar(mut1.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.2:6379" {
		t.Fatalf("expected %s=127.0.0.2:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}
	wantGhost := strconv.FormatUint((1<<30)+gang.RayGhostLimitHeadroomBytes, 10)
	if mut1.Annotations[gang.AnnGangGhostLimit] != wantGhost {
		t.Fatalf("expected 0-worker ghost limit %s, got %q", wantGhost, mut1.Annotations[gang.AnnGangGhostLimit])
	}
	var snap1 rayOrigCommandSnapshot
	if err := json.Unmarshal([]byte(mut1.Annotations[gang.AnnGangRayOrig]), &snap1); err != nil {
		t.Fatalf("unmarshal AnnGangRayOrig: %v", err)
	}
	wantSoloRewrites := []rayAddressRewriteSnapshot{{Index: 0, Orig: "127.0.0.1:6379", Rewritten: "127.0.0.2:6379"}}
	if !slices.Equal(snap1.RayAddressRewrites, wantSoloRewrites) || snap1.HadRayAddressEnv {
		t.Fatalf("expected snapshot rewrites %+v without legacy flag, got %+v", wantSoloRewrites, snap1)
	}

	// Pass-2 reinvocation stays rewritten and retains the original 127.0.0.1:6379 snapshot.
	resp2 := callMutatePodsWebhook(t, cSolo, "ml", mut1)
	if !resp2.Allowed {
		t.Fatalf("pass-2 failed: %+v", resp2)
	}
	mut2 := applyGangTestJSONPatch(t, mut1, resp2.Patch)
	if ev, ok := findTestEnvVar(mut2.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.2:6379" {
		t.Fatalf("pass-2 expected %s=127.0.0.2:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}
	var snap2 rayOrigCommandSnapshot
	if err := json.Unmarshal([]byte(mut2.Annotations[gang.AnnGangRayOrig]), &snap2); err != nil || !slices.Equal(snap2.RayAddressRewrites, wantSoloRewrites) {
		t.Fatalf("pass-2 snapshot lost original RAY_ADDRESS: snap=%+v err=%v", snap2, err)
	}

	// Pass-2 fail-open bypass restores original Args, KUBERAY_GEN_RAY_START_CMD, and RAY_ADDRESS.
	bypassIn := mut2.DeepCopy()
	bypassIn.Annotations["ray.io/ft-enabled"] = "true"
	respBypass := callMutatePodsWebhook(t, cSolo, "ml", bypassIn)
	if !respBypass.Allowed {
		t.Fatalf("expected fail-open bypass allowed, got %+v", respBypass)
	}
	mutBypass := applyGangTestJSONPatch(t, bypassIn, respBypass.Patch)
	if mutBypass.Annotations[workload.AnnotationBypassed] != "true" || mutBypass.Annotations[gang.AnnGangRayOrig] != "" {
		t.Fatalf("expected bypassed pod without AnnGangRayOrig, anns=%v", mutBypass.Annotations)
	}
	if mutBypass.Spec.Containers[0].Args[0] != origArg {
		t.Fatalf("expected restored args %q, got %q", origArg, mutBypass.Spec.Containers[0].Args[0])
	}
	if ev, ok := findTestEnvVar(mutBypass.Spec.Containers[0].Env, gang.RayGenStartCmdEnvName); !ok || ev.Value != origGenEnv {
		t.Fatalf("expected restored %s=%q, got %+v ok=%v", gang.RayGenStartCmdEnvName, origGenEnv, ev, ok)
	}
	if ev, ok := findTestEnvVar(mutBypass.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.1:6379" {
		t.Fatalf("expected restored %s=127.0.0.1:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}

	// restoreRayPass1Command also re-adds RAY_ADDRESS if removed after pass 1.
	removedPod := mut1.DeepCopy()
	removedPod.Spec.Containers[0].Env = nil
	restoreRayPass1Command(removedPod, captureRayPass1State(mut1))
	if ev, ok := findTestEnvVar(removedPod.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.1:6379" {
		t.Fatalf("expected missing %s restored, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}

	// 2. Multi-node head rewrites RAY_ADDRESS to head VIP (and clamps 4 GiB - 32 MiB with event);
	// worker Pods keep RAY_ADDRESS untouched.
	nearCap := uint64(4<<30) - uint64(32<<20)
	rc := makeCtrlRayCluster("ml", "mn-addr", "rc-mn-addr", 2, true, true)
	_ = unstructured.SetNestedField(rc.Object, strconv.FormatUint(nearCap, 10), "spec", "headGroupSpec", "rayStartParams", "object-store-memory")
	kubeMN := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dynMN := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	cMN := newTestRayGangController(t, kubeMN, dynMN, true, true)

	head := makeCtrlRayPod("ml", "mn-addr", "rc-mn-addr", "head", workload.RayHeadGroupName, true, true)
	head.Spec.Containers[0].Env = append(head.Spec.Containers[0].Env, corev1.EnvVar{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"})
	respHead := callMutatePodsWebhook(t, cMN, "ml", head)
	if !respHead.Allowed {
		t.Fatalf("multi-node head admission failed: %+v", respHead)
	}
	mutHead := applyGangTestJSONPatch(t, head, respHead.Patch)
	if ev, ok := findTestEnvVar(mutHead.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "198.18.0.1:6379" {
		t.Fatalf("expected multi-node head %s=198.18.0.1:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}
	if mutHead.Annotations[gang.AnnGangGhostLimit] != strconv.FormatUint(math.MaxUint32, 10) {
		t.Fatalf("expected near-cap ghost limit clamped to MaxUint32, got %q", mutHead.Annotations[gang.AnnGangGhostLimit])
	}
	evs, _ := kubeMN.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawCap := false
	for _, e := range evs.Items {
		if e.Reason == gang.ReasonRayGhostLimitCapped {
			sawCap = true
		}
	}
	if !sawCap {
		t.Fatalf("expected %s event for 4 GiB - 32 MiB object-store-memory, got %+v", gang.ReasonRayGhostLimitCapped, evs.Items)
	}
	respHead2 := callMutatePodsWebhook(t, cMN, "ml", mutHead)
	if !respHead2.Allowed {
		t.Fatalf("multi-node head pass-2 failed: %+v", respHead2)
	}
	mutHead2 := applyGangTestJSONPatch(t, mutHead, respHead2.Patch)
	if ev, ok := findTestEnvVar(mutHead2.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "198.18.0.1:6379" {
		t.Fatalf("expected multi-node head pass-2 %s=198.18.0.1:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}
	var headSnap2 rayOrigCommandSnapshot
	wantHeadRewrites := []rayAddressRewriteSnapshot{{Index: 0, Orig: "127.0.0.1:6379", Rewritten: "198.18.0.1:6379"}}
	if err := json.Unmarshal([]byte(mutHead2.Annotations[gang.AnnGangRayOrig]), &headSnap2); err != nil || !slices.Equal(headSnap2.RayAddressRewrites, wantHeadRewrites) {
		t.Fatalf("multi-node head pass-2 snapshot mismatch: snap=%+v err=%v", headSnap2, err)
	}
	headBypassIn := mutHead2.DeepCopy()
	headBypassIn.Annotations["ray.io/ft-enabled"] = "true"
	respHeadBypass := callMutatePodsWebhook(t, cMN, "ml", headBypassIn)
	if !respHeadBypass.Allowed {
		t.Fatalf("expected multi-node head fail-open bypass allowed, got %+v", respHeadBypass)
	}
	mutHeadBypass := applyGangTestJSONPatch(t, headBypassIn, respHeadBypass.Patch)
	if mutHeadBypass.Annotations[workload.AnnotationBypassed] != "true" || mutHeadBypass.Annotations[gang.AnnGangRayOrig] != "" {
		t.Fatalf("expected bypassed multi-node head without AnnGangRayOrig, anns=%v", mutHeadBypass.Annotations)
	}
	if ev, ok := findTestEnvVar(mutHeadBypass.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != "127.0.0.1:6379" {
		t.Fatalf("expected multi-node head rollback to restore %s=127.0.0.1:6379, got %+v ok=%v", gang.RayAddressEnvName, ev, ok)
	}

	for _, workerAddr := range []string{"mn-addr-head-svc.ml.svc.cluster.local:6379", "127.0.0.1:6379"} {
		w := makeCtrlRayPod("ml", "mn-addr", "rc-mn-addr", "worker", "workers", true, true)
		w.Spec.Containers[0].Env = append(w.Spec.Containers[0].Env, corev1.EnvVar{Name: gang.RayAddressEnvName, Value: workerAddr})
		respW := callMutatePodsWebhook(t, cMN, "ml", w)
		if !respW.Allowed {
			t.Fatalf("worker admission failed for %q: %+v", workerAddr, respW)
		}
		mutW := applyGangTestJSONPatch(t, w, respW.Patch)
		if ev, ok := findTestEnvVar(mutW.Spec.Containers[0].Env, gang.RayAddressEnvName); !ok || ev.Value != workerAddr {
			t.Fatalf("expected worker %s untouched (%q), got %+v ok=%v", gang.RayAddressEnvName, workerAddr, ev, ok)
		}
		var wSnap rayOrigCommandSnapshot
		if err := json.Unmarshal([]byte(mutW.Annotations[gang.AnnGangRayOrig]), &wSnap); err != nil || wSnap.HadRayAddressEnv || len(wSnap.RayAddressRewrites) != 0 {
			t.Fatalf("expected worker snapshot without RAY_ADDRESS rewrites, got snap=%+v err=%v", wSnap, err)
		}
	}

	// 3. Literal host/port variants, ValueFrom, and error atomicity.
	for _, tc := range []struct {
		in      string
		want    string
		wantHad bool
	}{
		{in: "127.0.0.1:6379", want: "127.0.0.2:6379", wantHad: true},
		{in: "localhost:10001", want: "127.0.0.2:10001", wantHad: true},
		{in: "LOCALHOST:6379", want: "127.0.0.2:6379", wantHad: true},
		{in: " 127.0.0.1:6379 ", want: "127.0.0.2:6379", wantHad: true},
		{in: " 127.0.0.2:6379 ", want: "127.0.0.2:6379", wantHad: true},
		{in: "[::1]:6379", want: "127.0.0.2:6379", wantHad: true},
		{in: "::1", want: "127.0.0.2", wantHad: true},
		{in: "[::1]", want: "127.0.0.2", wantHad: true},
		{in: "$(MY_POD_IP):6379", want: "127.0.0.2:6379", wantHad: true},
		{in: "$MY_POD_IP:6379", want: "127.0.0.2:6379", wantHad: true},
		{in: "${MY_POD_IP}:6379", want: "127.0.0.2:6379", wantHad: true},
		{in: "$(MY_POD_IP)", want: "127.0.0.2", wantHad: true},
		{in: "127.0.0.1:$(PORT)", want: "127.0.0.2:$(PORT)", wantHad: true},
		{in: "127.0.0.2:6379", want: "127.0.0.2:6379", wantHad: false},
		{in: "127.0.0.1", want: "127.0.0.2", wantHad: true},
		{in: "localhost", want: "127.0.0.2", wantHad: true},
		{in: "127.0.0.2", want: "127.0.0.2", wantHad: false},
		{in: "ray://127.0.0.1:10001", want: "ray://127.0.0.1:10001", wantHad: false},
		{in: "http://127.0.0.1:8265", want: "http://127.0.0.1:8265", wantHad: false},
		{in: "127.0.0.1:", want: "127.0.0.1:", wantHad: false},
		{in: "localhost://foo", want: "localhost://foo", wantHad: false},
		{in: "127.0.0.1:6379/path", want: "127.0.0.1:6379/path", wantHad: false},
		{in: "demo-head-svc:6379", want: "demo-head-svc:6379", wantHad: false},
		{in: "auto", want: "auto", wantHad: false},
		{in: "", want: "", wantHad: false},
	} {
		ctr := &corev1.Container{
			Args: []string{"ray start --head --block"},
			Env:  []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: tc.in}},
		}
		anns := map[string]string{}
		if err := applyRayStartLoopbackHeadRewrite(ctr, anns); err != nil {
			t.Fatalf("in=%q: unexpected error: %v", tc.in, err)
		}
		if ctr.Env[0].Value != tc.want {
			t.Fatalf("in=%q: got %q, want %q", tc.in, ctr.Env[0].Value, tc.want)
		}
		var snap rayOrigCommandSnapshot
		if err := json.Unmarshal([]byte(anns[gang.AnnGangRayOrig]), &snap); err != nil {
			t.Fatalf("in=%q: unmarshal snapshot: %v", tc.in, err)
		}
		var wantRewrites []rayAddressRewriteSnapshot
		if tc.wantHad {
			wantRewrites = []rayAddressRewriteSnapshot{{Index: 0, Orig: tc.in, Rewritten: tc.want}}
		}
		if snap.HadRayAddressEnv || !slices.Equal(snap.RayAddressRewrites, wantRewrites) {
			t.Fatalf("in=%q: unexpected snapshot %+v (want rewrites %+v)", tc.in, snap, wantRewrites)
		}
	}
	vfCtr := &corev1.Container{
		Args: []string{"ray start --head --block"},
		Env: []corev1.EnvVar{{
			Name:      gang.RayAddressEnvName,
			ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "addr"}},
		}},
	}
	vfAnns := map[string]string{}
	if err := applyRayStartLoopbackHeadRewrite(vfCtr, vfAnns); err != nil {
		t.Fatalf("valueFrom RAY_ADDRESS should be skipped without error, got %v", err)
	}
	var vfSnap rayOrigCommandSnapshot
	if err := json.Unmarshal([]byte(vfAnns[gang.AnnGangRayOrig]), &vfSnap); err != nil || vfSnap.HadRayAddressEnv || len(vfSnap.RayAddressRewrites) != 0 || vfCtr.Env[0].ValueFrom == nil || vfCtr.Env[0].Value != "" {
		t.Fatalf("valueFrom RAY_ADDRESS must stay untouched, env=%+v snap=%+v err=%v", vfCtr.Env[0], vfSnap, err)
	}
	badCtr := &corev1.Container{
		Args: []string{"ray start --head --block"},
		Env: []corev1.EnvVar{
			{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
			{Name: gang.RayGenStartCmdEnvName, Value: "ray start --head --node-ip-address=10.1.2.3"},
			{Name: gang.RayAddressEnvName, Value: "localhost:6380"},
		},
	}
	if err := applyRayStartLoopbackHeadRewrite(badCtr, map[string]string{}); err == nil {
		t.Fatal("expected error for conflicting KUBERAY_GEN_RAY_START_CMD")
	}
	if badCtr.Env[0].Value != "127.0.0.1:6379" || badCtr.Env[2].Value != "localhost:6380" {
		t.Fatalf("failed rewrite mutated RAY_ADDRESS entries: %+v", badCtr.Env)
	}

	// 4. validateProjectedGangPodMetadata includes RAY_ADDRESS snapshot bytes on head Pods.
	cidr := netip.MustParsePrefix(gang.DefaultVIPCIDR)
	metaSpec := &gang.Spec{
		ID: "ray-meta", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "rc",
		Size: 2, Index: 0, SlotGroup: workload.RayHeadGroupName, HeadServiceName: "rc-head-svc",
		Hostnames: func(i int) []string {
			if i != 0 {
				return nil
			}
			return []string{"rc-head-svc"}
		},
	}
	metaPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-head-0", Namespace: "ml", Annotations: map[string]string{}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:    "ray-head",
			Command: []string{"/bin/bash", "-lc"},
			Args:    []string{"ray start --head --block"},
		}}},
	}
	lo, hi := 0, gang.MaxPodMetadataBytes
	for lo+1 < hi {
		mid := (lo + hi) / 2
		metaPod.Annotations["user/pad"] = strings.Repeat("p", mid)
		if validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0) == nil {
			lo = mid
		} else {
			hi = mid
		}
	}
	metaPod.Annotations["user/pad"] = strings.Repeat("p", lo)
	metaPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}}
	if err := validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0); err == nil {
		t.Fatal("expected validateProjectedGangPodMetadata to reject RAY_ADDRESS snapshot overflow at exact limit")
	}
	baseOrig, _ := json.Marshal(rayOrigCommandSnapshot{
		Command: metaPod.Spec.Containers[0].Command,
		Args:    metaPod.Spec.Containers[0].Args,
	})
	rwCtr := metaPod.Spec.Containers[0].DeepCopy()
	rwAnns := map[string]string{}
	if err := applyRayStartVIPRewrite(rwCtr, rwAnns, "198.18.0.1", true); err != nil {
		t.Fatalf("applyRayStartVIPRewrite: %v", err)
	}
	delta := len(rwAnns[gang.AnnGangRayOrig]) - len(baseOrig)
	if delta <= 0 {
		t.Fatalf("expected positive AnnGangRayOrig delta for RAY_ADDRESS, got %d", delta)
	}
	metaPod.Annotations["user/pad"] = strings.Repeat("p", lo-delta+1)
	if err := validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0); err == nil {
		t.Fatal("expected projection to reject 1 byte over exact RAY_ADDRESS snapshot delta")
	}
	metaPod.Annotations["user/pad"] = strings.Repeat("p", lo-delta)
	if err := validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0); err != nil {
		t.Fatalf("expected projection to fit at exact RAY_ADDRESS snapshot delta, got %v", err)
	}
	metaPod.Annotations["user/pad"] = strings.Repeat("p", lo)
	metaPod.Spec.Containers[0].Env = []corev1.EnvVar{{
		Name:      gang.RayAddressEnvName,
		ValueFrom: &corev1.EnvVarSource{ConfigMapKeyRef: &corev1.ConfigMapKeySelector{Key: "addr"}},
	}}
	if err := validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0); err != nil {
		t.Fatalf("expected valueFrom RAY_ADDRESS not to inflate projected AnnGangRayOrig, got %v", err)
	}
	metaPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "198.18.0.1:6379"}}
	if err := validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0); err != nil {
		t.Fatalf("expected no-op target-IP RAY_ADDRESS not to inflate projected AnnGangRayOrig, got %v", err)
	}

	// Worker projection (unallocated Index -1 and allocated Index 1) must not inflate AnnGangRayOrig.
	for _, workerIdx := range []int{-1, 1} {
		wSpec := *metaSpec
		wSpec.Index = workerIdx
		wSpec.SlotGroup = "workers"
		wPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "rc-worker", Namespace: "ml", Annotations: map[string]string{}},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:    "ray-worker",
				Command: []string{"/bin/bash", "-lc"},
				Args:    []string{"ray start --address=rc-head-svc:6379 --block"},
			}}},
		}
		wLo, wHi := 0, gang.MaxPodMetadataBytes
		for wLo+1 < wHi {
			mid := (wLo + wHi) / 2
			wPod.Annotations["user/pad"] = strings.Repeat("p", mid)
			if validateProjectedGangPodMetadata(wPod, &wSpec, cidr, "", nil, 1, 0) == nil {
				wLo = mid
			} else {
				wHi = mid
			}
		}
		wPod.Annotations["user/pad"] = strings.Repeat("p", wLo)
		wPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}}
		if err := validateProjectedGangPodMetadata(wPod, &wSpec, cidr, "", nil, 1, 0); err != nil {
			t.Fatalf("worker Index=%d: expected RAY_ADDRESS not to inflate projected AnnGangRayOrig, got %v", workerIdx, err)
		}
	}
}

func TestRayAddressLateWebhookEditsDuplicatesAndLegacySnapshot(t *testing.T) {
	cmRefEnv := corev1.EnvVar{
		Name: gang.RayAddressEnvName,
		ValueFrom: &corev1.EnvVarSource{
			ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "ray-cfg"},
				Key:                  "addr",
			},
		},
	}
	newHeadCase := func(t *testing.T, multiNode bool, rayAddrs []corev1.EnvVar) (*Controller, *corev1.Pod, string) {
		t.Helper()
		name, uid, targetIP := "solo-late", "rc-solo-late", gang.RayZeroWorkerLoopbackIP
		rc := makeCtrlRayCluster("ml", name, uid, 0, true, false)
		_ = unstructured.SetNestedSlice(rc.Object, []interface{}{}, "spec", "workerGroupSpecs")
		if multiNode {
			name, uid, targetIP = "mn-late", "rc-mn-late", "198.18.0.1"
			rc = makeCtrlRayCluster("ml", name, uid, 1, true, true)
		}
		pod := makeCtrlRayPod("ml", name, uid, "head", workload.RayHeadGroupName, true, multiNode)
		for _, ev := range rayAddrs {
			pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, *ev.DeepCopy())
		}
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		return newTestRayGangController(t, kube, dyn, true, true), pod, targetIP
	}
	replaceRayAddrAt := func(t *testing.T, pod *corev1.Pod, occ int, repl corev1.EnvVar) {
		t.Helper()
		seen := 0
		for i := range pod.Spec.Containers[0].Env {
			if pod.Spec.Containers[0].Env[i].Name != gang.RayAddressEnvName {
				continue
			}
			if seen == occ {
				pod.Spec.Containers[0].Env[i] = *repl.DeepCopy()
				return
			}
			seen++
		}
		t.Fatalf("missing RAY_ADDRESS occurrence %d", occ)
	}

	// 1. Late webhook edits between pass 1 and pass 2 (0-worker and multi-node heads, normal and bypass).
	for _, multiNode := range []bool{false, true} {
		mode := "zero-worker"
		if multiNode {
			mode = "multi-node"
		}
		for _, edit := range []struct {
			name        string
			makeRepl    func(targetIP string) corev1.EnvVar
			wantPass2   func(targetIP string) corev1.EnvVar
			wantRewrite bool
		}{
			{
				name:      "valueFrom",
				makeRepl:  func(string) corev1.EnvVar { return cmRefEnv },
				wantPass2: func(string) corev1.EnvVar { return cmRefEnv },
			},
			{
				name: "external-literal",
				makeRepl: func(string) corev1.EnvVar {
					return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"}
				},
				wantPass2: func(string) corev1.EnvVar {
					return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"}
				},
			},
			{
				name:      "changed-target-port",
				makeRepl:  func(ip string) corev1.EnvVar { return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: ip + ":6380"} },
				wantPass2: func(ip string) corev1.EnvVar { return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: ip + ":6380"} },
			},
			{
				name: "changed-loopback-port",
				makeRepl: func(string) corev1.EnvVar {
					return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6380"}
				},
				wantPass2:   func(ip string) corev1.EnvVar { return corev1.EnvVar{Name: gang.RayAddressEnvName, Value: ip + ":6380"} },
				wantRewrite: true,
			},
		} {
			t.Run(mode+"/late-"+edit.name, func(t *testing.T) {
				c, pod, targetIP := newHeadCase(t, multiNode, []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}})
				resp1 := callMutatePodsWebhook(t, c, "ml", pod)
				if !resp1.Allowed {
					t.Fatalf("pass 1 failed: %+v", resp1)
				}
				mut1 := applyGangTestJSONPatch(t, pod, resp1.Patch)
				repl := edit.makeRepl(targetIP)

				// Normal pass-2 reinvocation preserves the late edit (rewriting only a newly supplied loopback).
				p2In := mut1.DeepCopy()
				replaceRayAddrAt(t, p2In, 0, repl)
				resp2 := callMutatePodsWebhook(t, c, "ml", p2In)
				if !resp2.Allowed {
					t.Fatalf("pass 2 failed: %+v", resp2)
				}
				mut2 := applyGangTestJSONPatch(t, p2In, resp2.Patch)
				if mut2.Annotations[workload.AnnotationBypassed] == "true" {
					t.Fatalf("expected normal pass-2 admission, got bypassed: %v", mut2.Annotations)
				}
				wantP2 := []corev1.EnvVar{edit.wantPass2(targetIP)}
				if got := collectTestEnvVars(mut2.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, wantP2) {
					t.Fatalf("pass 2 RAY_ADDRESS = %+v, want %+v", got, wantP2)
				}
				var snap2 rayOrigCommandSnapshot
				if err := json.Unmarshal([]byte(mut2.Annotations[gang.AnnGangRayOrig]), &snap2); err != nil {
					t.Fatalf("unmarshal pass-2 snapshot: %v", err)
				}
				var wantRW []rayAddressRewriteSnapshot
				if edit.wantRewrite {
					wantRW = []rayAddressRewriteSnapshot{{Index: 0, Orig: repl.Value, Rewritten: wantP2[0].Value}}
				}
				if !slices.Equal(snap2.RayAddressRewrites, wantRW) {
					t.Fatalf("pass 2 snapshot rewrites = %+v, want %+v", snap2.RayAddressRewrites, wantRW)
				}

				// Pass-2 fail-open bypass preserves the late edit untouched.
				bypassIn := mut1.DeepCopy()
				replaceRayAddrAt(t, bypassIn, 0, repl)
				bypassIn.Annotations["ray.io/ft-enabled"] = "true"
				respBypass := callMutatePodsWebhook(t, c, "ml", bypassIn)
				if !respBypass.Allowed {
					t.Fatalf("expected fail-open bypass allowed, got %+v", respBypass)
				}
				mutBypass := applyGangTestJSONPatch(t, bypassIn, respBypass.Patch)
				if mutBypass.Annotations[workload.AnnotationBypassed] != "true" || mutBypass.Annotations[gang.AnnGangRayOrig] != "" {
					t.Fatalf("expected bypassed pod without AnnGangRayOrig, anns=%v", mutBypass.Annotations)
				}
				if got := collectTestEnvVars(mutBypass.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, []corev1.EnvVar{repl}) {
					t.Fatalf("bypass RAY_ADDRESS = %+v, want %+v", got, []corev1.EnvVar{repl})
				}
			})
		}
	}

	// 2. Duplicate RAY_ADDRESS entries: full slice after pass 1, pass 2, fail-open rollback, and exact metadata projection.
	cidr := netip.MustParsePrefix(gang.DefaultVIPCIDR)
	metaSpec := &gang.Spec{
		ID: "ray-dup-meta", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "rc",
		Size: 2, Index: 0, SlotGroup: workload.RayHeadGroupName, HeadServiceName: "rc-head-svc",
		Hostnames: func(i int) []string {
			if i != 0 {
				return nil
			}
			return []string{"rc-head-svc"}
		},
	}
	metaPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-head-0", Namespace: "ml", Annotations: map[string]string{}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:    "ray-head",
			Command: []string{"/bin/bash", "-lc"},
			Args:    []string{"ray start --head --block"},
		}}},
	}
	metaLo, metaHi := 0, gang.MaxPodMetadataBytes
	for metaLo+1 < metaHi {
		mid := (metaLo + metaHi) / 2
		metaPod.Annotations["user/pad"] = strings.Repeat("p", mid)
		if validateProjectedGangPodMetadata(metaPod, metaSpec, cidr, "", nil, 1, 0) == nil {
			metaLo = mid
		} else {
			metaHi = mid
		}
	}
	baseOrig, _ := json.Marshal(rayOrigCommandSnapshot{
		Command: metaPod.Spec.Containers[0].Command,
		Args:    metaPod.Spec.Containers[0].Args,
	})

	dupCases := []struct {
		name    string
		makeIn  func(targetIP string) []corev1.EnvVar
		makeMut func(targetIP string) []corev1.EnvVar
	}{
		{
			name: "two-loopbacks",
			makeIn: func(string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
					{Name: gang.RayAddressEnvName, Value: "localhost:6380"},
				}
			},
			makeMut: func(ip string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
					{Name: gang.RayAddressEnvName, Value: ip + ":6380"},
				}
			},
		},
		{
			name: "external-then-loopback",
			makeIn: func(string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: "external:6379"},
					{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
				}
			},
			makeMut: func(ip string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: "external:6379"},
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
				}
			},
		},
		{
			name: "valueFrom-then-loopback",
			makeIn: func(string) []corev1.EnvVar {
				return []corev1.EnvVar{
					cmRefEnv,
					{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
				}
			},
			makeMut: func(ip string) []corev1.EnvVar {
				return []corev1.EnvVar{
					cmRefEnv,
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
				}
			},
		},
		{
			name: "noop-target-then-loopback",
			makeIn: func(ip string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
					{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
				}
			},
			makeMut: func(ip string) []corev1.EnvVar {
				return []corev1.EnvVar{
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
					{Name: gang.RayAddressEnvName, Value: ip + ":6379"},
				}
			},
		},
	}
	for _, tc := range dupCases {
		for _, multiNode := range []bool{false, true} {
			mode := "zero-worker"
			targetIP := gang.RayZeroWorkerLoopbackIP
			if multiNode {
				mode = "multi-node"
				targetIP = "198.18.0.1"
			}
			t.Run(mode+"/dup-"+tc.name, func(t *testing.T) {
				inAddrs := tc.makeIn(targetIP)
				wantMut := tc.makeMut(targetIP)
				c, pod, _ := newHeadCase(t, multiNode, inAddrs)
				resp1 := callMutatePodsWebhook(t, c, "ml", pod)
				if !resp1.Allowed {
					t.Fatalf("pass 1 failed: %+v", resp1)
				}
				mut1 := applyGangTestJSONPatch(t, pod, resp1.Patch)
				if got := collectTestEnvVars(mut1.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, wantMut) {
					t.Fatalf("pass 1 RAY_ADDRESS = %+v, want %+v", got, wantMut)
				}
				// Insert an unrelated env var before RAY_ADDRESS to confirm occurrence indexing ignores other vars.
				p2In := mut1.DeepCopy()
				p2In.Spec.Containers[0].Env = append([]corev1.EnvVar{{Name: "EXTRA_ENV", Value: "1"}}, p2In.Spec.Containers[0].Env...)
				resp2 := callMutatePodsWebhook(t, c, "ml", p2In)
				if !resp2.Allowed {
					t.Fatalf("pass 2 failed: %+v", resp2)
				}
				mut2 := applyGangTestJSONPatch(t, p2In, resp2.Patch)
				if got := collectTestEnvVars(mut2.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, wantMut) {
					t.Fatalf("pass 2 RAY_ADDRESS = %+v, want %+v", got, wantMut)
				}
				bypassIn := mut2.DeepCopy()
				bypassIn.Annotations["ray.io/ft-enabled"] = "true"
				respBypass := callMutatePodsWebhook(t, c, "ml", bypassIn)
				if !respBypass.Allowed {
					t.Fatalf("expected bypass allowed, got %+v", respBypass)
				}
				mutBypass := applyGangTestJSONPatch(t, bypassIn, respBypass.Patch)
				if mutBypass.Annotations[workload.AnnotationBypassed] != "true" || mutBypass.Annotations[gang.AnnGangRayOrig] != "" {
					t.Fatalf("expected bypassed pod without AnnGangRayOrig, anns=%v", mutBypass.Annotations)
				}
				if got := collectTestEnvVars(mutBypass.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, inAddrs) {
					t.Fatalf("bypass RAY_ADDRESS = %+v, want %+v", got, inAddrs)
				}
			})
		}

		// Verify projected metadata matches actual AnnGangRayOrig byte-for-byte.
		projPod := metaPod.DeepCopy()
		projPod.Spec.Containers[0].Env = tc.makeIn("198.18.0.1")
		rwCtr := projPod.Spec.Containers[0].DeepCopy()
		rwAnns := map[string]string{}
		if err := applyRayStartVIPRewrite(rwCtr, rwAnns, "198.18.0.1", true); err != nil {
			t.Fatalf("dup %s: applyRayStartVIPRewrite: %v", tc.name, err)
		}
		delta := len(rwAnns[gang.AnnGangRayOrig]) - len(baseOrig)
		if delta <= 0 {
			t.Fatalf("dup %s: expected positive AnnGangRayOrig delta, got %d", tc.name, delta)
		}
		projPod.Annotations["user/pad"] = strings.Repeat("p", metaLo-delta+1)
		if err := validateProjectedGangPodMetadata(projPod, metaSpec, cidr, "", nil, 1, 0); err == nil {
			t.Fatalf("dup %s: expected projection to reject 1 byte over exact delta %d", tc.name, delta)
		}
		projPod.Annotations["user/pad"] = strings.Repeat("p", metaLo-delta)
		if err := validateProjectedGangPodMetadata(projPod, metaSpec, cidr, "", nil, 1, 0); err != nil {
			t.Fatalf("dup %s: expected projection to fit at exact delta %d, got %v", tc.name, delta, err)
		}
	}

	// Same-port duplicates where a late webhook edits only occurrence 0 restore occurrence 1 to its own original.
	cSame, samePod, _ := newHeadCase(t, false, []corev1.EnvVar{
		{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
		{Name: gang.RayAddressEnvName, Value: "localhost:6379"},
	})
	respSame := callMutatePodsWebhook(t, cSame, "ml", samePod)
	if !respSame.Allowed {
		t.Fatalf("same-port pass 1 failed: %+v", respSame)
	}
	mutSame := applyGangTestJSONPatch(t, samePod, respSame.Patch)
	sameBypassIn := mutSame.DeepCopy()
	replaceRayAddrAt(t, sameBypassIn, 0, corev1.EnvVar{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"})
	sameBypassIn.Annotations["ray.io/ft-enabled"] = "true"
	respSameBypass := callMutatePodsWebhook(t, cSame, "ml", sameBypassIn)
	if !respSameBypass.Allowed {
		t.Fatalf("expected same-port bypass allowed, got %+v", respSameBypass)
	}
	mutSameBypass := applyGangTestJSONPatch(t, sameBypassIn, respSameBypass.Patch)
	if mutSameBypass.Annotations[workload.AnnotationBypassed] != "true" || mutSameBypass.Annotations[gang.AnnGangRayOrig] != "" {
		t.Fatalf("expected bypassed same-port pod without AnnGangRayOrig, anns=%v", mutSameBypass.Annotations)
	}
	wantSameBypass := []corev1.EnvVar{
		{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"},
		{Name: gang.RayAddressEnvName, Value: "localhost:6379"},
	}
	if got := collectTestEnvVars(mutSameBypass.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, wantSameBypass) {
		t.Fatalf("same-port partial late edit bypass = %+v, want %+v", got, wantSameBypass)
	}
	// Deleting all RAY_ADDRESS entries restores all rewritten occurrences in order.
	sameRemoved := mutSame.DeepCopy()
	sameRemoved.Spec.Containers[0].Env = nil
	restoreRayPass1Command(sameRemoved, captureRayPass1State(mutSame))
	wantSameRemoved := []corev1.EnvVar{
		{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"},
		{Name: gang.RayAddressEnvName, Value: "localhost:6379"},
	}
	if got := collectTestEnvVars(sameRemoved.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, wantSameRemoved) {
		t.Fatalf("deleted duplicate RAY_ADDRESS restore = %+v, want %+v", got, wantSameRemoved)
	}

	// No-op RAY_ADDRESS (already target IP) is not resurrected when deleted after pass 1.
	cNoop, noopPod, _ := newHeadCase(t, false, []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.2:6379"}})
	respNoop := callMutatePodsWebhook(t, cNoop, "ml", noopPod)
	if !respNoop.Allowed {
		t.Fatalf("no-op pass 1 failed: %+v", respNoop)
	}
	mutNoop := applyGangTestJSONPatch(t, noopPod, respNoop.Patch)
	noopRemoved := mutNoop.DeepCopy()
	noopRemoved.Spec.Containers[0].Env = nil
	restoreRayPass1Command(noopRemoved, captureRayPass1State(mutNoop))
	if got := collectTestEnvVars(noopRemoved.Spec.Containers[0].Env, gang.RayAddressEnvName); len(got) != 0 {
		t.Fatalf("expected deleted no-op RAY_ADDRESS not to be re-added, got %+v", got)
	}

	// 3. Legacy HadRayAddressEnv snapshot without RayAddressRewrites.
	legacyRaw, _ := json.Marshal(rayOrigCommandSnapshot{
		Args:             []string{"ray start --head --block"},
		HadRayAddressEnv: true,
		RayAddressEnv:    "127.0.0.1:6379",
	})
	for _, tc := range []struct {
		name string
		vip  string
		env  []corev1.EnvVar
		want []corev1.EnvVar
	}{
		{
			name: "zero-worker-revert",
			env:  []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.2:6379"}},
			want: []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}},
		},
		{
			name: "multi-node-revert",
			vip:  "198.18.0.1",
			env:  []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "198.18.0.1:6379"}},
			want: []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}},
		},
		{
			name: "preserve-late-valueFrom",
			env:  []corev1.EnvVar{cmRefEnv},
			want: []corev1.EnvVar{cmRefEnv},
		},
		{
			name: "preserve-late-literal",
			vip:  "198.18.0.1",
			env:  []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"}},
			want: []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "external-gcs.example:6379"}},
		},
		{
			name: "restore-missing",
			want: []corev1.EnvVar{{Name: gang.RayAddressEnvName, Value: "127.0.0.1:6379"}},
		},
	} {
		anns := map[string]string{gang.AnnGangRayOrig: string(legacyRaw)}
		if tc.vip != "" {
			anns[gang.AnnGangVIP] = tc.vip
		}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Annotations: anns},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Env: append([]corev1.EnvVar(nil), tc.env...)}}},
		}
		restoreRayPass1Command(p, captureRayPass1State(p))
		if got := collectTestEnvVars(p.Spec.Containers[0].Env, gang.RayAddressEnvName); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("legacy %s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}
