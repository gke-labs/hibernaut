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
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestDefaultInitImageVersionAligned(t *testing.T) {
	verBytes, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	ver := strings.TrimSpace(string(verBytes))
	if ver == "" {
		t.Fatal("VERSION file is empty")
	}
	wantExact := "gke-hibernaut:v" + ver
	wantDigestPrefix := wantExact + "@sha256:"
	if defaultHibernautInitImage != wantExact && !strings.HasPrefix(defaultHibernautInitImage, wantDigestPrefix) {
		t.Fatalf("expected defaultHibernautInitImage to equal %q or start with %q, got %q", wantExact, wantDigestPrefix, defaultHibernautInitImage)
	}
	if strings.Contains(defaultHibernautInitImage, "44214fb5729f") {
		t.Fatalf("expected defaultHibernautInitImage not to reference stale v0.1.0-rc.1 digest, got %q", defaultHibernautInitImage)
	}
}

func TestLazyOptionalCRDInformerDiscovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		pyTorchJobGVR: "PyTorchJobList",
	})

	var crdInstalled atomic.Bool
	dynClient.PrependReactor("list", "pytorchjobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !crdInstalled.Load() {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "kubeflow.org", Resource: "pytorchjobs"}, "")
		}
		return false, nil, nil
	})

	now := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		dynClient: dynClient,
		nowFn:     func() time.Time { return now },
		log:       logr.Discard(),
	}

	dynFac := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 5*time.Minute)
	var woke atomic.Bool
	ctrl.dynFactory = dynFac
	ctrl.optionalWakeHandler = cache.ResourceEventHandlerFuncs{
		AddFunc: func(_ interface{}) { woke.Store(true) },
	}
	ctrl.pendingOptionalGVRs = []schema.GroupVersionResource{pyTorchJobGVR}
	ctrl.lastOptionalCRDProbe = now

	// Before 60s interval elapses -> no-op.
	now = now.Add(30 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if len(ctrl.pendingOptionalGVRs) != 1 {
		t.Fatalf("expected pendingOptionalGVRs unchanged before 60s interval, got %d", len(ctrl.pendingOptionalGVRs))
	}

	// Simulate Kubeflow Training Operator CRD installation after controller startup.
	crdInstalled.Store(true)
	now = now.Add(35 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if len(ctrl.pendingOptionalGVRs) != 0 {
		t.Fatalf("expected newly installed PyTorchJob CRD removed from pendingOptionalGVRs, got %v", ctrl.pendingOptionalGVRs)
	}

	ptjObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       "PyTorchJob",
			"metadata":   map[string]interface{}{"name": "train-gpu", "namespace": "ml"},
		},
	}
	if _, err := dynClient.Resource(pyTorchJobGVR).Namespace("ml").Create(ctx, ptjObj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !woke.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !woke.Load() {
		t.Fatalf("expected dynamically started PyTorchJob informer to fire AddFunc event")
	}
}

func TestAutoCrossClusterStockoutAndOptionalLocalQueueHold(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	})

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "mk-train", "namespace": "default"},
			"status":     map[string]interface{}{"phase": "Migrating"},
		},
	}
	wl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata":   map[string]interface{}{"name": "wl-mk-train", "namespace": "default", "generation": int64(1)},
			"spec":       map[string]interface{}{"queueName": "gpu-spot-lq"},
		},
	}
	lq := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "gpu-spot-lq", "namespace": "default"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}
	for _, item := range []struct {
		gvr schema.GroupVersionResource
		obj *unstructured.Unstructured
	}{
		{hibernautGVR, sm},
		{kueueWorkloadV1Beta2GVR, wl},
		{kueueLocalQueueV1Beta2GVR, lq},
	} {
		if _, err := dynClient.Resource(item.gvr).Namespace("default").Create(ctx, item.obj, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	isCtrl := true
	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mk-train-0-abc",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "mk-train"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "mk-train",
				UID:                "uid-mk-job",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodScheduled,
				Status:             corev1.ConditionFalse,
				Reason:             corev1.PodReasonUnschedulable,
				LastTransitionTime: metav1.NewTime(now.Add(-11 * time.Minute)),
			}},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(pendingPod)

	curNow := now
	ctrl := &Controller{
		clientset:                        k8sClient,
		dynClient:                        dynClient,
		defaultCrossClusterStockoutEvict: 10 * time.Minute,
		multiKueueStockoutHoldEnabled:    true,
		multiKueueStockoutHoldDuration:   45 * time.Second,
		nowFn:                            func() time.Time { return curNow },
		log:                              logr.Discard(),
	}

	// Workload has NO explicit stockout-evict-after annotation, only MultiKueue origin + prebuilt-workload labels.
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "mk-train",
		LogicalKey:   "default/mk-train",
		WorkloadKind: workload.KindJob,
		WorkloadName: "mk-train",
		OwnerAPIVer:  "batch/v1",
		OwnerUID:     "uid-mk-job",
		Labels: map[string]string{
			workload.LabelKueueMultiKueueOrigin: "mk-manager-us",
			workload.LabelKueuePrebuiltWorkload: "wl-mk-train",
			workload.LabelKueueQueueName:        "gpu-spot-lq",
		},
		Annotations: map[string]string{},
	}

	// Explicit "0" opt-out disables stockout eviction.
	dmDisabled := dm
	dmDisabled.Annotations = map[string]string{workload.AnnotationStockoutEvict: "0"}
	if _, ok := ctrl.resolveEffectiveStockoutTimeout(dmDisabled); ok {
		t.Fatalf("expected stockout-evict-after=0 to disable automatic cross-cluster stockout timeout")
	}

	ctrl.checkStockoutFailover(ctx, sm.DeepCopy(), dm)

	updatedLQ, err := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "gpu-spot-lq", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stopPol, _, _ := unstructured.NestedString(updatedLQ.Object, "spec", "stopPolicy")
	if stopPol != "Hold" {
		t.Fatalf("expected LocalQueue stopPolicy=Hold during stockout hold window, got %q", stopPol)
	}

	// Advance clock past 45s hold TTL and verify automatic crash-safe release back to "None".
	curNow = curNow.Add(60 * time.Second)
	ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
	releasedLQ, err := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "gpu-spot-lq", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	afterPol, _, _ := unstructured.NestedString(releasedLQ.Object, "spec", "stopPolicy")
	if afterPol != "None" {
		t.Fatalf("expected LocalQueue stopPolicy restored to None after TTL expiry, got %q", afterPol)
	}
}

func TestWebhookHostNamespaceContainerZeroAndRestoreProbeExtension(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newCrossNamespaceDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "train-job", Namespace: "default", UID: "uid-job-1"},
	})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)

	ctrl := &Controller{
		clientset:         k8sClient,
		dynClient:         dynClient,
		webhookClientset:  k8sClient,
		webhookDynClient:  dynClient,
		rateLimitedWarned: make(map[string]time.Time),
		log:               logr.Discard(),
	}

	// 1. HostNetwork pod -> bypassed cleanly with HostNamespaceUnsupported Warning event.
	isCtrl := true
	hostNetPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hostnet-pod-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-job-1", Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			HostNetwork: true,
			Containers:  []corev1.Container{{Name: "trainer", Image: "img:v1"}},
		},
	}
	rawHostPod, _ := json.Marshal(hostNetPod)
	respHost := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawHostPod},
	})
	if !respHost.Allowed || !strings.Contains(string(respHost.Patch), "bypassed") {
		t.Fatalf("expected HostNetwork pod admitted with bypass patch, got allowed=%v patch=%s", respHost.Allowed, string(respHost.Patch))
	}
	evList, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	hasHostEv := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonHostNamespaceUnsupported {
			hasHostEv = true
		}
	}
	if !hasHostEv {
		t.Fatalf("expected %s event for HostNetwork pod", events.ReasonHostNamespaceUnsupported)
	}

	// 2. Multi-container pod with 0 GPU on containers[0] + secondary destructive scontrol PreStop
	//    + pending warm restore with short HTTP livenessProbe -> warns ContainerZeroNoGPU,
	//    strips secondary scontrol state=DOWN PreStop, and synthesizes >=900s StartupProbe!
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "train-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"name":       "train-job",
					"uid":        "uid-job-1",
					"controller": true,
				}},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "train-job",
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "a1b2-snap-live",
				"snapshotBucket": "test-bkt",
			},
		},
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	multiPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job-xyz",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "train-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-job-1", Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "sidecar-first",
					Image: "sidecar:v1",
					LivenessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{Path: "/livez", Port: intstr.FromInt32(6818)},
						},
						PeriodSeconds:    30,
						FailureThreshold: 3,
					},
				},
				{
					Name:  "gpu-trainer",
					Image: "pytorch:v1",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
					},
					Lifecycle: &corev1.Lifecycle{
						PreStop: &corev1.LifecycleHandler{
							Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", "echo secondary-flush"}},
						},
					},
				},
			},
		},
	}
	rawMulti, _ := json.Marshal(multiPod)
	respMulti := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawMulti},
	})
	if !respMulti.Allowed {
		t.Fatalf("expected multi-container pod allowed, got %v", respMulti.Result)
	}
	joinedWarnings := strings.Join(respMulti.Warnings, "\n")
	if !strings.Contains(joinedWarnings, "containers[0] (\"sidecar-first\") requests 0 nvidia.com/gpu") {
		t.Fatalf("expected ContainerZeroNoGPU warning, got warnings: %v", respMulti.Warnings)
	}
	patchStr := string(respMulti.Patch)
	if !strings.Contains(patchStr, "secondary-flush") {
		t.Fatalf("expected secondary container preStop preserved without silent stripping, got:\n%s", patchStr)
	}
	if !strings.Contains(patchStr, `"startupProbe"`) || !strings.Contains(patchStr, `"failureThreshold":30`) {
		t.Fatalf("expected synthesized startupProbe with failureThreshold=30 (30*30s=900s) in restore patch, got:\n%s", patchStr)
	}
}

func TestSlurmAndPrivilegedFailOpenBypasses(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	})
	liveNativeJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "native-gpu",
			Namespace: "default",
			UID:       "uid-native-1",
		},
	}
	livePrivJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "priv-gpu-job",
			Namespace: "default",
			UID:       "uid-priv-1",
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(liveNativeJob, livePrivJob)

	ctrl := &Controller{
		clientset:                 k8sClient,
		dynClient:                 dynClient,
		webhookClientset:          k8sClient,
		webhookDynClient:          dynClient,
		cuInterposeCarriersForAll: true,
		rateLimitedWarned:         make(map[string]time.Time),
		log:                       logr.Discard(),
	}

	isCtrl := true
	// 1. Non-Slurm, non-privileged GPU Job pod -> mutated normally without /etc/ld.so.preload.
	nativeGPUPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "native-gpu-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "native-gpu"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "native-gpu", UID: "uid-native-1", Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch:v1",
				Command: []string{"python3", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		},
	}
	rawNative, _ := json.Marshal(nativeGPUPod)
	respNative := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawNative},
	})
	if !respNative.Allowed {
		t.Fatalf("expected native GPU pod allowed, got %v", respNative.Result)
	}
	nativePatch := string(respNative.Patch)
	if !strings.Contains(nativePatch, `"hibernaut-cuinterpose-init"`) {
		t.Fatalf("expected native GPU pod to receive hibernaut-cuinterpose-init, got:\n%s", nativePatch)
	}
	if strings.Contains(nativePatch, "/etc/ld.so.preload") || strings.Contains(nativePatch, "slurm-task-prolog.sh") || strings.Contains(nativePatch, "allocated-gpu-minors") {
		t.Fatalf("expected native GPU pod NOT to receive Slurm or privileged GPU staging, got:\n%s", nativePatch)
	}

	// 2. Slurm pod (DryRun=true vs DryRun=false):
	slurmPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-spot-0",
			Namespace: "slurm",
			Labels: map[string]string{
				labelEnabled:                     "true",
				"nodeset.slinky.slurm.net/name":  "gpu-spot",
				workload.LabelStatefulSetPodName: "gpu-spot-0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "slinky.slurm.net/v1beta1", Kind: "NodeSet", Name: "gpu-spot", UID: "uid-ns-1", Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "slurmd",
				Image: "slurmd:26.05",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		},
	}
	rawSlurm, _ := json.Marshal(slurmPod)
	slurmMetricBefore := webhookBypassedCount("slurm_unsupported")

	respSlurmDry := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "slurm",
		Operation: admissionv1.Create,
		DryRun:    ptr.To(true),
		Object:    runtime.RawExtension{Raw: rawSlurm},
	})
	if !respSlurmDry.Allowed || len(respSlurmDry.Patch) != 0 {
		t.Fatalf("expected Slurm DryRun=true to allow with empty Patch, got allowed=%v patch=%s", respSlurmDry.Allowed, string(respSlurmDry.Patch))
	}
	if len(respSlurmDry.Warnings) != 1 || !strings.Contains(respSlurmDry.Warnings[0], "Slurm / Slinky / K8s Bridge pods (") {
		t.Fatalf("unexpected Slurm DryRun warnings: %v", respSlurmDry.Warnings)
	}

	respSlurm := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "slurm",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawSlurm},
	})
	if !respSlurm.Allowed || !strings.Contains(string(respSlurm.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected Slurm pod fail-open bypass patch, got allowed=%v patch=%s", respSlurm.Allowed, string(respSlurm.Patch))
	}
	if len(respSlurm.Warnings) != 1 || !strings.Contains(respSlurm.Warnings[0], "not supported in GKE Hibernaut; pod admitted unmutated") {
		t.Fatalf("unexpected Slurm admission warnings: %v", respSlurm.Warnings)
	}
	if got := webhookBypassedCount("slurm_unsupported"); got != slurmMetricBefore+1 {
		t.Fatalf("webhookBypassedCount(\"slurm_unsupported\") = %d, want %d", got, slurmMetricBefore+1)
	}
	slurmEvents, _ := k8sClient.CoreV1().Events("slurm").List(ctx, metav1.ListOptions{})
	sawPodSlurmEv, sawOwnerSlurmEv := false, false
	for _, ev := range slurmEvents.Items {
		if ev.Reason == events.ReasonSlurmUnsupported {
			if ev.InvolvedObject.Kind == "Pod" && ev.InvolvedObject.Name == "gpu-spot-0" {
				sawPodSlurmEv = true
			}
			if ev.InvolvedObject.Kind == "NodeSet" && ev.InvolvedObject.Name == "gpu-spot" {
				sawOwnerSlurmEv = true
			}
		}
	}
	if !sawPodSlurmEv || !sawOwnerSlurmEv {
		t.Fatalf("expected SlurmUnsupported Warning Events on both Pod and owner, got pod=%v owner=%v events=%+v", sawPodSlurmEv, sawOwnerSlurmEv, slurmEvents.Items)
	}
	if smList, _ := dynClient.Resource(hibernautGVR).Namespace("slurm").List(ctx, metav1.ListOptions{}); len(smList.Items) != 0 {
		t.Fatalf("expected zero Hibernaut CRs created for bypassed Slurm pod, got %d", len(smList.Items))
	}

	// 3. Non-Slurm privileged container pod (DryRun=true vs DryRun=false):
	privTrue := true
	privPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "priv-gpu-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "priv-gpu-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "priv-gpu-job", UID: "uid-priv-1", Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:            "priv-trainer",
				Image:           "pytorch:v1",
				SecurityContext: &corev1.SecurityContext{Privileged: &privTrue},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		},
	}
	rawPriv, _ := json.Marshal(privPod)
	privMetricBefore := webhookBypassedCount("privileged_unsupported")

	respPrivDry := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		DryRun:    ptr.To(true),
		Object:    runtime.RawExtension{Raw: rawPriv},
	})
	if !respPrivDry.Allowed || len(respPrivDry.Patch) != 0 {
		t.Fatalf("expected Privileged DryRun=true to allow with empty Patch, got allowed=%v patch=%s", respPrivDry.Allowed, string(respPrivDry.Patch))
	}
	if len(respPrivDry.Warnings) != 1 || !strings.Contains(respPrivDry.Warnings[0], `Privileged container "priv-trainer" (securityContext.privileged=true) is not supported in GKE Hibernaut; pod admitted unmutated`) {
		t.Fatalf("unexpected Privileged DryRun warnings: %v", respPrivDry.Warnings)
	}

	respPriv := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPriv},
	})
	if !respPriv.Allowed || !strings.Contains(string(respPriv.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected Privileged pod fail-open bypass patch, got allowed=%v patch=%s", respPriv.Allowed, string(respPriv.Patch))
	}
	if got := webhookBypassedCount("privileged_unsupported"); got != privMetricBefore+1 {
		t.Fatalf("webhookBypassedCount(\"privileged_unsupported\") = %d, want %d", got, privMetricBefore+1)
	}
	defEvents, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawPodPrivEv, sawOwnerPrivEv := false, false
	for _, ev := range defEvents.Items {
		if ev.Reason == events.ReasonPrivilegedUnsupported {
			if ev.InvolvedObject.Kind == "Pod" && ev.InvolvedObject.Name == "priv-gpu-job-0" {
				sawPodPrivEv = true
			}
			if ev.InvolvedObject.Kind == "Job" && ev.InvolvedObject.Name == "priv-gpu-job" {
				sawOwnerPrivEv = true
			}
		}
	}
	if !sawPodPrivEv || !sawOwnerPrivEv {
		t.Fatalf("expected PrivilegedUnsupported Warning Events on both Pod and Job owner, got pod=%v owner=%v events=%+v", sawPodPrivEv, sawOwnerPrivEv, defEvents.Items)
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "priv-gpu-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no Hibernaut CR created for privileged pod, err=%v", err)
	}
}

func TestStockoutScopeTrueAutoAndNonKueueSafety(t *testing.T) {
	ctx := context.Background()

	// 1. Single-cluster K8s Bridge JobSets carry kueue.x-k8s.io/prebuilt-workload-name
	//    without MultiKueue; isCrossClusterOrMultiKueueMigration must return false!
	singleClusterBridge := desiredMigration{
		Namespace:    "slurm",
		Name:         "bridge-42-w-0",
		WorkloadKind: workload.KindJobSet,
		WorkloadName: "bridge-42",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "slurm-job-42",
			workload.LabelKueueQueueName:        "slurm-lq",
		},
	}
	if isCrossClusterOrMultiKueueMigration(singleClusterBridge) {
		t.Fatal("expected single-cluster K8s Bridge JobSet with prebuilt-workload-name alone NOT to be treated as cross-cluster/MultiKueue")
	}

	ctrl := &Controller{
		defaultCrossClusterStockoutEvict: 8 * time.Minute,
		log:                              logr.Discard(),
	}
	if _, ok := ctrl.resolveEffectiveStockoutTimeout(singleClusterBridge); ok {
		t.Fatal("expected prebuilt-workload-name alone NOT to enable automatic stockout eviction")
	}

	// Verify matchesKueueWorkload STILL resolves Kueue Workload CR via prebuilt-workload-name!
	wl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "slurm-job-42",
				"namespace": "slurm",
			},
		},
	}
	if !matchesKueueWorkload(wl, singleClusterBridge) {
		t.Fatal("expected matchesKueueWorkload to resolve Kueue Workload CR via prebuilt-workload-name")
	}

	// 2. resolveEffectiveStockoutTimeout handles "true" and "auto" cleanly.
	withTrue := singleClusterBridge
	withTrue.Annotations = map[string]string{workload.AnnotationStockoutEvict: "TrUe"}
	if dur, ok := ctrl.resolveEffectiveStockoutTimeout(withTrue); !ok || dur != 8*time.Minute {
		t.Fatalf("expected stockout-evict-after=true to return configured 8m default, got (%v, %v)", dur, ok)
	}
	withAuto := singleClusterBridge
	withAuto.Annotations = map[string]string{workload.AnnotationStockoutEvict: "AUTO"}
	if dur, ok := ctrl.resolveEffectiveStockoutTimeout(withAuto); !ok || dur != 8*time.Minute {
		t.Fatalf("expected stockout-evict-after=auto to return configured 8m default, got (%v, %v)", dur, ok)
	}

	// When defaultCrossClusterStockoutEvictDisable is set ("0" cluster default),
	// "auto" respects the disabled cluster default, while explicit "true" on a workload
	// annotation still enables defaultCrossClusterStockoutEvictAfter (10m)!
	ctrlDisabled := &Controller{
		defaultCrossClusterStockoutEvictDisable: true,
		log:                                     logr.Discard(),
	}
	if _, ok := ctrlDisabled.resolveEffectiveStockoutTimeout(withAuto); ok {
		t.Fatal("expected stockout-evict-after=auto to return false when defaultCrossClusterStockoutEvictDisable=true")
	}
	if dur, ok := ctrlDisabled.resolveEffectiveStockoutTimeout(withTrue); !ok || dur != defaultCrossClusterStockoutEvictAfter {
		t.Fatalf("expected explicit stockout-evict-after=true to return 10m even when cluster auto default is disabled, got (%v, %v)", dur, ok)
	}

	// 3. Plain non-Kueue Job annotated with stockout-evict-after must NOT be wedged via raw spec.suspend=true!
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)
	plainJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plain-gpu-job",
			Namespace: "default",
			UID:       "uid-plain-job",
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(false),
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "plain-gpu-job",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "a1b2-snap-plain",
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	k8sClient := k8sfake.NewSimpleClientset(plainJob)
	ctrlNonKueue := &Controller{
		clientset: k8sClient,
		dynClient: dynClient,
		log:       logr.Discard(),
	}
	dmPlain := desiredMigration{
		Namespace:    "default",
		Name:         "plain-gpu-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "plain-gpu-job",
		OwnerAPIVer:  "batch/v1",
		OwnerUID:     "uid-plain-job",
		Annotations:  map[string]string{workload.AnnotationStockoutEvict: "true"},
	}
	ctrlNonKueue.evictWorkloadOnStockout(ctx, sm.DeepCopy(), dmPlain, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "plain-gpu-job-0", Namespace: "default"},
	}, 12*time.Minute)

	gotJob, err := k8sClient.BatchV1().Jobs("default").Get(ctx, "plain-gpu-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gotJob.Spec.Suspend != nil && *gotJob.Spec.Suspend {
		t.Fatal("expected non-Kueue Job spec.suspend to remain false so workload is never permanently wedged")
	}
	gotSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "plain-gpu-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	if gotPhase == "Suspended" {
		t.Fatalf("expected non-Kueue Hibernaut phase NOT to enter wedged Suspended state, got %q", gotPhase)
	}
}

func TestLocalQueueHoldBeforeWorkloadEvictAndRollback(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)
	now := time.Date(2026, 4, 17, 15, 0, 0, 0, time.UTC)

	makeObjects := func() (*unstructured.Unstructured, *unstructured.Unstructured) {
		wl := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "wl-order",
					"namespace": "default",
					"labels": map[string]interface{}{
						workload.LabelKueueMultiKueueOrigin: "mk-manager-us",
					},
				},
				"spec": map[string]interface{}{
					"queueName": "gpu-lq",
				},
			},
		}
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata": map[string]interface{}{
					"name":      "gpu-lq",
					"namespace": "default",
				},
				"spec": map[string]interface{}{
					"stopPolicy": "None",
				},
			},
		}
		return wl, lq
	}

	// Case 1: Verify LocalQueue Hold update lands BEFORE Workload Evicted=True UpdateStatus.
	wl1, lq1 := makeObjects()
	dyn1 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl1, lq1)
	var orderMu sync.Mutex
	var mutationOrder []string
	dyn1.PrependReactor("update", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua, ok := action.(k8stesting.UpdateAction)
		if ok {
			res := ua.GetResource().Resource
			if sub := ua.GetSubresource(); sub != "" {
				res += "/" + sub
			}
			orderMu.Lock()
			mutationOrder = append(mutationOrder, res)
			orderMu.Unlock()
		}
		return false, nil, nil
	})
	ctrl1 := &Controller{
		dynClient:                      dyn1,
		multiKueueStockoutHoldEnabled:  true,
		multiKueueStockoutHoldDuration: 45 * time.Second,
		nowFn:                          func() time.Time { return now },
		log:                            logr.Discard(),
	}
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "mk-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "mk-job",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "wl-order",
			workload.LabelKueueQueueName:        "gpu-lq",
		},
	}
	if !ctrl1.evictKueueWorkloadForMigration(ctx, dm, "stockout") {
		t.Fatal("expected evictKueueWorkloadForMigration to succeed")
	}
	orderMu.Lock()
	gotOrder := append([]string(nil), mutationOrder...)
	orderMu.Unlock()
	if len(gotOrder) < 2 || gotOrder[0] != "localqueues" || gotOrder[1] != "workloads/status" {
		t.Fatalf("expected LocalQueue hold update BEFORE Workload status eviction, got order %v", gotOrder)
	}

	// Case 2: If Workload UpdateStatus fails, LocalQueue hold is immediately rolled back!
	wl2, lq2 := makeObjects()
	dyn2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl2, lq2)
	dyn2.PrependReactor("update", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "workloads"}, "wl-order", fmt.Errorf("conflict"))
		}
		return false, nil, nil
	})
	ctrl2 := &Controller{
		dynClient:                      dyn2,
		multiKueueStockoutHoldEnabled:  true,
		multiKueueStockoutHoldDuration: 45 * time.Second,
		nowFn:                          func() time.Time { return now },
		log:                            logr.Discard(),
	}
	if ctrl2.evictKueueWorkloadForMigration(ctx, dm, "stockout") {
		t.Fatal("expected evictKueueWorkloadForMigration to return false when UpdateStatus fails")
	}
	revertedLQ, err := dyn2.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "gpu-lq", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stopPol, _, _ := unstructured.NestedString(revertedLQ.Object, "spec", "stopPolicy")
	if stopPol != "None" {
		t.Fatalf("expected LocalQueue stopPolicy rolled back to None on UpdateStatus failure, got %q", stopPol)
	}
	if holdUntil := revertedLQ.GetAnnotations()[annStockoutHoldUntil]; holdUntil != "" {
		t.Fatalf("expected stockout-hold-until annotation removed on rollback, got %q", holdUntil)
	}

	newRollbackCase := func(initAnns map[string]string, mutate func(dyn *dynamicfake.FakeDynamicClient, held *unstructured.Unstructured)) (*dynamicfake.FakeDynamicClient, *atomic.Int32) {
		t.Helper()
		wl, lq := makeObjects()
		lq.SetUID("uid-lq-1")
		lq.SetResourceVersion("10")
		if len(initAnns) > 0 {
			lq.SetAnnotations(initAnns)
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl, lq)
		var lqUpdates atomic.Int32
		dyn.PrependReactor("update", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			lqUpdates.Add(1)
			return false, nil, nil
		})
		dyn.PrependReactor("update", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				if mutate != nil {
					raw, gErr := dyn.Tracker().Get(kueueLocalQueueV1Beta2GVR, "default", "gpu-lq")
					if gErr != nil {
						t.Fatalf("tracker get gpu-lq: %v", gErr)
					}
					mutate(dyn, raw.(*unstructured.Unstructured).DeepCopy())
				}
				return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "workloads"}, "wl-order", fmt.Errorf("conflict"))
			}
			return false, nil, nil
		})
		return dyn, &lqUpdates
	}
	runRollback := func(dyn *dynamicfake.FakeDynamicClient) *unstructured.Unstructured {
		t.Helper()
		ctrl := &Controller{
			dynClient:                      dyn,
			multiKueueStockoutHoldEnabled:  true,
			multiKueueStockoutHoldDuration: 45 * time.Second,
			nowFn:                          func() time.Time { return now },
			log:                            logr.Discard(),
		}
		if ctrl.evictKueueWorkloadForMigration(ctx, dm, "stockout") {
			t.Fatal("expected evictKueueWorkloadForMigration to return false when UpdateStatus fails")
		}
		got, gErr := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "gpu-lq", metav1.GetOptions{})
		if gErr != nil {
			t.Fatal(gErr)
		}
		return got
	}

	// Case 3: Concurrent operator HoldAndDrain edit is preserved (rollback skipped).
	dyn3, upd3 := newRollbackCase(nil, func(dyn *dynamicfake.FakeDynamicClient, held *unstructured.Unstructured) {
		held.SetResourceVersion("11")
		_ = unstructured.SetNestedField(held.Object, "HoldAndDrain", "spec", "stopPolicy")
		a := held.GetAnnotations()
		a["example.com/drain-by"] = "ops"
		held.SetAnnotations(a)
		if uErr := dyn.Tracker().Update(kueueLocalQueueV1Beta2GVR, held, "default"); uErr != nil {
			t.Fatal(uErr)
		}
	})
	got3 := runRollback(dyn3)
	if sp, _, _ := unstructured.NestedString(got3.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" || got3.GetAnnotations()["example.com/drain-by"] != "ops" || upd3.Load() != 1 {
		t.Fatalf("expected rollback skipped on HoldAndDrain, got stopPolicy=%q anns=%v updates=%d", sp, got3.GetAnnotations(), upd3.Load())
	}

	// Case 4: Concurrent operator takeover (clearing or changing stockout-hold-until) is preserved.
	dyn4, upd4 := newRollbackCase(nil, func(dyn *dynamicfake.FakeDynamicClient, held *unstructured.Unstructured) {
		held.SetResourceVersion("11")
		a := held.GetAnnotations()
		delete(a, annStockoutHoldUntil)
		held.SetAnnotations(a)
		if uErr := dyn.Tracker().Update(kueueLocalQueueV1Beta2GVR, held, "default"); uErr != nil {
			t.Fatal(uErr)
		}
	})
	got4 := runRollback(dyn4)
	if sp, _, _ := unstructured.NestedString(got4.Object, "spec", "stopPolicy"); sp != "Hold" || got4.GetAnnotations()[annStockoutHoldUntil] != "" || upd4.Load() != 1 {
		t.Fatalf("expected rollback skipped on operator hold takeover, got stopPolicy=%q anns=%v updates=%d", sp, got4.GetAnnotations(), upd4.Load())
	}

	// Case 5: Concurrent unrelated operator annotation is preserved while only stockout-owned keys revert.
	origReleased := now.Add(-2 * time.Minute).UTC().Format(time.RFC3339)
	dyn5, upd5 := newRollbackCase(map[string]string{
		"example.com/pre":         "orig",
		annStockoutLastReleasedAt: origReleased,
	}, func(dyn *dynamicfake.FakeDynamicClient, held *unstructured.Unstructured) {
		held.SetResourceVersion("11")
		a := held.GetAnnotations()
		a["example.com/owner"] = "platform"
		a["example.com/pre"] = "edited"
		held.SetAnnotations(a)
		if uErr := dyn.Tracker().Update(kueueLocalQueueV1Beta2GVR, held, "default"); uErr != nil {
			t.Fatal(uErr)
		}
	})
	got5 := runRollback(dyn5)
	if sp, _, _ := unstructured.NestedString(got5.Object, "spec", "stopPolicy"); sp != "None" || upd5.Load() != 2 {
		t.Fatalf("expected rollback to revert stopPolicy=None with 2 updates, got %q updates=%d", sp, upd5.Load())
	}
	if a := got5.GetAnnotations(); a["example.com/owner"] != "platform" || a["example.com/pre"] != "edited" ||
		a[annStockoutLastReleasedAt] != origReleased || a[annStockoutHoldUntil] != "" || a[annStockoutPrevStopPolicy] != "" {
		t.Fatalf("expected only stockout-owned keys restored and operator annotations preserved, got %v", a)
	}

	// Case 6: Queue recreation (new UID, even with identical Hold and holdUntil) skips rollback.
	dyn6, upd6 := newRollbackCase(nil, func(dyn *dynamicfake.FakeDynamicClient, held *unstructured.Unstructured) {
		held.SetUID("uid-lq-2")
		held.SetResourceVersion("20")
		if uErr := dyn.Tracker().Update(kueueLocalQueueV1Beta2GVR, held, "default"); uErr != nil {
			t.Fatal(uErr)
		}
	})
	got6 := runRollback(dyn6)
	if sp, _, _ := unstructured.NestedString(got6.Object, "spec", "stopPolicy"); sp != "Hold" || got6.GetAnnotations()[annStockoutHoldUntil] == "" || upd6.Load() != 1 {
		t.Fatalf("expected rollback skipped on recreated queue UID, got stopPolicy=%q anns=%v updates=%d", sp, got6.GetAnnotations(), upd6.Load())
	}

	// Case 7: Conflict on rollback Update skips without retrying.
	dyn7, _ := newRollbackCase(nil, nil)
	var lqAttempts7 atomic.Int32
	dyn7.PrependReactor("update", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if lqAttempts7.Add(1) >= 2 {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "localqueues"}, "gpu-lq", fmt.Errorf("concurrent edit"))
		}
		return false, nil, nil
	})
	got7 := runRollback(dyn7)
	if sp, _, _ := unstructured.NestedString(got7.Object, "spec", "stopPolicy"); sp != "Hold" || lqAttempts7.Load() != 2 {
		t.Fatalf("expected single rollback attempt skipped on conflict, got stopPolicy=%q attempts=%d", sp, lqAttempts7.Load())
	}
}

func TestHostNamespaceOwnerEventMetricAndNoStuckPendingCR(t *testing.T) {
	ctx := context.Background()
	resetWebhookBypassedMetricsForTest()
	t.Cleanup(resetWebhookBypassedMetricsForTest)

	scheme, listKinds := newStockoutRemediationDynamicScheme(t)
	hostJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hostnet-job",
			Namespace: "default",
			UID:       "uid-hostnet-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{labelEnabled: "true"},
				},
				Spec: corev1.PodSpec{
					HostNetwork: true,
					Containers:  []corev1.Container{{Name: "trainer", Image: "img:v1"}},
				},
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(hostJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:         k8sClient,
		dynClient:         dynClient,
		webhookClientset:  k8sClient,
		webhookDynClient:  dynClient,
		rateLimitedWarned: make(map[string]time.Time),
		log:               logr.Discard(),
	}

	// 1. generateName Pod (pod.Name == "") bypassed for HostNamespaceUnsupported:
	//    increments hibernaut_webhook_bypassed_total{reason="HostNamespaceUnsupported"}
	//    and emits Warning Event referencing owning Job (pod.OwnerReferences[0])!
	genPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "hostnet-job-",
			Namespace:    "default",
			Labels:       map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "hostnet-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "hostnet-job",
				UID:                "uid-hostnet-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			HostNetwork: true,
			Containers:  []corev1.Container{{Name: "trainer", Image: "img:v1"}},
		},
	}
	rawGenPod, _ := json.Marshal(genPod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawGenPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected HostNetwork generateName Pod to be allowed (bypassed), got %v", resp.Result)
	}
	if got := webhookBypassedCount(events.ReasonHostNamespaceUnsupported); got != 1 {
		t.Fatalf("webhookBypassedCount(%q) = %d, want 1", events.ReasonHostNamespaceUnsupported, got)
	}
	rec := httptest.NewRecorder()
	controllerMetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), `hibernaut_webhook_bypassed_total{reason="HostNamespaceUnsupported"} 1`) {
		t.Fatalf("expected /metrics to expose hibernaut_webhook_bypassed_total{reason=\"HostNamespaceUnsupported\"} 1, got:\n%s", rec.Body.String())
	}

	evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foundOwnerEvent := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonHostNamespaceUnsupported &&
			ev.InvolvedObject.Kind == "Job" &&
			ev.InvolvedObject.Name == "hostnet-job" {
			foundOwnerEvent = true
			break
		}
	}
	if !foundOwnerEvent {
		t.Fatalf("expected HostNamespaceUnsupported Warning Event targeting owner Job/hostnet-job when pod.Name is empty, got %+v", evList.Items)
	}

	// 2. reconcileWorkloads skips creating a Hibernaut CR for hostNetwork/hostPID/hostIPC Pod templates!
	ctrl.reconcileWorkloads(ctx)
	smList, err := dynClient.Resource(hibernautGVR).Namespace("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(smList.Items) != 0 {
		t.Fatalf("expected zero Hibernaut CRs created for hostNetwork Job, got %d", len(smList.Items))
	}

	// 3. If a pre-existing Pending Hibernaut CR already existed, reconcileWorkloads marks it Bypassed!
	preExisting := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "hostnet-job",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase": "Pending",
			},
		},
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, preExisting, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctrl.reconcileWorkloads(ctx)
	updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "hostnet-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
	if gotPhase != "Bypassed" {
		t.Fatalf("expected pre-existing Pending Hibernaut CR to transition to Bypassed, got %q", gotPhase)
	}
}

func TestIdempotentInitStagingLocalQueueHoldAndStockoutRateLimit(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)

	// 1. Idempotent hibernaut-cuinterpose-init, hibernaut-control-init, and hibernaut-restore-init:
	//    chmod 0755 /snapshot-control (never 01777) and atomic temp + mv -f across repeated runs.
	gpuJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gpu-init-job", Namespace: "default", UID: "uid-gpu-init"}}
	cpuJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "cpu-init-job", Namespace: "default", UID: "uid-cpu-init"}}
	restoreJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "restore-init-job", Namespace: "default", UID: "uid-restore-init"}}
	restoreSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "restore-init-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "restore-init-job", "uid": "uid-restore-init", "controller": true,
				}},
			},
			"spec": map[string]interface{}{"workloadKind": "Job", "workloadName": "restore-init-job"},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "a1b2-snap-restore",
				"snapshotBucket": "test-bkt",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(gpuJob, cpuJob, restoreJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, restoreSM)
	now := time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	setNow := func(next time.Time) {
		nowMu.Lock()
		now = next
		nowMu.Unlock()
	}

	cpuNodeIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if err := cpuNodeIndexer.Add(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cpu-agent-node-1",
			Labels: map[string]string{"hibernaut.gke.io/cpu-agent": "true"},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	ctrl := &Controller{
		clientset:            k8sClient,
		dynClient:            dynClient,
		webhookClientset:     k8sClient,
		webhookDynClient:     dynClient,
		cpuAgentNodeSelector: map[string]string{"hibernaut.gke.io/cpu-agent": "true"},
		nodeLister:           corev1listers.NewNodeLister(cpuNodeIndexer),
		nodeInformerSynced:   func() bool { return true },
		nowFn:                getNow,
		log:                  logr.Discard(),
	}
	ctrl.informersSynced.Store(true)

	extractInitScript := func(t *testing.T, patch []byte, wantName string) string {
		t.Helper()
		var ops []patchOp
		if err := json.Unmarshal(patch, &ops); err != nil {
			t.Fatal(err)
		}
		for _, op := range ops {
			if op.Path == "/spec/initContainers" {
				rawIC, _ := json.Marshal(op.Value)
				var ics []corev1.Container
				_ = json.Unmarshal(rawIC, &ics)
				for _, ic := range ics {
					if ic.Name == wantName && len(ic.Command) >= 3 {
						return ic.Command[2]
					}
				}
			}
		}
		t.Fatalf("initContainer %q not found in patch %s", wantName, string(patch))
		return ""
	}

	makeJobPodBytes := func(jobName, jobUID string, gpu bool) []byte {
		reqs := corev1.ResourceRequirements{}
		if gpu {
			reqs.Limits = corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}
		}
		p := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-0",
				Namespace: "default",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: jobName},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: gpuJob.UID, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v1", Resources: reqs}}},
		}
		p.OwnerReferences[0].UID = gpuJob.UID
		if jobName == "cpu-init-job" {
			p.OwnerReferences[0].UID = cpuJob.UID
		} else if jobName == "restore-init-job" {
			p.OwnerReferences[0].UID = restoreJob.UID
		}
		raw, _ := json.Marshal(p)
		return raw
	}

	respGPU := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: makeJobPodBytes("gpu-init-job", "uid-gpu-init", true)}})
	respCPU := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: makeJobPodBytes("cpu-init-job", "uid-cpu-init", false)}})
	respRestore := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: makeJobPodBytes("restore-init-job", "uid-restore-init", true)}})

	cuScript := extractInitScript(t, respGPU.Patch, "hibernaut-cuinterpose-init")
	ctrlScript := extractInitScript(t, respCPU.Patch, "hibernaut-control-init")
	restScript := extractInitScript(t, respRestore.Patch, "hibernaut-restore-init")

	for name, sc := range map[string]string{
		"cuinterpose": cuScript,
		"control":     ctrlScript,
		"restore":     restScript,
	} {
		if !strings.Contains(sc, "chmod 0755 /snapshot-control") || strings.Contains(sc, "1777") {
			t.Fatalf("%s script must chmod 0755 /snapshot-control (never 01777): %s", name, sc)
		}
		if !strings.Contains(sc, "mv -f") {
			t.Fatalf("%s script must stage files atomically via mv -f: %s", name, sc)
		}
	}

	ctrlTmp := t.TempDir()
	if err := os.Chmod(ctrlTmp, 0o1777); err != nil {
		t.Fatal(err)
	}
	binTmp := t.TempDir()
	srcCuda := filepath.Join(binTmp, "snapshot-cuda")
	dstCuda := filepath.Join(binTmp, "dst-cuda")
	_ = os.MkdirAll(srcCuda, 0o755)
	_ = os.MkdirAll(dstCuda, 0o755)
	_ = os.WriteFile(filepath.Join(srcCuda, "cuinterpose-launch"), []byte("#!/bin/sh\nexit 0\n"), 0o755)
	_ = os.WriteFile(filepath.Join(srcCuda, "libcuinterpose.so"), []byte("so"), 0o644)
	_ = os.WriteFile(filepath.Join(srcCuda, "libcuinterpose_core.so"), []byte("so"), 0o644)
	_ = os.WriteFile(filepath.Join(binTmp, "snapshot-restore-proxy"), []byte("#!/bin/sh\nexit 0\n"), 0o755)

	execCu := strings.ReplaceAll(strings.ReplaceAll(strings.ReplaceAll(cuScript, "/snapshot-binaries/snapshot-cuda", srcCuda), "/tmp/snapshot-cuda", dstCuda), "/snapshot-control", ctrlTmp)
	for run := 0; run < 2; run++ {
		if out, err := exec.Command("/bin/sh", "-c", execCu).CombinedOutput(); err != nil {
			t.Fatalf("cuinterpose init run %d failed: %v (%s)", run, err, string(out))
		}
		// Simulate read-only sentinel before sandbox restart.
		_ = os.Chmod(filepath.Join(ctrlTmp, "restore-complete"), 0o444)
	}
	dirInfo, err := os.Stat(ctrlTmp)
	if err != nil || dirInfo.Mode().Perm() != 0o755 || dirInfo.Mode()&os.ModeSticky != 0 {
		t.Fatalf("expected /snapshot-control mode 0755 without sticky bit, got %v (err=%v)", dirInfo.Mode(), err)
	}

	execRest := strings.ReplaceAll(strings.ReplaceAll(restScript, "/snapshot-binaries/snapshot-restore-proxy", filepath.Join(binTmp, "snapshot-restore-proxy")), "/snapshot-control", ctrlTmp)
	for run := 0; run < 2; run++ {
		if out, err := exec.Command("/bin/sh", "-c", execRest).CombinedOutput(); err != nil {
			t.Fatalf("restore init run %d failed: %v (%s)", run, err, string(out))
		}
		_ = os.Chmod(filepath.Join(ctrlTmp, "snapshot-restore-proxy"), 0o555)
	}

	// 2. LocalQueue HoldAndDrain & operator Hold preservation + flag-disable cleanup!
	lqHoldAndDrain := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-drain", "namespace": "default"},
			"spec":       map[string]interface{}{"stopPolicy": "HoldAndDrain"},
		},
	}
	lqManualHold := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-manual-hold", "namespace": "default"},
			"spec":       map[string]interface{}{"stopPolicy": "Hold"},
		},
	}
	lqManaged := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-managed", "namespace": "default"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}
	for _, lq := range []*unstructured.Unstructured{lqHoldAndDrain, lqManualHold, lqManaged} {
		if _, err := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Create(ctx, lq, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ctrl.multiKueueStockoutHoldEnabled = true
	ctrl.multiKueueStockoutHoldDuration = 45 * time.Second

	for _, qName := range []string{"lq-drain", "lq-manual-hold"} {
		if rb := ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
			Namespace:    "default",
			CrossCluster: true,
			Labels: map[string]string{
				workload.LabelKueueQueueName:        qName,
				workload.LabelKueueMultiKueueOrigin: "mk-manager-us",
			},
		}, nil); rb != nil {
			t.Fatalf("expected nil rollback (no mutation) for operator-owned LocalQueue %s", qName)
		}
	}
	gotDrain, _ := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-drain", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotDrain.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" || len(gotDrain.GetAnnotations()) != 0 {
		t.Fatalf("expected HoldAndDrain preserved without annotations, got stopPolicy=%q anns=%v", sp, gotDrain.GetAnnotations())
	}
	gotManual, _ := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-manual-hold", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotManual.Object, "spec", "stopPolicy"); sp != "Hold" || len(gotManual.GetAnnotations()) != 0 {
		t.Fatalf("expected manual Hold preserved without annotations, got stopPolicy=%q anns=%v", sp, gotManual.GetAnnotations())
	}

	// Apply Hibernaut-owned hold on lq-managed, then disable multiKueueStockoutHoldEnabled BEFORE expiry:
	// releaseExpiredLocalQueueStockoutHolds MUST release the hold cleanly!
	ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
		Namespace:    "default",
		CrossCluster: true,
		Labels: map[string]string{
			workload.LabelKueueQueueName:        "lq-managed",
			workload.LabelKueueMultiKueueOrigin: "mk-manager-us",
		},
	}, nil)
	gotHeld, _ := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-managed", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotHeld.Object, "spec", "stopPolicy"); sp != "Hold" || gotHeld.GetAnnotations()[annStockoutHoldUntil] == "" {
		t.Fatalf("expected lq-managed held with stockout-hold-until annotation, got stopPolicy=%q anns=%v", sp, gotHeld.GetAnnotations())
	}
	ctrl.multiKueueStockoutHoldEnabled = false
	ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
	gotReleased, _ := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-managed", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotReleased.Object, "spec", "stopPolicy"); sp != "None" || gotReleased.GetAnnotations()[annStockoutHoldUntil] != "" {
		t.Fatalf("expected flag-disabled releaseExpiredLocalQueueStockoutHolds to restore stopPolicy=None and clear hold annotations, got stopPolicy=%q anns=%v", sp, gotReleased.GetAnnotations())
	}

	// 3. Deduplicated Warning StockoutAnnotationIgnored Event (1/hour rate limit).
	dmNonKueue := desiredMigration{
		Namespace:    "default",
		Name:         "gpu-init-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "gpu-init-job",
		OwnerAPIVer:  "batch/v1",
		OwnerUID:     "uid-gpu-init",
		Annotations:  map[string]string{workload.AnnotationStockoutEvict: "10m"},
	}
	for i := 0; i < 5; i++ {
		ctrl.checkStockoutFailover(ctx, nil, dmNonKueue)
	}
	countStockoutIgnored := func() int {
		evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		n := 0
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonStockoutAnnotationIgnored {
				n++
			}
		}
		return n
	}
	if got := countStockoutIgnored(); got != 1 {
		t.Fatalf("expected 1 deduplicated StockoutAnnotationIgnored event within 1h window, got %d", got)
	}
	setNow(getNow().Add(61 * time.Minute))
	ctrl.checkStockoutFailover(ctx, nil, dmNonKueue)
	if got := countStockoutIgnored(); got != 2 {
		t.Fatalf("expected StockoutAnnotationIgnored event to re-emit after >1h, got %d", got)
	}

	// 4. warnIfUnpinnedInitImage warns when @sha256: is absent and stays quiet when pinned,
	//    and Helm renders @sha256:... on HIBERNAUT_INIT_IMAGE when image.digest is non-empty.
	if !warnIfUnpinnedInitImage(logr.Discard(), "example.pkg.dev/repo/gke-hibernaut:v0.1.0-rc.8") {
		t.Fatal("expected warnIfUnpinnedInitImage=true for tag-only image")
	}
	if warnIfUnpinnedInitImage(logr.Discard(), "example.pkg.dev/repo/gke-hibernaut:v0.1.0-rc.8@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef") {
		t.Fatal("expected warnIfUnpinnedInitImage=false for @sha256:-pinned image")
	}
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
	wantDig := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, "--set", "image.digest="+wantDig)
	ctrlDoc := docs["Deployment/hibernaut-controller"]
	verBytes, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	wantTag := "v" + strings.TrimSpace(string(verBytes))
	wantInitImg := "example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut:" + wantTag + "@" + wantDig
	if !docHasEnvValue(ctrlDoc, "HIBERNAUT_INIT_IMAGE", wantInitImg) {
		t.Fatalf("expected HIBERNAUT_INIT_IMAGE=%q in rendered controller Deployment:\n%s", wantInitImg, ctrlDoc)
	}
}

func newStockoutRemediationDynamicScheme(t *testing.T) (*runtime.Scheme, map[schema.GroupVersionResource]string) {
	t.Helper()
	scheme, listKinds := newCrossNamespaceDynamicScheme(t)
	listKinds[pyTorchJobGVR] = "PyTorchJobList"
	listKinds[kueueWorkloadV1Beta2GVR] = "WorkloadList"
	listKinds[kueueWorkloadV1Beta1GVR] = "WorkloadList"
	listKinds[kueueLocalQueueV1Beta2GVR] = "LocalQueueList"
	listKinds[kueueLocalQueueV1Beta1GVR] = "LocalQueueList"
	return scheme, listKinds
}

func TestMultiKueueOnlyStockoutHoldStrictBooleansAndL4Shapes(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)

	t.Run("single-cluster Kueue workload with stockout-evict-after evicts Workload without holding LocalQueue", func(t *testing.T) {
		now := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
		wlSingle := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "job-single-kueue-wl",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "single-kueue-job",
							"uid":        "uid-single-kueue-job",
						},
					},
				},
				"spec": map[string]interface{}{
					"queueName": "single-cluster-lq",
				},
			},
		}
		lqSingle := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata": map[string]interface{}{
					"name":      "single-cluster-lq",
					"namespace": "default",
				},
				"spec": map[string]interface{}{
					"stopPolicy": "None",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wlSingle, lqSingle)
		var lqUpdates atomic.Int32
		dyn.PrependReactor("update", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			lqUpdates.Add(1)
			return false, nil, nil
		})
		ctrl := &Controller{
			dynClient:                      dyn,
			multiKueueStockoutHoldEnabled:  true,
			multiKueueStockoutHoldDuration: 45 * time.Second,
			nowFn:                          func() time.Time { return now },
			log:                            logr.Discard(),
		}
		dmSingle := desiredMigration{
			Namespace:    "default",
			Name:         "single-kueue-job",
			WorkloadKind: workload.KindJob,
			WorkloadName: "single-kueue-job",
			OwnerUID:     "uid-single-kueue-job",
			Labels: map[string]string{
				workload.LabelKueueQueueName: "single-cluster-lq",
			},
			Annotations: map[string]string{
				workload.AnnotationStockoutEvict: "30s",
			},
		}
		if !ctrl.evictKueueWorkloadForMigration(ctx, dmSingle, "stockout") {
			t.Fatal("expected single-cluster Kueue workload eviction to succeed")
		}
		if got := lqUpdates.Load(); got != 0 {
			t.Fatalf("expected 0 LocalQueue updates for single-cluster Kueue workload, got %d", got)
		}
		gotLQ, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "single-cluster-lq", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sp, _, _ := unstructured.NestedString(gotLQ.Object, "spec", "stopPolicy"); sp != "None" || len(gotLQ.GetAnnotations()) != 0 {
			t.Fatalf("expected single-cluster LocalQueue stopPolicy=None with 0 annotations, got stopPolicy=%q anns=%v", sp, gotLQ.GetAnnotations())
		}
	})

	t.Run("holdDuration bounds, operator stopPolicy preservation, partial-list release, and 403 StockoutHoldReleaseFailed Event", func(t *testing.T) {
		if d, clamped := clampMultiKueueStockoutHoldDuration(1 * time.Second); d != 5*time.Second || !clamped {
			t.Fatalf("expected 1s clamped to 5s, got %v clamped=%v", d, clamped)
		}
		if d, clamped := clampMultiKueueStockoutHoldDuration(45 * time.Second); d != 45*time.Second || clamped {
			t.Fatalf("expected 45s unclamped, got %v clamped=%v", d, clamped)
		}
		if d, clamped := clampMultiKueueStockoutHoldDuration(10 * time.Minute); d != 10*time.Minute || clamped {
			t.Fatalf("expected 10m unclamped under 60m ceiling, got %v clamped=%v", d, clamped)
		}
		if d, clamped := clampMultiKueueStockoutHoldDuration(90 * time.Minute); d != 60*time.Minute || !clamped {
			t.Fatalf("expected 90m clamped to 60m, got %v clamped=%v", d, clamped)
		}

		curNow := time.Date(2026, 4, 20, 13, 0, 0, 0, time.UTC)
		var nowMu sync.Mutex
		getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow }
		setNow := func(ts time.Time) { nowMu.Lock(); curNow = ts; nowMu.Unlock() }

		lqOpNone := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-op-none", "namespace": "default"},
				"spec":       map[string]interface{}{"stopPolicy": "Hold"},
			},
		}
		lqPartial := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-partial", "namespace": "default"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		lq403 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-403", "namespace": "default", "uid": "uid-lq-403"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		k8s := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lqOpNone, lqPartial, lq403)
		ctrl := &Controller{
			clientset:                      k8s,
			dynClient:                      dyn,
			multiKueueStockoutHoldEnabled:  true,
			multiKueueStockoutHoldDuration: 90 * time.Minute, // also tests runtime clamping to 60m
			nowFn:                          getNow,
			log:                            logr.Discard(),
		}

		// Operator manually set lq-op-none to Hold before eviction -> applyLocalQueueStockoutHold leaves it untouched.
		if rb := ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
			Namespace:    "default",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-op-none"},
		}, nil); rb != nil {
			t.Fatal("expected operator manual Hold queue to be left untouched")
		}
		// Now reset lq-op-none to None, let Hibernaut hold it, then have operator manually change stopPolicy to None mid-hold:
		// releaseExpiredLocalQueueStockoutHolds must preserve None and clean up annotations!
		_ = unstructured.SetNestedField(lqOpNone.Object, "None", "spec", "stopPolicy")
		_, _ = dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Update(ctx, lqOpNone, metav1.UpdateOptions{})
		ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
			Namespace:    "default",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-op-none"},
		}, nil)
		heldOp, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-op-none", metav1.GetOptions{})
		_ = unstructured.SetNestedField(heldOp.Object, "HoldAndDrain", "spec", "stopPolicy")
		_, _ = dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Update(ctx, heldOp, metav1.UpdateOptions{})
		setNow(getNow().Add(61 * time.Minute))
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		afterOp, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-op-none", metav1.GetOptions{})
		if sp, _, _ := unstructured.NestedString(afterOp.Object, "spec", "stopPolicy"); sp != "HoldAndDrain" || len(afterOp.GetAnnotations()) != 0 {
			t.Fatalf("expected operator mid-hold HoldAndDrain preserved and annotations cleared, got stopPolicy=%q anns=%v", sp, afterOp.GetAnnotations())
		}

		// Set Hibernaut hold on lq-partial and verify runtime clamping to 60m:
		ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
			Namespace:    "default",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-partial"},
		}, nil)
		heldPartial, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-partial", metav1.GetOptions{})
		untilTS, err := time.Parse(time.RFC3339, heldPartial.GetAnnotations()[annStockoutHoldUntil])
		if err != nil || untilTS.Sub(getNow()) != 60*time.Minute {
			t.Fatalf("expected holdUntil clamped to +60m, got %q (err=%v)", heldPartial.GetAnnotations()[annStockoutHoldUntil], err)
		}

		// Inject a transient JobSet list failure so collectDesiredMigrations returns complete=false,
		// advance clock past +60m, and verify reconcileWorkloads STILL releases lq-partial!
		var failJobSets atomic.Bool
		failJobSets.Store(true)
		dyn.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if failJobSets.Load() {
				return true, nil, apierrors.NewServiceUnavailable("transient apiserver error")
			}
			return false, nil, nil
		})
		setNow(getNow().Add(61 * time.Minute))
		ctrl.reconcileWorkloads(ctx)
		releasedPartial, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "lq-partial", metav1.GetOptions{})
		if sp, _, _ := unstructured.NestedString(releasedPartial.Object, "spec", "stopPolicy"); sp != "None" || len(releasedPartial.GetAnnotations()) != 0 {
			t.Fatalf("expected reconcileWorkloads to release expired hold even during partial workload list failure, got stopPolicy=%q anns=%v",
				sp, releasedPartial.GetAnnotations())
		}
		failJobSets.Store(false)

		// Now apply hold on lq-403, reject LocalQueue Update with 403 Forbidden (simulating RBAC downgrade),
		// pass an ALREADY-EXPIRED parent ctx, and verify StockoutHoldReleaseFailed Warning Event is emitted via detached 5s context!
		ctrl.applyLocalQueueStockoutHold(ctx, desiredMigration{
			Namespace:    "default",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-403"},
		}, nil)
		dyn.PrependReactor("update", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "localqueues"}, "lq-403", fmt.Errorf("RBAC update removed"))
		})
		setNow(getNow().Add(61 * time.Minute))
		expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		cancelExpired()
		// Note: list uses ctx so pass a live ctx for list while testing Sync/Event; also verify syncWorkloadStateToGCS with expired ctx below.
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)

		evList, err := k8s.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		foundReleaseFail := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonStockoutHoldReleaseFailed &&
				strings.Contains(ev.Message, "kubectl patch localqueue -n default lq-403") {
				foundReleaseFail = true
				break
			}
		}
		if !foundReleaseFail {
			t.Fatalf("expected StockoutHoldReleaseFailed Warning Event with kubectl patch remediation command, got %+v", evList.Items)
		}

		// Also verify controller syncWorkloadStateToGCS delivers WorkloadStateSyncFailed Warning Event
		// over a real HTTP kubernetes.Clientset even when parent ctx is expired!
		var evMu sync.Mutex
		var capturedEvents []corev1.Event
		k8sEvSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
				var ev corev1.Event
				_ = json.NewDecoder(r.Body).Decode(&ev)
				evMu.Lock()
				capturedEvents = append(capturedEvents, ev)
				evMu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(&ev)
				return
			}
			http.NotFound(w, r)
		}))
		t.Cleanup(k8sEvSrv.Close)
		realK8s, kErr := kubernetes.NewForConfig(&rest.Config{
			Host:          k8sEvSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})
		if kErr != nil {
			t.Fatalf("NewForConfig: %v", kErr)
		}
		ctrl.clientset = realK8s

		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))
		t.Cleanup(failSrv.Close)
		t.Setenv("GCE_ACCESS_TOKEN", "fake-ctrl-token")
		failGCS := gcsstore.NewClient("fail-bkt", "hibernaut")
		failGCS.BaseURL = failSrv.URL
		failGCS.RetryMaxAttempts = 1
		ctrl.gcsClient = failGCS
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sm-timeout", "namespace": "default", "uid": "uid-sm-timeout"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "sm-timeout", "logicalKey": "default/sm-timeout"},
				"status":     map[string]interface{}{"lastSnapshotID": "01aa-snap", "snapshotBucket": "fail-bkt", "containerName": "trainer", "phase": "Migrating"},
			},
		}
		ctrl.syncWorkloadStateToGCS(expiredCtx, sm, "default/sm-timeout")
		evMu.Lock()
		evsSnap := slices.Clone(capturedEvents)
		evMu.Unlock()
		foundSyncFail := false
		for _, ev := range evsSnap {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed && ev.InvolvedObject.Name == "sm-timeout" {
				foundSyncFail = true
				break
			}
		}
		if !foundSyncFail {
			t.Fatalf("expected WorkloadStateSyncFailed Warning Event delivered via detached 5s context on expired parent ctx, got %+v", evsSnap)
		}
	})

	t.Run("Helm strict booleans reject string-false truthiness, omit patch on localqueues, validate holdDuration, and cover 1x L4 shapes", func(t *testing.T) {
		// Verify CapacityAdvisor 1x L4 candidate priority order includes g2-standard-12, g2-standard-16, and g2-standard-8.
		gotL4 := l4ShapesForGPUs(1)
		wantL4 := []string{"g2-standard-12", "g2-standard-16", "g2-standard-8", "g2-standard-4"}
		if !slices.Equal(gotL4, wantL4) {
			t.Fatalf("expected l4ShapesForGPUs(1)=%v, got %v", wantL4, gotL4)
		}

		helmBin := resolveHelmBinaryForAgentMountsTest(t)
		chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
		dig := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

		// Default render: multiKueueStockoutHold.enabled=true grants get/list/watch/update (NO patch!) on localqueues.
		_, defaultDocs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, "--set", "image.digest="+dig)
		roleDoc := defaultDocs["ClusterRole/hibernaut-controller-role"]
		if !strings.Contains(roleDoc, `resources: ["localqueues"]`) ||
			!strings.Contains(roleDoc, `verbs: ["get", "list", "watch", "update"]`) ||
			strings.Contains(roleDoc, `resources: ["localqueues"]`+"\n"+`  verbs: ["get", "list", "watch", "update", "patch"]`) {
			t.Fatalf("expected localqueues verbs [get, list, watch, update] without patch in default ClusterRole:\n%s", roleDoc)
		}

		// String "false" via --set-string MUST evaluate false across all boolean gates!
		_, strFalseDocs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir,
			"--set", "image.digest="+dig,
			"--set-string", "controller.multiKueueStockoutHold.enabled=false",
			"--set-string", "metrics.bindAllInterfaces=false",
			"--set-string", "metrics.podMonitoring.enabled=false",
			"--set-string", "controller.pdb.enabled=false",
			"--set-string", "networkPolicy.enabled=false",
			"--set-string", "computeClasses.enabled=false",
			"--set-string", "rbac.criticalPodsQuota.enabled=false",
			"--set-string", "rbac.statusValidatingAdmissionPolicy.enabled=false",
			"--set-string", "rbac.specValidatingAdmissionPolicy.enabled=false",
			"--set-string", "rbac.podValidatingAdmissionPolicy.enabled=false",
			"--set-string", "gcs.namespaceIsolation=false",
			"--set-string", "gcs.requireSignedManifests=false",
			"--set-string", "workloadIdentity.requireWorkloadIdentity=false",
			"--set-string", "agent.gpuNodesOnly=false",
			"--set-string", "agent.ephemeralStaging.enabled=false",
		)
		ctrlDoc := strFalseDocs["Deployment/hibernaut-controller"]
		agentDoc := strFalseDocs["DaemonSet/hibernaut-agent"]
		roleDisabled := strFalseDocs["ClusterRole/hibernaut-controller-role"]
		if strings.Contains(ctrlDoc, "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED") {
			t.Fatalf("string 'false' must disable HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED:\n%s", ctrlDoc)
		}
		if !strings.Contains(roleDisabled, "resources: [\"localqueues\"]\n  verbs: [\"get\", \"list\", \"watch\"]") {
			t.Fatalf("string 'false' must render read-only localqueues RBAC:\n%s", roleDisabled)
		}
		if !docHasEnvValue(agentDoc, "METRICS_ADDR", "127.0.0.1:2113") {
			t.Fatalf("string 'false' on metrics.bindAllInterfaces must keep agent bound to 127.0.0.1:2113:\n%s", agentDoc)
		}
		if !docHasEnvValue(ctrlDoc, "GCS_NAMESPACE_ISOLATION", "false") ||
			!docHasEnvValue(ctrlDoc, "GCS_REQUIRE_SIGNED_MANIFESTS", "false") ||
			!docHasEnvValue(ctrlDoc, "GCP_REQUIRE_WORKLOAD_IDENTITY", "false") {
			t.Fatalf("string 'false' must render \"false\" env strings on controller:\n%s", ctrlDoc)
		}
		if _, hasPDB := strFalseDocs["PodDisruptionBudget/hibernaut-controller"]; hasPDB {
			t.Fatal("string 'false' on controller.pdb.enabled must omit PodDisruptionBudget")
		}
		if _, hasNP := strFalseDocs["NetworkPolicy/hibernaut-controller"]; hasNP {
			t.Fatal("string 'false' on networkPolicy.enabled must omit NetworkPolicy")
		}
		if _, hasCC := strFalseDocs["ComputeClass/hibernaut-spot-l4"]; hasCC {
			t.Fatal("string 'false' on computeClasses.enabled must omit ComputeClasses")
		}
		if _, hasQuota := strFalseDocs["ResourceQuota/hibernaut-critical-pods-quota"]; hasQuota {
			t.Fatal("string 'false' on rbac.criticalPodsQuota.enabled must omit ResourceQuota")
		}
		if _, hasVAP := strFalseDocs["ValidatingAdmissionPolicy/hibernaut-spec-guard"]; hasVAP {
			t.Fatal("string 'false' on ValidatingAdmissionPolicy flags must omit VAPs")
		}
		if strings.Contains(agentDoc, "HIBERNAUT_EPHEMERAL_STAGING_DIR") || strings.Contains(agentDoc, "cloud.google.com/gke-accelerator") {
			t.Fatalf("string 'false' on ephemeralStaging.enabled and gpuNodesOnly must omit both in DaemonSet:\n%s", agentDoc)
		}

		// holdDuration outside [5s, 60m] must fail helm template!
		for _, badDur := range []string{"4s", "61m", "0s", "invalid"} {
			cmd := exec.Command(helmBin, "template", "hibernaut", chartDir,
				"--set", "image.repository=example.pkg.dev/p/r/gke-hibernaut",
				"--set", "image.digest="+dig,
				"--set", "gcs.bucket=test-bkt",
				"--set", "controller.multiKueueStockoutHold.holdDuration="+badDur,
			)
			if out, err := cmd.CombinedOutput(); err == nil {
				t.Fatalf("expected helm template to reject holdDuration=%q, but it succeeded:\n%s", badDur, string(out))
			}
		}
	})
}
