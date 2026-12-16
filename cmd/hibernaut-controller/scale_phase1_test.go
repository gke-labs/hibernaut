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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestScalePhase1PodInformerLabelSelectorAndDisownedCoverage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var objs []runtime.Object
	for i := 0; i < 60; i++ {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("unopted-%d", i),
				Namespace: "web-ns",
				UID:       types.UID(fmt.Sprintf("uid-unopted-%d", i)),
				Labels:    map[string]string{"app": "web"},
			},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx:1.27"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}
	for i := 0; i < 6; i++ {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("opted-%d", i),
				Namespace: "ml-ns",
				UID:       types.UID(fmt.Sprintf("uid-opted-%d", i)),
				Labels: map[string]string{
					labelEnabled:            "true",
					workload.LabelMigration: fmt.Sprintf("mig-%d", i),
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected": "true",
				},
			},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}
	nowTS := metav1.NewTime(time.Unix(1796000000, 0).UTC())
	// Disowned pods lose hibernaut.gke.io/enabled=true but retain hibernaut.gke.io/migration.
	disownedTerminating := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "disowned-term-0",
			Namespace:         "ml-ns",
			UID:               "uid-disowned-term",
			DeletionTimestamp: &nowTS,
			Labels: map[string]string{
				workload.LabelMigration: "mig-disowned",
			},
			Annotations: map[string]string{
				workload.AnnotationDisownedOnPreemption: "true",
				workload.AnnotationOriginalMigration:    "mig-disowned",
				internalauth.AnnPrestopNonce:            "nonce-disowned-123",
			},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	disownedStuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "disowned-stuck-0",
			Namespace: "ml-ns",
			UID:       "uid-disowned-stuck",
			Labels: map[string]string{
				workload.LabelMigration: "mig-stuck",
			},
			Annotations: map[string]string{
				workload.AnnotationDisownedOnPreemption: "true",
				workload.AnnotationDisownedReason:       "pending-anti-affinity-relax",
				workload.AnnotationOriginalMigration:    "mig-stuck",
			},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	objs = append(objs, disownedTerminating, disownedStuck)

	k8sClient := k8sfake.NewSimpleClientset(objs...)
	var selMu sync.Mutex
	var podListSelectors []string
	k8sClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if la, ok := action.(k8stesting.ListAction); ok {
			selMu.Lock()
			podListSelectors = append(podListSelectors, la.GetListRestrictions().Labels.String())
			selMu.Unlock()
		}
		return false, nil, nil
	})

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:    k8sClient,
		dynClient:    dynClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}
	ctrl.startLeaderInformers(ctx)
	waitForInformersReadyForTest(t, ctrl)

	selMu.Lock()
	gotSelectors := append([]string(nil), podListSelectors...)
	selMu.Unlock()
	foundEnabledSel := false
	foundDisownedSel := false
	for _, s := range gotSelectors {
		if strings.Contains(s, labelEnabled+"=true") {
			foundEnabledSel = true
		}
		if strings.Contains(s, workload.LabelMigration) && strings.Contains(s, labelEnabled+"!=true") {
			foundDisownedSel = true
		}
	}
	if !foundEnabledSel || !foundDisownedSel {
		t.Fatalf("expected pod informer list selectors for enabled=true and disowned migration pods, got %v", gotSelectors)
	}

	// Unopted-in Pods MUST NOT enter controller memory.
	for i := 0; i < 60; i++ {
		if p := ctrl.getCachedPodReadOnly("web-ns", fmt.Sprintf("unopted-%d", i)); p != nil {
			t.Fatalf("unopted-in pod unopted-%d leaked into controller pod cache", i)
		}
	}
	// Opted-in Pods MUST be cached and indexed.
	for i := 0; i < 6; i++ {
		if p := ctrl.getCachedPodReadOnly("ml-ns", fmt.Sprintf("opted-%d", i)); p == nil {
			t.Fatalf("expected opted-%d in controller pod cache", i)
		}
	}
	// Disowned Pods MUST remain visible across every migration/disown lookup helper.
	if p := ctrl.getCachedPodReadOnly("ml-ns", "disowned-term-0"); p == nil {
		t.Fatal("expected disowned terminating pod visible via getCachedPodReadOnly")
	}
	if !ctrl.hasTerminatingPodForMigration(ctx, "ml-ns", "mig-disowned") {
		t.Fatal("expected hasTerminatingPodForMigration to detect disowned terminating pod")
	}
	if !ctrl.podNonceAlreadyPersisted(ctx, "ml-ns", "", "nonce-disowned-123") {
		t.Fatal("expected podNonceAlreadyPersisted to detect nonce on disowned pod")
	}
	stuckPods, err := ctrl.listMigrationTaggedPodsForSweep(ctx, "ml-ns", "mig-stuck", nil)
	if err != nil || len(stuckPods) != 1 || stuckPods[0].Name != "disowned-stuck-0" {
		t.Fatalf("expected listMigrationTaggedPodsForSweep to return disowned-stuck-0, got pods=%+v err=%v", stuckPods, err)
	}
	incPods, err := ctrl.listPodsForMigrationIncludingDisowned(ctx, "ml-ns", "mig-stuck")
	if err != nil || len(incPods) != 1 || incPods[0].Name != "disowned-stuck-0" {
		t.Fatalf("expected listPodsForMigrationIncludingDisowned to return disowned-stuck-0, got pods=%+v err=%v", incPods, err)
	}
}

func TestScalePhase1SlimTransformsPreserveAllRequiredFields(t *testing.T) {
	mf := []metav1.ManagedFieldsEntry{{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply}}
	ctrl := &Controller{podNamespace: "hibernaut-system", log: logr.Discard()}
	tf := ctrl.informerTransformFunc()

	// 1. Managed Pod transform: strips unused probes/lifecycle/envFrom/networking/status bloat
	// while preserving every field read by fingerprinting, target resolution, and bypass checks.
	origPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "train-0",
			GenerateName:  "train-",
			Namespace:     "ml",
			UID:           "uid-train-0",
			ManagedFields: mf,
			Finalizers:    []string{workload.JobTrackingFinalizer},
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "train",
				workload.LabelMigration:        "train",
			},
			Annotations: map[string]string{
				lastAppliedConfigAnnotation: `{"huge":"blob"}`,
				"hibernaut.gke.io/injected": "true",
				annRestoreFrom:              "a1b2-snap-1000",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "uid-job", Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName:        "trainer-sa",
			NodeName:                  "gke-gpu-1",
			NodeSelector:              map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-h100"},
			ImagePullSecrets:          []corev1.LocalObjectReference{{Name: "regcred"}},
			DNSConfig:                 &corev1.PodDNSConfig{Nameservers: []string{"1.1.1.1"}},
			HostAliases:               []corev1.HostAlias{{IP: "127.0.0.1", Hostnames: []string{"local"}}},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: "zone", WhenUnsatisfiable: corev1.DoNotSchedule}},
			ReadinessGates:            []corev1.PodReadinessGate{{ConditionType: "custom.io/ready"}},
			Overhead:                  corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
			SchedulingGates:           []corev1.PodSchedulingGate{{Name: "gate-1"}},
			Tolerations:               []corev1.Toleration{{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists}},
			Volumes:                   []corev1.Volume{{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			InitContainers: []corev1.Container{{
				Name:           "init-0",
				Image:          "busybox",
				LivenessProbe:  &corev1.Probe{InitialDelaySeconds: 5},
				ReadinessProbe: &corev1.Probe{InitialDelaySeconds: 5},
				EnvFrom:        []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cfg"}}}},
				Lifecycle:      &corev1.Lifecycle{PostStart: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}},
			}},
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch/pytorch:2.5",
				Command: []string{"python3"},
				Args:    []string{"train.py", "--steps=100"},
				Env:     []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "1"}},
				EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "big-cfg"}}}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
				VolumeMounts:   []corev1.VolumeMount{{Name: "dshm", MountPath: "/dev/shm"}},
				LivenessProbe:  &corev1.Probe{InitialDelaySeconds: 10},
				ReadinessProbe: &corev1.Probe{InitialDelaySeconds: 10},
				StartupProbe:   &corev1.Probe{FailureThreshold: 30},
				Lifecycle:      &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"sleep", "5"}}}},
			}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			PodIP:             "10.0.0.5",
			PodIPs:            []corev1.PodIP{{IP: "10.0.0.5"}},
			HostIPs:           []corev1.HostIP{{IP: "10.128.0.5"}},
			QOSClass:          corev1.PodQOSGuaranteed,
			NominatedNodeName: "gke-gpu-2",
			Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "trainer",
				Ready:       true,
				ContainerID: "containerd://abc123",
				Image:       "pytorch/pytorch:2.5",
				ImageID:     "docker-pullable://pytorch/pytorch@sha256:deadbeef",
			}},
		},
	}
	wantFP := workload.ComputePodSpecFingerprint(workload.KindJob, &origPod.Spec)
	wantTarget, wantOK := workload.ResolvePodTarget(origPod)
	wantGPUs := workload.PodGPUCount(origPod)

	outObj, err := tf(origPod.DeepCopy())
	if err != nil {
		t.Fatalf("transform pod: %v", err)
	}
	slimPod := outObj.(*corev1.Pod)
	if len(slimPod.ManagedFields) != 0 || slimPod.Annotations[lastAppliedConfigAnnotation] != "" {
		t.Fatalf("expected ManagedFields and last-applied stripped")
	}
	if slimPod.Spec.ImagePullSecrets != nil || slimPod.Spec.DNSConfig != nil || slimPod.Spec.HostAliases != nil ||
		slimPod.Spec.TopologySpreadConstraints != nil || slimPod.Spec.ReadinessGates != nil ||
		slimPod.Spec.Overhead != nil {
		t.Fatalf("expected unused PodSpec fields stripped")
	}
	if len(slimPod.Spec.SchedulingGates) != 1 || slimPod.Spec.SchedulingGates[0].Name != "gate-1" {
		t.Fatalf("expected SchedulingGates preserved on cached Pod, got %+v", slimPod.Spec.SchedulingGates)
	}
	if slimPod.Spec.Containers[0].LivenessProbe != nil || slimPod.Spec.Containers[0].ReadinessProbe != nil ||
		slimPod.Spec.Containers[0].StartupProbe != nil || slimPod.Spec.Containers[0].EnvFrom != nil ||
		slimPod.Spec.Containers[0].Lifecycle != nil {
		t.Fatalf("expected unused Container fields stripped")
	}
	if slimPod.Status.PodIPs != nil || slimPod.Status.HostIPs != nil || slimPod.Status.QOSClass != "" ||
		slimPod.Status.NominatedNodeName != "" || slimPod.Status.ContainerStatuses[0].ImageID != "" {
		t.Fatalf("expected unused PodStatus fields stripped")
	}
	// Required fields & derived invariants MUST match identically.
	if gotFP := workload.ComputePodSpecFingerprint(workload.KindJob, &slimPod.Spec); gotFP != wantFP {
		t.Fatalf("fingerprint drifted: got %q want %q", gotFP, wantFP)
	}
	gotTarget, gotOK := workload.ResolvePodTarget(slimPod)
	if gotOK != wantOK || gotTarget != wantTarget {
		t.Fatalf("ResolvePodTarget drifted: got (%+v,%v) want (%+v,%v)", gotTarget, gotOK, wantTarget, wantOK)
	}
	if workload.PodGPUCount(slimPod) != wantGPUs || slimPod.GenerateName != "train-" ||
		slimPod.Status.PodIP != "10.0.0.5" || slimPod.Status.ContainerStatuses[0].ContainerID != "containerd://abc123" ||
		len(slimPod.Spec.Containers[0].Env) != 1 || len(slimPod.Spec.Volumes) != 1 {
		t.Fatalf("required Pod fields lost after slim transform: %+v", slimPod)
	}

	// 2. Kueue Workload transform: strips heavy spec.podSets and status.admission while
	// preserving eviction extraction and matchesKueueWorkload semantics.
	origWL := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]interface{}{
			"name":          "job-train-abc12",
			"namespace":     "ml",
			"uid":           "uid-wl",
			"managedFields": []interface{}{map[string]interface{}{"manager": "kueue"}},
			"labels":        map[string]interface{}{"kueue.x-k8s.io/job-uid": "uid-job"},
			"annotations":   map[string]interface{}{lastAppliedConfigAnnotation: "{}", "keep": "1"},
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": "Job", "name": "train", "uid": "uid-job",
			}},
		},
		"spec": map[string]interface{}{
			"queueName": "gpu-queue",
			"podSets":   []interface{}{map[string]interface{}{"name": "main", "count": int64(8), "template": map[string]interface{}{"spec": map[string]interface{}{"huge": strings.Repeat("x", 4096)}}}},
		},
		"status": map[string]interface{}{
			"admission": map[string]interface{}{"clusterQueue": "cq-1"},
			"conditions": []interface{}{
				map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"},
			},
		},
	}}
	wlOut, err := tf(origWL.DeepCopy())
	if err != nil {
		t.Fatalf("transform Kueue Workload: %v", err)
	}
	slimWL := wlOut.(*unstructured.Unstructured)
	if _, hasPodSets, _ := unstructured.NestedSlice(slimWL.Object, "spec", "podSets"); hasPodSets {
		t.Fatal("expected Kueue Workload spec.podSets stripped")
	}
	if _, hasAdm, _ := unstructured.NestedMap(slimWL.Object, "status", "admission"); hasAdm {
		t.Fatal("expected Kueue Workload status.admission stripped")
	}
	if qn, _, _ := unstructured.NestedString(slimWL.Object, "spec", "queueName"); qn != "gpu-queue" {
		t.Fatalf("expected spec.queueName preserved, got %q", qn)
	}
	ev, info, keys := extractKueueWorkloadEviction(slimWL)
	if !ev || info.reason != "Preempted" || len(keys) == 0 {
		t.Fatalf("expected eviction metadata preserved on slim Workload, got ev=%v info=%+v keys=%v", ev, info, keys)
	}
	if !matchesKueueWorkload(slimWL, desiredMigration{Namespace: "ml", WorkloadKind: workload.KindJob, WorkloadName: "train", OwnerUID: "uid-job"}) {
		t.Fatal("expected matchesKueueWorkload to match slimmed Workload")
	}

	// 3. Unopted-in Job and StatefulSet strip Spec.Template.Spec; opted-in preserve fingerprint.
	unoptedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "other-job", Namespace: "default", UID: "uid-other", ManagedFields: mf},
		Spec: batchv1.JobSpec{
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "other"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Args: []string{"--big"}}}},
			},
		},
	}
	slimUnoptedJob := (func() *batchv1.Job {
		o, _ := tf(unoptedJob.DeepCopy())
		return o.(*batchv1.Job)
	})()
	if len(slimUnoptedJob.Spec.Template.Spec.Containers) != 0 || slimUnoptedJob.Spec.Template.Labels["app"] != "other" {
		t.Fatalf("expected unopted-in Job Spec.Template.Spec stripped while preserving Template.Labels")
	}

	unoptedSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "other-sts", Namespace: "default", ManagedFields: mf},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
	}
	slimUnoptedSTS := (func() *appsv1.StatefulSet {
		o, _ := tf(unoptedSTS.DeepCopy())
		return o.(*appsv1.StatefulSet)
	})()
	if len(slimUnoptedSTS.Spec.Template.Spec.Containers) != 0 {
		t.Fatalf("expected unopted-in StatefulSet Spec.Template.Spec stripped")
	}

	// 4. Node transform strips VolumesInUse/VolumesAttached/Images/DaemonEndpoints/Config while preserving Labels/Conditions/NodeInfo.
	origNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", Labels: map[string]string{"hibernaut-enabled": "true"}, ManagedFields: mf},
		Status: corev1.NodeStatus{
			Images:          []corev1.ContainerImage{{Names: []string{"img:1"}}},
			VolumesInUse:    []corev1.UniqueVolumeName{"vol-1"},
			VolumesAttached: []corev1.AttachedVolume{{Name: "vol-1", DevicePath: "/dev/sdb"}},
			NodeInfo:        corev1.NodeSystemInfo{BootID: "boot-1", KernelVersion: "6.6.0"},
			Conditions:      []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	slimNodeObj, _ := tf(origNode.DeepCopy())
	slimNode := slimNodeObj.(*corev1.Node)
	if slimNode.Status.Images != nil || slimNode.Status.VolumesInUse != nil || slimNode.Status.VolumesAttached != nil {
		t.Fatal("expected Node Images, VolumesInUse, VolumesAttached stripped")
	}
	if slimNode.Status.NodeInfo.BootID != "boot-1" || slimNode.Labels["hibernaut-enabled"] != "true" || len(slimNode.Status.Conditions) != 1 {
		t.Fatalf("expected Node required fields preserved, got %+v", slimNode)
	}
}

func TestScalePhase1IncrementalKueueEvictionIndex(t *testing.T) {
	var idx kueueEvictionIndex
	makeWL := func(ns, name, ownerKind, ownerName, ownerUID string, evicted bool, reason string) *unstructured.Unstructured {
		conds := []interface{}{}
		if evicted {
			conds = append(conds, map[string]interface{}{"type": "Evicted", "status": "True", "reason": reason})
		} else {
			conds = append(conds, map[string]interface{}{"type": "Admitted", "status": "True", "reason": "Admitted"})
		}
		obj := map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": ns,
				"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": ownerUID},
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": ownerKind, "name": ownerName, "uid": ownerUID,
				}},
			},
			"status": map[string]interface{}{"conditions": conds},
		}
		return &unstructured.Unstructured{Object: obj}
	}

	// Populate 500 non-evicted + 2 evicted Workloads.
	for i := 0; i < 500; i++ {
		idx.Upsert(makeWL("ml", fmt.Sprintf("wl-ok-%d", i), "Job", fmt.Sprintf("job-ok-%d", i), fmt.Sprintf("uid-ok-%d", i), false, ""))
	}
	wlEv1 := makeWL("ml", "wl-ev-1", "Job", "job-ev-1", "uid-ev-1", true, "Preempted")
	wlEv2 := makeWL("ml", "wl-ev-2", "Job", "job-ev-2", "uid-ev-2", true, "PodsReadyTimeout")
	idx.Upsert(wlEv1)
	idx.Upsert(wlEv2)

	if idx.EvictedWorkloadCount() != 2 {
		t.Fatalf("expected 2 evicted workloads indexed, got %d", idx.EvictedWorkloadCount())
	}
	snap := idx.Snapshot()
	if !snap["ml/Job/job-ev-1"].evicted || snap["ml/Job/job-ev-1"].reason != "Preempted" {
		t.Fatalf("missing job-ev-1 in eviction snapshot: %+v", snap)
	}
	if !snap["ml/uid/uid-ev-2"].evicted || snap["ml/uid/uid-ev-2"].reason != "PodsReadyTimeout" {
		t.Fatalf("missing uid-ev-2 in eviction snapshot: %+v", snap)
	}

	// Transition wl-ev-1 back to non-evicted -> removed cleanly.
	idx.Upsert(makeWL("ml", "wl-ev-1", "Job", "job-ev-1", "uid-ev-1", false, ""))
	snap = idx.Snapshot()
	if snap["ml/Job/job-ev-1"].evicted || !snap["ml/Job/job-ev-2"].evicted || idx.EvictedWorkloadCount() != 1 {
		t.Fatalf("expected job-ev-1 removed and job-ev-2 kept, got snap=%+v count=%d", snap, idx.EvictedWorkloadCount())
	}

	// Delete wl-ev-2 via DeletedFinalStateUnknown tombstone -> empty snapshot.
	idx.Delete(cache.DeletedFinalStateUnknown{Key: "ml/wl-ev-2", Obj: wlEv2})
	if idx.EvictedWorkloadCount() != 0 || len(idx.Snapshot()) != 0 {
		t.Fatalf("expected empty eviction index after tombstone delete, got count=%d snap=%+v", idx.EvictedWorkloadCount(), idx.Snapshot())
	}

	// Verify Controller.listKueueEvictions uses the O(1) incremental index without touching lister/dynClient.
	ctrl := &Controller{
		kueueWorkloadInformerSynced: func() bool { return true },
		kueueEvictionIdx:            &kueueEvictionIndex{},
		log:                         logr.Discard(),
	}
	ctrl.informersSynced.Store(true)
	ctrl.kueueEvictionIdxReady.Store(true)
	ctrl.kueueEvictionIdx.Upsert(wlEv1)
	got := ctrl.listKueueEvictions(context.Background())
	if !got["ml/Job/job-ev-1"].evicted {
		t.Fatalf("expected listKueueEvictions to serve from incremental index, got %+v", got)
	}
}

func TestScalePhase1HibernautNodeAndWorkloadWakeFilters(t *testing.T) {
	baseHib := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":            "job-a",
				"namespace":       "ml",
				"resourceVersion": "10",
				"generation":      int64(1),
				"labels":          map[string]interface{}{"app": "train"},
				"annotations":     map[string]interface{}{},
				"finalizers":      []interface{}{gcFinalizer},
			},
			"status": map[string]interface{}{
				"phase":              "Running",
				"activePod":          "job-a-0",
				"lastSnapshotID":     "a1b2-snap-100",
				"message":            "running",
				"lastTransitionTime": "2026-12-07T00:00:00Z",
			},
		}}
	}

	// 1. Resync (same ResourceVersion) -> suppressed.
	if shouldWakeOnHibernautUpdate(baseHib(), baseHib()) {
		t.Fatal("expected resync with identical ResourceVersion to be suppressed")
	}
	// 2. Informational status-only update (message / heartbeat timestamp / GC stats) -> suppressed.
	hb := baseHib()
	hb.SetResourceVersion("11")
	_ = unstructured.SetNestedField(hb.Object, "heartbeat progress 50%", "status", "message")
	_ = unstructured.SetNestedField(hb.Object, "2026-12-07T00:05:00Z", "status", "lastTransitionTime")
	_ = unstructured.SetNestedField(hb.Object, "12.3s", "status", "lastSnapshotDuration")
	_ = unstructured.SetNestedField(hb.Object, int64(42), "status", "gcReclaimedBytes")
	if shouldWakeOnHibernautUpdate(baseHib(), hb) {
		t.Fatal("expected status-only heartbeat/message/duration update to be suppressed")
	}
	// 3. Actionable transitions MUST wake immediately.
	phaseChange := baseHib()
	phaseChange.SetResourceVersion("12")
	_ = unstructured.SetNestedField(phaseChange.Object, "Snapshotting", "status", "phase")
	if !shouldWakeOnHibernautUpdate(baseHib(), phaseChange) {
		t.Fatal("expected phase transition to wake immediately")
	}

	annTrigger := baseHib()
	annTrigger.SetResourceVersion("13")
	annTrigger.SetAnnotations(map[string]string{"hibernaut.gke.io/trigger-preemption": "true"})
	if !shouldWakeOnHibernautUpdate(baseHib(), annTrigger) {
		t.Fatal("expected trigger-preemption annotation update to wake immediately")
	}

	specChange := baseHib()
	specChange.SetResourceVersion("14")
	specChange.SetGeneration(2)
	if !shouldWakeOnHibernautUpdate(baseHib(), specChange) {
		t.Fatal("expected spec generation bump to wake immediately")
	}

	delChange := baseHib()
	delChange.SetResourceVersion("15")
	nowTS := metav1.Now()
	delChange.SetDeletionTimestamp(&nowTS)
	if !shouldWakeOnHibernautUpdate(baseHib(), delChange) {
		t.Fatal("expected deletionTimestamp set to wake immediately")
	}

	// 4. Node wake filter: suppress heartbeat-only updates, wake on Ready/cordon/label changes.
	oldNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", ResourceVersion: "1", Labels: map[string]string{"k": "v"}},
		Status: corev1.NodeStatus{
			NodeInfo: corev1.NodeSystemInfo{BootID: "b1", KernelVersion: "6.6"},
			Conditions: []corev1.NodeCondition{{
				Type: corev1.NodeReady, Status: corev1.ConditionTrue, LastHeartbeatTime: metav1.NewTime(time.Unix(100, 0)),
			}},
		},
	}
	hbNode := oldNode.DeepCopy()
	hbNode.ResourceVersion = "2"
	hbNode.Status.Conditions[0].LastHeartbeatTime = metav1.NewTime(time.Unix(110, 0))
	if shouldWakeOnNodeUpdate(oldNode, hbNode) {
		t.Fatal("expected kubelet LastHeartbeatTime-only Node update to be suppressed")
	}
	cordonedNode := hbNode.DeepCopy()
	cordonedNode.Spec.Unschedulable = true
	if !shouldWakeOnNodeUpdate(oldNode, cordonedNode) {
		t.Fatal("expected Node cordon to wake immediately")
	}
}

func TestScalePhase1AsyncDeletePoolDedupBackpressureAndShutdown(t *testing.T) {
	if defaultAsyncDeleteWorkers != 16 {
		t.Fatalf("expected defaultAsyncDeleteWorkers == 16, got %d", defaultAsyncDeleteWorkers)
	}
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	gcsCli, _ := newFakeControllerGCS(t, "async-del-bkt", "hibernaut")

	// Gate deletes behind a barrier so we can deterministically test deduplication,
	// bounded-queue backpressure, and clean shutdown on ctx cancel.
	var deleteCalls atomic.Int64
	block := make(chan struct{})
	entered := make(chan struct{}, 32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		deleteCalls.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-block:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()
	gcsCli.BaseURL = srv.URL

	poolCtx, cancelPool := context.WithCancel(context.Background())
	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "async-del-bkt",
		log:         logr.Discard(),
	}
	// Start 1 worker with queue capacity 2 to deterministically exercise backpressure + dedup.
	ctrl.startAsyncDeleteWorkersWithQueue(poolCtx, 1, 2)

	// Task 1 enters worker and blocks on barrier.
	if ok := ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-1001"); !ok {
		t.Fatal("expected task 1 enqueued")
	}
	<-entered
	// Duplicate of in-flight task 1 MUST be deduplicated.
	if ok := ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-1001"); ok {
		t.Fatal("expected duplicate in-flight snapshot delete to be deduplicated")
	}
	// Tasks 2 and 3 fill queue capacity=2.
	if !ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-1002") ||
		!ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-1003") {
		t.Fatal("expected tasks 2 and 3 enqueued in bounded queue")
	}
	// Task 4 hits backpressure (returns false non-blockingly; retried on next sweep).
	if ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-1004") {
		t.Fatal("expected task 4 rejected via non-blocking backpressure when queue is full")
	}

	// Cancel context while task 1 is in-flight and tasks 2 & 3 are queued:
	// WaitAsyncDeletes MUST return cleanly without deadlocking!
	cancelPool()
	close(block)
	doneWait := make(chan struct{})
	go func() {
		ctrl.WaitAsyncDeletes()
		close(doneWait)
	}()
	select {
	case <-doneWait:
	case <-time.After(3 * time.Second):
		t.Fatal("WaitAsyncDeletes deadlocked after context cancellation with buffered tasks")
	}
}

func TestScalePhase1ControllerLatencyHistograms(t *testing.T) {
	resetControllerLatencyHistogramsForTest()
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	ctrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(),
		dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
		log:       logr.Discard(),
	}
	// Run 1 reconcile pass and 1 webhook mutate request.
	ctrl.reconcileWorkloads(ctx)

	rawPod, _ := json.Marshal(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
	})
	revBytes, _ := json.Marshal(admissionv1.AdmissionReview{
		Request: &admissionv1.AdmissionRequest{
			UID:       "req-1",
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		},
	})
	recWH := httptest.NewRecorder()
	ctrl.handleMutatePods(recWH, httptest.NewRequest(http.MethodPost, "/mutate-pods", bytes.NewReader(revBytes)))
	if recWH.Code != http.StatusOK {
		t.Fatalf("expected 200 from handleMutatePods, got %d", recWH.Code)
	}

	recMetrics := httptest.NewRecorder()
	controllerMetricsHandler().ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recMetrics.Body.String()
	for _, needle := range []string{
		"# TYPE hibernaut_controller_reconcile_pass_duration_seconds histogram",
		`hibernaut_controller_reconcile_pass_duration_seconds_bucket{le="1"}`,
		`hibernaut_controller_reconcile_pass_duration_seconds_count 1`,
		"# TYPE hibernaut_controller_webhook_mutate_duration_seconds histogram",
		`hibernaut_controller_webhook_mutate_duration_seconds_bucket{le="0.15"}`,
		`hibernaut_controller_webhook_mutate_duration_seconds_count 1`,
	} {
		if !strings.Contains(body, needle) {
			t.Fatalf("controller /metrics missing %q;\nfull output:\n%s", needle, body)
		}
	}
}

func TestScalePhase1SlimUnoptedOwnerFallsBackToLiveTemplateVerification(t *testing.T) {
	ctx := context.Background()

	// Live unopted-in Job and StatefulSet in apiserver (no hibernaut.gke.io/enabled=true).
	liveJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unopted-job",
			Namespace: "ml-ns",
			UID:       "uid-unopted-job",
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "legit-job-sa",
					Containers:         []corev1.Container{{Name: "worker", Image: "legit-job:v1"}},
				},
			},
		},
	}
	liveSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unopted-sts",
			Namespace: "ml-ns",
			UID:       "uid-unopted-sts",
		},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "legit-sts-sa",
					Containers:         []corev1.Container{{Name: "worker", Image: "legit-sts:v1"}},
				},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(liveJob, liveSTS)
	ctrl := &Controller{
		clientset:    k8sClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}
	tf := ctrl.informerTransformFunc()

	// Populate local informer caches with slimmed unopted-in Job & STS (Template.Spec zeroed).
	slimJobObj, err := tf(liveJob.DeepCopy())
	if err != nil {
		t.Fatalf("slim job transform: %v", err)
	}
	slimJob := slimJobObj.(*batchv1.Job)
	if len(slimJob.Spec.Template.Spec.Containers) != 0 {
		t.Fatalf("expected slimJobForCache to strip unopted-in Job template containers, got %d", len(slimJob.Spec.Template.Spec.Containers))
	}
	slimSTSObj, err := tf(liveSTS.DeepCopy())
	if err != nil {
		t.Fatalf("slim sts transform: %v", err)
	}
	slimSTS := slimSTSObj.(*appsv1.StatefulSet)
	if len(slimSTS.Spec.Template.Spec.Containers) != 0 {
		t.Fatalf("expected slimStatefulSetForCache to strip unopted-in STS template containers, got %d", len(slimSTS.Spec.Template.Spec.Containers))
	}

	jobIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = jobIdx.Add(slimJob)
	stsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = stsIdx.Add(slimSTS)

	ctrl.jobLister = batchlisters.NewJobLister(jobIdx)
	ctrl.jobInformerSynced = func() bool { return true }
	ctrl.stsLister = appslisters.NewStatefulSetLister(stsIdx)
	ctrl.stsInformerSynced = func() bool { return true }
	ctrl.informersSynced.Store(true)

	// 1. Forged Pod claiming ownerRef to unopted-in Job with spoofed SA MUST be rejected.
	forgedJobSAPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "forged-job-sa",
			Namespace: "ml-ns",
			Labels:    map[string]string{labelEnabled: "true", "job-name": "unopted-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "unopted-job",
				UID:                "uid-unopted-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: "attacker-sa",
			Containers:         []corev1.Container{{Name: "worker", Image: "legit-job:v1"}},
		},
	}
	jobTarget, ok := workload.ResolvePodTarget(forgedJobSAPod)
	if !ok {
		t.Fatal("failed to resolve forgedJobSAPod target")
	}
	_, spoofJobSA, err := ctrl.verifyIncomingPodOwnerChain(ctx, jobTarget, forgedJobSAPod, nil)
	if err != nil || !strings.Contains(spoofJobSA, "serviceAccountName") {
		t.Fatalf("expected forged Job SA pod rejected via live Get fallback, got spoof=%q err=%v", spoofJobSA, err)
	}

	// 2. Forged Pod claiming ownerRef to unopted-in Job with spoofed image MUST fail fingerprint check.
	forgedJobImgPod := forgedJobSAPod.DeepCopy()
	forgedJobImgPod.Spec.ServiceAccountName = "legit-job-sa"
	forgedJobImgPod.Spec.Containers[0].Image = "evil-attacker:latest"
	_, spoofJobImg, err := ctrl.verifyIncomingPodOwnerChain(ctx, jobTarget, forgedJobImgPod, nil)
	if err != nil || !strings.Contains(spoofJobImg, "fingerprint") {
		t.Fatalf("expected forged Job image pod rejected via live Get fallback, got spoof=%q err=%v", spoofJobImg, err)
	}

	// 3. Forged Pod claiming ownerRef to unopted-in StatefulSet with spoofed SA / image MUST be rejected.
	forgedSTSPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unopted-sts-0",
			Namespace: "ml-ns",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "unopted-sts",
				UID:                "uid-unopted-sts",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: "attacker-sts-sa",
			Containers:         []corev1.Container{{Name: "worker", Image: "evil-sts:latest"}},
		},
	}
	stsTarget, ok := workload.ResolvePodTarget(forgedSTSPod)
	if !ok {
		t.Fatal("failed to resolve forgedSTSPod target")
	}
	_, spoofSTS, err := ctrl.verifyIncomingPodOwnerChain(ctx, stsTarget, forgedSTSPod, nil)
	if err != nil || !strings.Contains(spoofSTS, "serviceAccountName") {
		t.Fatalf("expected forged STS pod rejected via live Get fallback, got spoof=%q err=%v", spoofSTS, err)
	}

	// 4. Legitimate Pod matching live Job SA + container spec MUST pass.
	legitJobPod := forgedJobSAPod.DeepCopy()
	legitJobPod.Spec.ServiceAccountName = "legit-job-sa"
	uid, spoofLegit, err := ctrl.verifyIncomingPodOwnerChain(ctx, jobTarget, legitJobPod, nil)
	if err != nil || spoofLegit != "" || uid != "uid-unopted-job" {
		t.Fatalf("expected legit Job pod verified, got uid=%q spoof=%q err=%v", uid, spoofLegit, err)
	}
}

type stubSharedInformerSynced struct {
	cache.SharedInformer
	synced bool
}

func (s stubSharedInformerSynced) HasSynced() bool { return s.synced }

type stubHandlerRegistration struct {
	cache.ResourceEventHandlerRegistration
	synced bool
}

func (s stubHandlerRegistration) HasSynced() bool { return s.synced }

func TestScalePhase1KueueEvictionIndexHandlerSyncPerTermIsolationAndNoDuplicateInformer(t *testing.T) {
	// 1. informerAndHandlerSynced MUST gate on BOTH informer store sync AND handler registration sync.
	infSynced := stubSharedInformerSynced{synced: true}
	regNotSynced := stubHandlerRegistration{synced: false}
	regSynced := stubHandlerRegistration{synced: true}
	if informerAndHandlerSynced(infSynced, regNotSynced)() {
		t.Fatal("expected informerAndHandlerSynced false while handler registration is not synced")
	}
	if !informerAndHandlerSynced(infSynced, regSynced)() {
		t.Fatal("expected informerAndHandlerSynced true once both informer and handler registration synced")
	}

	// 2. Per-term eviction index isolation: late callbacks from leader term 1 MUST NOT pollute term 2.
	makeEvWL := func(ns, name, jobName string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta1",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": ns,
				"ownerReferences": []interface{}{
					map[string]interface{}{"kind": "Job", "name": jobName, "uid": "uid-" + jobName},
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"},
				},
			},
		}}
	}
	ctrl := &Controller{
		log:                         logr.Discard(),
		kueueWorkloadInformerSynced: func() bool { return true },
	}
	ctrl.informersSynced.Store(true)
	ctrl.kueueEvictionIdxReady.Store(true)

	term1Idx := &kueueEvictionIndex{}
	term1Handler := ctrl.kueueWorkloadEventHandler(term1Idx)
	ctrl.kueueEvictionIdx = term1Idx

	// Simulate leadership handoff to term 2 with a fresh index instance.
	term2Idx := &kueueEvictionIndex{}
	term2Handler := ctrl.kueueWorkloadEventHandler(term2Idx)
	ctrl.kueueEvictionIdx = term2Idx

	// Stale late delivery from term 1 handler writes only to abandoned term1Idx.
	term1Handler.AddFunc(makeEvWL("ml", "stale-term1-wl", "stale-job"))
	term2Handler.AddFunc(makeEvWL("ml", "live-term2-wl", "live-job"))

	evMap := ctrl.listKueueEvictions(context.Background())
	if evMap["ml/Job/stale-job"].evicted {
		t.Fatalf("stale term-1 eviction leaked into term-2 index: %+v", evMap)
	}
	if !evMap["ml/Job/live-job"].evicted {
		t.Fatalf("expected live term-2 eviction present, got %+v", evMap)
	}

	// 3. probePendingOptionalCRDs dual-version discovery MUST NOT spawn a duplicate Workload informer.
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	var v1beta2Lists, v1beta1Lists atomic.Int64
	dynClient.PrependReactor("list", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
		switch action.GetResource() {
		case kueueWorkloadV1Beta2GVR:
			v1beta2Lists.Add(1)
		case kueueWorkloadV1Beta1GVR:
			v1beta1Lists.Add(1)
		}
		return false, nil, nil
	})
	k8sClient := k8sfake.NewSimpleClientset()
	k8sClient.Resources = []*metav1.APIResourceList{
		{
			GroupVersion: "kueue.x-k8s.io/v1beta2",
			APIResources: []metav1.APIResource{{Name: "workloads", Namespaced: true, Kind: "Workload"}},
		},
		{
			GroupVersion: "kueue.x-k8s.io/v1beta1",
			APIResources: []metav1.APIResource{{Name: "workloads", Namespaced: true, Kind: "Workload"}},
		},
	}

	probeCtx, cancelProbe := context.WithCancel(context.Background())
	defer cancelProbe()
	dynFac := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, 0)
	ctrlProbe := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		dynFactory:          dynFac,
		pendingOptionalGVRs: []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR},
		nowFn:               func() time.Time { return time.Unix(1796001000, 0).UTC() },
		log:                 logr.Discard(),
	}
	ctrlProbe.probePendingOptionalCRDs(probeCtx)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ctrlProbe.informersMu.RLock()
		synced := ctrlProbe.kueueWorkloadInformerSynced
		ctrlProbe.informersMu.RUnlock()
		if synced != nil && synced() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if v1beta2Lists.Load() == 0 {
		t.Fatal("expected v1beta2 Kueue Workload informer to start and list")
	}
	if v1beta1Lists.Load() != 0 {
		t.Fatalf("expected NO duplicate v1beta1 Kueue Workload informer when v1beta2 discovered together, got %d lists", v1beta1Lists.Load())
	}
}

func TestScalePhase1AsyncDeleteExplicitSyncFallbackHalfQueueSweepCapAndWorkerLiveRefAbort(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	gcsCli, _ := newFakeControllerGCS(t, "async-del-bkt", "hibernaut")

	var deletedPrefixesMu sync.Mutex
	deletedPrefixes := make([]string, 0)
	block := make(chan struct{})
	entered := make(chan struct{}, 16)
	var gateSnap atomic.Value
	gateSnap.Store("a1b2-snap-block-1000")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pref := r.URL.Query().Get("prefix")
		if gs, _ := gateSnap.Load().(string); gs != "" && strings.Contains(pref, gs) {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-block:
			case <-r.Context().Done():
				return
			}
		}
		deletedPrefixesMu.Lock()
		deletedPrefixes = append(deletedPrefixes, pref)
		deletedPrefixesMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()
	gcsCli.BaseURL = srv.URL

	// 1. Explicit "all|" delete MUST fall back synchronously when queue is full (never silently dropped).
	poolCtx, cancelPool := context.WithCancel(context.Background())
	defer cancelPool()
	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "async-del-bkt",
		log:         logr.Discard(),
	}
	ctrl.startAsyncDeleteWorkersWithQueue(poolCtx, 1, 1)

	if !ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-block-1000") {
		t.Fatal("expected blocking task enqueued")
	}
	<-entered
	if !ctrl.enqueueAsyncBucketSnapshotDelete(poolCtx, "async-del-bkt", "ml", "a1b2-snap-fill-1001") {
		t.Fatal("expected queue-fill task enqueued")
	}

	// Queue is now full (1 running, 1 buffered in cap=1). Explicit enqueueAsyncSnapshotDelete MUST NOT drop.
	ctrl.enqueueAsyncSnapshotDelete(poolCtx, "ml", "a1b2-snap-explicit-1002")
	deletedPrefixesMu.Lock()
	foundExplicit := false
	for _, p := range deletedPrefixes {
		if strings.Contains(p, "a1b2-snap-explicit-1002") {
			foundExplicit = true
			break
		}
	}
	deletedPrefixesMu.Unlock()
	if !foundExplicit {
		t.Fatalf("expected explicit all| delete to execute via synchronous fallback when queue full; saw prefixes=%v", deletedPrefixes)
	}
	close(block)
	ctrl.WaitAsyncDeletes()

	// 2. Worker live-reference TOCTOU re-check MUST abort queued orphan deletion if CR now references snapID.
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	liveCR := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]interface{}{"name": "hib-live", "namespace": "ml"},
		"status":     map[string]interface{}{"lastSnapshotID": "a1b2-snap-revived-1003"},
	}}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, liveCR)
	ctrlTOCTOU := &Controller{
		dynClient:   dynClient,
		gcsClient:   gcsCli,
		localBucket: "async-del-bkt",
		log:         logr.Discard(),
	}
	gateSnap.Store("")
	deletedPrefixesMu.Lock()
	deletedPrefixes = nil
	deletedPrefixesMu.Unlock()

	toctouCtx, cancelTOCTOU := context.WithCancel(context.Background())
	defer cancelTOCTOU()
	ctrlTOCTOU.startAsyncDeleteWorkersWithQueue(toctouCtx, 1, 4)
	if !ctrlTOCTOU.enqueueAsyncBucketSnapshotDelete(toctouCtx, "async-del-bkt", "ml", "a1b2-snap-revived-1003") {
		t.Fatal("expected orphan task enqueued")
	}
	ctrlTOCTOU.WaitAsyncDeletes()
	deletedPrefixesMu.Lock()
	revivedDeleted := false
	for _, p := range deletedPrefixes {
		if strings.Contains(p, "a1b2-snap-revived-1003") {
			revivedDeleted = true
		}
	}
	deletedPrefixesMu.Unlock()
	if revivedDeleted {
		t.Fatalf("expected worker live-ref re-check to abort deletion of revived snapshot, but GCS saw %v", deletedPrefixes)
	}

	// 3. sweepOrphanSnapshots MUST cap enqueues to at most half the queue capacity per sweep.
	// With queueSize=4 (maxSweepEnqueues=2) and 6 eligible orphan snapshots, only 2 are enqueued.
	now := time.Unix(1796005000, 0).UTC()
	sweepGCS, sweepSrv := newFakeControllerGCS(t, "sweep-bkt", "hibernaut")
	orphanIDs := make([]string, 0, 6)
	for i := 0; i < 6; i++ {
		snapID := fmt.Sprintf("a1b2-snap-orphan%d-1796000000", i)
		orphanIDs = append(orphanIDs, snapID)
		seedCommittedSnapshotInFakeGCS(t, sweepGCS, "ml", snapID, "trainer")
	}

	sweepCtx, cancelSweep := context.WithCancel(context.Background())
	defer cancelSweep()
	ctrlSweep := &Controller{
		gcsClient:           sweepGCS,
		localBucket:         "sweep-bkt",
		orphanSweepGraceSec: 300,
		nowFn:               func() time.Time { return now },
		log:                 logr.Discard(),
	}
	ctrlSweep.startAsyncDeleteWorkersWithQueue(sweepCtx, 1, 4)
	ctrlSweep.sweepOrphanSnapshots(sweepCtx, map[string]bool{})
	ctrlSweep.WaitAsyncDeletes()
	deletedCount := 0
	for _, snapID := range orphanIDs {
		if !sweepSrv.hasSnapshotIndex("sweep-bkt", "hibernaut", "ml", snapID, "trainer") {
			deletedCount++
		}
	}
	if deletedCount != 2 {
		t.Fatalf("expected half-queue sweep cap (queue=4 -> cap=2) to delete 2 of 6 orphans, deleted %d", deletedCount)
	}
}

type failingByIndexIndexer struct {
	cache.Indexer
	err error
}

func (f failingByIndexIndexer) ByIndex(indexName, indexedValue string) ([]interface{}, error) {
	return nil, f.err
}

func TestScalePhase1DisownedPodInformerUnsyncedAndErrorFailClosed(t *testing.T) {
	ctx := context.Background()
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	disownedIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})

	// 1. listPodsForMigrationFromCacheOnly returns (nil, false) when disownedIndexer is unsynced.
	ctrl := &Controller{
		podIndexer:                podIdx,
		podLister:                 corelisters.NewPodLister(podIdx),
		podInformerSynced:         func() bool { return true },
		disownedPodIndexer:        disownedIdx,
		disownedPodLister:         corelisters.NewPodLister(disownedIdx),
		disownedPodInformerSynced: func() bool { return false },
		log:                       logr.Discard(),
	}
	ctrl.informersSynced.Store(true)
	if pods, ok := ctrl.listPodsForMigrationFromCacheOnly("ml", "mig-1"); ok || pods != nil {
		t.Fatalf("expected (nil, false) when disownedPodInformer is unsynced, got pods=%v ok=%v", pods, ok)
	}

	// 2. listPodsForMigrationFromCacheOnly returns (nil, false) when disownedIndexer.ByIndex errors.
	ctrl.disownedPodInformerSynced = func() bool { return true }
	ctrl.disownedPodIndexer = failingByIndexIndexer{Indexer: disownedIdx, err: fmt.Errorf("index corrupted")}
	if pods, ok := ctrl.listPodsForMigrationFromCacheOnly("ml", "mig-1"); ok || pods != nil {
		t.Fatalf("expected (nil, false) when disownedPodIndexer.ByIndex errors, got pods=%v ok=%v", pods, ok)
	}

	// 3. podNonceAlreadyPersisted falls through to live API when disownedPodLister is unsynced.
	liveDisowned := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "disowned-live-nonce",
			Namespace: "ml",
			Labels:    map[string]string{workload.LabelMigration: "mig-1"},
			Annotations: map[string]string{
				internalauth.AnnPrestopNonce: "nonce-in-disowned-pod",
			},
		},
	}
	ctrl.clientset = k8sfake.NewSimpleClientset(liveDisowned)
	ctrl.disownedPodInformerSynced = func() bool { return false }
	if !ctrl.podNonceAlreadyPersisted(ctx, "ml", "other-pod", "nonce-in-disowned-pod") {
		t.Fatal("expected podNonceAlreadyPersisted to fall through to live API when disownedPodLister is unsynced")
	}
}

func TestSlimPodSpecForCachePreservesResourceClaims(t *testing.T) {
	tmpl := "mrdma-nic-tmpl"
	spec := corev1.PodSpec{
		ResourceClaims: []corev1.PodResourceClaim{
			{Name: "nic-0", ResourceClaimTemplateName: &tmpl},
		},
	}
	slimmed := slimPodSpecForCache(spec)
	if len(slimmed.ResourceClaims) != 1 || slimmed.ResourceClaims[0].Name != "nic-0" ||
		slimmed.ResourceClaims[0].ResourceClaimTemplateName == nil ||
		*slimmed.ResourceClaims[0].ResourceClaimTemplateName != tmpl {
		t.Fatalf("expected slimPodSpecForCache to preserve ResourceClaims, got %+v", slimmed.ResourceClaims)
	}
}
