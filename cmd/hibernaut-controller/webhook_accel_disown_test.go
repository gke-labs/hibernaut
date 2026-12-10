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
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAdmissionBypassAndPerContainerHibernautTmpIsolation(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	roJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ro-multi-job",
			Namespace: "default",
			UID:       "uid-ro-multi-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(roJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		log:            logr.Discard(),
	}

	makeBasePod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				Labels: map[string]string{
					labelEnabled:                   "true",
					"batch.kubernetes.io/job-name": "ro-multi-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "ro-multi-job",
					UID:                "uid-ro-multi-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				ServiceAccountName: "trainer-sa",
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch:2.5",
					Command: []string{"python3", "train.py"},
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
					},
				}},
			},
		}
	}

	// 1. User Pod mounting /etc/ld.so.conf.d must bypass fail-open at admission.
	ldConfPod := makeBasePod("ldconf-pod")
	ldConfPod.Spec.Volumes = []corev1.Volume{{
		Name:         "ldconf-vol",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}
	ldConfPod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
		Name:      "ldconf-vol",
		MountPath: "/etc/ld.so.conf.d",
	}}
	rawLD, _ := json.Marshal(ldConfPod)
	respLD := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-ldconf",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawLD},
	})
	if !respLD.Allowed {
		t.Fatalf("expected /etc/ld.so.conf.d pod to bypass fail-open, got denied: %+v", respLD.Result)
	}
	patchedLD := applyAdmissionPodPatchForTest(t, ldConfPod, respLD.Patch)
	if patchedLD.Annotations[workload.AnnotationBypassed] != "true" || patchedLD.Annotations["hibernaut.gke.io/injected"] != "" {
		t.Fatalf("expected /etc/ld.so.conf.d pod to carry bypassed=true without injected=true, got annotations=%+v", patchedLD.Annotations)
	}

	// 2. User Pod mounting emptyDir at /tmp (and spoofed hibernaut-tmp on unmutated CREATE) must bypass fail-open.
	for _, volName := range []string{"user-tmp", "hibernaut-tmp"} {
		userTmpPod := makeBasePod("usertmp-" + volName)
		userTmpPod.Spec.Volumes = []corev1.Volume{{
			Name:         volName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		}}
		userTmpPod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
			ReadOnlyRootFilesystem: ptr.To(true),
		}
		userTmpPod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
			Name:      volName,
			MountPath: "/tmp",
		}}
		rawTmp, _ := json.Marshal(userTmpPod)
		respTmp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       types.UID("req-tmp-" + volName),
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawTmp},
		})
		if !respTmp.Allowed {
			t.Fatalf("expected user /tmp mount (%s) to bypass fail-open, got denied: %+v", volName, respTmp.Result)
		}
		patchedTmp := applyAdmissionPodPatchForTest(t, userTmpPod, respTmp.Patch)
		if patchedTmp.Annotations[workload.AnnotationBypassed] != "true" || patchedTmp.Annotations["hibernaut.gke.io/injected"] != "" {
			t.Fatalf("expected user /tmp mount (%s) to be bypassed unmutated, got annotations=%+v", volName, patchedTmp.Annotations)
		}
	}

	// 3. Multi-container readOnlyRootFilesystem=true GPU Pod with harmless /etc/ssl/certs mount:
	// must inject isolated per-container hibernaut-tmp / hibernaut-tmp-1 volumes, NOT falsely bypass on
	// agent/reconcile/Pass-2 check, and preserve ComputePodSpecFingerprint invariance.
	multiRO := makeBasePod("ro-multi-pod-0")
	multiRO.Spec.Volumes = []corev1.Volume{{
		Name: "ca-certs",
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "corp-ca"}},
		},
	}}
	multiRO.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
		ReadOnlyRootFilesystem: ptr.To(true),
	}
	multiRO.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
		Name:      "ca-certs",
		MountPath: "/etc/ssl/certs",
		ReadOnly:  true,
	}}
	multiRO.Spec.Containers = append(multiRO.Spec.Containers, corev1.Container{
		Name:    "log-sidecar",
		Image:   "busybox:1.36",
		Command: []string{"/bin/sh", "-c", "sleep 3600"},
		SecurityContext: &corev1.SecurityContext{
			ReadOnlyRootFilesystem: ptr.To(true),
		},
	})

	fpBefore := workload.ComputePodSpecFingerprint(workload.KindJob, &multiRO.Spec)
	rawMulti, _ := json.Marshal(multiRO)
	respMulti := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-multi-ro",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawMulti},
	})
	if !respMulti.Allowed || len(respMulti.Patch) == 0 {
		t.Fatalf("expected multi-container readOnlyRootFilesystem pod with /etc/ssl/certs to be admitted with mutation, got allowed=%v result=%+v", respMulti.Allowed, respMulti.Result)
	}
	mutatedMulti := applyAdmissionPodPatchForTest(t, multiRO, respMulti.Patch)
	if mutatedMulti.Annotations["hibernaut.gke.io/injected"] != "true" || mutatedMulti.Annotations[workload.AnnotationBypassed] != "" {
		t.Fatalf("expected injected=true without bypassed, got annotations=%+v", mutatedMulti.Annotations)
	}

	var c0TmpVol, c1TmpVol, c0WorkVol, c1WorkVol string
	for _, vm := range mutatedMulti.Spec.Containers[0].VolumeMounts {
		if vm.MountPath == "/tmp" {
			c0TmpVol = vm.Name
		}
		if vm.MountPath == "/var/criu-work" {
			c0WorkVol = vm.Name
		}
	}
	for _, vm := range mutatedMulti.Spec.Containers[1].VolumeMounts {
		if vm.MountPath == "/tmp" {
			c1TmpVol = vm.Name
		}
		if vm.MountPath == "/var/criu-work" {
			c1WorkVol = vm.Name
		}
	}
	if c0TmpVol != "hibernaut-tmp" || c1TmpVol != "hibernaut-tmp-1" || c0TmpVol == c1TmpVol {
		t.Fatalf("expected isolated per-container /tmp volumes (hibernaut-tmp vs hibernaut-tmp-1), got c0=%q c1=%q", c0TmpVol, c1TmpVol)
	}
	if c0WorkVol != "hibernaut-criu-work" || c1WorkVol != "hibernaut-criu-work-1" {
		t.Fatalf("expected isolated per-container /var/criu-work volumes, got c0=%q c1=%q", c0WorkVol, c1WorkVol)
	}

	// Runtime / reconcile check on already-mutated Pod must NOT falsely bypass.
	if bypass, reason := workload.PodRequiresSecurityBypass(mutatedMulti); bypass {
		t.Fatalf("mutated multi-container readOnlyRootFilesystem pod falsely triggered PodRequiresSecurityBypass: %q", reason)
	}

	// Pass-2 reinvocation on already-mutated Pod must NOT falsely bypass either.
	rawPass2, _ := json.Marshal(mutatedMulti)
	respPass2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-multi-ro-pass2",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPass2},
	})
	if !respPass2.Allowed {
		t.Fatalf("Pass-2 reinvocation failed: %+v", respPass2.Result)
	}
	mutatedPass2 := applyAdmissionPodPatchForTest(t, mutatedMulti, respPass2.Patch)
	if mutatedPass2.Annotations[workload.AnnotationBypassed] != "" || mutatedPass2.Annotations["hibernaut.gke.io/injected"] != "true" {
		t.Fatalf("Pass-2 reinvocation falsely bypassed mutated readOnlyRootFilesystem pod: annotations=%+v", mutatedPass2.Annotations)
	}

	fpAfter := workload.ComputePodSpecFingerprint(workload.KindJob, &mutatedPass2.Spec)
	if fpBefore == "" || fpBefore != fpAfter {
		t.Fatalf("ComputePodSpecFingerprint drifted after per-container hibernaut-tmp* injection: before=%q after=%q", fpBefore, fpAfter)
	}
}

func TestKueueEvictedInProgressSnapshotGuard(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	gcsCli, _ := newFakeControllerGCS(t, "ctl1-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true

	curNow := time.Date(2026, 11, 12, 2, 0, 0, 0, time.UTC)
	inProgSnap := workload.FormatShardedSnapshotID("kueue-job-0", curNow)
	committedSnap := inProgSnap

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kueue-job",
			Namespace: "default",
			UID:       "uid-kueue-job",
			Labels: map[string]string{
				labelEnabled:                        "true",
				workload.LabelKueueQueueName:        "user-queue",
				workload.LabelKueuePrebuiltWorkload: "job-kueue-job-123",
			},
		},
		Spec: batchv1.JobSpec{
			Suspend:     ptr.To(true),
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						labelEnabled:                 "true",
						workload.LabelKueueQueueName: "user-queue",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Command:   []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
					}},
				},
			},
		},
	}

	delTS := metav1.NewTime(curNow.Add(-5 * time.Second))
	sourcePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "kueue-job-0",
			Namespace:         "default",
			UID:               "uid-source-pod",
			DeletionTimestamp: &delTS,
			Finalizers:        []string{"test/hold-terminating"},
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelMigration:        "kueue-job",
				"batch.kubernetes.io/job-name": "kueue-job",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected":       "true",
				"hibernaut.gke.io/migration-name": "kueue-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "kueue-job",
				UID:                "uid-kueue-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-a",
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.5",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "kueue-job",
				"namespace":  "default",
				"uid":        "uid-sm-kueue-job",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "kueue-job",
				"logicalKey":     "default/kueue-job",
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":                    "Resumed",
				"activePod":                "kueue-job-0",
				"currentNode":              "gpu-node-a",
				"inProgressSnapshotID":     inProgSnap,
				"inProgressSnapshotBucket": "ctl1-bkt",
				"captureStartedAt":         curNow.Add(-5 * time.Second).UTC().Format(time.RFC3339),
				"captureDeadline":          curNow.Add(150 * time.Second).UTC().Format(time.RFC3339),
			},
		},
	}

	gpuNodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-a"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(job, sourcePod, gpuNodeA)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsCli,
		stateBucketExplicit: true,
		localBucket:         "ctl1-bkt",
		storageURI:          "gs://ctl1-bkt/hibernaut",
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	// Pass 1: Source Pod is terminating while inProgressSnapshotID != "" and KueueEvicted == true.
	ctrl.reconcileWorkloads(ctx)

	gotSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after Pass 1: %v", err)
	}
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	gotEvicted, _, _ := unstructured.NestedBool(gotSM.Object, "status", "kueueEvicted")
	gotInProg, _, _ := unstructured.NestedString(gotSM.Object, "status", "inProgressSnapshotID")
	gotColdCount, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "coldRestartCount")
	if gotPhase != "Snapshotting" || !gotEvicted || gotInProg != inProgSnap || gotColdCount != 0 {
		t.Fatalf("Pass 1: expected phase=Snapshotting kueueEvicted=true inProgressSnapshotID=%q coldRestartCount=0, got phase=%q evicted=%v inProg=%q cold=%d",
			inProgSnap, gotPhase, gotEvicted, gotInProg, gotColdCount)
	}

	// Pass 2: Source Pod is already gone (criu dump killed PID 1 and Pod exited/disappeared before agent commit completes).
	if err := k8sClient.CoreV1().Pods("default").Delete(ctx, "kueue-job-0", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("Delete sourcePod: %v", err)
	}
	curNow = curNow.Add(10 * time.Second)
	ctrl.reconcileWorkloads(ctx)

	gotSM2, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after Pass 2 (source pod gone, capture still within deadline): %v", err)
	}
	gotPhase2, _, _ := unstructured.NestedString(gotSM2.Object, "status", "phase")
	gotInProg2, _, _ := unstructured.NestedString(gotSM2.Object, "status", "inProgressSnapshotID")
	gotColdCount2, _, _ := unstructured.NestedInt64(gotSM2.Object, "status", "coldRestartCount")
	if gotPhase2 != "Snapshotting" || gotInProg2 != inProgSnap || gotColdCount2 != 0 {
		t.Fatalf("Pass 2: expected capture held in Snapshotting with inProgressSnapshotID=%q and coldRestartCount=0 while agent commits, got phase=%q inProg=%q cold=%d",
			inProgSnap, gotPhase2, gotInProg2, gotColdCount2)
	}
	if len(gotSM2.GetFinalizers()) == 0 {
		t.Fatal("Pass 2: expected Hibernaut finalizer to remain intact while inProgressSnapshotID is active")
	}

	// Pass 3: Agent commits the checkpoint (clears inProgressSnapshotID, sets lastSnapshotID and phase=Migrating).
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", committedSnap, "trainer")
	commitCopy := gotSM2.DeepCopy()
	_ = unstructured.SetNestedField(commitCopy.Object, "", "status", "inProgressSnapshotID")
	_ = unstructured.SetNestedField(commitCopy.Object, "", "status", "inProgressSnapshotBucket")
	_ = unstructured.SetNestedField(commitCopy.Object, committedSnap, "status", "lastSnapshotID")
	_ = unstructured.SetNestedField(commitCopy.Object, "ctl1-bkt", "status", "snapshotBucket")
	_ = unstructured.SetNestedField(commitCopy.Object, "Migrating", "status", "phase")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, commitCopy, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("simulate agent commit UpdateStatus: %v", err)
	}

	curNow = curNow.Add(2 * time.Second)
	ctrl.reconcileWorkloads(ctx)

	gotSM3, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after Pass 3 (post-commit): %v", err)
	}
	gotPhase3, _, _ := unstructured.NestedString(gotSM3.Object, "status", "phase")
	gotLastSnap3, _, _ := unstructured.NestedString(gotSM3.Object, "status", "lastSnapshotID")
	gotCurNode3, _, _ := unstructured.NestedString(gotSM3.Object, "status", "currentNode")
	if gotPhase3 != "Suspended" || gotLastSnap3 != committedSnap || gotCurNode3 != "" {
		t.Fatalf("Pass 3: expected clean transition to phase=Suspended with lastSnapshotID=%q and cleared currentNode, got phase=%q lastSnap=%q currentNode=%q",
			committedSnap, gotPhase3, gotLastSnap3, gotCurNode3)
	}

	// Pass 4: Kueue re-admits the Job (spec.suspend=false) -> transitions cleanly to Migrating preserving committedSnap.
	jobUnsuspended := job.DeepCopy()
	jobUnsuspended.Spec.Suspend = ptr.To(false)
	if _, err := k8sClient.BatchV1().Jobs("default").Update(ctx, jobUnsuspended, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("unsuspend Job: %v", err)
	}
	curNow = curNow.Add(2 * time.Second)
	ctrl.reconcileWorkloads(ctx)

	gotSM4, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after re-admission: %v", err)
	}
	gotPhase4, _, _ := unstructured.NestedString(gotSM4.Object, "status", "phase")
	gotLastSnap4, _, _ := unstructured.NestedString(gotSM4.Object, "status", "lastSnapshotID")
	gotEvicted4, _, _ := unstructured.NestedBool(gotSM4.Object, "status", "kueueEvicted")
	if gotPhase4 != "Migrating" || gotLastSnap4 != committedSnap || gotEvicted4 {
		t.Fatalf("Pass 4: expected phase=Migrating kueueEvicted=false lastSnapshotID=%q, got phase=%q evicted=%v lastSnap=%q",
			committedSnap, gotPhase4, gotEvicted4, gotLastSnap4)
	}
}

func TestHydrationExponentialBackoffAndBoundedOrphanSweep(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	baseGCS, _ := newFakeControllerGCS(t, "ctl2-bkt", "hibernaut")
	baseGCS.NamespaceIsolation = true
	parsedBaseURL, err := url.Parse(baseGCS.BaseURL)
	if err != nil {
		t.Fatalf("url.Parse: %v", err)
	}
	revProxy := httputil.NewSingleHostReverseProxy(parsedBaseURL)

	var failState atomic.Bool
	failState.Store(true)
	var stateCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "state.json") || strings.Contains(r.URL.RawQuery, "state.json") {
			stateCalls.Add(1)
			if failState.Load() {
				http.Error(w, "simulated GCS outage", http.StatusServiceUnavailable)
				return
			}
		}
		revProxy.ServeHTTP(w, r)
	}))
	defer srv.Close()

	gcsCli := gcsstore.NewClient("ctl2-bkt", "hibernaut")
	gcsCli.RequireSignedManifests = false
	gcsCli.BaseURL = srv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:      "trainer",
			Image:     "pytorch:2.5",
			Command:   []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
		}},
	}
	jobA := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backoff-job-a",
			Namespace: "default",
			UID:       "uid-backoff-a",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       podSpec,
			},
		},
	}
	jobB := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backoff-job-b",
			Namespace: "default",
			UID:       "uid-backoff-b",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       podSpec,
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(jobA, jobB)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	curNow := time.Date(2026, 11, 12, 3, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsCli,
		stateBucketExplicit: true,
		localBucket:         "ctl2-bkt",
		storageURI:          "gs://ctl2-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	// Pass 1 at t=0: both jobA and jobB attempt hydration once (2 calls total), entering 2s backoff.
	ctrl.reconcileWorkloads(ctx)
	if got := stateCalls.Load(); got != 2 {
		t.Fatalf("t=0: expected 2 state.json calls (1 per job), got %d", got)
	}

	// Pass 2 at t=+1s (within 2s backoff): 0 new GCS calls!
	curNow = curNow.Add(1 * time.Second)
	ctrl.reconcileWorkloads(ctx)
	if got := stateCalls.Load(); got != 2 {
		t.Fatalf("t=+1s: expected 0 state.json calls within 2s negative backoff, got total=%d", got)
	}

	// Delete jobB and verify deletion prunes jobB's backoff entry while jobA retries at +2.1s -> 4s backoff.
	if err := k8sClient.BatchV1().Jobs("default").Delete(ctx, "backoff-job-b", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete jobB: %v", err)
	}
	curNow = curNow.Add(1100 * time.Millisecond) // t=+2.1s
	ctrl.reconcileWorkloads(ctx)
	if got := stateCalls.Load(); got != 3 {
		t.Fatalf("t=+2.1s: expected exactly 1 retry call for jobA (total 3), got %d", got)
	}
	ctrl.hydrationBackoffMu.Lock()
	_, hasPrunedB := ctrl.hydrationBackoff["default/backoff-job-b"]
	entryA := ctrl.hydrationBackoff["default/backoff-job-a"]
	ctrl.hydrationBackoffMu.Unlock()
	if hasPrunedB {
		t.Fatal("expected deleted workload default/backoff-job-b to be pruned from hydrationBackoff")
	}
	if wantNext := curNow.Add(4 * time.Second); !entryA.nextRetry.Equal(wantNext) {
		t.Fatalf("expected second failure backoff=4s (nextRetry=%v), got %v", wantNext, entryA.nextRetry)
	}

	// Walk remaining exponential steps on jobA: 4s -> 8s -> 16s -> 30s -> 30s cap.
	for _, wantDelay := range []time.Duration{8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second} {
		beforeCalls := stateCalls.Load()
		// Mid-window check: zero GCS calls before nextRetry.
		curNow = entryA.nextRetry.Add(-500 * time.Millisecond)
		ctrl.reconcileWorkloads(ctx)
		if got := stateCalls.Load(); got != beforeCalls {
			t.Fatalf("mid-window before %s step: expected no GCS call, got %d -> %d", wantDelay, beforeCalls, got)
		}
		// Expiry check: exactly 1 GCS call, advancing backoff to wantDelay.
		curNow = entryA.nextRetry.Add(100 * time.Millisecond)
		ctrl.reconcileWorkloads(ctx)
		if got := stateCalls.Load(); got != beforeCalls+1 {
			t.Fatalf("at expiry for %s step: expected +1 GCS call, got %d -> %d", wantDelay, beforeCalls, got)
		}
		ctrl.hydrationBackoffMu.Lock()
		entryA = ctrl.hydrationBackoff["default/backoff-job-a"]
		ctrl.hydrationBackoffMu.Unlock()
		if gotDelay := entryA.nextRetry.Sub(curNow); gotDelay != wantDelay {
			t.Fatalf("expected exponential backoff delay %s, got %s", wantDelay, gotDelay)
		}
	}

	// Webhook admission signal during active 30s reconcile backoff must bypass/clear backoff immediately!
	failState.Store(false)
	curNow = curNow.Add(1 * time.Second) // 29s still remaining on reconcile backoff
	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backoff-job-a-0",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "backoff-job-a",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "backoff-job-a",
				UID:                "uid-backoff-a",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawPodA, _ := json.Marshal(podA)
	respWebhook := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-webhook-bypass-backoff",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPodA},
	})
	if !respWebhook.Allowed {
		t.Fatalf("expected webhook admission to bypass reconcile negative backoff immediately once GCS recovered, got: %+v", respWebhook.Result)
	}
	ctrl.hydrationBackoffMu.Lock()
	_, stillBackedOff := ctrl.hydrationBackoff["default/backoff-job-a"]
	ctrl.hydrationBackoffMu.Unlock()
	if stillBackedOff {
		t.Fatal("expected webhook admission / successful LoadWorkloadState to clear negative backoff entry")
	}

	// Part B: Bounded sweepOrphanSnapshots timeout (HIBERNAUT_ORPHAN_SWEEP_TIMEOUT) against a hanging HTTP server.
	t.Setenv("HIBERNAUT_ORPHAN_SWEEP_TIMEOUT", "120ms")
	hangSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer hangSrv.Close()

	hangGCS := gcsstore.NewClient("hang-bkt", "hibernaut")
	hangGCS.BaseURL = hangSrv.URL
	hangGCS.NamespaceIsolation = true
	hangGCS.RetryMaxAttempts = 1

	hangCtrl := &Controller{
		clientset:   k8sClient,
		dynClient:   dynClient,
		gcsClient:   hangGCS,
		localBucket: "hang-bkt",
		storageURI:  "gs://hang-bkt/hibernaut",
		log:         logr.Discard(),
	}
	start := time.Now()
	hangCtrl.sweepOrphanSnapshots(ctx, map[string]bool{})
	elapsed := time.Since(start)
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("expected sweepOrphanSnapshots to abort near HIBERNAUT_ORPHAN_SWEEP_TIMEOUT=120ms, took %s", elapsed)
	}
}

func TestWebhookFailClosedOnTransientApiserverGetErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	gcsCli, _ := newFakeControllerGCS(t, "ctl3-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true

	snapID := workload.FormatShardedSnapshotID("ctl3-job-0", time.Unix(1798000100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapID, "trainer")

	for _, fbPolicy := range []string{workload.FallbackColdRestart, workload.FallbackFail} {
		for _, errCode := range []string{"429", "500"} {
			for _, stage := range []string{"initial-get", "retry-reget"} {
				tcName := fmt.Sprintf("policy=%s_code=%s_stage=%s", fbPolicy, errCode, stage)
				t.Run(tcName, func(t *testing.T) {
					job := &batchv1.Job{
						ObjectMeta: metav1.ObjectMeta{
							Name:      "ctl3-job",
							Namespace: "default",
							UID:       "uid-ctl3-job",
							Labels:    map[string]string{labelEnabled: "true"},
						},
					}
					sm := &unstructured.Unstructured{
						Object: map[string]interface{}{
							"apiVersion": "hibernaut.gke.io/v1alpha1",
							"kind":       "Hibernaut",
							"metadata": map[string]interface{}{
								"name":      "ctl3-job",
								"namespace": "default",
								"uid":       "uid-sm-ctl3",
								"ownerReferences": []interface{}{
									map[string]interface{}{
										"apiVersion":         "batch/v1",
										"kind":               "Job",
										"name":               "ctl3-job",
										"uid":                "uid-ctl3-job",
										"controller":         true,
										"blockOwnerDeletion": true,
									},
								},
							},
							"spec": map[string]interface{}{
								"workloadKind":   "Job",
								"workloadName":   "ctl3-job",
								"logicalKey":     "default/ctl3-job",
								"fallbackPolicy": fbPolicy,
							},
							"status": map[string]interface{}{
								"phase":          "Migrating",
								"lastSnapshotID": snapID,
								"snapshotBucket": "ctl3-bkt",
								"containerName":  "trainer",
							},
						},
					}

					scheme, listKinds := newAdmissionFencingDynamicScheme(t)
					k8sClient := k8sfake.NewSimpleClientset(job)
					dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)

					var getCount atomic.Int32
					dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
						callNum := getCount.Add(1)
						shouldFail := (stage == "initial-get" && callNum == 1) || (stage == "retry-reget" && callNum >= 2)
						if !shouldFail {
							return false, nil, nil
						}
						gr := schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}
						if errCode == "429" {
							return true, nil, apierrors.NewTooManyRequests("apiserver throttled Hibernaut Get", 1)
						}
						return true, nil, apierrors.NewInternalError(fmt.Errorf("etcd leader election blip on %s", gr.String()))
					})

					ctrl := &Controller{
						clientset:      k8sClient,
						dynClient:      dynClient,
						gcsClient:      gcsCli,
						localBucket:    "ctl3-bkt",
						storageURI:     "gs://ctl3-bkt/hibernaut",
						prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
						log:            logr.Discard(),
					}

					pod := &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{
							Name:        "ctl3-job-0",
							Namespace:   "default",
							Labels:      map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "ctl3-job"},
							Annotations: map[string]string{workload.AnnotationFallbackPolicy: fbPolicy},
							OwnerReferences: []metav1.OwnerReference{{
								APIVersion:         "batch/v1",
								Kind:               "Job",
								Name:               "ctl3-job",
								UID:                "uid-ctl3-job",
								Controller:         ptr.To(true),
								BlockOwnerDeletion: ptr.To(true),
							}},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{
								Name:      "trainer",
								Image:     "pytorch:2.5",
								Command:   []string{"python3", "train.py"},
								Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
							}},
						},
					}
					rawPod, _ := json.Marshal(pod)
					resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
						UID:       types.UID("req-" + tcName),
						Namespace: "default",
						Operation: admissionv1.Create,
						Object:    runtime.RawExtension{Raw: rawPod},
					})
					if resp.Allowed {
						t.Fatalf("%s: expected fail-closed Allowed=false (0 cold step-0 admissions!), got Allowed=true patch=%s", tcName, string(resp.Patch))
					}
					if resp.Result == nil || resp.Result.Code != http.StatusInternalServerError || resp.Result.Reason != metav1.StatusReasonInternalError {
						t.Fatalf("%s: expected HTTP 500 InternalError, got %+v", tcName, resp.Result)
					}
				})
			}
		}
	}
}

func TestIncompatibleAcceleratorFallbackPendingTimeout(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	t.Setenv("HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT", "15s")

	for _, fbPolicy := range []string{workload.FallbackColdRestart, workload.FallbackFail} {
		t.Run("policy_"+fbPolicy, func(t *testing.T) {
			gcsCli, _ := newFakeControllerGCS(t, "rt6-bkt", "hibernaut")
			gcsCli.NamespaceIsolation = true

			curNow := time.Date(2026, 11, 12, 4, 0, 0, 0, time.UTC)
			snapID := workload.FormatShardedSnapshotID("mixed-gpu-job-0", curNow.Add(-1*time.Minute))
			seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapID, "trainer")

			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "mixed-gpu-job",
					Namespace:   "default",
					UID:         "uid-mixed-gpu-job",
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{workload.AnnotationFallbackPolicy: fbPolicy},
				},
				Spec: batchv1.JobSpec{
					Parallelism: ptr.To(int32(1)),
					Completions: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels:      map[string]string{labelEnabled: "true"},
							Annotations: map[string]string{workload.AnnotationFallbackPolicy: fbPolicy},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{
								Name:    "trainer",
								Image:   "pytorch:2.5",
								Command: []string{"python3", "train.py"},
								Resources: corev1.ResourceRequirements{
									Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
								},
							}},
						},
					},
				},
			}

			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":       "mixed-gpu-job",
						"namespace":  "default",
						"uid":        "uid-sm-mixed-gpu",
						"finalizers": []interface{}{gcFinalizer},
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"apiVersion":         "batch/v1",
								"kind":               "Job",
								"name":               "mixed-gpu-job",
								"uid":                "uid-mixed-gpu-job",
								"controller":         true,
								"blockOwnerDeletion": true,
							},
						},
					},
					"spec": map[string]interface{}{
						"workloadKind":   "Job",
						"workloadName":   "mixed-gpu-job",
						"logicalKey":     "default/mixed-gpu-job",
						"fallbackPolicy": fbPolicy,
					},
					"status": map[string]interface{}{
						"phase":                    "Migrating",
						"lastSnapshotID":           snapID,
						"snapshotBucket":           "rt6-bkt",
						"containerName":            "trainer",
						"targetAccelerator":        "nvidia-l4",
						"incompatibleAccelerators": []interface{}{"nvidia-rtx-pro-6000"},
						"incompatibleRestoreNodes": []interface{}{"gke-rtx-node-1"},
					},
				},
			}

			scheme, listKinds := newAdmissionFencingDynamicScheme(t)
			k8sClient := k8sfake.NewSimpleClientset(job)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
			ctrl := &Controller{
				clientset:           k8sClient,
				dynClient:           dynClient,
				gcsClient:           gcsCli,
				stateBucketExplicit: true,
				localBucket:         "rt6-bkt",
				storageURI:          "gs://rt6-bkt/hibernaut",
				prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
				nowFn:               func() time.Time { return curNow },
				log:                 logr.Discard(),
			}

			// Admit warm-restore replacement Pod 1 via mutatePod and verify hard NotIn affinity was injected.
			basePod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "mixed-gpu-job-repl-1",
					Namespace:   "default",
					UID:         "uid-repl-pod-1",
					Labels:      map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "mixed-gpu-job"},
					Annotations: map[string]string{workload.AnnotationFallbackPolicy: fbPolicy},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "batch/v1",
						Kind:               "Job",
						Name:               "mixed-gpu-job",
						UID:                "uid-mixed-gpu-job",
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: job.Spec.Template.Spec,
			}
			rawPod1, _ := json.Marshal(basePod)
			resp1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				UID:       "req-mixed-1",
				Namespace: "default",
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: rawPod1},
			})
			if !resp1.Allowed {
				t.Fatalf("expected warm-restore Pod 1 admission to succeed, got %+v", resp1.Result)
			}
			mutatedPod1 := applyAdmissionPodPatchForTest(t, basePod, resp1.Patch)
			if !podHasHardIncompatibleAcceleratorAntiAffinity(mutatedPod1) || mutatedPod1.Annotations[annRestoreFrom] != snapID {
				t.Fatalf("expected mutated Pod 1 to carry restore-from=%q and hard NotIn accelerator affinity, got anns=%+v affinity=%+v",
					snapID, mutatedPod1.Annotations, mutatedPod1.Spec.Affinity)
			}
			mutatedPod1.Status = corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					Message:            "0/2 nodes are available: 2 node(s) didn't match Pod's node affinity/selector.",
					LastTransitionTime: metav1.NewTime(curNow),
				}},
			}
			if _, err := k8sClient.CoreV1().Pods("default").Create(ctx, mutatedPod1, metav1.CreateOptions{}); err != nil {
				t.Fatalf("Create Pending Pod 1: %v", err)
			}

			// 1. Before timeout (10s < 15s): Pod 1 must NOT be deleted and incompatibleAccelerators must stay intact.
			curNow = curNow.Add(10 * time.Second)
			ctrl.reconcileWorkloads(ctx)
			if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "mixed-gpu-job-repl-1", metav1.GetOptions{}); err != nil {
				t.Fatalf("expected Pending Pod 1 to remain before 15s timeout, got err=%v", err)
			}

			// 2. Past timeout (16s >= 15s): controller breaks the mixed-GPU deadlock.
			curNow = curNow.Add(6 * time.Second)
			ctrl.reconcileWorkloads(ctx)

			if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "mixed-gpu-job-repl-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("expected stuck Pending Pod 1 to be deleted after IncompatibleAcceleratorFallback, got err=%v", err)
			}

			evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list events: %v", err)
			}
			seenKinds := map[string]bool{}
			for _, ev := range evList.Items {
				if ev.Reason == reasonIncompatibleAcceleratorFallback && ev.Type == corev1.EventTypeWarning {
					if !strings.Contains(ev.Message, "nvidia-rtx-pro-6000") || !strings.Contains(ev.Message, "nvidia-l4") {
						t.Fatalf("expected IncompatibleAcceleratorFallback message to name excluded and target accelerators, got %q", ev.Message)
					}
					seenKinds[ev.InvolvedObject.Kind] = true
				}
			}
			for _, wantKind := range []string{"Hibernaut", "Pod", "Job"} {
				if !seenKinds[wantKind] {
					t.Fatalf("expected Warning Event %q on %s, seenKinds=%+v", reasonIncompatibleAcceleratorFallback, wantKind, seenKinds)
				}
			}

			updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "mixed-gpu-job", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("Get updated Hibernaut: %v", err)
			}

			if fbPolicy == workload.FallbackColdRestart {
				gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
				gotCold, _, _ := unstructured.NestedInt64(updatedSM.Object, "status", "coldRestartCount")
				gotLastSnap, _, _ := unstructured.NestedString(updatedSM.Object, "status", "lastSnapshotID")
				gotIncompat, _, _ := unstructured.NestedStringSlice(updatedSM.Object, "status", "incompatibleAccelerators")
				if gotPhase != "Migrating (ColdRestart)" || gotCold != 1 || gotLastSnap != "" || len(gotIncompat) != 0 {
					t.Fatalf("ColdRestart: expected phase='Migrating (ColdRestart)' coldRestartCount=1 lastSnapshotID='' incompatibleAccelerators=[], got phase=%q cold=%d lastSnap=%q incompat=%v",
						gotPhase, gotCold, gotLastSnap, gotIncompat)
				}

				// Fresh replacement Pod 2 must be admitted WITHOUT restore-from and WITHOUT NotIn accelerator affinity!
				pod2 := basePod.DeepCopy()
				pod2.Name = "mixed-gpu-job-repl-2"
				pod2.UID = "uid-repl-pod-2"
				rawPod2, _ := json.Marshal(pod2)
				resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
					UID:       "req-mixed-2",
					Namespace: "default",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: rawPod2},
				})
				if !resp2.Allowed {
					t.Fatalf("ColdRestart: expected fresh replacement Pod 2 to be admitted, got %+v", resp2.Result)
				}
				mutatedPod2 := applyAdmissionPodPatchForTest(t, pod2, resp2.Patch)
				if mutatedPod2.Annotations[annRestoreFrom] != "" {
					t.Fatalf("ColdRestart: expected fresh Pod 2 to omit restore-from, got %q", mutatedPod2.Annotations[annRestoreFrom])
				}
				if podHasHardIncompatibleAcceleratorAntiAffinity(mutatedPod2) {
					t.Fatalf("ColdRestart: expected fresh Pod 2 to omit hard NotIn accelerator affinity so it can schedule on available GPU, got %+v", mutatedPod2.Spec.Affinity)
				}
			} else {
				gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
				gotFailReason, _, _ := unstructured.NestedString(updatedSM.Object, "status", "failureReason")
				if gotPhase != "Failed" || gotFailReason != failureReasonIncompatibleAccelUnschedulable {
					t.Fatalf("Fail: expected phase=Failed failureReason=%q, got phase=%q failureReason=%q",
						failureReasonIncompatibleAccelUnschedulable, gotPhase, gotFailReason)
				}
				updatedJob, err := k8sClient.BatchV1().Jobs("default").Get(ctx, "mixed-gpu-job", metav1.GetOptions{})
				if err != nil {
					t.Fatalf("Get parent Job: %v", err)
				}
				if !ptr.Deref(updatedJob.Spec.Suspend, false) {
					t.Fatal("Fail: expected parent Job to be halted (spec.suspend=true) on terminal IncompatibleAcceleratorUnschedulable failure")
				}
				pod2 := basePod.DeepCopy()
				pod2.Name = "mixed-gpu-job-repl-2"
				rawPod2, _ := json.Marshal(pod2)
				resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
					UID:       "req-mixed-fail-2",
					Namespace: "default",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: rawPod2},
				})
				if resp2.Allowed || resp2.Result == nil || resp2.Result.Code != http.StatusForbidden {
					t.Fatalf("Fail: expected replacement Pod 2 to be denied 403 Forbidden, got allowed=%v result=%+v", resp2.Allowed, resp2.Result)
				}
			}
		})
	}
}

func TestForgedInjectedReinvocationReplayAndBypassedWorkloadTemplate(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 12, 5, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "p11-job",
			Namespace: "default",
			UID:       "uid-p11-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "trainer",
						Image:   "pytorch:2.5",
						Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
						},
					}},
				},
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		nowFn:          func() time.Time { return curNow },
		log:            logr.Discard(),
	}

	makeJobPod := func(name, genName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:         name,
				GenerateName: genName,
				Namespace:    "default",
				Labels: map[string]string{
					labelEnabled:                   "true",
					"batch.kubernetes.io/job-name": "p11-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "p11-job",
					UID:                "uid-p11-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: *job.Spec.Template.Spec.DeepCopy(),
		}
	}

	// 1. Forged hibernaut.gke.io/injected="true" on CREATE (with spoofed hibernaut-tmp,
	// unmounted snapshot-control, /var mount, or forged prestop-nonce) must NOT be trusted as Pass-1!
	forgedCases := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{
			name: "forged_injected_with_unmounted_snapshot_control_volume",
			mutate: func(p *corev1.Pod) {
				p.Annotations = map[string]string{
					"hibernaut.gke.io/injected":     "true",
					internalauth.AnnPrestopNonce:    "v1.1798000000.deadbeef." + strings.Repeat("a", 64),
					"hibernaut.gke.io/prestop-auth": "hmac-v1",
				}
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "snapshot-control",
					VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
				}}
			},
		},
		{
			name: "forged_injected_with_var_mount",
			mutate: func(p *corev1.Pod) {
				p.Annotations = map[string]string{"hibernaut.gke.io/injected": "true"}
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "user-var",
					VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
				}}
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "user-var", MountPath: "/var"}}
			},
		},
		{
			name: "forged_injected_with_hibernaut_tmp_at_mnt_shared",
			mutate: func(p *corev1.Pod) {
				p.Annotations = map[string]string{"hibernaut.gke.io/injected": "true"}
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "hibernaut-tmp",
					VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
				}}
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/mnt/shared"}}
			},
		},
	}
	for _, tc := range forgedCases {
		t.Run(tc.name, func(t *testing.T) {
			p := makeJobPod("forged-"+tc.name, "")
			tc.mutate(p)
			raw, _ := json.Marshal(p)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				UID:       types.UID("req-" + tc.name),
				Namespace: "default",
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: raw},
			})
			if !resp.Allowed {
				t.Fatalf("%s: expected fail-open bypass, got denied: %+v", tc.name, resp.Result)
			}
			patched := applyAdmissionPodPatchForTest(t, p, resp.Patch)
			if patched.Annotations[workload.AnnotationBypassed] != "true" || patched.Annotations["hibernaut.gke.io/injected"] != "" {
				t.Fatalf("%s: expected forged injected=true to be rejected and bypassed, got annotations=%+v", tc.name, patched.Annotations)
			}
		})
	}

	// 2. Legitimate GenerateName Pod (Name="", GenerateName="p11-job-") Pass-1 -> Pass-2 reinvocation
	// succeeds via HMAC, and replay from a persisted Pod or expired (>60s) nonce is rejected!
	genPod := makeJobPod("", "p11-job-")
	genPod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{ReadOnlyRootFilesystem: ptr.To(true)}
	rawGen1, _ := json.Marshal(genPod)
	respGen1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-gen-pass1",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawGen1},
	})
	if !respGen1.Allowed {
		t.Fatalf("Pass-1 GenerateName pod failed: %+v", respGen1.Result)
	}
	genAfterPass1 := applyAdmissionPodPatchForTest(t, genPod, respGen1.Patch)

	rawGen2, _ := json.Marshal(genAfterPass1)
	respGen2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-gen-pass2",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawGen2},
	})
	if !respGen2.Allowed {
		t.Fatalf("Pass-2 GenerateName reinvocation failed: %+v", respGen2.Result)
	}
	genAfterPass2 := applyAdmissionPodPatchForTest(t, genAfterPass1, respGen2.Patch)
	if genAfterPass2.Annotations["hibernaut.gke.io/injected"] != "true" || genAfterPass2.Annotations[workload.AnnotationBypassed] != "" {
		t.Fatalf("expected GenerateName Pass-2 reinvocation to preserve injected=true, got annotations=%+v", genAfterPass2.Annotations)
	}
	if len(genAfterPass2.Spec.Volumes) != len(genAfterPass1.Spec.Volumes) {
		t.Fatalf("GenerateName Pass-2 duplicated volumes: %d vs %d", len(genAfterPass1.Spec.Volumes), len(genAfterPass2.Spec.Volumes))
	}

	// Late mutating webhook injecting hibernaut-cuinterpose + hostPath on Pass-2: stripPass1HibernautSpecMutations
	// strips hibernaut-cuinterpose and all Pass-1 Hibernaut volumes cleanly!
	lateCu := genAfterPass1.DeepCopy()
	lateCu.Spec.Volumes = append(lateCu.Spec.Volumes,
		corev1.Volume{Name: "hibernaut-cuinterpose", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "late-hp", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/hp"}}},
	)
	rawLateCu, _ := json.Marshal(lateCu)
	respLateCu := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-gen-late",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawLateCu},
	})
	unwoundLate := applyAdmissionPodPatchForTest(t, lateCu, respLateCu.Patch)
	for _, v := range unwoundLate.Spec.Volumes {
		if workload.IsReservedHibernautVolumeName(v.Name) {
			t.Fatalf("expected reserved Hibernaut volume %q stripped during Pass-2 unwind, got %+v", v.Name, unwoundLate.Spec.Volumes)
		}
	}

	// Replay check: persist a created Pod carrying real Pass-1 annotations, then replay its nonce onto a new CREATE
	// mounting reserved volume hibernaut-tmp at /mnt/evil -> rejected as replay and bypassed!
	persisted := genAfterPass1.DeepCopy()
	persisted.Name = "p11-job-persisted"
	if _, err := k8sClient.CoreV1().Pods("default").Create(ctx, persisted, metav1.CreateOptions{}); err != nil {
		t.Fatalf("persist pod: %v", err)
	}
	replayPod := makeJobPod("", "p11-job-")
	replayPod.Annotations = map[string]string{
		"hibernaut.gke.io/injected":  "true",
		internalauth.AnnPrestopNonce: persisted.Annotations[internalauth.AnnPrestopNonce],
	}
	replayPod.Spec.Volumes = []corev1.Volume{{
		Name:         "spot-bin",
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}
	rawReplay, _ := json.Marshal(replayPod)
	respReplay := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-replay",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawReplay},
	})
	patchedReplay := applyAdmissionPodPatchForTest(t, replayPod, respReplay.Patch)
	if patchedReplay.Annotations[workload.AnnotationBypassed] != "true" || patchedReplay.Annotations["hibernaut.gke.io/injected"] != "" {
		t.Fatalf("expected replayed Pass-1 nonce from persisted pod to be rejected and bypassed, got annotations=%+v", patchedReplay.Annotations)
	}

	// reconcileWorkloads must NOT create orphaned Pending Hibernaut CRs when Job / JobSet PodTemplateSpec
	// mounts /tmp, /var, /var/criu-work, /snapshot-control, or /spot-bin or declares reserved Hibernaut volumes!
	bypassedTmpJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "usertmp-bypass-job",
			Namespace: "default",
			UID:       "uid-usertmp-bypass-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "user-tmp-vol",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "user-tmp-vol", MountPath: "/tmp"}},
					}},
				},
			},
		},
	}
	bypassedResVolJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "resvol-bypass-job",
			Namespace: "default",
			UID:       "uid-resvol-bypass-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-tmp",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "pytorch:2.5",
					}},
				},
			},
		},
	}
	k8sP21 := k8sfake.NewSimpleClientset(bypassedTmpJob, bypassedResVolJob)
	dynP21 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrlP21 := &Controller{
		clientset:      k8sP21,
		dynClient:      dynP21,
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		nowFn:          func() time.Time { return curNow },
		log:            logr.Discard(),
	}
	ctrlP21.reconcileWorkloads(ctx)
	for _, bypassedName := range []string{"usertmp-bypass-job", "resvol-bypass-job"} {
		if _, err := dynP21.Resource(hibernautGVR).Namespace("default").Get(ctx, bypassedName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected zero Hibernaut CR created for bypassed template %q, got err=%v", bypassedName, err)
		}
	}
}

func TestHibernautCRDStatusSchemaFields(t *testing.T) {
	paths := []string{
		filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut", "crds", "hibernauts.yaml"),
		filepath.Join("..", "..", "deploy", "manifests", "install.yaml"),
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(string(raw)), 4096)
		foundCRD := false
		for {
			var obj unstructured.Unstructured
			if dErr := dec.Decode(&obj); dErr != nil {
				if dErr == io.EOF {
					break
				}
				t.Fatalf("decode %s: %v", p, dErr)
			}
			if obj.GetKind() != "CustomResourceDefinition" || obj.GetName() != "hibernauts.hibernaut.gke.io" {
				continue
			}
			foundCRD = true
			versions, _, _ := unstructured.NestedSlice(obj.Object, "spec", "versions")
			if len(versions) == 0 {
				t.Fatalf("%s: missing spec.versions", p)
			}
			v0, _ := versions[0].(map[string]interface{})
			statusProps, _, _ := unstructured.NestedMap(v0, "schema", "openAPIV3Schema", "properties", "status", "properties")
			// pendingRecreatePodUID and pendingRecreateReason must be in the
			// structural schema, or kube-apiserver prunes the durable recreation intent.
			for _, reqField := range []string{"failureReason", "targetAccelerator", "pendingRecreatePodUID", "pendingRecreateReason"} {
				propMap, ok := statusProps[reqField].(map[string]interface{})
				if !ok || propMap["type"] != "string" {
					t.Fatalf("%s: expected Hibernaut CRD status.properties.%s={type: string}, got %+v", p, reqField, statusProps[reqField])
				}
			}
		}
		if !foundCRD {
			t.Fatalf("%s: did not find hibernauts.hibernaut.gke.io CRD", p)
		}
	}
}

func TestCompleteWebhookFailClosedOnResetAndParentGetErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	// Part A: resetStaleHibernautForRecreatedWorkload apiserver Update (finalizer removal) / Delete errors
	// and post-reset stale DeletionTimestamp / owner UID mismatch must all fail closed with HTTP 500!
	for _, mode := range []string{"finalizer-update-500", "delete-429", "stale-deletion-timestamp"} {
		t.Run("reset_"+mode, func(t *testing.T) {
			newJob := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "recreated-job",
					Namespace: "default",
					UID:       "uid-new-job",
					Labels:    map[string]string{labelEnabled: "true"},
				},
			}
			nowMeta := metav1.NewTime(time.Unix(1798000200, 0))
			staleSM := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":       "recreated-job",
						"namespace":  "default",
						"uid":        "uid-old-sm",
						"finalizers": []interface{}{gcFinalizer},
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"apiVersion":         "batch/v1",
								"kind":               "Job",
								"name":               "recreated-job",
								"uid":                "uid-old-job",
								"controller":         true,
								"blockOwnerDeletion": true,
							},
						},
					},
					"spec": map[string]interface{}{
						"workloadKind":   "Job",
						"workloadName":   "recreated-job",
						"logicalKey":     "default/recreated-job",
						"fallbackPolicy": "ColdRestart",
					},
					"status": map[string]interface{}{
						"phase": "Completed",
					},
				},
			}
			scheme, listKinds := newAdmissionFencingDynamicScheme(t)
			k8sClient := k8sfake.NewSimpleClientset(newJob)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, staleSM)

			switch mode {
			case "finalizer-update-500":
				dynClient.PrependReactor("update", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewInternalError(fmt.Errorf("apiserver 500 removing finalizer"))
				})
			case "delete-429":
				dynClient.PrependReactor("delete", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewTooManyRequests("apiserver 429 deleting stale Hibernaut", 1)
				})
			case "stale-deletion-timestamp":
				dynClient.PrependReactor("delete", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
					// Simulate Delete leaving the terminating stale CR in place on subsequent Get.
					terminating := staleSM.DeepCopy()
					terminating.SetDeletionTimestamp(&nowMeta)
					_ = dynClient.Tracker().Update(hibernautGVR, terminating, "default")
					return true, nil, nil
				})
			}

			ctrl := &Controller{
				clientset:      k8sClient,
				dynClient:      dynClient,
				prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
				log:            logr.Discard(),
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "recreated-job-0",
					Namespace: "default",
					Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "recreated-job"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "batch/v1",
						Kind:               "Job",
						Name:               "recreated-job",
						UID:                "uid-new-job",
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Command:   []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			}
			rawPod, _ := json.Marshal(pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				UID:       types.UID("req-" + mode),
				Namespace: "default",
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: rawPod},
			})
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("%s: expected fail-closed HTTP 500 InternalError, got allowed=%v result=%+v", mode, resp.Allowed, resp.Result)
			}
		})
	}

	// Part B: buildDesiredMigrationFromPod live parent Get transient errors across Job, StatefulSet, JobSet, PyTorchJob
	// (when verifyIncomingPodOwnerChain passes on first Get and second Get in buildDesiredMigrationFromPod hits 500/429).
	parentKinds := []string{workload.KindJob, workload.KindStatefulSet, workload.KindJobSet, workload.KindPyTorchJob}
	for _, kind := range parentKinds {
		t.Run("parent_get_err_"+kind, func(t *testing.T) {
			scheme, listKinds := newAdmissionFencingDynamicScheme(t)
			var k8sObjs []runtime.Object
			var dynObjs []runtime.Object
			var pod *corev1.Pod

			switch kind {
			case workload.KindJob:
				k8sObjs = append(k8sObjs, &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "p-job",
						Namespace:   "default",
						UID:         "uid-p-job",
						Labels:      map[string]string{labelEnabled: "true"},
						Annotations: map[string]string{workload.AnnotationWorkloadKey: "custom-parent-key"},
					},
				})
				pod = &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "p-job-0",
						Namespace: "default",
						Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "p-job"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "batch/v1", Kind: "Job", Name: "p-job", UID: "uid-p-job",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
				}
			case workload.KindStatefulSet:
				k8sObjs = append(k8sObjs, &appsv1.StatefulSet{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "p-sts",
						Namespace:   "default",
						UID:         "uid-p-sts",
						Labels:      map[string]string{labelEnabled: "true"},
						Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true", workload.AnnotationWorkloadKey: "custom-sts-key"},
					},
				})
				pod = &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "p-sts-0",
						Namespace:   "default",
						Labels:      map[string]string{labelEnabled: "true"},
						Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "apps/v1", Kind: "StatefulSet", Name: "p-sts", UID: "uid-p-sts",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
				}
			case workload.KindJobSet:
				jsObj := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "jobset.x-k8s.io/v1alpha2",
						"kind":       "JobSet",
						"metadata": map[string]interface{}{
							"name":        "p-js",
							"namespace":   "default",
							"uid":         "uid-p-js",
							"labels":      map[string]interface{}{labelEnabled: "true"},
							"annotations": map[string]interface{}{workload.AnnotationWorkloadKey: "custom-js-key"},
						},
					},
				}
				dynObjs = append(dynObjs, jsObj)
				k8sObjs = append(k8sObjs, &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "p-js-worker-0",
						Namespace: "default",
						UID:       "uid-p-js-worker-0",
						Labels: map[string]string{
							labelEnabled:                    "true",
							workload.LabelJobSetName:        "p-js",
							workload.LabelReplicatedJobName: "worker",
						},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "p-js", UID: "uid-p-js",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: batchv1.JobSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{{
									Name:      "trainer",
									Image:     "pytorch:2.5",
									Command:   []string{"python3", "train.py"},
									Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
								}},
							},
						},
					},
				})
				pod = &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "p-js-worker-0-0",
						Namespace: "default",
						Labels: map[string]string{
							labelEnabled:                    "true",
							workload.LabelJobSetName:        "p-js",
							workload.LabelReplicatedJobName: "worker",
							workload.LabelBatchJobName:      "p-js-worker-0",
						},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "batch/v1", Kind: "Job", Name: "p-js-worker-0", UID: "uid-p-js-worker-0",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
				}
			case workload.KindPyTorchJob:
				ptjObj := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "kubeflow.org/v1",
						"kind":       "PyTorchJob",
						"metadata": map[string]interface{}{
							"name":        "p-ptj",
							"namespace":   "default",
							"uid":         "uid-p-ptj",
							"labels":      map[string]interface{}{labelEnabled: "true"},
							"annotations": map[string]interface{}{workload.AnnotationWorkloadKey: "custom-ptj-key"},
						},
					},
				}
				dynObjs = append(dynObjs, ptjObj)
				pod = &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "p-ptj-master-0",
						Namespace: "default",
						Labels: map[string]string{
							labelEnabled:                     "true",
							workload.LabelPyTorchJobName:     "p-ptj",
							workload.LabelPyTorchReplicaType: "Master",
						},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "kubeflow.org/v1", Kind: "PyTorchJob", Name: "p-ptj", UID: "uid-p-ptj",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
				}
			}
			pod.Spec = corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Command:   []string{"python3", "train.py"},
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			}

			k8sClient := k8sfake.NewSimpleClientset(k8sObjs...)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, dynObjs...)

			var parentGets atomic.Int32
			failSecondGet := func(_ k8stesting.Action) (bool, runtime.Object, error) {
				// Let owner-chain check + multi-pod check succeed, then fail buildDesiredMigrationFromPod's Get!
				if parentGets.Add(1) >= 3 {
					return true, nil, apierrors.NewTooManyRequests("apiserver throttled parent Get", 1)
				}
				return false, nil, nil
			}
			switch kind {
			case workload.KindJob:
				// Job has Ray-submitter check, multi-pod check, owner-chain check, then buildDesiredMigrationFromPod's Get.
				k8sClient.PrependReactor("get", "jobs", func(_ k8stesting.Action) (bool, runtime.Object, error) {
					if parentGets.Add(1) >= 4 {
						return true, nil, apierrors.NewTooManyRequests("apiserver throttled parent Get", 1)
					}
					return false, nil, nil
				})
			case workload.KindStatefulSet:
				// StatefulSet has 1 Get in verifyIncomingPodOwnerChain and the 2nd Get in buildDesiredMigrationFromPod.
				k8sClient.PrependReactor("get", "statefulsets", func(_ k8stesting.Action) (bool, runtime.Object, error) {
					if parentGets.Add(1) >= 2 {
						return true, nil, apierrors.NewInternalError(fmt.Errorf("apiserver 500 on StatefulSet Get"))
					}
					return false, nil, nil
				})
			case workload.KindJobSet:
				dynClient.PrependReactor("get", "jobsets", failSecondGet)
			case workload.KindPyTorchJob:
				dynClient.PrependReactor("get", "pytorchjobs", failSecondGet)
			}

			ctrl := &Controller{
				clientset:      k8sClient,
				dynClient:      dynClient,
				prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
				log:            logr.Discard(),
			}
			rawPod, _ := json.Marshal(pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				UID:       types.UID("req-parent-" + kind),
				Namespace: "default",
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: rawPod},
			})
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("%s: expected fail-closed HTTP 500 InternalError on parent Get failure, got allowed=%v result=%+v", kind, resp.Allowed, resp.Result)
			}
		})
	}
}

func TestIncompatibleAcceleratorFallbackGuardsAndRaceProtection(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	t.Setenv("HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT", "15s")

	curNow := time.Date(2026, 11, 12, 6, 0, 0, 0, time.UTC)
	snapID := workload.FormatShardedSnapshotID("guard-job-0", curNow.Add(-2*time.Minute))
	newSnapID := workload.FormatShardedSnapshotID("guard-job-1", curNow.Add(-30*time.Second))

	gcsCli, _ := newFakeControllerGCS(t, "p13-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapID, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", newSnapID, "trainer")

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	makeUnschedStatus := func() corev1.PodStatus {
		return corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodScheduled,
				Status:             corev1.ConditionFalse,
				Reason:             corev1.PodReasonUnschedulable,
				LastTransitionTime: metav1.NewTime(curNow.Add(-30 * time.Second)),
			}},
		}
	}
	notInAffinity := &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      "cloud.google.com/gke-accelerator",
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   []string{"nvidia-rtx-pro-6000"},
					}},
				}},
			},
		},
	}

	// 1. Boolean inversion guard: Pending pod with pending:<snap> OR Pending pod WITHOUT NotIn accelerator affinity
	// must NOT trigger IncompatibleAcceleratorFallback!
	jobGuard := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "guard-job", Namespace: "default", UID: "uid-guard-job", Labels: map[string]string{labelEnabled: "true"}},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
				}}},
			},
		},
	}
	smGuard := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "guard-job", "namespace": "default", "uid": "uid-sm-guard"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "guard-job", "logicalKey": "default/guard-job", "fallbackPolicy": "ColdRestart"},
			"status": map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           snapID,
				"snapshotBucket":           "p13-bkt",
				"containerName":            "trainer",
				"incompatibleAccelerators": []interface{}{"nvidia-rtx-pro-6000"},
			},
		},
	}
	pendingStreamPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "guard-job-pending-stream",
			Namespace:   "default",
			UID:         "uid-pending-stream",
			Labels:      map[string]string{labelEnabled: "true", workload.LabelMigration: "guard-job"},
			Annotations: map[string]string{annRestoreFrom: "pending:" + snapID},
		},
		Spec:   corev1.PodSpec{Affinity: notInAffinity, Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: makeUnschedStatus(),
	}
	noAffinityPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "guard-job-no-affinity",
			Namespace:   "default",
			UID:         "uid-no-affinity",
			Labels:      map[string]string{labelEnabled: "true", workload.LabelMigration: "guard-job"},
			Annotations: map[string]string{annRestoreFrom: snapID},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: makeUnschedStatus(),
	}
	k8s1 := k8sfake.NewSimpleClientset(jobGuard, pendingStreamPod, noAffinityPod)
	dyn1 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smGuard)
	ctrl1 := &Controller{clientset: k8s1, dynClient: dyn1, gcsClient: gcsCli, localBucket: "p13-bkt", nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	ctrl1.reconcileWorkloads(ctx)
	for _, keepName := range []string{"guard-job-pending-stream", "guard-job-no-affinity"} {
		if _, err := k8s1.CoreV1().Pods("default").Get(ctx, keepName, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected %q NOT to be deleted by IncompatibleAcceleratorFallback, got err=%v", keepName, err)
		}
	}

	// 2. Standalone KindPod must NOT be deleted under ColdRestart!
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "standalone-gpu-pod",
			Namespace: "default",
			UID:       "uid-standalone-gpu",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelMigration: "standalone-key"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "standalone-key",
				annRestoreFrom:                 snapID,
			},
		},
		Spec: corev1.PodSpec{Affinity: notInAffinity, Containers: []corev1.Container{{
			Name:      "trainer",
			Image:     "pytorch:2.5",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
		}}},
		Status: makeUnschedStatus(),
	}
	smStandalone := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "standalone-key", "namespace": "default", "uid": "uid-sm-standalone"},
			"spec":       map[string]interface{}{"workloadKind": "Pod", "workloadName": "standalone-gpu-pod", "logicalKey": "default/standalone-key", "fallbackPolicy": "ColdRestart"},
			"status": map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           snapID,
				"snapshotBucket":           "p13-bkt",
				"incompatibleAccelerators": []interface{}{"nvidia-rtx-pro-6000"},
			},
		},
	}
	k8sStandalone := k8sfake.NewSimpleClientset(standalonePod)
	dynStandalone := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smStandalone)
	ctrlStandalone := &Controller{clientset: k8sStandalone, dynClient: dynStandalone, gcsClient: gcsCli, localBucket: "p13-bkt", nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	ctrlStandalone.reconcileWorkloads(ctx)
	if _, err := k8sStandalone.CoreV1().Pods("default").Get(ctx, "standalone-gpu-pod", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected standalone KindPod NOT to be deleted under ColdRestart, got err=%v", err)
	}

	// 3. Snapshot promotion in reconcileInterruptedOrSupersededSnapshots resets incompatibleAccelerators=[] and deletes targetAccelerator!
	smPromote := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "guard-job", "namespace": "default", "uid": "uid-sm-promote"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "guard-job", "logicalKey": "default/guard-job", "fallbackPolicy": "ColdRestart"},
			"status": map[string]interface{}{
				"phase":                    "Snapshotting",
				"inProgressSnapshotID":     newSnapID,
				"inProgressSnapshotBucket": "p13-bkt",
				"containerName":            "trainer",
				"lastTransitionTime":       curNow.Add(-90 * time.Second).UTC().Format(time.RFC3339),
				"captureDeadline":          curNow.Add(-45 * time.Second).UTC().Format(time.RFC3339),
				"targetAccelerator":        "nvidia-l4",
				"incompatibleAccelerators": []interface{}{"nvidia-rtx-pro-6000"},
			},
		},
	}
	k8sProm := k8sfake.NewSimpleClientset(jobGuard)
	dynProm := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smPromote)
	ctrlProm := &Controller{clientset: k8sProm, dynClient: dynProm, gcsClient: gcsCli, localBucket: "p13-bkt", nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	ctrlProm.reconcileWorkloads(ctx)
	promotedSM, err := dynProm.Resource(hibernautGVR).Namespace("default").Get(ctx, "guard-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get promoted Hibernaut: %v", err)
	}
	promIncompat, _, _ := unstructured.NestedStringSlice(promotedSM.Object, "status", "incompatibleAccelerators")
	promTargetAccel, hasPromTarget, _ := unstructured.NestedString(promotedSM.Object, "status", "targetAccelerator")
	if len(promIncompat) != 0 || hasPromTarget || promTargetAccel != "" {
		t.Fatalf("expected snapshot promotion to clear incompatibleAccelerators and delete targetAccelerator, got incompat=%v target=(%q, %v)",
			promIncompat, promTargetAccel, hasPromTarget)
	}

	// 4. Live Get + Preconditions{UID, ResourceVersion} race guard & empty targetAccelerator message formatting:
	// Case 4a: Pod appears Pending in list, but live Get shows kube-scheduler already bound Spec.NodeName!
	// Like every real replacement Pod of a Job-kind Hibernaut, racePod is controller-owned by its Job
	// (Pods without a controller owner are never deleted because nothing recreates them).
	racePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "guard-job-race-pod",
			Namespace:       "default",
			UID:             "uid-race-pod",
			ResourceVersion: "rv-42",
			Labels:          map[string]string{labelEnabled: "true", workload.LabelMigration: "guard-job", workload.LabelBatchJobName: "guard-job"},
			Annotations:     map[string]string{annRestoreFrom: snapID},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: "guard-job", UID: "uid-guard-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{Affinity: notInAffinity, Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: makeUnschedStatus(),
	}
	k8sRace := k8sfake.NewSimpleClientset(jobGuard, racePod)
	var deleteCalled atomic.Bool
	var scheduledOnLiveGet atomic.Bool
	scheduledOnLiveGet.Store(true)
	var capturedDelOpts metav1.DeleteOptions
	k8sRace.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if !scheduledOnLiveGet.Load() {
			return false, nil, nil
		}
		ga, ok := action.(k8stesting.GetAction)
		if !ok || ga.GetName() != "guard-job-race-pod" {
			return false, nil, nil
		}
		bound := racePod.DeepCopy()
		bound.Spec.NodeName = "gke-l4-just-bound"
		return true, bound, nil
	})
	k8sRace.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		deleteCalled.Store(true)
		if da, ok := action.(k8stesting.DeleteActionImpl); ok {
			capturedDelOpts = da.GetDeleteOptions()
		}
		return false, nil, nil
	})
	dynRace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smGuard.DeepCopy())
	ctrlRace := &Controller{clientset: k8sRace, dynClient: dynRace, gcsClient: gcsCli, localBucket: "p13-bkt", nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	dmGuard := desiredMigration{Namespace: "default", Name: "guard-job", WorkloadKind: workload.KindJob, WorkloadName: "guard-job", LogicalKey: "default/guard-job", FallbackPolicy: "ColdRestart"}
	curRaceSM, _ := dynRace.Resource(hibernautGVR).Namespace("default").Get(ctx, "guard-job", metav1.GetOptions{})
	ctrlRace.checkPendingIncompatibleAcceleratorFallback(ctx, curRaceSM, dmGuard)
	if deleteCalled.Load() {
		t.Fatal("expected Pods.Delete NOT to be called when live Get shows pod already bound to a node")
	}
	afterRaceSM, _ := dynRace.Resource(hibernautGVR).Namespace("default").Get(ctx, "guard-job", metav1.GetOptions{})
	if gotSnap, _, _ := unstructured.NestedString(afterRaceSM.Object, "status", "lastSnapshotID"); gotSnap != snapID {
		t.Fatalf("expected lastSnapshotID=%q preserved when pod was already scheduled, got %q", snapID, gotSnap)
	}

	// Case 4b: When live Get confirms unscheduled Pending, Pods.Delete uses normal grace (nil, not 0)
	// and Preconditions{UID: "uid-race-pod", ResourceVersion: "rv-42"}, and empty targetAccelerator formats cleanly!
	scheduledOnLiveGet.Store(false)
	ctrlRace.checkPendingIncompatibleAcceleratorFallback(ctx, afterRaceSM, dmGuard)
	if !deleteCalled.Load() {
		t.Fatal("expected Pods.Delete to be called when live Get confirms unscheduled Pending pod")
	}
	if capturedDelOpts.GracePeriodSeconds != nil {
		t.Fatalf("expected non-force delete (GracePeriodSeconds==nil), got %v", *capturedDelOpts.GracePeriodSeconds)
	}
	if capturedDelOpts.Preconditions == nil ||
		capturedDelOpts.Preconditions.UID == nil || *capturedDelOpts.Preconditions.UID != "uid-race-pod" ||
		capturedDelOpts.Preconditions.ResourceVersion == nil || *capturedDelOpts.Preconditions.ResourceVersion != "rv-42" {
		t.Fatalf("expected Preconditions{UID: uid-race-pod, ResourceVersion: rv-42}, got %+v", capturedDelOpts.Preconditions)
	}
	afterFallbackSM, _ := dynRace.Resource(hibernautGVR).Namespace("default").Get(ctx, "guard-job", metav1.GetOptions{})
	gotMsg, _, _ := unstructured.NestedString(afterFallbackSM.Object, "status", "message")
	if !strings.Contains(gotMsg, "no schedulable compatible accelerator capacity") {
		t.Fatalf("expected empty targetAccelerator message to read 'no schedulable compatible accelerator capacity', got %q", gotMsg)
	}
}

func TestTwoPhasePodDisownPreventsAtomicUpdateDelete(t *testing.T) {
	ctx := context.Background()
	origDelay := disownWatchFlushDelay
	disownWatchFlushDelay = time.Millisecond
	defer func() { disownWatchFlushDelay = origDelay }()

	isCtrl := true
	now := metav1.Now()
	zeroGrace := int64(0)

	makeExitedJobPod := func(name, uid, jobName string) (*batchv1.Job, *corev1.Pod) {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName,
				Namespace: "default",
				UID:       types.UID("uid-" + jobName),
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec:       corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:                       name,
				Namespace:                  "default",
				UID:                        types.UID(uid),
				ResourceVersion:            "rv-1",
				DeletionTimestamp:          &now,
				DeletionGracePeriodSeconds: &zeroGrace,
				Labels: map[string]string{
					labelEnabled:                         "true",
					workload.LabelMigration:              jobName,
					workload.LabelBatchJobName:           jobName,
					"batch.kubernetes.io/controller-uid": "uid-" + jobName,
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":       "true",
					"hibernaut.gke.io/migration-name": jobName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               jobName,
					UID:                types.UID("uid-" + jobName),
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
				Finalizers: []string{workload.JobTrackingFinalizer},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		return job, pod
	}

	// 1. Verify disownPodScoped (ActionDisownAndDeletePod) performs 2 distinct Pods.Update calls
	// and patches parent Job annotation before Phase 2 removes batch.kubernetes.io/job-tracking.
	job0, pod0 := makeExitedJobPod("job-pod-0", "uid-pod-0", "train-job-0")
	k8s0 := k8sfake.NewSimpleClientset(job0, pod0)
	type podUpdateSnap struct {
		owners    int
		hasJobFin bool
		disowned  bool
		hasJobLbl bool
	}
	var updates0 []podUpdateSnap
	var injectPhase2Conflict atomic.Bool
	injectPhase2Conflict.Store(true)
	k8s0.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
		hasFin := slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer)
		if len(updates0) == 0 && !hasFin {
			t.Fatalf("Update #1 stripped %s simultaneously with OwnerReferences (would trigger atomic Update->DELETE deadlock)",
				workload.JobTrackingFinalizer)
		}
		if len(updates0) == 1 && !hasFin && injectPhase2Conflict.CompareAndSwap(true, false) {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), upd.Name, fmt.Errorf("simulated kubelet status conflict"))
		}
		updates0 = append(updates0, podUpdateSnap{
			owners:    len(upd.OwnerReferences),
			hasJobFin: hasFin,
			disowned:  upd.Annotations[workload.AnnotationDisownedOnPreemption] == "true",
			hasJobLbl: upd.Labels[workload.LabelBatchJobName] != "",
		})
		cp := upd.DeepCopy()
		cp.ResourceVersion = fmt.Sprintf("rv-%d", len(updates0)+1)
		return false, cp, nil
	})

	ctrl0 := &Controller{clientset: k8s0, log: logr.Discard()}
	skipped, err := ctrl0.disownPodScoped(ctx, "node-a", "default", "job-pod-0", "uid-pod-0", true)
	if err != nil || skipped {
		t.Fatalf("disownPodScoped failed: skipped=%v err=%v", skipped, err)
	}
	if len(updates0) != 2 {
		t.Fatalf("expected 2 committed Pods.Update calls (Phase 1 + Phase 2 after 1 conflict retry), got %d: %+v", len(updates0), updates0)
	}
	if updates0[0].owners != 0 || !updates0[0].hasJobFin || !updates0[0].disowned || updates0[0].hasJobLbl {
		t.Fatalf("Phase 1 Update mismatch: %+v", updates0[0])
	}
	if updates0[1].owners != 0 || updates0[1].hasJobFin || !updates0[1].disowned {
		t.Fatalf("Phase 2 Update mismatch: %+v", updates0[1])
	}
	liveJob0, err := k8s0.BatchV1().Jobs("default").Get(ctx, "train-job-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get parent Job: %v", err)
	}
	if gotWake := liveJob0.Annotations[workload.AnnotationLastDisownedPod]; gotWake != "job-pod-0" {
		t.Fatalf("expected parent Job wakeup annotation %s=job-pod-0, got %q", workload.AnnotationLastDisownedPod, gotWake)
	}
	if _, gErr := k8s0.CoreV1().Pods("default").Get(ctx, "job-pod-0", metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
		t.Fatalf("expected job-pod-0 deleted after Phase 2, got %v", gErr)
	}

	// 2. Verify controller internal disownAndDeletePod also performs 2 distinct Pods.Update calls.
	job1, pod1 := makeExitedJobPod("job-pod-1", "uid-pod-1", "train-job-1")
	k8s1 := k8sfake.NewSimpleClientset(job1, pod1)
	var updates1 []podUpdateSnap
	k8s1.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
		updates1 = append(updates1, podUpdateSnap{
			owners:    len(upd.OwnerReferences),
			hasJobFin: slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer),
			disowned:  upd.Annotations[workload.AnnotationDisownedOnPreemption] == "true",
			hasJobLbl: upd.Labels[workload.LabelBatchJobName] != "",
		})
		return false, nil, nil
	})
	ctrl1 := &Controller{clientset: k8s1, log: logr.Discard()}
	ctrl1.disownAndDeletePod(ctx, "default", "job-pod-1")
	if len(updates1) != 2 || !updates1[0].hasJobFin || updates1[1].hasJobFin || updates1[0].owners != 0 {
		t.Fatalf("expected controller disownAndDeletePod to execute 2-phase Update (Phase1 hasJobFin=true, Phase2 hasJobFin=false), got %+v", updates1)
	}
}

func TestMidCaptureKueueReadmissionDisownUnlocksLiveTail(t *testing.T) {
	ctx := context.Background()
	origDelay := disownWatchFlushDelay
	disownWatchFlushDelay = time.Millisecond
	defer func() { disownWatchFlushDelay = origDelay }()

	isCtrl := true
	suspendFalse := false
	nowTime := time.Date(2026, 11, 12, 6, 0, 0, 0, time.UTC)
	nowMeta := metav1.NewTime(nowTime)
	grace180 := int64(180)
	gpuQty := resource.MustParse("1")
	inProgSnap := "abcd-snap-mid-readmit-1"

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kueue-mid-job",
			Namespace: "default",
			UID:       "uid-kueue-mid-job",
			Labels: map[string]string{
				workload.LabelKueueQueueName: "gpu-lq",
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: &suspendFalse, // Re-admitted by Kueue at t=1s while capture is still uploading!
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						labelEnabled:                 "true",
						workload.LabelKueueQueueName: "gpu-lq",
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:    "trainer",
						Image:   "pytorch:2.5",
						Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): gpuQty},
						},
					}},
				},
			},
		},
	}
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &job.Spec.Template.Spec)

	capturingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:                       "kueue-mid-job-src-0",
			Namespace:                  "default",
			UID:                        "uid-capturing-src-0",
			DeletionTimestamp:          &nowMeta,
			DeletionGracePeriodSeconds: &grace180,
			Labels: map[string]string{
				labelEnabled:               "true",
				workload.LabelMigration:    "kueue-mid-job",
				workload.LabelBatchJobName: "kueue-mid-job",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected":       "true",
				"hibernaut.gke.io/migration-name": "kueue-mid-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "kueue-mid-job",
				UID:                "uid-kueue-mid-job",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
			Finalizers: []string{workload.JobTrackingFinalizer},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-src-1",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	nodeSrc := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-src-1"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "kueue-mid-job",
				"namespace":  "default",
				"finalizers": []interface{}{gcFinalizer},
				"annotations": map[string]interface{}{
					workload.AnnotationKueuePreempted: "true",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":    workload.KindJob,
				"workloadName":    "kueue-mid-job",
				"logicalKey":      "default/kueue-mid-job",
				"specFingerprint": specFP,
				"fallbackPolicy":  workload.FallbackColdRestart,
			},
			"status": map[string]interface{}{
				"phase":                    "Suspended",
				"kueueEvicted":             true,
				"inProgressSnapshotID":     inProgSnap,
				"inProgressSnapshotBucket": "mid-bkt",
				"lastSnapshotID":           "0011-older-hop1-snap",
				"snapshotBucket":           "mid-bkt",
				"activePod":                "kueue-mid-job-src-0",
				"currentNode":              "node-src-1",
				"captureDeadline":          nowTime.Add(120 * time.Second).Format(time.RFC3339),
				"lastTransitionTime":       nowTime.Add(-2 * time.Second).Format(time.RFC3339),
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(job, capturingPod, nodeSrc)
	var podDeleteCalls atomic.Int32
	var podUpdatePhases []bool
	k8sClient.PrependReactor("delete", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		podDeleteCalls.Add(1)
		return false, nil, nil
	})
	k8sClient.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
		podUpdatePhases = append(podUpdatePhases, slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer))
		return false, nil, nil
	})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		localBucket:         "mid-bkt",
		stateBucketExplicit: true,
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		nowFn:               func() time.Time { return nowTime },
		log:                 logr.Discard(),
	}

	ctrl.reconcileWorkloads(ctx)

	// 1. Source pod MUST NOT be force-deleted while still uploading chunks!
	if podDeleteCalls.Load() != 0 {
		t.Fatalf("capturing source Pod was force-deleted mid-capture (%d delete calls)", podDeleteCalls.Load())
	}
	// 2. Source pod MUST be disowned via 2-phase Pods.Update (Update #1 keeps job-tracking, Update #2 removes it).
	if !slices.Equal(podUpdatePhases, []bool{true, false}) {
		t.Fatalf("expected 2-phase mid-capture Pod disown [true, false], got %v", podUpdatePhases)
	}
	liveSrcPod, err := k8sClient.CoreV1().Pods("default").Get(ctx, "kueue-mid-job-src-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected capturing source Pod to remain alive in apiserver, got %v", err)
	}
	if len(liveSrcPod.OwnerReferences) != 0 || slices.Contains(liveSrcPod.Finalizers, workload.JobTrackingFinalizer) {
		t.Fatalf("expected source Pod metadata disowned and job-tracking finalizer cleared, got owners=%+v finalizers=%v",
			liveSrcPod.OwnerReferences, liveSrcPod.Finalizers)
	}

	// 3. Hibernaut CR must clear kueueEvicted=false AND stay in phase="Snapshotting" while inProgressSnapshotID != ""
	// so the newly spawned replacement Pod gets restore-from=pending:<inProgressSnapshotID> (NOT older N-1 snapshot!).
	updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-mid-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
	gotKE, _, _ := unstructured.NestedBool(updatedSM.Object, "status", "kueueEvicted")
	if gotPhase != "Snapshotting" || gotKE {
		t.Fatalf("expected Hibernaut phase=Snapshotting and kueueEvicted=false during mid-capture re-admission, got phase=%q kueueEvicted=%v",
			gotPhase, gotKE)
	}

	// 4. Verify mutatePod admits replacement Pod with restore-from=pending:<inProgressSnapshotID> for LiveTail!
	replPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "kueue-mid-job-",
			Namespace:    "default",
			Labels: map[string]string{
				labelEnabled:                 "true",
				workload.LabelBatchJobName:   "kueue-mid-job",
				workload.LabelKueueQueueName: "gpu-lq",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "kueue-mid-job",
				UID:                "uid-kueue-mid-job",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: job.Spec.Template.Spec,
	}
	rawPod, _ := json.Marshal(replPod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-mid-repl",
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed || !strings.Contains(string(resp.Patch), pendingRestorePrefix+inProgSnap) {
		t.Fatalf("expected replacement Pod admitted with %s%s for parallel LiveTail, allowed=%v patch=%s",
			pendingRestorePrefix, inProgSnap, resp.Allowed, string(resp.Patch))
	}
}

func TestColdRestartMissingSnapshotNoDisownLoop(t *testing.T) {
	ctx := context.Background()
	snapTime := time.Date(2026, 12, 8, 2, 0, 0, 0, time.UTC)
	replTime := snapTime.Add(15 * time.Second)
	isCtrl := true

	t.Run("deleted_gcs_index_cold_restart_clears_status_and_avoids_disown_loop", func(t *testing.T) {
		gcsClient, _ := newFakeControllerGCS(t, "cold-bkt", "hibernaut")
		gcsClient.NamespaceIsolation = true
		snapDeleted := workload.FormatShardedSnapshotID("cold-job-0", snapTime)
		// Seed committed snapshot first, then delete gcs-index.json to reproduce missing index.
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapDeleted, "trainer")
		if err := gcsClient.WithNamespace("default").DeleteObject(ctx, gcsClient.WithNamespace("default").SnapshotIndexObjectName(snapDeleted, "trainer")); err != nil {
			t.Fatalf("delete gcs-index.json: %v", err)
		}

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cold-job",
				Namespace: "default",
				UID:       "uid-cold-job",
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{labelEnabled: "true"},
						Annotations: map[string]string{
							workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
						},
					},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyOnFailure,
						Containers: []corev1.Container{{
							Name:    "trainer",
							Image:   "pytorch/pytorch:2.5",
							Command: []string{"python3", "train.py"},
							Resources: corev1.ResourceRequirements{
								Limits: corev1.ResourceList{
									corev1.ResourceMemory:                 resource.MustParse("32Gi"),
									corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
								},
							},
						}},
					},
				},
			},
		}
		nodeDest := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-dest-1"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "cold-job",
					"namespace":  "default",
					"uid":        "uid-sm-cold-job",
					"finalizers": []interface{}{gcFinalizer},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "cold-job",
							"uid":        "uid-cold-job",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "cold-job",
					"logicalKey":     "default/cold-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"containerName":           "trainer",
					"lastSnapshotID":          snapDeleted,
					"snapshotBucket":          "cold-bkt",
					"lastSnapshotCreatedAt":   snapTime.Format(time.RFC3339),
					"previousSnapshotID":      "",
					"restoreTargetSnapshotID": "",
					"lastTransitionTime":      snapTime.Format(time.RFC3339),
					"coldRestartCount":        int64(0),
				},
			},
		}

		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		k8sClient := k8sfake.NewSimpleClientset(job, nodeDest)
		var podDeleteCalls atomic.Int32
		var podUpdateCalls atomic.Int32
		k8sClient.PrependReactor("delete", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			podDeleteCalls.Add(1)
			return false, nil, nil
		})
		k8sClient.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			podUpdateCalls.Add(1)
			return false, nil, nil
		})
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:           k8sClient,
			webhookClientset:    k8sClient,
			dynClient:           dynClient,
			webhookDynClient:    dynClient,
			gcsClient:           gcsClient,
			localBucket:         "cold-bkt",
			stateBucketExplicit: true,
			storageURI:          "gs://cold-bkt/hibernaut",
			prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
			nowFn:               func() time.Time { return replTime },
			log:                 logr.Discard(),
		}

		replPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "cold-job-repl-1",
				Namespace:         "default",
				UID:               "uid-cold-job-repl-1",
				CreationTimestamp: metav1.NewTime(replTime),
				Labels: map[string]string{
					labelEnabled:               "true",
					workload.LabelBatchJobName: "cold-job",
				},
				Annotations: map[string]string{
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "cold-job",
					UID:                "uid-cold-job",
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: job.Spec.Template.Spec,
		}
		rawPod, err := json.Marshal(replPod)
		if err != nil {
			t.Fatal(err)
		}

		// DryRun admission must not mutate Hibernaut.status or emit ColdRestartFallback.
		dryResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-cold-dry",
			Operation: admissionv1.Create,
			Namespace: "default",
			DryRun:    ptr.To(true),
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !dryResp.Allowed {
			t.Fatalf("expected DryRun ColdRestart admission allowed, got %+v", dryResp.Result)
		}
		afterDrySM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cold-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if gotLast, _, _ := unstructured.NestedString(afterDrySM.Object, "status", "lastSnapshotID"); gotLast != snapDeleted {
			t.Fatalf("DryRun unexpectedly mutated lastSnapshotID: got %q, want %q", gotLast, snapDeleted)
		}

		// Live Pass-1 admission detects deleted gcs-index.json, transitions CR out of Migrating,
		// clears snapshot pointers, increments coldRestartCount, and emits Warning ColdRestartFallback.
		resp1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-cold-live-1",
			Operation: admissionv1.Create,
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp1.Allowed {
			t.Fatalf("expected ColdRestart replacement Pod to be admitted, got %+v", resp1.Result)
		}
		mutatedPod := applyAdmissionPodPatchForTest(t, replPod, resp1.Patch)
		if gotRF := strings.TrimSpace(mutatedPod.Annotations[annRestoreFrom]); gotRF != "" {
			t.Fatalf("expected restore-from omitted on ColdRestart admission, got %q", gotRF)
		}

		afterAdmitSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cold-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotPhase, _, _ := unstructured.NestedString(afterAdmitSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(afterAdmitSM.Object, "status", "lastSnapshotID")
		gotBkt, _, _ := unstructured.NestedString(afterAdmitSM.Object, "status", "snapshotBucket")
		gotPrev, _, _ := unstructured.NestedString(afterAdmitSM.Object, "status", "previousSnapshotID")
		gotRT, _, _ := unstructured.NestedString(afterAdmitSM.Object, "status", "restoreTargetSnapshotID")
		gotColdCount, _, _ := unstructured.NestedInt64(afterAdmitSM.Object, "status", "coldRestartCount")
		if gotPhase != "Migrating (ColdRestart)" || gotLast != "" || gotBkt != "" || gotPrev != "" || gotRT != "" || gotColdCount != 1 {
			t.Fatalf("unexpected Hibernaut status after ColdRestart admission: phase=%q last=%q bkt=%q prev=%q rt=%q coldRestartCount=%d",
				gotPhase, gotLast, gotBkt, gotPrev, gotRT, gotColdCount)
		}

		// Simulated Pass-2 webhook reinvocation must be idempotent (coldRestartCount stays 1).
		rawPass2, _ := json.Marshal(mutatedPod)
		resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-cold-live-2",
			Operation: admissionv1.Create,
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: rawPass2},
		})
		if !resp2.Allowed {
			t.Fatalf("expected Pass-2 reinvocation allowed, got %+v", resp2.Result)
		}
		afterPass2SM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cold-job", metav1.GetOptions{})
		if gotCold2, _, _ := unstructured.NestedInt64(afterPass2SM.Object, "status", "coldRestartCount"); gotCold2 != 1 {
			t.Fatalf("expected Pass-2 reinvocation not to double-increment coldRestartCount, got %d", gotCold2)
		}

		evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		coldEventsByKind := map[string]int{}
		for _, ev := range evList.Items {
			if ev.Type == corev1.EventTypeWarning && ev.Reason == events.ReasonColdRestartFallback {
				coldEventsByKind[ev.InvolvedObject.Kind]++
			}
		}
		if coldEventsByKind["Hibernaut"] != 1 || coldEventsByKind["Job"] != 1 || coldEventsByKind["Pod"] != 1 {
			t.Fatalf("expected 1 Warning %s Event per ref (Hibernaut/Job/Pod), got %+v", events.ReasonColdRestartFallback, coldEventsByKind)
		}

		// Persist the admitted replacement Pod as scheduled and Running, then run multiple reconcile ticks.
		mutatedPod.Spec.NodeName = "node-dest-1"
		mutatedPod.Status.Phase = corev1.PodRunning
		if _, err := k8sClient.CoreV1().Pods("default").Create(ctx, mutatedPod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create replacement Pod: %v", err)
		}
		for tick := 0; tick < 3; tick++ {
			ctrl.reconcileWorkloads(ctx)
		}
		if podDeleteCalls.Load() != 0 || podUpdateCalls.Load() != 0 {
			t.Fatalf("expected 0 pod disown/delete calls across reconcile ticks after ColdRestart admission, got deletes=%d updates=%d",
				podDeleteCalls.Load(), podUpdateCalls.Load())
		}
		livePod, err := k8sClient.CoreV1().Pods("default").Get(ctx, "cold-job-repl-1", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected replacement Pod to remain alive, got %v", err)
		}
		if len(livePod.OwnerReferences) != 1 || livePod.OwnerReferences[0].UID != "uid-cold-job" {
			t.Fatalf("expected replacement Pod OwnerReferences intact, got %+v", livePod.OwnerReferences)
		}
	})

	t.Run("defense_in_depth_protects_new_cold_restart_pod_even_when_migrating_status_raced", func(t *testing.T) {
		gcsClient, _ := newFakeControllerGCS(t, "race-bkt", "hibernaut")
		snapID := workload.FormatShardedSnapshotID("race-job-0", snapTime)
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)

		// Case A: Newly admitted cold-restart Pod created AFTER lastSnapshotCreatedAt must never be disowned
		// even if Migrating + lastSnapshotID status persisted due to a race.
		newColdPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "race-job-new",
				Namespace:         "default",
				UID:               "uid-race-new",
				CreationTimestamp: metav1.NewTime(replTime),
				Labels:            map[string]string{labelEnabled: "true", workload.LabelMigration: "race-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: "race-job", UID: "uid-race-job", Controller: &isCtrl,
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-b"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smRaced := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "race-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "race-job", "logicalKey": "default/race-job"},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"activePod":             "race-job-new",
					"lastSnapshotID":        snapID,
					"lastSnapshotCreatedAt": snapTime.Format(time.RFC3339),
					"lastTransitionTime":    snapTime.Format(time.RFC3339),
				},
			},
		}
		k8sRaced := k8sfake.NewSimpleClientset(newColdPod)
		dynRaced := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smRaced)
		ctrlRaced := &Controller{
			clientset: k8sRaced,
			dynClient: dynRaced,
			gcsClient: gcsClient,
			nowFn:     func() time.Time { return replTime },
			log:       logr.Discard(),
		}
		ctrlRaced.reconcileInterruptedOrSupersededSnapshots(ctx, smRaced, desiredMigration{
			Namespace: "default", Name: "race-job", WorkloadKind: workload.KindJob, WorkloadName: "race-job",
		})
		stillNew, err := k8sRaced.CoreV1().Pods("default").Get(ctx, "race-job-new", metav1.GetOptions{})
		if err != nil || len(stillNew.OwnerReferences) != 1 {
			t.Fatalf("expected newly created cold-restart Pod not to be disowned on raced Migrating status, err=%v pod=%+v", err, stillNew)
		}

		// Case B: Genuine lingering source Pod created BEFORE the snapshot MUST still be disowned and deleted.
		oldSourcePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "race-job-old",
				Namespace:         "default",
				UID:               "uid-race-old",
				CreationTimestamp: metav1.NewTime(snapTime.Add(-5 * time.Minute)),
				Labels:            map[string]string{labelEnabled: "true", workload.LabelMigration: "race-job-old"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: "race-job-old", UID: "uid-race-job-old", Controller: &isCtrl,
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-a"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smLingering := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "race-job-old", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "race-job-old", "logicalKey": "default/race-job-old"},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"activePod":             "race-job-old",
					"lastSnapshotID":        snapID,
					"lastSnapshotCreatedAt": snapTime.Format(time.RFC3339),
					"lastTransitionTime":    snapTime.Format(time.RFC3339),
				},
			},
		}
		k8sOld := k8sfake.NewSimpleClientset(oldSourcePod)
		dynOld := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smLingering)
		ctrlOld := &Controller{
			clientset: k8sOld,
			dynClient: dynOld,
			gcsClient: gcsClient,
			nowFn:     func() time.Time { return replTime },
			log:       logr.Discard(),
		}
		ctrlOld.reconcileInterruptedOrSupersededSnapshots(ctx, smLingering, desiredMigration{
			Namespace: "default", Name: "race-job-old", WorkloadKind: workload.KindJob, WorkloadName: "race-job-old",
		})
		if _, err := k8sOld.CoreV1().Pods("default").Get(ctx, "race-job-old", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected lingering source Pod created before snapshot to be disowned and deleted, got err=%v", err)
		}

		// Case C: Exhausted N-1 restoreTargetSnapshotID (exhaustedSnapshotID == restoreTargetSnapshotID)
		// must protect a replacement ColdRestart Pod from disownment even before CR leaves Migrating,
		// whereas rolling back to a live non-exhausted N-1 (exhausted == last, restoreTarget == prev)
		// must still disown a lingering pre-snapshot source Pod.
		snapPrev := workload.FormatShardedSnapshotID("race-job-exh-0", snapTime.Add(-10*time.Minute))
		snapLast := workload.FormatShardedSnapshotID("race-job-exh-0", snapTime)
		coldExhPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "race-exh-pod",
				Namespace:         "default",
				UID:               "uid-race-exh",
				CreationTimestamp: metav1.NewTime(snapTime.Add(-1 * time.Minute)),
				Labels:            map[string]string{labelEnabled: "true", workload.LabelMigration: "race-exh"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: "race-exh", UID: "uid-race-exh-job", Controller: &isCtrl,
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-b"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smExhRT := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "race-exh", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "race-exh", "logicalKey": "default/race-exh"},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"activePod":               "race-exh-pod",
					"lastSnapshotID":          snapLast,
					"previousSnapshotID":      snapPrev,
					"restoreTargetSnapshotID": snapPrev,
					"exhaustedSnapshotID":     snapPrev,
				},
			},
		}
		k8sExh := k8sfake.NewSimpleClientset(coldExhPod)
		dynExh := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smExhRT)
		ctrlExh := &Controller{
			clientset: k8sExh,
			dynClient: dynExh,
			gcsClient: gcsClient,
			nowFn:     func() time.Time { return replTime },
			log:       logr.Discard(),
		}
		ctrlExh.reconcileInterruptedOrSupersededSnapshots(ctx, smExhRT, desiredMigration{
			Namespace: "default", Name: "race-exh", WorkloadKind: workload.KindJob, WorkloadName: "race-exh",
		})
		if stillExh, err := k8sExh.CoreV1().Pods("default").Get(ctx, "race-exh-pod", metav1.GetOptions{}); err != nil || len(stillExh.OwnerReferences) != 1 {
			t.Fatalf("expected Pod under exhausted restoreTargetSnapshotID ColdRestart not to be disowned, err=%v pod=%+v", err, stillExh)
		}
	})

	t.Run("cold_restart_conflict_retry_guards_concurrent_phases_and_new_snapshots", func(t *testing.T) {
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		excludedLast := workload.FormatShardedSnapshotID("retry-job-0", snapTime)
		excludedPrev := workload.FormatShardedSnapshotID("retry-job-0", snapTime.Add(-5*time.Minute))
		newerSnap := workload.FormatShardedSnapshotID("retry-job-0", snapTime.Add(2*time.Minute))
		target := workload.Target{
			Namespace:     "default",
			HibernautName: "retry-job",
			LogicalKey:    "default/retry-job",
		}

		guardCases := []struct {
			name       string
			liveStatus map[string]interface{}
		}{
			{
				name: "concurrent_completed_phase",
				liveStatus: map[string]interface{}{
					"phase":          "Completed",
					"lastSnapshotID": excludedLast,
				},
			},
			{
				name: "concurrent_failed_phase",
				liveStatus: map[string]interface{}{
					"phase":          "Failed",
					"lastSnapshotID": excludedLast,
				},
			},
			{
				name: "concurrent_snapshotting_phase",
				liveStatus: map[string]interface{}{
					"phase":          "Snapshotting",
					"lastSnapshotID": excludedLast,
					"currentNode":    "node-src",
				},
			},
			{
				name: "concurrent_restoring_phase",
				liveStatus: map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": excludedLast,
				},
			},
			{
				name: "concurrent_resumed_phase",
				liveStatus: map[string]interface{}{
					"phase":          "Resumed",
					"lastSnapshotID": excludedLast,
				},
			},
			{
				name: "concurrent_in_progress_snapshot",
				liveStatus: map[string]interface{}{
					"phase":                "Migrating",
					"lastSnapshotID":       excludedLast,
					"inProgressSnapshotID": newerSnap,
				},
			},
			{
				name: "concurrent_newer_last_snapshot",
				liveStatus: map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": newerSnap,
				},
			},
			{
				name: "concurrent_newer_previous_snapshot",
				liveStatus: map[string]interface{}{
					"phase":              "Migrating",
					"lastSnapshotID":     excludedLast,
					"previousSnapshotID": newerSnap,
				},
			},
			{
				name: "concurrent_newer_restore_target_snapshot",
				liveStatus: map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          excludedLast,
					"restoreTargetSnapshotID": newerSnap,
				},
			},
		}

		for _, tc := range guardCases {
			t.Run(tc.name, func(t *testing.T) {
				staleSM := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "retry-job", "namespace": "default", "resourceVersion": "1"},
						"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "retry-job", "logicalKey": "default/retry-job"},
						"status": map[string]interface{}{
							"phase":              "Migrating",
							"lastSnapshotID":     excludedLast,
							"previousSnapshotID": excludedPrev,
						},
					},
				}
				liveSM := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "retry-job", "namespace": "default", "resourceVersion": "2"},
						"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "retry-job", "logicalKey": "default/retry-job"},
						"status":     tc.liveStatus,
					},
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, liveSM)
				var updateAttempts atomic.Int32
				dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if updateAttempts.Add(1) == 1 {
						return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "retry-job", fmt.Errorf("stale resourceVersion"))
					}
					return false, nil, nil
				})
				ctrl := &Controller{
					dynClient: dyn,
					nowFn:     func() time.Time { return replTime },
					log:       logr.Discard(),
				}

				got := ctrl.markHibernautColdRestartFromAdmission(ctx, staleSM, target, nil, "cold restart", []string{excludedLast, excludedPrev}, false)
				if updateAttempts.Load() != 1 {
					t.Fatalf("expected conflict retry to abort without a second UpdateStatus, got %d update attempts", updateAttempts.Load())
				}
				gotPhase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
				wantPhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
				if gotPhase != wantPhase {
					t.Fatalf("expected live phase %q preserved unchanged, got %q", wantPhase, gotPhase)
				}
				persisted, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "retry-job", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if pPhase, _, _ := unstructured.NestedString(persisted.Object, "status", "phase"); pPhase != wantPhase {
					t.Fatalf("persisted CR phase was clobbered: got %q, want %q", pPhase, wantPhase)
				}
			})
		}

		// Positive conflict-retry case: benign concurrent edit while still Migrating with excluded IDs succeeds on retry.
		t.Run("benign_conflict_on_excluded_migrating_snapshot_retries_cleanly", func(t *testing.T) {
			staleSM := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": "retry-job", "namespace": "default", "resourceVersion": "1"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "retry-job", "logicalKey": "default/retry-job"},
					"status": map[string]interface{}{
						"phase":              "Migrating",
						"lastSnapshotID":     excludedLast,
						"previousSnapshotID": excludedPrev,
					},
				},
			}
			liveSM := staleSM.DeepCopy()
			liveSM.SetResourceVersion("2")
			_ = unstructured.SetNestedField(liveSM.Object, "benign message update", "status", "message")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, liveSM)
			var updateAttempts atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if updateAttempts.Add(1) == 1 {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "retry-job", fmt.Errorf("stale resourceVersion"))
				}
				return false, nil, nil
			})
			ctrl := &Controller{
				dynClient: dyn,
				nowFn:     func() time.Time { return replTime },
				log:       logr.Discard(),
			}

			got := ctrl.markHibernautColdRestartFromAdmission(ctx, staleSM, target, nil, "cold restart", []string{excludedLast, excludedPrev}, false)
			if updateAttempts.Load() != 2 {
				t.Fatalf("expected conflict retry to succeed on attempt 2, got %d update attempts", updateAttempts.Load())
			}
			gotPhase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
			gotLast, _, _ := unstructured.NestedString(got.Object, "status", "lastSnapshotID")
			if gotPhase != "Migrating (ColdRestart)" || gotLast != "" {
				t.Fatalf("expected Migrating (ColdRestart) with cleared lastSnapshotID, got phase=%q last=%q", gotPhase, gotLast)
			}
		})
	})
}
