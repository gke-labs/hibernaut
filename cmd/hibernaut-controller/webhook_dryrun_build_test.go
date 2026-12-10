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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func extractPatchedPodLabels(t *testing.T, patchBytes []byte) (map[string]string, bool) {
	t.Helper()
	var ops []patchOp
	if err := json.Unmarshal(patchBytes, &ops); err != nil {
		t.Fatalf("unmarshal webhook JSON patch: %v", err)
	}
	for _, op := range ops {
		if op.Path == "/metadata/labels" {
			raw, err := json.Marshal(op.Value)
			if err != nil {
				t.Fatalf("marshal labels patch value: %v", err)
			}
			var out map[string]string
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatalf("unmarshal labels map: %v", err)
			}
			return out, true
		}
	}
	return nil, false
}

func countWriteActions(actions []k8stesting.Action) int {
	n := 0
	for _, a := range actions {
		switch a.GetVerb() {
		case "create", "update", "patch", "delete", "delete-collection":
			n++
		}
	}
	return n
}

func snapshotFakeGCSCounts(srv *fakeCtrlGCSServer) (totalObjs int, deleteCount int) {
	srv.mu.RLock()
	defer srv.mu.RUnlock()
	for _, objs := range srv.buckets {
		totalObjs += len(objs)
	}
	return totalObjs, srv.deleteCount
}

func parsePrometheusMetricValue(text, exactPrefix string) uint64 {
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, exactPrefix+" ") {
			valStr := strings.TrimSpace(strings.TrimPrefix(line, exactPrefix))
			v, err := strconv.ParseUint(valStr, 10, 64)
			if err == nil {
				return v
			}
		}
	}
	return 0
}

func TestWebhookDryRunZeroSideEffects(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}

	makeJobPodRaw := func(t *testing.T, jobName, jobUID string, anns, extraLabels map[string]string, memLimit string, gpuCount string) []byte {
		t.Helper()
		lbls := map[string]string{
			labelEnabled:                   "true",
			"batch.kubernetes.io/job-name": jobName,
		}
		for k, v := range extraLabels {
			lbls[k] = v
		}
		limits := corev1.ResourceList{}
		if gpuCount != "" {
			limits[corev1.ResourceName("nvidia.com/gpu")] = resource.MustParse(gpuCount)
		}
		if memLimit != "" {
			limits[corev1.ResourceMemory] = resource.MustParse(memLimit)
		}
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        jobName + "-0",
				Namespace:   "default",
				Labels:      lbls,
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               jobName,
					UID:                types.UID(jobUID),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch/pytorch:2.5.1",
					Command: []string{"python", "train.py"},
					Resources: corev1.ResourceRequirements{
						Limits: limits,
					},
				}},
			},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	t.Run("new CR synthesis and GCS hydration on DryRun=true perform zero K8s or GCS writes", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeControllerGCS(t, "dryrun-state-bkt", "hibernaut")
		jobCold := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "dryrun-cold-job", Namespace: "default", UID: "uid-dryrun-cold"},
		}
		jobHydrated := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "dryrun-hydrated-job", Namespace: "default", UID: "uid-dryrun-hydrated"},
		}
		snapHydrated := workload.FormatShardedSnapshotID("dryrun-hydrated-job-0", time.Unix(1791000000, 0))
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapHydrated, "trainer")
		if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     "default/dryrun-hydrated-job",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "dryrun-hydrated-job",
			ContainerName:  "trainer",
			LastSnapshotID: snapHydrated,
			SnapshotBucket: "dryrun-state-bkt",
			Phase:          "Migrating",
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		k8sClient := k8sfake.NewSimpleClientset(jobCold, jobHydrated)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			gcsClient:           gcsClient,
			stateBucketExplicit: true,
			storageURI:          "gs://dryrun-state-bkt/hibernaut",
			prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
			log:                 logr.Discard(),
		}

		k8sClient.ClearActions()
		dynClient.ClearActions()
		beforeObjs, beforeDels := snapshotFakeGCSCounts(gcsSrv)

		// Case 1: Fresh cold-start Job with no live Hibernaut CR.
		rawCold := makeJobPodRaw(t, "dryrun-cold-job", "uid-dryrun-cold", nil, nil, "64Gi", "1")
		respCold := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Operation: admissionv1.Create,
			DryRun:    ptr.To(true),
			Object:    runtime.RawExtension{Raw: rawCold},
		})
		if !respCold.Allowed || len(respCold.Patch) == 0 {
			t.Fatalf("expected DryRun cold admission to succeed with patch, got allowed=%v patchLen=%d", respCold.Allowed, len(respCold.Patch))
		}
		coldAnns := extractPatchedPodAnnotations(t, respCold.Patch)
		if coldAnns["hibernaut.gke.io/injected"] != "true" || coldAnns[annRestoreFrom] != "" {
			t.Fatalf("unexpected DryRun cold annotations: %+v", coldAnns)
		}
		if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "dryrun-cold-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("DryRun=true must not create Hibernaut CR in Kubernetes, got err=%v", err)
		}

		// Case 2: Cross-cluster hydrated Job with preserved WorkloadState in GCS and no live CR.
		rawHydrated := makeJobPodRaw(t, "dryrun-hydrated-job", "uid-dryrun-hydrated", nil, nil, "64Gi", "1")
		respHydrated := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Operation: admissionv1.Create,
			DryRun:    ptr.To(true),
			Object:    runtime.RawExtension{Raw: rawHydrated},
		})
		if !respHydrated.Allowed || len(respHydrated.Patch) == 0 {
			t.Fatalf("expected DryRun hydrated admission to succeed with patch, got allowed=%v", respHydrated.Allowed)
		}
		hydAnns := extractPatchedPodAnnotations(t, respHydrated.Patch)
		if hydAnns[annRestoreFrom] != snapHydrated {
			t.Fatalf("expected DryRun hydrated patch to include restore-from=%q (matching real admission), got %+v", snapHydrated, hydAnns)
		}

		// Verify zero K8s write actions and zero GCS writes/deletes across both DryRun calls.
		if writes := countWriteActions(k8sClient.Actions()) + countWriteActions(dynClient.Actions()); writes != 0 {
			t.Fatalf("expected 0 K8s write actions on DryRun=true, got k8s=%+v dyn=%+v", k8sClient.Actions(), dynClient.Actions())
		}
		afterObjs, afterDels := snapshotFakeGCSCounts(gcsSrv)
		if afterObjs != beforeObjs || afterDels != beforeDels {
			t.Fatalf("expected 0 GCS writes/deletes on DryRun=true, got objs %d->%d dels %d->%d", beforeObjs, afterObjs, beforeDels, afterDels)
		}
	})

	t.Run("recreated workload stale-CR reset on DryRun=true preserves finalizers, CR, and GCS snapshots", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeControllerGCS(t, "dryrun-reset-bkt", "hibernaut")
		snapStale := workload.FormatShardedSnapshotID("recreated-job-0", time.Unix(1791000100, 0))
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapStale, "trainer")
		if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     "default/recreated-job",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "recreated-job",
			ContainerName:  "trainer",
			LastSnapshotID: snapStale,
			SnapshotBucket: "dryrun-reset-bkt",
			Phase:          "Migrating",
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}

		staleSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "recreated-job",
					"namespace":  "default",
					"uid":        "uid-stale-sm",
					"finalizers": []interface{}{gcFinalizer},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "recreated-job",
							"uid":        "uid-old-job",
						},
					},
				},
				"spec": map[string]interface{}{
					"logicalKey":     "default/recreated-job",
					"workloadKind":   "Job",
					"workloadName":   "recreated-job",
					"fallbackPolicy": "ColdRestart",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapStale,
					"snapshotBucket": "dryrun-reset-bkt",
					"containerName":  "trainer",
				},
			},
		}
		newJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "recreated-job", Namespace: "default", UID: "uid-new-job"},
		}
		k8sClient := k8sfake.NewSimpleClientset(newJob)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, staleSM)
		ctrl := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			gcsClient:           gcsClient,
			stateBucketExplicit: true,
			storageURI:          "gs://dryrun-reset-bkt/hibernaut",
			prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
			log:                 logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(ctx, 2)

		k8sClient.ClearActions()
		dynClient.ClearActions()
		beforeObjs, beforeDels := snapshotFakeGCSCounts(gcsSrv)

		rawPod := makeJobPodRaw(t, "recreated-job", "uid-new-job", nil, nil, "64Gi", "1")
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Operation: admissionv1.Create,
			DryRun:    ptr.To(true),
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed || len(resp.Patch) == 0 {
			t.Fatalf("expected DryRun recreated-workload admission to succeed, got allowed=%v", resp.Allowed)
		}
		anns := extractPatchedPodAnnotations(t, resp.Patch)
		if anns[annRestoreFrom] != "" {
			t.Fatalf("expected synthesized Hop-1 CR on recreated workload to omit stale restore-from=%q, got %+v", snapStale, anns)
		}
		if writes := countWriteActions(k8sClient.Actions()) + countWriteActions(dynClient.Actions()); writes != 0 {
			t.Fatalf("expected 0 K8s write actions during DryRun stale-CR reset, got k8s=%+v dyn=%+v", k8sClient.Actions(), dynClient.Actions())
		}

		// Confirm stale CR still has its finalizer, UID, and GCS snapshot + WorkloadState intact.
		liveSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "recreated-job", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("stale Hibernaut CR was deleted on DryRun=true: %v", err)
		}
		if len(liveSM.GetFinalizers()) != 1 || liveSM.GetFinalizers()[0] != gcFinalizer {
			t.Fatalf("stale Hibernaut CR finalizers were mutated on DryRun=true: %v", liveSM.GetFinalizers())
		}
		if !gcsSrv.hasSnapshotIndex("dryrun-reset-bkt", "", "", snapStale, "trainer") {
			t.Fatalf("stale GCS snapshot %s was deleted on DryRun=true", snapStale)
		}
		afterObjs, afterDels := snapshotFakeGCSCounts(gcsSrv)
		if afterObjs != beforeObjs || afterDels != beforeDels {
			t.Fatalf("GCS mutated during DryRun stale-CR reset: objs %d->%d dels %d->%d", beforeObjs, afterObjs, beforeDels, afterDels)
		}
	})

	t.Run("markHibernautFailedFromAdmission on DryRun=true denies with 403 without updating CR status or GCS WorkloadState", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeControllerGCS(t, "dryrun-fail-bkt", "hibernaut")
		snapExhausted := workload.FormatShardedSnapshotID("exhausted-job-0", time.Unix(1791000200, 0))
		snapMissing := workload.FormatShardedSnapshotID("missing-snap-job-0", time.Unix(1791000300, 0))
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapExhausted, "trainer")

		jobExhausted := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "exhausted-job", Namespace: "default", UID: "uid-exhausted"}}
		jobMissing := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "missing-snap-job", Namespace: "default", UID: "uid-missing"}}
		smExhausted := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name": "exhausted-job", "namespace": "default", "uid": "uid-sm-exhausted",
					"ownerReferences": []interface{}{map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "exhausted-job", "uid": "uid-exhausted"}},
				},
				"spec": map[string]interface{}{"workloadKind": "Job", "workloadName": "exhausted-job", "fallbackPolicy": "Fail"},
				"status": map[string]interface{}{
					"phase":               "Migrating",
					"lastSnapshotID":      snapExhausted,
					"exhaustedSnapshotID": snapExhausted,
					"snapshotBucket":      "dryrun-fail-bkt",
					"containerName":       "trainer",
				},
			},
		}
		smMissing := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name": "missing-snap-job", "namespace": "default", "uid": "uid-sm-missing",
					"ownerReferences": []interface{}{map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "missing-snap-job", "uid": "uid-missing"}},
				},
				"spec": map[string]interface{}{"workloadKind": "Job", "workloadName": "missing-snap-job", "fallbackPolicy": "Fail"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapMissing,
					"snapshotBucket": "dryrun-fail-bkt",
					"containerName":  "trainer",
				},
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(jobExhausted, jobMissing)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smExhausted, smMissing)
		ctrl := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			gcsClient:           gcsClient,
			stateBucketExplicit: true,
			storageURI:          "gs://dryrun-fail-bkt/hibernaut",
			log:                 logr.Discard(),
		}

		k8sClient.ClearActions()
		dynClient.ClearActions()
		beforeObjs, beforeDels := snapshotFakeGCSCounts(gcsSrv)

		for _, tc := range []struct {
			jobName string
			uid     string
		}{
			{jobName: "exhausted-job", uid: "uid-exhausted"},
			{jobName: "missing-snap-job", uid: "uid-missing"},
		} {
			rawPod := makeJobPodRaw(t, tc.jobName, tc.uid, map[string]string{workload.AnnotationFallbackPolicy: "Fail"}, nil, "64Gi", "1")
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				Namespace: "default",
				Operation: admissionv1.Create,
				DryRun:    ptr.To(true),
				Object:    runtime.RawExtension{Raw: rawPod},
			})
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
				t.Fatalf("expected 403 Forbidden for %s on DryRun=true, got %+v", tc.jobName, resp)
			}
		}

		if writes := countWriteActions(k8sClient.Actions()) + countWriteActions(dynClient.Actions()); writes != 0 {
			t.Fatalf("expected 0 K8s write actions on DryRun markHibernautFailedFromAdmission, got k8s=%+v dyn=%+v", k8sClient.Actions(), dynClient.Actions())
		}
		afterObjs, afterDels := snapshotFakeGCSCounts(gcsSrv)
		if afterObjs != beforeObjs || afterDels != beforeDels {
			t.Fatalf("expected 0 GCS writes (no SaveWorkloadState) on DryRun=true, got objs %d->%d dels %d->%d", beforeObjs, afterObjs, beforeDels, afterDels)
		}
		for _, crName := range []string{"exhausted-job", "missing-snap-job"} {
			liveSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, crName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			ph, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			if ph != "Migrating" {
				t.Fatalf("expected %s phase to remain Migrating on DryRun=true, got %q", crName, ph)
			}
		}
	})

	t.Run("bypass and advisory Warning Events are skipped on DryRun=true", func(t *testing.T) {
		parallelism := int32(2)
		completions := int32(2)
		multiJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "multi-dist-job", Namespace: "default", UID: "uid-multi"},
			Spec:       batchv1.JobSpec{Parallelism: &parallelism, Completions: &completions},
		}
		singleJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "tight-mem-job", Namespace: "default", UID: "uid-tight"},
		}
		k8sClient := k8sfake.NewSimpleClientset(multiJob, singleJob)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			stateBucketExplicit: false, // triggers CrossClusterBucketUnset warning on cross-cluster Pod
			storageURI:          "gs://regional-only-bkt/hibernaut",
			log:                 logr.Discard(),
		}

		k8sClient.ClearActions()
		dynClient.ClearActions()

		// 1. Multi-pod distributed Job bypass warning.
		rawMulti := makeJobPodRaw(t, "multi-dist-job", "uid-multi", nil, nil, "64Gi", "1")
		respMulti := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: rawMulti},
		})
		if !respMulti.Allowed || len(respMulti.Warnings) == 0 {
			t.Fatalf("expected allowed bypass with admission warning for multi-pod Job, got %+v", respMulti)
		}

		// 2. Unsupported ReplicaSet owner bypass warning.
		rsPod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "web-rs-abc",
				Namespace: "default",
				Labels:    map[string]string{labelEnabled: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-rs", UID: "uid-rs", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "nginx:latest"}}},
		}
		rawRS, _ := json.Marshal(rsPod)
		respRS := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: rawRS},
		})
		if !respRS.Allowed || len(respRS.Warnings) == 0 {
			t.Fatalf("expected allowed bypass with admission warning for ReplicaSet Pod, got %+v", respRS)
		}

		// 3. Managed Pod with tight memory limit + cross-cluster opt-in when stateBucketExplicit=false.
		rawTight := makeJobPodRaw(
			t,
			"tight-mem-job",
			"uid-tight",
			nil,
			map[string]string{workload.LabelCrossCluster: "true"},
			"1Gi", // tight memory limit for 8 GPUs
			"8",
		)
		respTight := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: rawTight},
		})
		if !respTight.Allowed || len(respTight.Warnings) < 2 {
			t.Fatalf("expected tight-memory + cross-cluster HTTP admission warnings on DryRun=true, got %+v", respTight)
		}

		if writes := countWriteActions(k8sClient.Actions()) + countWriteActions(dynClient.Actions()); writes != 0 {
			t.Fatalf("expected 0 K8s Event/CR write actions across all DryRun=true warning paths, got k8s=%+v dyn=%+v", k8sClient.Actions(), dynClient.Actions())
		}
	})
}

func TestControllerReadyzTokenLatchAndRefreshAlert(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "")
	ctx := context.Background()

	var tokenStatus atomic.Int32
	tokenStatus.Store(http.StatusInternalServerError)

	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := int(tokenStatus.Load())
		if code != http.StatusOK {
			http.Error(w, "metadata server unavailable", code)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"access_token": "minted-controller-token",
			"expires_in":   1800,
		})
	}))
	defer metaSrv.Close()

	gcsClient := gcsstore.NewClient("readyz-test-bkt", "hibernaut")
	gcsClient.SetWorkloadIdentityConfigForTest(&gcsstore.WorkloadIdentityConfig{
		MetadataBaseURL: metaSrv.URL,
	})

	curNow := time.Date(2026, 11, 5, 16, 0, 0, 0, time.UTC)
	k8sClient := k8sfake.NewSimpleClientset()
	ctrl := &Controller{
		clientset:         k8sClient,
		gcsClient:         gcsClient,
		podNamespace:      "hibernaut-system",
		podName:           "hibernaut-controller-0",
		podServiceAccount: "hibernaut-controller-sa",
		nowFn:             func() time.Time { return curNow },
		log:               logr.Discard(),
	}

	// 1. Before first token mint succeeds (broken install): /readyz MUST return 503 NotReady.
	rec1 := httptest.NewRecorder()
	ctrl.handleReadyz(rec1, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec1.Code != http.StatusServiceUnavailable || ctrl.initialTokenMinted.Load() {
		t.Fatalf("expected 503 NotReady before first token mint, got code=%d latched=%v", rec1.Code, ctrl.initialTokenMinted.Load())
	}

	// 2. First token mint succeeds: /readyz returns 200 OK and latches initialTokenMinted=true.
	tokenStatus.Store(http.StatusOK)
	rec2 := httptest.NewRecorder()
	ctrl.handleReadyz(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec2.Code != http.StatusOK || !ctrl.initialTokenMinted.Load() {
		t.Fatalf("expected 200 OK and initialTokenMinted=true after first mint, got code=%d latched=%v", rec2.Code, ctrl.initialTokenMinted.Load())
	}

	// 3. Subsequent STS/metadata outage: /readyz MUST remain 200 OK permanently (webhook stays in Endpoints)
	// while refreshControllerAccessTokenOnce increments hibernaut_token_refresh_failures_total and emits
	// a 10-minute rate-limited TokenRefreshFailed Warning Event.
	tokenStatus.Store(http.StatusInternalServerError)
	baseMetric := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_token_refresh_failures_total{component="controller"}`)

	if err := ctrl.refreshControllerAccessTokenOnce(ctx); err == nil {
		t.Fatal("expected refreshControllerAccessTokenOnce to return error during metadata 500")
	}
	curNow = curNow.Add(2 * time.Minute)
	if err := ctrl.refreshControllerAccessTokenOnce(ctx); err == nil {
		t.Fatal("expected second refreshControllerAccessTokenOnce to return error during metadata 500")
	}

	rec3 := httptest.NewRecorder()
	ctrl.handleReadyz(rec3, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec3.Code != http.StatusOK {
		t.Fatalf("expected /readyz to stay latched at 200 OK during transient token refresh outage, got %d", rec3.Code)
	}

	afterTwoFailures := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_token_refresh_failures_total{component="controller"}`)
	if afterTwoFailures != baseMetric+2 {
		t.Fatalf("expected controller token refresh failure metric to increment by 2, got %d -> %d", baseMetric, afterTwoFailures)
	}

	evList, err := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tokenEvents := 0
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonTokenRefreshFailed && ev.InvolvedObject.Kind == "Pod" && ev.InvolvedObject.Name == "hibernaut-controller-0" {
			tokenEvents++
		}
	}
	if tokenEvents != 1 {
		t.Fatalf("expected 1 rate-limited TokenRefreshFailed event within 10m window, got %d", tokenEvents)
	}

	// Advance past 10-minute rate-limit window -> emits second event.
	curNow = curNow.Add(9 * time.Minute)
	_ = ctrl.refreshControllerAccessTokenOnce(ctx)
	evList2, err := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	tokenEvents2 := 0
	for _, ev := range evList2.Items {
		if ev.Reason == events.ReasonTokenRefreshFailed {
			tokenEvents2++
		}
	}
	if tokenEvents2 != 2 {
		t.Fatalf("expected 2nd TokenRefreshFailed event after 10m rate-limit window, got %d", tokenEvents2)
	}
}

func TestPodCreatePreservesOptInLabelsAndStripsForgedLabels(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	gcsClient, _ := newFakeControllerGCS(t, "sts-optin-bkt", "hibernaut")
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-sts",
			Namespace: "default",
			UID:       "uid-train-sts",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(sts)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		storageURI:          "gs://sts-optin-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		log:                 logr.Discard(),
	}

	makeStsPodRaw := func() []byte {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-sts-0",
				Namespace: "default",
				Labels: map[string]string{
					labelEnabled:                     "true",
					workload.LabelAllowStatefulSet:   "true",
					workload.LabelWorkloadKey:        "sts-custom-logical-key",
					workload.LabelCrossCluster:       "true",
					workload.LabelMigration:          "forged-other-migration",
					"hibernaut.gke.io/workload-kind": "Job",
					"app":                            "train-sts",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               "StatefulSet",
					Name:               "train-sts",
					UID:                "uid-train-sts",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch/pytorch:2.5.1",
					Command: []string{"python", "train.py"},
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	wantStsMig := workload.FixedPodMigrationName(workload.KindStatefulSet, "train-sts-0")
	wantStsKey := workload.BuildLogicalKey("default", wantStsMig, "train-sts-0", "sts-custom-logical-key")

	// 1. Cold-start CREATE on StatefulSet opted in solely via Pod-template labels.
	respCold := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: makeStsPodRaw()},
	})
	if !respCold.Allowed || len(respCold.Patch) == 0 {
		t.Fatalf("expected StatefulSet Pod CREATE to be admitted with patch, got %+v", respCold)
	}
	coldAnns := extractPatchedPodAnnotations(t, respCold.Patch)
	if coldAnns[workload.AnnotationBypassed] == "true" || coldAnns["hibernaut.gke.io/injected"] != "true" {
		t.Fatalf("expected StatefulSet Pod with allow-statefulset label to be managed (not bypassed), got annotations %+v", coldAnns)
	}
	if coldAnns[workload.AnnotationWorkloadKey] != wantStsKey {
		t.Fatalf("expected workload-key label to set logicalKey %q, got %q", wantStsKey, coldAnns[workload.AnnotationWorkloadKey])
	}
	coldLbls, hasLblPatch := extractPatchedPodLabels(t, respCold.Patch)
	if !hasLblPatch {
		t.Fatalf("expected /metadata/labels patch stripping forged labels, got %s", string(respCold.Patch))
	}
	for wantKey, wantVal := range map[string]string{
		labelEnabled:                   "true",
		workload.LabelAllowStatefulSet: "true",
		workload.LabelWorkloadKey:      "sts-custom-logical-key",
		workload.LabelCrossCluster:     "true",
		workload.LabelMigration:        wantStsMig,
		"app":                          "train-sts",
	} {
		if coldLbls[wantKey] != wantVal {
			t.Fatalf("expected label %s=%q to be preserved/stamped on CREATE, got %+v", wantKey, wantVal, coldLbls)
		}
	}
	if _, forgedPresent := coldLbls["hibernaut.gke.io/workload-kind"]; forgedPresent {
		t.Fatalf("expected forged internal label hibernaut.gke.io/workload-kind to be stripped, got %+v", coldLbls)
	}

	// 2. Warm-restore CREATE after checkpoint commit on train-sts-0.
	snapSts := workload.FormatShardedSnapshotID("train-sts-0", time.Unix(1791100000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapSts, "trainer")
	sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, wantStsMig, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected Hibernaut CR %s to be created: %v", wantStsMig, err)
	}
	_ = unstructured.SetNestedMap(sm.Object, map[string]interface{}{
		"phase":          "Migrating",
		"lastSnapshotID": snapSts,
		"snapshotBucket": "sts-optin-bkt",
		"containerName":  "trainer",
	}, "status")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	respWarm := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: makeStsPodRaw()},
	})
	if !respWarm.Allowed {
		t.Fatalf("expected warm-restore StatefulSet Pod CREATE to be allowed: %+v", respWarm)
	}
	warmAnns := extractPatchedPodAnnotations(t, respWarm.Patch)
	if warmAnns[annRestoreFrom] != snapSts || !strings.Contains(string(respWarm.Patch), "/snapshot-control/snapshot-restore-proxy") {
		t.Fatalf("expected StatefulSet warm restore from %s, got anns=%+v patch=%s", snapSts, warmAnns, string(respWarm.Patch))
	}
	warmLbls, _ := extractPatchedPodLabels(t, respWarm.Patch)
	if warmLbls[workload.LabelAllowStatefulSet] != "true" || warmLbls[workload.LabelWorkloadKey] != "sts-custom-logical-key" || warmLbls[workload.LabelCrossCluster] != "true" {
		t.Fatalf("expected opt-in labels preserved on warm-restore CREATE, got %+v", warmLbls)
	}

	// 3. Bypass path also preserves legitimate user opt-in labels while stripping forged internal labels.
	bypassPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bare-pod-no-key",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelAllowStatefulSet: "true",
				workload.LabelCrossCluster:     "true",
				workload.LabelMigration:        "forged-mig",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "alpine:3.20"}}},
	}
	rawBypass, _ := json.Marshal(bypassPod)
	respBypass := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawBypass},
	})
	bypassLbls, hasBypassLblPatch := extractPatchedPodLabels(t, respBypass.Patch)
	if !hasBypassLblPatch {
		t.Fatalf("expected bypass label patch to strip forged migration label: %s", string(respBypass.Patch))
	}
	if _, hasForged := bypassLbls[workload.LabelMigration]; hasForged {
		t.Fatalf("expected forged migration label stripped on bypass path, got %+v", bypassLbls)
	}
	if bypassLbls[workload.LabelAllowStatefulSet] != "true" || bypassLbls[workload.LabelCrossCluster] != "true" {
		t.Fatalf("expected user opt-in labels preserved on bypass path, got %+v", bypassLbls)
	}
}

type gatedGCSObj struct {
	data    []byte
	crc32c  string
	created time.Time
}

type gatedMultiBucketGCS struct {
	mu          sync.RWMutex
	buckets     map[string]map[string]gatedGCSObj
	failBuckets map[string]int
	failStates  bool
	locations   map[string]string
}

func newGatedMultiBucketGCSServer(t *testing.T) (*httptest.Server, *gatedMultiBucketGCS) {
	t.Helper()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-test-token")
	state := &gatedMultiBucketGCS{
		buckets:     make(map[string]map[string]gatedGCSObj),
		failBuckets: make(map[string]int),
		locations:   make(map[string]string),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		checkFail := func(bkt, obj string) bool {
			state.mu.RLock()
			code := state.failBuckets[bkt]
			failStateWrite := state.failStates && strings.HasSuffix(obj, "/state.json") && r.Method == http.MethodPost
			state.mu.RUnlock()
			if failStateWrite {
				http.Error(w, "simulated state write forbidden", http.StatusForbidden)
				return true
			}
			if code != 0 {
				http.Error(w, fmt.Sprintf("simulated HTTP %d on bucket %s", code, bkt), code)
				return true
			}
			return false
		}

		if strings.HasPrefix(path, "/upload/storage/v1/b/") && strings.HasSuffix(path, "/o") && r.Method == http.MethodPost {
			bkt := strings.TrimSuffix(strings.TrimPrefix(path, "/upload/storage/v1/b/"), "/o")
			name := r.URL.Query().Get("name")
			if checkFail(bkt, name) {
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			sum := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			var raw [4]byte
			binary.BigEndian.PutUint32(raw[:], sum)
			crcB64 := base64.StdEncoding.EncodeToString(raw[:])
			now := time.Now().UTC()
			state.mu.Lock()
			if state.buckets[bkt] == nil {
				state.buckets[bkt] = make(map[string]gatedGCSObj)
			}
			state.buckets[bkt][name] = gatedGCSObj{data: body, crc32c: crcB64, created: now}
			state.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bkt,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"timeCreated": now.Format(time.RFC3339Nano),
			})
			return
		}

		if strings.HasPrefix(path, "/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/storage/v1/b/")
			if !strings.Contains(rest, "/o") && r.Method == http.MethodGet {
				bkt, _ := url.PathUnescape(strings.TrimSuffix(rest, "/"))
				if checkFail(bkt, "") {
					return
				}
				state.mu.RLock()
				loc := state.locations[bkt]
				state.mu.RUnlock()
				if loc == "" {
					loc = "US"
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]string{
					"name":     bkt,
					"location": loc,
				})
				return
			}
			parts := strings.SplitN(rest, "/o", 2)
			if len(parts) != 2 {
				http.Error(w, "bad storage path", http.StatusBadRequest)
				return
			}
			bkt, _ := url.PathUnescape(parts[0])
			suffix := parts[1]
			if checkFail(bkt, suffix) {
				return
			}
			if r.Method == http.MethodGet && (suffix == "" || suffix == "/") {
				pfx := r.URL.Query().Get("prefix")
				delim := r.URL.Query().Get("delimiter")
				type item struct {
					Name        string `json:"name"`
					Size        string `json:"size"`
					CRC32C      string `json:"crc32c"`
					TimeCreated string `json:"timeCreated"`
				}
				var items []item
				prefixSet := make(map[string]bool)
				state.mu.RLock()
				objs := state.buckets[bkt]
				var keys []string
				for k := range objs {
					if strings.HasPrefix(k, pfx) {
						keys = append(keys, k)
					}
				}
				sort.Strings(keys)
				for _, k := range keys {
					o := objs[k]
					if delim != "" {
						rel := strings.TrimPrefix(k, pfx)
						if idx := strings.Index(rel, delim); idx >= 0 {
							prefixSet[pfx+rel[:idx+len(delim)]] = true
							continue
						}
					}
					items = append(items, item{
						Name:        k,
						Size:        strconv.Itoa(len(o.data)),
						CRC32C:      o.crc32c,
						TimeCreated: o.created.Format(time.RFC3339Nano),
					})
				}
				state.mu.RUnlock()
				var prefixes []string
				for p := range prefixSet {
					prefixes = append(prefixes, p)
				}
				sort.Strings(prefixes)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"items":    items,
					"prefixes": prefixes,
				})
				return
			}
			if strings.HasPrefix(suffix, "/") {
				objName, _ := url.PathUnescape(strings.TrimPrefix(suffix, "/"))
				switch r.Method {
				case http.MethodGet:
					state.mu.RLock()
					o, ok := state.buckets[bkt][objName]
					state.mu.RUnlock()
					if !ok {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					w.Header().Set("X-Goog-Hash", "crc32c="+o.crc32c)
					if r.URL.Query().Get("alt") == "media" {
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write(o.data)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]string{
						"name":        objName,
						"bucket":      bkt,
						"size":        strconv.Itoa(len(o.data)),
						"crc32c":      o.crc32c,
						"timeCreated": o.created.Format(time.RFC3339Nano),
					})
					return
				case http.MethodDelete:
					state.mu.Lock()
					if state.buckets[bkt] != nil {
						delete(state.buckets[bkt], objName)
					}
					state.mu.Unlock()
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
		}
		http.Error(w, "unhandled route: "+r.Method+" "+path, http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	return srv, state
}

func (g *gatedMultiBucketGCS) hasSnapshot(bucket, snapID string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	want := "/" + snapID + "/trainer/gcs-index.json"
	for k := range g.buckets[bucket] {
		if strings.HasSuffix(k, want) || k == snapID+"/trainer/gcs-index.json" {
			return true
		}
	}
	return false
}

func TestBucketConsolidationMultiKueueGuardAndScopedOrphanGC(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	t.Run("resolveControllerBuckets falls back to localBucket and fails only when both are empty", func(t *testing.T) {
		eff, loc, explicit, err := resolveControllerBuckets("", "regional-usc1-bkt", "")
		if err != nil || eff != "regional-usc1-bkt" || loc != "regional-usc1-bkt" || explicit {
			t.Fatalf("unexpected fallback result: eff=%q loc=%q explicit=%v err=%v", eff, loc, explicit, err)
		}
		eff2, loc2, explicit2, err2 := resolveControllerBuckets("regional-usc1-bkt", "regional-usc1-bkt", "false")
		if err2 != nil || eff2 != "regional-usc1-bkt" || loc2 != "regional-usc1-bkt" || explicit2 {
			t.Fatalf("expected Helm GCS_STATE_BUCKET_EXPLICIT=false to preserve explicit=false: eff=%q loc=%q explicit=%v err=%v", eff2, loc2, explicit2, err2)
		}
		eff3, loc3, explicit3, err3 := resolveControllerBuckets("shared-us-bkt", "regional-usc1-bkt", "true")
		if err3 != nil || eff3 != "shared-us-bkt" || loc3 != "regional-usc1-bkt" || !explicit3 {
			t.Fatalf("expected explicit shared bucket: eff=%q loc=%q explicit=%v err=%v", eff3, loc3, explicit3, err3)
		}
		if _, _, _, err4 := resolveControllerBuckets("", "", ""); err4 == nil {
			t.Fatal("expected error when both GCS_BUCKET and GCS_LOCAL_BUCKET are empty")
		}
	})

	t.Run("CrossClusterBucketUnset Warning Event fires when stateBucketExplicit=false and stays silent when true", func(t *testing.T) {
		curNow := time.Date(2026, 11, 5, 17, 0, 0, 0, time.UTC)
		ccJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "multikueue-job",
				Namespace: "default",
				UID:       "uid-mk-job",
				Labels: map[string]string{
					labelEnabled:               "true",
					workload.LabelCrossCluster: "true",
				},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true", workload.LabelCrossCluster: "true"}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "ubuntu:24.04",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}}},
				},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(ccJob)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			localBucket:         "regional-usc1-bkt",
			stateBucketExplicit: false,
			storageURI:          "gs://regional-usc1-bkt/hibernaut",
			nowFn:               func() time.Time { return curNow },
			log:                 logr.Discard(),
		}

		ctrl.reconcileWorkloads(ctx)
		ctrl.reconcileWorkloads(ctx) // second pass within 10m should be rate-limited

		evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ccEvents := 0
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonCrossClusterBucketUnset {
				ccEvents++
			}
		}
		if ccEvents != 1 {
			t.Fatalf("expected 1 rate-limited CrossClusterBucketUnset event on Hibernaut CR, got %d", ccEvents)
		}

		// Also verify stockout-evict-after on Pod admission emits warning when stateBucketExplicit=false,
		// and emits zero CrossClusterBucketUnset warnings when stateBucketExplicit=true.
		stockoutPod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "stockout-job-0",
				Namespace:   "default",
				Labels:      map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "multikueue-job"},
				Annotations: map[string]string{workload.AnnotationStockoutEvict: "3m"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "multikueue-job", UID: "uid-mk-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "ubuntu:24.04",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
		}
		rawPod, _ := json.Marshal(stockoutPod)
		respImplicit := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPod},
		})
		if len(respImplicit.Warnings) == 0 || !strings.Contains(respImplicit.Warnings[0], "gcs.bucket") {
			t.Fatalf("expected CrossClusterBucketUnset HTTP warning on stockout-evict-after Pod, got %+v", respImplicit.Warnings)
		}

		ctrl.stateBucketExplicit = true
		respExplicit := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPod},
		})
		if len(respExplicit.Warnings) != 0 {
			t.Fatalf("expected 0 CrossClusterBucketUnset warnings when stateBucketExplicit=true, got %+v", respExplicit.Warnings)
		}
	})

	t.Run("per-bucket fail-closed orphan GC aborts all on effectiveBucket error and isolates extra peer-bucket 403", func(t *testing.T) {
		t.Setenv("GCS_BUCKET", "shared-state-bkt")
		t.Setenv("GCS_LOCAL_BUCKET", "local-usc1-bkt")
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-euw4-bkt")

		srv, gcsState := newGatedMultiBucketGCSServer(t)
		gcsClient := gcsstore.NewClient("shared-state-bkt", "hibernaut")
		gcsClient.RequireSignedManifests = false
		gcsClient.BaseURL = srv.URL
		gcsClient.ChunkSize = 256 * 1024
		gcsClient.Concurrency = 4
		gcsClient.RetryMaxAttempts = 1

		curNow := time.Now().UTC().Truncate(time.Second)
		oldTS := curNow.Add(-2 * time.Hour)
		orphanLocal := workload.FormatShardedSnapshotID("orphan-local-0", oldTS)
		protectedLocal := workload.FormatShardedSnapshotID("protected-local-0", oldTS)
		orphanPeer := workload.FormatShardedSnapshotID("orphan-peer-0", oldTS)

		seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("local-usc1-bkt"), "default", orphanLocal, "trainer")
		seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("local-usc1-bkt"), "default", protectedLocal, "trainer")
		seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("peer-euw4-bkt"), "default", orphanPeer, "trainer")

		if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     "default/protected-workload",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "protected-workload",
			ContainerName:  "trainer",
			LastSnapshotID: protectedLocal,
			SnapshotBucket: "local-usc1-bkt",
			Phase:          "Suspended",
			UpdatedAt:      curNow,
		}); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		k8sClient := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset:           k8sClient,
			gcsClient:           gcsClient,
			localBucket:         "local-usc1-bkt",
			stateBucketExplicit: true,
			storageURI:          "gs://shared-state-bkt/hibernaut",
			podNamespace:        "hibernaut-system",
			podName:             "hibernaut-controller-0",
			orphanSweepGraceSec: 600,
			nowFn:               func() time.Time { return curNow },
			log:                 logr.Discard(),
		}

		// Case 1: 403 on authoritative effectiveBucket -> aborts ALL buckets, increments metric on every failed sweep,
		// and rate-limits OrphanSweepFailed Warning Event to once per 10 minutes.
		gcsState.mu.Lock()
		gcsState.failBuckets["shared-state-bkt"] = http.StatusForbidden
		gcsState.mu.Unlock()

		baseSweepErrs := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
		ctrl.sweepOrphanSnapshots(ctx, nil)
		curNow = curNow.Add(2 * time.Minute)
		ctrl.sweepOrphanSnapshots(ctx, nil)

		afterEffFail := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
		if afterEffFail != baseSweepErrs+2 {
			t.Fatalf("expected hibernaut_orphan_sweep_errors_total to increment by 2 across 2 failed sweeps, got %d -> %d", baseSweepErrs, afterEffFail)
		}
		if !gcsState.hasSnapshot("local-usc1-bkt", orphanLocal) || !gcsState.hasSnapshot("peer-euw4-bkt", orphanPeer) {
			t.Fatal("expected fail-closed skip across ALL buckets when effectiveBucket ReferencedWorkloadSnapshots fails")
		}
		evList1, _ := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
		sweepEvents1 := 0
		for _, ev := range evList1.Items {
			if ev.Reason == events.ReasonOrphanSweepFailed {
				sweepEvents1++
			}
		}
		if sweepEvents1 != 1 {
			t.Fatalf("expected 1 rate-limited OrphanSweepFailed event within 10m window, got %d", sweepEvents1)
		}

		// Case 2 (fail-closed update): effectiveBucket + localBucket succeed, extra peer bucket
		// peer-euw4-bkt returns 403 -> sweep aborts fail-closed across all buckets so cross-bucket
		// WorkloadState references cannot be missed, retaining orphanLocal, protectedLocal, and orphanPeer.
		gcsState.mu.Lock()
		delete(gcsState.failBuckets, "shared-state-bkt")
		gcsState.failBuckets["peer-euw4-bkt"] = http.StatusForbidden
		gcsState.mu.Unlock()

		curNow = curNow.Add(11 * time.Minute)
		ctrl.sweepOrphanSnapshots(ctx, nil)

		afterPeerFail := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
		if afterPeerFail != afterEffFail+1 {
			t.Fatalf("expected hibernaut_orphan_sweep_errors_total to increment by 1 for peer-bucket 403, got %d -> %d", afterEffFail, afterPeerFail)
		}
		if !gcsState.hasSnapshot("local-usc1-bkt", orphanLocal) {
			t.Fatal("expected fail-closed skip of local-usc1-bkt deletion when peer-euw4-bkt ReferencedWorkloadSnapshots returns 403")
		}
		if !gcsState.hasSnapshot("local-usc1-bkt", protectedLocal) {
			t.Fatal("expected WorkloadState-referenced snapshot in local-usc1-bkt to remain protected")
		}
		if !gcsState.hasSnapshot("peer-euw4-bkt", orphanPeer) {
			t.Fatal("expected failed peer bucket peer-euw4-bkt to retain snapshots")
		}

		// Case 3: once peer-euw4-bkt is readable again, orphanLocal is swept from local-usc1-bkt,
		// protectedLocal remains protected via WorkloadState, and orphanPeer in read-only peer-euw4-bkt
		// is never deleted by this cluster's orphan sweep.
		gcsState.mu.Lock()
		delete(gcsState.failBuckets, "peer-euw4-bkt")
		gcsState.mu.Unlock()

		curNow = curNow.Add(1 * time.Minute)
		ctrl.sweepOrphanSnapshots(ctx, nil)

		if gcsState.hasSnapshot("local-usc1-bkt", orphanLocal) {
			t.Fatal("expected unreferenced orphan in local-usc1-bkt to be swept once all allowed buckets are readable")
		}
		if !gcsState.hasSnapshot("local-usc1-bkt", protectedLocal) {
			t.Fatal("expected WorkloadState-referenced snapshot in local-usc1-bkt to remain protected")
		}
		if !gcsState.hasSnapshot("peer-euw4-bkt", orphanPeer) {
			t.Fatal("expected read-only peer bucket peer-euw4-bkt to retain snapshots")
		}
	})

	t.Run("startup checkStateBucketAccessOnce emits StateBucketCheckFailed on 403 without failing /readyz, and syncWorkloadStateToGCS surfaces write errors", func(t *testing.T) {
		srv, gcsState := newGatedMultiBucketGCSServer(t)
		gcsState.locations["state-check-bkt"] = "US-CENTRAL1"

		gcsClient := gcsstore.NewClient("state-check-bkt", "hibernaut")
		gcsClient.BaseURL = srv.URL
		gcsClient.RetryMaxAttempts = 1

		curNow := time.Date(2026, 11, 5, 18, 0, 0, 0, time.UTC)
		k8sClient := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset:    k8sClient,
			gcsClient:    gcsClient,
			podNamespace: "hibernaut-system",
			podName:      "hibernaut-controller-0",
			nowFn:        func() time.Time { return curNow },
			log:          logr.Discard(),
		}
		ctrl.initialTokenMinted.Store(true)

		// Healthy bucket check -> zero StateBucketCheckFailed events.
		ctrl.checkStateBucketAccessOnce(ctx)
		evsOK, _ := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
		if len(evsOK.Items) != 0 {
			t.Fatalf("expected 0 warning events on healthy bucket check, got %+v", evsOK.Items)
		}

		// 403 bucket check -> emits StateBucketCheckFailed while /readyz remains 200 OK.
		gcsState.mu.Lock()
		gcsState.failBuckets["state-check-bkt"] = http.StatusForbidden
		gcsState.mu.Unlock()
		ctrl.checkStateBucketAccessOnce(ctx)

		rec := httptest.NewRecorder()
		ctrl.handleReadyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("startup state bucket check failure must not gate /readyz, got HTTP %d", rec.Code)
		}
		evsFail, _ := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
		foundBucketCheckEv := false
		for _, ev := range evsFail.Items {
			if ev.Reason == events.ReasonStateBucketCheckFailed {
				foundBucketCheckEv = true
			}
		}
		if !foundBucketCheckEv {
			t.Fatal("expected StateBucketCheckFailed Warning Event on 403")
		}

		// SaveWorkloadState failure in syncWorkloadStateToGCS -> increments metric and emits rate-limited WorkloadStateSyncFailed on Hibernaut CR.
		gcsState.mu.Lock()
		delete(gcsState.failBuckets, "state-check-bkt")
		gcsState.failStates = true
		gcsState.mu.Unlock()

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sync-err-job", "namespace": "default", "uid": "uid-sync-err"},
				"spec":       map[string]interface{}{"logicalKey": "default/sync-err-job", "workloadKind": "Job", "workloadName": "sync-err-job"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": workload.FormatShardedSnapshotID("sync-err-job-0", curNow),
					"snapshotBucket": "state-check-bkt",
					"containerName":  "trainer",
				},
			},
		}
		baseSyncMetric := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="controller"}`)
		ctrl.syncWorkloadStateToGCS(ctx, sm, "default/sync-err-job")
		curNow = curNow.Add(time.Minute)
		ctrl.syncWorkloadStateToGCS(ctx, sm, "default/sync-err-job")

		afterSyncMetric := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="controller"}`)
		if afterSyncMetric != baseSyncMetric+2 {
			t.Fatalf("expected hibernaut_workload_state_sync_failures_total{component=\"controller\"} to increment by 2, got %d -> %d", baseSyncMetric, afterSyncMetric)
		}
		defaultEvs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		syncEvCount := 0
		for _, ev := range defaultEvs.Items {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed && ev.InvolvedObject.Kind == "Hibernaut" && ev.InvolvedObject.Name == "sync-err-job" {
				syncEvCount++
			}
		}
		if syncEvCount != 1 {
			t.Fatalf("expected 1 rate-limited WorkloadStateSyncFailed event on Hibernaut CR, got %d", syncEvCount)
		}
	})
}

func TestWatchdogClearsCurrentNodeOnPromoteAndRollback(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	curNow := time.Date(2026, 11, 5, 19, 0, 0, 0, time.UTC)
	expiredDeadline := curNow.Add(-2 * time.Minute).Format(time.RFC3339)

	gcsClient, _ := newFakeControllerGCS(t, "watchdog-d1-bkt", "hibernaut")
	snapPromoted := workload.FormatShardedSnapshotID("wd-promote-0", curNow.Add(-3*time.Minute))
	snapPrev := workload.FormatShardedSnapshotID("wd-rollback-0", curNow.Add(-10*time.Minute))
	snapUncommitted := workload.FormatShardedSnapshotID("wd-rollback-0", curNow.Add(-3*time.Minute))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapPromoted, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapPrev, "trainer")

	smPromote := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "wd-promote", "namespace": "default", "uid": "uid-wd-promote"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "wd-promote"},
			"status": map[string]interface{}{
				"phase":                    "Snapshotting",
				"inProgressSnapshotID":     snapPromoted,
				"inProgressSnapshotBucket": "watchdog-d1-bkt",
				"containerName":            "trainer",
				"currentNode":              "stale-source-node-a",
				"targetNode":               "dest-node-b",
				"captureDeadline":          expiredDeadline,
				"lastTransitionTime":       expiredDeadline,
			},
		},
	}
	smRollback := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "wd-rollback", "namespace": "default", "uid": "uid-wd-rollback"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "wd-rollback"},
			"status": map[string]interface{}{
				"phase":                    "Snapshotting",
				"lastSnapshotID":           snapPrev,
				"snapshotBucket":           "watchdog-d1-bkt",
				"inProgressSnapshotID":     snapUncommitted,
				"inProgressSnapshotBucket": "watchdog-d1-bkt",
				"containerName":            "trainer",
				"currentNode":              "stale-source-node-c",
				"targetNode":               "dest-node-d",
				"captureDeadline":          expiredDeadline,
				"lastTransitionTime":       expiredDeadline,
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smPromote, smRollback)
	ctrl := &Controller{
		clientset:  k8sClient,
		dynClient:  dynClient,
		gcsClient:  gcsClient,
		storageURI: "gs://watchdog-d1-bkt/hibernaut",
		nowFn:      func() time.Time { return curNow },
		log:        logr.Discard(),
	}
	ctrl.startAsyncDeleteWorkers(ctx, 2)

	updatedPromote := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smPromote, desiredMigration{
		Namespace: "default", Name: "wd-promote", LogicalKey: "default/wd-promote", WorkloadKind: "Job", WorkloadName: "wd-promote",
	})
	promPhase, _, _ := unstructured.NestedString(updatedPromote.Object, "status", "phase")
	promLast, _, _ := unstructured.NestedString(updatedPromote.Object, "status", "lastSnapshotID")
	promCurNode, _, _ := unstructured.NestedString(updatedPromote.Object, "status", "currentNode")
	if promPhase != "Migrating" || promLast != snapPromoted || promCurNode != "" {
		t.Fatalf("watchdog promote failed: phase=%q lastSnap=%q currentNode=%q", promPhase, promLast, promCurNode)
	}

	updatedRollback := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smRollback, desiredMigration{
		Namespace: "default", Name: "wd-rollback", LogicalKey: "default/wd-rollback", WorkloadKind: "Job", WorkloadName: "wd-rollback",
	})
	rbPhase, _, _ := unstructured.NestedString(updatedRollback.Object, "status", "phase")
	rbLast, _, _ := unstructured.NestedString(updatedRollback.Object, "status", "lastSnapshotID")
	rbInProg, _, _ := unstructured.NestedString(updatedRollback.Object, "status", "inProgressSnapshotID")
	rbCurNode, _, _ := unstructured.NestedString(updatedRollback.Object, "status", "currentNode")
	if rbPhase != "Migrating" || rbLast != snapPrev || rbInProg != "" || rbCurNode != "" {
		t.Fatalf("watchdog rollback failed: phase=%q lastSnap=%q inProg=%q currentNode=%q", rbPhase, rbLast, rbInProg, rbCurNode)
	}
}

func TestDynamicNodeSetBypassedWithoutCRCreation(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	nodeSetV2GVR := schema.GroupVersionResource{Group: "slinky.slurm.net", Version: "v2", Resource: "nodesets"}
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		nodeSetV2GVR:            "NodeSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	nsV2 := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "slinky.slurm.net/v2",
			"kind":       "NodeSet",
			"metadata": map[string]interface{}{
				"name":      "slurm-gpu-v2",
				"namespace": "slurm",
				"uid":       "uid-nodeset-v2",
				"labels":    map[string]interface{}{labelEnabled: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(1),
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, nsV2)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		stateBucketExplicit: true,
		storageURI:          "gs://slurm-bkt/hibernaut",
		log:                 logr.Discard(),
	}

	ctrl.reconcileWorkloads(ctx)
	smList, err := dynClient.Resource(hibernautGVR).Namespace("slurm").List(ctx, metav1.ListOptions{})
	if err != nil || len(smList.Items) != 0 {
		t.Fatalf("expected 0 Hibernaut CRs created for Slinky NodeSet, got %d (err=%v)", len(smList.Items), err)
	}

	podV2 := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "slurm-gpu-v2-0",
			Namespace: "slurm",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "slinky.slurm.net/v2",
				Kind:               "NodeSet",
				Name:               "slurm-gpu-v2",
				UID:                "uid-nodeset-v2",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "slurmd",
				Image: "ghcr.io/slinkyproject/slurmd:26.05-ubuntu24.04",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	rawV2, _ := json.Marshal(podV2)
	respV2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "slurm",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawV2},
	})
	if !respV2.Allowed || len(respV2.Patch) == 0 {
		t.Fatalf("expected slurm-gpu-v2-0 Pod to be bypassed fail-open, got %+v", respV2)
	}
	annsV2 := extractPatchedPodAnnotations(t, respV2.Patch)
	if annsV2[workload.AnnotationBypassed] != "true" {
		t.Fatalf("expected bypassed=true on slurm-gpu-v2-0, got: %+v", annsV2)
	}
}

func TestHelmChartCloudBuildAndSetVersion(t *testing.T) {
	helmBin := resolveHelmBinaryForTest(t)
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	chartDir := filepath.Join(repoRoot, "deploy", "charts", "gke-hibernaut")

	const testChartDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	t.Run("localBucket-only install succeeds, sets webhook NoneOnDryRun, probe timeouts 4/5, agent knobs, and omits GCS_HTTP_TRANSPORTS when 0", func(t *testing.T) {
		cmd := exec.Command(helmBin, "template", "gke-hibernaut", chartDir, "--namespace", "hibernaut-system", "--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut", "--set", "image.digest="+testChartDigest, "--set", "gcs.localBucket=regional-only-bkt")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected helm template with only gcs.localBucket to succeed: %v\n%s", err, string(out))
		}
		docs := splitYAMLDocsByKindAndName(string(out))

		whDoc := docs["MutatingWebhookConfiguration/z-hibernaut-webhook"]
		if !strings.Contains(whDoc, "sideEffects: NoneOnDryRun") {
			t.Fatalf("expected sideEffects: NoneOnDryRun in webhook.yaml:\n%s", whDoc)
		}

		ctrlDoc := docs["Deployment/hibernaut-controller"]
		if !docHasEnvValue(ctrlDoc, "GCS_BUCKET", "regional-only-bkt") ||
			!docHasEnvValue(ctrlDoc, "GCS_LOCAL_BUCKET", "regional-only-bkt") ||
			!docHasEnvValue(ctrlDoc, "GCS_STATE_BUCKET_EXPLICIT", "false") {
			t.Fatalf("expected effective GCS_BUCKET fallback + GCS_STATE_BUCKET_EXPLICIT=false in controller:\n%s", ctrlDoc)
		}
		if strings.Contains(ctrlDoc, "GCS_HTTP_TRANSPORTS") {
			t.Fatalf("expected GCS_HTTP_TRANSPORTS omitted when gcs.httpTransports=0 in controller:\n%s", ctrlDoc)
		}
		if !strings.Contains(ctrlDoc, "readinessProbe:\n          httpGet:\n            path: /readyz\n            port: 8443\n            scheme: HTTPS\n          initialDelaySeconds: 2\n          periodSeconds: 5\n          timeoutSeconds: 4") &&
			!strings.Contains(ctrlDoc, "readinessProbe:\n                httpGet:\n                  path: /readyz\n                  port: 8443\n                  scheme: HTTPS\n                initialDelaySeconds: 2\n                periodSeconds: 5\n                timeoutSeconds: 4") {
			t.Fatalf("expected readinessProbe timeoutSeconds: 4 (periodSeconds: 5) in controller.yaml:\n%s", ctrlDoc)
		}
		if !strings.Contains(ctrlDoc, "livenessProbe:\n          httpGet:\n            path: /healthz\n            port: 8443\n            scheme: HTTPS\n          initialDelaySeconds: 5\n          periodSeconds: 10\n          timeoutSeconds: 5") &&
			!strings.Contains(ctrlDoc, "livenessProbe:\n                httpGet:\n                  path: /healthz\n                  port: 8443\n                  scheme: HTTPS\n                initialDelaySeconds: 5\n                periodSeconds: 10\n                timeoutSeconds: 5") {
			t.Fatalf("expected livenessProbe timeoutSeconds: 5 in controller.yaml:\n%s", ctrlDoc)
		}

		agentDoc := docs["DaemonSet/hibernaut-agent"]
		if !docHasEnvValue(agentDoc, "GCS_BUCKET", "regional-only-bkt") ||
			!docHasEnvValue(agentDoc, "HIBERNAUT_DEFER_SOURCE_KILL", "commit") ||
			!docHasEnvValue(agentDoc, "HIBERNAUT_PAUSE_NVML_COLLECTORS", "auto") {
			t.Fatalf("expected effective GCS_BUCKET + HIBERNAUT_DEFER_SOURCE_KILL=commit + HIBERNAUT_PAUSE_NVML_COLLECTORS=auto in agent:\n%s", agentDoc)
		}
		if strings.Contains(agentDoc, "GCS_HTTP_TRANSPORTS") {
			t.Fatalf("expected GCS_HTTP_TRANSPORTS omitted when gcs.httpTransports=0 in agent:\n%s", agentDoc)
		}

		vapDoc := docs["ValidatingAdmissionPolicy/hibernaut-pod-annotation-guard"]
		for _, allowedLbl := range []string{
			`"hibernaut.gke.io/allow-statefulset"`,
			`"hibernaut.gke.io/workload-key"`,
			`"hibernaut.gke.io/cross-cluster"`,
		} {
			if !strings.Contains(vapDoc, allowedLbl) {
				t.Fatalf("expected %s in hibernaut-pod-annotation-guard ValidatingAdmissionPolicy:\n%s", allowedLbl, vapDoc)
			}
		}
	})

	t.Run("helm template fails closed when both gcs.bucket and gcs.localBucket are empty", func(t *testing.T) {
		cmd := exec.Command(helmBin, "template", "gke-hibernaut", chartDir, "--namespace", "hibernaut-system", "--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut", "--set", "image.digest="+testChartDigest)
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "Either gcs.bucket or gcs.localBucket is required") {
			t.Fatalf("expected helm template with empty buckets to fail with clear error, got err=%v out=%s", err, string(out))
		}
	})

	t.Run("helm template fails closed when image.repository is empty", func(t *testing.T) {
		cmd := exec.Command(helmBin, "template", "gke-hibernaut", chartDir, "--namespace", "hibernaut-system", "--set", "image.digest="+testChartDigest, "--set", "gcs.bucket=shared-us-bkt")
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), "image.repository is required") {
			t.Fatalf("expected helm template with empty image.repository to fail with clear error, got err=%v out=%s", err, string(out))
		}
	})

	t.Run("helm template requires image.digest by default and supports explicit image.allowTagOnly opt-in", func(t *testing.T) {
		missingDigestCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest=",
			"--set", "gcs.bucket=shared-us-bkt",
		)
		missingOut, missingErr := missingDigestCmd.CombinedOutput()
		if missingErr == nil || !strings.Contains(string(missingOut), "image.digest is required") || !strings.Contains(string(missingOut), "image.allowTagOnly=true") {
			t.Fatalf("expected helm template with empty image.digest to fail with actionable message, got err=%v out=%s", missingErr, string(missingOut))
		}

		badDigestCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest=sha256:not-valid",
			"--set", "gcs.bucket=shared-us-bkt",
		)
		if badOut, badErr := badDigestCmd.CombinedOutput(); badErr == nil || !strings.Contains(string(badOut), "64-character lowercase hex digest") {
			t.Fatalf("expected helm template to reject malformed image.digest, got err=%v out=%s", badErr, string(badOut))
		}

		tagOptInCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest=",
			"--set", "image.allowTagOnly=true",
			"--set", "image.tag=v0.1.0-custom",
			"--set", "gcs.bucket=shared-us-bkt",
		)
		tagOut, tagErr := tagOptInCmd.CombinedOutput()
		if tagErr != nil {
			t.Fatalf("expected image.allowTagOnly=true to succeed without digest: %v\n%s", tagErr, string(tagOut))
		}
		if !strings.Contains(string(tagOut), "example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut:v0.1.0-custom") {
			t.Fatalf("expected tag-only image reference in output:\n%s", string(tagOut))
		}
	})

	t.Run("ComputeClass renders agent.nodeSelector merged with computeClasses.nodeLabels and enforces GKE Warden reserved-key guard", func(t *testing.T) {
		cmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest="+testChartDigest,
			"--set", "gcs.bucket=shared-us-bkt",
			"--set", "gcs.httpTransports=16",
			"--set", "computeClasses.flexStartClasses=true",
			"--set", "agent.nodeSelector.hibernaut-enabled=true",
			"--set", `agent.nodeSelector.cloud\.google\.com/gke-spot=true`,
			"--set", "agent.nodeSelector.pool=agent-default",
			"--set", "computeClasses.nodeLabels.pool=cc-override",
			"--set", "computeClasses.nodeLabels.tier=spot-gpu",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template failed: %v\n%s", err, string(out))
		}
		docs := splitYAMLDocsByKindAndName(string(out))

		if !docHasEnvValue(docs["Deployment/hibernaut-controller"], "GCS_HTTP_TRANSPORTS", "16") ||
			!docHasEnvValue(docs["Deployment/hibernaut-controller"], "GCS_STATE_BUCKET_EXPLICIT", "true") ||
			!docHasEnvValue(docs["DaemonSet/hibernaut-agent"], "GCS_HTTP_TRANSPORTS", "16") {
			t.Fatal("expected GCS_HTTP_TRANSPORTS=16 and GCS_STATE_BUCKET_EXPLICIT=true when explicitly set")
		}

		for _, ccKey := range []string{"ComputeClass/hibernaut-spot-h100", "ComputeClass/hibernaut-flex-start-h100"} {
			ccDoc := docs[ccKey]
			for _, wantLine := range []string{
				"  nodePoolConfig:\n",
				"    nodeLabels:\n",
				`      "hibernaut-enabled": "true"`,
				`      "pool": "cc-override"`,
				`      "tier": "spot-gpu"`,
			} {
				if !strings.Contains(ccDoc, wantLine) {
					t.Fatalf("expected %s to contain %q, got:\n%s", ccKey, wantLine, ccDoc)
				}
			}
			if strings.Contains(ccDoc, `"pool": "agent-default"`) {
				t.Fatalf("expected computeClasses.nodeLabels to override agent.nodeSelector on collision in %s:\n%s", ccKey, ccDoc)
			}
			if strings.Contains(ccDoc, `"cloud.google.com/gke-spot"`) {
				t.Fatalf("expected automatic system label cloud.google.com/gke-spot to be omitted from ComputeClass nodeLabels in %s:\n%s", ccKey, ccDoc)
			}
		}

		wardenCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest="+testChartDigest,
			"--set", "gcs.bucket=shared-us-bkt",
			"--set", `agent.nodeSelector.hibernaut\.gke\.io/enabled=true`,
		)
		wardenOut, wardenErr := wardenCmd.CombinedOutput()
		if wardenErr == nil || !strings.Contains(string(wardenOut), "custom-compute-class-limitation") {
			t.Fatalf("expected helm template to fail fast on reserved gke.io ComputeClass nodeLabel, got err=%v out=%s", wardenErr, string(wardenOut))
		}
	})

	t.Run("NOTES.txt renders warnings for empty gcs.bucket and empty agent.nodeSelector and suppresses them when configured", func(t *testing.T) {
		tmpChart := filepath.Join(t.TempDir(), "gke-hibernaut")
		for _, sub := range []string{"", "templates"} {
			if err := os.MkdirAll(filepath.Join(tmpChart, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range []string{"Chart.yaml", "values.yaml", filepath.Join("templates", "_helpers.tpl")} {
			raw, err := os.ReadFile(filepath.Join(chartDir, f))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(tmpChart, f), raw, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		notesRaw, err := os.ReadFile(filepath.Join(chartDir, "templates", "NOTES.txt"))
		if err != nil {
			t.Fatal(err)
		}
		// Render NOTES.txt byte-for-byte through the real Helm template engine offline via include.
		tplBody := "{{- define \"notes_test\" -}}\n" + string(notesRaw) + "\n{{- end -}}\n"
		if err := os.WriteFile(filepath.Join(tmpChart, "templates", "_notes_test.tpl"), []byte(tplBody), 0o644); err != nil {
			t.Fatal(err)
		}
		wrapperYAML := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-render\ndata:\n  notes: |\n{{ include \"notes_test\" . | indent 4 }}\n"
		if err := os.WriteFile(filepath.Join(tmpChart, "templates", "notes-render.yaml"), []byte(wrapperYAML), 0o644); err != nil {
			t.Fatal(err)
		}

		warnCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", tmpChart,
			"--show-only", "templates/notes-render.yaml",
			"--namespace", "hibernaut-system",
			"--set", "gcs.localBucket=regional-usc1-bkt",
		)
		warnOut, err := warnCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template NOTES.txt failed: %v\n%s", err, string(warnOut))
		}
		notesWarn := string(warnOut)
		if !strings.Contains(notesWarn, "WARNING: gcs.bucket was not set") || !strings.Contains(notesWarn, "Cross-cluster MultiKueue continuation is disabled") {
			t.Fatalf("expected NOTES.txt MultiKueue warning when gcs.bucket is empty:\n%s", notesWarn)
		}
		if !strings.Contains(notesWarn, "NOTE: agent.nodeSelector is empty and agent.gpuNodesOnly=true") || !strings.Contains(notesWarn, "--set agent.nodeSelector.hibernaut-enabled=true") {
			t.Fatalf("expected NOTES.txt ComputeClass-aware note when agent.nodeSelector is empty and gpuNodesOnly=true:\n%s", notesWarn)
		}

		allNodesWarnCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", tmpChart,
			"--show-only", "templates/notes-render.yaml",
			"--namespace", "hibernaut-system",
			"--set", "gcs.bucket=shared-us-bkt",
			"--set", "agent.gpuNodesOnly=false",
		)
		allNodesOut, err := allNodesWarnCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template NOTES.txt with gpuNodesOnly=false failed: %v\n%s", err, string(allNodesOut))
		}
		if !strings.Contains(string(allNodesOut), "WARNING: agent.nodeSelector is empty and agent.gpuNodesOnly=false") {
			t.Fatalf("expected NOTES.txt warning when agent.nodeSelector is empty and agent.gpuNodesOnly=false:\n%s", string(allNodesOut))
		}

		cleanCmd := exec.Command(
			helmBin, "template", "gke-hibernaut", tmpChart,
			"--show-only", "templates/notes-render.yaml",
			"--namespace", "hibernaut-system",
			"--set", "gcs.bucket=shared-us-bkt",
			"--set", "agent.nodeSelector.hibernaut-enabled=true",
		)
		cleanOut, err := cleanCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template NOTES.txt with explicit settings failed: %v\n%s", err, string(cleanOut))
		}
		notesClean := string(cleanOut)
		if strings.Contains(notesClean, "WARNING: gcs.bucket was not set") || strings.Contains(notesClean, "agent.nodeSelector is empty") {
			t.Fatalf("expected NOTES.txt warnings/notes to be suppressed when gcs.bucket and agent.nodeSelector are set:\n%s", notesClean)
		}
	})

	t.Run("hack/set-version.sh supports optional @sha256 digest and cleanly clears stale digest when omitted", func(t *testing.T) {
		tmpRepo := t.TempDir()
		relFiles := []string{
			"VERSION",
			"Dockerfile",
			"THIRD_PARTY_NOTICES.md",
			"hack/set-version.sh",
			"deploy/charts/gke-hibernaut/Chart.yaml",
			"deploy/charts/gke-hibernaut/values.yaml",
			"cmd/hibernaut-controller/security_ha.go",
		}
		for _, rel := range relFiles {
			raw, err := os.ReadFile(filepath.Join(repoRoot, rel))
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			dst := filepath.Join(tmpRepo, rel)
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(dst, raw, 0o755); err != nil {
				t.Fatal(err)
			}
		}

		testDigest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		runSetVer := func(args ...string) ([]byte, error) {
			cmd := exec.Command("bash", append([]string{filepath.Join(tmpRepo, "hack/set-version.sh")}, args...)...)
			cmd.Env = append(os.Environ(), "SKIP_RENDER_MANIFESTS=1")
			return cmd.CombinedOutput()
		}

		if out, err := runSetVer("0.1.0-alpha.10", testDigest); err != nil {
			t.Fatalf("set-version.sh with digest failed: %v\n%s", err, string(out))
		}
		valsPinned, _ := os.ReadFile(filepath.Join(tmpRepo, "deploy/charts/gke-hibernaut/values.yaml"))
		secPinned, _ := os.ReadFile(filepath.Join(tmpRepo, "cmd/hibernaut-controller/security_ha.go"))
		if !strings.Contains(string(valsPinned), `digest: "`+testDigest+`"`) {
			t.Fatalf("expected values.yaml to pin digest %s", testDigest)
		}
		if !strings.Contains(string(secPinned), `:v0.1.0-alpha.10@`+testDigest+`"`) {
			t.Fatalf("expected security_ha.go defaultHibernautInitImage to pin @%s, got:\n%s", testDigest, string(secPinned))
		}
		tpPinned, _ := os.ReadFile(filepath.Join(tmpRepo, "THIRD_PARTY_NOTICES.md"))
		if !strings.Contains(string(tpPinned), "# Third-Party Notices (`v0.1.0-alpha.10`)") || !strings.Contains(string(tpPinned), "(`v0.1.0-alpha.10`) incorporates") {
			t.Fatalf("expected THIRD_PARTY_NOTICES.md to update to v0.1.0-alpha.10, got:\n%s", string(tpPinned))
		}

		// Omitting digest on next bump must strip stale @sha256 cleanly!
		if out, err := runSetVer("0.1.0-alpha.11"); err != nil {
			t.Fatalf("set-version.sh without digest failed: %v\n%s", err, string(out))
		}
		valsCleared, _ := os.ReadFile(filepath.Join(tmpRepo, "deploy/charts/gke-hibernaut/values.yaml"))
		secCleared, _ := os.ReadFile(filepath.Join(tmpRepo, "cmd/hibernaut-controller/security_ha.go"))
		tpCleared, _ := os.ReadFile(filepath.Join(tmpRepo, "THIRD_PARTY_NOTICES.md"))
		if !strings.Contains(string(valsCleared), `digest: ""`) {
			t.Fatalf("expected values.yaml digest cleared to empty string:\n%s", string(valsCleared))
		}
		if !strings.Contains(string(secCleared), `:v0.1.0-alpha.11"`) || strings.Contains(string(secCleared), "@sha256:") {
			t.Fatalf("expected security_ha.go to clear stale @sha256 digest:\n%s", string(secCleared))
		}
		if !strings.Contains(string(tpCleared), "# Third-Party Notices (`v0.1.0-alpha.11`)") || !strings.Contains(string(tpCleared), "(`v0.1.0-alpha.11`) incorporates") {
			t.Fatalf("expected THIRD_PARTY_NOTICES.md to update to v0.1.0-alpha.11, got:\n%s", string(tpCleared))
		}

		// Invalid digest format must fail closed.
		if _, err := runSetVer("0.1.0-alpha.11", "sha256:not-64-hex"); err == nil {
			t.Fatal("expected set-version.sh to reject malformed sha256 digest")
		}
	})

	t.Run("cloudbuild.yaml stamps _GIT_COMMIT and fails closed when non-dev build resolves GIT_COMMIT=unknown", func(t *testing.T) {
		cbBytes, err := os.ReadFile(filepath.Join(repoRoot, "cloudbuild.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		cbText := string(cbBytes)
		if !strings.Contains(cbText, `_GIT_COMMIT: ""`) {
			t.Fatalf("expected _GIT_COMMIT substitution in cloudbuild.yaml:\n%s", cbText)
		}

		re := regexp.MustCompile(`(?s)id: build-runtime-image.*?- \|\n(.*)`)
		m := re.FindStringSubmatch(cbText)
		if len(m) != 2 {
			t.Fatalf("failed to extract bash script from cloudbuild.yaml:\n%s", cbText)
		}
		var scriptLines []string
		for _, line := range strings.Split(m[1], "\n") {
			if strings.HasPrefix(line, "        ") {
				scriptLines = append(scriptLines, strings.TrimPrefix(line, "        "))
			} else if strings.TrimSpace(line) == "" {
				scriptLines = append(scriptLines, "")
			} else {
				break
			}
		}
		rawScript := strings.Join(scriptLines, "\n")

		tmpBin := t.TempDir()
		dockerLog := filepath.Join(tmpBin, "docker.log")
		fakeDocker := filepath.Join(tmpBin, "docker")
		if err := os.WriteFile(fakeDocker, []byte("#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> \""+dockerLog+"\"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmpBin, "VERSION"), []byte("0.1.0-alpha.10\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		runCloudBuildStep := func(verSub, gitCommitSub, shortSHA string) ([]byte, error) {
			expanded := rawScript
			expanded = strings.ReplaceAll(expanded, "${_VERSION}", verSub)
			expanded = strings.ReplaceAll(expanded, "${_GIT_COMMIT}", gitCommitSub)
			expanded = strings.ReplaceAll(expanded, "${SHORT_SHA}", shortSHA)
			expanded = strings.ReplaceAll(expanded, "${_IMAGE_REPO}", "example-docker.pkg.dev/proj/repo/gke-hibernaut")
			expanded = strings.ReplaceAll(expanded, "$${", "${")
			expanded = strings.ReplaceAll(expanded, "$$(", "$(")
			cmd := exec.Command("bash", "-euo", "pipefail", "-c", expanded)
			cmd.Dir = tmpBin
			cmd.Env = append(os.Environ(), "PATH="+tmpBin+":"+os.Getenv("PATH"))
			return cmd.CombinedOutput()
		}

		// 1. Release build without _GIT_COMMIT or SHORT_SHA MUST fail closed with exit 1.
		if out, err := runCloudBuildStep("0.1.0-alpha.10", "", ""); err == nil || !strings.Contains(string(out), "GIT_COMMIT=unknown") {
			t.Fatalf("expected non-dev cloudbuild step with unknown commit to fail closed, got err=%v out=%s", err, string(out))
		}

		// 2. Release build with _GIT_COMMIT stamps GIT_COMMIT build-arg cleanly.
		_ = os.Remove(dockerLog)
		if out, err := runCloudBuildStep("0.1.0-alpha.10", "6d1f8bab1234", ""); err != nil {
			t.Fatalf("expected cloudbuild step with _GIT_COMMIT to succeed: %v\n%s", err, string(out))
		}
		logged, _ := os.ReadFile(dockerLog)
		if !strings.Contains(string(logged), "--build-arg VERSION=0.1.0-alpha.10 --build-arg GIT_COMMIT=6d1f8bab1234") {
			t.Fatalf("expected docker build args with VERSION and GIT_COMMIT, got:\n%s", string(logged))
		}

		// 3. Explicit dev build is allowed with unknown commit.
		if out, err := runCloudBuildStep("dev", "", ""); err != nil {
			t.Fatalf("expected _VERSION=dev build to allow unknown commit: %v\n%s", err, string(out))
		}

		// 4. .git-free customer bundle build resolves SOURCE_COMMIT when _GIT_COMMIT and SHORT_SHA are empty.
		_ = os.Remove(dockerLog)
		if err := os.WriteFile(filepath.Join(tmpBin, "SOURCE_COMMIT"), []byte("acb89ffc7a66\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if out, err := runCloudBuildStep("0.1.0-alpha.10", "", ""); err != nil {
			t.Fatalf("expected .git-free SOURCE_COMMIT cloudbuild step to succeed: %v\n%s", err, string(out))
		}
		loggedSourceCommit, _ := os.ReadFile(dockerLog)
		if !strings.Contains(string(loggedSourceCommit), "--build-arg VERSION=0.1.0-alpha.10 --build-arg GIT_COMMIT=acb89ffc7a66") {
			t.Fatalf("expected docker build args from SOURCE_COMMIT, got:\n%s", string(loggedSourceCommit))
		}

		// 5. Empty _VERSION="" and leading 'v' in _VERSION both fail fast in Step 1 before docker build runs.
		if out, err := runCloudBuildStep("", "acb89ffc7a66", ""); err == nil || !strings.Contains(string(out), "_VERSION substitution must not be empty") {
			t.Fatalf("expected empty _VERSION to fail fast, got err=%v out=%s", err, string(out))
		}
		if out, err := runCloudBuildStep("v0.1.0", "acb89ffc7a66", ""); err == nil || !strings.Contains(string(out), "must omit a leading 'v'") {
			t.Fatalf("expected leading 'v' in _VERSION to fail fast, got err=%v out=%s", err, string(out))
		}
	})
}
