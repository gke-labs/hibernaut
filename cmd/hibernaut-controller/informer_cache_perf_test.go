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
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	fakediscovery "k8s.io/client-go/discovery/fake"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func waitForInformersReadyForTest(t *testing.T, ctrl *Controller) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ctrl.listersReady() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for controller informersSynced/listersReady")
}

func TestInformerListersByMigrationIndexAndSteadyStateZeroList(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 11, 6, 0, 0, 0, time.UTC)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-gpu-node-1"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "perf-job",
			Namespace: "default",
			UID:       "uid-perf-job",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "default/perf-job",
			},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "perf-sts",
			Namespace: "default",
			UID:       "uid-perf-sts",
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelAllowStatefulSet: "true",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						labelEnabled:                   "true",
						workload.LabelAllowStatefulSet: "true",
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	podByLabel := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "perf-job-pod-0",
			Namespace:         "default",
			UID:               "uid-pod-label",
			CreationTimestamp: metav1.NewTime(curNow.Add(-2 * time.Minute)),
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "perf-job",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "spot-gpu-node-1",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	stsMigName := workload.FixedPodMigrationName(workload.KindStatefulSet, "perf-sts-0")
	podByAnnotation := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "perf-sts-0",
			Namespace:         "default",
			UID:               "uid-pod-ann",
			CreationTimestamp: metav1.NewTime(curNow.Add(-2 * time.Minute)),
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.LabelMigration: stsMigName,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "spot-gpu-node-1",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	jsObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "perf-js",
				"namespace": "default",
				"uid":       "uid-perf-js",
				"labels":    map[string]interface{}{labelEnabled: "true"},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "trainer",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism": int64(1),
								"completions": int64(1),
								"template": map[string]interface{}{
									"metadata": map[string]interface{}{
										"labels": map[string]interface{}{labelEnabled: "true"},
									},
									"spec": map[string]interface{}{
										"containers": []interface{}{
											map[string]interface{}{
												"name":      "trainer",
												"image":     "pytorch:2.5",
												"resources": map[string]interface{}{"limits": map[string]interface{}{"nvidia.com/gpu": "1"}},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(node, job, sts, podByLabel, podByAnnotation)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsObj)

	ctrl := &Controller{
		clientset:    k8sClient,
		dynClient:    dynClient,
		podNamespace: "hibernaut-system",
		nowFn:        func() time.Time { return curNow },
		log:          logr.Discard(),
	}

	// 1. Without startLeaderInformers (!listersReady()), controller transparently falls back to clientset/dynClient.
	if ctrl.listersReady() {
		t.Fatal("expected listersReady() == false before startLeaderInformers")
	}
	ctrl.reconcileWorkloads(ctx)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "perf-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("fallback reconcileWorkloads failed to create perf-job Hibernaut CR: %v", err)
	}
	fallbackPods, err := ctrl.listPodsForMigrationReadOnly(ctx, "default", stsMigName)
	if err != nil || len(fallbackPods) != 1 || fallbackPods[0].Name != "perf-sts-0" {
		t.Fatalf("expected fallback listPodsForMigrationReadOnly to find annotation-matched pod, got len=%d err=%v", len(fallbackPods), err)
	}

	// 2. Start leader informers and verify "byMigration" pod indexer for both label and annotation keys.
	infCtx, cancelInf := context.WithCancel(ctx)
	defer cancelInf()
	ctrl.startLeaderInformers(infCtx)
	waitForInformersReadyForTest(t, ctrl)

	var k8sListCalls atomic.Int64
	var dynListCalls atomic.Int64
	k8sClient.PrependReactor("list", "*", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		k8sListCalls.Add(1)
		return false, nil, nil
	})
	dynClient.PrependReactor("list", "*", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		dynListCalls.Add(1)
		return false, nil, nil
	})

	// Allow initial informer watches and first settle pass to converge.
	ctrl.reconcileWorkloads(ctx)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sm, ok := ctrl.getCachedHibernautReadOnly("default", "perf-job"); ok && sm != nil {
			tgt, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
			if tgt == "spot-gpu-node-1" {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		ctrl.reconcileWorkloads(ctx)
	}

	k8sListCalls.Store(0)
	dynListCalls.Store(0)

	// Verify "byMigration" index hits both label and annotation without any Pods.List RPC.
	lblIndexed, err := ctrl.listPodsForMigrationReadOnly(ctx, "default", "perf-job")
	if err != nil || len(lblIndexed) != 1 || lblIndexed[0].Name != "perf-job-pod-0" {
		t.Fatalf("expected byMigration index hit for label pod perf-job-pod-0, got %+v err=%v", lblIndexed, err)
	}
	annIndexed, err := ctrl.listPodsForMigrationReadOnly(ctx, "default", stsMigName)
	if err != nil || len(annIndexed) != 1 || annIndexed[0].Name != "perf-sts-0" {
		t.Fatalf("expected byMigration index hit for annotation pod perf-sts-0, got %+v err=%v", annIndexed, err)
	}
	if got := k8sListCalls.Load(); got != 0 {
		t.Fatalf("expected 0 k8s List RPCs during byMigration indexed lookups, got %d", got)
	}

	// 3. Steady-state reconcile passes issue 0 cluster-wide List RPCs.
	for pass := 0; pass < 3; pass++ {
		ctrl.reconcileWorkloads(ctx)
	}
	if gotK8s, gotDyn := k8sListCalls.Load(), dynListCalls.Load(); gotK8s != 0 || gotDyn != 0 {
		t.Fatalf("expected 0 cluster-wide List RPCs across steady-state reconcileWorkloads passes, got k8s=%d dyn=%d", gotK8s, gotDyn)
	}

	// 4. Safety Invariant 1: Updating a CR DeepCopies first and never mutates the cached lister object in place.
	cachedBefore, ok := ctrl.getCachedHibernautReadOnly("default", "perf-job")
	if !ok || cachedBefore == nil {
		t.Fatal("expected perf-job Hibernaut CR in informer cache")
	}
	cachedAnnsSnapshot := mergeStringMaps(nil, cachedBefore.GetAnnotations())

	jobUpdated := job.DeepCopy()
	jobUpdated.Annotations[annPrestageOnSchedule] = "true"
	if _, err := k8sClient.BatchV1().Jobs("default").Update(ctx, jobUpdated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update job: %v", err)
	}
	waitDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitDeadline) {
		if cj := ctrl.getCachedJobReadOnly("default", "perf-job"); cj != nil && cj.Annotations[annPrestageOnSchedule] == "true" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctrl.reconcileWorkloads(ctx)
	updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "perf-job", metav1.GetOptions{})
	if err != nil || updatedSM.GetAnnotations()[annPrestageOnSchedule] != "true" {
		t.Fatalf("expected updated Hibernaut CR to carry %s=true, got err=%v anns=%+v", annPrestageOnSchedule, err, updatedSM.GetAnnotations())
	}
	// cachedBefore pointer obtained prior to Update must still hold its original map without in-place mutation.
	if cachedBefore.GetAnnotations()[annPrestageOnSchedule] != cachedAnnsSnapshot[annPrestageOnSchedule] {
		t.Fatalf("Safety Invariant 1 violation: cached Hibernaut pointer was mutated in place: %+v", cachedBefore.GetAnnotations())
	}

	// 5. Leadership stop resets informersSynced to false and restores fallback behavior.
	cancelInf()
	stopDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(stopDeadline) && ctrl.listersReady() {
		time.Sleep(10 * time.Millisecond)
	}
	if ctrl.listersReady() {
		t.Fatal("expected listersReady() == false after informer context cancellation")
	}
	ctrl.reconcileWorkloads(ctx)
	if k8sListCalls.Load() == 0 {
		t.Fatal("expected fallback to clientset List after informer context cancellation")
	}
}

func TestLiveGetConfirmationBeforeDestructiveGC(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 11, 7, 0, 0, 0, time.UTC)

	gcsClient, gcsSrv := newFakeControllerGCS(t, "gc-safe-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true
	snapID := workload.FormatShardedSnapshotID("lagging-job-0", time.Unix(1795000100, 0))
	orphanButLiveRefSnap := workload.FormatShardedSnapshotID("live-ref-job-0", time.Unix(1795000200, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapID, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", orphanButLiveRefSnap, "trainer")

	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/lagging-job",
		Namespace:      "default",
		WorkloadKind:   workload.KindJob,
		WorkloadName:   "lagging-job",
		ContainerName:  "trainer",
		LastSnapshotID: snapID,
		SnapshotBucket: "gc-safe-bkt",
		Phase:          "Migrating",
		UpdatedAt:      curNow,
	}); err != nil {
		t.Fatalf("SaveWorkloadState: %v", err)
	}

	liveJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lagging-job",
			Namespace: "default",
			UID:       "uid-lagging-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	laggingSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "lagging-job",
				"namespace":  "default",
				"uid":        "uid-sm-lagging",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "lagging-job",
				"logicalKey":   "default/lagging-job",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapID,
				"snapshotBucket": "gc-safe-bkt",
				"containerName":  "trainer",
			},
		},
	}
	liveRefSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "live-ref-job",
				"namespace": "default",
				"uid":       "uid-sm-live-ref",
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "live-ref-job",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": orphanButLiveRefSnap,
				"snapshotBucket": "gc-safe-bkt",
				"containerName":  "trainer",
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(liveJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, laggingSM, liveRefSM)

	var liveJobGets atomic.Int64
	k8sClient.PrependReactor("get", "jobs", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		liveJobGets.Add(1)
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		localBucket:         "gc-safe-bkt",
		orphanSweepGraceSec: 300,
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	// Simulate watch-cache lag: activeMigrations is empty across 3 passes and >60s wall time,
	// while liveJob still exists in kube-apiserver.
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/live-ref-job": true})
	curNow = curNow.Add(45 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/live-ref-job": true})
	curNow = curNow.Add(45 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/live-ref-job": true})

	if liveJobGets.Load() == 0 {
		t.Fatal("expected reconcileHibernautsAndGC to perform live Jobs.Get confirmation before destructive GC")
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "lagging-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("Safety Invariant 2 violation: lagging-job CR was deleted while live Job still existed: %v", err)
	}
	if !gcsSrv.hasSnapshotIndex("gc-safe-bkt", "hibernaut", "default", snapID, "trainer") {
		t.Fatal("Safety Invariant 2 violation: GCS snapshot was deleted while live Job still existed")
	}
	if st, err := gcsClient.LoadWorkloadState(ctx, "default/lagging-job"); err != nil || st == nil {
		t.Fatalf("Safety Invariant 2 violation: WorkloadState was deleted while live Job still existed: err=%v st=%+v", err, st)
	}

	// Also verify sweepOrphanSnapshots performs a live apiserver check before deleting a snapshot
	// omitted from the caller's cached referenced map.
	curNow = time.Unix(1795000200, 0).Add(2 * time.Hour)
	ctrl.sweepOrphanSnapshots(ctx, map[string]bool{snapID: true})
	if !gcsSrv.hasSnapshotIndex("gc-safe-bkt", "hibernaut", "default", orphanButLiveRefSnap, "trainer") {
		t.Fatal("Safety Invariant 2 violation: sweepOrphanSnapshots deleted snapshot still referenced by live Hibernaut CR")
	}

	// Now delete liveJob in apiserver and advance past hysteresis -> destructive GC proceeds cleanly.
	if err := k8sClient.BatchV1().Jobs("default").Delete(ctx, "lagging-job", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete liveJob: %v", err)
	}
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/live-ref-job": true})
	curNow = curNow.Add(65 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/live-ref-job": true})

	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "lagging-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected lagging-job CR to be garbage-collected once live Job was deleted, got err=%v", err)
	}
	if gcsSrv.hasSnapshotIndex("gc-safe-bkt", "hibernaut", "default", snapID, "trainer") {
		t.Fatal("expected lagging-job snapshot to be deleted after live Job deletion was confirmed")
	}
}

func TestWebhookCABundleCacheAndAsyncEvents(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 11, 8, 0, 0, 0, time.UTC)

	mwc := &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: webhookConfigName},
		Webhooks: []admissionregistrationv1.MutatingWebhook{
			{
				Name:         "mutate-pods.hibernaut.gke.io",
				ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("old-ca")},
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(mwc)

	var mwcGets atomic.Int64
	var mwcUpdates atomic.Int64
	k8sClient.PrependReactor("get", "mutatingwebhookconfigurations", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		mwcGets.Add(1)
		return false, nil, nil
	})
	k8sClient.PrependReactor("update", "mutatingwebhookconfigurations", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		mwcUpdates.Add(1)
		return false, nil, nil
	})

	dispCtx, cancelDisp := context.WithCancel(ctx)
	defer cancelDisp()
	asyncDisp := events.NewAsyncDispatcher(dispCtx, k8sClient, 64, 4)
	defer asyncDisp.Close()

	ctrl := &Controller{
		clientset:    k8sClient,
		asyncEvents:  asyncDisp,
		podNamespace: "hibernaut-system",
		podName:      "hibernaut-controller-0",
		nowFn:        func() time.Time { return curNow },
		log:          logr.Discard(),
	}

	ca1 := []byte("-----BEGIN CERTIFICATE-----\nca-bundle-v1\n-----END CERTIFICATE-----\n")
	for i := 0; i < 30; i++ {
		if err := ctrl.patchWebhookCABundle(ctx, ca1); err != nil {
			t.Fatalf("patchWebhookCABundle iter %d: %v", i, err)
		}
		curNow = curNow.Add(2 * time.Second)
	}
	if mwcGets.Load() != 1 || mwcUpdates.Load() != 1 {
		t.Fatalf("expected 1 Get and 1 Update across 30 calls within 5m window, got gets=%d updates=%d", mwcGets.Load(), mwcUpdates.Load())
	}

	// Advance past 5m re-verify interval -> 1 Get, 0 Updates (CA bundle unchanged), then cached again.
	curNow = curNow.Add(5 * time.Minute)
	if err := ctrl.patchWebhookCABundle(ctx, ca1); err != nil {
		t.Fatalf("patchWebhookCABundle reverify: %v", err)
	}
	if err := ctrl.patchWebhookCABundle(ctx, ca1); err != nil {
		t.Fatalf("patchWebhookCABundle post-reverify cached: %v", err)
	}
	if mwcGets.Load() != 2 || mwcUpdates.Load() != 1 {
		t.Fatalf("expected 2 Gets and 1 Update after 5m re-verify, got gets=%d updates=%d", mwcGets.Load(), mwcUpdates.Load())
	}

	// Rotating CA bundle immediately bypasses the 5m cache and updates MutatingWebhookConfiguration.
	ca2 := []byte("-----BEGIN CERTIFICATE-----\nca-bundle-v2\n-----END CERTIFICATE-----\n")
	if err := ctrl.patchWebhookCABundle(ctx, ca2); err != nil {
		t.Fatalf("patchWebhookCABundle rotate: %v", err)
	}
	if mwcGets.Load() != 3 || mwcUpdates.Load() != 2 {
		t.Fatalf("expected immediate Get+Update on CA rotation, got gets=%d updates=%d", mwcGets.Load(), mwcUpdates.Load())
	}

	// Verify async event dispatcher delivery via ctrl.emitEvent + Flush(), plus nil fallback.
	ref := events.ObjectRef{APIVersion: "batch/v1", Kind: "Job", Namespace: "default", Name: "ev-job", UID: "uid-ev-job"}
	for i := 0; i < 12; i++ {
		ctrl.emitEvent(ctx, corev1.EventTypeNormal, "AsyncPerfTest", fmt.Sprintf("async-msg-%d", i), ref)
	}
	asyncDisp.Flush()
	evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil || len(evList.Items) != 12 {
		t.Fatalf("expected 12 flushed async events, got len=%d err=%v", len(evList.Items), err)
	}

	syncCtrl := &Controller{clientset: k8sClient, log: logr.Discard()}
	syncCtrl.emitEvent(ctx, corev1.EventTypeNormal, "SyncFallbackTest", "sync-msg", ref)
	evList2, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if len(evList2.Items) != 13 {
		t.Fatalf("expected synchronous fallback when asyncEvents == nil to emit event 13, got %d", len(evList2.Items))
	}
}

func TestSnapshotIndexLRUSingleflightInvalidationAndProbeOrder(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	curNow := time.Date(2026, 11, 11, 9, 0, 0, 0, time.UTC)

	baseGCS, _ := newFakeControllerGCS(t, "lru-bkt", "hibernaut")
	baseGCS.NamespaceIsolation = true
	baseGCS.RequireSignedManifests = true
	baseGCS.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
	upstreamBaseURL := baseGCS.BaseURL

	snapCustomPref := workload.FormatShardedSnapshotID("pref-job-0", time.Unix(1796000100, 0))
	snapStatusCtr := workload.FormatShardedSnapshotID("status-job-0", time.Unix(1796000200, 0))
	snapConcurrent := workload.FormatShardedSnapshotID("sf-job-0", time.Unix(1796000300, 0))
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapCustomPref, "custom-sidecar-zero")
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapStatusCtr, "custom-status-ctr")
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapConcurrent, "trainer")

	var (
		mu          sync.Mutex
		probedPaths []string
		return503   atomic.Bool
		holdSF      atomic.Bool
		enteredSF   = make(chan struct{}, 32)
		releaseSF   = make(chan struct{})
		indexGets   atomic.Int64
	)

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "gcs-index.json") {
			indexGets.Add(1)
			mu.Lock()
			probedPaths = append(probedPaths, r.URL.Path)
			mu.Unlock()
			if holdSF.Load() {
				enteredSF <- struct{}{}
				select {
				case <-releaseSF:
				case <-r.Context().Done():
					return
				}
			}
			if return503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, upstreamBaseURL+r.URL.RequestURI(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		_, _ = w.Write(buf.Bytes())
	}))
	defer proxySrv.Close()

	gcsCli := gcsstore.NewClient("lru-bkt", "hibernaut")
	gcsCli.BaseURL = proxySrv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RequireSignedManifests = true
	gcsCli.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	ctrl := &Controller{
		clientset:   k8sfake.NewSimpleClientset(),
		dynClient:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
		gcsClient:   gcsCli,
		localBucket: "lru-bkt",
		nowFn:       func() time.Time { return curNow },
		log:         logr.Discard(),
	}

	// 1. preferredContainer and status.containerName are probed FIRST before ["trainer", "pytorch", "worker", "main"].
	cand, bkt, ok, tErr := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapCustomPref, "custom-sidecar-zero")
	if !ok || tErr != nil || cand != "custom-sidecar-zero" || bkt != "lru-bkt" {
		t.Fatalf("expected custom-sidecar-zero hit, got cand=%q bkt=%q ok=%v err=%v", cand, bkt, ok, tErr)
	}
	if indexGets.Load() != 1 {
		t.Fatalf("expected preferredContainer to be probed first in 1 GET without probing defaults, got %d GETs (%v)", indexGets.Load(), probedPaths)
	}

	smWithStatusCtr := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "status-job", "namespace": "default"},
			"status":   map[string]interface{}{"containerName": "custom-status-ctr"},
		},
	}
	indexGets.Store(0)
	cand2, _, ok2, tErr2 := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", smWithStatusCtr, snapStatusCtr, "")
	if !ok2 || tErr2 != nil || cand2 != "custom-status-ctr" || indexGets.Load() != 1 {
		t.Fatalf("expected status.containerName probed first in 1 GET, got cand=%q ok=%v err=%v gets=%d", cand2, ok2, tErr2, indexGets.Load())
	}

	// 2. Transient 503 error is NOT cached; subsequent call retries and succeeds.
	snapTransient := workload.FormatShardedSnapshotID("trans-job-0", time.Unix(1796000400, 0))
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapTransient, "trainer")
	return503.Store(true)
	shortCtx, cancelShort := context.WithTimeout(ctx, 400*time.Millisecond)
	_, _, ok503, err503 := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(shortCtx, "default", nil, snapTransient, "trainer")
	cancelShort()
	if ok503 || err503 == nil {
		t.Fatalf("expected transient failure on 503, got ok=%v err=%v", ok503, err503)
	}
	return503.Store(false)
	indexGets.Store(0)
	_, _, okRetry, errRetry := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapTransient, "trainer")
	if !okRetry || errRetry != nil || indexGets.Load() != 1 {
		t.Fatalf("expected uncached retry after transient 503 to succeed in 1 GET, got ok=%v err=%v gets=%d", okRetry, errRetry, indexGets.Load())
	}

	// 3. Singleflight deduplicates 16 concurrent callers into 1 HTTP GET, and LRU serves subsequent calls with 0 GETs.
	indexGets.Store(0)
	holdSF.Store(true)
	const callers = 16
	var wg sync.WaitGroup
	wg.Add(callers)
	results := make([]bool, callers)
	for i := 0; i < callers; i++ {
		go func(idx int) {
			defer wg.Done()
			_, _, okCall, callErr := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
			results[idx] = okCall && callErr == nil
		}(i)
	}
	select {
	case <-enteredSF:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for singleflight leader to enter HTTP handler")
	}
	// Allow the other 15 goroutines to pile onto snapshotVerifySF.Do before releasing HTTP response.
	time.Sleep(40 * time.Millisecond)
	holdSF.Store(false)
	close(releaseSF)
	wg.Wait()

	for i, okRes := range results {
		if !okRes {
			t.Fatalf("concurrent caller %d failed", i)
		}
	}
	if got := indexGets.Load(); got != 1 {
		t.Fatalf("expected singleflight to collapse %d concurrent lookups into 1 HTTP GET, got %d", callers, got)
	}

	indexGets.Store(0)
	for i := 0; i < 10; i++ {
		_, _, hitOK, hitErr := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
		if !hitOK || hitErr != nil {
			t.Fatalf("cached lookup %d failed: ok=%v err=%v", i, hitOK, hitErr)
		}
	}
	if got := indexGets.Load(); got != 0 {
		t.Fatalf("expected 0 HTTP GETs on LRU cache hit, got %d", got)
	}

	// 4. TTL expiry (60s per) and HMAC key rotation invalidate/miss stale cache keys.
	if defaultSnapshotIndexCacheTTL != 60*time.Second {
		t.Fatalf("expected defaultSnapshotIndexCacheTTL == 60s, got %s", defaultSnapshotIndexCacheTTL)
	}
	curNow = curNow.Add(59 * time.Second)
	_, _, hit59OK, _ := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
	if !hit59OK || indexGets.Load() != 0 {
		t.Fatalf("expected LRU cache hit within 60s TTL (at 59s), got ok=%v gets=%d", hit59OK, indexGets.Load())
	}
	curNow = curNow.Add(2 * time.Second)
	_, _, ttlOK, _ := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
	if !ttlOK || indexGets.Load() != 1 {
		t.Fatalf("expected 1 fresh HTTP GET after 60s TTL expiry, got ok=%v gets=%d", ttlOK, indexGets.Load())
	}

	// Cache invalidation on enqueueAsyncSnapshotDelete / deleteSnapshotsForMigration.
	ctrl.enqueueAsyncSnapshotDelete(ctx, "default", snapConcurrent)
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapConcurrent, "trainer")
	indexGets.Store(0)
	_, _, postInvOK, _ := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
	if !postInvOK || indexGets.Load() != 1 {
		t.Fatalf("expected enqueueAsyncSnapshotDelete to invalidate LRU entry (requiring 1 GET), got ok=%v gets=%d", postInvOK, indexGets.Load())
	}

	// HMAC key ID rotation misses old cache entry.
	indexGets.Store(0)
	rotatedGCS := gcsstore.NewClient("lru-bkt", "hibernaut")
	rotatedGCS.BaseURL = proxySrv.URL
	rotatedGCS.NamespaceIsolation = true
	rotatedGCS.RequireSignedManifests = true
	rotatedGCS.PreviousManifestHMACKey = gcsCli.ManifestHMACKey
	rotatedGCS.ManifestHMACKey = []byte("fedcba9876543210fedcba9876543210")
	ctrl.gcsClient = rotatedGCS
	_, _, rotOK, _ := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "default", nil, snapConcurrent, "trainer")
	if !rotOK || indexGets.Load() != 1 {
		t.Fatalf("expected ManifestHMACKey rotation to miss previous cache key and re-verify (1 GET), got ok=%v gets=%d", rotOK, indexGets.Load())
	}

	// 5. Bounded LRU capacity never exceeds defaultSnapshotIndexCacheMaxEntries.
	var bounded committedSnapshotLRU
	k0 := snapshotIndexCacheKey{bucket: "b", namespace: "ns", contentUID: "snap-0", preferredContainer: "trainer", hmacKeyID: "h"}
	k1 := snapshotIndexCacheKey{bucket: "b", namespace: "ns", contentUID: "snap-1", preferredContainer: "trainer", hmacKeyID: "h"}
	bounded.Put(k0, "trainer", "b", curNow)
	bounded.Put(k1, "trainer", "b", curNow)
	// Touch k0 so k1 becomes least-recently-used.
	_, _, _ = bounded.Get(k0, curNow)
	for i := 2; i < defaultSnapshotIndexCacheMaxEntries+5; i++ {
		ki := snapshotIndexCacheKey{
			bucket:             "b",
			namespace:          "ns",
			contentUID:         fmt.Sprintf("snap-%d", i),
			preferredContainer: "trainer",
			hmacKeyID:          "h",
		}
		bounded.Put(ki, "trainer", "b", curNow)
	}
	if gotLen := bounded.Len(); gotLen != defaultSnapshotIndexCacheMaxEntries {
		t.Fatalf("expected bounded LRU length == %d, got %d", defaultSnapshotIndexCacheMaxEntries, gotLen)
	}
	if _, _, stillHasK1 := bounded.Get(k1, curNow); stillHasK1 {
		t.Fatalf("expected least-recently-used entry k1 to be evicted past maxEntries=%d", defaultSnapshotIndexCacheMaxEntries)
	}
}

func TestWebhookHydrationBounded(t *testing.T) {
	if webhookHydrationTimeout != 5*time.Second {
		t.Fatalf("expected webhookHydrationTimeout == 5s, got %s", webhookHydrationTimeout)
	}
	if reconcileHydrationTimeout != 15*time.Second {
		t.Fatalf("expected reconcileHydrationTimeout == 15s, got %s", reconcileHydrationTimeout)
	}
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	var mode atomic.Int32 // 0 = stall/timeout, 1 = 500, 2 = 403, 3 = 404
	slowHydrationGCS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			http.Error(w, "simulated GCS 500", http.StatusInternalServerError)
			return
		case 2:
			http.Error(w, "simulated GCS 403", http.StatusForbidden)
			return
		case 3:
			http.Error(w, "not found", http.StatusNotFound)
			return
		default:
			// Stall state.json hydration until the caller's context cancels (up to 12s).
			select {
			case <-time.After(12 * time.Second):
				w.WriteHeader(http.StatusGatewayTimeout)
			case <-r.Context().Done():
				return
			}
		}
	}))
	defer slowHydrationGCS.Close()

	gcsCli := gcsstore.NewClient("slow-bkt", "hibernaut")
	gcsCli.BaseURL = slowHydrationGCS.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hydration-bound-job",
			Namespace: "default",
			UID:       "uid-hydration-bound-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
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
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	curNow := time.Date(2026, 11, 11, 15, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		clientset:   k8sClient,
		dynClient:   dynClient,
		gcsClient:   gcsCli,
		localBucket: "slow-bkt",
		storageURI:  "gs://slow-bkt/hibernaut",
		nowFn:       func() time.Time { return curNow },
		log:         logr.Discard(),
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hydration-bound-job-0",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "hydration-bound-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "hydration-bound-job",
				UID:                "uid-hydration-bound-job",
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
	rawPod, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}

	parentCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Slow GCS state hydration bounded around 5s -> fails closed (Allowed=false, HTTP 500) with NO Pending CR!
	start := time.Now()
	resp := ctrl.mutatePod(parentCtx, &admissionv1.AdmissionRequest{
		UID:       "req-hydration-bound",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	elapsed := time.Since(start)

	if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected Pod CREATE to fail closed (Allowed=false, HTTP 500) when slow GCS hydration times out, got allowed=%v result=%+v", resp.Allowed, resp.Result)
	}
	if elapsed < 4500*time.Millisecond || elapsed > 7000*time.Millisecond {
		t.Fatalf("expected /mutate-pods LoadWorkloadState hydration to be bounded around 5s (webhookHydrationTimeout), got elapsed=%s", elapsed)
	}
	if createdSM, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(parentCtx, "hydration-bound-job", metav1.GetOptions{}); gErr == nil || createdSM != nil {
		t.Fatalf("expected NO Pending Hibernaut CR to be created when GCS hydration times out, got sm=%+v err=%v", createdSM, gErr)
	}

	// 2. HTTP 500 and HTTP 403 also fail closed with Allowed=false and NO Pending CR.
	for _, tc := range []struct {
		name string
		code int32
	}{
		{name: "HTTP 500", code: 1},
		{name: "HTTP 403", code: 2},
	} {
		mode.Store(tc.code)
		rErr := ctrl.mutatePod(parentCtx, &admissionv1.AdmissionRequest{
			UID:       "req-hydration-err",
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if rErr.Allowed || rErr.Result == nil || rErr.Result.Code != http.StatusInternalServerError {
			t.Fatalf("%s: expected Allowed=false HTTP 500, got allowed=%v result=%+v", tc.name, rErr.Allowed, rErr.Result)
		}
		if sm, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(parentCtx, "hydration-bound-job", metav1.GetOptions{}); gErr == nil || sm != nil {
			t.Fatalf("%s: expected NO Pending Hibernaut CR to be created, got sm=%+v err=%v", tc.name, sm, gErr)
		}
	}

	// 3. HTTP 404 (no prior WorkloadState) admits Pod cleanly and creates companion Pending Hibernaut CR.
	mode.Store(3)
	resp404 := ctrl.mutatePod(parentCtx, &admissionv1.AdmissionRequest{
		UID:       "req-hydration-404",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp404.Allowed {
		t.Fatalf("expected Pod CREATE to be admitted when GCS returns 404 (no prior state), got result=%+v", resp404.Result)
	}
	createdSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(parentCtx, "hydration-bound-job", metav1.GetOptions{})
	if err != nil || createdSM == nil {
		t.Fatalf("expected companion Pending Hibernaut CR to be created on 404, got err=%v", err)
	}
}

func TestInformerSetTransformAnd30mResync(t *testing.T) {
	if defaultInformerResyncPeriod != 30*time.Minute {
		t.Fatalf("expected defaultInformerResyncPeriod == 30m, got %s", defaultInformerResyncPeriod)
	}

	mf := []metav1.ManagedFieldsEntry{
		{Manager: "kube-controller-manager", Operation: metav1.ManagedFieldsOperationApply, FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:metadata":{}}`)}},
	}

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "gpu-node-transform",
			ManagedFields: mf,
			Labels:        map[string]string{"cloud.google.com/gke-accelerator": "nvidia-h100-80gb"},
			Annotations: map[string]string{
				lastAppliedConfigAnnotation: strings.Repeat("x", 4096),
				"custom-node-ann":           "keep-node-ann",
			},
		},
		Spec: corev1.NodeSpec{Unschedulable: false},
		Status: corev1.NodeStatus{
			Images: []corev1.ContainerImage{
				{Names: []string{"us-docker.pkg.dev/big/image:v1"}, SizeBytes: 20_000_000_000},
				{Names: []string{"us-docker.pkg.dev/big/image:v2"}, SizeBytes: 15_000_000_000},
			},
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			},
			Capacity: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("96"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("94"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
			},
		},
	}

	unrelatedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "unrelated-web-pod",
			Namespace:     "web-prod",
			ManagedFields: mf,
			Annotations: map[string]string{
				lastAppliedConfigAnnotation: `{"big":"json"}`,
				"app-ann":                   "keep",
			},
		},
		Spec: corev1.PodSpec{
			Volumes:        []corev1.Volume{{Name: "cfg", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			InitContainers: []corev1.Container{{Name: "init-db", Image: "alpine:3.20"}},
			Tolerations:    []corev1.Toleration{{Key: "dedicated", Value: "web"}},
			Containers:     []corev1.Container{{Name: "nginx", Image: "nginx:1.27"}},
		},
		Status: corev1.PodStatus{
			Phase:                 corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "init-db", Ready: true}},
			ContainerStatuses:     []corev1.ContainerStatus{{Name: "nginx", Ready: true}},
		},
	}

	managedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "managed-train-pod",
			Namespace:     "default",
			ManagedFields: mf,
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "managed-job",
			},
			Annotations: map[string]string{
				lastAppliedConfigAnnotation: `{"big":"managed-json"}`,
				"hibernaut.gke.io/injected": "true",
			},
		},
		Spec: corev1.PodSpec{
			Volumes:        []corev1.Volume{{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			InitContainers: []corev1.Container{{Name: "hibernaut-cuinterpose-init", Image: defaultHibernautInitImage}},
			Tolerations:    []corev1.Toleration{{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists}},
			Containers:     []corev1.Container{{Name: "trainer", Image: "pytorch:2.5", Command: []string{"python3", "train.py"}}},
		},
		Status: corev1.PodStatus{
			Phase:                 corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "hibernaut-cuinterpose-init", Ready: true}},
			ContainerStatuses:     []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		},
	}
	wantManagedFP := workload.ComputePodSpecFingerprint(workload.KindJob, &managedPod.Spec)

	systemPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "hibernaut-controller-peer",
			Namespace:     "hibernaut-system",
			ManagedFields: mf,
			Annotations:   map[string]string{lastAppliedConfigAnnotation: "{}"},
		},
		Spec: corev1.PodSpec{
			Volumes:    []corev1.Volume{{Name: "tls", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			Containers: []corev1.Container{{Name: "controller", Image: defaultHibernautInitImage}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "controller", Ready: true}},
		},
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "managed-job",
			Namespace:     "default",
			UID:           types.UID("uid-managed-job"),
			ManagedFields: mf,
			Labels:        map[string]string{labelEnabled: "true"},
			Annotations:   map[string]string{lastAppliedConfigAnnotation: "{}", "keep": "yes"},
		},
	}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "some-sts",
			Namespace:     "default",
			ManagedFields: mf,
			Annotations:   map[string]string{lastAppliedConfigAnnotation: "{}"},
		},
	}

	unstrMeta := func(name, ns string) map[string]interface{} {
		m := map[string]interface{}{
			"name": name,
			"managedFields": []interface{}{
				map[string]interface{}{"manager": "kubectl"},
			},
			"annotations": map[string]interface{}{
				lastAppliedConfigAnnotation: "{}",
				"keep-ann":                  "1",
			},
		}
		if ns != "" {
			m["namespace"] = ns
		}
		return m
	}
	hibCR := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   unstrMeta("managed-job", "default"),
	}}
	jsCR := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       "JobSet",
		"metadata":   unstrMeta("js-transform", "default"),
	}}
	ptjCR := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "kubeflow.org/v1",
		"kind":       "PyTorchJob",
		"metadata":   unstrMeta("ptj-transform", "default"),
	}}
	ccCR := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "cloud.google.com/v1",
		"kind":       "ComputeClass",
		"metadata":   unstrMeta("cc-transform", ""),
	}}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(node, unrelatedPod, managedPod, systemPod, job, sts)
	k8sClient.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{
		{
			GroupVersion: jobSetGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: jobSetGVR.Resource, Namespaced: true, Kind: "JobSet"}},
		},
		{
			GroupVersion: pyTorchJobGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: pyTorchJobGVR.Resource, Namespaced: true, Kind: "PyTorchJob"}},
		},
		{
			GroupVersion: computeClassGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: computeClassGVR.Resource, Namespaced: false, Kind: "ComputeClass"}},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, hibCR, jsCR, ptjCR, ccCR)

	ctrl := &Controller{
		clientset:    k8sClient,
		dynClient:    dynClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}

	infCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctrl.startLeaderInformers(infCtx)
	waitForInformersReadyForTest(t, ctrl)
	var jsOK, ptjOK, ccOK bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctrl.informersMu.RLock()
		jsOK = ctrl.jobSetInformerSynced != nil && ctrl.jobSetInformerSynced()
		ptjOK = ctrl.pyTorchJobInformerSynced != nil && ctrl.pyTorchJobInformerSynced()
		ccOK = ctrl.computeClassInformerSynced != nil && ctrl.computeClassInformerSynced()
		ctrl.informersMu.RUnlock()
		if jsOK && ptjOK && ccOK {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !jsOK || !ptjOK || !ccOK {
		t.Fatalf("timed out waiting for optional informers to sync: jobSet=%v pyTorchJob=%v computeClass=%v", jsOK, ptjOK, ccOK)
	}

	// 1. Verify Node transform: Images == nil, ManagedFields == nil, last-applied stripped, while Labels/Annotations/Conditions/Allocatable/Capacity preserved.
	cachedNode := ctrl.getCachedNodeReadOnly("gpu-node-transform")
	if cachedNode == nil {
		t.Fatal("expected gpu-node-transform in nodeLister")
	}
	if len(cachedNode.ManagedFields) != 0 || cachedNode.Annotations[lastAppliedConfigAnnotation] != "" {
		t.Fatalf("expected Node ManagedFields and last-applied-configuration stripped, got mf=%d anns=%+v", len(cachedNode.ManagedFields), cachedNode.Annotations)
	}
	if len(cachedNode.Status.Images) != 0 {
		t.Fatalf("expected Node.Status.Images == nil, got %d images", len(cachedNode.Status.Images))
	}
	if cachedNode.Labels["cloud.google.com/gke-accelerator"] != "nvidia-h100-80gb" ||
		cachedNode.Annotations["custom-node-ann"] != "keep-node-ann" ||
		len(cachedNode.Status.Conditions) != 1 ||
		cachedNode.Status.Allocatable.Cpu().String() != "94" ||
		cachedNode.Status.Capacity.Cpu().String() != "96" {
		t.Fatalf("expected Node Labels, Annotations, Conditions, Allocatable, Capacity preserved, got %+v", cachedNode)
	}

	// 2. Verify unopted-in Pod churn is excluded by hibernaut.gke.io/enabled=true label selector,
	// and direct transform still strips bulky fields from any non-managed Pod.
	if cachedUnrelated := ctrl.getCachedPodReadOnly("web-prod", "unrelated-web-pod"); cachedUnrelated != nil {
		t.Fatalf("expected unrelated-web-pod to be excluded from label-scoped podLister, got %+v", cachedUnrelated)
	}
	tf := ctrl.informerTransformFunc()
	transformedUnrelatedObj, tfErr := tf(unrelatedPod.DeepCopy())
	if tfErr != nil {
		t.Fatalf("informerTransformFunc(unrelatedPod) failed: %v", tfErr)
	}
	transformedUnrelated := transformedUnrelatedObj.(*corev1.Pod)
	if len(transformedUnrelated.ManagedFields) != 0 || transformedUnrelated.Annotations[lastAppliedConfigAnnotation] != "" || transformedUnrelated.Annotations["app-ann"] != "keep" {
		t.Fatalf("unexpected metadata on transformed unrelated pod: mf=%d anns=%+v", len(transformedUnrelated.ManagedFields), transformedUnrelated.Annotations)
	}
	if transformedUnrelated.Spec.Volumes != nil ||
		transformedUnrelated.Spec.InitContainers != nil ||
		transformedUnrelated.Spec.Tolerations != nil ||
		transformedUnrelated.Status.ContainerStatuses != nil ||
		transformedUnrelated.Status.InitContainerStatuses != nil {
		t.Fatalf("expected bulky fields stripped on unrelated pod, got spec=%+v status=%+v", transformedUnrelated.Spec, transformedUnrelated.Status)
	}

	// 3. Verify Hibernaut-managed Pod keeps required Spec & Status and exact fingerprint!
	cachedManaged := ctrl.getCachedPodReadOnly("default", "managed-train-pod")
	if cachedManaged == nil {
		t.Fatal("expected managed-train-pod in podLister")
	}
	if len(cachedManaged.ManagedFields) != 0 || cachedManaged.Annotations[lastAppliedConfigAnnotation] != "" {
		t.Fatalf("expected ManagedFields and last-applied stripped on managed pod, got mf=%d anns=%+v", len(cachedManaged.ManagedFields), cachedManaged.Annotations)
	}
	if len(cachedManaged.Spec.Volumes) != 1 ||
		len(cachedManaged.Spec.InitContainers) != 1 ||
		len(cachedManaged.Spec.Tolerations) != 1 ||
		len(cachedManaged.Status.ContainerStatuses) != 1 ||
		len(cachedManaged.Status.InitContainerStatuses) != 1 {
		t.Fatalf("expected Hibernaut-managed pod to retain required Spec and Status, got spec=%+v status=%+v", cachedManaged.Spec, cachedManaged.Status)
	}
	if gotFP := workload.ComputePodSpecFingerprint(workload.KindJob, &cachedManaged.Spec); gotFP != wantManagedFP {
		t.Fatalf("ComputePodSpecFingerprint changed on cached managed pod: got %q, want %q", gotFP, wantManagedFP)
	}

	// hibernaut-system Pods without hibernaut.gke.io/enabled=true do not enter podLister (leader endpoint
	// forwarding falls back to a 10s-cached direct Get), and transform still preserves their fields if passed.
	if cachedSys := ctrl.getCachedPodReadOnly("hibernaut-system", "hibernaut-controller-peer"); cachedSys != nil {
		t.Fatalf("expected unopted-in hibernaut-system pod to be excluded from label-scoped podLister, got %+v", cachedSys)
	}
	transformedSysObj, sysErr := tf(systemPod.DeepCopy())
	if sysErr != nil {
		t.Fatalf("informerTransformFunc(systemPod) failed: %v", sysErr)
	}
	transformedSys := transformedSysObj.(*corev1.Pod)
	if len(transformedSys.Spec.Volumes) != 1 || len(transformedSys.Status.ContainerStatuses) != 1 {
		t.Fatalf("expected hibernaut-system pod transform to retain Volumes and ContainerStatuses, got %+v", transformedSys)
	}

	// 4. Verify Job, StatefulSet, Hibernaut, JobSet, PyTorchJob, ComputeClass have ManagedFields + last-applied stripped.
	cachedJob := ctrl.getCachedJobReadOnly("default", "managed-job")
	cachedSTS := ctrl.getCachedStatefulSetReadOnly("default", "some-sts")
	if cachedJob == nil || len(cachedJob.ManagedFields) != 0 || cachedJob.Annotations[lastAppliedConfigAnnotation] != "" || cachedJob.Annotations["keep"] != "yes" {
		t.Fatalf("unexpected cached Job metadata: %+v", cachedJob)
	}
	if cachedSTS == nil || len(cachedSTS.ManagedFields) != 0 || len(cachedSTS.Annotations) != 0 {
		t.Fatalf("unexpected cached StatefulSet metadata: %+v", cachedSTS)
	}

	cachedHib, _ := ctrl.getCachedHibernautReadOnly("default", "managed-job")
	cachedJS := ctrl.getCachedJobSetReadOnly("default", "js-transform")
	cachedPTJ := ctrl.getCachedPyTorchJobReadOnly("default", "ptj-transform")
	cachedCC := ctrl.getCachedComputeClass("cc-transform")
	for idx, u := range []*unstructured.Unstructured{cachedHib, cachedJS, cachedPTJ, cachedCC} {
		if u == nil {
			t.Fatalf("expected unstructured object %d in dynamic informer cache", idx)
		}
		if len(u.GetManagedFields()) != 0 || u.GetAnnotations()[lastAppliedConfigAnnotation] != "" || u.GetAnnotations()["keep-ann"] != "1" {
			t.Fatalf("unstructured object %s still has managedFields or last-applied-configuration: mf=%v anns=%+v",
				u.GetKind(), u.GetManagedFields(), u.GetAnnotations())
		}
	}
}
