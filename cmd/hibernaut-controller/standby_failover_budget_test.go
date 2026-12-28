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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestDefaultIncompatibleAccelPendingTimeout3Minutes(t *testing.T) {
	t.Setenv("HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT", "")
	if got := (&Controller{}).effectiveIncompatibleAccelPendingTimeout(); got != 3*time.Minute {
		t.Fatalf("effectiveIncompatibleAccelPendingTimeout() = %s, want 3m0s", got)
	}
}

func TestCompletedWorkloadsBoundedEvictionHysteresis(t *testing.T) {
	baseNow := time.Date(2026, 11, 14, 6, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		nowFn: func() time.Time { return baseNow },
		log:   logr.Discard(),
	}

	names := make([]string, 20000)
	uids := make([]types.UID, 20000)
	for i := 0; i < 20000; i++ {
		names[i] = fmt.Sprintf("job-%d", i)
		uids[i] = types.UID(fmt.Sprintf("uid-job-%d", i))
	}

	for i := 0; i < 20000; i++ {
		ctrl.rememberParentObservation(
			workload.KindJob,
			"default",
			names[i],
			uids[i],
			true,
			true,
			true,
		)
	}

	ctrl.completedWorkloadsMu.Lock()
	mapLen := len(ctrl.completedWorkloads)
	ctrl.completedWorkloadsMu.Unlock()

	if mapLen > 16384 {
		t.Fatalf("completedWorkloads grew unbounded to %d (> 16384)", mapLen)
	}
	if mapLen < 12288 {
		t.Fatalf("expected hysteresis floor >= 12288 after inserting 20,000 entries, got %d", mapLen)
	}

	// Oldest entry (job-0) was evicted while newest entry (job-19999) remains remembered.
	if _, ok := ctrl.rememberedParentObservation(workload.KindJob, "default", "job-0", "uid-job-0"); ok {
		t.Fatal("expected oldest entry job-0 to be evicted")
	}
	if e, ok := ctrl.rememberedParentObservation(workload.KindJob, "default", "job-19999", "uid-job-19999"); !ok || !e.completed {
		t.Fatalf("expected newest entry job-19999 to remain remembered, got ok=%t entry=%+v", ok, e)
	}
}

func TestHydrationBackoffAnd15sPerPassBudget(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	t.Run("failing Pod admission does NOT clear reconcile hydration negative backoff", func(t *testing.T) {
		var gcsCalls atomic.Int32
		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			gcsCalls.Add(1)
			http.Error(w, "gcs outage", http.StatusServiceUnavailable)
		}))
		defer failSrv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
		gcsCli := gcsstore.NewClient("backoff-bkt", "hibernaut")
		gcsCli.RequireSignedManifests = false
		gcsCli.BaseURL = failSrv.URL
		gcsCli.RetryMaxAttempts = 1

		curNow := time.Date(2026, 11, 14, 6, 0, 0, 0, time.UTC)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "backoff-job",
				Namespace: "default",
				UID:       "uid-backoff-job",
				Labels:    map[string]string{labelEnabled: "true"},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "backoff-job-0",
				Namespace: "default",
				UID:       "uid-backoff-pod",
				Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "backoff-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "backoff-job", UID: "uid-backoff-job", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		}
		k8sClient := k8sfake.NewSimpleClientset(job, pod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:  k8sClient,
			dynClient:  dynClient,
			gcsClient:  gcsCli,
			storageURI: "gs://backoff-bkt/hibernaut",
			nowFn:      func() time.Time { return curNow },
			log:        logr.Discard(),
		}

		dm := desiredMigration{
			Namespace:    "default",
			Name:         "backoff-job",
			LogicalKey:   "default/backoff-job",
			WorkloadKind: workload.KindJob,
			WorkloadName: "backoff-job",
			OwnerAPIVer:  "batch/v1",
			OwnerUID:     "uid-backoff-job",
		}
		// 1. Reconcile hydration fails -> records negative backoff.
		if _, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dm, nil, time.Second); err == nil {
			t.Fatal("expected reconcile hydration failure on 503")
		}
		if inBackoff, _ := ctrl.shouldBackoffReconcileHydration("default/backoff-job", "uid-backoff-job", curNow); !inBackoff {
			t.Fatal("expected default/backoff-job to be in negative hydration backoff")
		}

		// 2. Webhook Pod admission attempt (pod != nil) ALSO fails during the GCS outage -> MUST NOT clear reconcile backoff!
		_, _ = ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dm, pod, time.Second)
		if inBackoff, _ := ctrl.shouldBackoffReconcileHydration("default/backoff-job", "uid-backoff-job", curNow); !inBackoff {
			t.Fatal("failing webhook Pod hydration wiped negative reconcile hydration backoff")
		}
	})

	t.Run("per-pass hydration wall-clock budget defers excess CR-less workloads while still reconciling existing CRs", func(t *testing.T) {
		var hydrateCalls atomic.Int32
		var slowMode atomic.Bool
		var clockOffsetNs atomic.Int64
		baseClock := time.Date(2026, 11, 14, 6, 30, 0, 0, time.UTC)
		slowMode.Store(true)
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "new-job-") {
				hydrateCalls.Add(1)
				if slowMode.Load() {
					clockOffsetNs.Add(int64(14500 * time.Millisecond))
				}
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if r.Method == http.MethodGet {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"name":"state.json","generation":"1"}`))
		}))
		defer slowSrv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
		gcsCli := gcsstore.NewClient("budget-bkt", "hibernaut")
		gcsCli.RequireSignedManifests = false
		gcsCli.BaseURL = slowSrv.URL
		gcsCli.RetryMaxAttempts = 1

		// 4 new CR-less Jobs (job-a..job-d) + 1 existing Job (job-z) whose CR already exists and is Kueue-evicted.
		var objs []runtime.Object
		for _, suffix := range []string{"a", "b", "c", "d"} {
			name := "new-job-" + suffix
			objs = append(objs, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: "default",
					UID:       types.UID("uid-" + name),
					Labels:    map[string]string{labelEnabled: "true"},
				},
			})
		}
		existingJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "z-existing-job",
				Namespace: "default",
				UID:       "uid-z-existing",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelKueueQueueName: "lq-main"},
			},
			Spec: batchv1.JobSpec{Suspend: ptr.To(true)},
		}
		objs = append(objs, existingJob)

		existingSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "z-existing-job",
					"namespace":  "default",
					"uid":        "uid-sm-z",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec":   map[string]interface{}{"workloadKind": "Job", "workloadName": "z-existing-job", "logicalKey": "default/z-existing-job"},
				"status": map[string]interface{}{"phase": "Running"},
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(objs...)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, existingSM)
		ctrl := &Controller{
			clientset:                    k8sClient,
			dynClient:                    dynClient,
			gcsClient:                    gcsCli,
			storageURI:                   "gs://budget-bkt/hibernaut",
			reconcileHydrationPassBudget: 15 * time.Second, // first hydration spends 14.5s (< 1s left), deferring remaining 3
			reconcileWakeCh:              make(chan struct{}, 1),
			nowFn:                        func() time.Time { return baseClock.Add(time.Duration(clockOffsetNs.Load())) },
			log:                          logr.Discard(),
		}

		if gotDefault := (&Controller{}).effectiveReconcileHydrationPassBudget(); gotDefault != 15*time.Second {
			t.Fatalf("expected default reconcile hydration pass budget = 15s, got %s", gotDefault)
		}

		// Pass 1: hydrates 1 CR-less job, defers the remaining 3 CR-less jobs (< 1s remaining), AND still reconciles z-existing-job to Suspended!
		ctrl.reconcileWorkloads(ctx)
		if gotCalls := hydrateCalls.Load(); gotCalls != 1 {
			t.Fatalf("expected Pass 1 GCS hydrations bounded to 1 by 15s pass budget (500ms < 1s min remaining), got %d", gotCalls)
		}
		zAfterPass1, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "z-existing-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if zPhase, _, _ := unstructured.NestedString(zAfterPass1.Object, "status", "phase"); zPhase != "Suspended" {
			t.Fatalf("expected existing CR z-existing-job to be reconciled to Suspended without starving behind CR-less hydrations, got %q", zPhase)
		}

		// Recover GCS latency and clear negative backoff so subsequent pass hydrates all deferred CRs cleanly.
		slowMode.Store(false)
		ctrl.hydrationBackoffMu.Lock()
		ctrl.hydrationBackoff = nil
		ctrl.hydrationBackoffMu.Unlock()
		ctrl.reconcileHydrationPassBudget = 5 * time.Second
		ctrl.reconcileWorkloads(ctx)
		for _, suffix := range []string{"a", "b", "c", "d"} {
			name := "new-job-" + suffix
			if _, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{}); gErr != nil {
				t.Fatalf("expected deferred CR %s hydrated on subsequent pass: %v", name, gErr)
			}
		}
	})
}

func TestDeleteOwnedWorkloadStateGenerationAndUIDGuard(t *testing.T) {
	ctx := context.Background()
	gcsCli, gcsState := newFakeControllerGCS(t, "ctl3-bkt", "hibernaut")
	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "ctl3-bkt",
		storageURI:  "gs://ctl3-bkt/hibernaut",
		log:         logr.Discard(),
	}

	makeSM := func(uid, ownerUID, snapID string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "shared-train",
					"namespace": "default",
					"uid":       uid,
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "shared-train",
							"uid":        ownerUID,
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "shared-train",
					"logicalKey":   "default/shared-key",
				},
				"status": map[string]interface{}{
					"lastSnapshotID": snapID,
					"snapshotBucket": "ctl3-bkt",
				},
			},
		}
	}

	// 1. 404 WorkloadState -> returns nil cleanly.
	smA := makeSM("uid-sm-a", "uid-job-a", "1111-snap-a-1790000001")
	if err := ctrl.deleteOwnedWorkloadState(ctx, gcsCli, smA, "default/shared-key", true); err != nil {
		t.Fatalf("expected nil on 404 state.json, got %v", err)
	}

	// 2. Foreign HibernautUID / OwnerUID in state.json -> skip deleting state.json AND protect its snapshot during garbageCollectHibernautStorage!
	sharedSnap := "2222-snap-shared-1790000002"
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", sharedSnap, "trainer")
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/shared-key",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "shared-train-v2",
		HibernautUID:   "uid-sm-b-newer",
		OwnerUID:       "uid-job-b-newer",
		ContainerName:  "trainer",
		LastSnapshotID: sharedSnap,
		SnapshotBucket: "ctl3-bkt",
		Phase:          "Migrating",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	smOldSharingSnap := makeSM("uid-sm-a-old", "uid-job-a-old", sharedSnap)
	if _, _, err := ctrl.garbageCollectHibernautStorage(ctx, gcsCli, smOldSharingSnap, "default/shared-key", true); err != nil {
		t.Fatalf("garbageCollectHibernautStorage failed: %v", err)
	}
	if ws, _ := gcsCli.LoadWorkloadState(ctx, "default/shared-key"); ws == nil || ws.HibernautUID != "uid-sm-b-newer" {
		t.Fatalf("foreign state.json was deleted by older workload GC: %+v", ws)
	}
	if _, vErr := gcsCli.WithNamespace("default").VerifySnapshotCommitted(ctx, sharedSnap, "trainer"); vErr != nil {
		t.Fatalf("expected snapshot referenced by foreign state.json to remain intact: %v", vErr)
	}

	// 3. Legacy state.json (empty HibernautUID & OwnerUID) with disjoint snapshots -> skip deleting state.json!
	if err := gcsCli.DeleteWorkloadState(ctx, "default/shared-key"); err != nil {
		t.Fatal(err)
	}
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/shared-key",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "legacy-run",
		ContainerName:  "trainer",
		LastSnapshotID: "3333-snap-other-1790000003",
		SnapshotBucket: "ctl3-bkt",
		Phase:          "Migrating",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.deleteOwnedWorkloadState(ctx, gcsCli, smA, "default/shared-key", true); err != nil {
		t.Fatalf("unexpected error skipping disjoint legacy state: %v", err)
	}
	if ws, _ := gcsCli.LoadWorkloadState(ctx, "default/shared-key"); ws == nil || ws.LastSnapshotID != "3333-snap-other-1790000003" {
		t.Fatalf("expected disjoint legacy state.json preserved, got %+v", ws)
	}

	// 4. Matching HibernautUID -> deletes with ifGenerationMatch, and concurrent replacement (HTTP 412) is treated as benign!
	if err := gcsCli.DeleteWorkloadState(ctx, "default/shared-key"); err != nil {
		t.Fatal(err)
	}
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/shared-key",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "shared-train",
		HibernautUID:   "uid-sm-a",
		OwnerUID:       "uid-job-a",
		ContainerName:  "trainer",
		LastSnapshotID: "1111-snap-a-1790000001",
		SnapshotBucket: "ctl3-bkt",
		Phase:          "Migrating",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	// Inject concurrent replacement right before DELETE executes -> triggers 412 PreconditionFailed!
	var injectedRace atomic.Bool
	gcsState.mu.Lock()
	gcsState.beforeDelete = func(_, objName string) {
		if strings.HasSuffix(objName, "state.json") && injectedRace.CompareAndSwap(false, true) {
			_ = gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
				LogicalKey:     "default/shared-key",
				Namespace:      "default",
				WorkloadKind:   "Job",
				WorkloadName:   "shared-train-v3",
				HibernautUID:   "uid-sm-v3",
				OwnerUID:       "uid-job-v3",
				ContainerName:  "trainer",
				LastSnapshotID: "4444-snap-v3-1790000004",
				SnapshotBucket: "ctl3-bkt",
				Phase:          "Migrating",
				UpdatedAt:      time.Now().UTC().Add(time.Minute),
			})
		}
	}
	gcsState.mu.Unlock()

	if err := ctrl.deleteOwnedWorkloadState(ctx, gcsCli, smA, "default/shared-key", true); err != nil {
		t.Fatalf("expected concurrent 412 ErrPreconditionFailed to be treated as benign nil, got %v", err)
	}
	gcsState.mu.Lock()
	gcsState.beforeDelete = nil
	gcsState.mu.Unlock()
	if ws, _ := gcsCli.LoadWorkloadState(ctx, "default/shared-key"); ws == nil || ws.HibernautUID != "uid-sm-v3" {
		t.Fatalf("expected concurrently written v3 state.json to survive 412 guard, got %+v", ws)
	}
}

func TestStandbyTombstoneInformersAndFailoverDurableGCAndAbandonedSnapshots(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	t.Run("standby replica parentTombstoneHandler records completed Job before winning leader election", func(t *testing.T) {
		completedJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "finishing-mk-job",
				Namespace: "default",
				UID:       "uid-finishing-mk-job",
				Labels:    map[string]string{labelEnabled: "true"},
			},
			Spec:   batchv1.JobSpec{Completions: ptr.To(int32(1))},
			Status: batchv1.JobStatus{Succeeded: 1},
		}
		k8sStandby := k8sfake.NewSimpleClientset(completedJob)
		dynStandby := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		standbyCtrl := &Controller{
			clientset: k8sStandby,
			dynClient: dynStandby,
			log:       logr.Discard(),
		}
		// Standby replica has NOT won leader election (isLeader == false), but starts standby tombstone informers.
		standbyCtrl.startStandbyParentTombstoneInformers(ctx)
		_ = k8sStandby.BatchV1().Jobs("default").Delete(ctx, "finishing-mk-job", metav1.DeleteOptions{})

		deadline := time.Now().Add(2 * time.Second)
		remembered := false
		for time.Now().Before(deadline) {
			if e, ok := standbyCtrl.rememberedParentObservation(workload.KindJob, "default", "finishing-mk-job", "uid-finishing-mk-job"); ok && e.completed {
				remembered = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !remembered {
			t.Fatal("expected standby replica to record completed Job tombstone prior to winning leader election")
		}
	})

	t.Run("gc-first-failed-at and abandoned-snapshots survive controller leader failover", func(t *testing.T) {
		curNow := time.Date(2026, 11, 14, 7, 0, 0, 0, time.UTC)
		gcsCli, gcsState := newFakeControllerGCS(t, "ha-bkt", "hibernaut")
		abandSnap := workload.FormatShardedSnapshotID("aband-snap", curNow.Add(-2*time.Hour))
		orphanSnap := workload.FormatShardedSnapshotID("unprot-orphan", curNow.Add(-2*time.Hour))
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", abandSnap, "trainer")
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", orphanSnap, "trainer")

		// 1. Leader 1 runs checkPendingIncompatibleAcceleratorFallback (ColdRestart), clearing lastSnapshotID
		//    while persisting status.abandonedSnapshots, and reconcileWorkloads mirrors hibernaut.gke.io/abandoned-snapshots!
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "accel-fb-job", Namespace: "default", UID: "uid-accel-fb-job", Labels: map[string]string{labelEnabled: "true"}},
		}
		unschedPod := pendingRecreateIncompatJobPod("accel-fb-job", "accel-fb-job-0", pendingRecreateUnschedulable(curNow, 5*time.Minute))
		unschedPod.OwnerReferences[0].UID = "uid-accel-fb-job"
		unschedPod.Annotations[annRestoreFrom] = abandSnap

		sm := pendingRecreateHibernaut("accel-fb-job", workload.KindJob, map[string]interface{}{
			"workloadName":   "accel-fb-job",
			"logicalKey":     "default/accel-fb-job",
			"fallbackPolicy": workload.FallbackColdRestart,
		}, map[string]interface{}{
			"phase":                    "Migrating",
			"lastSnapshotID":           abandSnap,
			"snapshotBucket":           "ha-bkt",
			"incompatibleAccelerators": []interface{}{gate1bIncompatGPU},
			"lastRestoreFailureTime":   curNow.Add(-1 * time.Minute).Format(time.RFC3339),
		})
		sm.SetFinalizers([]string{gcFinalizer})

		shortenDisownWatchFlush(t)
		k8sClient := k8sfake.NewSimpleClientset(job, unschedPod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)

		leader1 := &Controller{
			clientset:  k8sClient,
			dynClient:  dynClient,
			gcsClient:  gcsCli,
			storageURI: "gs://ha-bkt/hibernaut",
			nowFn:      func() time.Time { return curNow },
			log:        logr.Discard(),
		}
		leader1.informersSynced.Store(true)
		leader1.reconcileWorkloads(ctx)

		persistedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "accel-fb-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if gotLast, _, _ := unstructured.NestedString(persistedSM.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected lastSnapshotID cleared after IncompatibleAcceleratorFallback, got %q", gotLast)
		}
		gotAbandStatus, _, _ := unstructured.NestedString(persistedSM.Object, "status", "abandonedSnapshots")
		if !strings.Contains(gotAbandStatus, abandSnap+"@ha-bkt=") {
			t.Fatalf("expected status.abandonedSnapshots with %s@ha-bkt=..., got %q", abandSnap, gotAbandStatus)
		}

		// Failover to fresh Leader 2 (empty in-memory maps!) -> orphan sweep must STILL protect abandSnap while deleting orphanSnap!
		leader2 := &Controller{
			clientset:           k8sClient,
			dynClient:           dynClient,
			gcsClient:           gcsCli,
			localBucket:         "ha-bkt",
			storageURI:          "gs://ha-bkt/hibernaut",
			orphanSweepGraceSec: 600,
			nowFn:               func() time.Time { return curNow },
			log:                 logr.Discard(),
		}
		leader2.informersSynced.Store(true)
		leader2.reconcileHibernautsAndGC(ctx, map[string]bool{"default/accel-fb-job": true})
		leader2.sweepOrphanSnapshots(ctx, nil)

		if _, vErr := gcsCli.WithNamespace("default").VerifySnapshotCommitted(ctx, abandSnap, "trainer"); vErr != nil {
			t.Fatalf("abandoned failed snapshot %s was deleted by orphan sweep after leader failover: %v", abandSnap, vErr)
		}
		if _, vErr := gcsCli.WithNamespace("default").VerifySnapshotCommitted(ctx, orphanSnap, "trainer"); vErr == nil {
			t.Fatalf("expected truly unreferenced orphan %s to be swept", orphanSnap)
		}

		// 2. Verify hibernaut.gke.io/gc-first-failed-at preserves the 1h finalizer escape across leader failover!
		delTime := metav1.NewTime(curNow)
		deletingSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":              "stuck-gc-sm",
					"namespace":         "default",
					"uid":               "uid-stuck-gc",
					"deletionTimestamp": delTime.Format(time.RFC3339),
					"finalizers":        []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						workload.AnnotationPurgeOnDelete: "true",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "deleted-job",
					"logicalKey":   "default/deleted-job",
				},
				"status": map[string]interface{}{
					"phase":          "Completed",
					"lastSnapshotID": abandSnap,
					"snapshotBucket": "ha-bkt",
				},
			},
		}
		_, _ = dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, deletingSM, metav1.CreateOptions{})

		// Inject GCS 500 on DELETE so Leader 1 fails GC at t=curNow and stamps gc-first-failed-at.
		gcsState.setFault(func(r *http.Request, _, _ string) int {
			if r.Method == http.MethodDelete {
				return http.StatusInternalServerError
			}
			return 0
		})

		leader1.reconcileHibernautsAndGC(ctx, map[string]bool{"default/accel-fb-job": true})
		afterFail1, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "stuck-gc-sm", metav1.GetOptions{})
		gotFirstFailedAt, _, _ := unstructured.NestedString(afterFail1.Object, "status", "gcFirstFailedAt")
		if strings.TrimSpace(gotFirstFailedAt) == "" || !slices.Contains(afterFail1.GetFinalizers(), gcFinalizer) {
			t.Fatalf("expected status.gcFirstFailedAt stamped and finalizer retained on first GC failure, status=%v finals=%v",
				afterFail1.Object["status"], afterFail1.GetFinalizers())
		}

		// Advance clock by 61 minutes (> 1h default gcMaxRetryAge) and fail over to brand-new Leader 3!
		// Without status.gcFirstFailedAt, Leader 3 would reset firstFailedAt to curNow+61m and keep the finalizer stuck!
		curNow = curNow.Add(61 * time.Minute)
		leader3 := &Controller{
			clientset:   k8sClient,
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "ha-bkt",
			storageURI:  "gs://ha-bkt/hibernaut",
			nowFn:       func() time.Time { return curNow },
			log:         logr.Discard(),
		}
		leader3.informersSynced.Store(true)
		leader3.reconcileHibernautsAndGC(ctx, map[string]bool{"default/accel-fb-job": true})

		afterFailoverEscape, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "stuck-gc-sm", metav1.GetOptions{})
		if afterFailoverEscape != nil && slices.Contains(afterFailoverEscape.GetFinalizers(), gcFinalizer) {
			t.Fatalf("expected Leader 3 to honour status.gcFirstFailedAt and release %s after 61m, got finalizers=%v",
				gcFinalizer, afterFailoverEscape.GetFinalizers())
		}
		gcsState.setFault(nil)
	})
}

func TestMultiPodJobSetPyTorchJobAndEnvEnforcement(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// 1. NonIndexed independent-tasks JobSet with parallelism=2 -> rejected as MultiNodeUnsupported!
	nonIndexedJS := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":        "nonindexed-js",
				"namespace":   "default",
				"uid":         "uid-ni-js",
				"labels":      map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{annIndependentTasks: "true"},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "worker",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(2),
								"completions":    int64(2),
								"completionMode": "NonIndexed",
							},
						},
					},
				},
			},
		},
	}
	if multi, msg := isMultiPodJobSet(nonIndexedJS); !multi || !strings.Contains(msg, "NonIndexed independent-tasks JobSet") {
		t.Fatalf("expected NonIndexed independent-tasks JobSet rejected, got multi=%t msg=%q", multi, msg)
	}

	// 2. JobSet where RJ 0 has independent-tasks=true (replicas=1, Indexed) and sibling RJ 1 lacks independent-tasks (replicas=2) -> MUST NOT return early on RJ 0!
	mixedJS := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "mixed-rj-js",
				"namespace": "default",
				"uid":       "uid-mixed-js",
				"labels":    map[string]interface{}{labelEnabled: "true"},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "prep",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(1),
								"completions":    int64(1),
								"completionMode": "Indexed",
								"template": map[string]interface{}{
									"metadata": map[string]interface{}{
										"annotations": map[string]interface{}{annIndependentTasks: "true"},
									},
								},
							},
						},
					},
					map[string]interface{}{
						"name":     "gang-workers",
						"replicas": int64(2),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism": int64(1),
							},
						},
					},
				},
			},
		},
	}
	if multi, msg := isMultiPodJobSet(mixedJS); !multi || !strings.Contains(msg, "gang-workers") {
		t.Fatalf("expected sibling non-independent replicatedJob gang-workers to be rejected, got multi=%t msg=%q", multi, msg)
	}

	// 3. PyTorchJob Worker replicas without Indexed pod index labels MUST NOT bypass gang checks via independent-tasks=true!
	gangPTJ := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       "PyTorchJob",
			"metadata": map[string]interface{}{
				"name":        "gang-ptj",
				"namespace":   "default",
				"uid":         "uid-gang-ptj",
				"labels":      map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{annIndependentTasks: "true"},
			},
			"spec": map[string]interface{}{
				"pytorchReplicaSpecs": map[string]interface{}{
					"Master": map[string]interface{}{"replicas": int64(1)},
					"Worker": map[string]interface{}{"replicas": int64(2)},
				},
			},
		},
	}
	if multi, msg := isMultiPodPyTorchJob(gangPTJ); !multi || !strings.Contains(msg, "Worker") {
		t.Fatalf("expected PyTorchJob Master+Worker without Indexed labels rejected despite independent-tasks=true, got multi=%t msg=%q", multi, msg)
	}

	// 4. Pod carrying independent-tasks=true AND multi-node WORLD_SIZE=4 (on a 1-GPU pod) or NNODES=2 -> bypassed!
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, nonIndexedJS)
	ctrl := &Controller{
		clientset:      k8sfake.NewSimpleClientset(),
		dynClient:      dynClient,
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		log:            logr.Discard(),
	}
	envPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "env-gang-pod",
			Namespace:   "default",
			Labels:      map[string]string{labelEnabled: "true", workload.LabelWorkloadKey: "solo-key"},
			Annotations: map[string]string{annIndependentTasks: "true"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Env:   []corev1.EnvVar{{Name: "WORLD_SIZE", Value: "4"}, {Name: "LOCAL_WORLD_SIZE", Value: "1"}},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		},
	}
	target, hasTarget := workload.ResolvePodTarget(envPod)
	if multi, reason, _ := ctrl.detectMultiPodDistributedWorkload(ctx, envPod, target, hasTarget); !multi || !strings.Contains(reason, "WORLD_SIZE=4") {
		t.Fatalf("expected WORLD_SIZE=4 (> LOCAL_WORLD_SIZE=1) enforced even with independent-tasks=true, got multi=%t reason=%q", multi, reason)
	}
}

func TestStatefulSetRestoringDeadNodeGuardAndGracefulPostCommitDelete(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	curNow := time.Date(2026, 11, 14, 8, 0, 0, 0, time.UTC)

	t.Run("StatefulSet Restoring pod is NOT force-deleted on transient NodeReady=Unknown >= 60s without preemption taint or Node deletion", func(t *testing.T) {
		partitionedNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "sts-node-partitioned"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionUnknown,
					LastTransitionTime: metav1.NewTime(curNow.Add(-90 * time.Second)),
				}},
			},
		}
		stsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-sts-0",
				Namespace: "default",
				UID:       "uid-sts-0",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "StatefulSet", Name: "train-sts", UID: "uid-sts", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "sts-node-partitioned", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smName := workload.FixedPodMigrationName(workload.KindStatefulSet, "train-sts-0")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": smName, "namespace": "default", "uid": "uid-sm-sts"},
				"spec":       map[string]interface{}{"workloadKind": "StatefulSet", "workloadName": "train-sts"},
				"status":     map[string]interface{}{"phase": "Restoring"},
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(partitionedNode, stsPod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:       k8sClient,
			dynClient:       dynClient,
			lastManagedPods: []corev1.Pod{*stsPod},
			nowFn:           func() time.Time { return curNow },
			log:             logr.Discard(),
		}
		desired := map[string]desiredMigration{
			"default/" + smName: {Namespace: "default", Name: smName, WorkloadKind: workload.KindStatefulSet, WorkloadName: "train-sts"},
		}

		// 1. Transient partition (NodeReady=Unknown 90s, no preemption taint/condition) -> Pod MUST survive!
		ctrl.reconcileDeadNodePods(ctx, desired)
		if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "train-sts-0", metav1.GetOptions{}); err != nil {
			t.Fatalf("Restoring StatefulSet pod was force-deleted during transient NodeReady=Unknown: %v", err)
		}

		// 2. Once GCE preemption taint is stamped on the node -> Pod IS cleaned up!
		partitionedNode.Spec.Taints = []corev1.Taint{{Key: "cloud.google.com/impending-node-termination", Effect: corev1.TaintEffectNoSchedule}}
		_, _ = k8sClient.CoreV1().Nodes().Update(ctx, partitionedNode, metav1.UpdateOptions{})
		ctrl.reconcileDeadNodePods(ctx, desired)
		if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "train-sts-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected Restoring StatefulSet pod cleaned up once GCE preemption taint is confirmed, err=%v", err)
		}
	})

	t.Run("deleteFixedIdentityPodScoped uses GracePeriodSeconds=5 on Ready node without force-delete fallback", func(t *testing.T) {
		makeSTSPod := func(name, uid, node string, anns map[string]string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        name,
					Namespace:   "default",
					UID:         types.UID(uid),
					Labels:      map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
					Annotations: anns,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: "StatefulSet", Name: "train-sts", UID: "uid-sts", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
			}
		}
		readyNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "sts-node-ready"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
		stsPod := makeSTSPod("train-sts-1", "uid-sts-1", "sts-node-ready", nil)
		k8sClient := k8sfake.NewSimpleClientset(readyNode, stsPod)
		var deleteGraces []int64
		var deleteUIDs []types.UID
		var podGets int
		k8sClient.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			podGets++
			return false, nil, nil
		})
		// Keep Pod alive on GracePeriodSeconds=5 to verify no poll loop or grace=0 fallback occurs.
		k8sClient.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			delAct := action.(k8stesting.DeleteActionImpl)
			g := int64(-1)
			if delAct.DeleteOptions.GracePeriodSeconds != nil {
				g = *delAct.DeleteOptions.GracePeriodSeconds
			}
			if delAct.DeleteOptions.Preconditions != nil && delAct.DeleteOptions.Preconditions.UID != nil {
				deleteUIDs = append(deleteUIDs, *delAct.DeleteOptions.Preconditions.UID)
			}
			deleteGraces = append(deleteGraces, g)
			if g == 5 {
				return true, nil, nil
			}
			return false, nil, nil
		})

		ctrl := &Controller{
			clientset: k8sClient,
			log:       logr.Discard(),
		}
		if skipped, err := ctrl.deleteFixedIdentityPodScoped(ctx, "sts-node-ready", "default", "train-sts-1", "uid-sts-1"); err != nil || skipped {
			t.Fatalf("deleteFixedIdentityPodScoped failed: skipped=%t err=%v", skipped, err)
		}
		if !slices.Equal(deleteGraces, []int64{5}) {
			t.Fatalf("expected single graceful GracePeriodSeconds=5 without fallback=0, got %v", deleteGraces)
		}
		if !slices.Equal(deleteUIDs, []types.UID{"uid-sts-1"}) {
			t.Fatalf("expected UID-preconditioned delete for uid-sts-1, got %v", deleteUIDs)
		}
		if podGets != 1 {
			t.Fatalf("expected 1 initial Pod Get with no poll loop, got %d", podGets)
		}

		// Unavailable (NotReady) node preserves GracePeriodSeconds=0 force-delete.
		downNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "sts-node-down"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
			},
		}
		downPod := makeSTSPod("train-sts-2", "uid-sts-2", "sts-node-down", nil)
		downClient := k8sfake.NewSimpleClientset(downNode, downPod)
		var downGraces []int64
		downClient.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			delAct := action.(k8stesting.DeleteActionImpl)
			g := int64(-1)
			if delAct.DeleteOptions.GracePeriodSeconds != nil {
				g = *delAct.DeleteOptions.GracePeriodSeconds
			}
			downGraces = append(downGraces, g)
			return false, nil, nil
		})
		downCtrl := &Controller{clientset: downClient, log: logr.Discard()}
		if skipped, err := downCtrl.deleteFixedIdentityPodScoped(ctx, "sts-node-down", "default", "train-sts-2", "uid-sts-2"); err != nil || skipped {
			t.Fatalf("deleteFixedIdentityPodScoped on NotReady node failed: skipped=%t err=%v", skipped, err)
		}
		if !slices.Equal(downGraces, []int64{0}) {
			t.Fatalf("expected GracePeriodSeconds=0 on NotReady node, got %v", downGraces)
		}

		// Gang Pod delete routes through gangClientset rather than webhookClientset (and never patches).
		gangPod := makeSTSPod("train-sts-3", "uid-sts-3", "sts-node-ready", map[string]string{
			gang.AnnGangID: "g-sts",
		})
		webhookClient := k8sfake.NewSimpleClientset(readyNode.DeepCopy(), gangPod.DeepCopy())
		gangClient := k8sfake.NewSimpleClientset(readyNode.DeepCopy(), gangPod.DeepCopy())
		var webhookDeletes, gangDeletes, gangPatches int
		webhookClient.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			webhookDeletes++
			return false, nil, nil
		})
		gangClient.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			gangDeletes++
			delAct := action.(k8stesting.DeleteActionImpl)
			if delAct.DeleteOptions.GracePeriodSeconds == nil || *delAct.DeleteOptions.GracePeriodSeconds != 5 {
				t.Errorf("expected gang Pod delete GracePeriodSeconds=5, got %v", delAct.DeleteOptions.GracePeriodSeconds)
			}
			return false, nil, nil
		})
		gangClient.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			gangPatches++
			return false, nil, nil
		})
		gangCtrl := &Controller{
			clientset:        webhookClient,
			webhookClientset: webhookClient,
			gangClientset:    gangClient,
			log:              logr.Discard(),
		}
		if skipped, err := gangCtrl.deleteFixedIdentityPodScoped(ctx, "sts-node-ready", "default", "train-sts-3", "uid-sts-3"); err != nil || skipped {
			t.Fatalf("deleteFixedIdentityPodScoped for gang Pod failed: skipped=%t err=%v", skipped, err)
		}
		if gangDeletes != 1 || webhookDeletes != 0 || gangPatches != 0 {
			t.Fatalf("expected gangDeletes=1 webhookDeletes=0 gangPatches=0, got %d/%d/%d", gangDeletes, webhookDeletes, gangPatches)
		}
	})
}

func TestRWOPVCWarningSidecarSeccompAndAdvisoryEvents(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// 1. RWO PVC attach-delay advisory Warning Event on opted-in Job, JobSet, and PyTorchJob!
	rwoPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "ckpt-rwo-pvc", Namespace: "default"},
		Spec:       corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}},
	}
	rwoJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "rwo-job", Namespace: "default", UID: "uid-rwo-job", Labels: map[string]string{labelEnabled: "true"}},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{Name: "ckpt", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "ckpt-rwo-pvc"}}}},
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(rwoPVC, rwoJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		storageURI:     "gs://test-bkt/hibernaut",
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		log:            logr.Discard(),
	}
	ctrl.reconcileWorkloads(ctx)

	evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawRWOWarn := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonRWOPVCAttachDelayWarning && ev.InvolvedObject.Name == "rwo-job" {
			sawRWOWarn = true
			break
		}
	}
	if !sawRWOWarn {
		t.Fatalf("expected %s event on opted-in Job mounting ReadWriteOnce PVC, events=%+v", events.ReasonRWOPVCAttachDelayWarning, evs.Items)
	}

	// 2. mutatePod rewrites RuntimeDefault seccomp on native sidecar initContainers
	//    AND emits one-time ReasonPreStopHookOverwritten and ReasonExecProbeNamespaceNote Warning Events!
	always := corev1.ContainerRestartPolicyAlways
	mutPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rwo-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "rwo-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "rwo-job", UID: "uid-rwo-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{
				Name:          "otel-sidecar",
				Image:         "otel:latest",
				RestartPolicy: &always,
				SecurityContext: &corev1.SecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				},
			}},
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.5",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				Lifecycle: &corev1.Lifecycle{
					PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/sh", "-c", "echo bye"}}},
				},
				LivenessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"/bin/true"}}},
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/ready", Port: intstr.FromInt32(8080)}},
				},
			}},
		},
	}
	rawPod, _ := json.Marshal(mutPod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-sec5",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected mutatePod Allowed=true, got %+v", resp.Result)
	}
	patchStr := string(resp.Patch)
	if !strings.Contains(patchStr, `"name":"otel-sidecar"`) || !strings.Contains(patchStr, `"localhostProfile":"profiles/hibernaut-runtime-default.json"`) {
		t.Fatalf("expected native sidecar initContainer RuntimeDefault rewritten to profiles/hibernaut-runtime-default.json, patch=%s", patchStr)
	}

	evsAfter, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawPreStopWarn, sawExecProbeNote := false, false
	for _, ev := range evsAfter.Items {
		if ev.Reason == events.ReasonPreStopHookOverwritten {
			sawPreStopWarn = true
		}
		if ev.Reason == events.ReasonExecProbeNamespaceNote {
			sawExecProbeNote = true
		}
	}
	if !sawPreStopWarn || !sawExecProbeNote {
		t.Fatalf("expected both PreStopHookOverwritten (%t) and ExecProbeNamespaceNote (%t) events, events=%+v", sawPreStopWarn, sawExecProbeNote, evsAfter.Items)
	}

	// 3. Custom Localhost seccomp profile on Pod is bypassed cleanly!
	customSecPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-seccomp-pod",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "rwo-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "rwo-job", UID: "uid-rwo-job", Controller: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				SecurityContext: &corev1.SecurityContext{
					SeccompProfile: &corev1.SeccompProfile{
						Type:             corev1.SeccompProfileTypeLocalhost,
						LocalhostProfile: ptr.To("profiles/my-custom-filter.json"),
					},
				},
			}},
		},
	}
	rawCustomSec, _ := json.Marshal(customSecPod)
	bypassResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-custom-sec",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawCustomSec},
	})
	if !bypassResp.Allowed || !strings.Contains(string(bypassResp.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected custom Localhost seccomp Pod to be bypassed, got allowed=%t patch=%s", bypassResp.Allowed, string(bypassResp.Patch))
	}

	// 4. checkPoolKernelDriverCompatScoped handles ComputeClass + Ready GPU node skew checks!
	ccObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "hibernaut-spot-l4"},
			"spec": map[string]interface{}{
				"priorities": []interface{}{
					map[string]interface{}{"gpu": map[string]interface{}{"type": "nvidia-l4"}},
				},
			},
		},
	}
	gpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "cc-node-1",
			Labels: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4", "nvidia.com/cuda.driver-version.full": "580.95.05"},
		},
		Status: corev1.NodeStatus{
			NodeInfo:    corev1.NodeSystemInfo{KernelVersion: "6.6.87+"},
			Allocatable: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	scheduledPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cc-pod-0", Namespace: "default", UID: "uid-cc-pod-0"},
		Spec: corev1.PodSpec{
			NodeName:     "cc-node-1",
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-l4"},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	ccCtrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(gpuNode, scheduledPod),
		dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, ccObj),
		log:       logr.Discard(),
	}
	allMismatch, compatErr := ccCtrl.checkPoolKernelDriverCompatScoped(ctx, "cc-node-1", internalauth.AgentActionRequest{
		Action:         internalauth.ActionCheckPoolKernelDriverCompat,
		PodNamespace:   "default",
		PodName:        "cc-pod-0",
		ExpectedPodUID: "uid-cc-pod-0",
		WantDriver:     "580.82.07",
	})
	if compatErr != nil || !allMismatch {
		t.Fatalf("expected allMismatch=true for pool-wide ComputeClass driver upgrade, got allMismatch=%t err=%v", allMismatch, compatErr)
	}
	_ = appsv1.StatefulSet{}
}
