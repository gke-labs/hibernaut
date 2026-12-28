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
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestMultiKueueStockoutHoldExponentialBackoffAndReset(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 25, 20, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { nowMu.Lock(); curNow = ts; nowMu.Unlock() }

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}
	lqMK := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-mk", "namespace": "ml"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}
	lqSingle := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-single", "namespace": "ml"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lqMK, lqSingle)
	ctrl := &Controller{
		dynClient:                         dyn,
		multiKueueStockoutHoldEnabled:     true,
		multiKueueStockoutHoldDuration:    45 * time.Second,
		multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
		multiKueueStockoutBackoffFactor:   2.0,
		nowFn:                             getNow,
		log:                               logr.Discard(),
	}

	dmMK := desiredMigration{
		Namespace:    "ml",
		CrossCluster: true,
		Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk"},
	}
	dmSingle := desiredMigration{
		Namespace:    "ml",
		CrossCluster: false,
		Labels:       map[string]string{workload.LabelKueueQueueName: "lq-single"},
	}

	// Single-cluster LocalQueue MUST remain completely untouched.
	if rb := ctrl.applyLocalQueueStockoutHold(ctx, dmSingle, nil); rb != nil {
		t.Fatal("expected single-cluster LocalQueue to never be held")
	}
	gotSingle, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-single", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotSingle.Object, "spec", "stopPolicy"); sp != "None" || len(gotSingle.GetAnnotations()) != 0 {
		t.Fatalf("single-cluster LocalQueue was mutated: stopPolicy=%q anns=%v", sp, gotSingle.GetAnnotations())
	}

	// MultiKueue LocalQueue geometric progression: 45s -> 90s -> 3m -> 6m -> 12m -> 15m (capped!).
	wantHolds := []time.Duration{
		45 * time.Second,
		90 * time.Second,
		3 * time.Minute,
		6 * time.Minute,
		12 * time.Minute,
		15 * time.Minute,
	}
	for i, wantDur := range wantHolds {
		ctrl.applyLocalQueueStockoutHold(ctx, dmMK, nil)
		gotLQ, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
		until, err := time.Parse(time.RFC3339, gotLQ.GetAnnotations()[annStockoutHoldUntil])
		if err != nil {
			t.Fatalf("step %d: parse hold-until: %v", i, err)
		}
		if gotDur := until.Sub(getNow()); gotDur != wantDur {
			t.Fatalf("step %d: got holdDuration=%v, want %v (anns=%v)", i, gotDur, wantDur, gotLQ.GetAnnotations())
		}
		// Advance past hold expiration and release hold (preserving streak + stamping last-released-at).
		setNow(getNow().Add(wantDur + 5*time.Second))
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		// Next stockout occurs 1 minute after release (within 15m / 2*prevHold window).
		setNow(getNow().Add(1 * time.Minute))
	}

	// Plain PodRunning (and cold start) must NOT reset the streak; only durable Resumed does!
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mk-worker-ok",
			Namespace: "ml",
			UID:       "pod-uid-ok",
			Labels:    map[string]string{workload.LabelKueueQueueName: "lq-mk"},
			Annotations: map[string]string{
				workload.AnnotationMigrationName: "mk-job",
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	resumedSM := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]interface{}{"name": "mk-job", "namespace": "ml", "uid": "sm-uid-ok"},
		"status": map[string]interface{}{
			"phase":          "Resumed",
			"activePod":      "mk-worker-ok",
			"activePodUID":   "pod-uid-ok",
			"lastSnapshotID": "snap-ok",
		},
	}}
	ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, resumedSM, dmMK, runningPod)
	gotStillHeld, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
	if gotStillHeld.GetAnnotations()[annStockoutHoldStreak] == "" {
		t.Fatalf("expected streak preserved on bare PodRunning without restored=true")
	}
	runningPod.Annotations["hibernaut.gke.io/restored"] = "true"
	runningPod.Annotations[annRestoreFrom] = "snap-ok"
	ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, resumedSM, dmMK, runningPod)
	gotReset, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
	if gotReset.GetAnnotations()[annStockoutHoldStreak] != "" {
		t.Fatalf("expected streak cleared on durable Resumed, got anns=%v", gotReset.GetAnnotations())
	}
	ctrl.applyLocalQueueStockoutHold(ctx, dmMK, nil)
	gotAfterReset, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
	untilReset, _ := time.Parse(time.RFC3339, gotAfterReset.GetAnnotations()[annStockoutHoldUntil])
	if gotDur := untilReset.Sub(getNow()); gotDur != 45*time.Second {
		t.Fatalf("expected holdDuration reset to 45s after durable Resumed, got %v", gotDur)
	}
}

func TestStockoutStreakPruneFailClosedAndCustomCRDRetentionGuards(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)

	// 1. MultiKueue stockout hold streak must NOT be wiped while a hold is active,
	// must NOT be wiped by an older pre-hold Running Pod after release, and must NOT
	// double-escalate on a second concurrent stockout during the same active hold.
	t.Run("stockout_streak_guards_active_hold_and_pre_hold_running_pod", func(t *testing.T) {
		curNow := now
		getNow := func() time.Time { return curNow }
		scheme := runtime.NewScheme()
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-mk-guard", "namespace": "ml"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		}, lq)
		ctrl := &Controller{
			dynClient:                         dyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    45 * time.Second,
			multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             getNow,
			log:                               logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "ml",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
		}

		// Hold #1 applied at T=0 -> streak="1", hold=45s.
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		// Concurrent second workload hitting stockout 5s later during the SAME active hold must NOT bump streak to 2!
		curNow = now.Add(5 * time.Second)
		if rb := ctrl.applyLocalQueueStockoutHold(ctx, dm, nil); rb != nil {
			t.Fatal("expected nil rollback when LocalQueue is already under active Hibernaut stockout hold")
		}
		gotHeld, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotHeld.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected streak to stay 1 during active hold, got %v", gotHeld.GetAnnotations())
		}

		makeResumedSM := func(podName, podUID, snapID string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "mk-guard", "namespace": "ml", "uid": "sm-guard-uid"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      podName,
					"activePodUID":   podUID,
					"lastSnapshotID": snapID,
				},
			}}
		}
		// Pre-existing Resumed Pod (started at T-10m) reconciled WHILE hold is active must NOT wipe streak!
		oldStart := metav1.NewTime(now.Add(-10 * time.Minute))
		oldRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "old-running-pod",
				Namespace:         "ml",
				UID:               "old-uid",
				CreationTimestamp: oldStart,
				Labels:            map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
				Annotations: map[string]string{
					workload.AnnotationMigrationName: "mk-guard",
					"hibernaut.gke.io/restored":      "true",
					annRestoreFrom:                   "snap-old",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &oldStart},
		}
		oldSM := makeResumedSM("old-running-pod", "old-uid", "snap-old")
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, oldSM, dm, oldRunningPod)
		gotDuringHold, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotDuringHold.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected streak preserved while hold is active despite concurrent Resumed Pod, got %v", gotDuringHold.GetAnnotations())
		}

		// Release hold at T+50s, then reconcile the SAME pre-existing oldRunningPod -> streak MUST stay "1"!
		curNow = now.Add(50 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, oldSM, dm, oldRunningPod)
		gotAfterOldPod, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotAfterOldPod.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected pre-hold Resumed Pod to NOT wipe streak after hold release, got %v", gotAfterOldPod.GetAnnotations())
		}

		// Brand-new Pod started strictly AFTER hold release (T+60s): cold-start at T+180s does NOT reset;
		// durable Resumed with matching CR UID, Pod UID, and snapshot DOES reset!
		newStart := metav1.NewTime(now.Add(60 * time.Second))
		newRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "new-running-pod",
				Namespace:         "ml",
				UID:               "new-uid",
				CreationTimestamp: newStart,
				Labels:            map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
				Annotations: map[string]string{
					workload.AnnotationMigrationName: "mk-guard",
					"hibernaut.gke.io/restored":      "true",
					annRestoreFrom:                   "snap-new",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &newStart},
		}
		curNow = now.Add(180 * time.Second)
		coldSM := makeResumedSM("new-running-pod", "new-uid", "snap-new")
		_ = unstructured.SetNestedField(coldSM.Object, "Running (ColdRestart)", "status", "phase")
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, coldSM, dm, newRunningPod)
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, makeResumedSM("new-running-pod", "wrong-uid", "snap-new"), dm, newRunningPod)
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, makeResumedSM("new-running-pod", "new-uid", "wrong-snap"), dm, newRunningPod)
		gotAfterBad, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotAfterBad.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected cold-start/mismatch NOT to reset streak, got %v", gotAfterBad.GetAnnotations())
		}
		ctrl.maybeResetLocalQueueStockoutStreakOnDurableResumed(ctx, makeResumedSM("new-running-pod", "new-uid", "snap-new"), dm, newRunningPod)
		gotAfterNewPod, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotAfterNewPod.GetAnnotations()[annStockoutHoldStreak] != "" {
			t.Fatalf("expected post-release durable Resumed Pod to reset streak, got %v", gotAfterNewPod.GetAnnotations())
		}
	})

	// 2. pruneFallbackSnapshotIfZeroOnResume must fail closed on cordoned Unschedulable node
	// and on transient Nodes().Get error.
	t.Run("prune_max_fallback_zero_fails_closed_on_cordoned_node_and_node_get_error", func(t *testing.T) {
		srv, _, _ := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "ret-guard-bkt")
		cordonedNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-cordoned"},
			Spec:       corev1.NodeSpec{Unschedulable: true},
		}
		errNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-err"}}
		podCordoned := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-cordoned", Namespace: "ml"},
			Spec:       corev1.PodSpec{NodeName: "gpu-cordoned"},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
			},
		}
		podErr := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-err", Namespace: "ml"},
			Spec:       corev1.PodSpec{NodeName: "gpu-err"},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
			},
		}
		makeResumed := func(name, podName string) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        name,
						"namespace":   "ml",
						"annotations": map[string]interface{}{workload.AnnotationMaxFallbackSnapshots: "0"},
					},
					"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "ml/" + name},
					"status": map[string]interface{}{
						"phase":          "Resumed",
						"activePod":      podName,
						"lastSnapshotID": "snap-keep-safe",
						"snapshotBucket": "ret-guard-bkt",
					},
				},
			}
		}
		smCordoned := makeResumed("job-cordoned", "pod-cordoned")
		smErr := makeResumed("job-err", "pod-err")
		k8s := k8sfake.NewSimpleClientset(cordonedNode, errNode, podCordoned, podErr)
		k8s.PrependReactor("get", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga := action.(k8stesting.GetAction)
			if ga.GetName() == "gpu-err" {
				return true, nil, apierrors.NewInternalError(apierrors.NewServiceUnavailable("transient node get"))
			}
			return false, nil, nil
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smCordoned, smErr)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, gcsClient: gcs, storageURI: "gs://ret-guard-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}

		for _, tc := range []struct {
			name string
			sm   *unstructured.Unstructured
		}{
			{"job-cordoned", smCordoned},
			{"job-err", smErr},
		} {
			out := ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, tc.sm, desiredMigration{Namespace: "ml", Name: tc.name, LogicalKey: "ml/" + tc.name})
			gotSnap, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
			if gotSnap != "snap-keep-safe" {
				t.Fatalf("%s: expected fail-closed retention of snap-keep-safe, got %q", tc.name, gotSnap)
			}
		}
	})

	// 3. expireStaleSnapshotsIfNeeded must skip actively restoring snapshots, must NOT delete
	// storage objects when UpdateStatus fails with 409 Conflict, and must stamp
	// annExpiredSnapshotID on Hibernaut CR under ColdRestart!
	t.Run("expire_stale_skips_active_restore_conflict_and_stamps_expired_ann", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "exp-guard-bkt")
		objs.Store("hibernaut/ns/ml/snap-old/trainer/gcs-index.json", []byte(`{"contentUID":"snap-old","containerName":"trainer","namespace":"ml"}`))

		makeStale := func(name string, activeRestore bool) *unstructured.Unstructured {
			st := map[string]interface{}{
				"phase":                 "Migrating",
				"containerName":         "trainer",
				"lastSnapshotID":        "snap-old",
				"snapshotBucket":        "exp-guard-bkt",
				"lastSnapshotCreatedAt": now.Add(-3 * time.Hour).Format(time.RFC3339),
			}
			if activeRestore {
				st["activeRestoreSnapshotID"] = "snap-old"
				st["activeRestoreStartedAt"] = now.Add(-10 * time.Second).Format(time.RFC3339)
			}
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        name,
						"namespace":   "ml",
						"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
					},
					"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": name, "logicalKey": "ml/" + name, "fallbackPolicy": workload.FallbackColdRestart},
					"status": st,
				},
			}
		}
		smActive := makeStale("pod-active-restore", true)
		smConflict := makeStale("pod-conflict", false)
		smColdAnn := makeStale("pod-cold-ann", false)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smActive, smConflict, smColdAnn)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			if ua.GetSubresource() == "status" {
				if obj, ok := ua.GetObject().(*unstructured.Unstructured); ok && obj.GetName() == "pod-conflict" {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "pod-conflict", nil)
				}
			}
			return false, nil, nil
		})
		ctrl := &Controller{clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcs, storageURI: "gs://exp-guard-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}
		delCtx, cancelDel := context.WithCancel(ctx)
		defer cancelDel()
		ctrl.startAsyncDeleteWorkers(delCtx, 2)

		// Active restore MUST NOT expire!
		if _, expired, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smActive, "ml", nil, nil, false); expired {
			t.Fatal("expected actively restoring snapshot to NOT be expired mid-restore")
		}
		// 409 Conflict on UpdateStatus MUST NOT enqueue async delete!
		_, _, _, _ = ctrl.expireStaleSnapshotsIfNeeded(ctx, smConflict, "ml", nil, nil, false)
		time.Sleep(100 * time.Millisecond)
		if deleteCalls.Load() != 0 {
			t.Fatalf("expected 0 storage deletions when UpdateStatus failed with 409 Conflict, got %d", deleteCalls.Load())
		}
		// Normal ColdRestart expiry MUST stamp annExpiredSnapshotID on Hibernaut CR metadata!
		updatedCold, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smColdAnn, "ml", nil, nil, false)
		if !expired || failClosed || updatedCold.GetAnnotations()[annExpiredSnapshotID] != "snap-old" {
			t.Fatalf("expected annExpiredSnapshotID=snap-old on ColdRestart expiry, got expired=%v failClosed=%v anns=%v", expired, failClosed, updatedCold.GetAnnotations())
		}

		// Proactive lifecycle expiry while Migrating with an unscheduled Pending Pod (spec.nodeName=="")
		// MUST expire the snapshot and stamp annExpiredSnapshotID before the Pod ever schedules!
		smPend := smColdAnn.DeepCopy()
		smPend.SetName("exp-migrating-pending-pod")
		pendPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "exp-migrating-pending-pod-2",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelMigration: "exp-migrating-pending-pod"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		dynPend := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smPend)
		ctrlPend := &Controller{
			clientset: k8sfake.NewSimpleClientset(pendPod),
			dynClient: dynPend,
			gcsClient: gcs,
			nowFn:     func() time.Time { return now },
			log:       logr.Discard(),
		}
		dmPend := desiredMigration{
			Namespace:      "ml",
			Name:           "exp-migrating-pending-pod",
			LogicalKey:     "ml/exp-migrating-pending-pod",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "exp-migrating-pending-pod",
			FallbackPolicy: workload.FallbackColdRestart,
			Annotations:    map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}
		ctrlPend.reconcileInterruptedOrSupersededSnapshots(ctx, smPend, dmPend)
		gotPend, gErr := dynPend.Resource(hibernautGVR).Namespace("ml").Get(ctx, "exp-migrating-pending-pod", metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("get proactively expired Hibernaut: %v", gErr)
		}
		gotSnap, _, _ := unstructured.NestedString(gotPend.Object, "status", "lastSnapshotID")
		if gotSnap != "" || gotPend.GetAnnotations()[annExpiredSnapshotID] != "snap-old" {
			t.Fatalf("expected proactive lifecycle expiry while Pod Pending, got lastSnapshotID=%q anns=%v", gotSnap, gotPend.GetAnnotations())
		}
	})

	// 4. Custom-CRD-owned KindPod persists annOwnerUID in buildHydratedHibernaut so
	// hasUnfinishedKueueWorkloadForHibernaut retains it even past suspendedPodRetention,
	// AND expired WorkloadState is cleared in storage during hydration!
	t.Run("custom_crd_owner_uid_retention_and_hydrated_expired_state_clear", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "hyd-bkt")
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "snap-hyd-old",
			ContainerName: "trainer",
			Namespace:     "ml",
			ChunkSize:     64 << 20,
			TotalBytes:    256,
			TotalChunks:   2,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 128, Chunks: 1},
				{RelPath: "pstree.img", Size: 128, Chunks: 1},
			},
			CreatedAt: now.Add(-5 * time.Hour),
		})
		objs.Store("hibernaut/ns/ml/snap-hyd-old/trainer/gcs-index.json", idxBytes)
		if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/custom-crd-0",
			Namespace:             "ml",
			WorkloadKind:          workload.KindPod,
			WorkloadName:          "custom-pod-1",
			ExplicitWorkloadKey:   true,
			ContainerName:         "trainer",
			LastSnapshotID:        "snap-hyd-old",
			SnapshotBucket:        "hyd-bkt",
			LastSnapshotCreatedAt: now.Add(-5 * time.Hour).Format(time.RFC3339),
			PreemptionCount:       2,
			UpdatedAt:             now.Add(-5 * time.Hour),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		wlCustom := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "customjob-wl-1",
					"namespace": "ml",
					"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "uid-custom-crd-999"},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, wlCustom)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcs,
			storageURI:            "gs://hyd-bkt/hibernaut",
			suspendedPodRetention: time.Minute,
			nowFn:                 func() time.Time { return now },
			log:                   logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "custom-crd-0",
			LogicalKey:          "ml/custom-crd-0",
			WorkloadKind:        workload.KindPod,
			WorkloadName:        "custom-pod-1",
			OwnerAPIVer:         "ml.example.io/v1",
			OwnerUID:            "uid-custom-crd-999",
			ActivePodName:       "custom-pod-1",
			ActivePodUID:        "uid-pod-1",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackColdRestart,
			Annotations:         map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}
		newSM, status, hydSnap, err := ctrl.buildHydratedHibernaut(ctx, dm, false, true)
		if err != nil {
			t.Fatalf("buildHydratedHibernaut: %v", err)
		}
		if hydSnap != "" || status["coldRestartCount"].(int64) != 1 {
			t.Fatalf("expected expired hydration to cold-restart cleanly, got snap=%q status=%v", hydSnap, status)
		}
		if newSM.GetAnnotations()[annOwnerUID] != "uid-custom-crd-999" {
			t.Fatalf("expected annOwnerUID=uid-custom-crd-999 on custom-CRD KindPod Hibernaut, got %v", newSM.GetAnnotations())
		}
		// Verify WorkloadState in storage cleared LastSnapshotID while preserving PreemptionCount=2!
		wsAfter, err := gcs.LoadWorkloadState(ctx, "ml/custom-crd-0")
		if err != nil || wsAfter == nil || wsAfter.LastSnapshotID != "" || wsAfter.PreemptionCount != 2 {
			t.Fatalf("expected expired WorkloadState cleared with PreemptionCount=2, got (%+v, %v)", wsAfter, err)
		}
		// Verify hasUnfinishedKueueWorkloadForHibernaut matches via annOwnerUID and retains CR even past +48h!
		_ = unstructured.SetNestedMap(newSM.Object, status, "status")
		if !ctrl.shouldRetainSuspendedKindPod(ctx, newSM, now.Add(48*time.Hour)) {
			t.Fatal("expected custom-CRD KindPod Hibernaut CR with unfinished Kueue Workload (matched via annOwnerUID) to be retained")
		}

		// Verify webhook path buildDesiredMigrationFromPod + synthesizeHibernautFromPod
		// also propagates custom-CRD OwnerUID into annOwnerUID during Pod CREATE (when pod.UID == "").
		isCtrl := true
		webhookPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-webhook-pod-0",
				Namespace: "ml",
				Labels: map[string]string{
					workload.LabelEnabled:           "true",
					workload.AnnotationWorkloadKey:  "custom-webhook-run",
					workload.AnnotationReplicaIndex: "0",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "ml.example.io/v1",
						Kind:       "CustomTrainingJob",
						Name:       "custom-webhook-run",
						UID:        "uid-webhook-crd-777",
						Controller: &isCtrl,
					},
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:test",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
					},
				}},
			},
		}
		target, ok := workload.ResolvePodTarget(webhookPod)
		if !ok {
			t.Fatal("expected ResolvePodTarget to accept custom-CRD webhook Pod")
		}
		synthSM, sErr := ctrl.synthesizeHibernautFromPod(ctx, target, webhookPod, true)
		if sErr != nil {
			t.Fatalf("synthesizeHibernautFromPod: %v", sErr)
		}
		if gotUID := synthSM.GetAnnotations()[annOwnerUID]; gotUID != "uid-webhook-crd-777" {
			t.Fatalf("expected webhook-synthesized Hibernaut CR to persist %s=uid-webhook-crd-777, got %q (anns=%v)",
				annOwnerUID, gotUID, synthSM.GetAnnotations())
		}
	})
}

func TestControllerKindPodUIDMismatchStockoutRefAndSuspendedExpiry(t *testing.T) {
	ctx := context.Background()

	// 1. matchesKueueWorkload for KindPod must reject a stale/foreign Workload whose Pod
	// OwnerReference UID disagrees with dm.ActivePodUID (even when Pod names match).
	t.Run("matchesKueueWorkload_rejects_kindpod_stale_pod_uid_mismatch", func(t *testing.T) {
		stalePodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-worker-0-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-old-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "worker-0",
							"uid":        "uid-old-pod",
						},
					},
				},
			},
		}
		newPodDM := desiredMigration{
			Namespace:     "ml",
			Name:          "custom-worker-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "worker-0",
			ActivePodName: "worker-0",
			ActivePodUID:  "uid-new-pod",
			OwnerUID:      "uid-new-pod",
		}
		if matchesKueueWorkload(stalePodWL, newPodDM) {
			t.Fatal("matchesKueueWorkload matched stale Pod Workload despite ActivePodUID mismatch")
		}
		matchingPodDM := newPodDM
		matchingPodDM.ActivePodUID = "uid-old-pod"
		matchingPodDM.OwnerUID = "uid-old-pod"
		if !matchesKueueWorkload(stalePodWL, matchingPodDM) {
			t.Fatal("expected matchesKueueWorkload to match Pod Workload when ActivePodUID matches")
		}
	})

	// 2. Stale stockout-last-released-at left on LocalQueue during Hold #2 must NOT cause
	// Hold #3 to reset the backoff streak when Hold #3 triggers right after Hold #2 expires.
	t.Run("stockout_hold_backoff_uses_latest_reference_and_clears_stale_last_released_at", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata": map[string]interface{}{
					"name":      "lq-mk-stale",
					"namespace": "ml",
				},
				"spec": map[string]interface{}{
					"clusterQueue": "cq-mk",
					"stopPolicy":   "None",
				},
			},
		}
		listKinds := map[schema.GroupVersionResource]string{
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, lq)
		ctrl := &Controller{
			dynClient:                         dyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    10 * time.Minute,
			multiKueueStockoutMaxHoldDuration: 60 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             func() time.Time { return curNow },
			log:                               logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "ml",
			Name:         "mk-job",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk-stale"},
		}
		// Hold #1: 10m (T=0..10m), released at T=10m -> last-released-at = T+10m, streak=1.
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		curNow = t0.Add(10 * time.Minute)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)

		// Hold #2: triggers at T=29m (within 2*10m=20m window) -> 20m (T=29m..49m), streak=2.
		curNow = t0.Add(29 * time.Minute)
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		lq2, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-stale", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get LocalQueue after hold #2: %v", err)
		}
		if got := lq2.GetAnnotations()[annStockoutLastReleasedAt]; got != "" {
			t.Fatalf("expected stale %s cleared while Hold #2 is active, got %q", annStockoutLastReleasedAt, got)
		}

		// Hold #3: triggers at T=51m (2m after Hold #2 expired at T=49m, before release runs).
		// Must escalate to 40m (streak=3), NOT reset to 10m!
		curNow = t0.Add(51 * time.Minute)
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		lq3, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-stale", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get LocalQueue after hold #3: %v", err)
		}
		if gotDur := lq3.GetAnnotations()[annStockoutPrevHoldDuration]; gotDur != "40m0s" {
			t.Fatalf("expected Hold #3 to escalate to 40m0s (streak=3), got prevHoldDuration=%q anns=%v", gotDur, lq3.GetAnnotations())
		}
		if gotStreak := lq3.GetAnnotations()[annStockoutHoldStreak]; gotStreak != "3" {
			t.Fatalf("expected Hold #3 streak=3, got %q", gotStreak)
		}

		// Direct unit test on computeStockoutHoldBackoff when both annotations exist simultaneously:
		// must take max(lastReleasedAt, holdUntil) as refTime.
		dur, streak := computeStockoutHoldBackoff(
			10*time.Minute,
			60*time.Minute,
			2.0,
			map[string]string{
				annStockoutHoldStreak:       "2",
				annStockoutPrevHoldDuration: "20m0s",
				annStockoutLastReleasedAt:   t0.Add(10 * time.Minute).Format(time.RFC3339),
				annStockoutHoldUntil:        t0.Add(49 * time.Minute).Format(time.RFC3339),
			},
			t0.Add(51*time.Minute),
		)
		if dur != 40*time.Minute || streak != 3 {
			t.Fatalf("expected computeStockoutHoldBackoff to use later holdUntil (40m, streak=3), got dur=%v streak=%d", dur, streak)
		}
	})

	// 3. Suspended KindPod with explicitWorkloadKey + maxSnapshotAge + ColdRestart and no
	// unfinished Kueue Workload must still run expireStaleSnapshotsIfNeeded (emitting
	// SnapshotExpired, clearing state.json, and deleting the snapshot) rather than falling
	// straight into preserve-on-delete orphan GC with a 7-day stale WorkloadState!
	t.Run("reconcileHibernautsAndGC_expires_suspended_explicit_key_kindpod_past_maxSnapshotAge", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(65 * time.Second)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "exp-kindpod-bkt")

		snapID := "snap-custom-exp-1"
		objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/gcs-index.json", []byte(`{"contentUID":"`+snapID+`","containerName":"trainer","namespace":"ml","createdAt":"`+t0.Format(time.RFC3339)+`","files":[{"relativePath":"manifest.yaml"},{"relativePath":"pstree.img"}]}`))
		objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk-bytes"))
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/custom-exp-0",
			Namespace:             "ml",
			WorkloadKind:          workload.KindPod,
			WorkloadName:          "custom-worker-0",
			ExplicitWorkloadKey:   true,
			LastSnapshotID:        snapID,
			SnapshotBucket:        "exp-kindpod-bkt",
			LastSnapshotCreatedAt: t0.Format(time.RFC3339),
			Phase:                 "Suspended",
			PreemptionCount:       1,
			UpdatedAt:             t0,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "custom-exp-0",
					"namespace":  "ml",
					"uid":        "uid-sm-custom-exp-0",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge:    "1m",
						workload.AnnotationOrphanGracePeriod: "24h",
						workload.AnnotationFallbackPolicy:    workload.FallbackColdRestart,
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        "custom-worker-0",
					"logicalKey":          "ml/custom-exp-0",
					"explicitWorkloadKey": true,
					"fallbackPolicy":      workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Suspended",
					"kueueEvicted":          true,
					"containerName":         "trainer",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "exp-kindpod-bkt",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
					"lastTransitionTime":    t0.Format(time.RFC3339),
					"preemptionCount":       int64(1),
				},
			},
		}
		listKinds := map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset:             k8s,
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}

		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		// Must have emitted Warning SnapshotExpired and cleared lastSnapshotID in CR & state.json.
		gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "custom-exp-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut after T=65s reconcile: %v", err)
		}
		if lastID, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); lastID != "" {
			t.Fatalf("expected lastSnapshotID cleared at T=65s (> 1m maxSnapshotAge), got %q", lastID)
		}
		evs, err := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		sawExpired := false
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonSnapshotExpired {
				sawExpired = true
			}
		}
		if !sawExpired {
			t.Fatalf("expected %s event when suspended KindPod exceeds maxSnapshotAge without Kueue Workload, got %d events", events.ReasonSnapshotExpired, len(evs.Items))
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/custom-exp-0")
		if err != nil {
			t.Fatalf("load WorkloadState: %v", err)
		}
		if ws == nil || ws.LastSnapshotID != "" {
			t.Fatalf("expected WorkloadState.LastSnapshotID cleared after expiry, got %+v", ws)
		}
	})
}

func TestRecordSnapshotGCScopedAndSameSecondKindPodReuse(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 8, 15, 5, 450_000_000, time.UTC)

	// 1. recordSnapshotGCScoped authorizes a node that just disowned/deleted its Pod, updates
	// gcDeletedSnapshots/gcReclaimedBytes/message without polluting targetNode or lastTransitionTime,
	// is idempotent on retries, and rejects foreign uninvolved nodes (403 Forbidden).
	t.Run("recordSnapshotGCScoped_post_disown_and_foreign_node_confinement", func(t *testing.T) {
		origLTT := "2026-11-27T08:10:00Z"
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "age-gc-job",
					"namespace":   "ml",
					"uid":         "uid-sm-rec-gc",
					"annotations": map[string]interface{}{annExpiredSnapshotID: "abcd-snap-expired-prev"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "age-gc-job"},
				"status": map[string]interface{}{
					"phase":              "Migrating (ColdRestart)",
					"currentNode":        "",
					"targetNode":         "",
					"lastTransitionTime": origLTT,
					"message":            "ColdRestart from step 0",
				},
			},
		}
		isCtrl := true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "age-gc-pod-1",
				Namespace:   "ml",
				UID:         "uid-age-gc-pod-1",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "age-gc-job"},
				Annotations: map[string]string{annRestoreFrom: "abcd-snap-expired-prev"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "age-gc-job",
					UID:                "uid-job-1",
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset(pod)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Disown and delete the Pod on node-a (just as handleRestoreAttemptFailure does).
		if _, err := ctrl.disownPodScoped(ctx, "node-a", "ml", pod.Name, string(pod.UID), true); err != nil {
			t.Fatalf("disownPodScoped: %v", err)
		}

		// Foreign node-evil MUST be rejected.
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-evil", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden error for foreign node-evil, got %v", err)
		}

		// Authorized node-a MUST succeed even though pod is gone and currentNode/targetNode are empty,
		// without modifying targetNode or lastTransitionTime.
		skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
			Reason:         "[GC: deleted 1 expired snapshot(s) abcd-snap-expired-prev (3 objects, 0.0 MiB)]",
		})
		if err != nil || skipped {
			t.Fatalf("recordSnapshotGCScoped(node-a) = (skipped=%v, err=%v), want (false, nil)", skipped, err)
		}
		// Duplicate replay MUST be idempotent (skipped=true, count stays 1).
		skipped2, err2 := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
		})
		if err2 != nil || !skipped2 {
			t.Fatalf("expected duplicate replay skipped=true, got (skipped=%v, err=%v)", skipped2, err2)
		}

		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "age-gc-job", metav1.GetOptions{})
		gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
		gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
		gotTarget, _, _ := unstructured.NestedString(gotSM.Object, "status", "targetNode")
		gotLTT, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastTransitionTime")
		if gotDel != 1 || gotBytes != 4096 || gotTarget != "" || gotLTT != origLTT {
			t.Fatalf("unexpected status after recordSnapshotGCScoped: del=%d bytes=%d targetNode=%q ltt=%q (want 1, 4096, \"\", %q)",
				gotDel, gotBytes, gotTarget, gotLTT, origLTT)
		}
	})

	// 2. Same-second KindPod Run #1 completion (c.now() with sub-second nanos) followed by Run #2
	// creation (kube-apiserver RFC3339 whole-second CreationTimestamp) MUST NOT poison Run #2!
	t.Run("same_second_kindpod_recreation_clears_prior_completion_tombstone", func(t *testing.T) {
		sameSecRFC := metav1.NewTime(curNow.Truncate(time.Second))
		run2Pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0-run2",
				Namespace:         "ml",
				UID:               "uid-pg-run2",
				CreationTimestamp: sameSecRFC,
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "fast-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
			},
			Spec: corev1.PodSpec{NodeName: "gpu-1", Containers: []corev1.Container{{
				Name:      "trainer",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		target, ok := workload.ResolvePodTarget(run2Pod)
		if !ok {
			t.Fatalf("ResolvePodTarget failed")
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:              "HibernautList",
			jobSetGVR:                 "JobSetList",
			pyTorchJobGVR:             "PyTorchJobList",
			kueueWorkloadV1Beta2GVR:   "WorkloadList",
			kueueWorkloadV1Beta1GVR:   "WorkloadList",
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		})
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(run2Pod),
			dynClient:             dyn,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		// Run #1 completed at curNow (08:15:05.450Z).
		ctrl.rememberKindPodCompletion("ml", target.HibernautName, "", curNow)

		// Run #2 reconciles in the same second (CR created with RFC3339-truncated 08:15:05Z).
		ctrl.reconcileWorkloads(ctx)
		run2SM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Run #2 Hibernaut: %v", err)
		}
		run2SM.SetCreationTimestamp(sameSecRFC)
		_ = unstructured.SetNestedField(run2SM.Object, "Suspended", "status", "phase")
		_ = unstructured.SetNestedField(run2SM.Object, true, "status", "kueueEvicted")
		_ = unstructured.SetNestedField(run2SM.Object, "abcd-snap-run2-1", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(run2SM.Object, curNow.Format(time.RFC3339), "status", "lastTransitionTime")

		if done, why := ctrl.hibernautWorkloadCompleted(ctx, run2SM); done {
			t.Fatalf("Run #2 falsely marked completed by Run #1 tombstone: %q", why)
		}
		if !ctrl.shouldRetainSuspendedKindPod(ctx, run2SM, curNow.Add(5*time.Minute)) {
			t.Fatalf("expected Run #2 Suspended KindPod to be retained without false tombstone expiry")
		}
	})
}

func TestReconcileGCExternalFinalizerAndUpdateConflictSafety(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 11, 0, 0, 0, time.UTC)

	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	defer srv.Close()
	gcsCli := newTestGCSClientForController(t, srv.URL, "ext-fin-bkt")
	snapID := workload.FormatShardedSnapshotID("mk-pod", curNow.Add(-2*time.Hour))
	idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
		ContentUID:    snapID,
		ContainerName: "trainer",
		Namespace:     "ml",
		ChunkSize:     64 * 1024,
		TotalBytes:    16,
		TotalChunks:   2,
		CreatedAt:     curNow.Add(-2 * time.Hour),
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 8},
			{RelPath: "pstree.img", Size: 8},
		},
	})
	objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
	objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk"))

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "mk-kindpod-cr",
				"namespace":  "ml",
				"uid":        "uid-mk-kindpod-cr",
				"finalizers": []interface{}{gcFinalizer, "external.audit.io/hold"},
			},
			"spec": map[string]interface{}{
				"workloadKind":         workload.KindPod,
				"workloadName":         "mk-pod-0",
				"logicalKey":           "ml/mk-kindpod-cr",
				"prebuiltWorkloadName": "wl-mk-pod-0",
			},
			"status": map[string]interface{}{
				"phase":          "Suspended",
				"kueueEvicted":   true,
				"crossCluster":   true,
				"containerName":  "trainer",
				"lastSnapshotID": snapID,
				"snapshotBucket": "ext-fin-bkt",
			},
		},
	}
	sm.SetCreationTimestamp(metav1.NewTime(curNow.Add(-3 * time.Hour)))

	var failFinalizerUpdate atomic.Bool
	var crDeleteCalls atomic.Int32
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, sm)
	dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "" && failFinalizerUpdate.Load() {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "mk-kindpod-cr", errors.New("simulated 409 on finalizer removal"))
		}
		return false, nil, nil
	})
	dyn.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		crDeleteCalls.Add(1)
		// Simulate real Kubernetes apiserver finalizer semantics: Delete sets DeletionTimestamp
		// instead of removing the object when an external finalizer remains.
		cur, err := dyn.Tracker().Get(hibernautGVR, "ml", "mk-kindpod-cr")
		if err == nil {
			if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
				cp := u.DeepCopy()
				delTS := metav1.NewTime(curNow)
				cp.SetDeletionTimestamp(&delTS)
				_ = dyn.Tracker().Update(hibernautGVR, cp, "ml")
				return true, nil, nil
			}
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:             k8sfake.NewSimpleClientset(),
		dynClient:             dyn,
		gcsClient:             gcsCli,
		localBucket:           "ext-fin-bkt",
		stateBucketExplicit:   true,
		storageURI:            "gs://ext-fin-bkt/hibernaut",
		orphanSweepGraceSec:   600,
		suspendedPodRetention: time.Minute,
		missingDesiredPasses:  map[string]int{"ml/mk-kindpod-cr": 3},
		missingDesiredSince:   map[string]time.Time{"ml/mk-kindpod-cr": curNow.Add(-5 * time.Minute)},
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}

	// Pass 1: finalizer Update returns 409 Conflict -> MUST NOT call Delete!
	failFinalizerUpdate.Store(true)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if crDeleteCalls.Load() != 0 {
		t.Fatalf("expected 0 Delete calls when stripping gcFinalizer fails with 409, got %d", crDeleteCalls.Load())
	}

	// Pass 2: finalizer Update succeeds (leaving external.audit.io/hold) and Delete sets DeletionTimestamp != nil.
	failFinalizerUpdate.Store(false)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	afterPass2, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "mk-kindpod-cr", metav1.GetOptions{})
	if err != nil || afterPass2.GetDeletionTimestamp() == nil {
		t.Fatalf("expected CR retained by external finalizer with DeletionTimestamp != nil, err=%v", err)
	}

	// Pass 3: CR has DeletionTimestamp != nil and ONLY external finalizer -> MUST skip storage GC completely!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if deleteCalls.Load() != 0 {
		t.Fatalf("preserved MultiKueue KindPod snapshot was destructively GC'd due to external finalizer keeping DeletionTimestamp != nil (deleteCalls=%d)", deleteCalls.Load())
	}
	ws, wsErr := gcsCli.LoadWorkloadState(ctx, "ml/mk-kindpod-cr")
	if wsErr != nil || ws == nil || ws.LastSnapshotID != snapID {
		t.Fatalf("expected preserved MultiKueue WorkloadState intact in storage, got ws=%+v err=%v", ws, wsErr)
	}
}

func TestRecordSnapshotGC2ReplicaHAAndFencedConfinement(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 11, 30, 0, 0, time.UTC)
	isCtrl := true

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "ha-gc-job",
				"namespace":   "ml",
				"uid":         "uid-ha-gc-job",
				"annotations": map[string]interface{}{annExpiredSnapshotID: "abcd-snap-node-a-1"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "ha-gc-job"},
			"status": map[string]interface{}{
				"phase":              "Migrating (ColdRestart)",
				"gcReclaimedBytes":   int64(math.MaxInt64 - 100),
				"gcDeletedSnapshots": int64(2),
				"message":            strings.Repeat("x", 4050),
			},
		},
	}
	podNodeA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ha-gc-pod-a",
			Namespace:   "ml",
			UID:         "uid-ha-gc-pod-a",
			Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ha-gc-job"},
			Annotations: map[string]string{annRestoreFrom: "abcd-snap-node-a-1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "ha-gc-job", UID: "uid-job-ha",
				Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	k8s := k8sfake.NewSimpleClientset(podNodeA)

	// Replica 0 handles disownPodScoped; Replica 1 (empty in-memory maps!) handles recordSnapshotGCScoped.
	ctrlReplica0 := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	ctrlReplica1 := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

	if _, err := ctrlReplica0.disownPodScoped(ctx, "node-a", "ml", podNodeA.Name, string(podNodeA.UID), true); err != nil {
		t.Fatalf("Replica 0 disownPodScoped: %v", err)
	}

	// Replica 1 must authorize node-a cleanly via CR annotation, ignore spoofed req.Reason, cap message <= 4096, and clamp int64 overflow.
	spoofReason := "SPOOFED_CALLER_REASON_" + strings.Repeat("Z", 8192)
	skipped, err := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
		PodNamespace:   "ml",
		PodName:        podNodeA.Name,
		ExpectedPodUID: string(podNodeA.UID),
		HibernautName:  "ha-gc-job",
		SnapshotIDs:    []string{"abcd-snap-node-a-1"},
		DeletedObjects: 5,
		ReclaimedBytes: 4096,
		Reason:         spoofReason,
	})
	if err != nil || skipped {
		t.Fatalf("Replica 1 recordSnapshotGCScoped(node-a) = (skipped=%v, err=%v), want (false, nil)", skipped, err)
	}

	gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ha-gc-job", metav1.GetOptions{})
	gotMsg, _, _ := unstructured.NestedString(gotSM.Object, "status", "message")
	gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
	gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
	if strings.Contains(gotMsg, "SPOOFED_CALLER_REASON") || !strings.Contains(gotMsg, "[GC: deleted 1 snapshot(s) abcd-snap-node-a-1") {
		t.Fatalf("expected server-synthesized GC note ignoring caller Reason, got %q", gotMsg)
	}
	if len(gotMsg) > maxHibernautStatusMsgLen {
		t.Fatalf("status.message length = %d, want <= %d", len(gotMsg), maxHibernautStatusMsgLen)
	}
	if gotBytes != math.MaxInt64 || gotDel != 3 {
		t.Fatalf("expected clamped MaxInt64 bytes and del=3, got bytes=%d del=%d", gotBytes, gotDel)
	}

	// Overwrite status.message and verify annRecordedGCSnapshots still deduplicates replay!
	_ = unstructured.SetNestedField(gotSM.Object, "Resumed cleanly", "status", "message")
	_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
	skippedReplay, replayErr := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
		PodNamespace:   "ml",
		HibernautName:  "ha-gc-job",
		SnapshotIDs:    []string{"abcd-snap-node-a-1"},
		DeletedObjects: 5,
		ReclaimedBytes: 4096,
	})
	if replayErr != nil || !skippedReplay {
		t.Fatalf("expected annRecordedGCSnapshots to deduplicate replay after status.message overwrite, got skipped=%v err=%v", skippedReplay, replayErr)
	}

	// Move Hibernaut CR to currentNode="node-b" with node-b's snapshots: fenced former node-a MUST be rejected
	// when attempting to forge synthetic IDs or record node-b's snapshots!
	ctrlReplica1.persistAuthorizedGCOnHibernaut(ctx, "ml", "ha-gc-job", "node-b", "abcd-snap-node-b-old")
	latestSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ha-gc-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(latestSM.Object, "node-b", "status", "currentNode")
	_ = unstructured.SetNestedField(latestSM.Object, "abcd-snap-node-b-live", "status", "lastSnapshotID")
	_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, latestSM, metav1.UpdateOptions{})

	for _, badSnap := range []string{"abcd-snap-forged-synthetic", "abcd-snap-node-b-old", "abcd-snap-node-b-live"} {
		if _, fErr := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "ha-gc-job",
			SnapshotIDs:    []string{badSnap},
			DeletedObjects: 1,
			ReclaimedBytes: 1024,
		}); fErr == nil || !strings.Contains(fErr.Error(), "forbidden") {
			t.Fatalf("expected fenced former node-a to be forbidden for %q, got %v", badSnap, fErr)
		}
	}
}

func TestAuthorizedGCConfinementAtomicDedupAndRefresh(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 13, 0, 0, 0, time.UTC)
	isCtrl := true

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	// 1A: Forged SnapshotID rejected; terminated Pods rejected; no-op / fenced calls never harvest
	// another active node's snapshots into annAuthorizedGC.
	t.Run("1A_forged_snapshotID_terminated_pod_and_fenced_harvest_blocked", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sec-1a-job", "namespace": "ml", "uid": "uid-sm-1a"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "sec-1a-job"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-a",
					"lastSnapshotID": "abcd-snap-real-a",
				},
			},
		}
		podA := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec-1a-pod-a",
				Namespace: "ml",
				UID:       "uid-pod-a",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "sec-1a-job"},
				Annotations: map[string]string{
					annRestoreFrom: "abcd-snap-real-a",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "sec-1a-job", UID: "uid-job-1a",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-a-1",
				}},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		k8s := k8sfake.NewSimpleClientset(podA)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Forged snapshot ID MUST be rejected (403 forbidden) and never written to annRestoreFrom or annAuthorizedGC.
		if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-forged-inject",
		}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden error on forged req.SnapshotID, got %v", err)
		}
		livePodAfterForge, _ := k8s.CoreV1().Pods("ml").Get(ctx, podA.Name, metav1.GetOptions{})
		if livePodAfterForge.Annotations[annRestoreFrom] != "abcd-snap-real-a" {
			t.Fatalf("forged snapshot mutated pod annRestoreFrom to %q", livePodAfterForge.Annotations[annRestoreFrom])
		}

		// Legitimate restore-done with stale Pod status (ctr-a-1, rc=0) and explicit CRI restoredContainerId (ctr-a-2)
		// omits stale rc=0 and records cid=ctr-a-2;last=ctr-a-1 so container #2 is never falsely flagged on kubelet sync.
		skippedStale, errStale := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-real-a",
		}, nil, "containerd://ctr-a-2")
		if errStale != nil || skippedStale {
			t.Fatalf("legitimate restore-done with explicit restoredCID failed: skipped=%v err=%v", skippedStale, errStale)
		}
		restoredPod, _ := k8s.CoreV1().Pods("ml").Get(ctx, podA.Name, metav1.GetOptions{})
		if gotRC := restoredPod.Annotations[workload.AnnotationRestoredContainer]; gotRC != "cid=ctr-a-2;last=ctr-a-1" {
			t.Fatalf("expected restored-container=%q for stale pod status + explicit ctr-a-2, got %q", "cid=ctr-a-2;last=ctr-a-1", gotRC)
		}
		// Bypass admission sanitization must also strip AnnotationRestoredContainer alongside AnnotationRestoredAt.
		bypassResp := ctrl.buildSanitizedBypassAdmissionResponse(restoredPod.DeepCopy(), true, "test-bypass")
		if !bypassResp.Allowed || strings.Contains(string(bypassResp.Patch), workload.AnnotationRestoredContainer) {
			t.Fatalf("expected buildSanitizedBypassAdmissionResponse to strip %s, patch=%s", workload.AnnotationRestoredContainer, string(bypassResp.Patch))
		}
		// HTTP proxy ActionMarkPodRestoreDone MUST reject syntactically unsafe RestoredContainerID (400 Bad Request).
		k8sProxy := k8sfake.NewSimpleClientset(podA.DeepCopy())
		k8sProxy.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, &authenticationv1.TokenReview{
				Status: authenticationv1.TokenReviewStatus{
					Authenticated: true,
					User: authenticationv1.UserInfo{
						Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
						Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
					},
				},
			}, nil
		})
		proxyCtrl := &Controller{
			clientset:           k8sProxy,
			dynClient:           dyn,
			podNamespace:        "hibernaut-system",
			agentServiceAccount: "hibernaut-agent-sa",
			nowFn:               func() time.Time { return curNow },
			log:                 logr.Discard(),
		}
		badCIDBody, _ := json.Marshal(internalauth.AgentActionRequest{
			Action:              internalauth.ActionMarkPodRestoreDone,
			NodeName:            "node-a",
			PodNamespace:        "ml",
			PodName:             podA.Name,
			ExpectedPodUID:      string(podA.UID),
			SnapshotID:          "abcd-snap-real-a",
			RestoredContainerID: "ctr-1;rc=99",
		})
		badCIDReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(badCIDBody))
		badCIDReq.Header.Set("Authorization", "Bearer tok-node-a")
		badCIDRec := httptest.NewRecorder()
		proxyCtrl.handleAgentAction(badCIDRec, badCIDReq)
		if badCIDRec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request for malformed RestoredContainerID, got %d: %s", badCIDRec.Code, badCIDRec.Body.String())
		}

		// Move Hibernaut CR to active node-b with node-b's new snapshot.
		smLive, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "sec-1a-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smLive.Object, "node-b", "status", "currentNode")
		_ = unstructured.SetNestedField(smLive.Object, "abcd-snap-node-b-secret", "status", "lastSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})

		// Repeat no-op ActionMarkPodRestoreDone from fenced node-a MUST NOT call Update or harvest node-b's snapshot!
		var repeatPodUpdateCalls atomic.Int32
		k8s.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			repeatPodUpdateCalls.Add(1)
			return false, nil, nil
		})
		_, errRepeat := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Add(time.Minute).Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-real-a",
		}, nil)
		if errRepeat == nil || !strings.Contains(errRepeat.Error(), "forbidden") || repeatPodUpdateCalls.Load() != 0 {
			t.Fatalf("expected fenced repeat restore-done to be forbidden with 0 Pod Updates, got updateCalls=%d err=%v", repeatPodUpdateCalls.Load(), errRepeat)
		}

		// Direct fenced persistAuthorizedGCOnHibernautWithClient for node-a MUST NOT copy node-b's snapshots!
		ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "sec-1a-job", "node-a")

		// Already-disowned pod on node-a MUST NOT harvest node-b's snapshot on no-op disownPodScoped.
		podDisowned := podA.DeepCopy()
		podDisowned.Name = "sec-1a-pod-disowned"
		podDisowned.UID = "uid-pod-disowned"
		workload.StripControllerOwnershipKeepFinalizers(podDisowned)
		podDisowned.Annotations[workload.AnnotationOriginalMigration] = "sec-1a-job"
		podDisowned.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podDisowned, metav1.CreateOptions{})
		if _, disErr := ctrl.disownPodScoped(ctx, "node-a", "ml", podDisowned.Name, string(podDisowned.UID), false); disErr != nil || repeatPodUpdateCalls.Load() != 0 {
			t.Fatalf("expected already-disowned pod to be a no-op with 0 Pod Updates, got updateCalls=%d err=%v", repeatPodUpdateCalls.Load(), disErr)
		}

		// Fenced deleteFixedIdentityPodScoped on node-a while currentNode=node-b MUST NOT harvest node-b's snapshot!
		podSTS := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec-1a-sts-0",
				Namespace: "ml",
				UID:       "uid-sts-0",
				Labels: map[string]string{
					workload.LabelEnabled:                "true",
					workload.LabelAllowStatefulSet:       "true",
					"statefulset.kubernetes.io/pod-name": "sec-1a-sts-0",
				},
				Annotations: map[string]string{
					workload.AnnotationAllowStatefulSet: "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "StatefulSet", Name: "sec-1a-sts", UID: "uid-sts",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		targetSTS, okSTS := workload.ResolvePodTarget(podSTS)
		if !okSTS || !targetSTS.FixedPodIdentity {
			t.Fatalf("expected podSTS to resolve as FixedPodIdentity, got ok=%v target=%+v", okSTS, targetSTS)
		}
		smSTS := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": targetSTS.HibernautName, "namespace": "ml", "uid": "uid-sm-sts"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "sec-1a-sts"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-b",
					"lastSnapshotID": "abcd-snap-node-b-secret",
				},
			},
		}
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Create(ctx, smSTS, metav1.CreateOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podSTS, metav1.CreateOptions{})
		if _, delErr := ctrl.deleteFixedIdentityPodScoped(ctx, "node-a", "ml", podSTS.Name, string(podSTS.UID)); delErr != nil {
			t.Fatalf("deleteFixedIdentityPodScoped: %v", delErr)
		}
		smSTSCheck, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, targetSTS.HibernautName, metav1.GetOptions{})
		authStateSTS := parsePersistedGCAuthState(smSTSCheck.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := authStateSTS.Nodes["node-a"]; ok && slices.Contains(entry.SnapshotIDs, "abcd-snap-node-b-secret") {
			t.Fatalf("fenced deleteFixedIdentityPodScoped harvested node-b snapshot into annAuthorizedGC: %+v", entry.SnapshotIDs)
		}

		smCheck, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "sec-1a-job", metav1.GetOptions{})
		authState := parsePersistedGCAuthState(smCheck.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := authState.Nodes["node-a"]; ok && slices.Contains(entry.SnapshotIDs, "abcd-snap-node-b-secret") {
			t.Fatalf("fenced node-a harvested node-b snapshot into annAuthorizedGC: %+v", entry.SnapshotIDs)
		}

		// Terminated (PodSucceeded / PodFailed) Pods MUST be rejected for patchPodAnnotationsScoped!
		for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
			termPod := podA.DeepCopy()
			termPod.Name = "sec-1a-term-" + strings.ToLower(string(phase))
			termPod.UID = types.UID("uid-term-" + string(phase))
			termPod.Status.Phase = phase
			_, _ = k8s.CoreV1().Pods("ml").Create(ctx, termPod, metav1.CreateOptions{})
			if _, tErr := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", termPod.Name, string(termPod.UID), nil, []string{"hibernaut.gke.io/restored"}); tErr == nil || !strings.Contains(tErr.Error(), "forbidden") {
				t.Fatalf("expected forbidden for terminated pod phase=%s, got %v", phase, tErr)
			}
		}
	})

	// 1B: Fenced caller confinement (targetNode=node-b, expired node with annExpiredSnapshotID, terminated pod).
	t.Run("1B_fenced_recordSnapshotGC_confinement_and_no_inverted_ttl_fallback", func(t *testing.T) {
		nodeAEntry := persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-a": {
					ExpiresUnix: curNow.Add(5 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-bound-a"},
				},
				"node-expired": {
					ExpiresUnix: curNow.Add(-1 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-old-exp"},
				},
			},
			KnownIDs: []string{"abcd-snap-bound-a", "abcd-snap-target-b", "abcd-snap-later-expired"},
		}
		rawAuth, _ := json.Marshal(nodeAEntry)

		// Case 1: currentNode="" and targetNode="node-b" -> node-a is fenced strictly to abcd-snap-bound-a!
		smTargetB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "fenced-target-b",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						annAuthorizedGC:      string(rawAuth),
						annExpiredSnapshotID: "abcd-snap-later-expired",
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "fenced-target-b"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"currentNode":    "",
					"targetNode":     "node-b",
					"lastSnapshotID": "abcd-snap-target-b",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smTargetB)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-target-b",
			SnapshotIDs: []string{"abcd-snap-target-b"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("fenced node-a (targetNode=node-b) MUST be forbidden for target-b snapshot, got %v", err)
		}
		if skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-target-b",
			SnapshotIDs: []string{"abcd-snap-bound-a"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err != nil || skipped {
			t.Fatalf("fenced node-a MUST be allowed for its explicitly bound snapshot, got skipped=%v err=%v", skipped, err)
		}

		// Case 2: currentNode="" and targetNode="" with EXPIRED historical node + annExpiredSnapshotID ->
		// MUST be forbidden (no inverted-TTL !persistedNodeValid fallback)!
		smExp := smTargetB.DeepCopy()
		smExp.SetName("fenced-expired-node")
		_ = unstructured.SetNestedField(smExp.Object, "", "status", "targetNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Create(ctx, smExp, metav1.CreateOptions{})
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-expired", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-expired-node",
			SnapshotIDs: []string{"abcd-snap-later-expired"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expired historical node MUST NOT inherit annExpiredSnapshotID via inverted TTL fallback, got %v", err)
		}

		// Case 3: Terminated Pod on node-term does NOT grant live-pod GC authorization.
		termPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "term-pod", Namespace: "ml", UID: "uid-term-1b",
				Labels:      map[string]string{workload.LabelEnabled: "true", "hibernaut.gke.io/migration": "fenced-expired-node"},
				Annotations: map[string]string{annRestoreFrom: "abcd-snap-later-expired"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-term", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		ctrlTerm := &Controller{clientset: k8sfake.NewSimpleClientset(termPod), dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		if _, err := ctrlTerm.recordSnapshotGCScoped(ctx, "node-term", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-expired-node", PodName: termPod.Name, ExpectedPodUID: string(termPod.UID),
			SnapshotIDs: []string{"abcd-snap-later-expired"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("terminated Pod must not grant authorizedByLivePod, got %v", err)
		}
	})

	// 1C: Legitimate GC persisted on targetNode assignment, hydration, and >10m steady-state refresh for curCurrent.
	t.Run("1C_legitimate_gc_persisted_on_target_hydrate_and_long_run_refresh", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "gc-1c-bkt")

		snap1 := workload.FormatShardedSnapshotID("job-1c", curNow.Add(-20*time.Minute))
		snap2 := workload.FormatShardedSnapshotID("job-1c", curNow.Add(-5*time.Minute))
		for _, sid := range []string{snap1, snap2} {
			idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
				ContentUID: sid, ContainerName: "trainer", Namespace: "ml",
				ChunkSize: 64 * 1024, TotalBytes: 16, TotalChunks: 2, CreatedAt: curNow.Add(-5 * time.Minute),
				Files: []gcsstore.FileEntry{{RelPath: "manifest.yaml", Size: 8}, {RelPath: "pstree.img", Size: 8}},
			})
			objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(sid, "trainer"), idxBytes)
		}
		ws := gcsstore.WorkloadState{
			Namespace:              "ml",
			LogicalKey:             "ml/job-1c",
			LastSnapshotID:         snap2,
			SnapshotBucket:         "gc-1c-bkt",
			PreviousSnapshotID:     snap1,
			PreviousSnapshotBucket: "gc-1c-bkt",
			ContainerName:          "trainer",
			UpdatedAt:              curNow.Add(-5 * time.Minute),
		}
		if err := gcsCli.SaveWorkloadState(ctx, ws); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		var now atomic.Value
		now.Store(curNow)
		ctrl := &Controller{
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return now.Load().(time.Time) },
			log:       logr.Discard(),
		}

		// Hydration must seed annAuthorizedGC KnownIDs with hydrated snapshot IDs.
		hydSM, _, _, _, err := ctrl.buildHydratedHibernautDeferringCleanup(ctx, desiredMigration{
			Namespace:    "ml",
			Name:         "job-1c",
			WorkloadKind: workload.KindJob,
			WorkloadName: "job-1c",
			LogicalKey:   "ml/job-1c",
		}, false, false)
		if err != nil {
			t.Fatalf("buildHydratedHibernautDeferringCleanup: %v", err)
		}
		hydState := parsePersistedGCAuthState(hydSM.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if !slices.Contains(hydState.KnownIDs, snap1) || !slices.Contains(hydState.KnownIDs, snap2) {
			t.Fatalf("expected hydrated KnownIDs to contain %q and %q, got %+v", snap1, snap2, hydState.KnownIDs)
		}

		// syncScheduledTargetNode persists targetNode AND refreshes curCurrent across >10m steady-state runs.
		podTarget := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-1c-pod-1", Namespace: "ml", UID: "uid-job-1c-pod-1",
				Labels: map[string]string{workload.LabelEnabled: "true", "hibernaut.gke.io/migration": "job-1c"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-holder", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		_ = unstructured.SetNestedField(hydSM.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(hydSM.Object, snap2, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(hydSM.Object, snap1, "status", "previousSnapshotID")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, hydSM)
		ctrl.dynClient = dyn
		ctrl.clientset = k8sfake.NewSimpleClientset(podTarget)

		dm1c := desiredMigration{Namespace: "ml", Name: "job-1c", WorkloadKind: workload.KindJob, WorkloadName: "job-1c"}
		updated := ctrl.syncScheduledTargetNode(ctx, hydSM, dm1c)
		stAfterTarget := parsePersistedGCAuthState(updated.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := stAfterTarget.Nodes["node-holder"]; !ok || !slices.Contains(entry.SnapshotIDs, snap1) {
			t.Fatalf("expected syncScheduledTargetNode to bind node-holder to %q, got %+v", snap1, entry)
		}

		// Transition to Resumed on curCurrent="node-holder" with steady-state curTarget="node-holder",
		// advance clock +6m (> half TTL, keeping curTarget == curCurrent == "node-holder" so the
		// steady-state refreshActiveHolderGCAuthIfNeeded branch executes with 0 UpdateStatus calls!),
		// then advance to +12m (> 10m original TTL!) and verify Nodes["node-holder"] stays valid!
		_ = unstructured.SetNestedField(updated.Object, "Resumed", "status", "phase")
		_ = unstructured.SetNestedField(updated.Object, "node-holder", "status", "currentNode")
		_ = unstructured.SetNestedField(updated.Object, "node-holder", "status", "targetNode")
		updated, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, updated, metav1.UpdateOptions{})

		var steadyStatusUpdates atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				steadyStatusUpdates.Add(1)
			}
			return false, nil, nil
		})
		mid := curNow.Add(6 * time.Minute)
		now.Store(mid)
		refreshedMid := ctrl.syncScheduledTargetNode(ctx, updated, dm1c)
		if steadyStatusUpdates.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls on steady-state GC lease refresh, got %d", steadyStatusUpdates.Load())
		}
		stMid := parsePersistedGCAuthState(refreshedMid.GetAnnotations()[annAuthorizedGC], mid.Unix())
		if entry, ok := stMid.Nodes["node-holder"]; !ok || entry.ExpiresUnix <= curNow.Add(10*time.Minute).Unix() {
			t.Fatalf("expected steady-state refreshActiveHolderGCAuthIfNeeded at +6m to extend lease past +10m, got %+v", entry)
		}
		later := curNow.Add(12 * time.Minute)
		now.Store(later)
		refreshed := ctrl.syncScheduledTargetNode(ctx, refreshedMid, dm1c)
		if steadyStatusUpdates.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls across steady-state refreshes, got %d", steadyStatusUpdates.Load())
		}
		stRefreshed := parsePersistedGCAuthState(refreshed.GetAnnotations()[annAuthorizedGC], later.Unix())
		if entry, ok := stRefreshed.Nodes["node-holder"]; !ok || entry.ExpiresUnix <= later.Unix() {
			t.Fatalf("expected >10m steady-state reconcile to refresh Nodes[node-holder], got %+v", entry)
		}
		// Simulate node-holder committing snap3 (evicting snap1 from active status) and moving on:
		// recordSnapshotGCScoped for evicted snap1 MUST succeed cleanly after the >10m run!
		snap3 := workload.FormatShardedSnapshotID("job-1c", later)
		_ = unstructured.SetNestedField(refreshed.Object, snap3, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(refreshed.Object, snap2, "status", "previousSnapshotID")
		_ = unstructured.SetNestedField(refreshed.Object, "", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, refreshed, metav1.UpdateOptions{})
		if skipped, gcErr := ctrl.recordSnapshotGCScoped(ctx, "node-holder", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "job-1c",
			SnapshotIDs: []string{snap1}, DeletedObjects: 2, ReclaimedBytes: 2048,
		}); gcErr != nil || skipped {
			t.Fatalf("expected refreshed node-holder GC to succeed after >10m run, got skipped=%v err=%v", skipped, gcErr)
		}
	})

	// 1D: Atomic annRecordedGCSnapshots reservation BEFORE UpdateStatus, 409 retry dedup, and [GC: deleted ...] fallback.
	t.Run("1D_atomic_gc_dedup_before_status_update_and_conflict_safety", func(t *testing.T) {
		seedAuth1D, _ := json.Marshal(persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-a": {
					ExpiresUnix: curNow.Add(5 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-old-1", "abcd-snap-msg-dedup"},
				},
			},
			KnownIDs: []string{"abcd-snap-old-1", "abcd-snap-msg-dedup"},
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "atomic-gc-job",
					"namespace":   "ml",
					"uid":         "uid-atomic-gc",
					"annotations": map[string]interface{}{annAuthorizedGC: string(seedAuth1D)},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "atomic-gc-job"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-a",
					"lastSnapshotID": "abcd-snap-live",
				},
			},
		}
		var failMetaUpdate atomic.Bool
		var statusUpdateCalls atomic.Int32
		var metaUpdateCalls atomic.Int32
		var muRV sync.Mutex
		rvSeq := 1
		sm.SetResourceVersion("1")

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			if ua.GetSubresource() == "status" {
				statusUpdateCalls.Add(1)
				return false, nil, nil
			}
			metaUpdateCalls.Add(1)
			if failMetaUpdate.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("simulated apiserver metadata outage"))
			}
			// Enforce real K8s optimistic concurrency (409 Conflict on stale ResourceVersion)!
			muRV.Lock()
			defer muRV.Unlock()
			incoming := ua.GetObject().(*unstructured.Unstructured)
			curObj, err := dyn.Tracker().Get(hibernautGVR, "ml", "atomic-gc-job")
			if err != nil {
				return true, nil, err
			}
			curU := curObj.(*unstructured.Unstructured)
			if incoming.GetResourceVersion() != curU.GetResourceVersion() {
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "atomic-gc-job", errors.New("stale resourceVersion"))
			}
			rvSeq++
			cp := incoming.DeepCopy()
			cp.SetResourceVersion(strconv.Itoa(rvSeq))
			if err := dyn.Tracker().Update(hibernautGVR, cp, "ml"); err != nil {
				return true, nil, err
			}
			return true, cp, nil
		})
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// (i) When metadata reservation fails, MUST return error and perform 0 UpdateStatus calls!
		failMetaUpdate.Store(true)
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "atomic-gc-job",
			SnapshotIDs: []string{"abcd-snap-old-1"}, DeletedObjects: 2, ReclaimedBytes: 4096,
		}); err == nil {
			t.Fatalf("expected error when atomic annRecordedGCSnapshots reservation fails")
		}
		if statusUpdateCalls.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls when reservation failed, got %d", statusUpdateCalls.Load())
		}

		// (ii) Concurrent HA replicas racing on the same snapshot ID -> strictly 1 count (zero double-counting)!
		failMetaUpdate.Store(false)
		var wg sync.WaitGroup
		var errs [4]error
		var skips [4]bool
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				skips[idx], errs[idx] = ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
					PodNamespace: "ml", HibernautName: "atomic-gc-job",
					SnapshotIDs: []string{"abcd-snap-old-1"}, DeletedObjects: 2, ReclaimedBytes: 4096,
				})
			}(i)
		}
		wg.Wait()
		nonSkipped := 0
		for i := 0; i < 4; i++ {
			if errs[i] != nil {
				t.Fatalf("concurrent goroutine %d returned error: %v", i, errs[i])
			}
			if !skips[i] {
				nonSkipped++
			}
		}
		if nonSkipped != 1 {
			t.Fatalf("expected exactly 1 non-skipped reservation across 4 concurrent calls, got %d", nonSkipped)
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "atomic-gc-job", metav1.GetOptions{})
		gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
		gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
		if gotDel != 1 || gotBytes != 4096 {
			t.Fatalf("concurrent dedup double-counted: del=%d bytes=%d (want 1, 4096)", gotDel, gotBytes)
		}

		// (iii) Defense-in-depth [GC: deleted ...] segment in status.message deduplicates even without annotation!
		_ = unstructured.SetNestedField(gotSM.Object, "Resumed [GC: deleted 1 snapshot(s) abcd-snap-msg-dedup (2 objects, 0.0 MiB)]", "status", "message")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
		skippedMsg, errMsg := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "atomic-gc-job",
			SnapshotIDs: []string{"abcd-snap-msg-dedup"}, DeletedObjects: 2, ReclaimedBytes: 4096,
		})
		if errMsg != nil || !skippedMsg {
			t.Fatalf("expected status.message [GC: deleted ...] defense-in-depth to deduplicate, got skipped=%v err=%v", skippedMsg, errMsg)
		}
	})
}

func TestReleaseExpiredLocalQueueStockoutHoldsSkipsV1Beta1AndThrottlesIdle(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 8, 3, 0, 0, 0, time.UTC)
	getNow := func() time.Time { return curNow }

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	t.Run("breaks_after_v1beta2_and_throttles_idle_sweeps_until_new_hold", func(t *testing.T) {
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		var v1beta2Lists atomic.Int32
		var v1beta1Lists atomic.Int32
		dyn.PrependReactor("list", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			switch action.GetResource().Version {
			case "v1beta2":
				v1beta2Lists.Add(1)
			case "v1beta1":
				v1beta1Lists.Add(1)
			}
			return false, nil, nil
		})
		ctrl := &Controller{
			dynClient:                         dyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    45 * time.Second,
			multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             getNow,
			log:                               logr.Discard(),
		}

		// 1. First scan succeeds on v1beta2 with 0 items: MUST NOT poll v1beta1.
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if v1beta2Lists.Load() != 1 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected v1beta2Lists=1 v1beta1Lists=0 after empty scan, got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}

		// 2. Subsequent idle 4s ticks within 30s execute ZERO LocalQueue LISTs.
		for _, delta := range []time.Duration{4 * time.Second, 8 * time.Second, 16 * time.Second, 24 * time.Second} {
			curNow = curNow.Add(4 * time.Second)
			_ = delta
			ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		}
		if v1beta2Lists.Load() != 1 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected idle ticks within 30s to execute 0 extra LISTs, got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}

		// 3. Advancing past 30s triggers exactly one idle sweep on v1beta2 only.
		curNow = curNow.Add(15 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if v1beta2Lists.Load() != 2 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected v1beta2Lists=2 v1beta1Lists=0 past 30s idle throttle, got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}

		// 4. Placing a new hold immediately invalidates the idle throttle even 4s after the last idle scan.
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-throttle", "namespace": "ml"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		if _, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Create(ctx, lq, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		curNow = curNow.Add(4 * time.Second)
		dm := desiredMigration{
			Namespace:    "ml",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-throttle"},
		}
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)

		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if v1beta2Lists.Load() != 3 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected new hold to invalidate idle throttle immediately (want v1beta2=3, v1beta1=0), got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}

		// While hold is active (anyPendingOrFailed=true), 4s reconcile ticks continue scanning without throttling.
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if v1beta2Lists.Load() != 4 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected active hold scan not to be throttled (want v1beta2=4, v1beta1=0), got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}

		// Expire the hold, release it, and confirm idle throttling resumes on the next 4s tick.
		curNow = curNow.Add(50 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		gotLQ, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-throttle", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sp, _, _ := unstructured.NestedString(gotLQ.Object, "spec", "stopPolicy"); sp != "None" {
			t.Fatalf("expected expired hold released back to None, got %q", sp)
		}
		if v1beta2Lists.Load() != 5 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected v1beta2Lists=5 v1beta1Lists=0 after hold release, got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if v1beta2Lists.Load() != 5 || v1beta1Lists.Load() != 0 {
			t.Fatalf("expected idle throttle to resume after all holds released, got v1beta2=%d v1beta1=%d",
				v1beta2Lists.Load(), v1beta1Lists.Load())
		}
	})

	t.Run("falls_back_to_v1beta1_when_v1beta2_not_found", func(t *testing.T) {
		lqV1B1 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta1",
				"kind":       "LocalQueue",
				"metadata": map[string]interface{}{
					"name":      "lq-legacy",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						annStockoutHoldUntil:      curNow.Add(-1 * time.Minute).Format(time.RFC3339),
						annStockoutPrevStopPolicy: "None",
					},
				},
				"spec": map[string]interface{}{"stopPolicy": "Hold"},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lqV1B1)
		dyn.PrependReactor("list", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetResource().Version == "v1beta2" {
				return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "localqueues"}, "")
			}
			return false, nil, nil
		})
		ctrl := &Controller{
			dynClient:                     dyn,
			multiKueueStockoutHoldEnabled: true,
			nowFn:                         getNow,
			log:                           logr.Discard(),
		}
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		gotLQ, err := dyn.Resource(kueueLocalQueueV1Beta1GVR).Namespace("ml").Get(ctx, "lq-legacy", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sp, _, _ := unstructured.NestedString(gotLQ.Object, "spec", "stopPolicy"); sp != "None" {
			t.Fatalf("expected v1beta1 fallback to release expired hold to None, got %q", sp)
		}
	})

	t.Run("consistent_linearizable_list_after_invalidation_then_throttled_watch_cache_scans", func(t *testing.T) {
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-consistent", "namespace": "ml"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		baseDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lq)
		recDyn := &recordingListRVClient{Interface: baseDyn}
		ctrl := &Controller{
			dynClient:                         recDyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    10 * time.Second,
			multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             getNow,
			log:                               logr.Discard(),
		}

		// 1. Leader election startup calls invalidateStockoutHoldIdleScan(): first scan MUST use RV "" (consistent).
		ctrl.invalidateStockoutHoldIdleScan()
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{""}) {
			t.Fatalf("expected first scan after invalidateStockoutHoldIdleScan to use consistent RV \"\", got %#v", got)
		}

		// 2. Subsequent idle 4s ticks within 30s are throttled (0 extra LISTs).
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); len(got) != 1 {
			t.Fatalf("expected 4s tick after empty consistent scan to be throttled, got RVs=%#v", got)
		}

		// 3. Past 30s idle interval, periodic idle scan drops back to watch-cache RV "0".
		curNow = curNow.Add(31 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0"}) {
			t.Fatalf("expected post-30s idle scan to use watch-cache RV \"0\", got %#v", got)
		}

		// 4. Placing a short 10s hold calls invalidateStockoutHoldIdleScan(): same-pass scan MUST use RV ""
		// so a lagging watch cache cannot miss the hold and arm the 30s throttle.
		dm := desiredMigration{
			Namespace:    "ml",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-consistent"},
		}
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0", ""}) {
			t.Fatalf("expected same-pass scan after hold placement to use consistent RV \"\", got %#v", got)
		}

		// Hold is still active at T+4s (10s hold), so scan is not throttled and remains consistent until idle.
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0", "", ""}) {
			t.Fatalf("expected active-hold scan at T+4s to continue scanning with RV \"\", got %#v", got)
		}

		// Advance past 10s hold expiry (T+11s): hold releases cleanly and arms idle throttle.
		curNow = curNow.Add(7 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		gotLQ, err := baseDyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-consistent", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if sp, _, _ := unstructured.NestedString(gotLQ.Object, "spec", "stopPolicy"); sp != "None" {
			t.Fatalf("expected 10s hold to release on time back to None, got %q", sp)
		}
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0", "", "", ""}) {
			t.Fatalf("expected release scan to use RV \"\", got %#v", got)
		}

		// Next 4s tick is throttled, and next >30s idle tick returns to watch-cache RV "0".
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); len(got) != 5 {
			t.Fatalf("expected 4s tick after hold release to be throttled, got RVs=%#v", got)
		}
		curNow = curNow.Add(31 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0", "", "", "", "0"}) {
			t.Fatalf("expected idle scan 35s after release to use watch-cache RV \"0\", got %#v", got)
		}

		// 5. Concurrent invalidation during an in-flight scan must NOT clear stockoutHoldNeedConsistentScan
		// or arm the idle throttle; the next 4s tick must immediately run a consistent RV "" scan.
		var injectInvalidation atomic.Bool
		injectInvalidation.Store(true)
		baseDyn.PrependReactor("list", "localqueues", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if injectInvalidation.CompareAndSwap(true, false) {
				ctrl.invalidateStockoutHoldIdleScan()
			}
			return false, nil, nil
		})
		curNow = curNow.Add(31 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		curNow = curNow.Add(4 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		if got := recDyn.snapshotRVs(); !slices.Equal(got, []string{"", "0", "", "", "", "0", "0", ""}) {
			t.Fatalf("expected concurrent invalidation mid-scan to force immediate consistent RV \"\" scan on next tick, got %#v", got)
		}
	})
}

type recordingListRVClient struct {
	dynamic.Interface
	mu  sync.Mutex
	rvs []string
}

func (r *recordingListRVClient) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &recordingListRVNamespaceable{
		NamespaceableResourceInterface: r.Interface.Resource(resource),
		parent:                         r,
	}
}

func (r *recordingListRVClient) record(rv string) {
	r.mu.Lock()
	r.rvs = append(r.rvs, rv)
	r.mu.Unlock()
}

func (r *recordingListRVClient) snapshotRVs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.rvs))
	copy(out, r.rvs)
	return out
}

type recordingListRVNamespaceable struct {
	dynamic.NamespaceableResourceInterface
	parent *recordingListRVClient
}

func (n *recordingListRVNamespaceable) Namespace(ns string) dynamic.ResourceInterface {
	return &recordingListRVResource{
		ResourceInterface: n.NamespaceableResourceInterface.Namespace(ns),
		parent:            n.parent,
	}
}

func (n *recordingListRVNamespaceable) List(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	n.parent.record(opts.ResourceVersion)
	return n.NamespaceableResourceInterface.List(ctx, opts)
}

type recordingListRVResource struct {
	dynamic.ResourceInterface
	parent *recordingListRVClient
}

func (r *recordingListRVResource) List(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	r.parent.record(opts.ResourceVersion)
	return r.ResourceInterface.List(ctx, opts)
}
