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
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestReadoptedPodMarkerCleanupAndDisownHardening(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 8, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	t.Run("re-adopted manualSelector Pod clears disown markers, restores enabled, allows warm restore, and survives mid-capture disown across controller and proxy", func(t *testing.T) {
		for _, disownViaProxy := range []bool{false, true} {
			const jobName, podName = "readopt-ms", "readopt-ms-0"
			nodeObj := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "gke-spot-node-b"},
				Status: corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				},
			}
			k8s := k8sfake.NewSimpleClientset(nodeObj, pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
			sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName}, pendingRecreateRelaxStatus())
			sm.SetOwnerReferences([]metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: jobName, UID: types.UID("uid-job-" + jobName),
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
			rec := &gate1bRecorder{}
			rec.attach(k8s, dyn)

			var phase2Done, readopted atomic.Bool
			k8s.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod); !slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer) {
					phase2Done.Store(true)
				}
				return false, nil, nil
			})
			k8s.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
				if !phase2Done.Load() || readopted.Load() || action.(k8stesting.GetAction).GetName() != podName {
					return false, nil, nil
				}
				obj, err := k8s.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), gate1bNS, podName)
				if err != nil {
					return false, nil, nil
				}
				p := obj.(*corev1.Pod).DeepCopy()
				p.OwnerReferences = []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: jobName, UID: types.UID("uid-job-" + jobName),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}}
				p.Finalizers = append(p.Finalizers, workload.JobTrackingFinalizer)
				p.Labels[workload.LabelBatchJobName] = jobName
				_ = k8s.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), p, gate1bNS)
				readopted.Store(true)
				return false, nil, nil
			})

			ctrl := newPendingRecreateController(k8s, dyn, now)
			dm := pendingRecreateDM(jobName, workload.KindJob)
			ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
			if !readopted.Load() {
				t.Fatalf("fixture must re-adopt")
			}

			// Immediately after re-adoption detection, markers must already be stripped and enabled restored.
			afterReadopt, err := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			for _, ann := range []string{workload.AnnotationDisownedReason, workload.AnnotationDisownedOnPreemption, workload.AnnotationOriginalMigration} {
				if got := afterReadopt.Annotations[ann]; got != "" {
					t.Fatalf("expected %s stripped from re-adopted Pod, got %q", ann, got)
				}
			}
			if afterReadopt.Labels[labelEnabled] != "true" {
				t.Fatalf("expected %s=true restored on re-adopted Pod, got labels %v", labelEnabled, afterReadopt.Labels)
			}
			if afterReadopt.ResourceVersion == "" {
				t.Fatalf("expected non-empty ResourceVersion on RV-preconditioned update")
			}

			// Re-adopted Pod binds to a node and claims warm restore targetNode via proxy: must NOT be rejected as disowned!
			boundPod := afterReadopt.DeepCopy()
			boundPod.Spec.NodeName = "gke-spot-node-b"
			boundPod.Status = corev1.PodStatus{Phase: corev1.PodRunning}
			if _, err := k8s.CoreV1().Pods(gate1bNS).Update(ctx, boundPod, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if skipped, cErr := ctrl.claimRestoreTargetScoped(ctx, "gke-spot-node-b", gate1bNS, podName, string(boundPod.UID), jobName); cErr != nil || skipped {
				t.Fatalf("warm-restore claimRestoreTargetScoped must succeed on re-adopted Pod, got skipped=%v err=%v", skipped, cErr)
			}

			// Next reconcile settles Kept and clears the intent immediately (even before backoff expires).
			ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
			if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
				t.Fatalf("expected intent cleared after Kept, got %q", uid)
			}

			// Even if a stale disowned-reason were manually injected before preemption disown, both controller
			// and proxy preemption disown paths strip it.
			cur, _ := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
			withStale := cur.DeepCopy()
			if withStale.Annotations == nil {
				withStale.Annotations = map[string]string{}
			}
			withStale.Annotations[workload.AnnotationDisownedReason] = workload.DisownedReasonStuckPendingRecreate
			if _, err := k8s.CoreV1().Pods(gate1bNS).Update(ctx, withStale, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}

			if disownViaProxy {
				if skipped, dErr := ctrl.disownPodScoped(ctx, "gke-spot-node-b", gate1bNS, podName, string(cur.UID), false); dErr != nil || skipped {
					t.Fatalf("disownPodScoped failed: skipped=%v err=%v", skipped, dErr)
				}
			} else {
				if ok, _, _ := ctrl.disownPodMetadataOnly(ctx, gate1bNS, podName, cur.UID, false); !ok {
					t.Fatalf("disownPodMetadataOnly failed")
				}
			}
			disowned, _ := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
			if got := disowned.Annotations[workload.AnnotationDisownedReason]; got != "" {
				t.Fatalf("proxy=%v: preemption disown must clear %s, got %q", disownViaProxy, workload.AnnotationDisownedReason, got)
			}
			ctrl.sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
			if pendingRecreatePodGone(t, k8s, podName) {
				t.Fatalf("proxy=%v: sweep deleted mid-capture Pod", disownViaProxy)
			}
		}
	})

	t.Run("concurrent mid-capture disown during Phase 1 Conflict returns Kept without stamping stuck-pending-recreate", func(t *testing.T) {
		const jobName, podName = "incompat-race", "incompat-race-0"
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateIncompatJobPod(jobName, podName, pendingRecreateUnschedulable(now, 5*time.Minute)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName, "fallbackPolicy": workload.FallbackColdRestart}, pendingRecreateIncompatStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)

		var injectedConflict atomic.Bool
		k8s.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
			if upd.Annotations[workload.AnnotationDisownedReason] == workload.DisownedReasonStuckPendingRecreate && injectedConflict.CompareAndSwap(false, true) {
				// Simulate agent mid-capture preemption disown winning the race against Phase 1!
				obj, err := k8s.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), gate1bNS, podName)
				if err == nil {
					p := obj.(*corev1.Pod).DeepCopy()
					p.Spec.NodeName = "gke-spot-node-b"
					p.Status = corev1.PodStatus{Phase: corev1.PodRunning}
					p.OwnerReferences = nil
					p.Labels[workload.LabelMigration] = jobName
					delete(p.Labels, labelEnabled)
					delete(p.Labels, workload.LabelBatchJobName)
					p.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
					delete(p.Annotations, workload.AnnotationDisownedReason)
					_ = k8s.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), p, gate1bNS)
				}
				return true, nil, apierrors.NewConflict(corev1.Resource("pods"), podName, fmt.Errorf("concurrent agent mid-capture disown"))
			}
			return false, nil, nil
		})

		ctrl := newPendingRecreateController(k8s, dyn, now)
		dm := pendingRecreateDM(jobName, workload.KindJob)
		ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
		if !injectedConflict.Load() {
			t.Fatalf("fixture must trigger Phase 1 Conflict")
		}
		if pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("concurrently agent-disowned mid-capture Pod must NOT be deleted")
		}
		livePod, err := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := livePod.Annotations[workload.AnnotationDisownedReason]; got != "" {
			t.Fatalf("expected %s NOT stamped onto agent-disowned Pod, got %q", workload.AnnotationDisownedReason, got)
		}
		if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
			t.Fatalf("expected intent cleared as Kept, got %q", uid)
		}
	})

	t.Run("bound Pods always use default nil GracePeriodSeconds and sweep skips activePod or mid-capture Running Pods", func(t *testing.T) {
		const jobName, podName = "bound-grace", "bound-grace-0"
		orphan := pendingRecreateDisownedOrphan(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second))
		// Listed as unscheduled, but bound on live Get before delete!
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), orphan)
		rec := &gate1bRecorder{}
		rec.attach(k8s, nil)
		k8s.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.(k8stesting.GetAction).GetName() != podName {
				return false, nil, nil
			}
			obj, err := k8s.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), gate1bNS, podName)
			if err != nil {
				return true, nil, err
			}
			b := obj.(*corev1.Pod).DeepCopy()
			b.Spec.NodeName = "gke-spot-node-b"
			b.Status = corev1.PodStatus{Phase: corev1.PodRunning}
			return true, b, nil
		})
		newPendingRecreateController(k8s, nil, now).sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
		var sawDelete bool
		for _, w := range rec.apiWrites() {
			if w.verb == "delete" && w.resource == "pods" {
				sawDelete = true
				if w.delOpts.GracePeriodSeconds != nil {
					t.Fatalf("bound Pod must use nil default GracePeriodSeconds (never 0), got %d", *w.delOpts.GracePeriodSeconds)
				}
			}
		}
		if !sawDelete {
			t.Fatalf("expected bound disowned orphan deleted with default grace")
		}

		// Defense-in-depth: sweep skips activePod and Running Pods during inProgressSnapshotID.
		for _, tc := range []struct {
			name   string
			status map[string]interface{}
		}{
			{name: "activePod", status: map[string]interface{}{"phase": "Running", "activePod": podName}},
			{name: "inProgressSnapshotID", status: map[string]interface{}{"phase": "Snapshotting", "inProgressSnapshotID": "abcd-snap-inprog"}},
		} {
			protectedPod := pendingRecreateDisownedOrphan(jobName, podName, corev1.PodStatus{Phase: corev1.PodRunning})
			protectedPod.Spec.NodeName = "gke-spot-node-b"
			k8sProt := k8sfake.NewSimpleClientset(protectedPod)
			smProt := pendingRecreateHibernaut(jobName, workload.KindJob, nil, tc.status)
			dynProt := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smProt)
			newPendingRecreateController(k8sProt, dynProt, now).sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
			if pendingRecreatePodGone(t, k8sProt, podName) {
				t.Fatalf("%s: sweep must skip protected Pod", tc.name)
			}
		}
	})

	t.Run("exponential backoff on pendingRecreate retries, Warning Event, IncompatibleAccel staleness bound, and single-LIST unsynced sweep", func(t *testing.T) {
		const jobName, podName = "backoff-job", "backoff-job-0"
		curNow := now
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 45*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName}, pendingRecreateRelaxStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		k8s.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(fmt.Errorf("transient apiserver outage"))
		})

		ctrl := &Controller{
			clientset:                       k8s,
			dynClient:                       dyn,
			antiAffinityRelaxAfter:          30 * time.Second,
			incompatibleAccelPendingTimeout: 3 * time.Minute,
			nowFn:                           func() time.Time { return curNow },
			log:                             logr.Discard(),
		}
		dm := pendingRecreateDM(jobName, workload.KindJob)

		// Attempt 1 at t=0 fails -> sets 2s backoff.
		ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		var podGetCount atomic.Int32
		k8s.PrependReactor("get", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			podGetCount.Add(1)
			return false, nil, nil
		})
		// At t+1s (within 2s backoff): must skip removeStuckPendingReplacementPod (0 live Pod Gets).
		curNow = curNow.Add(time.Second)
		ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
		if got := podGetCount.Load(); got != 0 {
			t.Fatalf("expected 0 live Pod Gets while in 2s backoff, got %d", got)
		}
		// Attempt 2 at t=2s fails -> sets 4s backoff.
		curNow = curNow.Add(time.Second)
		ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
		if podGetCount.Load() == 0 {
			t.Fatalf("expected retry #2 to run once 2s backoff elapsed")
		}
		podGetCount.Store(0)
		// At t=4s (within 4s backoff until t=6s): skipped.
		curNow = curNow.Add(2 * time.Second)
		ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
		if got := podGetCount.Load(); got != 0 {
			t.Fatalf("expected 0 live Pod Gets while in 4s backoff, got %d", got)
		}
		// Attempt 3 at t=6s fails -> emits Warning PendingPodRecreateRetrying!
		curNow = curNow.Add(2 * time.Second)
		ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
		if !slices.Contains(rec.eventReasons(), "Warning/"+events.ReasonPendingPodRecreateRetrying) {
			t.Fatalf("expected Warning/%s after %d failed attempts, got %v", events.ReasonPendingPodRecreateRetrying, pendingRecreateWarnAfterFailures, rec.eventReasons())
		}

		// IncompatibleAccel staleness bound: a Pod Running > 10m (or after lastSnapshotID advanced) is Kept, not killed!
		longRunning := pendingRecreateIncompatJobPod("stale-incompat", "stale-incompat-0", corev1.PodStatus{
			Phase:     corev1.PodRunning,
			StartTime: &metav1.Time{Time: curNow.Add(-15 * time.Minute)},
		})
		longRunning.Spec.NodeName = "gke-spot-node-b"
		k8sStale := k8sfake.NewSimpleClientset(pendingRecreateJob("stale-incompat"), longRunning)
		smStale := pendingRecreateHibernaut("stale-incompat", workload.KindJob, nil, map[string]interface{}{
			"phase":                 "Migrating (ColdRestart)",
			"pendingRecreatePodUID": string(longRunning.UID),
			"pendingRecreateReason": pendingRecreateReasonIncompatibleAccel,
		})
		dynStale := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smStale)
		ctrlStale := newPendingRecreateController(k8sStale, dynStale, curNow)
		ctrlStale.checkPendingIncompatibleAcceleratorFallback(ctx, smStale, pendingRecreateDM("stale-incompat", workload.KindJob))
		if pendingRecreatePodGone(t, k8sStale, longRunning.Name) {
			t.Fatalf("IncompatibleAccel retry must NOT kill an owned Pod that has been Running > 10m")
		}
		if uid, _ := pendingRecreateIntentHelper(t, dynStale, "stale-incompat"); uid != "" {
			t.Fatalf("expected stale IncompatibleAccel intent cleared, got %q", uid)
		}

		// Unsynced sweep in reconcileWorkloads: 3 Hibernauts in 1 namespace issue only 1 migration-selector Pod LIST!
		j1, j2, j3 := pendingRecreateJob("sweep-j1"), pendingRecreateJob("sweep-j2"), pendingRecreateJob("sweep-j3")
		j1.Labels = map[string]string{labelEnabled: "true"}
		j2.Labels = map[string]string{labelEnabled: "true"}
		j3.Labels = map[string]string{labelEnabled: "true"}
		k8sList := k8sfake.NewSimpleClientset(j1, j2, j3)
		dynList := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds,
			pendingRecreateHibernaut("sweep-j1", workload.KindJob, map[string]interface{}{"workloadName": "sweep-j1"}, map[string]interface{}{"phase": "Running"}),
			pendingRecreateHibernaut("sweep-j2", workload.KindJob, map[string]interface{}{"workloadName": "sweep-j2"}, map[string]interface{}{"phase": "Running"}),
			pendingRecreateHibernaut("sweep-j3", workload.KindJob, map[string]interface{}{"workloadName": "sweep-j3"}, map[string]interface{}{"phase": "Running"}),
		)
		var migListCalls atomic.Int32
		k8sList.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			la := action.(k8stesting.ListAction)
			if strings.Contains(la.GetListRestrictions().Labels.String(), workload.LabelMigration) {
				migListCalls.Add(1)
			}
			return false, nil, nil
		})
		newPendingRecreateController(k8sList, dynList, curNow).reconcileWorkloads(ctx)
		if got := migListCalls.Load(); got != 1 {
			t.Fatalf("expected exactly 1 migration-label Pod LIST across 3 Hibernauts in one namespace when unsynced, got %d", got)
		}
	})
}

func TestCompletionGCOrderingAndNoFailedTTLFlip(t *testing.T) {
	t.Run("completion veto with recent lastRestoreFailureTime deletes WorkloadState and snapshots after backoff instead of flipping to protectFailed", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", map[string]interface{}{
			"lastRestoreFailureTime": time.Now().UTC().Add(-time.Hour).Format(time.RFC3339),
		})
		f.ctrl.recordCompletedParentTombstone(completionGCCompletedJob(f.jobUID))
		f.markDeletedByGarbageCollector(t)

		// Pass 1: WorkloadState delete fails with 503; phase=Completed is persisted and finalizer kept.
		f.failStateDeletes(true)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if !f.hasFinalizer(t) || f.state(t) == nil || !f.snapshotCommitted() {
			t.Fatalf("pass 1 must keep finalizer, WorkloadState, and snapshot on 503")
		}
		if phase, _, _ := unstructured.NestedString(f.live(t).Object, "status", "phase"); phase != "Completed" {
			t.Fatalf("expected phase=Completed persisted on pass 1, got %q", phase)
		}

		// Clear fault, wipe in-memory completion memo (simulating controller restart so only
		// status.phase=Completed remains), advance past 2s initial backoff, and run Pass 2:
		// must NOT flip to protectFailed=true!
		f.failStateDeletes(false)
		f.ctrl.completedWorkloadsMu.Lock()
		f.ctrl.completedWorkloads = nil
		f.ctrl.completedWorkloadsMu.Unlock()
		f.now = f.now.Add(defaultGCInitialBackoff)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s removed once WorkloadState and snapshot were deleted", gcFinalizer)
		}
	})

	t.Run("reconcileWorkloads completed-workload GC deletes WorkloadState strictly before snapshots", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil, completionGCCompletedJob("uid-job-"+gate3JobName))
		// 1. When WorkloadState delete fails in reconcileWorkloads, snapshots MUST NOT be deleted yet,
		// and status.lastSnapshotID must remain populated so the retry can still delete them!
		f.failStateDeletes(true)
		f.ctrl.reconcileWorkloads(f.ctx)
		if f.state(t) == nil || !f.snapshotCommitted() {
			t.Fatalf("reconcileWorkloads must NOT delete snapshots before WorkloadState delete succeeds (state=%v committed=%v)", f.state(t) != nil, f.snapshotCommitted())
		}
		if gotSnap, _, _ := unstructured.NestedString(f.live(t).Object, "status", "lastSnapshotID"); gotSnap != f.snapID {
			t.Fatalf("expected status.lastSnapshotID=%q retained while GC failed, got %q", f.snapID, gotSnap)
		}

		// 2. Record DELETE order when GCS recovers: state.json must be deleted BEFORE gcs-index.json!
		var deletedObjects []string
		var delMu sync.Mutex
		f.failStateDeletes(false)
		f.gcsSrv.setBeforeDelete(func(_, object string) {
			delMu.Lock()
			deletedObjects = append(deletedObjects, object)
			delMu.Unlock()
		})
		// Within 2s GC backoff, reconcileWorkloads + reconcileHibernautsAndGC must NOT retry or spam status updates!
		var statusUpdatesInBackoff atomic.Int32
		f.dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				statusUpdatesInBackoff.Add(1)
			}
			return false, nil, nil
		})
		for i := 0; i < 3; i++ {
			f.now = f.now.Add(100 * time.Millisecond)
			f.ctrl.reconcileWorkloads(f.ctx)
			f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{gate3NS + "/" + f.smName: true})
		}
		if got := statusUpdatesInBackoff.Load(); got != 0 {
			t.Fatalf("expected 0 self-waking Hibernaut/status updates during completed-GC backoff, got %d", got)
		}
		delMu.Lock()
		earlyDeletes := len(deletedObjects)
		delMu.Unlock()
		if earlyDeletes != 0 {
			t.Fatalf("expected 0 GCS deletes while within 2s completed-GC backoff, got %d", earlyDeletes)
		}
		f.now = f.now.Add(defaultGCInitialBackoff)
		f.ctrl.reconcileWorkloads(f.ctx)
		f.assertGarbageCollected(t)
		delMu.Lock()
		order := slices.Clone(deletedObjects)
		delMu.Unlock()
		if len(order) < 2 || !strings.HasSuffix(order[0], "/state.json") {
			t.Fatalf("expected WorkloadState (/state.json) deleted first in reconcileWorkloads completion GC, got delete order %v", order)
		}
	})
}

func TestPeerAllowedBucketsBackoffAndMaxRetryAge(t *testing.T) {
	t.Run("peer allowedBuckets are strictly read-only during GC (zero list/delete requests) and finalizer drops on Pass 1", func(t *testing.T) {
		const peer = "peer-ro-bkt"
		t.Setenv("GCS_ALLOWED_BUCKETS", peer)
		f := newCompletionGCFixture(t, "Running", nil)
		peerSnap := "beef-snap-peer-ro-1"
		seedCommittedSnapshotInFakeGCS(t, f.gcs.WithBucket(peer), gate3NS, peerSnap, "trainer")
		sm := f.live(t)
		_ = unstructured.SetNestedField(sm.Object, peerSnap, "status", "previousSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, peer, "status", "previousSnapshotBucket")
		if _, err := f.dyn.Resource(hibernautGVR).Namespace(gate3NS).UpdateStatus(f.ctx, sm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		f.markDeletedByGarbageCollector(t)
		var peerHits atomic.Int32
		f.gcsSrv.setFault(func(r *http.Request, bucket, object string) int {
			if bucket == peer {
				peerHits.Add(1)
				return http.StatusForbidden
			}
			return 0
		})

		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s removed on Pass 1 without touching peer bucket", gcFinalizer)
		}
		if got := peerHits.Load(); got != 0 {
			t.Fatalf("expected 0 HTTP requests against read-only peer bucket %s during GC, got %d", peer, got)
		}
		if !f.gcsSrv.hasSnapshotIndex(peer, f.gcs.Prefix, gate3NS, peerSnap, "trainer") {
			t.Fatalf("expected peer snapshot %s in read-only peer bucket %s to remain untouched", peerSnap, peer)
		}
	})

	t.Run("peer 403 never masks an owned-bucket error, exponential backoff throttles retries, and maxRetryAge releases finalizer with GCSCleanupIncomplete", func(t *testing.T) {
		const peer = "peer-ro-bkt-2"
		t.Setenv("GCS_ALLOWED_BUCKETS", peer)
		t.Setenv("HIBERNAUT_GC_MAX_RETRY_AGE", "10s")
		f := newCompletionGCFixture(t, "Running", nil)
		rec := &gate1bRecorder{}
		rec.attach(f.k8s, f.dyn)
		f.markDeletedByGarbageCollector(t)

		var ownedDeleteAttempts atomic.Int32
		f.gcsSrv.setFault(func(r *http.Request, bucket, object string) int {
			if r.Method == http.MethodDelete && bucket == peer {
				return http.StatusForbidden
			}
			if r.Method == http.MethodDelete && bucket == gate3Bucket && strings.Contains(object, f.snapID) {
				ownedDeleteAttempts.Add(1)
				return http.StatusInternalServerError
			}
			return 0
		})

		// Pass 1 at t=0: WorkloadState deleted, owned snapshot returns 500 -> finalizer retained, 2s backoff set.
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if !f.hasFinalizer(t) {
			t.Fatalf("expected finalizer retained when owned bucket returns 500 (even while peer returns 403)")
		}
		if f.state(t) != nil {
			t.Fatalf("expected WorkloadState deleted first")
		}

		// At t=1s (within 2s backoff): 0 new owned-bucket delete attempts!
		ownedDeleteAttempts.Store(0)
		f.now = f.now.Add(time.Second)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if got := ownedDeleteAttempts.Load(); got != 0 {
			t.Fatalf("expected 0 GCS delete attempts while within 2s GC backoff, got %d", got)
		}

		// At t=2s: retry #2 runs, fails, sets 4s backoff (nextRetry=t+6s).
		f.now = f.now.Add(time.Second)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if ownedDeleteAttempts.Load() == 0 || !f.hasFinalizer(t) {
			t.Fatalf("expected retry #2 at t=2s to run and still retain finalizer")
		}

		// Advance to t=10s (>= HIBERNAUT_GC_MAX_RETRY_AGE=10s): final attempt runs, emits Warning
		// GCSCleanupIncomplete with exact gs:// paths, and releases the finalizer!
		f.now = f.now.Add(8 * time.Second)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s released after HIBERNAUT_GC_MAX_RETRY_AGE elapsed", gcFinalizer)
		}
		var incompleteMsg string
		for _, w := range rec.writes {
			if w.event != nil && w.event.Reason == events.ReasonGCSCleanupIncomplete {
				incompleteMsg = w.event.Message
				break
			}
		}
		if incompleteMsg == "" {
			t.Fatalf("expected Warning/%s Event, got %v", events.ReasonGCSCleanupIncomplete, rec.eventReasons())
		}
		wantStateURI := f.gcs.WorkloadStateURI(f.key)
		wantSnapURI := f.gcs.WithNamespace(gate3NS).SnapshotPrefixURI(f.snapID)
		if wantStateURI == "" || wantSnapURI == "" || !strings.Contains(incompleteMsg, wantStateURI) || !strings.Contains(incompleteMsg, wantSnapURI) {
			t.Fatalf("expected GCSCleanupIncomplete message to list [%s, %s], got %q", wantStateURI, wantSnapURI, incompleteMsg)
		}

		// Once CR disappears from apiserver, gcRetryBackoff map is pruned empty.
		_ = f.dyn.Resource(hibernautGVR).Namespace(gate3NS).Delete(f.ctx, f.smName, metav1.DeleteOptions{})
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.ctrl.gcRetryMu.Lock()
		rem := len(f.ctrl.gcRetryBackoff)
		f.ctrl.gcRetryMu.Unlock()
		if rem != 0 {
			t.Fatalf("expected gcRetryBackoff pruned empty once UID disappeared, got %d entries", rem)
		}
	})
}

func TestLeaderPassMuContextCancelUIDMemoAndWebhookHydrationBudget(t *testing.T) {
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	now := time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC)

	t.Run("leader passMu prevents concurrent reconcileLoop passes and ctx.Err stops loops immediately", func(t *testing.T) {
		job := pendingRecreateJob("overlap-job")
		job.Labels = map[string]string{labelEnabled: "true"}
		o1 := pendingRecreateDisownedOrphan("overlap-job", "overlap-0", pendingRecreateUnschedulable(now, 40*time.Second))
		o2 := pendingRecreateDisownedOrphan("overlap-job", "overlap-1", pendingRecreateUnschedulable(now, 40*time.Second))
		k8s := k8sfake.NewSimpleClientset(job, o1, o2)
		sm := pendingRecreateHibernaut("overlap-job", workload.KindJob, map[string]interface{}{"workloadName": "overlap-job"}, map[string]interface{}{
			"phase":          "Running",
			"lastSnapshotID": "1234-snap-overlap",
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		gcsCli, _ := newFakeControllerGCS(t, "overlap-bkt", "hibernaut")
		ctrl := &Controller{
			clientset:       k8s,
			dynClient:       dyn,
			gcsClient:       gcsCli,
			localBucket:     "overlap-bkt",
			reconcileWakeCh: make(chan struct{}, 1),
			nowFn:           func() time.Time { return time.Now().UTC() },
			log:             logr.Discard(),
		}

		// 1. Overlapping reconcileLoop calls on rapid leader loss + re-acquisition in the same process:
		// passMu must serialize runPass so concurrent map writes never happen under -race.
		var inFlight, maxConcurrent atomic.Int32
		k8s.PrependReactor("list", "jobs", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxConcurrent.Load()
				if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			inFlight.Add(-1)
			return false, nil, nil
		})
		var wg sync.WaitGroup
		for term := 0; term < 3; term++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				termCtx, cancel := context.WithTimeout(context.Background(), 35*time.Millisecond)
				defer cancel()
				ctrl.reconcileLoop(termCtx, nil)
			}()
		}
		wg.Wait()
		if got := maxConcurrent.Load(); got > 1 {
			t.Fatalf("passMu regression: observed %d concurrent reconcile passes across leader terms", got)
		}

		// 2. Cancelled context stops sweepDisownedStuckPendingPods before starting items.
		// Use a fresh fake client and pods after wg.Wait so step 1's reconcile passes cannot delete them first.
		cancelJob := pendingRecreateJob("overlap-job")
		cancelJob.Labels = map[string]string{labelEnabled: "true"}
		co1 := pendingRecreateDisownedOrphan("overlap-job", "canceled-overlap-0", pendingRecreateUnschedulable(now, 40*time.Second))
		co2 := pendingRecreateDisownedOrphan("overlap-job", "canceled-overlap-1", pendingRecreateUnschedulable(now, 40*time.Second))
		cancelK8s := k8sfake.NewSimpleClientset(cancelJob, co1, co2)
		cancelSM := pendingRecreateHibernaut("overlap-job", workload.KindJob, map[string]interface{}{"workloadName": "overlap-job"}, map[string]interface{}{
			"phase":          "Running",
			"lastSnapshotID": "1234-snap-overlap",
		})
		cancelDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, cancelSM)
		cancelCtrl := &Controller{
			clientset: cancelK8s,
			dynClient: cancelDyn,
			nowFn:     func() time.Time { return now },
			log:       logr.Discard(),
		}
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		cancelCtrl.sweepDisownedStuckPendingPods(canceledCtx, gate1bNS, "overlap-job")
		if pendingRecreatePodGone(t, cancelK8s, "canceled-overlap-0") || pendingRecreatePodGone(t, cancelK8s, "canceled-overlap-1") {
			t.Fatalf("cancelled leader context must stop sweepDisownedStuckPendingPods before starting detached items")
		}
	})

	t.Run("UID-keyed completion memo preserves older completed UID when a recreated workload reuses the same name", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		// Incarnation 1 (f.jobUID) completed and was deleted.
		f.ctrl.recordCompletedParentTombstone(completionGCCompletedJob(f.jobUID))
		// Incarnation 2 reuses the exact same namespace/name with a new UID and is deleted while still running!
		recreatedRunning := completionGCRunningJob("uid-job-recreated-incarnation-2", 1)
		f.ctrl.recordCompletedParentTombstone(recreatedRunning)

		if !f.ctrl.completedWorkloadRemembered(workload.KindJob, gate3NS, gate3JobName, f.jobUID) {
			t.Fatalf("UID-keyed memo regression: newer incarnation's non-completed tombstone overwrote older incarnation %s's completion!", f.jobUID)
		}
		if f.ctrl.completedWorkloadRemembered(workload.KindJob, gate3NS, gate3JobName, recreatedRunning.UID) {
			t.Fatalf("newer non-completed incarnation must not be marked completed")
		}
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
	})

	t.Run("webhook JobSet candidate-key hydration does not starve second key on dangling first key under slow GCS", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, gcsSrv := newFakeControllerGCS(t, gate3Bucket, "hibernaut")
		gcsCli.RetryMaxAttempts = 1
		const jsName = "llama-js"
		smName := workload.ReplicaMigrationName(workload.KindJobSet, jsName, "workers", 0, 0)
		baseKey := "default/" + smName
		suffix := strings.TrimPrefix(smName, workload.SanitizeDNSName(jsName)+"-")
		secondKey := baseKey + "/" + suffix

		// First candidate key has a dangling WorkloadState (missing snapshot -> 404); second candidate
		// key has the real committed snapshot!
		danglingSnap := workload.FormatShardedSnapshotID("dangling-js", now.Add(-time.Hour))
		validSnap := workload.FormatShardedSnapshotID("valid-js", now.Add(-10*time.Minute))
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", validSnap, "trainer")
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     baseKey,
			Namespace:      "default",
			WorkloadKind:   workload.KindJobSet,
			WorkloadName:   jsName,
			ContainerName:  "trainer",
			LastSnapshotID: danglingSnap,
			SnapshotBucket: gate3Bucket,
			Phase:          "Migrating",
		}); err != nil {
			t.Fatal(err)
		}
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     secondKey,
			Namespace:      "default",
			WorkloadKind:   workload.KindJobSet,
			WorkloadName:   jsName,
			ContainerName:  "trainer",
			LastSnapshotID: validSnap,
			SnapshotBucket: gate3Bucket,
			Phase:          "Migrating",
		}); err != nil {
			t.Fatal(err)
		}

		// Inject 550ms latency per GCS request:
		// Hydration across both candidate keys needs 6 GETs (~3.3s < 5s webhookHydrationTimeout).
		// Without the fix, inline clearDanglingWorkloadState on the first key adds +4 requests
		// (+2.2s -> ~5.5s > 5s), starving the second candidate key with context.DeadlineExceeded!
		var webhookStateDeletes atomic.Int32
		gcsSrv.setFault(func(r *http.Request, _, object string) int {
			if r.Method == http.MethodDelete && strings.HasSuffix(object, "/state.json") {
				webhookStateDeletes.Add(1)
			}
			time.Sleep(550 * time.Millisecond)
			return 0
		})

		jsObj := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       workload.KindJobSet,
			"metadata": map[string]interface{}{
				"name":      jsName,
				"namespace": "default",
				"uid":       "uid-js-" + jsName,
				"labels":    map[string]interface{}{labelEnabled: "true", workload.LabelCrossCluster: "true"},
			},
		}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jsName + "-workers-0-0-abc",
				Namespace: "default",
				Labels: map[string]string{
					labelEnabled:                    "true",
					workload.LabelJobSetName:        jsName,
					workload.LabelReplicatedJobName: "workers",
					workload.LabelJobIndex:          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: jsName, UID: "uid-js-" + jsName,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
					},
				}},
			},
		}
		target, ok := workload.ResolvePodTarget(pod)
		if !ok {
			t.Fatalf("ResolvePodTarget failed")
		}
		k8s := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsObj)
		ctrl := &Controller{
			clientset:           k8s,
			dynClient:           dyn,
			webhookClientset:    k8s,
			webhookDynClient:    dyn,
			gcsClient:           gcsCli,
			localBucket:         gate3Bucket,
			stateBucketExplicit: true,
			storageURI:          "gs://" + gate3Bucket + "/hibernaut",
			nowFn:               func() time.Time { return now },
			log:                 logr.Discard(),
		}

		createdSM, err := ctrl.ensureHibernautFromPod(ctx, target, pod, false)
		gcsSrv.setFault(nil)
		if err != nil {
			t.Fatalf("webhook JobSet hydration starved by dangling first key: %v", err)
		}
		gotSnap, _, _ := unstructured.NestedString(createdSM.Object, "status", "lastSnapshotID")
		if gotSnap != validSnap {
			t.Fatalf("expected second candidate key snapshot %q hydrated, got %q", validSnap, gotSnap)
		}
		if got := webhookStateDeletes.Load(); got != 0 {
			t.Fatalf("webhook admission path must not spend budget deleting dangling WorkloadState inline, got %d deletes", got)
		}

		// Reconcile path (clearDangling=true) also defers clearDanglingWorkloadState until AFTER the
		// candidate-key loop on its own bounded timeout so secondKey hydrates within a tight 4s budget
		// AND the dangling first key is still cleaned up post-loop!
		gcsSrv.setFault(func(_ *http.Request, _, _ string) int {
			time.Sleep(450 * time.Millisecond)
			return 0
		})
		dm, err := ctrl.buildDesiredMigrationFromPod(ctx, target, pod)
		if err != nil {
			t.Fatal(err)
		}
		recHydrateCtx, recCancel := context.WithTimeout(ctx, 4*time.Second)
		_, _, recSnap, recErr := ctrl.buildHydratedHibernaut(recHydrateCtx, dm, false, true)
		recCancel()
		gcsSrv.setFault(nil)
		if recErr != nil || recSnap != validSnap {
			t.Fatalf("reconcile buildHydratedHibernaut starved second key: snap=%q err=%v", recSnap, recErr)
		}
		remBase, err := gcsCli.LoadWorkloadState(ctx, baseKey)
		if err != nil {
			t.Fatal(err)
		}
		if remBase != nil {
			t.Fatalf("expected reconcile post-loop clearDanglingWorkloadState to remove dangling first key %q, still got %+v", baseKey, remBase)
		}
	})
}

func TestReadoptDisownAndHydrationBudgetEdgeCases(t *testing.T) {
	t.Run("Pass 1 transient GC error with old deletionTimestamp retains finalizer and succeeds on retry", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		f.ctrl.recordCompletedParentTombstone(completionGCCompletedJob(f.jobUID))
		sm := f.live(t)
		oldDel := metav1.NewTime(f.now.Add(-65 * time.Minute))
		sm.SetDeletionTimestamp(&oldDel)
		if _, err := f.dyn.Resource(hibernautGVR).Namespace(gate3NS).Update(f.ctx, sm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var transientOnce atomic.Bool
		f.gcsSrv.setFault(func(r *http.Request, _, _ string) int {
			if r.Method == http.MethodDelete && transientOnce.CompareAndSwap(false, true) {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		f.ctrl.gcsClient.RetryMaxAttempts = 1

		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if !f.hasFinalizer(t) {
			t.Fatalf("Pass 1 must retain %s on first transient error even when deletionTimestamp is >1h old", gcFinalizer)
		}
		f.now = f.now.Add(defaultGCInitialBackoff)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s removed on Pass 2 once transient error recovered", gcFinalizer)
		}
	})

	t.Run("clearStaleDisownMarkersOnOwnedPod preserves explicit enabled=false and never enables uninjected Pods", func(t *testing.T) {
		ctx := context.Background()
		for _, tc := range []struct {
			name       string
			labels     map[string]string
			anns       map[string]string
			wantEnable string
			wantHasKey bool
		}{
			{
				name:       "explicit enabled=false uninjected",
				labels:     map[string]string{labelEnabled: "false", workload.LabelBatchJobName: "my-job"},
				anns:       map[string]string{workload.AnnotationOriginalMigration: "my-job"},
				wantEnable: "false",
				wantHasKey: true,
			},
			{
				name:       "explicit enabled=false even if injected=true",
				labels:     map[string]string{labelEnabled: "false", workload.LabelBatchJobName: "my-job"},
				anns:       map[string]string{"hibernaut.gke.io/injected": "true", workload.AnnotationOriginalMigration: "my-job"},
				wantEnable: "false",
				wantHasKey: true,
			},
			{
				name:       "missing enabled label on uninjected Pod stays absent",
				labels:     map[string]string{workload.LabelBatchJobName: "my-job"},
				anns:       map[string]string{workload.AnnotationOriginalMigration: "my-job"},
				wantEnable: "",
				wantHasKey: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "pod-0",
						Namespace:   gate1bNS,
						UID:         "uid-pod-0",
						Labels:      tc.labels,
						Annotations: tc.anns,
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "batch/v1", Kind: workload.KindJob, Name: "my-job", UID: types.UID("uid-job-my-job"),
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "c", Image: "img"}}},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				}
				k8s := k8sfake.NewSimpleClientset(pod)
				ctrl := &Controller{clientset: k8s, log: logr.Discard()}
				got := ctrl.clearStaleDisownMarkersOnOwnedPod(ctx, gate1bNS, "my-job", pod.Name, pod.UID, pod)
				val, hasKey := got.Labels[labelEnabled]
				if hasKey != tc.wantHasKey || val != tc.wantEnable {
					t.Fatalf("got label %s=(%q, present=%v), want (%q, present=%v)", labelEnabled, val, hasKey, tc.wantEnable, tc.wantHasKey)
				}
				if got.Annotations[workload.AnnotationOriginalMigration] != "" {
					t.Fatalf("expected stale disown marker stripped, got %v", got.Annotations)
				}
			})
		}
	})
}
