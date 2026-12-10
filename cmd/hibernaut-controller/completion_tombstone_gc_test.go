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
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// On a MultiKueue worker cluster the manager deletes the remote Job right
// after it completes. The completed-workload GC path and the preserve-for-MultiKueue-continuation
// path in reconcileHibernautsAndGC could both run for the same workload (eun1: snapshot GC'd,
// then state.json rewritten with a dangling lastSnapshotID) or only the preserve path ran (euw2:
// a completed run's snapshot and state.json retained for 7 days).

const (
	gate3NS       = "gate3-s3-rc12"
	gate3Bucket   = "gate3-bkt"
	gate3JobName  = "s3-mk-10m-complete-gc"
	gate3Prebuilt = "job-s3-mk-10m-complete-gc-vzbwg"
)

type gate3Fixture struct {
	ctx       context.Context
	now       time.Time
	crCreated time.Time
	gcs       *gcsstore.Client
	gcsSrv    *fakeCtrlGCSServer
	k8s       *k8sfake.Clientset
	dyn       *dynamicfake.FakeDynamicClient
	ctrl      *Controller
	smName    string
	key       string
	snapID    string
	jobUID    types.UID
	failNext  atomic.Int32 // remaining Hibernaut UpdateStatus calls to reject with a Conflict
	failAll   atomic.Bool  // reject every Hibernaut UpdateStatus with a Conflict
}

func completionGCCompletedJob(uid types.UID) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      gate3JobName,
			Namespace: gate3NS,
			UID:       uid,
			Labels: map[string]string{
				labelEnabled:                        "true",
				workload.LabelKueuePrebuiltWorkload: gate3Prebuilt,
			},
		},
		Spec: batchv1.JobSpec{
			Completions: ptr.To(int32(1)),
			Parallelism: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
		Status: batchv1.JobStatus{
			Succeeded:  1,
			Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}},
		},
	}
}

// completionGCRunningJob is the same Job before job-controller recorded its completion.
func completionGCRunningJob(uid types.UID, completions int32) *batchv1.Job {
	job := completionGCCompletedJob(uid)
	job.Spec.Completions = ptr.To(completions)
	job.Status = batchv1.JobStatus{}
	return job
}

func newCompletionGCFixture(t *testing.T, phase string, extraStatus map[string]interface{}, objs ...runtime.Object) *gate3Fixture {
	t.Helper()
	f := &gate3Fixture{
		ctx:    context.Background(),
		now:    time.Now().UTC(),
		jobUID: "uid-job-" + gate3JobName,
	}
	f.crCreated = f.now.Add(-time.Hour).Truncate(time.Second)
	f.smName = workload.ReplicaMigrationName(workload.KindJob, gate3JobName, "", 0, 0)
	f.key = workload.BuildLogicalKey(gate3NS, f.smName, "", "")
	f.snapID = workload.FormatShardedSnapshotID(gate3JobName+"-1", f.now.Add(-10*time.Minute))
	f.gcs, f.gcsSrv = newFakeControllerGCS(t, gate3Bucket, "hibernaut")
	f.gcs.RetryMaxAttempts = 2
	f.gcs.RetryBaseDelay = time.Millisecond
	f.gcs.RetryMaxDelay = 2 * time.Millisecond
	seedCommittedSnapshotInFakeGCS(t, f.gcs, gate3NS, f.snapID, "trainer")
	if err := f.gcs.SaveWorkloadState(f.ctx, gcsstore.WorkloadState{
		LogicalKey:           f.key,
		Namespace:            gate3NS,
		WorkloadKind:         workload.KindJob,
		WorkloadName:         gate3JobName,
		ContainerName:        "trainer",
		PrebuiltWorkloadName: gate3Prebuilt,
		LastSnapshotID:       f.snapID,
		SnapshotBucket:       gate3Bucket,
		Phase:                "Migrating",
		PreemptionCount:      1,
	}); err != nil {
		t.Fatalf("seed WorkloadState: %v", err)
	}

	status := map[string]interface{}{
		"phase":          phase,
		"lastSnapshotID": f.snapID,
		"snapshotBucket": gate3Bucket,
		"containerName":  "trainer",
	}
	for k, v := range extraStatus {
		status[k] = v
	}
	sm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]interface{}{
			"name":              f.smName,
			"namespace":         gate3NS,
			"uid":               "uid-sm-" + f.smName,
			"creationTimestamp": f.crCreated.Format(time.RFC3339),
			"finalizers":        []interface{}{gcFinalizer},
			"labels":            map[string]interface{}{workload.LabelKueuePrebuiltWorkload: gate3Prebuilt},
			"ownerReferences": []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1", "kind": workload.KindJob, "name": gate3JobName,
				"uid": string(f.jobUID), "controller": true,
			}},
		},
		"spec": map[string]interface{}{
			"workloadKind":         workload.KindJob,
			"workloadName":         gate3JobName,
			"logicalKey":           f.key,
			"prebuiltWorkloadName": gate3Prebuilt,
		},
		"status": status,
	}}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	f.k8s = k8sfake.NewSimpleClientset(objs...)
	f.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	f.dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		if f.failAll.Load() || f.failNext.Add(-1) >= 0 {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), f.smName,
				fmt.Errorf("the object has been modified: kube-controller-manager garbage collector marked it for deletion"))
		}
		return false, nil, nil
	})
	f.ctrl = f.newController()
	return f
}

// newController returns a fresh Controller over the fixture's clients, as after a restart
// or leader handover (no in-memory completion signals).
func (f *gate3Fixture) newController() *Controller {
	return &Controller{
		clientset:           f.k8s,
		dynClient:           f.dyn,
		gcsClient:           f.gcs,
		localBucket:         gate3Bucket,
		stateBucketExplicit: true,
		storageURI:          "gs://" + gate3Bucket + "/hibernaut",
		orphanSweepGraceSec: 3600,
		nowFn:               func() time.Time { return f.now },
		log:                 logr.Discard(),
	}
}

func (f *gate3Fixture) live(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	sm, err := f.dyn.Resource(hibernautGVR).Namespace(gate3NS).Get(f.ctx, f.smName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut: %v", err)
	}
	return sm
}

// markDeletedByGarbageCollector simulates kube-controller-manager cascading the remote Job
// deletion to the Hibernaut CR (deletionTimestamp set, gcFinalizer still present).
func (f *gate3Fixture) markDeletedByGarbageCollector(t *testing.T) {
	t.Helper()
	sm := f.live(t)
	ts := metav1.NewTime(f.now)
	sm.SetDeletionTimestamp(&ts)
	if _, err := f.dyn.Resource(hibernautGVR).Namespace(gate3NS).Update(f.ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("mark Hibernaut deleting: %v", err)
	}
}

func (f *gate3Fixture) state(t *testing.T) *gcsstore.WorkloadState {
	t.Helper()
	ws, err := f.gcs.LoadWorkloadState(f.ctx, f.key)
	if err != nil {
		t.Fatalf("LoadWorkloadState(%s): %v", f.key, err)
	}
	return ws
}

func (f *gate3Fixture) snapshotCommitted() bool {
	return f.gcsSrv.hasSnapshotIndex(gate3Bucket, "hibernaut", gate3NS, f.snapID, "trainer")
}

func (f *gate3Fixture) hasFinalizer(t *testing.T) bool {
	t.Helper()
	sm, err := f.dyn.Resource(hibernautGVR).Namespace(gate3NS).Get(f.ctx, f.smName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false
	}
	if err != nil {
		t.Fatalf("Get Hibernaut: %v", err)
	}
	return slices.Contains(sm.GetFinalizers(), gcFinalizer)
}

func (f *gate3Fixture) assertGarbageCollected(t *testing.T) {
	t.Helper()
	if ws := f.state(t); ws != nil {
		t.Fatalf("completed workload's WorkloadState must be deleted, got phase=%q lastSnapshotID=%q", ws.Phase, ws.LastSnapshotID)
	}
	if f.snapshotCommitted() {
		t.Fatalf("completed workload's snapshot %s must be garbage-collected, not preserved", f.snapID)
	}
}

func (f *gate3Fixture) assertPreserved(t *testing.T) {
	t.Helper()
	ws := f.state(t)
	if ws == nil || ws.LastSnapshotID != f.snapID {
		t.Fatalf("expected WorkloadState preserved with lastSnapshotID=%s for MultiKueue continuation, got %+v", f.snapID, ws)
	}
	if !f.snapshotCommitted() {
		t.Fatalf("expected committed snapshot %s preserved for MultiKueue continuation", f.snapID)
	}
}

// failStateDeletes makes every DELETE of the fixture's state.json return HTTP 503.
func (f *gate3Fixture) failStateDeletes(fail bool) {
	if !fail {
		f.gcsSrv.setFault(nil)
		return
	}
	f.gcsSrv.setFault(func(r *http.Request, _, object string) int {
		if r.Method == http.MethodDelete && strings.HasSuffix(object, "/state.json") {
			return http.StatusServiceUnavailable
		}
		return 0
	})
}

func (f *gate3Fixture) cacheJob(t *testing.T, job *batchv1.Job) {
	t.Helper()
	jobIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := jobIndexer.Add(job); err != nil {
		t.Fatal(err)
	}
	f.ctrl.jobLister = batchlisters.NewJobLister(jobIndexer)
	f.ctrl.jobInformerSynced = func() bool { return true }
	f.ctrl.informersSynced.Store(true)
}

func TestCompletionObservedThenRemoteDeleteNeverPreserves(t *testing.T) {
	t.Run("completion status lost to a GC conflict", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil, completionGCCompletedJob("uid-job-"+gate3JobName))
		// eun1: the Completed status update races kube-controller-manager's garbage collector.
		f.failAll.Store(true)
		f.ctrl.reconcileWorkloads(f.ctx)
		if f.snapshotCommitted() {
			t.Fatalf("expected completed-workload GC to delete snapshot %s", f.snapID)
		}
		if ws := f.state(t); ws != nil {
			t.Fatalf("expected completed-workload GC to delete the WorkloadState, got %+v", ws)
		}
		if phase, _, _ := unstructured.NestedString(f.live(t).Object, "status", "phase"); phase == "Completed" {
			t.Fatalf("fixture must reproduce the lost Completed status update, got phase=%q", phase)
		}
		f.failAll.Store(false)

		// The MultiKueue manager deletes the completed remote Job; GC cascades to the Hibernaut.
		if err := f.k8s.BatchV1().Jobs(gate3NS).Delete(f.ctx, gate3JobName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s finalizer removed after GC", gcFinalizer)
		}
	})

	t.Run("completion status survives a single GC conflict", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil, completionGCCompletedJob("uid-job-"+gate3JobName))
		f.failNext.Store(1)
		f.ctrl.reconcileWorkloads(f.ctx)
		live := f.live(t)
		phase, _, _ := unstructured.NestedString(live.Object, "status", "phase")
		cleaned, _, _ := unstructured.NestedBool(live.Object, "status", "gcCleanedUp")
		lastSnap, _, _ := unstructured.NestedString(live.Object, "status", "lastSnapshotID")
		if phase != "Completed" || !cleaned || lastSnap != "" {
			t.Fatalf("expected Completed status persisted after re-reading on conflict, got phase=%q gcCleanedUp=%v lastSnapshotID=%q", phase, cleaned, lastSnap)
		}
		f.assertGarbageCollected(t)
	})

	// Audit m1: gcCleanedUp is recorded only once the WorkloadState delete succeeded.
	t.Run("a failed WorkloadState delete leaves gcCleanedUp=false and is retried", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil, completionGCCompletedJob("uid-job-"+gate3JobName))
		f.failStateDeletes(true)
		f.ctrl.reconcileWorkloads(f.ctx)
		live := f.live(t)
		phase, _, _ := unstructured.NestedString(live.Object, "status", "phase")
		cleaned, _, _ := unstructured.NestedBool(live.Object, "status", "gcCleanedUp")
		if phase != "Completed" || cleaned {
			t.Fatalf("expected phase=Completed with gcCleanedUp=false while the WorkloadState delete fails, got phase=%q gcCleanedUp=%v", phase, cleaned)
		}
		if f.state(t) == nil {
			t.Fatalf("fixture must keep the WorkloadState while its delete fails")
		}
		f.failStateDeletes(false)
		f.now = f.now.Add(defaultGCInitialBackoff)
		f.ctrl.reconcileWorkloads(f.ctx)
		if cleaned, _, _ := unstructured.NestedBool(f.live(t).Object, "status", "gcCleanedUp"); !cleaned {
			t.Fatalf("expected the retry to record gcCleanedUp=true")
		}
		f.assertGarbageCollected(t)
	})
}

func TestCompletionEvidenceAfterParentDeletionPreventsPreserve(t *testing.T) {
	t.Run("parent Job delete tombstone shows Complete", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		f.ctrl.recordCompletedParentTombstone(cache.DeletedFinalStateUnknown{
			Key: gate3NS + "/" + gate3JobName,
			Obj: completionGCCompletedJob(f.jobUID),
		})
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
	})

	t.Run("parent Job still cached as succeeded", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		job := completionGCCompletedJob(f.jobUID)
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue}}
		f.cacheJob(t, job)
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
	})

	t.Run("single-completion Job Pod exited 0 before its deletion was requested", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		pod := completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute)
		if _, err := f.k8s.CoreV1().Pods(gate3NS).Create(f.ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		// MultiKueue deleted the Job before job-controller recorded the completion; the
		// tombstone still tells the controller it was a single-completion Job.
		f.ctrl.recordCompletedParentTombstone(completionGCRunningJob(f.jobUID, 1))
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
	})
}

// completionGCSucceededPod returns a Succeeded trainer Pod created at created whose deletion was
// requested 30s before now (grace 30s, deletionTimestamp=now) and whose container exited 0
// at now+finishedOffset.
func completionGCSucceededPod(ownerUID types.UID, now, created time.Time, finishedOffset time.Duration) *corev1.Pod {
	smName := workload.ReplicaMigrationName(workload.KindJob, gate3JobName, "", 0, 0)
	delTS := metav1.NewTime(now)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:                       gate3JobName + "-trainer-abcde",
			Namespace:                  gate3NS,
			UID:                        "uid-pod-" + gate3JobName,
			CreationTimestamp:          metav1.NewTime(created),
			DeletionTimestamp:          &delTS,
			DeletionGracePeriodSeconds: ptr.To(int64(30)),
			Labels: map[string]string{
				labelEnabled:               "true",
				workload.LabelMigration:    smName,
				workload.LabelBatchJobName: gate3JobName,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: gate3JobName, UID: ownerUID,
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   0,
					FinishedAt: metav1.NewTime(now.Add(finishedOffset)),
				}},
			}},
		},
	}
}

func TestGenuineEvictionStillPreservesForMultiKueueContinuation(t *testing.T) {
	t.Run("StockoutSuspended eviction with a preempted Pod", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", map[string]interface{}{"kueueEvicted": true})
		failedPod := completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -time.Minute)
		failedPod.Status.Phase = corev1.PodFailed
		failedPod.Status.ContainerStatuses[0].State.Terminated.ExitCode = 137
		if _, err := f.k8s.CoreV1().Pods(gate3NS).Create(f.ctx, failedPod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		suspended := completionGCCompletedJob(f.jobUID)
		suspended.Spec.Suspend = ptr.To(true)
		suspended.Status = batchv1.JobStatus{}
		f.ctrl.recordCompletedParentTombstone(suspended)
		// A completed earlier incarnation with the same name but another UID is not evidence.
		f.ctrl.recordCompletedParentTombstone(completionGCCompletedJob("uid-job-previous-incarnation"))
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertPreserved(t)
	})

	t.Run("Evicted Pod that exited 0 only after the eviction deletion request", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Migrating", map[string]interface{}{"kueueEvicted": true},
			completionGCSucceededPod("uid-job-"+gate3JobName, time.Now().UTC(), time.Now().UTC().Add(-30*time.Minute), -10*time.Second))
		f.ctrl.recordCompletedParentTombstone(completionGCRunningJob(f.jobUID, 1))
		f.markDeletedByGarbageCollector(t)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertPreserved(t)
	})
}

// completionGCPreserveDecision returns the decision of shouldPreserveSnapshotsOnDelete for the
// fixture's Hibernaut after applying mutate to it.
func completionGCPreserveDecision(t *testing.T, f *gate3Fixture, mutate func(sm *unstructured.Unstructured)) (bool, string) {
	t.Helper()
	sm := f.live(t)
	if mutate != nil {
		mutate(sm)
	}
	if !workload.ShouldPreserveSnapshotOnDelete(sm) {
		t.Fatalf("fixture: the Hibernaut must qualify for MultiKueue preservation")
	}
	return f.ctrl.shouldPreserveSnapshotsOnDelete(f.ctx, sm)
}

// the Succeeded-Pod completion signal must never turn a genuine eviction into
// completion (audit R1, R2, JobSet stale Pods, and mutants m5, m6, m7).
func TestCompletionGCSucceededPodSignalIsRestricted(t *testing.T) {
	createPod := func(t *testing.T, f *gate3Fixture, p *corev1.Pod) {
		t.Helper()
		if _, err := f.k8s.CoreV1().Pods(gate3NS).Create(f.ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	evicted := map[string]interface{}{"kueueEvicted": true}

	t.Run("genuine completion of a single-completion Job vetoes preservation", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); preserve || why == "" {
			t.Fatalf("expected the completed single-completion Job to veto preservation, got preserve=%v reason=%q", preserve, why)
		}
	})

	// R2: a non-indexed Job with completions=3 is 1/3 done after its first Pod Succeeded.
	t.Run("first completion of a Job with completions=3 never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		job := completionGCRunningJob(f.jobUID, 3)
		job.Status.Succeeded = 1
		if batchJobSucceeded(job) {
			t.Fatalf("fixture: a Job with 1/3 completions must not be complete")
		}
		f.cacheJob(t, job)
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation for a partially complete Job, got reason=%q", why)
		}
	})

	t.Run("a Job of unknown completions never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation when the Job shape is unknown, got reason=%q", why)
		}
	})

	t.Run("a Pod of another Job incarnation never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		createPod(t, f, completionGCSucceededPod("uid-job-previous-incarnation", f.now, f.crCreated.Add(time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation for another incarnation's Pod, got reason=%q", why)
		}
	})

	t.Run("a Pod created before the Hibernaut never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(-time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation for a Pod older than the Hibernaut, got reason=%q", why)
		}
	})

	t.Run("a Pod that is not status.activePod never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", map[string]interface{}{"kueueEvicted": true, "activePod": gate3JobName + "-trainer-zzzzz"})
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation for a Pod that is not the recorded active Pod, got reason=%q", why)
		}
	})

	t.Run("an exit in the same second as the deletion request never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		createPod(t, f, completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -30*time.Second))
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation when the exit is not strictly before the deletion request, got reason=%q", why)
		}
	})

	t.Run("a disowned Pod never vetoes", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.cacheJob(t, completionGCRunningJob(f.jobUID, 1))
		p := completionGCSucceededPod(f.jobUID, f.now, f.crCreated.Add(time.Minute), -2*time.Minute)
		p.Annotations = map[string]string{workload.AnnotationDisownedOnPreemption: "true"}
		createPod(t, f, p)
		if preserve, why := completionGCPreserveDecision(t, f, nil); !preserve {
			t.Fatalf("expected preservation for a disowned Pod, got reason=%q", why)
		}
	})

	t.Run("JobSet Pods never veto, even stale ones of an earlier incarnation", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		p := completionGCSucceededPod("uid-child-job-old", f.now, f.crCreated.Add(time.Minute), -2*time.Minute)
		p.OwnerReferences[0].Name = gate3JobName + "-workers-0"
		createPod(t, f, p)
		preserve, why := completionGCPreserveDecision(t, f, func(sm *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(sm.Object, workload.KindJobSet, "spec", "workloadKind")
			sm.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet,
				Name: gate3JobName, UID: "uid-js-new", Controller: ptr.To(true)}})
		})
		if !preserve {
			t.Fatalf("expected preservation: the Succeeded-Pod signal never applies to JobSets, got reason=%q", why)
		}
	})

	// R1: a standalone workload-key Pod from an earlier run that reused the explicit key.
	t.Run("standalone workload-key Pods", func(t *testing.T) {
		standalone := func(sm *unstructured.Unstructured) {
			_ = unstructured.SetNestedField(sm.Object, workload.KindPod, "spec", "workloadKind")
			_ = unstructured.SetNestedField(sm.Object, gate3JobName+"-run2", "spec", "workloadName")
			sm.SetOwnerReferences(nil)
		}
		standalonePod := func(f *gate3Fixture, name string, created time.Time) *corev1.Pod {
			p := completionGCSucceededPod("", f.now, created, -2*time.Minute)
			p.Name, p.UID = name, types.UID("uid-"+name)
			p.OwnerReferences = nil
			p.DeletionTimestamp, p.DeletionGracePeriodSeconds = nil, nil
			delete(p.Labels, workload.LabelBatchJobName)
			p.Annotations = map[string]string{
				workload.AnnotationWorkloadKey: f.smName,
				"hibernaut.gke.io/injected":    "true",
			}
			return p
		}
		f := newCompletionGCFixture(t, "Suspended", evicted)
		createPod(t, f, standalonePod(f, "trainer-run1", f.crCreated.Add(-24*time.Hour)))
		if preserve, why := completionGCPreserveDecision(t, f, standalone); !preserve {
			t.Fatalf("R1: expected a stale earlier-run Pod never to veto preservation, got reason=%q", why)
		}
		f2 := newCompletionGCFixture(t, "Suspended", evicted)
		createPod(t, f2, standalonePod(f2, "trainer-run2", f2.crCreated.Add(time.Minute)))
		if preserve, why := completionGCPreserveDecision(t, f2, standalone); preserve || why == "" {
			t.Fatalf("expected the current run's completed standalone Pod to veto preservation, got preserve=%v", preserve)
		}
	})

	// m5 and m6: an empty owner UID (a Hibernaut created without an owner reference) never
	// matches a remembered or cached completion of any incarnation, and a cached parent of
	// another UID is not evidence.
	t.Run("memory and cache are scoped to the exact parent UID", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Suspended", evicted)
		f.ctrl.rememberCompletedWorkload(workload.KindJob, gate3NS, gate3JobName, f.jobUID)
		if preserve, why := completionGCPreserveDecision(t, f, func(sm *unstructured.Unstructured) { sm.SetOwnerReferences(nil) }); !preserve {
			t.Fatalf("expected an empty owner UID never to match the remembered completion, got reason=%q", why)
		}
		f2 := newCompletionGCFixture(t, "Suspended", evicted)
		f2.cacheJob(t, completionGCCompletedJob("uid-job-previous-incarnation"))
		if preserve, why := completionGCPreserveDecision(t, f2, nil); !preserve {
			t.Fatalf("expected a cached completed parent of another UID not to veto, got reason=%q", why)
		}
		f2.cacheJob(t, completionGCCompletedJob(f2.jobUID))
		if preserve, why := completionGCPreserveDecision(t, f2, func(sm *unstructured.Unstructured) { sm.SetOwnerReferences(nil) }); !preserve {
			t.Fatalf("expected an empty owner UID never to match the cached parent, got reason=%q", why)
		}
	})
}

// GC must keep its finalizer and retry when deleting the WorkloadState or the
// snapshots fails, and a retried pass must never flip to preservation.
func TestGCKeepsFinalizerWhenStorageDeleteFails(t *testing.T) {
	t.Run("WorkloadState delete failure", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Resumed", nil)
		f.ctrl.recordCompletedParentTombstone(completionGCCompletedJob(f.jobUID))
		f.markDeletedByGarbageCollector(t)
		f.failStateDeletes(true)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if !f.hasFinalizer(t) {
			t.Fatalf("expected %s kept while the WorkloadState delete fails", gcFinalizer)
		}
		if ws := f.state(t); ws == nil || !f.snapshotCommitted() {
			t.Fatalf("expected the WorkloadState deleted before any snapshot, so a failed state delete deletes nothing: ws=%+v committed=%v", ws, f.snapshotCommitted())
		}
		if phase, _, _ := unstructured.NestedString(f.live(t).Object, "status", "phase"); phase != "Completed" {
			t.Fatalf("expected the completion persisted before GC so a retry cannot flip to preservation, got phase=%q", phase)
		}

		// A restarted controller has no in-memory completion signal; the persisted phase keeps
		// the decision, and the retry finishes GC.
		f.failStateDeletes(false)
		f.ctrl = f.newController()
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s removed once GC succeeded", gcFinalizer)
		}
	})

	t.Run("snapshot delete failure", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Running", nil)
		f.markDeletedByGarbageCollector(t)
		f.gcsSrv.setFault(func(r *http.Request, _, object string) int {
			if r.Method == http.MethodDelete && strings.Contains(object, f.snapID) {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		if !f.hasFinalizer(t) {
			t.Fatalf("expected %s kept while the snapshot delete fails", gcFinalizer)
		}
		if ws := f.state(t); ws != nil {
			t.Fatalf("expected the WorkloadState deleted first, got %+v", ws)
		}
		f.gcsSrv.setFault(nil)
		f.now = f.now.Add(defaultGCInitialBackoff)
		f.ctrl.reconcileHibernautsAndGC(f.ctx, map[string]bool{})
		f.assertGarbageCollected(t)
		if f.hasFinalizer(t) {
			t.Fatalf("expected %s removed once GC succeeded", gcFinalizer)
		}
	})

	t.Run("stale CR reset fails closed and keeps finalizers", func(t *testing.T) {
		f := newCompletionGCFixture(t, "Running", nil)
		f.failStateDeletes(true)
		stale := f.live(t)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: gate3JobName + "-new", Namespace: gate3NS}}
		_, err := f.ctrl.resetStaleHibernautForRecreatedWorkload(f.ctx, stale, workload.Target{
			Namespace: gate3NS, HibernautName: f.smName, WorkloadKind: workload.KindJob, WorkloadName: gate3JobName, LogicalKey: f.key,
		}, pod, false)
		if err == nil {
			t.Fatalf("expected the stale reset to fail closed when the WorkloadState delete fails")
		}
		if !f.hasFinalizer(t) || f.state(t) == nil || !f.snapshotCommitted() {
			t.Fatalf("expected finalizer, WorkloadState, and snapshot all kept (finalizer=%v state=%v committed=%v)", f.hasFinalizer(t), f.state(t) != nil, f.snapshotCommitted())
		}
	})
}

func TestTombstonesOnlyRecordManagedWorkloads(t *testing.T) {
	ctrl := &Controller{nowFn: time.Now, log: logr.Discard()}
	unmanaged := completionGCCompletedJob("uid-unmanaged")
	unmanaged.Labels = nil
	unmanaged.Spec.Template.Labels = nil
	ctrl.recordCompletedParentTombstone(unmanaged)
	if ctrl.completedWorkloadRemembered(workload.KindJob, gate3NS, gate3JobName, "uid-unmanaged") {
		t.Fatalf("expected a Job without hibernaut.gke.io/enabled never to be recorded")
	}
	templateOnly := completionGCCompletedJob("uid-template")
	templateOnly.Labels = nil
	ctrl.recordCompletedParentTombstone(templateOnly)
	if !ctrl.completedWorkloadRemembered(workload.KindJob, gate3NS, gate3JobName, "uid-template") {
		t.Fatalf("expected a Job enabled in its Pod template to be recorded")
	}
	for _, tc := range []struct {
		kind   string
		object map[string]interface{}
	}{
		{kind: workload.KindJobSet, object: map[string]interface{}{
			"spec": map[string]interface{}{"replicatedJobs": []interface{}{map[string]interface{}{"name": "workers", "template": map[string]interface{}{
				"spec": map[string]interface{}{"template": map[string]interface{}{"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}}}},
			}}}},
			"status": map[string]interface{}{"terminalState": "Completed"},
		}},
		{kind: workload.KindPyTorchJob, object: map[string]interface{}{
			"spec": map[string]interface{}{"pytorchReplicaSpecs": map[string]interface{}{"Master": map[string]interface{}{"template": map[string]interface{}{
				"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
			}}}},
			"status": map[string]interface{}{"conditions": []interface{}{map[string]interface{}{"type": "Succeeded", "status": "True"}}},
		}},
	} {
		managed := &unstructured.Unstructured{Object: tc.object}
		managed.SetName("parent-" + strings.ToLower(tc.kind))
		managed.SetNamespace(gate3NS)
		managed.SetUID("uid-managed")
		ctrl.parentTombstoneHandler(tc.kind).OnDelete(cache.DeletedFinalStateUnknown{Obj: managed})
		if !ctrl.completedWorkloadRemembered(tc.kind, gate3NS, managed.GetName(), "uid-managed") {
			t.Fatalf("expected a managed completed %s tombstone to be recorded without relying on its Kind field", tc.kind)
		}
		unmanagedU := managed.DeepCopy()
		unmanagedU.SetName("plain-" + strings.ToLower(tc.kind))
		unstructured.RemoveNestedField(unmanagedU.Object, "spec")
		ctrl.parentTombstoneHandler(tc.kind).OnDelete(unmanagedU)
		if ctrl.completedWorkloadRemembered(tc.kind, gate3NS, unmanagedU.GetName(), "uid-managed") {
			t.Fatalf("expected an unmanaged %s tombstone never to be recorded", tc.kind)
		}
	}
}

func TestHydrationIgnoresAndClearsDanglingWorkloadState(t *testing.T) {
	ctx := context.Background()
	newCtrl := func(t *testing.T) (*Controller, *gcsstore.Client, *fakeCtrlGCSServer) {
		t.Helper()
		gcsCli, gcsSrv := newFakeControllerGCS(t, gate3Bucket, "hibernaut")
		gcsCli.RetryMaxAttempts = 2
		gcsCli.RetryBaseDelay = time.Millisecond
		gcsCli.RetryMaxDelay = 2 * time.Millisecond
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		return &Controller{
			clientset:           k8sfake.NewSimpleClientset(),
			dynClient:           dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
			gcsClient:           gcsCli,
			localBucket:         gate3Bucket,
			stateBucketExplicit: true,
			storageURI:          "gs://" + gate3Bucket + "/hibernaut",
			nowFn:               func() time.Time { return time.Now().UTC() },
			log:                 logr.Discard(),
		}, gcsCli, gcsSrv
	}
	const stateKey = "default/train-key"
	dm := desiredMigration{
		Namespace:           "default",
		Name:                "train-key-run2",
		LogicalKey:          stateKey,
		WorkloadKind:        workload.KindJob,
		WorkloadName:        "train-key-run2",
		OwnerAPIVer:         "batch/v1",
		OwnerUID:            "uid-train-key-run2",
		ExplicitWorkloadKey: true,
	}
	runState := func(snapID, bucket, container string) gcsstore.WorkloadState {
		return gcsstore.WorkloadState{
			LogicalKey:          stateKey,
			Namespace:           "default",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "train-key-run1",
			ContainerName:       container,
			ExplicitWorkloadKey: true,
			LastSnapshotID:      snapID,
			SnapshotBucket:      bucket,
			Phase:               "Migrating",
			PreemptionCount:     3,
		}
	}
	saveState := func(t *testing.T, gcsCli *gcsstore.Client, st gcsstore.WorkloadState) {
		t.Helper()
		if err := gcsCli.SaveWorkloadState(ctx, st); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
	}
	createdLastSnapshot := func(t *testing.T, ctrl *Controller) string {
		t.Helper()
		if _, err := ctrl.ensureOrCreateHibernaut(ctx, dm); err != nil {
			t.Fatalf("ensureOrCreateHibernaut: %v", err)
		}
		sm, err := ctrl.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, dm.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Get created Hibernaut: %v", err)
		}
		snap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		return snap
	}
	loadState := func(t *testing.T, gcsCli *gcsstore.Client) *gcsstore.WorkloadState {
		t.Helper()
		ws, err := gcsCli.LoadWorkloadState(ctx, stateKey)
		if err != nil {
			t.Fatalf("LoadWorkloadState: %v", err)
		}
		return ws
	}
	newSnap := func(base string) string {
		return workload.FormatShardedSnapshotID(base, time.Now().Add(-time.Hour))
	}

	t.Run("definitive 404 is never a restore target and is cleared with ifGenerationMatch", func(t *testing.T) {
		ctrl, gcsCli, gcsSrv := newCtrl(t)
		dangling := newSnap("train-key-run1-0")
		saveState(t, gcsCli, runState(dangling, gate3Bucket, "trainer"))
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected cold start without restore target for dangling snapshot %s, got lastSnapshotID=%q", dangling, snap)
		}
		if ws := loadState(t, gcsCli); ws != nil {
			t.Fatalf("expected the dangling WorkloadState cleared, got %+v", ws)
		}
		gcsSrv.mu.RLock()
		genMatches := slices.Clone(gcsSrv.deleteGenMatches)
		gcsSrv.mu.RUnlock()
		if len(genMatches) != 1 || genMatches[0] == "" {
			t.Fatalf("expected exactly one generation-matched WorkloadState delete, got ifGenerationMatch values %v", genMatches)
		}
	})

	t.Run("a concurrent rewrite (HTTP 412) is kept", func(t *testing.T) {
		ctrl, gcsCli, gcsSrv := newCtrl(t)
		dangling := newSnap("train-key-run1-3")
		saveState(t, gcsCli, runState(dangling, gate3Bucket, "trainer"))
		newer := newSnap("train-key-run1-4")
		var rewrote atomic.Bool
		gcsSrv.setBeforeDelete(func(_, object string) {
			if strings.HasSuffix(object, "/state.json") && rewrote.CompareAndSwap(false, true) {
				st := runState(newer, gate3Bucket, "trainer")
				st.PreemptionCount = 4
				saveState(t, gcsCli, st)
			}
		})
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected cold start, got lastSnapshotID=%q", snap)
		}
		if !rewrote.Load() {
			t.Fatalf("fixture must rewrite the state right before the delete")
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != newer {
			t.Fatalf("expected the concurrently rewritten state kept after the 412, got %+v", ws)
		}
	})

	for _, tc := range []struct {
		name  string
		fault int
	}{
		{name: "transient 503 during verification", fault: http.StatusServiceUnavailable},
		{name: "403 during verification", fault: http.StatusForbidden},
	} {
		t.Run(tc.name+" fails closed and never clears", func(t *testing.T) {
			ctrl, gcsCli, gcsSrv := newCtrl(t)
			dangling := newSnap("train-key-run1-5")
			saveState(t, gcsCli, runState(dangling, gate3Bucket, "trainer"))
			gcsSrv.setFault(func(r *http.Request, _, object string) int {
				if r.Method == http.MethodGet && strings.HasSuffix(object, "/gcs-index.json") {
					return tc.fault
				}
				return 0
			})
			if _, err := ctrl.ensureOrCreateHibernaut(ctx, dm); err == nil {
				t.Fatalf("expected hydration to fail closed on HTTP %d", tc.fault)
			}
			gcsSrv.setFault(nil)
			if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != dangling {
				t.Fatalf("expected the WorkloadState kept on HTTP %d, got %+v", tc.fault, ws)
			}
		})
	}

	t.Run("definitive 404 for both the last and the previous snapshot clears", func(t *testing.T) {
		ctrl, gcsCli, gcsSrv := newCtrl(t)
		st := runState(newSnap("train-key-run1-12"), gate3Bucket, "trainer")
		st.PreviousSnapshotID = newSnap("train-key-run1-13")
		st.PreviousSnapshotBucket = gate3Bucket
		saveState(t, gcsCli, st)
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected a cold start without a restore target, got %q", snap)
		}
		if ws := loadState(t, gcsCli); ws != nil {
			t.Fatalf("expected the dangling WorkloadState cleared, got %+v", ws)
		}
		gcsSrv.mu.RLock()
		genMatches := slices.Clone(gcsSrv.deleteGenMatches)
		gcsSrv.mu.RUnlock()
		if len(genMatches) != 1 || genMatches[0] == "" {
			t.Fatalf("expected exactly one generation-matched WorkloadState delete, got ifGenerationMatch values %v", genMatches)
		}
	})

	// Verification downloads each index (alt=media) and sees a clean 404, so the new run
	// starts cleanly, but the metadata read that would prove the absence fails: a transient
	// or permission error on that check is never absence, so nothing is cleared.
	for _, tc := range []struct {
		name      string
		fault     int
		prevFault bool
	}{
		{name: "transient 503 on the definitive absence check", fault: http.StatusServiceUnavailable},
		{name: "403 on the definitive absence check", fault: http.StatusForbidden},
		{name: "transient 503 on the previous snapshot's absence check", fault: http.StatusServiceUnavailable, prevFault: true},
	} {
		t.Run(tc.name+" never clears", func(t *testing.T) {
			ctrl, gcsCli, gcsSrv := newCtrl(t)
			dangling := newSnap("train-key-run1-10")
			prev := newSnap("train-key-run1-11")
			st := runState(dangling, gate3Bucket, "trainer")
			st.PreviousSnapshotID = prev
			st.PreviousSnapshotBucket = gate3Bucket
			saveState(t, gcsCli, st)
			target := dangling
			if tc.prevFault {
				target = prev
			}
			var faulted atomic.Int32
			gcsSrv.setFault(func(r *http.Request, _, object string) int {
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") != "media" &&
					strings.HasSuffix(object, "/gcs-index.json") && strings.Contains(object, target) {
					faulted.Add(1)
					return tc.fault
				}
				return 0
			})
			if snap := createdLastSnapshot(t, ctrl); snap != "" {
				t.Fatalf("expected a cold start without a restore target, got %q", snap)
			}
			gcsSrv.setFault(nil)
			if faulted.Load() == 0 {
				t.Fatalf("fixture must fault the metadata read that proves the absence")
			}
			if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != dangling {
				t.Fatalf("expected the WorkloadState kept when the absence check fails with HTTP %d, got %+v", tc.fault, ws)
			}
		})
	}

	t.Run("HMAC keyId mismatch is not absence", func(t *testing.T) {
		ctrl, gcsCli, _ := newCtrl(t)
		gcsCli.SetManifestHMACKey([]byte("controller-key-B-0123456789abcdef"), false)
		signedByA := gcsstore.NewClient(gate3Bucket, "hibernaut")
		signedByA.BaseURL = gcsCli.BaseURL
		signedByA.ChunkSize = gcsCli.ChunkSize
		signedByA.SetManifestHMACKey([]byte("agent-key-A-0123456789abcdef0123"), false)
		snap := newSnap("train-key-run1-6")
		seedCommittedSnapshotInFakeGCS(t, signedByA, "default", snap, "trainer")
		saveState(t, gcsCli, runState(snap, gate3Bucket, "trainer"))
		if got := createdLastSnapshot(t, ctrl); got != "" {
			t.Fatalf("expected no warm restore from an index signed with an untrusted key, got %q", got)
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != snap {
			t.Fatalf("expected the WorkloadState kept on an HMAC keyId mismatch, got %+v", ws)
		}
	})

	t.Run("an unrecorded container is never cleared", func(t *testing.T) {
		ctrl, gcsCli, _ := newCtrl(t)
		dangling := newSnap("train-key-run1-7")
		saveState(t, gcsCli, runState(dangling, gate3Bucket, ""))
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected cold start, got %q", snap)
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != dangling {
			t.Fatalf("expected the WorkloadState without a recorded container kept, got %+v", ws)
		}
	})

	t.Run("an unrecorded bucket is never cleared", func(t *testing.T) {
		ctrl, gcsCli, _ := newCtrl(t)
		dangling := newSnap("train-key-run1-8")
		saveState(t, gcsCli, runState(dangling, "", "trainer"))
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected cold start, got %q", snap)
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != dangling {
			t.Fatalf("expected the WorkloadState without a recorded bucket kept, got %+v", ws)
		}
	})

	t.Run("state in a bucket this controller does not consider is left alone", func(t *testing.T) {
		ctrl, gcsCli, _ := newCtrl(t)
		foreign := newSnap("train-key-run1-1")
		saveState(t, gcsCli, runState(foreign, "other-region-bkt", "trainer"))
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected no restore target from an unallowlisted bucket, got lastSnapshotID=%q", snap)
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != foreign {
			t.Fatalf("expected WorkloadState referencing an unallowlisted bucket to be kept, got %+v", ws)
		}
	})

	t.Run("committed snapshot still hydrates", func(t *testing.T) {
		ctrl, gcsCli, _ := newCtrl(t)
		committed := newSnap("train-key-run1-2")
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", committed, "trainer")
		saveState(t, gcsCli, runState(committed, gate3Bucket, "trainer"))
		if snap := createdLastSnapshot(t, ctrl); snap != committed {
			t.Fatalf("expected hydration of committed snapshot %s, got %q", committed, snap)
		}
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != committed {
			t.Fatalf("expected the valid WorkloadState to be kept, got %+v", ws)
		}
	})

	t.Run("a skipped clear can never be resurrected by the new run's sync", func(t *testing.T) {
		ctrl, gcsCli, gcsSrv := newCtrl(t)
		dangling := newSnap("train-key-run1-9")
		saveState(t, gcsCli, runState(dangling, gate3Bucket, "trainer"))
		gcsSrv.setFault(func(r *http.Request, _, object string) int {
			if r.Method == http.MethodDelete && strings.HasSuffix(object, "/state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		if snap := createdLastSnapshot(t, ctrl); snap != "" {
			t.Fatalf("expected cold start, got %q", snap)
		}
		gcsSrv.setFault(nil)
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != dangling {
			t.Fatalf("fixture must keep the dangling state when the clear's delete fails, got %+v", ws)
		}
		// The new run commits its first checkpoint (preemption count 1 < 3) and syncs it.
		fresh := newSnap("train-key-run2-0")
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", fresh, "trainer")
		sm, err := ctrl.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, dm.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(sm.Object, fresh, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, gate3Bucket, "status", "snapshotBucket")
		_ = unstructured.SetNestedField(sm.Object, "trainer", "status", "containerName")
		_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "preemptionCount")
		ctrl.syncWorkloadStateToGCS(ctx, sm, stateKey)
		if ws := loadState(t, gcsCli); ws == nil || ws.LastSnapshotID != fresh {
			t.Fatalf("expected the new run's checkpoint %s saved instead of the definitively missing %s, got %+v", fresh, dangling, ws)
		}
	})
}
