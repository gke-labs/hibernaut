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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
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
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

// checkPendingAntiAffinityRelaxation and
// checkPendingIncompatibleAcceleratorFallback used to raw-delete a stuck Pending replacement
// Pod that was still owned by its Job and still carried batch.kubernetes.io/job-tracking.
// PodGC then marked the unscheduled terminating Pod Failed (DisruptionTarget) and
// job-controller counted it in Job.status.failed against spec.backoffLimit. The hardened
// recovery keys its delete mechanics on the job-tracking finalizer, records the recreation
// intent durably in status.pendingRecreatePodUID, retries it on every reconcile, and sweeps
// orphans it disowned.

const (
	gate1bNS          = "default"
	gate1bIncompatGPU = "nvidia-rtx-pro-6000"
	gate1bSnapshotID  = "0042-gate1b-committed-snap"
	gate1bAvoidNode   = "gke-spot-node-a"
)

type gate1bWrite struct {
	verb        string
	resource    string
	subresource string
	name        string
	pod         *corev1.Pod
	obj         *unstructured.Unstructured
	event       *corev1.Event
	delOpts     metav1.DeleteOptions
}

func (w gate1bWrite) key() string {
	k := w.verb + "/" + w.resource
	if w.subresource != "" {
		k += "/" + w.subresource
	}
	return k
}

// gate1bRecorder records, in order, every write that reaches the fake kube-apiserver
// (Pods, Jobs, Events) and the fake dynamic client (Hibernaut status), and bumps the
// ResourceVersion of every persisted Pods.Update like kube-apiserver does.
type gate1bRecorder struct {
	mu     sync.Mutex
	writes []gate1bWrite
	podRV  int
}

func (r *gate1bRecorder) add(w gate1bWrite) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes = append(r.writes, w)
}

// apiWrites returns the recorded writes except Event creation.
func (r *gate1bRecorder) apiWrites() []gate1bWrite {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []gate1bWrite
	for _, w := range r.writes {
		if w.resource != "events" {
			out = append(out, w)
		}
	}
	return out
}

func (r *gate1bRecorder) keys() []string {
	var out []string
	for _, w := range r.apiWrites() {
		out = append(out, w.key())
	}
	return out
}

func (r *gate1bRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.writes = nil
}

func (r *gate1bRecorder) eventReasons() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, w := range r.writes {
		if w.event != nil {
			out = append(out, w.event.Type+"/"+w.event.Reason)
		}
	}
	return out
}

// attach must run before any failure-injection reactor: reactors prepended later run first,
// so writes that a test rejects are never recorded.
func (r *gate1bRecorder) attach(k8s *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient) {
	k8s.PrependReactor("*", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		res := action.GetResource().Resource
		switch action.GetVerb() {
		case "update":
			w := gate1bWrite{verb: "update", resource: res, subresource: action.GetSubresource()}
			if pod, ok := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod); ok {
				r.mu.Lock()
				r.podRV++
				pod.ResourceVersion = fmt.Sprintf("rv-upd-%d", r.podRV)
				r.mu.Unlock()
				w.name = pod.Name
				w.pod = pod.DeepCopy()
			}
			r.add(w)
		case "patch":
			r.add(gate1bWrite{verb: "patch", resource: res, name: action.(k8stesting.PatchAction).GetName()})
		case "delete":
			da := action.(k8stesting.DeleteAction)
			r.add(gate1bWrite{verb: "delete", resource: res, name: da.GetName(), delOpts: da.GetDeleteOptions()})
		case "create":
			w := gate1bWrite{verb: "create", resource: res}
			if ev, ok := action.(k8stesting.CreateAction).GetObject().(*corev1.Event); ok {
				w.event = ev.DeepCopy()
			}
			r.add(w)
		}
		return false, nil, nil
	})
	if dyn == nil {
		return
	}
	dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		w := gate1bWrite{verb: "update", resource: "hibernauts", subresource: action.GetSubresource()}
		if u, ok := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured); ok {
			w.name = u.GetName()
			w.obj = u.DeepCopy()
		}
		r.add(w)
		return false, nil, nil
	})
}

func shortenDisownWatchFlush(t *testing.T) {
	t.Helper()
	orig := disownWatchFlushDelay
	disownWatchFlushDelay = time.Millisecond
	t.Cleanup(func() { disownWatchFlushDelay = orig })
}

func pendingRecreateUnschedulable(now time.Time, since time.Duration) corev1.PodStatus {
	return corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionFalse,
			Reason:             corev1.PodReasonUnschedulable,
			LastTransitionTime: metav1.NewTime(now.Add(-since)),
		}},
	}
}

func pendingRecreateIncompatAffinity() *corev1.Affinity {
	return &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      "cloud.google.com/gke-accelerator",
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   []string{gate1bIncompatGPU},
					}},
				}},
			},
		},
	}
}

// pendingRecreateHardAvoid gives p the hard kubernetes.io/hostname NotIn requirement that releases
// before injected for transient failedRestoreNodes and preemptedNode avoidance.
func pendingRecreateHardAvoid(p *corev1.Pod, nodes ...string) *corev1.Pod {
	p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpNotIn, Values: nodes}},
			}},
		},
	}}
	return p
}

// pendingRecreateSoftAvoid gives p only the preferred kubernetes.io/hostname NotIn term that this
// release injects for transient avoidance.
func pendingRecreateSoftAvoid(p *corev1.Pod, nodes ...string) *corev1.Pod {
	p.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
			Weight: 100,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpNotIn, Values: nodes}},
			},
		}},
	}}
	return p
}

func pendingRecreateJob(name string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: gate1bNS, UID: types.UID("uid-job-" + name)},
		Spec: batchv1.JobSpec{
			BackoffLimit:         ptr.To(int32(6)),
			PodReplacementPolicy: ptr.To(batchv1.Failed),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
					}},
				},
			},
		},
	}
}

// pendingRecreateJobPod returns an unscheduled replacement Pod owned by Job jobName that still
// carries batch.kubernetes.io/job-tracking, exactly like the live gate1b-upgrade Pod.
func pendingRecreateJobPod(jobName, podName string, status corev1.PodStatus) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            podName,
			Namespace:       gate1bNS,
			UID:             types.UID("uid-" + podName),
			ResourceVersion: "100",
			Labels: map[string]string{
				labelEnabled:                         "true",
				workload.LabelBatchJobName:           jobName,
				"batch.kubernetes.io/controller-uid": "uid-job-" + jobName,
			},
			Annotations: map[string]string{"hibernaut.gke.io/injected": "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               jobName,
				UID:                types.UID("uid-job-" + jobName),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
			Finalizers: []string{workload.JobTrackingFinalizer},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.5",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}},
		},
		Status: status,
	}
}

// pendingRecreateAvoidJobPod is pendingRecreateJobPod with the hard transient avoidance that makes the stuck
// Pod eligible for recreation.
func pendingRecreateAvoidJobPod(jobName, podName string, status corev1.PodStatus) *corev1.Pod {
	return pendingRecreateHardAvoid(pendingRecreateJobPod(jobName, podName, status), gate1bAvoidNode)
}

func pendingRecreateIncompatJobPod(jobName, podName string, status corev1.PodStatus) *corev1.Pod {
	p := pendingRecreateJobPod(jobName, podName, status)
	p.Annotations[annRestoreFrom] = gate1bSnapshotID
	p.Spec.Affinity = pendingRecreateIncompatAffinity()
	return p
}

// pendingRecreateDisownedOrphan returns jobName's replacement Pod in the state an interrupted
// recovery leaves behind after Phase 1: no owner references or controller labels, the
// stuck-pending-recreate marker, the backfilled migration label, and job-tracking still set.
func pendingRecreateDisownedOrphan(jobName, podName string, status corev1.PodStatus) *corev1.Pod {
	p := pendingRecreateAvoidJobPod(jobName, podName, status)
	p.OwnerReferences = nil
	p.Labels = map[string]string{workload.LabelMigration: jobName}
	p.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
	p.Annotations[workload.AnnotationOriginalMigration] = jobName
	p.Annotations[workload.AnnotationDisownedReason] = workload.DisownedReasonStuckPendingRecreate
	return p
}

func pendingRecreateHibernaut(name, kind string, spec, status map[string]interface{}) *unstructured.Unstructured {
	fullSpec := map[string]interface{}{"logicalKey": gate1bNS + "/" + name}
	if kind != "" {
		fullSpec["workloadKind"] = kind
	}
	for k, v := range spec {
		fullSpec[k] = v
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]interface{}{"name": name, "namespace": gate1bNS, "uid": "uid-sm-" + name},
		"spec":       fullSpec,
		"status":     status,
	}}
}

func pendingRecreateRelaxStatus() map[string]interface{} {
	return map[string]interface{}{"phase": "Migrating", "preemptedNode": gate1bAvoidNode}
}

func pendingRecreateIncompatStatus() map[string]interface{} {
	return map[string]interface{}{
		"phase":                    "Migrating",
		"lastSnapshotID":           gate1bSnapshotID,
		"snapshotBucket":           "gate1b-bkt",
		"containerName":            "trainer",
		"incompatibleAccelerators": []interface{}{gate1bIncompatGPU},
	}
}

func newPendingRecreateController(k8s *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient, now time.Time) *Controller {
	return &Controller{
		clientset:                       k8s,
		dynClient:                       dyn,
		antiAffinityRelaxAfter:          30 * time.Second,
		incompatibleAccelPendingTimeout: 3 * time.Minute,
		nowFn:                           func() time.Time { return now },
		log:                             logr.Discard(),
	}
}

func livePendingRecreateHibernaut(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) *unstructured.Unstructured {
	t.Helper()
	sm, err := dyn.Resource(hibernautGVR).Namespace(gate1bNS).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut %s: %v", name, err)
	}
	return sm
}

// pendingRecreateIntentHelper returns status.pendingRecreatePodUID and status.pendingRecreateReason of the
// live Hibernaut.
func pendingRecreateIntentHelper(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) (string, string) {
	t.Helper()
	uid, reason := pendingRecreateIntent(livePendingRecreateHibernaut(t, dyn, name))
	return string(uid), reason
}

func pendingRecreatePodGone(t *testing.T, k8s *k8sfake.Clientset, name string) bool {
	t.Helper()
	_, err := k8s.CoreV1().Pods(gate1bNS).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("Get Pod %s: %v", name, err)
	}
	return apierrors.IsNotFound(err)
}

func pendingRecreateDM(name, kind string) desiredMigration {
	return desiredMigration{Namespace: gate1bNS, Name: name, WorkloadKind: kind, WorkloadName: name, LogicalKey: gate1bNS + "/" + name, FallbackPolicy: workload.FallbackColdRestart}
}

// assertPendingRecreateStatusIntent verifies that status write w recorded the recreation intent.
func assertPendingRecreateStatusIntent(t *testing.T, w gate1bWrite, podUID types.UID, reason string) {
	t.Helper()
	if w.obj == nil {
		t.Fatalf("expected a Hibernaut status write, got %+v", w)
	}
	gotUID, gotReason := pendingRecreateIntent(w.obj)
	if gotUID != podUID || gotReason != reason {
		t.Fatalf("expected status.pendingRecreatePodUID=%q pendingRecreateReason=%q persisted before any Pod write, got %q %q", podUID, reason, gotUID, gotReason)
	}
}

func assertPendingRecreateIntentCleared(t *testing.T, w gate1bWrite) {
	t.Helper()
	if w.obj == nil {
		t.Fatalf("expected the final Hibernaut status write to clear the intent, got %+v", w)
	}
	if uid, reason := pendingRecreateIntent(w.obj); uid != "" || reason != "" {
		t.Fatalf("expected status.pendingRecreatePodUID cleared after the Pod was removed, got %q %q", uid, reason)
	}
}

// assertPendingRecreateTwoPhaseDisownThenDelete verifies the exact sequence for a
// Pod carrying batch.kubernetes.io/job-tracking: the decision and the recreation intent in
// one status write, Update #1 (OwnerReferences and controller labels stripped, finalizers
// kept, stuck-pending-recreate marker stamped), the parent Job wakeup merge-patch, Update #2
// (job-tracking removed), Pods.Delete with UID and ResourceVersion preconditions read after
// the disown, and the status write that clears the intent. It returns the Pods.Delete write.
func assertPendingRecreateTwoPhaseDisownThenDelete(t *testing.T, rec *gate1bRecorder, jobName, podName, reason string) gate1bWrite {
	t.Helper()
	want := []string{"update/hibernauts/status", "update/pods", "patch/jobs", "update/pods", "delete/pods", "update/hibernauts/status"}
	writes := rec.apiWrites()
	if got := rec.keys(); !slices.Equal(got, want) {
		t.Fatalf("expected ordered writes %v, got %v", want, got)
	}
	podUID := types.UID("uid-" + podName)
	assertPendingRecreateStatusIntent(t, writes[0], podUID, reason)
	phase1, phase2, del := writes[1].pod, writes[3].pod, writes[4]
	if phase1 == nil || phase1.Name != podName || len(phase1.OwnerReferences) != 0 ||
		!slices.Contains(phase1.Finalizers, workload.JobTrackingFinalizer) ||
		phase1.Annotations[workload.AnnotationDisownedOnPreemption] != "true" ||
		phase1.Annotations[workload.AnnotationDisownedReason] != workload.DisownedReasonStuckPendingRecreate {
		t.Fatalf("Update #1 must strip OwnerReferences, keep %s, and stamp %s=%s, got %+v", workload.JobTrackingFinalizer,
			workload.AnnotationDisownedReason, workload.DisownedReasonStuckPendingRecreate, phase1)
	}
	for _, lbl := range []string{workload.LabelBatchJobName, "batch.kubernetes.io/controller-uid", labelEnabled} {
		if _, has := phase1.Labels[lbl]; has {
			t.Fatalf("Update #1 must strip controller label %q, got labels %v", lbl, phase1.Labels)
		}
	}
	if phase1.Labels[workload.LabelMigration] != jobName {
		t.Fatalf("Update #1 must keep the Pod indexed by %s=%s, got labels %v", workload.LabelMigration, jobName, phase1.Labels)
	}
	if writes[2].name != jobName {
		t.Fatalf("expected parent Job %s wakeup merge-patch between the disown phases, got %+v", jobName, writes[2])
	}
	if phase2 == nil || slices.Contains(phase2.Finalizers, workload.JobTrackingFinalizer) || len(phase2.OwnerReferences) != 0 {
		t.Fatalf("Update #2 must remove %s from the orphaned Pod, got %+v", workload.JobTrackingFinalizer, phase2)
	}
	pre := del.delOpts.Preconditions
	if del.name != podName || pre == nil || pre.UID == nil || *pre.UID != podUID ||
		pre.ResourceVersion == nil || *pre.ResourceVersion != phase2.ResourceVersion {
		t.Fatalf("expected Pods.Delete of %s with Preconditions{UID: %s, ResourceVersion: %s read after the disown}, got %+v",
			podName, podUID, phase2.ResourceVersion, del)
	}
	assertPendingRecreateIntentCleared(t, writes[5])
	return del
}

func TestAntiAffinityRelaxationDisownsJobTrackingPodBeforeDelete(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "gate1b-upgrade", "gate1b-upgrade-6rgnq"
	dm := pendingRecreateDM(jobName, workload.KindJob)

	newFixture := func() (*Controller, *k8sfake.Clientset, *dynamicfake.FakeDynamicClient, *gate1bRecorder, *unstructured.Unstructured) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 32*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName}, pendingRecreateRelaxStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		return newPendingRecreateController(k8s, dyn, now), k8s, dyn, rec, sm
	}

	t.Run("persists relaxation and intent together, disowns in two phases, then deletes", func(t *testing.T) {
		ctrl, k8s, dyn, rec, sm := newFixture()
		ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		del := assertPendingRecreateTwoPhaseDisownThenDelete(t, rec, jobName, podName, pendingRecreateReasonAntiAffinity)
		if del.delOpts.GracePeriodSeconds == nil || *del.delOpts.GracePeriodSeconds != 0 {
			t.Fatalf("expected anti-affinity Pods.Delete with GracePeriodSeconds=0, got %+v", del.delOpts)
		}
		if relaxed, _, _ := unstructured.NestedBool(rec.apiWrites()[0].obj.Object, "status", "antiAffinityRelaxed"); !relaxed {
			t.Fatalf("expected the first write to persist status.antiAffinityRelaxed=true")
		}
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected the stuck Pod deleted after the disown")
		}
		if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
			t.Fatalf("expected the intent cleared on the live Hibernaut, got %q", uid)
		}
		job, err := k8s.BatchV1().Jobs(gate1bNS).Get(ctx, jobName, metav1.GetOptions{})
		if err != nil || job.Annotations[workload.AnnotationLastDisownedPod] != podName {
			t.Fatalf("expected parent Job wakeup annotation %s=%s, got job=%+v err=%v", workload.AnnotationLastDisownedPod, podName, job, err)
		}
	})

	t.Run("a failed disown never deletes, keeps the intent, and the next reconcile finishes it", func(t *testing.T) {
		ctrl, k8s, dyn, rec, sm := newFixture()
		var failUpdates atomic.Bool
		failUpdates.Store(true)
		k8s.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			if failUpdates.Load() {
				return true, nil, apierrors.NewConflict(corev1.Resource("pods"), podName, fmt.Errorf("simulated optimistic concurrency conflict"))
			}
			return false, nil, nil
		})
		ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		if got := rec.keys(); !slices.Equal(got, []string{"update/hibernauts/status"}) {
			t.Fatalf("expected only the status write and NO Pods.Delete when the disown fails, got %v", got)
		}
		pod, err := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
		if err != nil || len(pod.OwnerReferences) != 1 || !slices.Contains(pod.Finalizers, workload.JobTrackingFinalizer) {
			t.Fatalf("expected the still-owned Pod to remain untouched, got pod=%+v err=%v", pod, err)
		}
		if uid, reason := pendingRecreateIntentHelper(t, dyn, jobName); uid != "uid-"+podName || reason != pendingRecreateReasonAntiAffinity {
			t.Fatalf("expected the durable intent kept after the failed disown, got %q %q", uid, reason)
		}

		failUpdates.Store(false)
		ctrl.nowFn = func() time.Time { return now.Add(defaultPendingRecreateInitialBackoff) }
		rec.reset()
		ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
		want := []string{"update/pods", "patch/jobs", "update/pods", "delete/pods", "update/hibernauts/status"}
		if got := rec.keys(); !slices.Equal(got, want) {
			t.Fatalf("expected the retry to disown, delete, and clear the intent, got %v", got)
		}
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected the stuck Pod deleted by the retry")
		}
		if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
			t.Fatalf("expected the intent cleared after the retry, got %q", uid)
		}
	})
}

func TestIncompatibleAcceleratorFallbackDisownsJobTrackingPodBeforeDelete(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "gate1b-mixed-gpu", "gate1b-mixed-gpu-x7k2p"

	newFixture := func(policy string) (*Controller, *k8sfake.Clientset, *dynamicfake.FakeDynamicClient, *gate1bRecorder, *unstructured.Unstructured, desiredMigration) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateIncompatJobPod(jobName, podName, pendingRecreateUnschedulable(now, 5*time.Minute)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName, "fallbackPolicy": policy}, pendingRecreateIncompatStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		dm := pendingRecreateDM(jobName, workload.KindJob)
		dm.FallbackPolicy = policy
		return newPendingRecreateController(k8s, dyn, now), k8s, dyn, rec, sm, dm
	}

	for _, tc := range []struct {
		policy    string
		wantPhase string
	}{
		{policy: workload.FallbackColdRestart, wantPhase: "Migrating (ColdRestart)"},
		{policy: workload.FallbackFail, wantPhase: "Failed"},
	} {
		t.Run(tc.policy+" persists status and intent, disowns in two phases, then deletes", func(t *testing.T) {
			ctrl, k8s, _, rec, sm, dm := newFixture(tc.policy)
			ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
			del := assertPendingRecreateTwoPhaseDisownThenDelete(t, rec, jobName, podName, pendingRecreateReasonIncompatibleAccel)
			statusObj := rec.apiWrites()[0].obj
			if gotPhase, _, _ := unstructured.NestedString(statusObj.Object, "status", "phase"); gotPhase != tc.wantPhase {
				t.Fatalf("expected status.phase=%q persisted with the intent before the disown, got %q", tc.wantPhase, gotPhase)
			}
			if tc.policy == workload.FallbackColdRestart {
				if incompat, _, _ := unstructured.NestedStringSlice(statusObj.Object, "status", "incompatibleAccelerators"); len(incompat) != 0 {
					t.Fatalf("expected incompatibleAccelerators cleared before the disown, got %v", incompat)
				}
			}
			if del.delOpts.GracePeriodSeconds != nil {
				t.Fatalf("expected IncompatibleAcceleratorFallback Pods.Delete to keep the default grace period, got %d", *del.delOpts.GracePeriodSeconds)
			}
			if !pendingRecreatePodGone(t, k8s, podName) {
				t.Fatalf("expected the stuck Pod deleted after the disown")
			}
		})

		// R4 (audit): the fallback commits status first; a failed disown must be retried on
		// later reconciles even though the fallback cleared incompatibleAccelerators or Failed
		// the Hibernaut, which used to make this check return early forever.
		t.Run(tc.policy+" retries a failed disown on the next reconcile", func(t *testing.T) {
			ctrl, k8s, dyn, rec, sm, dm := newFixture(tc.policy)
			var failDisown atomic.Bool
			failDisown.Store(true)
			k8s.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				if failDisown.Load() {
					return true, nil, apierrors.NewInternalError(fmt.Errorf("simulated transient apiserver error on Pods.Update"))
				}
				return false, nil, nil
			})
			ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
			if got := rec.keys(); !slices.Equal(got, []string{"update/hibernauts/status"}) {
				t.Fatalf("expected only the committed fallback and NO Pods.Delete while the disown fails, got %v", got)
			}
			if uid, reason := pendingRecreateIntentHelper(t, dyn, jobName); uid != "uid-"+podName || reason != pendingRecreateReasonIncompatibleAccel {
				t.Fatalf("expected the intent recorded with the fallback, got %q %q", uid, reason)
			}
			failDisown.Store(false)
			ctrl.nowFn = func() time.Time { return now.Add(defaultPendingRecreateInitialBackoff) }
			rec.reset()
			for i := 0; i < 2; i++ {
				live := livePendingRecreateHibernaut(t, dyn, jobName)
				ctrl.checkPendingAntiAffinityRelaxation(ctx, live, dm)
				ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
			}
			want := []string{"update/pods", "patch/jobs", "update/pods", "delete/pods", "update/hibernauts/status"}
			if got := rec.keys(); !slices.Equal(got, want) {
				t.Fatalf("expected exactly one retried disown, delete, and intent clear, got %v", got)
			}
			if !pendingRecreatePodGone(t, k8s, podName) {
				t.Fatalf("expected the still-owned stuck Pod removed by the retry")
			}
			if phase, _, _ := unstructured.NestedString(livePendingRecreateHibernaut(t, dyn, jobName).Object, "status", "phase"); phase != tc.wantPhase {
				t.Fatalf("expected the committed fallback phase %q kept, got %q", tc.wantPhase, phase)
			}
		})
	}
}

func TestPodsWithoutJobTrackingAreDeletedDirectly(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	const stsPodName = "trainer-sts-0"
	stsSM := workload.FixedPodMigrationName(workload.KindStatefulSet, stsPodName)
	stsPod := func(status corev1.PodStatus) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: stsPodName, Namespace: gate1bNS, UID: "uid-" + stsPodName, ResourceVersion: "100",
				Labels:      map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
				Annotations: map[string]string{annRestoreFrom: gate1bSnapshotID},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "trainer-sts", UID: "uid-trainer-sts",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
			Status: status,
		}
	}
	if target, ok := workload.ResolvePodTarget(stsPod(corev1.PodStatus{})); !ok || !target.FixedPodIdentity || target.HibernautName != stsSM {
		t.Fatalf("fixture must resolve to a FixedPodIdentity StatefulSet target %q, got %+v ok=%v", stsSM, target, ok)
	}

	const ptjName = "llama-ft"
	ptjPodName := ptjName + "-master-0"
	ptjSM := workload.SanitizeDNSName(ptjName + "-master-0")
	ptjPod := func(status corev1.PodStatus) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: ptjPodName, Namespace: gate1bNS, UID: types.UID("uid-" + ptjPodName), ResourceVersion: "100",
				Labels: map[string]string{
					labelEnabled:                      "true",
					workload.LabelPyTorchJobName:      ptjName,
					workload.LabelPyTorchReplicaType:  "master",
					workload.LabelPyTorchReplicaIndex: "0",
				},
				Annotations: map[string]string{annRestoreFrom: gate1bSnapshotID},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Name: ptjName, UID: "uid-ptj",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "pytorch", Image: "pytorch:2.5"}}},
			Status: status,
		}
	}
	if target, ok := workload.ResolvePodTarget(ptjPod(corev1.PodStatus{})); !ok || target.HibernautName != ptjSM {
		t.Fatalf("fixture must resolve to PyTorchJob target %q, got %+v ok=%v", ptjSM, target, ok)
	}

	assertDirectDeleteOnly := func(t *testing.T, rec *gate1bRecorder, k8s *k8sfake.Clientset, podName string, reason string) metav1.DeleteOptions {
		t.Helper()
		if got := rec.keys(); !slices.Equal(got, []string{"update/hibernauts/status", "delete/pods", "update/hibernauts/status"}) {
			t.Fatalf("expected a Pod without job-tracking to be deleted directly without any disown update, got %v", got)
		}
		writes := rec.apiWrites()
		assertPendingRecreateStatusIntent(t, writes[0], types.UID("uid-"+podName), reason)
		del := writes[1]
		pre := del.delOpts.Preconditions
		if pre == nil || pre.UID == nil || *pre.UID != types.UID("uid-"+podName) || pre.ResourceVersion == nil || *pre.ResourceVersion != "100" {
			t.Fatalf("expected Preconditions{UID, ResourceVersion: 100} from the live read on the direct delete, got %+v", del.delOpts)
		}
		assertPendingRecreateIntentCleared(t, writes[2])
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected %s deleted so its controller recreates it", podName)
		}
		return del.delOpts
	}

	for _, tc := range []struct {
		name    string
		smName  string
		kind    string
		podName string
		pod     func(corev1.PodStatus) *corev1.Pod
	}{
		{name: "StatefulSet", smName: stsSM, kind: workload.KindStatefulSet, podName: stsPodName, pod: stsPod},
		{name: "PyTorchJob training-operator", smName: ptjSM, kind: workload.KindPyTorchJob, podName: ptjPodName, pod: ptjPod},
	} {
		t.Run(tc.name+" anti-affinity relaxation", func(t *testing.T) {
			k8s := k8sfake.NewSimpleClientset(pendingRecreateHardAvoid(tc.pod(pendingRecreateUnschedulable(now, 45*time.Second)), gate1bAvoidNode))
			sm := pendingRecreateHibernaut(tc.smName, tc.kind, nil, pendingRecreateRelaxStatus())
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
			rec := &gate1bRecorder{}
			rec.attach(k8s, dyn)
			newPendingRecreateController(k8s, dyn, now).checkPendingAntiAffinityRelaxation(ctx, sm, pendingRecreateDM(tc.smName, tc.kind))
			delOpts := assertDirectDeleteOnly(t, rec, k8s, tc.podName, pendingRecreateReasonAntiAffinity)
			if delOpts.GracePeriodSeconds == nil || *delOpts.GracePeriodSeconds != 0 {
				t.Fatalf("expected GracePeriodSeconds=0, got %+v", delOpts)
			}
		})

		t.Run(tc.name+" incompatible accelerator fallback", func(t *testing.T) {
			pod := tc.pod(pendingRecreateUnschedulable(now, 5*time.Minute))
			pod.Spec.Affinity = pendingRecreateIncompatAffinity()
			k8s := k8sfake.NewSimpleClientset(pod)
			sm := pendingRecreateHibernaut(tc.smName, tc.kind, map[string]interface{}{"fallbackPolicy": workload.FallbackColdRestart}, pendingRecreateIncompatStatus())
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
			rec := &gate1bRecorder{}
			rec.attach(k8s, dyn)
			newPendingRecreateController(k8s, dyn, now).checkPendingIncompatibleAcceleratorFallback(ctx, sm, pendingRecreateDM(tc.smName, tc.kind))
			delOpts := assertDirectDeleteOnly(t, rec, k8s, tc.podName, pendingRecreateReasonIncompatibleAccel)
			if delOpts.GracePeriodSeconds != nil {
				t.Fatalf("expected the default grace period, got %d", *delOpts.GracePeriodSeconds)
			}
		})
	}
}

func TestOwnerlessPodsAreNeverDeletedInBothPaths(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	for _, tc := range []struct {
		name     string
		smName   string
		smKind   string
		dmKind   string
		podLabel map[string]string
		podAnns  map[string]string
	}{
		{
			name:    "standalone workload-key Pod",
			smName:  "standalone-key",
			smKind:  workload.KindPod,
			dmKind:  workload.KindPod,
			podAnns: map[string]string{workload.AnnotationWorkloadKey: "standalone-key"},
		},
		{
			name:     "Pod without a controller owner and no workload kind",
			smName:   "ownerless-mig",
			podLabel: map[string]string{workload.LabelMigration: "ownerless-mig"},
		},
	} {
		for _, path := range []string{"anti-affinity relaxation", "incompatible accelerator fallback"} {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				labels := map[string]string{labelEnabled: "true"}
				for k, v := range tc.podLabel {
					labels[k] = v
				}
				anns := map[string]string{}
				for k, v := range tc.podAnns {
					anns[k] = v
				}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: "standalone-trainer", Namespace: gate1bNS, UID: "uid-standalone-trainer", ResourceVersion: "100",
						Labels: labels, Annotations: anns,
					},
					Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
					Status: pendingRecreateUnschedulable(now, 5*time.Minute),
				}
				status := pendingRecreateRelaxStatus()
				if path == "anti-affinity relaxation" {
					pendingRecreateHardAvoid(pod, gate1bAvoidNode)
				} else {
					pod.Annotations[annRestoreFrom] = gate1bSnapshotID
					pod.Spec.Affinity = pendingRecreateIncompatAffinity()
					status = pendingRecreateIncompatStatus()
				}
				k8s := k8sfake.NewSimpleClientset(pod)
				sm := pendingRecreateHibernaut(tc.smName, tc.smKind, map[string]interface{}{"fallbackPolicy": workload.FallbackColdRestart}, status)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
				rec := &gate1bRecorder{}
				rec.attach(k8s, dyn)
				ctrl := newPendingRecreateController(k8s, dyn, now)
				dm := desiredMigration{Namespace: gate1bNS, Name: tc.smName, WorkloadKind: tc.dmKind, WorkloadName: pod.Name, FallbackPolicy: workload.FallbackColdRestart}

				for i := 0; i < 2; i++ {
					live := livePendingRecreateHibernaut(t, dyn, tc.smName)
					if path == "anti-affinity relaxation" {
						ctrl.checkPendingAntiAffinityRelaxation(ctx, live, dm)
					} else {
						ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, live, dm)
					}
				}
				if got := rec.keys(); len(got) != 0 {
					t.Fatalf("expected no status change, disown, or delete for a Pod that nothing would recreate, got %v", got)
				}
				if pendingRecreatePodGone(t, k8s, pod.Name) {
					t.Fatalf("expected the Pod to be kept")
				}
				want := []string{"Warning/" + reasonPendingPodNotRecreated, "Warning/" + reasonPendingPodNotRecreated}
				if got := rec.eventReasons(); !slices.Equal(got, want) {
					t.Fatalf("expected one rate-limited %s Warning on the Hibernaut and the Pod, got %v", reasonPendingPodNotRecreated, got)
				}
			})
		}
	}
}

// R3 (audit): job-controller re-adopts the Pod (OwnerReferences and job-tracking
// restored, as it does for an orphan that still matches a manualSelector) between the disown
// and the delete. The Pod must never be deleted while owned, and the retry finishes later.
func TestReadoptedPodIsNeverDeletedWhileOwned(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "readopt", "readopt-abcde"
	k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
	sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, pendingRecreateRelaxStatus())
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
	rec := &gate1bRecorder{}
	rec.attach(k8s, dyn)
	var phase2Done, readopted, deletedWhileOwned atomic.Bool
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
		p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: workload.KindJob, Name: jobName,
			UID: types.UID("uid-job-" + jobName), Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}}
		p.Finalizers = append(p.Finalizers, workload.JobTrackingFinalizer)
		p.Labels[workload.LabelBatchJobName] = jobName
		_ = k8s.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), p, gate1bNS)
		readopted.Store(true)
		return false, nil, nil
	})
	k8s.PrependReactor("delete", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		obj, err := k8s.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), gate1bNS, podName)
		if err == nil && len(obj.(*corev1.Pod).OwnerReferences) > 0 {
			deletedWhileOwned.Store(true)
		}
		return false, nil, nil
	})
	ctrl := newPendingRecreateController(k8s, dyn, now)
	dm := pendingRecreateDM(jobName, workload.KindJob)
	ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
	if !readopted.Load() {
		t.Fatalf("fixture must re-adopt the Pod between the disown and the delete")
	}
	if deletedWhileOwned.Load() || slices.Contains(rec.keys(), "delete/pods") {
		t.Fatalf("the re-adopted Pod must never be deleted while owned, got writes %v", rec.keys())
	}
	if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "uid-"+podName {
		t.Fatalf("expected the intent kept for a retry after the re-adoption, got %q", uid)
	}
	pod, err := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
	if err != nil || metav1.GetControllerOf(pod) == nil {
		t.Fatalf("expected the re-adopted Pod to remain owned, got pod=%+v err=%v", pod, err)
	}

	// The next reconcile (after initial retry backoff) disowns it again and, no longer re-adopted, deletes it.
	ctrl.nowFn = func() time.Time { return now.Add(defaultPendingRecreateInitialBackoff) }
	ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
	if deletedWhileOwned.Load() || !pendingRecreatePodGone(t, k8s, podName) {
		t.Fatalf("expected the retried disown to delete the Pod only once it was orphaned again (deletedWhileOwned=%v)", deletedWhileOwned.Load())
	}
	if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
		t.Fatalf("expected the intent cleared after the retry, got %q", uid)
	}
}

// A crash or leader handover between Phase 1 and the delete leaves a disowned orphan behind.
func TestInterruptedRecreateIsCompletedOnTheNextReconcile(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "gate1b-crash", "gate1b-crash-z8m2c"

	for _, tc := range []struct {
		name   string
		reason string
		bound  bool
	}{
		{name: "anti-affinity intent, still unscheduled", reason: pendingRecreateReasonAntiAffinity},
		{name: "anti-affinity intent, bound after the disown", reason: pendingRecreateReasonAntiAffinity, bound: true},
		{name: "incompatible accelerator intent, still unscheduled", reason: pendingRecreateReasonIncompatibleAccel},
		{name: "incompatible accelerator intent, bound after the disown", reason: pendingRecreateReasonIncompatibleAccel, bound: true},
	} {
		t.Run("via status.pendingRecreatePodUID: "+tc.name, func(t *testing.T) {
			orphan := pendingRecreateDisownedOrphan(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second))
			if tc.bound {
				orphan.Spec.NodeName = "gke-spot-node-b"
				orphan.Status = corev1.PodStatus{Phase: corev1.PodRunning}
			}
			k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), orphan)
			status := map[string]interface{}{"phase": "Migrating (ColdRestart)", "pendingRecreatePodUID": "uid-" + podName, "pendingRecreateReason": tc.reason}
			sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, status)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
			rec := &gate1bRecorder{}
			rec.attach(k8s, dyn)
			ctrl := newPendingRecreateController(k8s, dyn, now)
			dm := pendingRecreateDM(jobName, workload.KindJob)
			out := ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
			ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, out, dm)
			want := []string{"update/pods", "delete/pods", "update/hibernauts/status"}
			if got := rec.keys(); !slices.Equal(got, want) {
				t.Fatalf("expected the retry to finish Phase 2, delete the orphan, and clear the intent, got %v", got)
			}
			writes := rec.apiWrites()
			if slices.Contains(writes[0].pod.Finalizers, workload.JobTrackingFinalizer) {
				t.Fatalf("expected the retried Phase 2 to remove %s, got %v", workload.JobTrackingFinalizer, writes[0].pod.Finalizers)
			}
			if pre := writes[1].delOpts.Preconditions; pre == nil || pre.UID == nil || *pre.UID != types.UID("uid-"+podName) ||
				pre.ResourceVersion == nil || *pre.ResourceVersion != writes[0].pod.ResourceVersion {
				t.Fatalf("expected UID and ResourceVersion preconditions on the orphan delete, got %+v", writes[1].delOpts)
			}
			if !pendingRecreatePodGone(t, k8s, podName) {
				t.Fatalf("expected the orphan deleted")
			}
			if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
				t.Fatalf("expected the intent cleared, got %q", uid)
			}
		})
	}

	t.Run("via the marker sweep when the intent is absent", func(t *testing.T) {
		for _, bound := range []bool{false, true} {
			orphan := pendingRecreateDisownedOrphan(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second))
			if bound {
				orphan.Spec.NodeName = "gke-spot-node-b"
				orphan.Status = corev1.PodStatus{Phase: corev1.PodRunning}
			}
			k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), orphan)
			rec := &gate1bRecorder{}
			rec.attach(k8s, nil)
			newPendingRecreateController(k8s, nil, now).sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
			if got := rec.keys(); !slices.Equal(got, []string{"update/pods", "delete/pods"}) {
				t.Fatalf("bound=%v: expected the sweep to strip job-tracking and delete the orphan, got %v", bound, got)
			}
			if !pendingRecreatePodGone(t, k8s, podName) {
				t.Fatalf("bound=%v: expected the orphan deleted by the sweep", bound)
			}
		}
	})

	t.Run("reconcileWorkloads runs the marker sweep", func(t *testing.T) {
		job := pendingRecreateJob(jobName)
		job.Labels = map[string]string{labelEnabled: "true"}
		k8s := k8sfake.NewSimpleClientset(job, pendingRecreateDisownedOrphan(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"workloadName": jobName}, map[string]interface{}{"phase": "Migrating"})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		newPendingRecreateController(k8s, dyn, now).reconcileWorkloads(ctx)
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected reconcileWorkloads to sweep the disowned orphan of a desired migration")
		}
	})

	t.Run("Pods disowned for other reasons are never swept", func(t *testing.T) {
		running := pendingRecreateDisownedOrphan(jobName, podName, corev1.PodStatus{Phase: corev1.PodRunning})
		running.Spec.NodeName = "gke-spot-node-b"
		delete(running.Annotations, workload.AnnotationDisownedReason)
		k8s := k8sfake.NewSimpleClientset(running)
		rec := &gate1bRecorder{}
		rec.attach(k8s, nil)
		newPendingRecreateController(k8s, nil, now).sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
		if got := rec.keys(); len(got) != 0 || pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected a Pod disowned mid-capture (no %s marker) never to be swept, got writes %v", workload.AnnotationDisownedReason, got)
		}
	})

	t.Run("a re-adopted Pod that still carries the marker is never swept", func(t *testing.T) {
		readopted := pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second))
		readopted.Labels[workload.LabelMigration] = jobName
		readopted.Annotations[workload.AnnotationDisownedReason] = workload.DisownedReasonStuckPendingRecreate
		k8s := k8sfake.NewSimpleClientset(readopted)
		rec := &gate1bRecorder{}
		rec.attach(k8s, nil)
		newPendingRecreateController(k8s, nil, now).sweepDisownedStuckPendingPods(ctx, gate1bNS, jobName)
		if got := rec.keys(); len(got) != 0 || pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected an owned Pod never to be swept, got writes %v", got)
		}
	})

	t.Run("a gone Pod clears the intent", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, map[string]interface{}{"phase": "Migrating", "pendingRecreatePodUID": "uid-" + podName, "pendingRecreateReason": pendingRecreateReasonAntiAffinity})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		newPendingRecreateController(k8s, dyn, now).checkPendingAntiAffinityRelaxation(ctx, sm, pendingRecreateDM(jobName, workload.KindJob))
		if uid, _ := pendingRecreateIntentHelper(t, dyn, jobName); uid != "" {
			t.Fatalf("expected the intent cleared once the Pod is gone, got %q", uid)
		}
	})
}

// injects transient failedRestoreNodes and preemptedNode avoidance as
// preferred terms only, and a preferred term never makes a Pod Unschedulable.
func TestSoftOnlyTransientAvoidanceIsNeverRecreated(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "gate1b-soft", "gate1b-soft-n4k7d"
	k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateSoftAvoid(pendingRecreateJobPod(jobName, podName, pendingRecreateUnschedulable(now, 2*time.Minute)), gate1bAvoidNode))
	sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, pendingRecreateRelaxStatus())
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
	rec := &gate1bRecorder{}
	rec.attach(k8s, dyn)
	ctrl := newPendingRecreateController(k8s, dyn, now)
	dm := pendingRecreateDM(jobName, workload.KindJob)
	ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
	ctrl.checkPendingAntiAffinityRelaxation(ctx, livePendingRecreateHibernaut(t, dyn, jobName), dm)
	if got := rec.keys(); !slices.Equal(got, []string{"update/hibernauts/status"}) {
		t.Fatalf("expected only the relaxation to be recorded once and the Pod left alone, got %v", got)
	}
	statusObj := rec.apiWrites()[0].obj
	if relaxed, _, _ := unstructured.NestedBool(statusObj.Object, "status", "antiAffinityRelaxed"); !relaxed {
		t.Fatalf("expected status.antiAffinityRelaxed=true for later replacement Pods")
	}
	if uid, _ := pendingRecreateIntent(statusObj); uid != "" {
		t.Fatalf("expected no recreation intent for a Pod with only preferred avoidance, got %q", uid)
	}
	pod, err := k8s.CoreV1().Pods(gate1bNS).Get(ctx, podName, metav1.GetOptions{})
	if err != nil || len(pod.OwnerReferences) != 1 || !slices.Contains(pod.Finalizers, workload.JobTrackingFinalizer) {
		t.Fatalf("expected the soft-only Pod untouched, got pod=%+v err=%v", pod, err)
	}
}

func TestPendingRecreateBoundBeforeActionSemantics(t *testing.T) {
	ctx := context.Background()
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	const jobName, podName = "gate1b-race", "gate1b-race-q9w4z"
	dm := pendingRecreateDM(jobName, workload.KindJob)

	// bindOnGet makes every live Pods.Get observe the Pod already bound by kube-scheduler once
	// bound is set, while the cached LIST that the check functions start from still shows it
	// unscheduled.
	bindOnGet := func(k8s *k8sfake.Clientset, bound *atomic.Bool) {
		k8s.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if !bound.Load() || action.(k8stesting.GetAction).GetName() != podName {
				return false, nil, nil
			}
			obj, err := k8s.Tracker().Get(corev1.SchemeGroupVersion.WithResource("pods"), gate1bNS, podName)
			if err != nil {
				return true, nil, err
			}
			b := obj.(*corev1.Pod).DeepCopy()
			b.Spec.NodeName = "gke-spot-node-b"
			return true, b, nil
		})
	}

	t.Run("anti-affinity: bound before any action is left alone", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, pendingRecreateRelaxStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		var bound atomic.Bool
		bound.Store(true)
		bindOnGet(k8s, &bound)
		newPendingRecreateController(k8s, dyn, now).checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		if got := rec.keys(); len(got) != 0 {
			t.Fatalf("expected no relaxation, disown, or delete once the Pod is scheduled, got %v", got)
		}
	})

	t.Run("incompatible accelerator: bound before any action is left alone", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateIncompatJobPod(jobName, podName, pendingRecreateUnschedulable(now, 5*time.Minute)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"fallbackPolicy": workload.FallbackColdRestart}, pendingRecreateIncompatStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		var bound atomic.Bool
		bound.Store(true)
		bindOnGet(k8s, &bound)
		newPendingRecreateController(k8s, dyn, now).checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
		if got := rec.keys(); len(got) != 0 {
			t.Fatalf("expected no fallback, disown, or delete once the Pod is scheduled, got %v", got)
		}
	})

	t.Run("anti-affinity: bound after the intent was persisted is kept and the intent cleared", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, pendingRecreateRelaxStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		var bound atomic.Bool
		bindOnGet(k8s, &bound)
		dyn.PrependReactor("update", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			bound.Store(true)
			return false, nil, nil
		})
		newPendingRecreateController(k8s, dyn, now).checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		if got := rec.keys(); !slices.Equal(got, []string{"update/hibernauts/status", "update/hibernauts/status"}) {
			t.Fatalf("expected the still-owned Pod scheduled after the intent to be kept (no disown or delete), got %v", got)
		}
		assertPendingRecreateIntentCleared(t, rec.apiWrites()[1])
		if pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected the scheduled Pod to be kept")
		}
	})

	t.Run("incompatible accelerator: bound after the fallback was committed is still recreated", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateIncompatJobPod(jobName, podName, pendingRecreateUnschedulable(now, 5*time.Minute)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, map[string]interface{}{"fallbackPolicy": workload.FallbackColdRestart}, pendingRecreateIncompatStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		var bound atomic.Bool
		bindOnGet(k8s, &bound)
		dyn.PrependReactor("update", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			bound.Store(true)
			return false, nil, nil
		})
		newPendingRecreateController(k8s, dyn, now).checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
		assertPendingRecreateTwoPhaseDisownThenDelete(t, rec, jobName, podName, pendingRecreateReasonIncompatibleAccel)
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected the committed fallback to recreate the bound Pod")
		}
	})

	t.Run("disown precondition is re-evaluated after a Phase 1 conflict", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
		rec := &gate1bRecorder{}
		rec.attach(k8s, dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds))
		var bound atomic.Bool
		bindOnGet(k8s, &bound)
		// kube-scheduler binds the Pod between the helper's Get and its Phase 1 Update, so
		// kube-apiserver rejects Phase 1 with a ResourceVersion Conflict.
		k8s.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			if bound.CompareAndSwap(false, true) {
				return true, nil, apierrors.NewConflict(corev1.Resource("pods"), podName, fmt.Errorf("pod was bound"))
			}
			return false, nil, nil
		})
		ctrl := &Controller{clientset: k8s, log: logr.Discard()}
		uid := types.UID("uid-" + podName)
		disowned, _, _ := ctrl.disownPodMetadataOnlyIf(ctx, gate1bNS, podName, uid, false, func(p *corev1.Pod) bool {
			return stuckPendingPodIsUnscheduled(p, uid)
		}, workload.DisownedReasonStuckPendingRecreate)
		if disowned || len(rec.keys()) != 0 {
			t.Fatalf("expected no disown of a Pod bound before Phase 1 persisted, got disowned=%v writes=%v", disowned, rec.keys())
		}
	})

	t.Run("a disowned Pod bound before the delete is still deleted", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
		sm := pendingRecreateHibernaut(jobName, workload.KindJob, nil, pendingRecreateRelaxStatus())
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm.DeepCopy())
		rec := &gate1bRecorder{}
		rec.attach(k8s, dyn)
		var bound atomic.Bool
		bindOnGet(k8s, &bound)
		// kube-scheduler binds the already-orphaned Pod after Phase 2 and before Pods.Delete.
		k8s.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod); !slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer) {
				bound.Store(true)
			}
			return false, nil, nil
		})
		newPendingRecreateController(k8s, dyn, now).checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		assertPendingRecreateTwoPhaseDisownThenDelete(t, rec, jobName, podName, pendingRecreateReasonAntiAffinity)
		if !pendingRecreatePodGone(t, k8s, podName) {
			t.Fatalf("expected the disowned Pod deleted even though it was bound after the disown")
		}
	})
}

// the disown-then-delete sequence runs on a context detached from leader-election
// cancellation, so a handover between Phase 1 and the delete cannot strand an orphan.
func TestRecreateSequenceSurvivesContextCancellation(t *testing.T) {
	shortenDisownWatchFlush(t)
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	const jobName, podName = "gate1b-handover", "gate1b-handover-p2l9x"
	k8s := k8sfake.NewSimpleClientset(pendingRecreateJob(jobName), pendingRecreateAvoidJobPod(jobName, podName, pendingRecreateUnschedulable(now, 40*time.Second)))
	rec := &gate1bRecorder{}
	rec.attach(k8s, nil)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	pod, err := k8s.CoreV1().Pods(gate1bNS).Get(context.Background(), podName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	res, _ := newPendingRecreateController(k8s, nil, now).removeStuckPendingReplacementPod(canceled,
		newStuckPendingRecreateTarget(pendingRecreateDM(jobName, workload.KindJob), pod, pendingRecreateReasonAntiAffinity))
	if res != stuckPendingRecreateDone || !pendingRecreatePodGone(t, k8s, podName) {
		t.Fatalf("expected the sequence to finish despite the canceled leader context, got result=%v writes=%v", res, rec.keys())
	}
	if got := rec.keys(); !slices.Equal(got, []string{"update/pods", "patch/jobs", "update/pods", "delete/pods"}) {
		t.Fatalf("expected the full two-phase disown and delete, got %v", got)
	}
}

func TestRateLimitedWarningsArePrunedOnHibernautDeletion(t *testing.T) {
	now := time.Date(2026, 11, 12, 7, 30, 0, 0, time.UTC)
	var logged []string
	var logMu sync.Mutex
	ctrl := &Controller{
		nowFn: func() time.Time { return now },
		log: funcr.New(func(_, args string) {
			logMu.Lock()
			defer logMu.Unlock()
			logged = append(logged, args)
		}, funcr.Options{}),
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: gate1bNS, UID: "uid-p"}}
	ctrl.warnStuckPendingPodNotRecreated(context.Background(), nil, desiredMigration{Namespace: gate1bNS, Name: "deleted-sm"}, pod, time.Minute, "Pod", "c")
	ctrl.warnStuckPendingPodNotRecreated(context.Background(), nil, desiredMigration{Namespace: gate1bNS, Name: "kept-sm"}, pod, time.Minute, "Pod", "c")
	target := stuckPendingRecreateTarget{ns: gate1bNS, smName: "deleted-sm", podName: "p", reason: pendingRecreateReasonAntiAffinity}
	ctrl.logStuckPendingRecreateRetry(target, "first", nil)
	ctrl.logStuckPendingRecreateRetry(target, "second", nil)
	retryLogs := 0
	for _, l := range logged {
		if strings.Contains(l, "not removed yet") {
			retryLogs++
		}
	}
	if retryLogs != 1 {
		t.Fatalf("expected the retry log throttled to once per minute per Pod, got %d entries", retryLogs)
	}
	_ = ctrl.allowRateLimitedWarning("hibernaut-gc-retry:"+gate1bNS+"/deleted-sm", time.Minute)
	_ = ctrl.allowRateLimitedWarning("workload-state-sync:"+gate1bNS+"/deleted-sm-2", time.Minute)
	ctrl.pruneRateLimitedWarningsForHibernaut(gate1bNS, "deleted-sm")
	var remaining []string
	for k := range ctrl.rateLimitedWarned {
		remaining = append(remaining, k)
	}
	slices.Sort(remaining)
	want := []string{
		"pending-pod-not-recreated:" + gate1bNS + "/kept-sm/p/uid-p",
		"workload-state-sync:" + gate1bNS + "/deleted-sm-2",
	}
	if !slices.Equal(remaining, want) {
		t.Fatalf("expected only the deleted Hibernaut's keys pruned, got %v", remaining)
	}
}
