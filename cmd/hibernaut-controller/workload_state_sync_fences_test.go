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
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	batchv1listers "k8s.io/client-go/listers/batch/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeCrossClusterStockoutJob(name string, uid types.UID) *batchv1.Job {
	job := makeRetryCarryKueueJob(name, uid, false)
	job.Annotations = map[string]string{
		workload.AnnotationCrossCluster:  "true",
		workload.AnnotationStockoutEvict: "1s",
	}
	job.Labels[workload.LabelKueueMultiKueueOrigin] = "mk-manager-us"
	job.Labels[workload.LabelKueuePrebuiltWorkload] = "wl-" + name
	job.Spec.Template.Annotations = maps.Clone(job.Annotations)
	job.Spec.Template.Labels = maps.Clone(job.Labels)
	return job
}

func makeUnschedulableJobPod(job *batchv1.Job, podName string, since time.Time) *corev1.Pod {
	labels := maps.Clone(job.Labels)
	labels[labelEnabled] = "true"
	labels[workload.LabelBatchJobName] = job.Name
	labels[workload.LabelMigration] = job.Name
	labels[workload.LabelKueueQueueName] = "q1"
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   "default",
			UID:         types.UID("uid-" + podName),
			Labels:      labels,
			Annotations: maps.Clone(job.Annotations),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               job.Name,
				UID:                job.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: *job.Spec.Template.Spec.DeepCopy(),
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodScheduled,
				Status:             corev1.ConditionFalse,
				Reason:             corev1.PodReasonUnschedulable,
				LastTransitionTime: metav1.NewTime(since),
			}},
		},
	}
}

func makeOwnedJobHibernaut(name string, uid, ownerUID types.UID, status map[string]any) *unstructured.Unstructured {
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]any{
			"name":       name,
			"namespace":  "default",
			"uid":        string(uid),
			"finalizers": []any{gcFinalizer},
		},
		"spec": map[string]any{
			"workloadKind":   workload.KindJob,
			"workloadName":   name,
			"logicalKey":     "default/" + name,
			"fallbackPolicy": workload.FallbackFail,
		},
		"status": status,
	}}
	sm.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "batch/v1",
		Kind:       workload.KindJob,
		Name:       name,
		UID:        ownerUID,
		Controller: ptr.To(true),
	}})
	return sm
}

func attachKueueWorkloadLister(t *testing.T, c *Controller, wls ...*unstructured.Unstructured) {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, wl := range wls {
		if err := idx.Add(wl.DeepCopy()); err != nil {
			t.Fatal(err)
		}
	}
	c.kueueWorkloadLister = cache.NewGenericLister(idx, kueueWorkloadV1Beta2GVR.GroupResource())
	c.kueueWorkloadInformerSynced = func() bool { return true }
}

func countHibernautGets(dyn *dynamicfake.FakeDynamicClient) int {
	n := 0
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "get" && a.GetResource() == hibernautGVR {
			n++
		}
	}
	return n
}

func installPostStatusReplacement(
	dyn *dynamicfake.FakeDynamicClient,
	name string,
	injectOnGet int32,
	buildRep func() *unstructured.Unstructured,
) (updated *atomic.Bool, gets *atomic.Int32, saw *atomic.Bool) {
	updated = &atomic.Bool{}
	gets = &atomic.Int32{}
	saw = &atomic.Bool{}
	dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "status" {
			updated.Store(true)
		}
		return false, nil, nil
	})
	dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.(k8stesting.GetAction).GetName() != name || !updated.Load() {
			return false, nil, nil
		}
		if gets.Add(1) < injectOnGet {
			return false, nil, nil
		}
		rep := buildRep()
		saw.Store(true)
		_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
		return true, rep, nil
	})
	return updated, gets, saw
}

func TestSyncAfterRefreshUIDReplacementStopsDeletion(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 7, 0, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("sf-0", time.Unix(1797030100, 0))
	snapN := workload.FormatShardedSnapshotID("sf-0", time.Unix(1797030200, 0))
	snapQ := workload.FormatShardedSnapshotID("sf-0", time.Unix(1797030300, 0))
	snapR := workload.FormatShardedSnapshotID("sf-0", time.Unix(1797030400, 0))
	snapS := workload.FormatShardedSnapshotID("sf-0", time.Unix(1797030500, 0))

	makeRep := func(base *unstructured.Unstructured, last, bucket string) *unstructured.Unstructured {
		rep := base.DeepCopy()
		rep.SetUID("sm-B")
		for _, f := range []string{
			"previousSnapshotID", "previousSnapshotBucket", "previousSnapshotCreatedAt",
			"restoreTargetSnapshotID", "inProgressSnapshotID", "inProgressSnapshotBucket",
		} {
			unstructured.RemoveNestedField(rep.Object, "status", f)
		}
		_ = unstructured.SetNestedField(rep.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(rep.Object, last, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(rep.Object, bucket, "status", "snapshotBucket")
		_ = unstructured.SetNestedField(rep.Object, now.Format(time.RFC3339), "status", "lastSnapshotCreatedAt")
		return rep
	}

	t.Run("watchdog_superseded_prev_refresh_and_sync", func(t *testing.T) {
		for _, tc := range []struct {
			stage       string
			injectOnGet int32
		}{
			{stage: "gc_refresh", injectOnGet: 1},
			{stage: "sync", injectOnGet: 2},
		} {
			t.Run(tc.stage, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				posts := countStatePosts(srv)
				name := "wd-sup-" + strings.ReplaceAll(tc.stage, "_", "-")
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"restoreInterruptions": int64(1),
					"lastTransitionTime":   now.Add(-60 * time.Second).Format(time.RFC3339),
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				_, gets, saw := installPostStatusReplacement(dyn, name, tc.injectOnGet, func() *unstructured.Unstructured {
					return makeRep(sm, snapP, "mk-bkt")
				})
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: "default/" + name, WorkloadKind: workload.KindJob, WorkloadName: name}
				out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				c.WaitAsyncDeletes()
				if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-B" {
					t.Fatalf("expected replacement stop at %s (gets=%d saw=%v), got replaced=%v out=%v", tc.stage, gets.Load(), saw.Load(), replaced, out)
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
					t.Fatalf("expected 0 POSTs and P preserved, posts=%d", posts.Load())
				}
			})
		}
	})

	t.Run("watchdog_superseded_prev_webhook_recreates_replacement", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
		const name, key = "wd-wh-job", "default/wd-wh-job"
		jobA := makeCrossClusterStockoutJob(name, "uid-job-A")
		jobB, rawPodB := makeRetryCarryAdmissionJobPod(t, name)
		jobB.UID = "uid-job-B"
		jobB.Labels = map[string]string{
			labelEnabled:                        "true",
			workload.LabelKueueMultiKueueOrigin: "mk-manager-us",
			workload.LabelKueuePrebuiltWorkload: "wl-" + name,
		}
		jobB.Annotations = map[string]string{
			workload.AnnotationCrossCluster:   "true",
			workload.AnnotationFallbackPolicy: workload.FallbackFail,
		}
		var podB corev1.Pod
		if err := json.Unmarshal(rawPodB, &podB); err != nil {
			t.Fatal(err)
		}
		podB.OwnerReferences[0].UID = jobB.UID
		podB.Labels[workload.LabelKueueMultiKueueOrigin] = "mk-manager-us"
		podB.Labels[workload.LabelKueuePrebuiltWorkload] = "wl-" + name
		rawPodB, err := json.Marshal(&podB)
		if err != nil {
			t.Fatal(err)
		}
		smA := makeOwnedJobHibernaut(name, "sm-A", jobA.UID, map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreInterruptions": int64(1),
			"lastTransitionTime":   now.Add(-50 * time.Second).Format(time.RFC3339),
		})
		_ = unstructured.SetNestedField(smA.Object, "wl-"+name, "spec", "prebuiltWorkloadName")
		smA.SetAnnotations(map[string]string{workload.AnnotationCrossCluster: "true"})
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			HibernautUID: "sm-A", OwnerUID: string(jobA.UID), PrebuiltWorkloadName: "wl-" + name,
			ContainerName: "trainer", LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Resumed", FallbackPolicy: workload.FallbackFail,
			UpdatedAt: now.Add(-50 * time.Second),
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smA)
		var statusCleared, webhookRan atomic.Bool
		var webhookErr atomic.Value
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				statusCleared.Store(true)
			}
			return false, nil, nil
		})
		dyn.PrependReactor("create", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			obj := a.(k8stesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
			if obj.GetUID() == "" {
				obj.SetUID("sm-B")
			}
			if err := dyn.Tracker().Create(hibernautGVR, obj, "default"); err != nil {
				return true, nil, err
			}
			return true, obj, nil
		})
		kube := k8sfake.NewSimpleClientset(jobB)
		leader := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		webhook := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		var posts atomic.Int32
		var webhookNote atomic.Value
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				posts.Add(1)
			}
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") &&
				statusCleared.Load() && webhookRan.CompareAndSwap(false, true) {
				resp := webhook.mutatePod(ctx, &admissionv1.AdmissionRequest{
					UID:       "req-recreate",
					Namespace: "default",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: rawPodB},
				})
				if resp == nil || !resp.Allowed {
					webhookErr.Store(fmt.Errorf("webhook admission rejected: %+v", resp))
				} else {
					webhookNote.Store(fmt.Sprintf("warnings=%v patch=%s", resp.Warnings, string(resp.Patch)))
				}
			}
			return 0
		})
		dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
		out, replaced := leader.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, smA, dm)
		leader.WaitAsyncDeletes()
		if !webhookRan.Load() {
			t.Fatal("expected webhook to run during state.json load after GC refresh")
		}
		if v := webhookErr.Load(); v != nil {
			t.Fatal(v)
		}
		liveB, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		bLast, _, _ := unstructured.NestedString(liveB.Object, "status", "lastSnapshotID")
		bPrev, _, _ := unstructured.NestedString(liveB.Object, "status", "previousSnapshotID")
		if liveB.GetUID() != "sm-B" || bLast != snapN || bPrev != snapP {
			t.Fatalf("expected webhook-created sm-B with last=%s prev=%s, got uid=%s last=%s prev=%s (%v)", snapN, snapP, liveB.GetUID(), bLast, bPrev, webhookNote.Load())
		}
		if !replaced || out == nil || out.GetUID() != "sm-B" {
			t.Fatalf("expected watchdog to stop on sm-B, got replaced=%v out=%v", replaced, out)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected 0 POSTs and P preserved for sm-B, posts=%d", posts.Load())
		}
	})

	t.Run("expiry_sites_refresh_and_sync", func(t *testing.T) {
		cases := []struct {
			name        string
			lastAge     time.Duration
			prevAge     time.Duration
			rt          string
			attempts    int64
			seedPending bool
			victims     []string
		}{
			{
				name: "promotion", lastAge: 2 * time.Hour, prevAge: 10 * time.Minute,
				rt: snapP, attempts: 1, victims: []string{snapN},
			},
			{
				name: "restore_target", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour,
				rt: snapP, attempts: 1, victims: []string{snapP},
			},
			{
				name: "previous", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour,
				rt: "", attempts: 1, victims: []string{snapP},
			},
			{
				name: "all_expired", lastAge: 2 * time.Hour, prevAge: 2 * time.Hour,
				rt: "", attempts: 0, seedPending: true, victims: []string{snapN, snapP},
			},
		}
		for _, tc := range cases {
			for _, injectOnGet := range []int32{1, 2} {
				stage := "gc_refresh"
				if injectOnGet == 2 {
					stage = "sync"
				}
				t.Run(tc.name+"_"+stage, func(t *testing.T) {
					cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
					posts := countStatePosts(srv)
					name := "exp-" + strings.ReplaceAll(tc.name+"-"+stage, "_", "-")
					key := "default/" + name
					status := map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"lastSnapshotCreatedAt":     now.Add(-tc.lastAge).Format(time.RFC3339),
						"previousSnapshotID":        snapP,
						"previousSnapshotBucket":    "mk-bkt",
						"previousSnapshotCreatedAt": now.Add(-tc.prevAge).Format(time.RFC3339),
						"containerName":             "trainer",
						"restoreAttempts":           tc.attempts,
						"crossCluster":              true,
						"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
					}
					if tc.rt != "" {
						status["restoreTargetSnapshotID"] = tc.rt
					}
					sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", status)
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					_, gets, saw := installPostStatusReplacement(dyn, name, injectOnGet, func() *unstructured.Unstructured {
						return makeRep(sm, tc.victims[0], "mk-bkt")
					})
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
						nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					if tc.seedPending {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					}
					_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
					c.WaitAsyncDeletes()
					if !saw.Load() {
						t.Fatalf("expected replacement injected at GET %d (got %d)", injectOnGet, gets.Load())
					}
					if !errors.Is(err, errHibernautUIDReplaced) {
						t.Fatalf("expected errHibernautUIDReplaced, got %v", err)
					}
					if rep := observedReplacementOr(err); rep == nil || rep.GetUID() != "sm-B" {
						t.Fatalf("expected sentinel to carry sm-B, got %v", rep)
					}
					if posts.Load() != 0 {
						t.Fatalf("expected 0 state.json POSTs, got %d", posts.Load())
					}
					for _, v := range tc.victims {
						if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", v, "trainer") {
							t.Fatalf("expected snapshot %s preserved", v)
						}
					}
				})
			}
		}
	})

	t.Run("expiry_promotion_same_uid_baseline_error_still_deletes", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
		const name = "exp-promo-drift"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
			"previousSnapshotID":        snapP,
			"previousSnapshotBucket":    "mk-bkt",
			"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
			"containerName":             "trainer",
			"restoreAttempts":           int64(2),
			"crossCluster":              true,
		})
		sm.SetAnnotations(map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snapN,
			workload.AnnotationHydratedRestoreAttempts: "2",
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var promoted atomic.Bool
		var metaUpdates atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				promoted.Store(true)
				return false, nil, nil
			}
			if promoted.Load() && metaUpdates.Add(1) == 2 {
				return true, nil, apierrors.NewServiceUnavailable("baseline unavailable")
			}
			return false, nil, nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
		c.WaitAsyncDeletes()
		if err == nil || errors.Is(err, errHibernautUIDReplaced) {
			t.Fatalf("expected non-replacement baseline error, got %v", err)
		}
		if srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatal("expected same-UID baseline error to keep deleting expired N")
		}
	})

	t.Run("zero_fallback_prune_sync_replacement", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
		posts := countStatePosts(srv)
		const name, key = "zfp-sync", "default/zfp-sync"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
			"activePod": name + "-0", "activePodUID": "pod-1", "currentNode": "node-1",
		})
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "default", UID: "pod-1"},
			Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}}},
		}
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		_, gets, saw := installPostStatusReplacement(dyn, name, 2, func() *unstructured.Unstructured {
			return makeRep(sm, snapN, "mk-bkt")
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(pod, node), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		out, replaced := c.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, sm, desiredMigration{
			Namespace: "default", Name: name, LogicalKey: key,
			Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
		})
		c.WaitAsyncDeletes()
		if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-B" {
			t.Fatalf("expected sync replacement stop (gets=%d saw=%v), got replaced=%v out=%v", gets.Load(), saw.Load(), replaced, out)
		}
		if posts.Load() != 0 ||
			!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") ||
			!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected 0 POSTs and N,P preserved, posts=%d", posts.Load())
		}
	})

	t.Run("abi_skew_gc_sync_replacement_and_gc_records_both_crs", func(t *testing.T) {
		for _, viaGC := range []bool{false, true} {
			sub := "direct"
			if viaGC {
				sub = "via_gc_loop"
			}
			t.Run(sub, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapQ, snapR)
				posts := countStatePosts(srv)
				name := "abi-sync-" + strings.ReplaceAll(sub, "_", "-")
				key := "default/" + name
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Running (ColdRestart)", "coldRestartCause": workload.ColdRestartCauseClusterWideABISkew,
					"lastSnapshotID": snapP, "snapshotBucket": "mk-bkt", "containerName": "trainer",
					"incompatibleSnapshotIDs": []any{snapP},
					"lastRestoreFailureTime":  now.Add(-20 * time.Minute).Format(time.RFC3339),
				})
				_ = unstructured.SetNestedField(sm.Object, workload.FallbackColdRestart, "spec", "fallbackPolicy")
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				_, gets, saw := installPostStatusReplacement(dyn, name, 2, func() *unstructured.Unstructured {
					return makeRep(sm, snapR, "other-bkt")
				})
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					missingDesiredPasses: map[string]int{key: 5},
					missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
				}
				wireSyncedTestInformersForExplicitDelete(t, c, sm.DeepCopy())
				jobIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
				if err := jobIdx.Add(job.DeepCopy()); err != nil {
					t.Fatal(err)
				}
				c.jobLister = batchv1listers.NewJobLister(jobIdx)
				c.jobInformerSynced = func() bool { return true }
				c.startAsyncDeleteWorkers(t.Context(), 1)
				c.recordFailedSnapshotProtection(sm, now)
				if !c.isProtectedFailedSnapshot(snapP, now) {
					t.Fatal("fixture: expected snapP protected before ABI-skew GC")
				}
				c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				if viaGC {
					c.reconcileHibernautsAndGC(ctx, map[string]bool{})
					c.WaitAsyncDeletes()
					if !saw.Load() {
						t.Fatalf("expected sync replacement injected during GC ABI-skew (gets=%d)", gets.Load())
					}
					if _, ok := c.missingDesiredPasses[key]; ok {
						t.Fatal("expected missingDesiredPasses cleared")
					}
					if _, ok := c.missingDesiredSince[key]; ok {
						t.Fatal("expected missingDesiredSince cleared")
					}
					refSnap := c.orphanRefSnap.Load()
					if refSnap == nil || !refSnap.refs[snapP] || !refSnap.refs[snapR] || !refSnap.refBuckets["other-bkt"] {
						t.Fatalf("expected both CR refs (%s, %s) and other-bkt recorded, got %+v", snapP, snapR, refSnap)
					}
				} else {
					out, replaced := c.reconcileClusterWideABISkewGCChecked(ctx, sm, &desiredMigration{
						Namespace: "default", Name: name, LogicalKey: key,
						WorkloadKind: workload.KindJob, WorkloadName: name,
						FallbackPolicy: workload.FallbackColdRestart,
						TemplatePod:    &corev1.Pod{Spec: job.Spec.Template.Spec},
					})
					c.WaitAsyncDeletes()
					if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-B" {
						t.Fatalf("expected sync replacement stop (gets=%d saw=%v), got replaced=%v out=%v", gets.Load(), saw.Load(), replaced, out)
					}
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
					t.Fatalf("expected 0 POSTs and P preserved, posts=%d", posts.Load())
				}
				if !c.isProtectedFailedSnapshot(snapP, now) {
					t.Fatal("expected failed-snapshot protection retained for P on sync replacement")
				}
				c.failedSnapshotProtectedMu.Lock()
				_, tombstoned := c.failedSnapshotClearedTill[snapP]
				c.failedSnapshotProtectedMu.Unlock()
				if tombstoned {
					t.Fatal("expected no premature failed-snapshot clear tombstone for P on sync replacement")
				}
			})
		}
	})

	t.Run("detached_deployment_gc_tail_sync_replacement", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		posts := countStatePosts(srv)
		const name, key = "dep-tail-sync", "default/dep-tail-sync"
		depOld := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-A"},
			"spec":     map[string]any{"logicalKey": key},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), depOld)
		var gets atomic.Int32
		var saw atomic.Bool
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name && gets.Add(1) >= 2 {
				rep := makeRep(depOld, snapN, "mk-bkt")
				saw.Store(true)
				_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
				return true, rep, nil
			}
			return false, nil, nil
		})
		c := &Controller{dynClient: dyn, gcsClient: cli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		wireSyncedTestInformersForExplicitDelete(t, c)
		c.startAsyncDeleteWorkers(t.Context(), 1)
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		c.runDetachedDeploymentGCTail(ctx, dyn, "default", name, depOld,
			[]deploymentSnapEntry{{id: snapN, bucket: "mk-bkt"}}, []string{snapN},
			map[string]bool{"mk-bkt": true}, []string{"mk-bkt"})
		c.admissionGCTailWG.Wait()
		c.WaitAsyncDeletes()
		if !saw.Load() || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatalf("expected sync replacement to skip delete (saw=%v gets=%d posts=%d)", saw.Load(), gets.Load(), posts.Load())
		}
	})

	t.Run("admission_cold_restart_uid_guards", func(t *testing.T) {
		for _, mode := range []string{"conflict_refetch", "update_response", "sync_replacement"} {
			t.Run(mode, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
				posts := countStatePosts(srv)
				name := "adm-cr-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				curSM := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), curSM)
				kube := k8sfake.NewSimpleClientset()
				var statusUpdates atomic.Int32
				var saw atomic.Bool
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() != "status" {
						return false, nil, nil
					}
					n := statusUpdates.Add(1)
					if mode == "conflict_refetch" && n == 1 {
						rep := makeRep(curSM, snapN, "mk-bkt")
						_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					}
					if mode == "update_response" {
						saw.Store(true)
						return true, makeRep(curSM, snapN, "mk-bkt"), nil
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name {
						return false, nil, nil
					}
					if mode == "conflict_refetch" {
						saw.Store(true)
						return false, nil, nil
					}
					if mode == "sync_replacement" && statusUpdates.Load() >= 1 {
						rep := makeRep(curSM, snapN, "mk-bkt")
						saw.Store(true)
						_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
						return true, rep, nil
					}
					return false, nil, nil
				})
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				if mode == "sync_replacement" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				}
				target := workload.Target{Namespace: "default", HibernautName: name, LogicalKey: key}
				pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "default", UID: "pod-0"}}
				ret := c.markHibernautColdRestartFromAdmissionWithDelete(
					ctx, curSM, target, pod, "cold restart", []string{snapN, snapP}, false, true,
				)
				c.WaitAsyncDeletes()
				if !saw.Load() {
					t.Fatal("expected replacement condition triggered")
				}
				if posts.Load() != 0 ||
					!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") ||
					!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
					t.Fatalf("expected 0 POSTs and N,P preserved, posts=%d", posts.Load())
				}
				evList, err := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
				if err != nil {
					t.Fatal(err)
				}
				coldEventsOnCR := 0
				for _, ev := range evList.Items {
					if ev.Reason == events.ReasonColdRestartFallback && ev.InvolvedObject.Kind == "Hibernaut" {
						coldEventsOnCR++
					}
				}
				if mode == "sync_replacement" {
					retPhase, _, _ := unstructured.NestedString(ret.Object, "status", "phase")
					if ret == nil || ret == curSM || ret.GetUID() != "sm-A" || retPhase != "Migrating (ColdRestart)" {
						t.Fatalf("expected committed updated sm-A (distinct from curSM), got %v", ret)
					}
					if coldEventsOnCR != 1 {
						t.Fatalf("expected 1 ColdRestartFallback event on sm-A, got %d", coldEventsOnCR)
					}
				} else {
					if ret != curSM {
						t.Fatalf("expected exact curSM returned, got %v", ret)
					}
					if coldEventsOnCR != 0 {
						t.Fatalf("expected 0 ColdRestartFallback events, got %d", coldEventsOnCR)
					}
					if mode == "conflict_refetch" {
						if statusUpdates.Load() != 1 {
							t.Fatalf("expected no second UpdateStatus on sm-B, got %d", statusUpdates.Load())
						}
						liveB, gErr := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
						if gErr != nil {
							t.Fatal(gErr)
						}
						bLast, _, _ := unstructured.NestedString(liveB.Object, "status", "lastSnapshotID")
						if liveB.GetUID() != "sm-B" || bLast != snapN {
							t.Fatalf("expected sm-B untouched with last=%s, got uid=%s last=%s", snapN, liveB.GetUID(), bLast)
						}
					}
				}
			})
		}
	})

	t.Run("gc_preserve_sync_replacement_records_all_three_crs", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapR, snapS)
		posts := countStatePosts(srv)
		const name, key = "gc-pres", "default/gc-pres"
		cachedSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapS, "snapshotBucket": "bkt-s",
			"containerName": "trainer", "crossCluster": true,
		})
		liveSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreAttempts": int64(1),
		})
		repSM := makeRep(liveSM, snapR, "bkt-r")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), liveSM)
		var gets atomic.Int32
		var saw atomic.Bool
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			if gets.Add(1) == 1 {
				return true, liveSM.DeepCopy(), nil
			}
			if saw.CompareAndSwap(false, true) {
				_ = dyn.Tracker().Update(hibernautGVR, repSM.DeepCopy(), "default")
			}
			return true, repSM.DeepCopy(), nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			missingDesiredPasses: map[string]int{key: 5},
			missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
		}
		attachHibernautLister(t, c, cachedSM)
		liveUIDKey := gcRetryKey(liveSM)
		c.recordGCFailureWithSeed(liveUIDKey, now.Add(-time.Hour), false, time.Time{})
		if c.shouldBackoffGCRetry(liveUIDKey, now) {
			t.Fatal("fixture: expected seeded GC retry backoff window to have elapsed")
		}
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		dyn.ClearActions()

		c.reconcileHibernautsAndGC(ctx, map[string]bool{})
		c.WaitAsyncDeletes()
		if !saw.Load() {
			t.Fatalf("expected sync replacement on GET 2 (gets=%d)", gets.Load())
		}
		if _, ok := c.missingDesiredPasses[key]; ok {
			t.Fatal("expected missingDesiredPasses cleared")
		}
		if _, ok := c.missingDesiredSince[key]; ok {
			t.Fatal("expected missingDesiredSince cleared")
		}
		c.gcRetryMu.Lock()
		_, hasBackoff := c.gcRetryBackoff[liveUIDKey]
		c.gcRetryMu.Unlock()
		if hasBackoff {
			t.Fatal("expected gcRetryBackoff cleared for liveUIDKey")
		}
		if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
			t.Fatalf("expected stateSyncRetryAt kept, got pending=%v due=%v", pending, due)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected 0 POSTs and previous snapshot P preserved, posts=%d", posts.Load())
		}
		refSnap := c.orphanRefSnap.Load()
		if refSnap == nil {
			t.Fatal("expected orphanRefSnap published")
		}
		for _, want := range []string{snapS, snapN, snapP, snapR} {
			if !refSnap.refs[want] {
				t.Fatalf("expected snapshot %s recorded in orphan refs, got %v", want, refSnap.refs)
			}
		}
		for _, wantBkt := range []string{"bkt-s", "mk-bkt", "bkt-r"} {
			if !refSnap.refBuckets[wantBkt] {
				t.Fatalf("expected bucket %s recorded in orphan refBuckets, got %v", wantBkt, refSnap.refBuckets)
			}
		}
		rawB, err := dyn.Tracker().Get(hibernautGVR, "default", name)
		gotB, ok := rawB.(*unstructured.Unstructured)
		if err != nil || !ok || gotB.GetUID() != "sm-B" || len(gotB.GetFinalizers()) == 0 {
			t.Fatalf("expected replacement sm-B intact with finalizer in tracker, got %v err=%v", rawB, err)
		}
		for _, a := range dyn.Actions() {
			if a.GetResource() == hibernautGVR && (a.GetVerb() == "update" || a.GetVerb() == "delete" || a.GetVerb() == "patch") {
				t.Fatalf("expected zero update/delete/patch actions on hibernauts for sm-B, got %s (subresource=%q)", a.GetVerb(), a.GetSubresource())
			}
		}
	})
}

func TestWatchdogRollbackGCRefreshOrdering(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 7, 15, 0, 0, time.UTC)
	snapN := workload.FormatShardedSnapshotID("rb-0", time.Unix(1797031100, 0))
	snapQ := workload.FormatShardedSnapshotID("rb-0", time.Unix(1797031200, 0))
	snapInProg := workload.FormatShardedSnapshotID("rb-0", time.Unix(1797031300, 0))

	for _, mode := range []string{"first_refresh", "second_refresh", "sync_after_refresh", "same_uid_drifted_refresh"} {
		t.Run(mode, func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
			posts := countStatePosts(srv)
			name := "rb-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			status := map[string]any{
				"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt":    now.Add(-2 * time.Hour).Format(time.RFC3339),
				"inProgressSnapshotID":     snapInProg,
				"inProgressSnapshotBucket": "mk-bkt",
				"captureDeadline":          now.Add(-45 * time.Second).Format(time.RFC3339),
				"containerName":            "trainer",
				"crossCluster":             true,
				"currentNode":              "node-a",
				"lastTransitionTime":       now.Add(-time.Minute).Format(time.RFC3339),
			}
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", status)
			var kubeObjs []runtime.Object
			if mode == "second_refresh" {
				kubeObjs = append(kubeObjs, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: name + "-1", Namespace: "default",
						Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
					},
					Spec:   corev1.PodSpec{NodeName: "node-b"},
					Status: corev1.PodStatus{Phase: corev1.PodPending},
				})
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var updated, saw atomic.Bool
			var gets atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					updated.Store(true)
					if mode == "first_refresh" {
						written := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
						rep := written.DeepCopy()
						rep.SetUID("sm-B")
						_ = unstructured.SetNestedField(rep.Object, snapN, "status", "lastSnapshotID")
						_ = unstructured.SetNestedField(rep.Object, "mk-bkt", "status", "snapshotBucket")
						_ = unstructured.SetNestedField(rep.Object, "Migrating", "status", "phase")
						if err := dyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
							return true, nil, err
						}
						return true, written, nil
					}
				}
				return false, nil, nil
			})
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() != name || !updated.Load() {
					return false, nil, nil
				}
				g := gets.Add(1)
				if mode == "first_refresh" {
					obj, err := dyn.Tracker().Get(hibernautGVR, "default", name)
					if err == nil && obj.(*unstructured.Unstructured).GetUID() == "sm-B" {
						saw.Store(true)
					}
					return true, obj, err
				}
				if (mode == "second_refresh" || mode == "sync_after_refresh") && g >= 2 {
					rep := sm.DeepCopy()
					rep.SetUID("sm-B")
					_ = unstructured.SetNestedField(rep.Object, "Migrating", "status", "phase")
					_ = unstructured.SetNestedField(rep.Object, snapN, "status", "lastSnapshotID")
					saw.Store(true)
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, rep, nil
				}
				if mode == "same_uid_drifted_refresh" && g == 1 {
					obj, err := dyn.Tracker().Get(hibernautGVR, "default", name)
					if err != nil {
						return true, nil, err
					}
					drifted := obj.(*unstructured.Unstructured).DeepCopy()
					_ = unstructured.SetNestedField(drifted.Object, snapQ, "status", "lastSnapshotID")
					_ = unstructured.SetNestedField(drifted.Object, "Migrating", "status", "phase")
					_ = unstructured.SetNestedField(drifted.Object, "node-a", "status", "targetNode")
					saw.Store(true)
					return true, drifted, nil
				}
				return false, nil, nil
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(kubeObjs...), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			if mode == "sync_after_refresh" {
				c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
			}
			dm := desiredMigration{
				Namespace: "default", Name: name, LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: name, FallbackPolicy: workload.FallbackFail,
			}
			out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
			c.WaitAsyncDeletes()
			if !saw.Load() {
				t.Fatalf("expected hook triggered (updated=%v gets=%d)", updated.Load(), gets.Load())
			}
			if mode == "same_uid_drifted_refresh" {
				if replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected same-UID rollback to succeed, got replaced=%v out=%v", replaced, out)
				}
				outLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
				if outLast != snapQ {
					t.Fatalf("expected freshest refreshed CR returned downstream, got last=%q", outLast)
				}
				ws, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.Phase != "Failed" {
					t.Fatalf("expected rollback sync to use status decision input (empty/Failed), got ws=%+v err=%v", ws, err)
				}
				if srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatal("expected expired N deleted on same-UID rollback")
				}
				return
			}
			if !replaced || out == nil || out.GetUID() != "sm-B" {
				t.Fatalf("expected replaced=true with sm-B, got replaced=%v out=%v", replaced, out)
			}
			if posts.Load() != 0 {
				t.Fatalf("expected 0 state.json POSTs before abort, got %d", posts.Load())
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatal("expected expired snapshot N preserved after UID replacement")
			}
		})
	}
}

func TestStockoutAndPendingRecreateUIDStopPropagation(t *testing.T) {
	ctx := t.Context()
	snapP := workload.FormatShardedSnapshotID("sp-0", time.Unix(1797032100, 0))
	snapN := workload.FormatShardedSnapshotID("sp-0", time.Unix(1797032200, 0))
	snapQ := workload.FormatShardedSnapshotID("sp-0", time.Unix(1797032300, 0))

	t.Run("stockout_stops_reconcile_before_watchdog_and_heartbeat", func(t *testing.T) {
		for _, mode := range []string{"pre_sync_get1", "sync_get2", "post_eviction_sync"} {
			t.Run(mode, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "so-stop-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				job := makeCrossClusterStockoutJob(name, types.UID("uid-"+name))
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
					"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
				})
				sm.SetAnnotations(map[string]string{workload.AnnotationHydratedResetEpoch: "2"})
				if mode == "post_eviction_sync" {
					_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "restoreAttempts")
				}
				wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
				kube := k8sfake.NewSimpleClientset(job)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, c, old)
				attachKueueWorkloadLister(t, c, wl)
				pod := makeUnschedulableJobPod(job, name+"-0", now.Add(-time.Hour))
				if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if mode != "post_eviction_sync" {
					if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
						LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
						HibernautUID: "sm-B", LastSnapshotID: snapQ, SnapshotBucket: "mk-bkt",
						ContainerName: "trainer", Phase: "Migrating", UpdatedAt: now,
					}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "sync_get2" {
					c.recordPendingPreTransition(key, "sm-A", 2, "old-charge", now.Add(-time.Minute))
				}
				c.lastStateHeartbeat[key] = time.Time{}
				c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))

				var gets atomic.Int32
				var saw, suspendedA atomic.Bool
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						obj := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
						if ph, _, _ := unstructured.NestedString(obj.Object, "status", "phase"); ph == "Suspended" {
							suspendedA.Store(true)
						}
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name {
						return false, nil, nil
					}
					g := gets.Add(1)
					trigger := (mode == "pre_sync_get1" && g >= 1) ||
						(mode == "sync_get2" && g >= 2) ||
						(mode == "post_eviction_sync" && suspendedA.Load())
					if trigger {
						if mode == "post_eviction_sync" && !saw.Load() {
							c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
						}
						rep := old.DeepCopy()
						rep.SetUID("sm-B")
						_ = unstructured.SetNestedField(rep.Object, snapQ, "status", "lastSnapshotID")
						saw.Store(true)
						_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
						return true, rep, nil
					}
					return false, nil, nil
				})
				posts := countStatePosts(srv)
				dyn.ClearActions()
				c.reconcileWorkloads(ctx)
				if !saw.Load() {
					t.Fatalf("expected replacement injected (gets=%d suspendedA=%v)", gets.Load(), suspendedA.Load())
				}
				if !c.lastStateHeartbeat[key].IsZero() {
					t.Fatalf("expected heartbeat not advanced on replacement, got %v", c.lastStateHeartbeat[key])
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected stateSyncRetryAt preserved on replacement")
				}
				if mode == "post_eviction_sync" {
					// Exactly 1 POST from pre-eviction sync (while still sm-A), 0 from post-eviction or heartbeat.
					// Exactly 3 GETs: GET 1, pre-eviction sync GET, post-eviction sync GET (no heartbeat GET).
					if posts.Load() != 1 || gets.Load() != 3 {
						t.Fatalf("expected 1 pre-eviction POST and 3 GETs (no heartbeat), got posts=%d gets=%d", posts.Load(), gets.Load())
					}
					evList, err := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
					if err != nil {
						t.Fatal(err)
					}
					foundA := false
					for _, ev := range evList.Items {
						if ev.Reason == events.ReasonStockoutSuspended && ev.InvolvedObject.Kind == "Hibernaut" {
							if ev.InvolvedObject.UID != "sm-A" {
								t.Fatalf("expected StockoutSuspended event on sm-A, got uid=%s", ev.InvolvedObject.UID)
							}
							foundA = true
						}
					}
					if !foundA {
						t.Fatal("expected StockoutSuspended event emitted for sm-A")
					}
				} else {
					wantGets := int32(1)
					if mode == "sync_get2" {
						wantGets = 2
					}
					if posts.Load() != 0 || gets.Load() != wantGets {
						t.Fatalf("expected 0 POSTs and %d GETs (stopped before heartbeat), got posts=%d gets=%d", wantGets, posts.Load(), gets.Load())
					}
					ws, err := cli.LoadWorkloadState(ctx, key)
					if err != nil || ws == nil || ws.HibernautUID != "sm-B" || ws.LastSnapshotID != snapQ {
						t.Fatalf("expected stored sm-B/%s preserved, got ws=%+v err=%v", snapQ, ws, err)
					}
				}
				// Next pass without the unschedulable Pod must live-verify and emit 0 stale POSTs.
				if err := kube.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				beforePass2 := posts.Load()
				c.reconcileWorkloads(ctx)
				if posts.Load() != beforePass2 {
					t.Fatalf("expected 0 stale POSTs on pass 2, got %d", posts.Load()-beforePass2)
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected stateSyncRetryAt preserved on pass 2")
				}
			})
		}
	})

	t.Run("stockout_status_update_response_uid_replacement", func(t *testing.T) {
		for _, postEvict := range []bool{false, true} {
			sub := "non_kueue_unsuspend"
			if postEvict {
				sub = "post_eviction_suspend"
			}
			t.Run(sub, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "so-upd-" + strings.ReplaceAll(sub, "_", "-")
				key := "default/" + name
				cli, srv := newSignedRetryCarryGCS(t, snapN)
				phase := "Suspended"
				if postEvict {
					phase = "Migrating"
				}
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": phase, "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "restoreAttempts": int64(1),
					"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
				})
				var dynObjs []runtime.Object
				dynObjs = append(dynObjs, sm)
				if postEvict {
					dynObjs = append(dynObjs, makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-job", ""))
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), dynObjs...)
				var saw atomic.Bool
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						rep := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
						rep.SetUID("sm-B")
						saw.Store(true)
						return true, rep, nil
					}
					return false, nil, nil
				})
				kube := k8sfake.NewSimpleClientset()
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				posts := countStatePosts(srv)
				dm := desiredMigration{
					Namespace: "default", Name: name, LogicalKey: key,
					WorkloadKind: workload.KindJob, WorkloadName: name,
					OwnerAPIVer: "batch/v1", OwnerUID: "uid-job",
					CrossCluster: postEvict,
				}
				replaced := c.evictWorkloadOnStockoutChecked(ctx, sm, dm, nil, 5*time.Minute)
				if !saw.Load() || !replaced {
					t.Fatalf("expected replaced=true on status update UID change (saw=%v replaced=%v)", saw.Load(), replaced)
				}
				if _, _, _, hasPre := c.snapshotSuppressionEntries(key); hasPre {
					t.Fatal("expected no phase-only carry recorded for replacement CR")
				}
				if postEvict {
					// Only the pre-eviction sync POST ran; post-eviction sync was skipped.
					if posts.Load() != 1 {
						t.Fatalf("expected 1 pre-eviction POST and no post-eviction POST, got %d", posts.Load())
					}
					evList, err := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
					if err != nil {
						t.Fatal(err)
					}
					foundA := false
					for _, ev := range evList.Items {
						if ev.Reason == events.ReasonStockoutSuspended && ev.InvolvedObject.Kind == "Hibernaut" {
							if ev.InvolvedObject.UID != "sm-A" {
								t.Fatalf("expected StockoutSuspended event on sm-A, got %s", ev.InvolvedObject.UID)
							}
							foundA = true
						}
					}
					if !foundA {
						t.Fatal("expected StockoutSuspended event emitted for sm-A")
					}
				}
			})
		}
	})

	t.Run("pending_recreate_stops_on_replacement_without_removing_pod", func(t *testing.T) {
		for _, mode := range []string{"live_get", "fail_closed_sync", "cold_restart_sync"} {
			t.Run(mode, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "pr-stop-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				fb := workload.FallbackFail
				if mode == "cold_restart_sync" {
					fb = workload.FallbackColdRestart
				}
				job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
				job.Annotations = map[string]string{
					workload.AnnotationCrossCluster:   "true",
					workload.AnnotationFallbackPolicy: fb,
				}
				cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"incompatibleAccelerators": []any{"nvidia-l4"},
					"lastTransitionTime":       now.Add(-time.Hour).Format(time.RFC3339),
				})
				_ = unstructured.SetNestedField(sm.Object, fb, "spec", "fallbackPolicy")
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				kube := k8sfake.NewSimpleClientset(job)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", incompatibleAccelPendingTimeout: time.Minute,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, c, old)

				pod := makeUnschedulableJobPod(job, name+"-0", now.Add(-10*time.Minute))
				pod.Annotations[annRestoreFrom] = snapN
				pod.Spec.Affinity = &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "cloud.google.com/gke-accelerator",
									Operator: corev1.NodeSelectorOpNotIn,
									Values:   []string{"nvidia-l4"},
								}},
							}},
						},
					},
				}
				if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if mode == "fail_closed_sync" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				}
				if mode == "cold_restart_sync" {
					c.recordSuppressedStateSlot(key, "sm-A", 0, "old-sig", 1)
				}
				c.lastStateHeartbeat[key] = time.Time{}

				var gets, statusUpdates atomic.Int32
				var saw atomic.Bool
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						statusUpdates.Add(1)
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name {
						return false, nil, nil
					}
					g := gets.Add(1)
					if (mode == "live_get" && g >= 1) || (mode != "live_get" && statusUpdates.Load() >= 1) {
						rep := old.DeepCopy()
						rep.SetUID("sm-B")
						_ = unstructured.SetNestedField(rep.Object, snapQ, "status", "lastSnapshotID")
						saw.Store(true)
						_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
						return true, rep, nil
					}
					return false, nil, nil
				})
				posts := countStatePosts(srv)
				c.reconcileWorkloads(ctx)
				if !saw.Load() {
					t.Fatalf("expected replacement injected (gets=%d updates=%d)", gets.Load(), statusUpdates.Load())
				}
				if mode == "live_get" && statusUpdates.Load() != 0 {
					t.Fatalf("expected sm-B not updated on live_get replacement, got %d updates", statusUpdates.Load())
				}
				if posts.Load() != 0 {
					t.Fatalf("expected 0 state.json POSTs (stopped before heartbeat), got %d", posts.Load())
				}
				gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil || gotPod.DeletionTimestamp != nil || len(gotPod.OwnerReferences) == 0 {
					t.Fatalf("expected Pod neither deleted nor disowned, got pod=%v err=%v", gotPod, err)
				}
				if !c.lastStateHeartbeat[key].IsZero() {
					t.Fatalf("expected heartbeat not advanced on replacement, got %v", c.lastStateHeartbeat[key])
				}
				if mode == "fail_closed_sync" {
					if _, ok := c.getPendingNewSnapshotCommit(key); ok {
						t.Fatal("expected sm-A pending commit dropped on replacement")
					}
				}
				// Next pass with Pod removed must still not write stale sm-A/N.
				if err := kube.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("expected 0 stale POSTs on pass 2, got %d", posts.Load())
				}
			})
		}
	})
}

func TestLiveHeartbeatVerificationAcrossLaggingInformer(t *testing.T) {
	ctx := t.Context()
	snapN := workload.FormatShardedSnapshotID("mc-0", time.Unix(1797033100, 0))
	snapQ := workload.FormatShardedSnapshotID("mc-0", time.Unix(1797033200, 0))

	setupLagging := func(t *testing.T, name string, nowFn func() time.Time) (
		*Controller, *dynamicfake.FakeDynamicClient, *k8sfake.Clientset,
		*gcsstore.Client, *fakeCtrlGCSServer, *batchv1.Job,
		*unstructured.Unstructured, *unstructured.Unstructured, func(*unstructured.Unstructured),
	) {
		t.Helper()
		now := nowFn()
		key := "default/" + name
		job := makeCrossClusterStockoutJob(name, types.UID("uid-"+name))
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
			"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
		})
		wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
		kube := k8sfake.NewSimpleClientset(job)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: nowFn, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		idx := attachHibernautLister(t, c, old)
		attachKueueWorkloadLister(t, c, wl)
		cleared := old.DeepCopy()
		_ = unstructured.SetNestedField(cleared.Object, "", "status", "lastSnapshotID")
		if err := dyn.Tracker().Update(hibernautGVR, cleared, "default"); err != nil {
			t.Fatal(err)
		}
		if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, cleared, key, true, snapN); err != nil {
			t.Fatal(err)
		}
		c.lastStateHeartbeat[key] = time.Time{}
		return c, dyn, kube, cli, srv, job, old, cleared, func(u *unstructured.Unstructured) {
			if err := idx.Update(u.DeepCopy()); err != nil {
				t.Errorf("update lister: %v", err)
			}
		}
	}

	t.Run("live_empty_sync_peer_clear_and_stockout_keep_blocking_stale_save", func(t *testing.T) {
		for _, mode := range []string{"live_empty_sync", "peer_allow_empty_clear", "stockout_live_read"} {
			t.Run(mode, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "mc-keep-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				c, _, kube, cli, srv, job, old, cleared, _ := setupLagging(t, name, func() time.Time { return now })
				c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
				c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
				c.reconcileWorkloads(ctx)
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected contradicted pending commit dropped on pass 1")
				}
				if !c.lastStateHeartbeat[key].IsZero() {
					t.Fatalf("expected heartbeat not advanced on pass 1, got %v", c.lastStateHeartbeat[key])
				}
				switch mode {
				case "live_empty_sync":
					if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, cleared, key, workloadStateSyncOptions{}); err != nil {
						t.Fatal(err)
					}
				case "peer_allow_empty_clear":
					if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, cleared, key, true, snapN); err != nil {
						t.Fatal(err)
					}
				case "stockout_live_read":
					pod := makeUnschedulableJobPod(job, name+"-0", now.Add(-time.Hour))
					if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				posts := countStatePosts(srv)
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("expected 0 stale POSTs while lister lags, got %d", posts.Load())
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
					t.Fatal("expected no lingering retry after clean empty skip")
				}
				ws, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.LastSnapshotID != "" {
					t.Fatalf("expected stored LastSnapshotID empty, got ws=%+v err=%v", ws, err)
				}
			})
		}
	})

	t.Run("mid_pass_informer_advance_skips_stale_local_sm", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "mc-mid", "default/mc-mid"
		c, dyn, kube, cli, srv, _, _, cleared, updateIdx := setupLagging(t, name, func() time.Time { return now })
		var advanced atomic.Bool
		kube.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetNamespace() == "default" && advanced.CompareAndSwap(false, true) {
				updateIdx(cleared)
			}
			return false, nil, nil
		})
		posts := countStatePosts(srv)
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if !advanced.Load() {
			t.Fatal("expected informer to advance mid-pass")
		}
		if posts.Load() != 0 || countHibernautGets(dyn) != 1 {
			t.Fatalf("expected 1 live verification GET and 0 POSTs for stale local sm, posts=%d gets=%d", posts.Load(), countHibernautGets(dyn))
		}
		if !c.lastStateHeartbeat[key].IsZero() {
			t.Fatalf("expected heartbeat not advanced on skipped sync, got %v", c.lastStateHeartbeat[key])
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.LastSnapshotID != "" {
			t.Fatalf("expected stored LastSnapshotID empty, got ws=%+v err=%v", ws, err)
		}

		// Once the informer has converged to empty Last, no heartbeat GET or POST runs.
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 || countHibernautGets(dyn) != 0 {
			t.Fatalf("expected 0 POSTs and 0 GETs after informer convergence, posts=%d gets=%d", posts.Load(), countHibernautGets(dyn))
		}

		// Unready informer (informerGen > 0) and no informer (informerGen == 0) also emit 0 stale POSTs.
		c.informerGen.Store(1)
		c.informersSynced.Store(false)
		c.reconcileWorkloads(ctx)
		c.informerGen.Store(0)
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 stale POSTs with unready or absent informer, got %d", posts.Load())
		}
	})

	t.Run("reselection_same_n_and_different_q_across_failed_save", func(t *testing.T) {
		for _, slotted := range []bool{false, true} {
			sub := "zero_slot"
			if slotted {
				sub = "slot_block"
			}
			t.Run(sub, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "mc-resel-" + strings.ReplaceAll(sub, "_", "-")
				key := "default/" + name
				c, dyn, _, cli, srv, _, old, _, _ := setupLagging(t, name, func() time.Time { return now })

				liveQ := old.DeepCopy()
				_ = unstructured.SetNestedField(liveQ.Object, snapQ, "status", "lastSnapshotID")
				if err := dyn.Tracker().Update(hibernautGVR, liveQ, "default"); err != nil {
					t.Fatal(err)
				}
				input := old.DeepCopy()
				if slotted {
					_ = unstructured.SetNestedField(input.Object, int64(1), "status", "restoreAttempts")
				}
				var failPost atomic.Bool
				failPost.Store(true)
				srv.setFault(func(r *http.Request, _, obj string) int {
					if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") && failPost.Load() {
						return http.StatusServiceUnavailable
					}
					return 0
				})
				dyn.ClearActions()
				if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, input, key, workloadStateSyncOptions{verifyLiveSelection: true}); err == nil {
					t.Fatal("expected 503 saving Q")
				}
				if g := countHibernautGets(dyn); g != 1 {
					t.Fatalf("expected 1 live verification GET before failed save, got %d", g)
				}

				// Next lagging pass with cached A/N must re-read live and save Q, never N.
				failPost.Store(false)
				c.reconcileWorkloads(ctx)
				ws, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.LastSnapshotID != snapQ {
					t.Fatalf("expected Q saved instead of stale N, got ws=%+v err=%v", ws, err)
				}

				// Syncing fresh Q directly without verifyLiveSelection incurs 0 extra Hibernaut GETs.
				dyn.ClearActions()
				if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, liveQ, key, workloadStateSyncOptions{}); err != nil {
					t.Fatal(err)
				}
				if g := countHibernautGets(dyn); g != 0 {
					t.Fatalf("expected 0 extra GETs for Q, got %d", g)
				}

				// Live re-selection of the same N persists N after live confirmation.
				if err := dyn.Tracker().Update(hibernautGVR, old, "default"); err != nil {
					t.Fatal(err)
				}
				now = now.Add(time.Second)
				if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, input, key, workloadStateSyncOptions{verifyLiveSelection: true}); err != nil || res.skipped {
					t.Fatalf("expected verified save when live re-selected N, got res=%+v err=%v", res, err)
				}
				ws, err = cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.LastSnapshotID != snapN {
					t.Fatalf("expected N saved after live re-selection, got ws=%+v err=%v", ws, err)
				}
			})
		}
	})

	t.Run("uid_mismatch_blocks_stale_save_across_lagging_passes", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "mc-uid", "default/mc-uid"
		c, dyn, _, cli, srv, _, old, _, _ := setupLagging(t, name, func() time.Time { return now })
		repB := old.DeepCopy()
		repB.SetUID("sm-B")
		_ = unstructured.SetNestedField(repB.Object, snapQ, "status", "lastSnapshotID")
		if err := dyn.Tracker().Update(hibernautGVR, repB, "default"); err != nil {
			t.Fatal(err)
		}
		posts := countStatePosts(srv)
		for pass := 1; pass <= 4; pass++ {
			c.reconcileWorkloads(ctx)
			if posts.Load() != 0 {
				t.Fatalf("pass %d: expected 0 POSTs, got %d", pass, posts.Load())
			}
			if !c.lastStateHeartbeat[key].IsZero() {
				t.Fatalf("pass %d: expected heartbeat not advanced, got %v", pass, c.lastStateHeartbeat[key])
			}
		}
		// Syncing fresh sm-B directly incurs 0 extra GETs, and a later lagging pass preserves sm-B/Q.
		dyn.ClearActions()
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, repB, key, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		if g := countHibernautGets(dyn); g != 0 {
			t.Fatalf("expected 0 extra GETs for sm-B, got %d", g)
		}
		posts = countStatePosts(srv)
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 stale POSTs after syncing sm-B, got %d", posts.Load())
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.HibernautUID != "sm-B" || ws.LastSnapshotID != snapQ {
			t.Fatalf("expected sm-B/%s preserved, got ws=%+v err=%v", snapQ, ws, err)
		}
	})
}

func TestSlotBlockPeerClearResolvesPendingCommit(t *testing.T) {
	ctx := t.Context()
	snapN := workload.FormatShardedSnapshotID("sb-0", time.Unix(1797034100, 0))
	snapQ := workload.FormatShardedSnapshotID("sb-0", time.Unix(1797034200, 0))

	for _, mode := range []string{"drop_stale_44s_to_46s", "preserve_in_progress", "preserve_concurrent_newer"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			name := "sb-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			job := makeCrossClusterStockoutJob(name, types.UID("uid-"+name))
			cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
			sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
				"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreInterruptions": int64(1),
				"lastTransitionTime":   now.Add(-44 * time.Second).Format(time.RFC3339),
			})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.reconcileWorkloads(ctx)
			old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			attachHibernautLister(t, c, old)
			cleared := old.DeepCopy()
			_ = unstructured.SetNestedField(cleared.Object, "", "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(cleared.Object, int64(0), "status", "restoreInterruptions")
			if mode == "preserve_in_progress" {
				_ = unstructured.SetNestedField(cleared.Object, snapN, "status", "inProgressSnapshotID")
			}
			if err := dyn.Tracker().Update(hibernautGVR, cleared, "default"); err != nil {
				t.Fatal(err)
			}
			if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, cleared, key, true, snapN); err != nil {
				t.Fatal(err)
			}
			if mode == "preserve_concurrent_newer" {
				var once atomic.Bool
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() == name && once.CompareAndSwap(false, true) {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					}
					return false, nil, nil
				})
			}
			posts := countStatePosts(srv)
			c.lastStateHeartbeat[key] = time.Time{}
			c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
			c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
			c.reconcileWorkloads(ctx)
			if posts.Load() != 0 {
				t.Fatalf("pass 1: expected 0 POSTs, got %d", posts.Load())
			}
			switch mode {
			case "drop_stale_44s_to_46s":
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected obsolete pending commit (sm-A, N) dropped")
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
					t.Fatal("expected retry cleared after obsolete pending commit dropped")
				}
				now = now.Add(2 * time.Second)
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 2 (46s): expected 0 POSTs, got %d", posts.Load())
				}
				if ws, err := cli.LoadWorkloadState(ctx, key); err != nil || ws == nil || ws.LastSnapshotID != "" {
					t.Fatalf("expected stored LastSnapshotID empty, got ws=%+v err=%v", ws, err)
				}
			case "preserve_in_progress":
				if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapN {
					t.Fatalf("expected active in-progress pending commit preserved, got ok=%v p=%+v", ok, p)
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected retry preserved while in-progress pending commit remains")
				}
				// Pass 2 (50s, zero-slot, past the 5s retry re-arm) must still live-confirm and defer without POSTing N.
				now = now.Add(6 * time.Second)
				dyn.ClearActions()
				c.reconcileWorkloads(ctx)
				if countHibernautGets(dyn) == 0 {
					t.Fatal("pass 2 (50s): expected live GET once re-armed retry became due")
				}
				if posts.Load() != 0 {
					t.Fatalf("pass 2 (50s): expected 0 POSTs while N is still in progress, got %d", posts.Load())
				}
				if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapN {
					t.Fatalf("pass 2: expected in-progress pending commit preserved, got ok=%v p=%+v", ok, p)
				}
				// Once live commits Last == N, the next due pass persists N and consumes the intent.
				committed := cleared.DeepCopy()
				_ = unstructured.SetNestedField(committed.Object, snapN, "status", "lastSnapshotID")
				_ = unstructured.SetNestedField(committed.Object, "", "status", "inProgressSnapshotID")
				if err := dyn.Tracker().Update(hibernautGVR, committed, "default"); err != nil {
					t.Fatal(err)
				}
				now = now.Add(6 * time.Second)
				c.reconcileWorkloads(ctx)
				if ws, err := cli.LoadWorkloadState(ctx, key); err != nil || ws == nil || ws.LastSnapshotID != snapN {
					t.Fatalf("pass 3: expected N committed, got ws=%+v err=%v", ws, err)
				}
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("pass 3: expected pending commit consumed")
				}
			case "preserve_concurrent_newer":
				if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapQ {
					t.Fatalf("expected newer concurrent pending commit Q preserved, got ok=%v p=%+v", ok, p)
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected retry preserved while newer pending commit remains")
				}
				if !c.lastStateHeartbeat[key].IsZero() {
					t.Fatalf("expected heartbeat not advanced, got %v", c.lastStateHeartbeat[key])
				}
			}
		})
	}
}

func TestContradictedPendingAndLiveVerificationAcrossLiveReads(t *testing.T) {
	ctx := t.Context()
	snapP := workload.FormatShardedSnapshotID("cp-0", time.Unix(1797035100, 0))
	snapN := workload.FormatShardedSnapshotID("cp-0", time.Unix(1797035200, 0))
	snapQ := workload.FormatShardedSnapshotID("cp-0", time.Unix(1797035300, 0))

	applyLiveOutcome := func(t *testing.T, dyn *dynamicfake.FakeDynamicClient, old *unstructured.Unstructured, outcome string) {
		t.Helper()
		switch outcome {
		case "empty_last", "empty_last_in_progress", "empty_last_suspended":
			cp := old.DeepCopy()
			_ = unstructured.SetNestedField(cp.Object, "", "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(cp.Object, int64(0), "status", "restoreInterruptions")
			if outcome == "empty_last_in_progress" {
				_ = unstructured.SetNestedField(cp.Object, snapN, "status", "inProgressSnapshotID")
			}
			if outcome == "empty_last_suspended" {
				_ = unstructured.SetNestedField(cp.Object, "Suspended", "status", "phase")
			}
			if err := dyn.Tracker().Update(hibernautGVR, cp, "default"); err != nil {
				t.Fatal(err)
			}
		case "not_found":
			if err := dyn.Tracker().Delete(hibernautGVR, "default", old.GetName()); err != nil {
				t.Fatal(err)
			}
		case "uid_mismatch":
			rep := old.DeepCopy()
			rep.SetUID("sm-B")
			_ = unstructured.SetNestedField(rep.Object, snapQ, "status", "lastSnapshotID")
			if err := dyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
				t.Fatal(err)
			}
		}
	}

	t.Run("heartbeat_zero_reset_between_retries", func(t *testing.T) {
		for _, outcome := range []string{"empty_last", "not_found", "uid_mismatch", "empty_last_in_progress"} {
			for _, withPending := range []bool{false, true} {
				if outcome == "empty_last_in_progress" && !withPending {
					continue
				}
				t.Run(fmt.Sprintf("%s_pending_%v", outcome, withPending), func(t *testing.T) {
					now := time.Now().UTC().Truncate(time.Second)
					name := "hb-zr"
					key := "default/" + name
					job := makeCrossClusterStockoutJob(name, "uid-hb-zr")
					cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
					sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
						"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
					})
					sm.SetAnnotations(map[string]string{workload.AnnotationHydratedResetEpoch: "2"})
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					c.reconcileWorkloads(ctx)
					old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
					if err != nil {
						t.Fatal(err)
					}
					attachHibernautLister(t, c, old)
					applyLiveOutcome(t, dyn, old, outcome)
					if withPending {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					}
					c.recordSuppressedStateSlot(key, "sm-A", 2, "old-sig", 3)
					c.lastStateHeartbeat[key] = time.Now()
					c.markWorkloadStateSyncRetry(key, now)

					posts := countStatePosts(srv)
					c.reconcileWorkloads(ctx)
					if outcome == "empty_last_in_progress" {
						if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapN {
							t.Fatalf("expected in-progress pending commit preserved, got ok=%v p=%+v", ok, p)
						}
						now = now.Add(6 * time.Second)
						c.reconcileWorkloads(ctx)
						if posts.Load() != 0 {
							t.Fatalf("expected 0 stale POSTs on pass 2 while in progress, got %d", posts.Load())
						}
						if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapN {
							t.Fatalf("expected in-progress pending commit preserved on pass 2, got ok=%v p=%+v", ok, p)
						}
						return
					}
					if _, ok := c.getPendingNewSnapshotCommit(key); ok {
						t.Fatal("expected contradicted pending commit dropped")
					}
					// Clear suppression to confirm live heartbeat verification alone blocks pass 2.
					c.clearSuppressedStateSlot(key)
					now = now.Add(6 * time.Second)
					c.reconcileWorkloads(ctx)
					if posts.Load() != 0 {
						t.Fatalf("expected 0 stale POSTs on pass 2, got %d", posts.Load())
					}
					pending, _ := c.workloadStateSyncRetryState(key, now)
					if (outcome == "not_found" || outcome == "uid_mismatch") && !pending {
						t.Fatalf("expected stateSyncRetryAt preserved on %s", outcome)
					}
					if outcome == "empty_last" && pending {
						t.Fatal("expected stateSyncRetryAt cleared on same-UID empty_last")
					}
				})
			}
		}
	})

	t.Run("sync_zero_reset_unsigned_and_signed", func(t *testing.T) {
		for _, signed := range []bool{false, true} {
			for _, outcome := range []string{"empty_last", "not_found", "uid_mismatch"} {
				t.Run(fmt.Sprintf("signed_%v_%s", signed, outcome), func(t *testing.T) {
					now := time.Date(2026, 12, 25, 7, 30, 0, 0, time.UTC)
					const name, key = "sync-zr", "default/sync-zr"
					cli, srv := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
					cli.NamespaceIsolation = true
					cli.RetryMaxAttempts = 1
					if signed {
						cli.SetManifestHMACKey([]byte("controller-rc-hmac-0123456789012"), true)
					}
					sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
					})
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					applyLiveOutcome(t, dyn, sm, outcome)
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					// Matching pending commit makes signed saves take the knownNewCommit
					// path into clearSuppressionOnZeroReset instead of enterEpochCheck.
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					c.recordSuppressedStateSlot(key, "sm-A", 0, "old-sig", 1)
					posts := countStatePosts(srv)

					wantNotFound := outcome == "not_found"
					res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
					if err != nil || !res.skipped || res.notFound != wantNotFound || posts.Load() != 0 {
						t.Fatalf("expected skip (notFound=%v) with 0 POSTs in same call, got res=%+v err=%v posts=%d", wantNotFound, res, err, posts.Load())
					}
					if _, ok := c.getPendingNewSnapshotCommit(key); ok {
						t.Fatal("expected contradicted pending commit dropped")
					}
					c.clearSuppressedStateSlot(key)
					res, err = c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{verifyLiveSelection: true})
					if err != nil || !res.skipped || res.notFound != wantNotFound || posts.Load() != 0 {
						t.Fatalf("expected verified follow-up call skipped (notFound=%v), got res=%+v err=%v posts=%d", wantNotFound, res, err, posts.Load())
					}
				})
			}
		}
	})

	t.Run("stockout_get1_empty_last_not_found_and_uid_mismatch", func(t *testing.T) {
		for _, outcome := range []string{"empty_last", "empty_last_suspended", "not_found", "uid_mismatch"} {
			t.Run(outcome, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "so-g1-" + strings.ReplaceAll(outcome, "_", "-")
				key := "default/" + name
				job := makeCrossClusterStockoutJob(name, types.UID("uid-"+name))
				cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
					"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
				})
				wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
				kube := k8sfake.NewSimpleClientset(job)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, c, old)
				attachKueueWorkloadLister(t, c, wl)
				applyLiveOutcome(t, dyn, old, outcome)
				pod := makeUnschedulableJobPod(job, name+"-0", now.Add(-time.Hour))
				if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				// Seed a matching stale pending commit (sm-A, N) and a due retry.
				c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
				c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
				c.lastStateHeartbeat[key] = time.Time{}
				posts := countStatePosts(srv)

				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 1: expected 0 stale POSTs, got %d", posts.Load())
				}
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected contradicted pending commit dropped")
				}
				pending, _ := c.workloadStateSyncRetryState(key, now)
				if (outcome == "not_found" || outcome == "uid_mismatch") && !pending {
					t.Fatalf("expected stateSyncRetryAt preserved on %s", outcome)
				}
				if (outcome == "empty_last" || outcome == "empty_last_suspended") && pending {
					t.Fatalf("expected stateSyncRetryAt drained on %s", outcome)
				}

				// Remove the unschedulable Pod so stockout does not read again on pass 2.
				if err := kube.CoreV1().Pods("default").Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 2: expected 0 stale POSTs, got %d", posts.Load())
				}
			})
		}
	})

	t.Run("watchdog_live_read_empty_last_not_found_and_uid_mismatch", func(t *testing.T) {
		for _, outcome := range []string{"empty_last", "not_found", "uid_mismatch"} {
			t.Run(outcome, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "wd-rd-" + strings.ReplaceAll(outcome, "_", "-")
				key := "default/" + name
				job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
				job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
					"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				_ = unstructured.SetNestedField(old.Object, "Resumed", "status", "phase")
				applyLiveOutcome(t, dyn, old, outcome)
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				})
				attachHibernautLister(t, c, old)
				c.lastStateHeartbeat[key] = time.Time{}
				c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
				posts := countStatePosts(srv)

				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 1: expected 0 stale POSTs, got %d", posts.Load())
				}
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected contradicted pending commit dropped")
				}
				if !c.lastStateHeartbeat[key].IsZero() {
					t.Fatalf("expected heartbeat not advanced, got %v", c.lastStateHeartbeat[key])
				}
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 2: expected 0 stale POSTs, got %d", posts.Load())
				}
			})
		}
	})

	t.Run("sync_not_found_and_uid_mismatch_live_verify", func(t *testing.T) {
		for _, block := range []string{"zero_slot_pending", "slot_block_carry", "slot_block_same_uid_pending", "slot_block_other_uid_pending"} {
			for _, outcome := range []string{"not_found", "uid_mismatch"} {
				t.Run(block+"_"+outcome, func(t *testing.T) {
					now := time.Date(2026, 12, 25, 7, 45, 0, 0, time.UTC)
					const name, key = "sync-verify", "default/sync-verify"
					cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
					attempts := int64(0)
					if block == "slot_block_same_uid_pending" || block == "slot_block_other_uid_pending" {
						attempts = 1
					}
					sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true, "restoreAttempts": attempts,
					})
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					applyLiveOutcome(t, dyn, sm, outcome)
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					switch block {
					case "zero_slot_pending", "slot_block_same_uid_pending":
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					case "slot_block_other_uid_pending":
						c.markWorkloadStateNewSnapshotCommit(key, "sm-B", snapQ)
					default:
						c.recordPendingPreTransition(key, "sm-A", 0, "old-charge", now.Add(-time.Minute))
					}
					posts := countStatePosts(srv)
					wantNotFound := outcome == "not_found"

					res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
					if err != nil || !res.skipped || res.notFound != wantNotFound || posts.Load() != 0 {
						t.Fatalf("pass 1: expected skip (notFound=%v) with 0 POSTs, got res=%+v err=%v posts=%d", wantNotFound, res, err, posts.Load())
					}
					if block == "zero_slot_pending" || block == "slot_block_same_uid_pending" {
						if _, ok := c.getPendingNewSnapshotCommit(key); ok {
							t.Fatal("expected same-UID pending commit cleared")
						}
					} else if block == "slot_block_other_uid_pending" {
						if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-B" || p.snapshotID != snapQ {
							t.Fatalf("expected other-UID pending commit preserved, got ok=%v p=%+v", ok, p)
						}
					}
					// Pass 2 with verifyLiveSelection must perform 1 GET and skip with 0 POSTs.
					dyn.ClearActions()
					res, err = c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{verifyLiveSelection: true})
					if err != nil || !res.skipped || res.notFound != wantNotFound || posts.Load() != 0 || countHibernautGets(dyn) != 1 {
						t.Fatalf("pass 2: expected 1 GET skip (notFound=%v) and 0 POSTs, got res=%+v err=%v posts=%d gets=%d", wantNotFound, res, err, posts.Load(), countHibernautGets(dyn))
					}
				})
			}
		}
	})

	t.Run("reconcile_replacement_stops_resolve_pending", func(t *testing.T) {
		for _, mode := range []string{"target_node_stop", "expiry_stop_then_conflict", "preserves_other_uid_pending"} {
			t.Run(mode, func(t *testing.T) {
				now := time.Now().UTC().Truncate(time.Second)
				name := "rs-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
				job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
				cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
				status := map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
					"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
				}
				if mode != "target_node_stop" {
					status["lastSnapshotCreatedAt"] = now.Add(-2 * time.Hour).Format(time.RFC3339)
				}
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, status)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				kube := k8sfake.NewSimpleClientset(job)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, c, old)
				if mode != "target_node_stop" {
					c.defaultMaxSnapshotAge = time.Hour
				} else {
					pod := &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{
							Name: name + "-0", Namespace: "default", UID: "pod-0",
							Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
						},
						Spec:   corev1.PodSpec{NodeName: "node-a"},
						Status: corev1.PodStatus{Phase: corev1.PodPending},
					}
					if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				var statusCount atomic.Int32
				var saw atomic.Bool
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() != "status" {
						return false, nil, nil
					}
					if statusCount.Add(1) >= 2 {
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() == name && statusCount.Load() >= 1 {
						rep := old.DeepCopy()
						rep.SetUID("sm-B")
						_ = unstructured.SetNestedField(rep.Object, snapQ, "status", "lastSnapshotID")
						saw.Store(true)
						_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
						return true, rep, nil
					}
					return false, nil, nil
				})
				if mode == "preserves_other_uid_pending" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-B", snapQ)
				} else {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
				}
				c.lastStateHeartbeat[key] = time.Time{}
				posts := countStatePosts(srv)

				c.reconcileWorkloads(ctx)
				if !saw.Load() || posts.Load() != 0 {
					t.Fatalf("pass 1: expected replacement stop with 0 POSTs (saw=%v posts=%d)", saw.Load(), posts.Load())
				}
				if mode == "preserves_other_uid_pending" {
					if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-B" || p.snapshotID != snapQ {
						t.Fatalf("expected sm-B pending commit preserved, got ok=%v p=%+v", ok, p)
					}
				} else {
					if _, ok := c.getPendingNewSnapshotCommit(key); ok {
						t.Fatal("expected sm-A pending commit dropped")
					}
				}
				if mode == "target_node_stop" {
					if err := kube.CoreV1().Pods("default").Delete(ctx, name+"-0", metav1.DeleteOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				// Pass 2 hits a status conflict (expiry) or no Pod (target node); heartbeat must not write sm-A/N.
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 2: expected 0 stale POSTs, got %d", posts.Load())
				}
			})
		}
	})
}

func TestFilteredCarryDeliberateClearAndDefensiveGuards(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 8, 0, 0, 0, time.UTC)
	snapOld := workload.FormatShardedSnapshotID("dg-0", time.Unix(1797036000, 0))
	snapP := workload.FormatShardedSnapshotID("dg-0", time.Unix(1797036100, 0))
	snapN := workload.FormatShardedSnapshotID("dg-0", time.Unix(1797036200, 0))
	snapQ := workload.FormatShardedSnapshotID("dg-0", time.Unix(1797036300, 0))

	t.Run("carry_survives_allowed_filtered_save", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN)
		posts := countStatePosts(srv)
		const name, key = "dg-carry", "default/dg-carry"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreInterruptions": int64(1),
			"lastTransitionTime":   now.Add(-60 * time.Second).Format(time.RFC3339),
		})
		sm.SetAnnotations(map[string]string{workload.AnnotationHydratedResetEpoch: "2"})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		carryTS := now.Add(-2 * time.Minute)
		c.recordPendingPreTransition(key, "sm-A", 2, workloadStateRawChargeSignature(sm), carryTS)
		res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
		if err != nil || res.skipped || res.epochSuperseded || res.syncedSlotSig != "" || posts.Load() != 1 {
			t.Fatalf("expected allowed filtered save with empty syncedSlotSig, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		if _, _, pre, hasPre := c.snapshotSuppressionEntries(key); !hasPre || !pre.ts.Equal(carryTS) {
			t.Fatalf("expected pendingPreTransition carry retained, got hasPre=%v pre=%+v", hasPre, pre)
		}
	})

	t.Run("deliberate_clear_skips_live_epoch_check", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN)
		posts := countStatePosts(srv)
		const name, key = "dg-clear", "default/dg-clear"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreInterruptions": int64(1),
			"lastTransitionTime":   now.Add(-60 * time.Second).Format(time.RFC3339),
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.recordSuppressedStateSlot(key, "sm-A", 0, "old-sig", 1)
		if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, key, true); err != nil {
			t.Fatal(err)
		}
		if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, key, false, snapN); err != nil {
			t.Fatal(err)
		}
		if g := countHibernautGets(dyn); g != 0 || posts.Load() != 2 {
			t.Fatalf("expected 0 Hibernaut GETs and 2 POSTs on deliberate clears, got gets=%d posts=%d", g, posts.Load())
		}
	})

	t.Run("promotion_prev_gc_refresh_clears_pending_commit_after_failed_sync", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapOld, snapN, snapQ)
		const name, key = "dg-promo", "default/dg-promo"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapOld, "previousSnapshotBucket": "mk-bkt",
			"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
			"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		_, _, saw := installPostStatusReplacement(dyn, name, 1, func() *unstructured.Unstructured {
			rep := sm.DeepCopy()
			rep.SetUID("sm-B")
			_ = unstructured.SetNestedField(rep.Object, snapOld, "status", "lastSnapshotID")
			return rep
		})
		var failedPosts atomic.Int32
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				failedPosts.Add(1)
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
		out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
		c.WaitAsyncDeletes()
		if failedPosts.Load() == 0 || !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-B" {
			t.Fatalf("expected failed sync then prev_gc_refresh replacement (failedPosts=%d saw=%v replaced=%v out=%v)", failedPosts.Load(), saw.Load(), replaced, out)
		}
		if p, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatalf("expected pending commit cleared on prev_gc_refresh replacement, got %+v", p)
		}
		if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapOld, "trainer") {
			t.Fatal("expected previous snapshot preserved")
		}
	})

	t.Run("nil_update_status_and_orig_uid_guards", func(t *testing.T) {
		for _, mode := range []string{"nil_response", "mutated_uid_response"} {
			for _, site := range []string{"zero_fallback_prune", "abi_skew", "target_node", "watchdog_superseded"} {
				t.Run(site+"_"+mode, func(t *testing.T) {
					cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
					posts := countStatePosts(srv)
					name := "dg-" + strings.ReplaceAll(site, "_", "-")
					key := "default/" + name
					job := makeRetryCarryKueueJob(name, "uid-job", false)
					var sm *unstructured.Unstructured
					var kubeObjs []runtime.Object
					switch site {
					case "zero_fallback_prune":
						sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
							"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
							"activePod": name + "-0", "activePodUID": "pod-1", "currentNode": "node-1",
						})
						kubeObjs = []runtime.Object{
							&corev1.Pod{
								ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "default", UID: "pod-1"},
								Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
								Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}}},
							},
							&corev1.Node{
								ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
								Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
							},
						}
					case "abi_skew":
						sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
							"phase": "Running (ColdRestart)", "coldRestartCause": workload.ColdRestartCauseClusterWideABISkew,
							"lastSnapshotID": snapP, "snapshotBucket": "mk-bkt", "containerName": "trainer",
							"incompatibleSnapshotIDs": []any{snapP},
							"lastRestoreFailureTime":  now.Add(-20 * time.Minute).Format(time.RFC3339),
						})
						_ = unstructured.SetNestedField(sm.Object, workload.FallbackColdRestart, "spec", "fallbackPolicy")
						kubeObjs = []runtime.Object{job}
					case "target_node":
						sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
							"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						})
						kubeObjs = []runtime.Object{&corev1.Pod{
							ObjectMeta: metav1.ObjectMeta{
								Name: name + "-0", Namespace: "default", UID: "pod-1",
								Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
							},
							Spec:   corev1.PodSpec{NodeName: "node-1"},
							Status: corev1.PodStatus{Phase: corev1.PodPending},
						}}
					case "watchdog_superseded":
						sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
							"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
							"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
							"containerName": "trainer",
						})
					}
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					var hit atomic.Bool
					dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.GetSubresource() != "status" {
							return false, nil, nil
						}
						hit.Store(true)
						if mode == "nil_response" {
							return true, nil, nil
						}
						rep := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
						rep.SetUID("sm-B")
						if err := dyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
							return true, nil, err
						}
						return true, rep, nil
					})
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(kubeObjs...), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					if site == "abi_skew" {
						wireSyncedTestInformersForExplicitDelete(t, c)
						c.startAsyncDeleteWorkers(t.Context(), 1)
					}
					dm := desiredMigration{
						Namespace: "default", Name: name, LogicalKey: key,
						WorkloadKind: workload.KindJob, WorkloadName: name,
						FallbackPolicy: workload.FallbackColdRestart,
						TemplatePod:    &corev1.Pod{Spec: job.Spec.Template.Spec},
						Annotations:    map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
					}
					var out *unstructured.Unstructured
					var replaced bool
					switch site {
					case "zero_fallback_prune":
						out, replaced = c.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, sm, dm)
					case "abi_skew":
						out, replaced = c.reconcileClusterWideABISkewGCChecked(ctx, sm, &dm)
					case "target_node":
						out, replaced = c.syncScheduledTargetNodeChecked(ctx, sm, dm)
					case "watchdog_superseded":
						dm.Annotations = nil
						out, replaced = c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
					}
					c.WaitAsyncDeletes()
					if !hit.Load() {
						t.Fatal("expected UpdateStatus reactor invoked")
					}
					if mode == "nil_response" {
						if replaced || out == nil || out.GetUID() != "sm-A" {
							t.Fatalf("expected non-nil sm-A and replaced=false, got replaced=%v out=%v", replaced, out)
						}
					} else if !replaced || out == nil || out.GetUID() != "sm-B" {
						t.Fatalf("expected origUID guard to detect sm-B, got replaced=%v out=%v", replaced, out)
					} else {
						c.recentAgentAuthMu.Lock()
						authLen := len(c.recentAgentAuthNodes)
						c.recentAgentAuthMu.Unlock()
						if authLen != 0 {
							t.Fatalf("expected no authorized node remembered for sm-B, got %d", authLen)
						}
					}
					if posts.Load() != 0 ||
						!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") ||
						!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
						t.Fatalf("expected 0 POSTs and snapshots preserved, posts=%d", posts.Load())
					}
				})
			}
		}
	})
}

func installPostStatusNotFound(
	dyn *dynamicfake.FakeDynamicClient,
	name string,
	stage string,
) (gets *atomic.Int32, saw *atomic.Bool) {
	updated := &atomic.Bool{}
	gets = &atomic.Int32{}
	saw = &atomic.Bool{}
	dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "status" {
			updated.Store(true)
			return false, nil, nil
		}
		if stage == "gc_refresh_update" && updated.Load() && a.GetSubresource() == "" {
			saw.Store(true)
			_ = dyn.Tracker().Delete(hibernautGVR, "default", name)
			return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
		}
		return false, nil, nil
	})
	var injectOnGet int32
	switch stage {
	case "gc_refresh_get":
		injectOnGet = 1
	case "sync_not_found":
		injectOnGet = 2
	}
	if injectOnGet > 0 {
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name || !updated.Load() {
				return false, nil, nil
			}
			if gets.Add(1) < injectOnGet {
				return false, nil, nil
			}
			saw.Store(true)
			_ = dyn.Tracker().Delete(hibernautGVR, "default", name)
			return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
		})
	}
	return gets, saw
}

func makeIncompatAccelPendingPod(job *batchv1.Job, podName, snapID string, since time.Time) *corev1.Pod {
	pod := makeUnschedulableJobPod(job, podName, since)
	pod.Annotations[annRestoreFrom] = snapID
	pod.Spec.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      "cloud.google.com/gke-accelerator",
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   []string{"nvidia-l4"},
					}},
				}},
			},
		},
	}
	return pod
}

func TestLiveHeartbeatSelectionTurnover(t *testing.T) {
	snapP := workload.FormatShardedSnapshotID("lt-0", time.Unix(1797037100, 0))
	snapN := workload.FormatShardedSnapshotID("lt-0", time.Unix(1797037200, 0))
	snapQ := workload.FormatShardedSnapshotID("lt-0", time.Unix(1797037300, 0))

	modes := []string{
		"expiry_promotion_gc_refresh",
		"expiry_promotion_sync",
		"expiry_promotion_no_pending",
		"stockout_nested_clear",
		"stockout_nested_not_found",
		"stockout_fresh_reselection",
		"stockout_in_progress",
		"reselection_between_retries",
		"in_progress_empty_last",
		"in_progress_other_last",
		"watchdog_not_found",
		"watchdog_reselected",
		"suppressed_reselected_save_503",
		"slotted_then_reselected_save_503",
		"pending_recreate_not_found",
		"pending_recreate_not_found_stockout_disabled",
		"cold_restart_clear_not_found",
		"cold_restart_clear_present",
		"empty_sync_clear_not_found",
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC().Truncate(time.Second)
			const name, key = "lt-job", "default/lt-job"
			job := makeCrossClusterStockoutJob(name, "uid-lt-owner")
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
			status := map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
				"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
			}
			isExpiry := strings.HasPrefix(mode, "expiry_promotion_")
			if isExpiry {
				status["lastSnapshotCreatedAt"] = now.Add(-2 * time.Hour).Format(time.RFC3339)
				status["previousSnapshotID"] = snapP
				status["previousSnapshotBucket"] = "mk-bkt"
				status["previousSnapshotCreatedAt"] = now.Add(-10 * time.Minute).Format(time.RFC3339)
				status["restoreTargetSnapshotID"] = snapP
			}
			if strings.HasPrefix(mode, "pending_recreate_not_found") {
				delete(job.Annotations, workload.AnnotationStockoutEvict)
				delete(job.Spec.Template.Annotations, workload.AnnotationStockoutEvict)
				status["incompatibleAccelerators"] = []any{"nvidia-l4"}
			}
			sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, status)
			wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
			kube := k8sfake.NewSimpleClientset(job)
			c := &Controller{
				clientset: kube, dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.reconcileWorkloads(ctx)
			old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if mode == "watchdog_reselected" {
				_ = unstructured.SetNestedField(old.Object, "Resumed", "status", "phase")
				_ = unstructured.SetNestedField(old.Object, snapP, "status", "previousSnapshotID")
				_ = unstructured.SetNestedField(old.Object, "mk-bkt", "status", "previousSnapshotBucket")
			}
			if mode == "watchdog_not_found" {
				_ = unstructured.SetNestedField(old.Object, "Snapshotting", "status", "phase")
				_ = unstructured.SetNestedField(old.Object, snapQ, "status", "inProgressSnapshotID")
				_ = unstructured.SetNestedField(old.Object, now.Add(-time.Minute).Format(time.RFC3339), "status", "captureDeadline")
			}
			idx := attachHibernautLister(t, c, old)
			attachKueueWorkloadLister(t, c, wl)
			c.lastStateHeartbeat[key] = time.Time{}

			liveQ := old.DeepCopy()
			_ = unstructured.SetNestedField(liveQ.Object, snapQ, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(liveQ.Object, now.Format(time.RFC3339), "status", "lastSnapshotCreatedAt")
			cleared := old.DeepCopy()
			_ = unstructured.SetNestedField(cleared.Object, "", "status", "lastSnapshotID")

			var gets atomic.Int32
			var promoted atomic.Bool
			want := gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				HibernautUID: "sm-A", OwnerUID: string(job.UID), LastSnapshotID: snapQ,
				SnapshotBucket: "mk-bkt", ContainerName: "trainer", Phase: "Migrating", UpdatedAt: now,
			}

			switch mode {
			case "expiry_promotion_gc_refresh", "expiry_promotion_sync", "expiry_promotion_no_pending":
				c.defaultMaxSnapshotAge = time.Hour
				want.HibernautUID = "sm-B"
				liveQ.SetUID("sm-B")
				if mode != "expiry_promotion_no_pending" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
				}
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						u := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
						if last, _, _ := unstructured.NestedString(u.Object, "status", "lastSnapshotID"); last == snapP && promoted.CompareAndSwap(false, true) {
							if uErr := idx.Update(u.DeepCopy()); uErr != nil {
								t.Errorf("update lister: %v", uErr)
							}
						}
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if !promoted.Load() {
						return false, nil, nil
					}
					if gets.Add(1) == 1 && mode == "expiry_promotion_sync" {
						return false, nil, nil
					}
					if uErr := dyn.Tracker().Update(hibernautGVR, liveQ.DeepCopy(), "default"); uErr != nil {
						return true, nil, uErr
					}
					return true, liveQ.DeepCopy(), nil
				})
			case "stockout_nested_clear", "stockout_nested_not_found", "stockout_fresh_reselection", "stockout_in_progress":
				pod := makeUnschedulableJobPod(job, name+"-0", now.Add(-time.Hour))
				if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				switch mode {
				case "stockout_nested_clear", "stockout_nested_not_found":
					_ = unstructured.SetNestedField(liveQ.Object, int64(1), "status", "restoreAttempts")
					want.LastSnapshotID = ""
					dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if gets.Add(1) == 1 {
							return true, liveQ.DeepCopy(), nil
						}
						if mode == "stockout_nested_not_found" {
							return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
						}
						return true, cleared.DeepCopy(), nil
					})
				case "stockout_in_progress":
					want.LastSnapshotID = ""
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					_ = unstructured.SetNestedField(cleared.Object, snapN, "status", "inProgressSnapshotID")
					_ = unstructured.SetNestedField(cleared.Object, "Snapshotting", "status", "phase")
					if err := dyn.Tracker().Update(hibernautGVR, cleared, "default"); err != nil {
						t.Fatal(err)
					}
				default:
					if err := dyn.Tracker().Update(hibernautGVR, liveQ, "default"); err != nil {
						t.Fatal(err)
					}
				}
			case "reselection_between_retries", "in_progress_empty_last", "in_progress_other_last":
				target := liveQ
				if mode == "in_progress_empty_last" {
					want.LastSnapshotID = ""
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					_ = unstructured.SetNestedField(cleared.Object, snapN, "status", "inProgressSnapshotID")
					_ = unstructured.SetNestedField(cleared.Object, "Snapshotting", "status", "phase")
					target = cleared
				} else if mode == "in_progress_other_last" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
					_ = unstructured.SetNestedField(liveQ.Object, snapN, "status", "inProgressSnapshotID")
					_ = unstructured.SetNestedField(liveQ.Object, "Snapshotting", "status", "phase")
				}
				c.recordSuppressedStateSlot(key, "sm-A", 0, "old", 3)
				c.lastStateHeartbeat[key] = time.Now()
				c.markWorkloadStateSyncRetry(key, now)
				if err := dyn.Tracker().Update(hibernautGVR, target, "default"); err != nil {
					t.Fatal(err)
				}
			case "watchdog_reselected":
				if err := dyn.Tracker().Update(hibernautGVR, liveQ, "default"); err != nil {
					t.Fatal(err)
				}
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				})
			case "watchdog_not_found":
				if err := dyn.Tracker().Delete(hibernautGVR, "default", name); err != nil {
					t.Fatal(err)
				}
				want.LastSnapshotID = ""
			case "pending_recreate_not_found", "pending_recreate_not_found_stockout_disabled":
				c.defaultCrossClusterStockoutEvictDisable = mode == "pending_recreate_not_found_stockout_disabled"
				c.incompatibleAccelPendingTimeout = time.Minute
				pod := makeIncompatAccelPendingPod(job, name+"-0", snapN, now.Add(-time.Hour))
				if _, err := kube.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := dyn.Tracker().Delete(hibernautGVR, "default", name); err != nil {
					t.Fatal(err)
				}
				want.LastSnapshotID = ""
			case "slotted_then_reselected_save_503":
				slotted := old.DeepCopy()
				_ = unstructured.SetNestedField(slotted.Object, int64(1), "status", "restoreAttempts")
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if gets.Add(1) == 1 {
						return true, slotted.DeepCopy(), nil
					}
					return true, liveQ.DeepCopy(), nil
				})
			case "suppressed_reselected_save_503":
				c.recordSuppressedStateSlot(key, "sm-A", 0, "old", 3)
				if err := dyn.Tracker().Update(hibernautGVR, liveQ, "default"); err != nil {
					t.Fatal(err)
				}
			case "cold_restart_clear_not_found", "cold_restart_clear_present", "empty_sync_clear_not_found":
				want.LastSnapshotID = snapN
				c.recordSuppressedStateSlot(key, "sm-A", 0, "old", 3)
				if mode != "cold_restart_clear_present" {
					dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						gets.Add(1)
						_ = dyn.Tracker().Delete(hibernautGVR, "default", name)
						return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
					})
				}
			}

			if _, err := cli.SaveWorkloadStateWithOptions(ctx, want, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			posts := countStatePosts(srv)
			dyn.ClearActions()

			if strings.HasPrefix(mode, "cold_restart_clear_") || mode == "empty_sync_clear_not_found" {
				if mode == "empty_sync_clear_not_found" {
					res, sErr := c.syncWorkloadStateToGCSWithOptions(ctx, cleared, key, workloadStateSyncOptions{
						allowEmptySnapshot:  true,
						excludedSnapshotIDs: []string{snapN},
					})
					if sErr != nil || !res.skipped || !res.notFound || res.liveSM != nil {
						t.Fatalf("expected skipped notFound with nil liveSM, got res=%+v err=%v", res, sErr)
					}
				} else {
					target := workload.Target{Namespace: "default", HibernautName: name, LogicalKey: key}
					ret := c.markHibernautColdRestartFromAdmissionWithDelete(ctx, old, target, nil, "cold restart", []string{snapN}, false, true)
					if ret == nil || ret == old {
						t.Fatal("expected committed cold restart CR returned")
					}
					c.WaitAsyncDeletes()
				}
				ws, lErr := cli.LoadWorkloadState(ctx, key)
				if lErr != nil || ws == nil {
					t.Fatalf("load state: ws=%+v err=%v", ws, lErr)
				}
				present := srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer")
				if mode == "cold_restart_clear_present" {
					if ws.LastSnapshotID != "" || present {
						t.Fatalf("expected cleared state and deleted N, got last=%q present=%v", ws.LastSnapshotID, present)
					}
				} else if posts.Load() != 0 || ws.LastSnapshotID != snapN || !present {
					t.Fatalf("expected 0 POSTs, state retaining N, and N preserved; posts=%d last=%q present=%v", posts.Load(), ws.LastSnapshotID, present)
				}
				return
			}

			var staleNPosts, qPosts atomic.Int32
			var failSave atomic.Bool
			isSave503 := strings.HasSuffix(mode, "_save_503")
			if isSave503 {
				failSave.Store(true)
				srv.setFault(func(r *http.Request, _, obj string) int {
					if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
						posts.Add(1)
						if r.Body != nil {
							body, _ := io.ReadAll(r.Body)
							r.Body = io.NopCloser(bytes.NewReader(body))
							if strings.Contains(string(body), snapN) {
								staleNPosts.Add(1)
							}
							if strings.Contains(string(body), snapQ) {
								qPosts.Add(1)
							}
						}
						if failSave.Load() {
							return http.StatusServiceUnavailable
						}
					}
					return 0
				})
			}

			prevHB := c.lastStateHeartbeat[key]
			c.reconcileWorkloads(ctx)
			c.WaitAsyncDeletes()

			var initialPosts, initialQPosts int32
			var initialGets int
			if isSave503 {
				initialPosts = posts.Load()
				initialQPosts = qPosts.Load()
				initialGets = countHibernautGets(dyn)
				if initialPosts == 0 {
					t.Fatal("fixture: expected 503 on initial save")
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected retry scheduled after initial 503")
				}
				failSave.Store(false)
			}
			if mode == "stockout_nested_clear" || mode == "stockout_nested_not_found" {
				if posts.Load() != 0 {
					t.Fatalf("pass 1: expected 0 POSTs, got %d", posts.Load())
				}
				if err := kube.CoreV1().Pods("default").Delete(ctx, name+"-0", metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				c.reconcileWorkloads(ctx)
				if posts.Load() != 0 {
					t.Fatalf("pass 2: expected 0 stale POSTs from outer heartbeat, got %d", posts.Load())
				}
			}
			if isExpiry || isSave503 || mode == "reselection_between_retries" || strings.HasPrefix(mode, "in_progress_") {
				if isExpiry && (!promoted.Load() || gets.Load() == 0) {
					t.Fatalf("fixture: expected promotion and replacement (promoted=%v gets=%d)", promoted.Load(), gets.Load())
				}
				now = now.Add(6 * time.Second)
				c.reconcileWorkloads(ctx)
				c.WaitAsyncDeletes()
			}
			if staleNPosts.Load() != 0 {
				t.Fatalf("expected 0 POSTs referencing stale N, got %d", staleNPosts.Load())
			}
			if isSave503 {
				if gotGets := countHibernautGets(dyn); gotGets <= initialGets {
					t.Fatalf("expected fresh live GET on retry pass 2, initial=%d total=%d", initialGets, gotGets)
				}
				if posts.Load() <= initialPosts || qPosts.Load() <= initialQPosts {
					t.Fatalf("expected successful Q POST on retry pass 2, posts=%d->%d qPosts=%d->%d",
						initialPosts, posts.Load(), initialQPosts, qPosts.Load())
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
					t.Fatal("expected retry drained after successful pass 2 save")
				}
			}
			if isExpiry {
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatalf("expected 0 POSTs and N preserved, posts=%d", posts.Load())
				}
			}
			if mode == "stockout_in_progress" || mode == "watchdog_not_found" || strings.HasPrefix(mode, "pending_recreate_not_found") {
				if posts.Load() != 0 {
					t.Fatalf("expected 0 stale POSTs, got %d", posts.Load())
				}
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			if ws.LastSnapshotID != want.LastSnapshotID || ws.HibernautUID != want.HibernautUID {
				t.Fatalf("stored %s/%q, want %s/%q", ws.HibernautUID, ws.LastSnapshotID, want.HibernautUID, want.LastSnapshotID)
			}
			if mode == "stockout_in_progress" {
				if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapN {
					t.Fatalf("expected in-progress pending commit preserved, got ok=%v p=%+v", ok, p)
				}
			}
			if strings.HasPrefix(mode, "in_progress_") {
				if posts.Load() != 0 {
					t.Fatalf("expected 0 POSTs while N is in progress, got %d", posts.Load())
				}
				if !c.lastStateHeartbeat[key].Equal(prevHB) {
					t.Fatal("expected heartbeat not advanced while deferred")
				}
				if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapN {
					t.Fatalf("expected pending commit (sm-A, N) preserved, got ok=%v p=%+v", ok, p)
				}
				if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
					t.Fatal("expected retry preserved while deferred")
				}
				committed := old.DeepCopy()
				_ = unstructured.SetNestedField(committed.Object, snapN, "status", "lastSnapshotID")
				_ = unstructured.SetNestedField(committed.Object, "", "status", "inProgressSnapshotID")
				_ = unstructured.SetNestedField(committed.Object, "Migrating", "status", "phase")
				if err := dyn.Tracker().Update(hibernautGVR, committed, "default"); err != nil {
					t.Fatal(err)
				}
				now = now.Add(6 * time.Second)
				c.reconcileWorkloads(ctx)
				ws, err = cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.LastSnapshotID != snapN {
					t.Fatalf("expected N committed once live Last == N, got ws=%+v err=%v", ws, err)
				}
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected pending commit consumed after committing N")
				}
			}
		})
	}

	t.Run("fail_clear_then_conflict_preserves_halt", func(t *testing.T) {
		ctx := t.Context()
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "lt-fail-halt", "default/lt-fail-halt"
		job := makeRetryCarryKueueJob(name, "uid-fail-halt", false)
		job.Annotations = map[string]string{
			workload.AnnotationCrossCluster:   "true",
			workload.AnnotationFallbackPolicy: workload.FallbackFail,
		}
		cli, srv := newSignedRetryCarryGCS(t, snapN)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
			"containerName":         "trainer", "crossCluster": true,
			"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		kube := k8sfake.NewSimpleClientset(job)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		attachHibernautLister(t, c, old)

		// Pass 1 expires N under fallbackPolicy=Fail, clears WorkloadState, and halts the Job.
		c.defaultMaxSnapshotAge = time.Hour
		c.reconcileWorkloads(ctx)
		c.WaitAsyncDeletes()
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.Phase != "Failed" {
			t.Fatalf("pass 1: expected empty Failed WorkloadState, got ws=%+v err=%v", ws, err)
		}
		gotJob, err := kube.BatchV1().Jobs("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil || gotJob.Spec.Suspend == nil || !*gotJob.Spec.Suspend {
			t.Fatalf("pass 1: expected parent Job halted via spec.suspend=true, got job=%+v err=%v", gotJob, err)
		}

		// Pass 2 still sees lagging A/N and hits 409 on stale-RV updates (including expiry UpdateStatus);
		// heartbeat must live-verify and not overwrite Failed.
		var conflicted atomic.Bool
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				conflicted.Store(true)
			}
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
		})
		c.lastStateHeartbeat[key] = time.Time{}
		posts := countStatePosts(srv)
		c.reconcileWorkloads(ctx)
		if !conflicted.Load() {
			t.Fatal("fixture: expected 409 conflict on pass 2 status update")
		}
		if posts.Load() != 0 {
			t.Fatalf("pass 2: expected 0 stale POSTs, got %d", posts.Load())
		}
		ws, err = cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.Phase != "Failed" {
			t.Fatalf("pass 2: expected empty Failed WorkloadState preserved, got ws=%+v err=%v", ws, err)
		}
		gotJob, err = kube.BatchV1().Jobs("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil || gotJob.Spec.Suspend == nil || !*gotJob.Spec.Suspend {
			t.Fatalf("pass 2: expected parent Job halt preserved, got job=%+v err=%v", gotJob, err)
		}
	})
}

func TestSingleClusterStockoutLiveVerifyAndNotFoundRetryGuards(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	snapN := workload.FormatShardedSnapshotID("sc-0", time.Unix(1797038100, 0))
	snapQ := workload.FormatShardedSnapshotID("sc-0", time.Unix(1797038200, 0))

	t.Run("single_cluster_stockout_get1_failure", func(t *testing.T) {
		for _, mode := range []string{"both_503", "both_nil", "get2_empty", "get2_q", "get2_not_found", "dyn_nil"} {
			t.Run(mode, func(t *testing.T) {
				name := "sc-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": false, "restoreAttempts": int64(0),
				})
				initialLast := ""
				if mode == "get2_q" {
					initialLast = snapQ
				}
				if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
					HibernautUID: "sm-A", LastSnapshotID: initialLast, SnapshotBucket: "mk-bkt",
					ContainerName: "trainer", Phase: "Migrating", UpdatedAt: now,
				}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}
				wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-job", "")
				var dyn *dynamicfake.FakeDynamicClient
				var dynIface dynamic.Interface
				var gets atomic.Int32
				if mode != "dyn_nil" {
					dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
					dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.(k8stesting.GetAction).GetName() != name {
							return false, nil, nil
						}
						g := gets.Add(1)
						if g == 1 {
							if mode == "both_nil" {
								return true, nil, nil
							}
							return true, nil, apierrors.NewServiceUnavailable("get1 down")
						}
						switch mode {
						case "both_503":
							return true, nil, apierrors.NewServiceUnavailable("get2 down")
						case "both_nil":
							return true, nil, nil
						case "get2_empty":
							cp := sm.DeepCopy()
							_ = unstructured.SetNestedField(cp.Object, "", "status", "lastSnapshotID")
							return true, cp, nil
						case "get2_q":
							cp := sm.DeepCopy()
							_ = unstructured.SetNestedField(cp.Object, snapQ, "status", "lastSnapshotID")
							return true, cp, nil
						case "get2_not_found":
							return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
						}
						return false, nil, nil
					})
					// Reject post-eviction status update so stale cached sm cannot slip past optimistic locking.
					dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.GetSubresource() == "status" {
							return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
						}
						return false, nil, nil
					})
					dynIface = dyn
				}
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dynIface, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				if mode == "get2_not_found" {
					c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
					c.lastStateSlotSig = map[string]string{key: "keep-sig"}
				}
				posts := countStatePosts(srv)
				dm := desiredMigration{
					Namespace: "default", Name: name, LogicalKey: key,
					WorkloadKind: workload.KindJob, WorkloadName: name,
					OwnerAPIVer: "batch/v1", OwnerUID: "uid-job",
				}
				replaced := c.evictWorkloadOnStockoutChecked(ctx, sm, dm, nil, 5*time.Minute)
				ws, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil {
					t.Fatalf("load state: ws=%+v err=%v", ws, err)
				}
				if ws.LastSnapshotID != initialLast {
					t.Fatalf("expected stored LastSnapshotID=%q, got %q", initialLast, ws.LastSnapshotID)
				}
				if mode != "get2_q" && posts.Load() != 0 {
					t.Fatalf("expected 0 stale POSTs, got %d", posts.Load())
				}
				if mode == "get2_q" && posts.Load() != 1 {
					t.Fatalf("expected 1 POST saving live Q, got %d", posts.Load())
				}
				if mode == "get2_not_found" {
					if !replaced {
						t.Fatal("expected replaced=true on sync NotFound")
					}
					if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
						t.Fatal("expected retry preserved on sync NotFound")
					}
					if c.lastStateSlotSig[key] != "keep-sig" {
						t.Fatalf("expected lastStateSlotSig preserved, got %q", c.lastStateSlotSig[key])
					}
				} else if replaced {
					t.Fatal("expected replaced=false")
				}
				if mode == "both_503" || mode == "both_nil" || mode == "dyn_nil" {
					if pending, due := c.workloadStateSyncRetryState(key, now); !pending || due {
						t.Fatalf("expected 5s retry backoff, got pending=%v due=%v", pending, due)
					}
				}
				if dyn != nil {
					if gets.Load() != 2 {
						t.Fatalf("expected GET 1 + live verification GET 2, got %d", gets.Load())
					}
					gotWL, wErr := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-"+name, metav1.GetOptions{})
					if wErr != nil {
						t.Fatal(wErr)
					}
					evicted := false
					conds, _, _ := unstructured.NestedSlice(gotWL.Object, "status", "conditions")
					for _, raw := range conds {
						if m, ok := raw.(map[string]any); ok && m["type"] == "Evicted" && m["status"] == "True" {
							evicted = true
						}
					}
					wantEvicted := mode != "get2_not_found"
					if evicted != wantEvicted {
						t.Fatalf("single-cluster Kueue eviction = %v, want %v", evicted, wantEvicted)
					}
				}
			})
		}
	})

	t.Run("verify_live_selection_fails_closed_without_dynamic_client", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		posts := countStatePosts(srv)
		c := &Controller{gcsClient: cli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		for _, attempts := range []int64{0, 1} {
			const name, key = "sc-nodyn", "default/sc-nodyn"
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": attempts,
			})
			c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
			if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{verifyLiveSelection: true}); err == nil {
				t.Fatalf("attempts=%d: expected error when dynamic client is nil", attempts)
			}
			if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.snapshotID != snapQ {
				t.Fatalf("attempts=%d: expected pending commit untouched, got ok=%v p=%+v", attempts, ok, p)
			}
		}
		if posts.Load() != 0 {
			t.Fatalf("expected 0 POSTs, got %d", posts.Load())
		}
	})

	t.Run("not_found_preserves_retry_and_slot_sig_across_callers", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)

		// Heartbeat NotFound and UID mismatch preserve retry and lastStateSlotSig
		// (both signed and unsigned) and do not advance heartbeat.
		for _, signed := range []bool{true, false} {
			for _, outcome := range []string{"not_found", "uid_mismatch"} {
				hbCli, hbSrv := cli, srv
				sigLabel := "signed"
				if !signed {
					sigLabel = "unsigned"
					hbCli, hbSrv = newSignedRetryCarryGCS(t, snapN, snapQ)
					hbCli.SetManifestHMACKey(nil, false)
				}
				hbName := "nf-hb-" + sigLabel + "-" + strings.ReplaceAll(outcome, "_", "-")
				hbKey := "default/" + hbName
				hbJob := makeCrossClusterStockoutJob(hbName, types.UID("uid-"+hbName))
				hbSM := makeOwnedJobHibernaut(hbName, "sm-A", hbJob.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
				})
				hbDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), hbSM)
				hbCtrl := &Controller{
					clientset: k8sfake.NewSimpleClientset(hbJob), dynClient: hbDyn, gcsClient: hbCli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				hbCtrl.reconcileWorkloads(ctx)
				hbOld, err := hbDyn.Resource(hibernautGVR).Namespace("default").Get(ctx, hbName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, hbCtrl, hbOld)
				if outcome == "not_found" {
					if err := hbDyn.Tracker().Delete(hibernautGVR, "default", hbName); err != nil {
						t.Fatal(err)
					}
				} else {
					rep := hbOld.DeepCopy()
					rep.SetUID("sm-B")
					if err := hbDyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
						t.Fatal(err)
					}
				}
				hbCtrl.lastStateHeartbeat[hbKey] = time.Time{}
				hbCtrl.lastStateSlotSig = map[string]string{hbKey: "b-sig"}
				hbCtrl.markWorkloadStateSyncRetry(hbKey, now.Add(-time.Minute))
				posts := countStatePosts(hbSrv)
				hbCtrl.reconcileWorkloads(ctx)
				if posts.Load() != 0 || !hbCtrl.lastStateHeartbeat[hbKey].IsZero() || hbCtrl.lastStateSlotSig[hbKey] != "b-sig" {
					t.Fatalf("heartbeat %s/%s: posts=%d hb=%v sig=%q", sigLabel, outcome, posts.Load(), hbCtrl.lastStateHeartbeat[hbKey], hbCtrl.lastStateSlotSig[hbKey])
				}
				if pending, due := hbCtrl.workloadStateSyncRetryState(hbKey, now); !pending || !due {
					t.Fatalf("heartbeat %s/%s: expected retry preserved, got pending=%v due=%v", sigLabel, outcome, pending, due)
				}
			}
		}

		// Suspension and settled-suspension NotFound preserve retry and stop the pass.
		for _, alreadyEvicted := range []bool{false, true} {
			sName := "nf-susp"
			if alreadyEvicted {
				sName = "nf-settled"
			}
			sKey := "default/" + sName
			sJob := makeRetryCarryKueueJob(sName, types.UID("uid-"+sName), true)
			sSM := makeOwnedJobHibernaut(sName, "sm-A", sJob.UID, map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "kueueEvicted": alreadyEvicted,
			})
			sDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sSM, makeEvictedKueueWorkload(sName))
			sCtrl := &Controller{
				clientset: k8sfake.NewSimpleClientset(sJob), dynClient: sDyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			var suspended atomic.Bool
			var postSuspGets atomic.Int32
			sDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
					if ph, _, _ := unstructured.NestedString(cp.Object, "status", "phase"); ph == "Suspended" {
						suspended.Store(true)
						sCtrl.markWorkloadStateNewSnapshotCommit(sKey, "sm-A", snapQ)
						sCtrl.markWorkloadStateSyncRetry(sKey, now.Add(-time.Minute))
					}
				}
				return false, nil, nil
			})
			sDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == sName && suspended.Load() {
					postSuspGets.Add(1)
					return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), sName)
				}
				return false, nil, nil
			})
			sCtrl.reconcileWorkloads(ctx)
			if !suspended.Load() || postSuspGets.Load() != 1 {
				t.Fatalf("alreadyEvicted=%v: expected suspension and 1 GET (stopped before heartbeat), suspended=%v gets=%d", alreadyEvicted, suspended.Load(), postSuspGets.Load())
			}
			if pending, _ := sCtrl.workloadStateSyncRetryState(sKey, now); !pending {
				t.Fatalf("alreadyEvicted=%v: expected retry preserved on NotFound", alreadyEvicted)
			}
		}

		// Stockout post-eviction sync NotFound preserves retry and returns replaced=true.
		const soName, soKey = "nf-so-post", "default/nf-so-post"
		soSM := makeOwnedJobHibernaut(soName, "sm-A", "uid-"+soName, map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
		})
		soWL := makeAdmittedKueueWorkload("wl-"+soName, "batch/v1", workload.KindJob, soName, "uid-"+soName, "")
		soDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), soSM, soWL)
		soCtrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: soDyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		var soSusp atomic.Bool
		soDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				soSusp.Store(true)
				soCtrl.markWorkloadStateNewSnapshotCommit(soKey, "sm-A", snapQ)
				soCtrl.markWorkloadStateSyncRetry(soKey, now.Add(-time.Minute))
			}
			return false, nil, nil
		})
		soDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == soName && soSusp.Load() {
				return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), soName)
			}
			return false, nil, nil
		})
		replaced := soCtrl.evictWorkloadOnStockoutChecked(ctx, soSM, desiredMigration{
			Namespace: "default", Name: soName, LogicalKey: soKey,
			WorkloadKind: workload.KindJob, WorkloadName: soName,
			OwnerAPIVer: "batch/v1", OwnerUID: "uid-" + soName, CrossCluster: true,
		}, nil, 5*time.Minute)
		if !soSusp.Load() || !replaced {
			t.Fatalf("expected post-eviction NotFound to return replaced=true (susp=%v replaced=%v)", soSusp.Load(), replaced)
		}
		if pending, _ := soCtrl.workloadStateSyncRetryState(soKey, now); !pending {
			t.Fatal("expected stockout post-eviction NotFound to preserve retry")
		}
	})
}

func TestNotFoundFencesStopDeletion(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 8, 30, 0, 0, time.UTC)
	snapOld := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039000, 0))
	snapP := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039100, 0))
	snapN := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039200, 0))
	snapQ := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039300, 0))
	snapS := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039400, 0))
	snapInProg := workload.FormatShardedSnapshotID("nf-0", time.Unix(1797039500, 0))

	t.Run("gc_refresh_helper_get_and_update_not_found", func(t *testing.T) {
		sm := makeOwnedJobHibernaut("h-nf", "u1", "uid-job", map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN,
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var mode atomic.Value
		mode.Store("get_404")
		dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			if mode.Load().(string) == "get_404" {
				return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), "h-nf")
			}
			return false, nil, nil
		})
		dyn.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			switch mode.Load().(string) {
			case "update_404":
				return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), "h-nf")
			case "update_503":
				return true, nil, apierrors.NewServiceUnavailable("busy")
			}
			return false, nil, nil
		})
		c := &Controller{dynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}
		for _, m := range []string{"get_404", "update_404"} {
			mode.Store(m)
			live, replaced, err := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h-nf", "u1", "", snapN)
			if live != nil || !replaced || !apierrors.IsNotFound(err) {
				t.Fatalf("%s: expected (nil, true, NotFound), got live=%v replaced=%v err=%v", m, live, replaced, err)
			}
			live, replaced, err = c.persistAuthorizedGCOnHibernautImpl(ctx, dyn, "default", "h-nf", "", false, "", snapN)
			if live != nil || replaced || !apierrors.IsNotFound(err) {
				t.Fatalf("%s checkUID=false: expected (nil, false, NotFound), got live=%v replaced=%v err=%v", m, live, replaced, err)
			}
			if got := c.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "default", "h-nf", "", snapN); got != nil {
				t.Fatalf("%s unchecked wrapper: expected nil, got %v", m, got)
			}
		}
		mode.Store("update_503")
		live, replaced, err := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h-nf", "u1", "", snapN)
		if live != nil || replaced || !apierrors.IsServiceUnavailable(err) {
			t.Fatalf("update_503: expected (nil, false, 503), got live=%v replaced=%v err=%v", live, replaced, err)
		}
	})

	t.Run("watchdog_promotion_not_found", func(t *testing.T) {
		for _, stage := range []string{"target_gc_refresh_get", "target_gc_refresh_update", "sync_not_found", "prev_gc_refresh_get", "prev_gc_refresh_update"} {
			t.Run(stage, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapOld, snapN, snapQ)
				name := "nf-promo-" + strings.ReplaceAll(stage, "_", "-")
				key := "default/" + name
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapOld, "previousSnapshotBucket": "mk-bkt",
					"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
					"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
				})
				var kubeObjs []runtime.Object
				hasTarget := strings.HasPrefix(stage, "target_") || stage == "sync_not_found"
				if hasTarget {
					kubeObjs = append(kubeObjs, &corev1.Pod{
						ObjectMeta: metav1.ObjectMeta{
							Name: name + "-1", Namespace: "default",
							Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
						},
						Spec:   corev1.PodSpec{NodeName: "node-b"},
						Status: corev1.PodStatus{Phase: corev1.PodPending},
					})
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var updated, saw atomic.Bool
				var gets atomic.Int32
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						updated.Store(true)
						return false, nil, nil
					}
					if updated.Load() && a.GetSubresource() == "" && strings.HasSuffix(stage, "_update") {
						saw.Store(true)
						return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name || !updated.Load() {
						return false, nil, nil
					}
					g := gets.Add(1)
					if (stage == "target_gc_refresh_get" || stage == "prev_gc_refresh_get") && g >= 1 {
						saw.Store(true)
						return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
					}
					if stage == "sync_not_found" {
						if g == 1 {
							obj, err := dyn.Tracker().Get(hibernautGVR, "default", name)
							if err != nil {
								return true, nil, err
							}
							drifted := obj.(*unstructured.Unstructured).DeepCopy()
							_ = unstructured.SetNestedField(drifted.Object, int64(1), "status", "restoreAttempts")
							return true, drifted, nil
						}
						if g == 2 {
							saw.Store(true)
							return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
						}
					}
					return false, nil, nil
				})
				posts := countStatePosts(srv)
				if strings.HasPrefix(stage, "prev_") {
					srv.setFault(func(r *http.Request, _, obj string) int {
						if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
							posts.Add(1)
							return http.StatusServiceUnavailable
						}
						return 0
					})
				}
				logger, logMu, logEntries := newCapturingLogger()
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(kubeObjs...), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logger,
				}
				dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
				out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				c.WaitAsyncDeletes()
				if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected replaced=true with non-nil sm-A (saw=%v gets=%d), got replaced=%v out=%v", saw.Load(), gets.Load(), replaced, out)
				}
				if stage == "sync_not_found" && gets.Load() != 2 {
					t.Fatalf("expected exactly 2 post-status GETs for sync NotFound, got %d", gets.Load())
				}
				if strings.HasPrefix(stage, "target_") {
					sawSkipLog := false
					logMu.Lock()
					for _, e := range *logEntries {
						if strings.Contains(e.msg, "Skipping post-promotion sync and cleanup") {
							hasLiveUID := false
							for i := 0; i+1 < len(e.kvs); i += 2 {
								if e.kvs[i] == "liveUID" {
									hasLiveUID = true
									t.Errorf("expected no liveUID field on NotFound log, got %v", e.kvs)
								}
							}
							if !hasLiveUID {
								sawSkipLog = true
							}
						}
					}
					logMu.Unlock()
					if !sawSkipLog {
						t.Fatal("expected at least one Skipping post-promotion sync and cleanup log entry without liveUID")
					}
				}
				if p, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatalf("expected pending commit cleared on NotFound, got %+v", p)
				}
				if hasTarget && posts.Load() != 0 {
					t.Fatalf("expected 0 POSTs, got %d", posts.Load())
				}
				if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapOld, "trainer") {
					t.Fatal("expected previous snapshot preserved on NotFound")
				}
			})
		}
	})

	t.Run("watchdog_rollback_not_found", func(t *testing.T) {
		for _, stage := range []string{"gc_refresh_get", "gc_refresh_update", "sync_not_found", "baseline_put_not_found", "baseline_refetch_not_found"} {
			t.Run(stage, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
				posts := countStatePosts(srv)
				name := "nf-rb-" + strings.ReplaceAll(stage, "_", "-")
				key := "default/" + name
				status := map[string]any{
					"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt":    now.Add(-2 * time.Hour).Format(time.RFC3339),
					"inProgressSnapshotID":     snapInProg,
					"inProgressSnapshotBucket": "mk-bkt",
					"captureDeadline":          now.Add(-45 * time.Second).Format(time.RFC3339),
					"containerName":            "trainer",
					"crossCluster":             true,
					"lastTransitionTime":       now.Add(-time.Minute).Format(time.RFC3339),
				}
				isBaseline := strings.HasPrefix(stage, "baseline_")
				if isBaseline {
					status["previousSnapshotID"] = snapP
					status["previousSnapshotBucket"] = "mk-bkt"
					status["previousSnapshotCreatedAt"] = now.Add(-10 * time.Minute).Format(time.RFC3339)
					status["restoreAttempts"] = int64(2)
				}
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", status)
				if isBaseline {
					sm.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapN,
						workload.AnnotationHydratedRestoreAttempts: "2",
					})
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var gets *atomic.Int32
				var saw *atomic.Bool
				var metaUpdates atomic.Int32
				if !isBaseline {
					gets, saw = installPostStatusNotFound(dyn, name, stage)
				} else {
					gets = &atomic.Int32{}
					saw = &atomic.Bool{}
					var updated, conflicted atomic.Bool
					dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.GetSubresource() == "status" {
							updated.Store(true)
							return false, nil, nil
						}
						if updated.Load() && a.GetSubresource() == "" {
							u := metaUpdates.Add(1)
							if u == 1 && stage == "baseline_put_not_found" {
								saw.Store(true)
								return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
							}
							if u == 1 && conflicted.CompareAndSwap(false, true) {
								return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
							}
						}
						return false, nil, nil
					})
					dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.(k8stesting.GetAction).GetName() == name && updated.Load() {
							g := gets.Add(1)
							if conflicted.Load() && g == 1 {
								saw.Store(true)
								return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
							}
						}
						return false, nil, nil
					})
				}
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				if stage == "sync_not_found" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				}
				dm := desiredMigration{
					Namespace: "default", Name: name, LogicalKey: key,
					WorkloadKind: workload.KindJob, WorkloadName: name, FallbackPolicy: workload.FallbackFail,
				}
				out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				c.WaitAsyncDeletes()
				if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected replaced=true with non-nil sm-A (saw=%v gets=%d), got replaced=%v out=%v", saw.Load(), gets.Load(), replaced, out)
				}
				if isBaseline {
					wantGets := int32(0)
					if stage == "baseline_refetch_not_found" {
						wantGets = 1
					}
					if metaUpdates.Load() != 1 || gets.Load() != wantGets {
						t.Fatalf("expected baseline NotFound to stop at metaUpdates=1 gets=%d, got metaUpdates=%d gets=%d",
							wantGets, metaUpdates.Load(), gets.Load())
					}
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatalf("expected 0 POSTs and N preserved, posts=%d", posts.Load())
				}
			})
		}
	})

	t.Run("superseded_prev_and_zero_fallback_prune_not_found", func(t *testing.T) {
		for _, stage := range []string{"gc_refresh_get", "gc_refresh_update", "sync_not_found"} {
			t.Run("superseded_"+stage, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				posts := countStatePosts(srv)
				name := "nf-sup-" + strings.ReplaceAll(stage, "_", "-")
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"restoreInterruptions": int64(1),
					"lastTransitionTime":   now.Add(-60 * time.Second).Format(time.RFC3339),
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				gets, saw := installPostStatusNotFound(dyn, name, stage)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: "default/" + name, WorkloadKind: workload.KindJob, WorkloadName: name}
				out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				c.WaitAsyncDeletes()
				if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected replaced=true with non-nil sm-A (saw=%v gets=%d), got replaced=%v out=%v", saw.Load(), gets.Load(), replaced, out)
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
					t.Fatalf("expected 0 POSTs and P preserved, posts=%d", posts.Load())
				}
			})
		}

		t.Run("zero_fallback_prune_sync_not_found", func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
			posts := countStatePosts(srv)
			const name, key = "nf-zfp", "default/nf-zfp"
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
				"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
				"activePod": name + "-0", "activePodUID": "pod-1", "currentNode": "node-1",
			})
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "default", UID: "pod-1"},
				Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}}},
			}
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
				Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			gets, saw := installPostStatusNotFound(dyn, name, "sync_not_found")
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(pod, node), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
			out, replaced := c.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, sm, desiredMigration{
				Namespace: "default", Name: name, LogicalKey: key,
				Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
			})
			c.WaitAsyncDeletes()
			if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-A" {
				t.Fatalf("expected replaced=true with non-nil sm-A (saw=%v gets=%d), got replaced=%v out=%v", saw.Load(), gets.Load(), replaced, out)
			}
			if posts.Load() != 0 ||
				!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") ||
				!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
				t.Fatalf("expected 0 POSTs and N,P preserved, posts=%d", posts.Load())
			}
		})
	})

	t.Run("expiry_not_found_and_orig_uid", func(t *testing.T) {
		cases := []struct {
			name        string
			lastAge     time.Duration
			prevAge     time.Duration
			rt          string
			attempts    int64
			seedPending bool
			victims     []string
		}{
			{name: "promotion", lastAge: 2 * time.Hour, prevAge: 10 * time.Minute, rt: snapP, attempts: 1, victims: []string{snapN}},
			{name: "restore_target", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour, rt: snapP, attempts: 1, victims: []string{snapP}},
			{name: "previous", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour, attempts: 1, victims: []string{snapP}},
			{name: "all_expired", lastAge: 2 * time.Hour, prevAge: 2 * time.Hour, seedPending: true, victims: []string{snapN, snapP}},
		}
		for _, tc := range cases {
			for _, stage := range []string{"gc_refresh_get", "gc_refresh_update", "sync_not_found"} {
				t.Run(tc.name+"_"+stage, func(t *testing.T) {
					cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
					posts := countStatePosts(srv)
					name := "nf-exp-" + strings.ReplaceAll(tc.name+"-"+stage, "_", "-")
					key := "default/" + name
					status := map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"lastSnapshotCreatedAt":     now.Add(-tc.lastAge).Format(time.RFC3339),
						"previousSnapshotID":        snapP,
						"previousSnapshotBucket":    "mk-bkt",
						"previousSnapshotCreatedAt": now.Add(-tc.prevAge).Format(time.RFC3339),
						"containerName":             "trainer",
						"restoreAttempts":           tc.attempts,
						"crossCluster":              true,
						"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
					}
					if tc.rt != "" {
						status["restoreTargetSnapshotID"] = tc.rt
					}
					sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", status)
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					gets, saw := installPostStatusNotFound(dyn, name, stage)
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
						nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					if tc.seedPending {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					}
					out, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
					c.WaitAsyncDeletes()
					if !saw.Load() || out == nil || !errors.Is(err, errHibernautUIDReplaced) {
						t.Fatalf("expected errHibernautUIDReplaced and non-nil out (saw=%v gets=%d), got out=%v err=%v", saw.Load(), gets.Load(), out, err)
					}
					if posts.Load() != 0 {
						t.Fatalf("expected 0 POSTs, got %d", posts.Load())
					}
					for _, v := range tc.victims {
						if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", v, "trainer") {
							t.Fatalf("expected snapshot %s preserved", v)
						}
					}
				})
			}
		}

		for _, mode := range []string{"baseline_put_not_found", "baseline_refetch_not_found"} {
			t.Run("promotion_"+mode, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				posts := countStatePosts(srv)
				name := "nf-exp-" + strings.ReplaceAll(mode, "_", "-")
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":        snapP,
					"previousSnapshotBucket":    "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"containerName":             "trainer",
					"restoreAttempts":           int64(2),
					"crossCluster":              true,
				})
				sm.SetAnnotations(map[string]string{
					workload.AnnotationHydratedRestoreSnapshot: snapN,
					workload.AnnotationHydratedRestoreAttempts: "2",
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var promoted, conflicted, saw atomic.Bool
				var metaUpdates atomic.Int32
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						promoted.Store(true)
						return false, nil, nil
					}
					if promoted.Load() && metaUpdates.Add(1) == 2 {
						if mode == "baseline_put_not_found" {
							saw.Store(true)
							return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
						}
						conflicted.Store(true)
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() == name && conflicted.Load() {
						saw.Store(true)
						return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
					}
					return false, nil, nil
				})
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
				c.WaitAsyncDeletes()
				if !saw.Load() || !apierrors.IsNotFound(err) {
					t.Fatalf("expected NotFound error (saw=%v), got %v", saw.Load(), err)
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatalf("expected 0 POSTs and N preserved, posts=%d", posts.Load())
				}
			})
		}

		t.Run("promotion_gc_refresh_uses_orig_uid", func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			posts := countStatePosts(srv)
			const name = "exp-promo-orig-uid"
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
				"previousSnapshotID":        snapP,
				"previousSnapshotBucket":    "mk-bkt",
				"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
				"restoreTargetSnapshotID":   snapP,
				"containerName":             "trainer",
				"crossCluster":              true,
			})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var metaUpdates atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					rep := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
					rep.SetUID("sm-B")
					if err := dyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
						return true, nil, err
					}
					return true, rep, nil
				}
				metaUpdates.Add(1)
				return false, nil, nil
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
			c.WaitAsyncDeletes()
			if !errors.Is(err, errHibernautUIDReplaced) {
				t.Fatalf("expected errHibernautUIDReplaced, got %v", err)
			}
			if metaUpdates.Load() != 0 || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatalf("expected 0 metadata updates, 0 POSTs, and N preserved; metaUpdates=%d posts=%d", metaUpdates.Load(), posts.Load())
			}
		})
	})

	t.Run("abi_skew_not_found_preserves_protection", func(t *testing.T) {
		for _, stage := range []string{"gc_refresh_get", "gc_refresh_update", "sync_not_found"} {
			t.Run(stage, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapQ)
				posts := countStatePosts(srv)
				name := "nf-abi-" + strings.ReplaceAll(stage, "_", "-")
				key := "default/" + name
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Running (ColdRestart)", "coldRestartCause": workload.ColdRestartCauseClusterWideABISkew,
					"lastSnapshotID": snapP, "snapshotBucket": "mk-bkt", "containerName": "trainer",
					"incompatibleSnapshotIDs": []any{snapP},
					"lastRestoreFailureTime":  now.Add(-20 * time.Minute).Format(time.RFC3339),
				})
				_ = unstructured.SetNestedField(sm.Object, workload.FallbackColdRestart, "spec", "fallbackPolicy")
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				gets, saw := installPostStatusNotFound(dyn, name, stage)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				wireSyncedTestInformersForExplicitDelete(t, c, sm.DeepCopy())
				c.startAsyncDeleteWorkers(t.Context(), 1)
				c.recordFailedSnapshotProtection(sm, now)
				if !c.isProtectedFailedSnapshot(snapP, now) {
					t.Fatal("fixture: expected snapP protected before ABI-skew GC")
				}
				if stage == "sync_not_found" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				}
				out, replaced := c.reconcileClusterWideABISkewGCChecked(ctx, sm, &desiredMigration{
					Namespace: "default", Name: name, LogicalKey: key,
					WorkloadKind: workload.KindJob, WorkloadName: name,
					FallbackPolicy: workload.FallbackColdRestart,
					TemplatePod:    &corev1.Pod{Spec: job.Spec.Template.Spec},
				})
				c.WaitAsyncDeletes()
				if !saw.Load() || !replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected replaced=true with non-nil sm-A (saw=%v gets=%d), got replaced=%v out=%v", saw.Load(), gets.Load(), replaced, out)
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
					t.Fatalf("expected 0 POSTs and P preserved, posts=%d", posts.Load())
				}
				if !c.isProtectedFailedSnapshot(snapP, now) {
					t.Fatal("expected failed-snapshot protection retained on NotFound")
				}
				c.failedSnapshotProtectedMu.Lock()
				_, tombstoned := c.failedSnapshotClearedTill[snapP]
				c.failedSnapshotProtectedMu.Unlock()
				if tombstoned {
					t.Fatal("expected no premature failed-snapshot clear tombstone on NotFound")
				}
			})
		}
	})

	t.Run("pending_recreate_sync_not_found_returns_nil_and_keeps_pod", func(t *testing.T) {
		for _, mode := range []string{"fail_closed", "cold_restart"} {
			t.Run(mode, func(t *testing.T) {
				wallNow := time.Now().UTC().Truncate(time.Second)
				name := "nf-pr-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				fb := workload.FallbackFail
				if mode == "cold_restart" {
					fb = workload.FallbackColdRestart
				}
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				job.Annotations = map[string]string{
					workload.AnnotationCrossCluster:   "true",
					workload.AnnotationFallbackPolicy: fb,
				}
				cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"incompatibleAccelerators": []any{"nvidia-l4"},
					"lastTransitionTime":       wallNow.Add(-time.Hour).Format(time.RFC3339),
				})
				_ = unstructured.SetNestedField(sm.Object, fb, "spec", "fallbackPolicy")
				pod := makeIncompatAccelPendingPod(job, name+"-0", snapN, wallNow.Add(-10*time.Minute))
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				gets, saw := installPostStatusNotFound(dyn, name, "gc_refresh_get")
				kube := k8sfake.NewSimpleClientset(job, pod)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", incompatibleAccelPendingTimeout: time.Minute,
					nowFn: func() time.Time { return wallNow }, log: logr.Discard(),
				}
				if mode == "fail_closed" {
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
				} else {
					c.recordSuppressedStateSlot(key, "sm-A", 0, "old-sig", 1)
				}
				posts := countStatePosts(srv)
				dm := desiredMigration{
					Namespace: "default", Name: name, LogicalKey: key,
					WorkloadKind: workload.KindJob, WorkloadName: name,
					OwnerAPIVer: "batch/v1", OwnerUID: job.UID, FallbackPolicy: fb,
				}
				out := c.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
				if !saw.Load() || out != nil {
					t.Fatalf("expected nil return on sync NotFound (saw=%v gets=%d), got out=%v", saw.Load(), gets.Load(), out)
				}
				if posts.Load() != 0 {
					t.Fatalf("expected 0 POSTs, got %d", posts.Load())
				}
				gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
				if err != nil || gotPod.DeletionTimestamp != nil || len(gotPod.OwnerReferences) == 0 {
					t.Fatalf("expected Pod neither deleted nor disowned, got pod=%v err=%v", gotPod, err)
				}
			})
		}
	})

	t.Run("gc_preserve_sync_not_found_no_panic_and_keeps_refs", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapS)
		posts := countStatePosts(srv)
		const name, key = "nf-gc-pres", "default/nf-gc-pres"
		cachedSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapS, "snapshotBucket": "bkt-s",
			"containerName": "trainer", "crossCluster": true,
		})
		liveSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreAttempts": int64(1),
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), liveSM)
		var gets atomic.Int32
		var saw atomic.Bool
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			if gets.Add(1) == 1 {
				return true, liveSM.DeepCopy(), nil
			}
			saw.Store(true)
			_ = dyn.Tracker().Delete(hibernautGVR, "default", name)
			return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			missingDesiredPasses: map[string]int{key: 5},
			missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
		}
		attachHibernautLister(t, c, cachedSM)
		liveUIDKey := gcRetryKey(liveSM)
		c.recordGCFailureWithSeed(liveUIDKey, now.Add(-time.Hour), false, time.Time{})
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		dyn.ClearActions()

		c.reconcileHibernautsAndGC(ctx, map[string]bool{})
		c.WaitAsyncDeletes()
		if !saw.Load() {
			t.Fatalf("expected sync NotFound on GET 2 (gets=%d)", gets.Load())
		}
		if _, ok := c.missingDesiredPasses[key]; ok {
			t.Fatal("expected missingDesiredPasses cleared")
		}
		if _, ok := c.missingDesiredSince[key]; ok {
			t.Fatal("expected missingDesiredSince cleared")
		}
		c.gcRetryMu.Lock()
		_, hasBackoff := c.gcRetryBackoff[liveUIDKey]
		c.gcRetryMu.Unlock()
		if hasBackoff {
			t.Fatal("expected gcRetryBackoff cleared for liveUIDKey")
		}
		if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
			t.Fatalf("expected stateSyncRetryAt kept, got pending=%v due=%v", pending, due)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected 0 POSTs and previous snapshot P preserved, posts=%d", posts.Load())
		}
		refSnap := c.orphanRefSnap.Load()
		if refSnap == nil {
			t.Fatal("expected orphanRefSnap published")
		}
		for _, want := range []string{snapS, snapN, snapP} {
			if !refSnap.refs[want] {
				t.Fatalf("expected snapshot %s recorded in orphan refs, got %v", want, refSnap.refs)
			}
		}
		for _, wantBkt := range []string{"bkt-s", "mk-bkt"} {
			if !refSnap.refBuckets[wantBkt] {
				t.Fatalf("expected bucket %s recorded in orphan refBuckets, got %v", wantBkt, refSnap.refBuckets)
			}
		}
		for _, a := range dyn.Actions() {
			if a.GetResource() == hibernautGVR && (a.GetVerb() == "update" || a.GetVerb() == "delete" || a.GetVerb() == "patch") {
				t.Fatalf("expected zero mutating actions on hibernauts after NotFound, got %s (subresource=%q)", a.GetVerb(), a.GetSubresource())
			}
		}
	})
}

type deadlineRecordingDynamicClient struct {
	dynamic.Interface
	onGet func(context.Context)
}

func (d *deadlineRecordingDynamicClient) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &deadlineRecordingNamespaceable{NamespaceableResourceInterface: d.Interface.Resource(resource), onGet: d.onGet}
}

type deadlineRecordingNamespaceable struct {
	dynamic.NamespaceableResourceInterface
	onGet func(context.Context)
}

func (d *deadlineRecordingNamespaceable) Namespace(ns string) dynamic.ResourceInterface {
	return &deadlineRecordingResource{ResourceInterface: d.NamespaceableResourceInterface.Namespace(ns), onGet: d.onGet}
}

type deadlineRecordingResource struct {
	dynamic.ResourceInterface
	onGet func(context.Context)
}

func (d *deadlineRecordingResource) Get(ctx context.Context, name string, options metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if d.onGet != nil {
		d.onGet(ctx)
	}
	return d.ResourceInterface.Get(ctx, name, options, subresources...)
}

func TestLiveSelectionValidatesCRLogicalKeyAndGetBudget(t *testing.T) {
	now := time.Date(2026, 12, 25, 8, 45, 0, 0, time.UTC)
	snapN := workload.FormatShardedSnapshotID("lk-0", time.Unix(1797040100, 0))
	snapQ := workload.FormatShardedSnapshotID("lk-0", time.Unix(1797040200, 0))

	for _, slotted := range []bool{false, true} {
		path := "zero_slot"
		attempts := int64(0)
		if slotted {
			path = "slot_block"
			attempts = 1
		}
		t.Run(path, func(t *testing.T) {
			const name, key = "lk-job", "default/lk-job"
			cases := []struct {
				name       string
				argKey     string
				cachedSpec string
				liveSpec   string
				wantSkip   bool
			}{
				{name: "explicit_vs_changed", argKey: key, cachedSpec: key, liveSpec: "default/other-key", wantSkip: true},
				{name: "explicit_vs_cross_ns", argKey: key, cachedSpec: key, liveSpec: "other-ns/lk-job", wantSkip: true},
				{name: "omitted_vs_cleared", argKey: "", cachedSpec: "default/custom", liveSpec: "", wantSkip: true},
				{name: "explicit_fallback_empty_live", argKey: "default/custom", cachedSpec: "", liveSpec: "", wantSkip: false},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
					cached := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true, "restoreAttempts": attempts,
					})
					_ = unstructured.SetNestedField(cached.Object, tc.cachedSpec, "spec", "logicalKey")
					live := cached.DeepCopy()
					_ = unstructured.SetNestedField(live.Object, tc.liveSpec, "spec", "logicalKey")
					baseDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), live)
					var sawDeadline atomic.Bool
					wrapped := &deadlineRecordingDynamicClient{
						Interface: baseDyn,
						onGet: func(gCtx context.Context) {
							dl, ok := gCtx.Deadline()
							if !ok {
								t.Error("expected live GET context to carry a deadline")
								return
							}
							rem := time.Until(dl)
							if rem <= 0 || rem > pruneHydrationLiveGetBudget {
								t.Errorf("expected live GET deadline within %s, got %s", pruneHydrationLiveGetBudget, rem)
								return
							}
							sawDeadline.Store(true)
						},
					}
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: wrapped, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					posts := countStatePosts(srv)
					if tc.wantSkip {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
						res, err := c.syncWorkloadStateToGCSWithOptions(context.Background(), cached, tc.argKey, workloadStateSyncOptions{verifyLiveSelection: true})
						if err != nil || !res.skipped || !res.logicalKeyMismatch || res.notFound || res.liveSM == nil || posts.Load() != 0 {
							t.Fatalf("expected logicalKeyMismatch skip with 0 POSTs, got res=%+v err=%v posts=%d", res, err, posts.Load())
						}
						if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapQ {
							t.Fatalf("expected same-UID pending commit retained, got ok=%v p=%+v", ok, p)
						}
						c.markWorkloadStateNewSnapshotCommit(key, "sm-dead", snapQ)
						res, err = c.syncWorkloadStateToGCSWithOptions(context.Background(), cached, tc.argKey, workloadStateSyncOptions{verifyLiveSelection: true})
						if err != nil || !res.skipped || posts.Load() != 0 {
							t.Fatalf("expected skip with 0 POSTs for other-UID pending, got res=%+v err=%v posts=%d", res, err, posts.Load())
						}
						if _, ok := c.getPendingNewSnapshotCommit(key); ok {
							t.Fatal("expected other-UID pending commit deleted on logicalKey mismatch")
						}
					} else {
						res, err := c.syncWorkloadStateToGCSWithOptions(context.Background(), cached, tc.argKey, workloadStateSyncOptions{verifyLiveSelection: true})
						if err != nil || res.skipped || posts.Load() != 1 {
							t.Fatalf("expected save with 1 POST, got res=%+v err=%v posts=%d", res, err, posts.Load())
						}
					}
					if !sawDeadline.Load() {
						t.Fatal("expected live GET with bounded deadline")
					}
				})
			}
		})
	}
}

type delayedHibernautGetClient struct {
	dynamic.Interface
	gets        atomic.Int32
	delayOnGet  int32
	delay       time.Duration
	replacement *unstructured.Unstructured
	expired     atomic.Bool
}

type delayedHibernautGetNS struct {
	dynamic.NamespaceableResourceInterface
	parent *delayedHibernautGetClient
}

type delayedHibernautGetResource struct {
	dynamic.ResourceInterface
	parent *delayedHibernautGetClient
}

func (d *delayedHibernautGetClient) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	if gvr != hibernautGVR {
		return d.Interface.Resource(gvr)
	}
	return &delayedHibernautGetNS{NamespaceableResourceInterface: d.Interface.Resource(gvr), parent: d}
}

func (d *delayedHibernautGetNS) Namespace(ns string) dynamic.ResourceInterface {
	return &delayedHibernautGetResource{ResourceInterface: d.NamespaceableResourceInterface.Namespace(ns), parent: d.parent}
}

func (d *delayedHibernautGetResource) Get(ctx context.Context, name string, opts metav1.GetOptions, subs ...string) (*unstructured.Unstructured, error) {
	if d.parent.gets.Add(1) == d.parent.delayOnGet {
		if d.parent.delay > 0 {
			select {
			case <-ctx.Done():
				d.parent.expired.Store(true)
				return nil, ctx.Err()
			case <-time.After(d.parent.delay):
			}
		}
		if d.parent.replacement != nil {
			return d.parent.replacement.DeepCopy(), nil
		}
	}
	return d.ResourceInterface.Get(ctx, name, opts, subs...)
}

func TestNonVerifyingLiveGetPreservesParentDeadlineAndSlowRetentionSync(t *testing.T) {
	snapP := workload.FormatShardedSnapshotID("dl-0", time.Unix(1797041100, 0))
	snapN := workload.FormatShardedSnapshotID("dl-0", time.Unix(1797041200, 0))
	snapQ := workload.FormatShardedSnapshotID("dl-0", time.Unix(1797041300, 0))

	t.Run("preserves_parent_deadline", func(t *testing.T) {
		now := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
		for _, slotted := range []bool{false, true} {
			for _, withDeadline := range []bool{false, true} {
				path := "zero_slot"
				attempts := int64(0)
				if slotted {
					path = "slot_block"
					attempts = 1
				}
				label := path + "_no_deadline"
				if withDeadline {
					label = path + "_parent_20s"
				}
				t.Run(label, func(t *testing.T) {
					const name, key = "dl-job", "default/dl-job"
					cli, _ := newSignedRetryCarryGCS(t, snapN, snapQ)
					sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true, "restoreAttempts": attempts,
					})
					baseDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					parentCtx := context.Background()
					var wantDL time.Time
					if withDeadline {
						var cancel context.CancelFunc
						parentCtx, cancel = context.WithTimeout(t.Context(), 20*time.Second)
						defer cancel()
						wantDL, _ = parentCtx.Deadline()
					}
					var sawGet atomic.Bool
					wrapped := &deadlineRecordingDynamicClient{
						Interface: baseDyn,
						onGet: func(gCtx context.Context) {
							sawGet.Store(true)
							dl, ok := gCtx.Deadline()
							if ok != withDeadline {
								t.Errorf("got hasDeadline=%v (dl=%v), want %v", ok, dl, withDeadline)
							} else if withDeadline && !dl.Equal(wantDL) {
								t.Errorf("expected parent deadline %v unchanged, got %v", wantDL, dl)
							}
						},
					}
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: wrapped, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					if !slotted {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					}
					if _, err := c.syncWorkloadStateToGCSWithOptions(parentCtx, sm, key, workloadStateSyncOptions{}); err != nil {
						t.Fatalf("unexpected sync error: %v", err)
					}
					if !sawGet.Load() {
						t.Fatal("expected non-verifying live GET to execute")
					}
				})
			}
		}
	})

	t.Run("zero_reset_suppression_deadline_scoping", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		for _, tc := range []struct {
			name      string
			verify    bool
			reconcile bool
			wantBound bool
		}{
			{name: "non_verifying_preserves_parent", verify: false, wantBound: false},
			{name: "verifying_bounds_budget", verify: true, wantBound: true},
			{name: "reconcile_heartbeat_bounds_budget", reconcile: true, wantBound: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				const name, key = "dl-zr", "default/dl-zr"
				cli, _ := newSignedRetryCarryGCS(t, snapN)
				lastID := ""
				if tc.reconcile {
					lastID = snapN
				}
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": lastID, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
				})
				baseDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				parentCtx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				wantDL, _ := parentCtx.Deadline()
				var gets atomic.Int32
				wrapped := &deadlineRecordingDynamicClient{
					Interface: baseDyn,
					onGet: func(gCtx context.Context) {
						gets.Add(1)
						dl, ok := gCtx.Deadline()
						if !ok {
							t.Error("expected deadline on zero-reset live GET")
							return
						}
						if tc.wantBound {
							if rem := time.Until(dl); rem <= 0 || rem > pruneHydrationLiveGetBudget+time.Second {
								t.Errorf("expected zero-reset GET bounded by %v, got remaining %v", pruneHydrationLiveGetBudget, rem)
							}
						} else if !dl.Equal(wantDL) {
							t.Errorf("expected parent deadline %v unchanged, got %v", wantDL, dl)
						}
					},
				}
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(job), dynClient: wrapped, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.recordSuppressedStateSlot(key, "sm-A", 0, "old", 3)
				if tc.reconcile {
					attachHibernautLister(t, c, sm)
					c.lastStateHeartbeat = map[string]time.Time{key: time.Now()}
					c.reconcileWorkloads(parentCtx)
				} else if _, err := c.syncWorkloadStateToGCSWithOptions(parentCtx, sm, key, workloadStateSyncOptions{
					verifyLiveSelection: tc.verify,
				}); err != nil {
					t.Fatalf("unexpected sync error: %v", err)
				}
				if gets.Load() != 1 {
					t.Fatalf("expected 1 zero-reset live GET, got %d", gets.Load())
				}
			})
		}
	})

	for _, tc := range []struct {
		name            string
		attempts        int64
		replace         bool
		seedSuppression bool
	}{
		{name: "slow_same_uid_retention_sync", attempts: 1, replace: false},
		{name: "slow_replacement_retention_sync", attempts: 1, replace: true},
		{name: "slow_zero_reset_suppression_replacement_retention_sync", attempts: 0, replace: true, seedSuppression: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			now := time.Now().UTC().Truncate(time.Second)
			const name, key = "slow-exp", "default/slow-exp"
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
				"previousSnapshotID":        snapP,
				"previousSnapshotBucket":    "mk-bkt",
				"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
				"containerName":             "trainer",
				"restoreAttempts":           tc.attempts,
				"crossCluster":              true,
				"restoreTargetSnapshotID":   snapP,
				"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
			})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			wrap := &delayedHibernautGetClient{
				Interface:  dyn,
				delayOnGet: 2,
				delay:      pruneHydrationLiveGetBudget + 100*time.Millisecond,
			}
			if tc.replace {
				rep := sm.DeepCopy()
				rep.SetUID("sm-B")
				wrap.replacement = rep
			}
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: wrap, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			if tc.seedSuppression {
				c.recordSuppressedStateSlot(key, "sm-A", 0, "old", 3)
			}
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				HibernautUID: "sm-A", OwnerUID: "uid-job",
				LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
				PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
				ContainerName: "trainer", Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			var posts atomic.Int32
			var deletedBeforePost atomic.Bool
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				} else if r.Method == http.MethodDelete && strings.Contains(obj, snapN) && posts.Load() == 0 {
					deletedBeforePost.Store(true)
				}
				return 0
			})
			dm := desiredMigration{
				Namespace: "default", Name: name, LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true,
			}
			out, _, _, _, expErr := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, &dm, false)
			c.WaitAsyncDeletes()
			if wrap.gets.Load() != 2 || wrap.expired.Load() {
				t.Fatalf("expected 2 GETs with no child deadline expiry, got gets=%d expired=%v", wrap.gets.Load(), wrap.expired.Load())
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			present := srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer")
			if !tc.replace {
				if expErr != nil {
					t.Fatalf("expected nil expErr, got %v", expErr)
				}
				liveLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
				if liveLast != snapP || posts.Load() != 1 || ws.LastSnapshotID != snapP || present || deletedBeforePost.Load() {
					t.Fatalf("expected P saved before N deleted, got liveLast=%q posts=%d wsLast=%q present=%v deletedBeforePost=%v",
						liveLast, posts.Load(), ws.LastSnapshotID, present, deletedBeforePost.Load())
				}
			} else {
				if !errors.Is(expErr, errHibernautUIDReplaced) {
					t.Fatalf("expected errHibernautUIDReplaced, got %v", expErr)
				}
				if rep := observedReplacementOr(expErr); rep == nil || rep.GetUID() != "sm-B" {
					t.Fatalf("expected observed replacement sm-B, got %v", rep)
				}
				if posts.Load() != 0 || ws.LastSnapshotID != snapN || !present {
					t.Fatalf("expected 0 POSTs, state keeping N, and N retained; got posts=%d wsLast=%q present=%v",
						posts.Load(), ws.LastSnapshotID, present)
				}
			}
		})
	}
}

func makeOwnedSourcePodOnNode(job *batchv1.Job, podName, nodeName string, phase corev1.PodPhase, createdAt time.Time) *corev1.Pod {
	pod := makeUnschedulableJobPod(job, podName, createdAt)
	pod.CreationTimestamp = metav1.NewTime(createdAt)
	pod.Spec.NodeName = nodeName
	pod.Status = corev1.PodStatus{Phase: phase}
	return pod
}

func assertPodDisownedBeforeDelete(t *testing.T, kube *k8sfake.Clientset, podName string) {
	t.Helper()
	disownIdx, deleteIdx := -1, -1
	for i, a := range kube.Actions() {
		if a.GetResource().Resource != "pods" || a.GetSubresource() != "" {
			continue
		}
		switch a.GetVerb() {
		case "update":
			ua, ok := a.(k8stesting.UpdateAction)
			if !ok {
				continue
			}
			if p, ok := ua.GetObject().(*corev1.Pod); ok && p.Name == podName && metav1.GetControllerOf(p) == nil && len(p.OwnerReferences) == 0 && disownIdx < 0 {
				disownIdx = i
			}
		case "delete":
			if da, ok := a.(k8stesting.DeleteAction); ok && da.GetName() == podName && deleteIdx < 0 {
				deleteIdx = i
			}
		}
	}
	if disownIdx < 0 || deleteIdx < 0 || disownIdx >= deleteIdx {
		t.Fatalf("expected Pod %s update removing controller ownerReferences before delete, got disownIdx=%d deleteIdx=%d", podName, disownIdx, deleteIdx)
	}
}

func TestLogicalKeyMismatchFencesAndStockoutCheck(t *testing.T) {
	ctx := t.Context()
	snapOld := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042000, 0))
	snapP := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042100, 0))
	snapN := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042200, 0))
	snapQ := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042300, 0))
	snapS := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042400, 0))
	snapInProg := workload.FormatShardedSnapshotID("km-0", time.Unix(1797042500, 0))
	const origKey, nextKey = "default/original", "default/updated"

	countMatchingLogs := func(entries []capturedLogEntry, substr, wantKey, wantCRKey string) int {
		n := 0
		for _, e := range entries {
			if !strings.Contains(e.msg, substr) {
				continue
			}
			var gotKey, gotCRKey string
			for i := 0; i+1 < len(e.kvs); i += 2 {
				switch e.kvs[i] {
				case "logicalKey":
					gotKey, _ = e.kvs[i+1].(string)
				case "crLogicalKey":
					gotCRKey, _ = e.kvs[i+1].(string)
				case "error":
					t.Errorf("expected Info log without error field, got %+v", e)
				}
			}
			if gotKey != wantKey || gotCRKey != wantCRKey {
				t.Errorf("log %q keys=(%q, %q), want (%q, %q)", e.msg, gotKey, gotCRKey, wantKey, wantCRKey)
			}
			n++
		}
		return n
	}

	t.Run("precheck_zero_get_rate_limited_and_verifying_still_reads_live", func(t *testing.T) {
		now := time.Date(2026, 12, 25, 9, 10, 0, 0, time.UTC)
		const name, key = "km-pre", "default/km-pre"
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		posts := countStatePosts(srv)
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(1),
		})
		_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		logger, logMu, logEntries := newCapturingLogger()
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logger,
		}
		for _, delta := range []time.Duration{0, time.Minute} {
			now = now.Add(delta)
			res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, nextKey, workloadStateSyncOptions{})
			if err != nil || !res.skipped || !res.logicalKeyMismatch || res.notFound || res.liveSM != nil {
				t.Fatalf("expected 0-GET logicalKeyMismatch skip, got res=%+v err=%v", res, err)
			}
		}
		if countHibernautGets(dyn) != 0 || posts.Load() != 0 {
			t.Fatalf("expected 0 GETs and 0 POSTs, got gets=%d posts=%d", countHibernautGets(dyn), posts.Load())
		}
		logMu.Lock()
		gotLogs := countMatchingLogs(*logEntries, "Skipping WorkloadState sync because logicalKey", nextKey, origKey)
		logMu.Unlock()
		if gotLogs != 1 {
			t.Fatalf("expected 1 rate-limited mismatch log within 10m, got %d", gotLogs)
		}
		if !c.allowRateLimitedWarning("workload-state-sync:"+key, 10*time.Minute) {
			t.Fatal("expected mismatch rate-limit key not to collide with sync failure event key")
		}
		now = now.Add(10 * time.Minute)
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, nextKey, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		logMu.Lock()
		gotLogs = countMatchingLogs(*logEntries, "Skipping WorkloadState sync because logicalKey", nextKey, origKey)
		logMu.Unlock()
		if gotLogs != 2 {
			t.Fatalf("expected 2nd mismatch log after 10m window, got %d", gotLogs)
		}
		c.pruneRateLimitedWarningsForHibernaut("default", name)
		c.warnMu.Lock()
		_, stillPresent := c.rateLimitedWarned["workload-state-sync:"+key+"/key-mismatch"]
		c.warnMu.Unlock()
		if stillPresent {
			t.Fatal("expected mismatch rate-limit key pruned for deleted Hibernaut")
		}

		// Verifying heartbeat must still GET live so cached A with drifted key cannot wipe B's retry.
		job := makeRetryCarryKueueJob(name, "uid-job", false)
		job.Annotations = map[string]string{
			workload.AnnotationWorkloadKey:  "updated",
			workload.AnnotationCrossCluster: "true",
		}
		c.clientset = k8sfake.NewSimpleClientset(job)
		c.reconcileWorkloads(ctx)
		old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if gotKey, _, _ := unstructured.NestedString(old.Object, "spec", "logicalKey"); gotKey != origKey {
			t.Fatalf("fixture: expected cached CR logicalKey %q, got %q", origKey, gotKey)
		}
		rep := old.DeepCopy()
		rep.SetUID("sm-B")
		_ = unstructured.SetNestedField(rep.Object, nextKey, "spec", "logicalKey")
		if err := dyn.Tracker().Update(hibernautGVR, rep, "default"); err != nil {
			t.Fatal(err)
		}
		attachHibernautLister(t, c, old)
		c.lastStateHeartbeat = map[string]time.Time{key: {}}
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if countHibernautGets(dyn) == 0 || posts.Load() != 0 {
			t.Fatalf("expected live GET and 0 POSTs for verifying sync, got gets=%d posts=%d", countHibernautGets(dyn), posts.Load())
		}
		if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
			t.Fatalf("expected replacement B retry preserved, got pending=%v due=%v", pending, due)
		}
	})

	for _, withGCS := range []bool{true, false} {
		sub := "stockout_refuses_override_without_gcs"
		if withGCS {
			sub = "stockout_refuses_override_with_gcs"
		}
		t.Run(sub, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			const name, key = "km-stockout", "default/km-stockout"
			job := makeRetryCarryKueueJob(name, "uid-owner", false)
			job.Annotations = map[string]string{
				workload.AnnotationWorkloadKey:  "updated",
				workload.AnnotationCrossCluster: "true",
			}
			var cli *gcsstore.Client
			var posts *atomic.Int32
			if withGCS {
				var srv *fakeCtrlGCSServer
				cli, srv = newSignedRetryCarryGCS(t, snapN)
				posts = countStatePosts(srv)
			}
			sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
			})
			_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
			_ = unstructured.SetNestedField(sm.Object, true, "spec", "explicitWorkloadKey")
			wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
			logger, logMu, logEntries := newCapturingLogger()
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logger,
			}
			desired, ok, err := c.collectDesiredMigrations(ctx)
			if !ok || err != nil {
				t.Fatalf("collectDesiredMigrations: ok=%v err=%v", ok, err)
			}
			dm := desired[key]
			if dm.LogicalKey != nextKey {
				t.Fatalf("got dm.LogicalKey=%q, want %q", dm.LogicalKey, nextKey)
			}
			for _, step := range []struct {
				delta    time.Duration
				wantLogs int
			}{
				{0, 1},
				{time.Minute, 1},
				{10 * time.Minute, 2},
			} {
				now = now.Add(step.delta)
				dyn.ClearActions()
				if replaced := c.evictWorkloadOnStockoutChecked(ctx, sm, dm, nil, time.Minute); replaced {
					t.Fatal("expected replaced=false on logicalKey mismatch")
				}
				if gets := countHibernautGets(dyn); gets != 1 {
					t.Fatalf("expected only 1 pre-eviction live GET (0 extra GETs), got %d", gets)
				}
				for _, a := range dyn.Actions() {
					if a.GetVerb() == "update" || a.GetVerb() == "patch" || a.GetVerb() == "delete" {
						t.Fatalf("expected no eviction or CR mutation, got %s on %s", a.GetVerb(), a.GetResource().Resource)
					}
				}
				logMu.Lock()
				gotLogs := countMatchingLogs(*logEntries, "Deferring voluntary cross-cluster stockout eviction because logicalKey", nextKey, origKey)
				logMu.Unlock()
				if gotLogs != step.wantLogs {
					t.Fatalf("expected %d rate-limited stockout logs, got %d", step.wantLogs, gotLogs)
				}
			}
			if withGCS {
				if posts.Load() != 0 {
					t.Fatalf("expected 0 state POSTs, got %d", posts.Load())
				}
				if ws, lErr := cli.LoadWorkloadState(ctx, nextKey); lErr != nil || ws != nil {
					t.Fatalf("expected no WorkloadState written under %s, got ws=%+v err=%v", nextKey, ws, lErr)
				}
			}
			c.pruneRateLimitedWarningsForHibernaut("default", name)
			c.warnMu.Lock()
			_, stillPresent := c.rateLimitedWarned["workload-state-sync:"+key+"/stockout-key-mismatch"]
			c.warnMu.Unlock()
			if stillPresent {
				t.Fatal("expected stockout mismatch rate-limit key pruned for deleted Hibernaut")
			}
		})

		emptySub := "stockout_evicts_empty_cr_override_without_gcs"
		if withGCS {
			emptySub = "stockout_evicts_empty_cr_override_with_gcs"
		}
		t.Run(emptySub, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			const name, key = "km-stockout-empty", "default/km-stockout-empty"
			job := makeRetryCarryKueueJob(name, "uid-owner", false)
			job.Annotations = map[string]string{
				workload.AnnotationWorkloadKey:  "updated",
				workload.AnnotationCrossCluster: "true",
			}
			var cli *gcsstore.Client
			var posts *atomic.Int32
			if withGCS {
				var srv *fakeCtrlGCSServer
				cli, srv = newSignedRetryCarryGCS(t)
				posts = countStatePosts(srv)
			}
			sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
				"phase": "Migrating", "lastSnapshotID": "", "snapshotBucket": "",
				"containerName": "trainer", "crossCluster": true,
			})
			_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
			_ = unstructured.SetNestedField(sm.Object, true, "spec", "explicitWorkloadKey")
			wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, string(job.UID), "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			desired, ok, err := c.collectDesiredMigrations(ctx)
			if !ok || err != nil {
				t.Fatalf("collectDesiredMigrations: ok=%v err=%v", ok, err)
			}
			dm := desired[key]
			if dm.LogicalKey != nextKey {
				t.Fatalf("got dm.LogicalKey=%q, want %q", dm.LogicalKey, nextKey)
			}
			if replaced := c.evictWorkloadOnStockoutChecked(ctx, sm, dm, nil, 5*time.Minute); replaced {
				t.Fatal("expected replaced=false on empty-CR stockout eviction")
			}
			gotWL, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-"+name, metav1.GetOptions{})
			if err != nil || !hasWorkloadEvictedCondition(gotWL) {
				t.Fatalf("expected empty CR with mismatched logicalKey to evict, got err=%v evicted=%v", err, hasWorkloadEvictedCondition(gotWL))
			}
			if withGCS {
				if posts.Load() != 0 {
					t.Fatalf("expected 0 state POSTs on empty-CR stockout eviction, got %d", posts.Load())
				}
				for _, k := range []string{origKey, nextKey} {
					if ws, lErr := cli.LoadWorkloadState(ctx, k); lErr != nil || ws != nil {
						t.Fatalf("expected no WorkloadState written under %s, got ws=%+v err=%v", k, ws, lErr)
					}
				}
			}
		})
	}

	t.Run("expiry_preseeded_override_keeps_snapshot_and_plain_error", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "km-exp-override", "default/km-exp-override"
		job := makeRetryCarryKueueJob(name, "uid-owner", false)
		job.Annotations = map[string]string{
			workload.AnnotationWorkloadKey:  "updated",
			workload.AnnotationCrossCluster: "true",
		}
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
			"previousSnapshotID":        snapP,
			"previousSnapshotBucket":    "mk-bkt",
			"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
			"restoreTargetSnapshotID":   snapP,
			"restoreAttempts":           int64(1),
			"containerName":             "trainer",
			"crossCluster":              true,
		})
		_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
		_ = unstructured.SetNestedField(sm.Object, true, "spec", "explicitWorkloadKey")
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: nextKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			HibernautUID: "sm-A", OwnerUID: string(job.UID),
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			ContainerName: "trainer", Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		posts := countStatePosts(srv)
		c.reconcileWorkloads(ctx)
		c.WaitAsyncDeletes()
		ws, err := cli.LoadWorkloadState(ctx, nextKey)
		if err != nil || ws == nil || ws.LastSnapshotID != snapN {
			t.Fatalf("expected %s to keep selecting N, got ws=%+v err=%v", nextKey, ws, err)
		}
		live, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		liveLast, _, _ := unstructured.NestedString(live.Object, "status", "lastSnapshotID")
		if liveLast != snapP || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatalf("expected P promoted, 0 POSTs, and N retained; got liveLast=%q posts=%d", liveLast, posts.Load())
		}
		if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapQ {
			t.Fatalf("expected same-UID pending commit preserved across expiry mismatch, got ok=%v p=%+v", ok, p)
		}

		// All four expiry sync-stop sites return a plain error (not errHibernautUIDReplaced) and retain victims.
		for _, tc := range []struct {
			name    string
			lastAge time.Duration
			prevAge time.Duration
			rt      string
			victims []string
		}{
			{name: "promotion", lastAge: 2 * time.Hour, prevAge: 10 * time.Minute, rt: snapP, victims: []string{snapN}},
			{name: "restore_target", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour, rt: snapP, victims: []string{snapP}},
			{name: "previous", lastAge: 10 * time.Minute, prevAge: 2 * time.Hour, victims: []string{snapP}},
			{name: "all_expired", lastAge: 2 * time.Hour, prevAge: 2 * time.Hour, victims: []string{snapN, snapP}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				bCli, bSrv := newSignedRetryCarryGCS(t, snapP, snapN)
				bPosts := countStatePosts(bSrv)
				bName := "km-exp-" + strings.ReplaceAll(tc.name, "_", "-")
				status := map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt":     now.Add(-tc.lastAge).Format(time.RFC3339),
					"previousSnapshotID":        snapP,
					"previousSnapshotBucket":    "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-tc.prevAge).Format(time.RFC3339),
					"containerName":             "trainer",
					"crossCluster":              true,
					"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
				}
				if tc.rt != "" {
					status["restoreTargetSnapshotID"] = tc.rt
				}
				bSM := makeOwnedJobHibernaut(bName, "sm-A", "uid-job", status)
				_ = unstructured.SetNestedField(bSM.Object, origKey, "spec", "logicalKey")
				bDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), bSM)
				bCtrl := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: bDyn, gcsClient: bCli,
					localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				dm := desiredMigration{Namespace: "default", Name: bName, LogicalKey: nextKey, WorkloadKind: workload.KindJob, WorkloadName: bName, CrossCluster: true}
				out, _, _, _, expErr := bCtrl.expireStaleSnapshotsIfNeededChecked(ctx, bSM, "default", nil, &dm, false)
				bCtrl.WaitAsyncDeletes()
				if out == nil || expErr == nil || errors.Is(expErr, errHibernautUIDReplaced) || !strings.Contains(expErr.Error(), "logicalKey mismatch") {
					t.Fatalf("expected non-nil out and plain logicalKey mismatch error, got out=%v err=%v", out, expErr)
				}
				if bPosts.Load() != 0 {
					t.Fatalf("expected 0 POSTs, got %d", bPosts.Load())
				}
				for _, v := range tc.victims {
					if !bSrv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", v, "trainer") {
						t.Fatalf("expected snapshot %s retained", v)
					}
				}
			})
		}
	})

	t.Run("checked_return_callers_report_unreplaced_and_skip_delete", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		for _, site := range []string{"superseded_prev", "zero_fallback_prune", "abi_skew"} {
			t.Run(site, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				posts := countStatePosts(srv)
				name := "km-ret-" + strings.ReplaceAll(site, "_", "-")
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				var sm *unstructured.Unstructured
				var kubeObjs []runtime.Object
				switch site {
				case "superseded_prev":
					sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
						"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
					})
				case "zero_fallback_prune":
					sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
						"activePod": name + "-0", "activePodUID": "pod-1", "currentNode": "node-1",
					})
					kubeObjs = []runtime.Object{
						&corev1.Pod{
							ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "default", UID: "pod-1"},
							Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
							Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}}},
						},
						&corev1.Node{
							ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
							Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
						},
					}
				case "abi_skew":
					sm = makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
						"phase": "Running (ColdRestart)", "coldRestartCause": workload.ColdRestartCauseClusterWideABISkew,
						"lastSnapshotID": snapP, "snapshotBucket": "mk-bkt", "containerName": "trainer",
						"incompatibleSnapshotIDs": []any{snapP},
						"lastRestoreFailureTime":  now.Add(-20 * time.Minute).Format(time.RFC3339),
					})
					_ = unstructured.SetNestedField(sm.Object, workload.FallbackColdRestart, "spec", "fallbackPolicy")
					kubeObjs = []runtime.Object{job}
				}
				_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				logger, logMu, logEntries := newCapturingLogger()
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(kubeObjs...), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logger,
				}
				dm := desiredMigration{
					Namespace: "default", Name: name, LogicalKey: nextKey,
					WorkloadKind: workload.KindJob, WorkloadName: name,
					FallbackPolicy: workload.FallbackColdRestart,
					TemplatePod:    &corev1.Pod{Spec: job.Spec.Template.Spec},
				}
				var out *unstructured.Unstructured
				var replaced bool
				switch site {
				case "superseded_prev":
					out, replaced = c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				case "zero_fallback_prune":
					dm.Annotations = map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"}
					out, replaced = c.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, sm, dm)
				case "abi_skew":
					wireSyncedTestInformersForExplicitDelete(t, c, sm.DeepCopy())
					c.startAsyncDeleteWorkers(t.Context(), 1)
					c.recordFailedSnapshotProtection(sm, now)
					out, replaced = c.reconcileClusterWideABISkewGCChecked(ctx, sm, &dm)
				}
				c.WaitAsyncDeletes()
				if replaced || out == nil || out.GetUID() != "sm-A" {
					t.Fatalf("expected (sm-A, false) on same-UID mismatch, got replaced=%v out=%v", replaced, out)
				}
				gotLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
				gotPrev, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotID")
				switch site {
				case "superseded_prev":
					if gotLast != snapN || gotPrev != "" {
						t.Fatalf("expected previousSnapshotID cleared and lastSnapshotID kept, got last=%q prev=%q", gotLast, gotPrev)
					}
				case "zero_fallback_prune":
					if gotLast != "" || gotPrev != "" {
						t.Fatalf("expected both snapshot IDs cleared, got last=%q prev=%q", gotLast, gotPrev)
					}
				case "abi_skew":
					if gotLast != "" {
						t.Fatalf("expected lastSnapshotID cleared, got last=%q", gotLast)
					}
				}
				logMu.Lock()
				gotMismatchLogs := countMatchingLogs(*logEntries, "Skipping WorkloadState sync because logicalKey", nextKey, origKey)
				sawABISkipLog := false
				for _, e := range *logEntries {
					if strings.Contains(e.msg, "Skipping ClusterWideABISkew post-sync deletion after Hibernaut logicalKey mismatch") {
						sawABISkipLog = true
					}
				}
				logMu.Unlock()
				if gotMismatchLogs != 1 {
					t.Fatalf("expected 1 logicalKey mismatch sync log, got %d", gotMismatchLogs)
				}
				if site == "abi_skew" && !sawABISkipLog {
					t.Fatal("expected ClusterWideABISkew logicalKey mismatch skip log")
				}
				if posts.Load() != 0 ||
					!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") ||
					!srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatalf("expected 0 POSTs and snapshots retained, posts=%d", posts.Load())
				}
				if site == "abi_skew" && !c.isProtectedFailedSnapshot(snapP, now) {
					t.Fatal("expected failed-snapshot protection retained on logicalKey mismatch")
				}
			})
		}
	})

	t.Run("watchdog_promotion_keeps_prev_and_disowns_dead_node_pod", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "km-promo", "default/km-promo"
		job := makeRetryCarryKueueJob(name, "uid-job", false)
		srcPod := makeOwnedSourcePodOnNode(job, name+"-0", "dead-node", corev1.PodRunning, now.Add(-10*time.Minute))
		cli, srv := newSignedRetryCarryGCS(t, snapOld, snapN, snapQ)
		posts := countStatePosts(srv)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapOld, "previousSnapshotBucket": "mk-bkt",
			"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
			"activePod": srcPod.Name, "activePodUID": string(srcPod.UID), "currentNode": "dead-node",
			"containerName": "trainer", "crossCluster": true,
			"lastTransitionTime": now.Add(-time.Minute).Format(time.RFC3339),
			"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
		})
		_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		kube := k8sfake.NewSimpleClientset(job, srcPod)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: nextKey, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
		out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
		c.WaitAsyncDeletes()
		if replaced || out == nil || out.GetUID() != "sm-A" {
			t.Fatalf("expected (sm-A, false), got replaced=%v out=%v", replaced, out)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapOld, "trainer") {
			t.Fatalf("expected 0 POSTs and superseded snapshot retained, posts=%d", posts.Load())
		}
		if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapQ {
			t.Fatalf("expected promoted pending commit (sm-A, Q) retained, got ok=%v p=%+v", ok, p)
		}
		if _, err := kube.CoreV1().Pods("default").Get(ctx, srcPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected dead-node source Pod disowned and deleted on tick 1, got err=%v", err)
		}
		assertPodDisownedBeforeDelete(t, kube, srcPod.Name)
	})

	t.Run("watchdog_rollback_keeps_snapshots_and_disowns_dead_node_pod", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "km-rb-pod", "default/km-rb-pod"
		job := makeRetryCarryKueueJob(name, "uid-job", false)
		srcPod := makeOwnedSourcePodOnNode(job, name+"-0", "dead-node", corev1.PodRunning, now.Add(-10*time.Minute))
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
		posts := countStatePosts(srv)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
			"previousSnapshotID":        snapP,
			"previousSnapshotBucket":    "mk-bkt",
			"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
			"inProgressSnapshotID":      snapInProg,
			"inProgressSnapshotBucket":  "mk-bkt",
			"activePod":                 srcPod.Name,
			"activePodUID":              string(srcPod.UID),
			"currentNode":               "dead-node",
			"captureDeadline":           now.Add(-45 * time.Second).Format(time.RFC3339),
			"containerName":             "trainer",
			"crossCluster":              true,
			"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
		})
		_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		kube := k8sfake.NewSimpleClientset(job, srcPod)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
			nowFn: func() time.Time { return now }, log: logr.Discard(),
			asyncDeleteCh:      make(chan asyncDeleteTask, 16),
			asyncDeletePending: make(map[string]bool),
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		dm := desiredMigration{
			Namespace: "default", Name: name, LogicalKey: nextKey,
			WorkloadKind: workload.KindJob, WorkloadName: name,
			FallbackPolicy: workload.FallbackFail, CrossCluster: true,
		}
		out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
		if replaced || out == nil || out.GetUID() != "sm-A" {
			t.Fatalf("expected (sm-A, false), got replaced=%v out=%v", replaced, out)
		}
		if tasks := drainAsyncDeleteTasks(c); len(tasks) != 0 {
			t.Fatalf("expected 0 snapshot deletes enqueued on rollback mismatch, got %+v", tasks)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatalf("expected 0 POSTs and expired N retained, posts=%d", posts.Load())
		}
		if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapQ {
			t.Fatalf("expected pending commit preserved, got ok=%v p=%+v", ok, p)
		}
		if _, err := kube.CoreV1().Pods("default").Get(ctx, srcPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected dead-node source Pod disowned and deleted on tick 1, got err=%v", err)
		}
		assertPodDisownedBeforeDelete(t, kube, srcPod.Name)
	})

	t.Run("watchdog_rollback_fail_preserves_halt_and_pending_commit", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "km-rb-fail", "default/km-rb-fail"
		job := makeRetryCarryKueueJob(name, "uid-job", false)
		job.Annotations = map[string]string{
			workload.AnnotationWorkloadKey:    "updated",
			workload.AnnotationCrossCluster:   "true",
			workload.AnnotationFallbackPolicy: workload.FallbackFail,
		}
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		posts := countStatePosts(srv)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"lastSnapshotCreatedAt":    now.Add(-2 * time.Hour).Format(time.RFC3339),
			"inProgressSnapshotID":     snapInProg,
			"inProgressSnapshotBucket": "mk-bkt",
			"captureDeadline":          now.Add(-45 * time.Second).Format(time.RFC3339),
			"containerName":            "trainer",
			"crossCluster":             true,
			"lastTransitionTime":       now.Add(-time.Minute).Format(time.RFC3339),
		})
		_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
		_ = unstructured.SetNestedField(sm.Object, true, "spec", "explicitWorkloadKey")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		kube := k8sfake.NewSimpleClientset(job)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		c.reconcileWorkloads(ctx)
		c.WaitAsyncDeletes()
		live, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		phase, _, _ := unstructured.NestedString(live.Object, "status", "phase")
		if phase != "Failed" || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatalf("expected Failed phase, 0 POSTs, and N retained; got phase=%q posts=%d", phase, posts.Load())
		}
		gotJob, err := kube.BatchV1().Jobs("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil || gotJob.Spec.Suspend == nil || !*gotJob.Spec.Suspend {
			t.Fatalf("expected parent Job halted via spec.suspend=true, got job=%+v err=%v", gotJob, err)
		}
		if p, ok := c.getPendingNewSnapshotCommit(key); !ok || p.uid != "sm-A" || p.snapshotID != snapQ {
			t.Fatalf("expected same-UID pending commit preserved, got ok=%v p=%+v", ok, p)
		}
	})

	t.Run("gc_preserve_skips_delete_on_logical_key_mismatch", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ, snapS)
		posts := countStatePosts(srv)
		const name, key = "km-gc-pres", "default/km-gc-pres"
		cachedSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapS, "snapshotBucket": "bkt-s",
			"containerName": "trainer", "crossCluster": true,
		})
		liveSM := makeOwnedJobHibernaut(name, "sm-A", "uid-gone", map[string]any{
			"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreAttempts": int64(1),
		})
		driftedSM := liveSM.DeepCopy()
		_ = unstructured.SetNestedField(driftedSM.Object, nextKey, "spec", "logicalKey")
		_ = unstructured.SetNestedField(driftedSM.Object, snapQ, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(driftedSM.Object, "bkt-q", "status", "snapshotBucket")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), liveSM)
		var gets atomic.Int32
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			if gets.Add(1) == 1 {
				return true, liveSM.DeepCopy(), nil
			}
			return true, driftedSM.DeepCopy(), nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			missingDesiredPasses: map[string]int{key: 5},
			missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
		}
		attachHibernautLister(t, c, cachedSM)
		liveUIDKey := gcRetryKey(liveSM)
		c.recordGCFailureWithSeed(liveUIDKey, now.Add(-time.Hour), false, time.Time{})
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		dyn.ClearActions()

		c.reconcileHibernautsAndGC(ctx, map[string]bool{})
		c.WaitAsyncDeletes()
		if gets.Load() != 2 {
			t.Fatalf("expected 2 GETs, got %d", gets.Load())
		}
		if _, ok := c.missingDesiredPasses[key]; ok {
			t.Fatal("expected missingDesiredPasses cleared")
		}
		if _, ok := c.missingDesiredSince[key]; ok {
			t.Fatal("expected missingDesiredSince cleared")
		}
		c.gcRetryMu.Lock()
		_, hasBackoff := c.gcRetryBackoff[liveUIDKey]
		c.gcRetryMu.Unlock()
		if hasBackoff {
			t.Fatal("expected gcRetryBackoff cleared")
		}
		if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
			t.Fatalf("expected stateSyncRetryAt kept, got pending=%v due=%v", pending, due)
		}
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected 0 POSTs and previous snapshot P retained, posts=%d", posts.Load())
		}
		refSnap := c.orphanRefSnap.Load()
		if refSnap == nil {
			t.Fatal("expected orphanRefSnap published")
		}
		for _, want := range []string{snapS, snapN, snapP, snapQ} {
			if !refSnap.refs[want] {
				t.Fatalf("expected snapshot %s recorded in orphan refs, got %v", want, refSnap.refs)
			}
		}
		for _, wantBkt := range []string{"bkt-s", "mk-bkt", "bkt-q"} {
			if !refSnap.refBuckets[wantBkt] {
				t.Fatalf("expected bucket %s recorded in orphan refBuckets, got %v", wantBkt, refSnap.refBuckets)
			}
		}
		for _, a := range dyn.Actions() {
			if a.GetResource() == hibernautGVR && (a.GetVerb() == "update" || a.GetVerb() == "delete" || a.GetVerb() == "patch") {
				t.Fatalf("expected zero mutating actions on hibernauts, got %s", a.GetVerb())
			}
		}
	})

	t.Run("admission_uses_cr_logical_key_for_job_only_workload_key", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, podKey, crKey = "km-adm", "default/km-adm", "default/run-a"
		target := workload.Target{Namespace: "default", HibernautName: name, LogicalKey: podKey}
		for _, mode := range []string{"mark_failed", "cold_restart_delete"} {
			t.Run(mode, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapN)
				sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
				})
				_ = unstructured.SetNestedField(sm.Object, crKey, "spec", "logicalKey")
				_ = unstructured.SetNestedField(sm.Object, true, "spec", "explicitWorkloadKey")
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				if mode == "mark_failed" {
					c.markHibernautFailedFromAdmission(ctx, sm, target, "admission failure", false)
					ws, err := cli.LoadWorkloadState(ctx, crKey)
					if err != nil || ws == nil || ws.Phase != "Failed" || ws.LastSnapshotID != snapN {
						t.Fatalf("expected Failed state under %s, got ws=%+v err=%v", crKey, ws, err)
					}
				} else {
					ret := c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, target, nil, "cold restart", []string{snapN}, false, true)
					c.WaitAsyncDeletes()
					if ret == nil || ret == sm {
						t.Fatal("expected updated CR returned")
					}
					ws, err := cli.LoadWorkloadState(ctx, crKey)
					if err != nil || ws == nil || ws.LastSnapshotID != "" {
						t.Fatalf("expected cleared state under %s, got ws=%+v err=%v", crKey, ws, err)
					}
					if srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
						t.Fatal("expected cleared snapshot N deleted after CR-key sync")
					}
				}
				if ws, err := cli.LoadWorkloadState(ctx, podKey); err != nil || ws != nil {
					t.Fatalf("expected no state written under pod-derived key %s, got ws=%+v err=%v", podKey, ws, err)
				}
			})
		}

		for _, crCase := range []struct {
			name   string
			absent bool
			val    string
		}{
			{name: "absent_cr_key", absent: true},
			{name: "blank_cr_key", val: "   "},
		} {
			for _, mode := range []string{"mark_failed", "cold_restart_delete"} {
				t.Run(crCase.name+"_"+mode, func(t *testing.T) {
					const trainName, defaultKey, customKey = "train", "default/train", "default/custom"
					customTarget := workload.Target{Namespace: "default", HibernautName: trainName, LogicalKey: customKey}
					cli, srv := newSignedRetryCarryGCS(t, snapN)
					sm := makeOwnedJobHibernaut(trainName, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
					})
					if crCase.absent {
						unstructured.RemoveNestedField(sm.Object, "spec", "logicalKey")
					} else {
						_ = unstructured.SetNestedField(sm.Object, crCase.val, "spec", "logicalKey")
					}
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
					}
					if mode == "mark_failed" {
						c.markHibernautFailedFromAdmission(ctx, sm, customTarget, "admission failure", false)
						ws, err := cli.LoadWorkloadState(ctx, customKey)
						if err != nil || ws == nil || ws.Phase != "Failed" || ws.LastSnapshotID != snapN {
							t.Fatalf("expected Failed state under %s, got ws=%+v err=%v", customKey, ws, err)
						}
					} else {
						ret := c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, customTarget, nil, "cold restart", []string{snapN}, false, true)
						c.WaitAsyncDeletes()
						if ret == nil || ret == sm {
							t.Fatal("expected updated CR returned")
						}
						ws, err := cli.LoadWorkloadState(ctx, customKey)
						if err != nil || ws == nil || ws.LastSnapshotID != "" {
							t.Fatalf("expected cleared state under %s, got ws=%+v err=%v", customKey, ws, err)
						}
						if srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
							t.Fatal("expected cleared snapshot N deleted after target-key sync")
						}
					}
					if ws, err := cli.LoadWorkloadState(ctx, defaultKey); err != nil || ws != nil {
						t.Fatalf("expected no state written under %s, got ws=%+v err=%v", defaultKey, ws, err)
					}
				})
			}
		}

		for _, tc := range []struct {
			name          string
			crLogicalKey  string
			targetKey     string
			wantRefuseLog bool
		}{
			{name: "invalid_cr_key_valid_target", crLogicalKey: "other/train", targetKey: "default/train"},
			{name: "invalid_cr_key_empty_target", crLogicalKey: "other/train", targetKey: "", wantRefuseLog: true},
			{name: "blank_cr_key_invalid_target", crLogicalKey: "   ", targetKey: "other/train", wantRefuseLog: true},
		} {
			for _, mode := range []string{"mark_failed", "cold_restart_delete"} {
				t.Run(tc.name+"_"+mode, func(t *testing.T) {
					const trainName, defaultKey = "train", "default/train"
					badTarget := workload.Target{Namespace: "default", HibernautName: trainName, LogicalKey: tc.targetKey}
					cli, srv := newSignedRetryCarryGCS(t, snapN)
					posts := countStatePosts(srv)
					sm := makeOwnedJobHibernaut(trainName, "sm-A", "uid-job", map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
					})
					_ = unstructured.SetNestedField(sm.Object, tc.crLogicalKey, "spec", "logicalKey")
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					logger, logMu, logEntries := newCapturingLogger()
					c := &Controller{
						clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logger,
					}
					if mode == "mark_failed" {
						c.markHibernautFailedFromAdmission(ctx, sm, badTarget, "admission failure", false)
					} else {
						ret := c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, badTarget, nil, "cold restart", []string{snapN}, false, true)
						c.WaitAsyncDeletes()
						if ret == nil || ret == sm {
							t.Fatal("expected updated CR returned")
						}
						phase, _, _ := unstructured.NestedString(ret.Object, "status", "phase")
						gotLast, _, _ := unstructured.NestedString(ret.Object, "status", "lastSnapshotID")
						if phase != "Migrating (ColdRestart)" || gotLast != "" {
							t.Fatalf("expected updated ColdRestart CR with cleared lastSnapshotID, got phase=%q last=%q", phase, gotLast)
						}
					}
					if posts.Load() != 0 {
						t.Fatalf("expected 0 state POSTs, got %d", posts.Load())
					}
					if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
						t.Fatal("expected snapshot N retained on invalid logicalKey")
					}
					if ws, err := cli.LoadWorkloadState(ctx, defaultKey); err != nil || ws != nil {
						t.Fatalf("expected no state written under %s, got ws=%+v err=%v", defaultKey, ws, err)
					}
					logMu.Lock()
					var sawSkip, sawRefuse bool
					for _, e := range *logEntries {
						if strings.Contains(e.msg, "Skipping admission ColdRestart snapshot deletion after Hibernaut logicalKey mismatch during sync") {
							sawSkip = true
						}
						if strings.Contains(e.msg, "Refusing to sync WorkloadState for cross-namespace or invalid logicalKey") {
							sawRefuse = true
						}
					}
					gotMismatch := countMatchingLogs(*logEntries, "Skipping WorkloadState sync because logicalKey", tc.targetKey, strings.TrimSpace(tc.crLogicalKey))
					logMu.Unlock()
					if mode == "cold_restart_delete" && !sawSkip {
						t.Fatal("expected admission ColdRestart logicalKey mismatch skip log")
					}
					if tc.wantRefuseLog && !sawRefuse {
						t.Fatal("expected invalid logicalKey refusal log")
					}
					if !tc.wantRefuseLog && gotMismatch != 1 {
						t.Fatalf("expected 1 logicalKey mismatch sync log, got %d", gotMismatch)
					}
				})
			}
		}
	})

	t.Run("pending_recreate_mismatch_removes_pod_on_first_pass", func(t *testing.T) {
		for _, mode := range []string{"fail_closed", "cold_restart"} {
			for _, outcome := range []string{"same_uid_mismatch", "not_found", "uid_changed"} {
				t.Run(mode+"_"+outcome, func(t *testing.T) {
					wallNow := time.Now().UTC().Truncate(time.Second)
					name := "km-pr-" + strings.ReplaceAll(mode+"-"+outcome, "_", "-")
					key := "default/" + name
					fb := workload.FallbackFail
					wantPhase := "Failed"
					if mode == "cold_restart" {
						fb = workload.FallbackColdRestart
						wantPhase = "Migrating (ColdRestart)"
					}
					job := makeRetryCarryKueueJob(name, "uid-job", false)
					job.Annotations = map[string]string{
						workload.AnnotationCrossCluster:   "true",
						workload.AnnotationFallbackPolicy: fb,
					}
					cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
					sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
						"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
						"incompatibleAccelerators": []any{"nvidia-l4"},
						"lastTransitionTime":       wallNow.Add(-time.Hour).Format(time.RFC3339),
					})
					_ = unstructured.SetNestedField(sm.Object, fb, "spec", "fallbackPolicy")
					dmKey := key
					if outcome == "same_uid_mismatch" {
						_ = unstructured.SetNestedField(sm.Object, origKey, "spec", "logicalKey")
						dmKey = nextKey
					}
					pod := makeIncompatAccelPendingPod(job, name+"-0", snapN, wallNow.Add(-10*time.Minute))
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
					var saw *atomic.Bool
					switch outcome {
					case "not_found":
						_, saw = installPostStatusNotFound(dyn, name, "gc_refresh_get")
					case "uid_changed":
						var statusUpdated atomic.Bool
						saw = &atomic.Bool{}
						rep := sm.DeepCopy()
						rep.SetUID("sm-B")
						dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
							if a.GetSubresource() == "status" {
								statusUpdated.Store(true)
							}
							return false, nil, nil
						})
						dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
							if statusUpdated.Load() && a.(k8stesting.GetAction).GetName() == name {
								saw.Store(true)
								return true, rep.DeepCopy(), nil
							}
							return false, nil, nil
						})
					}
					kube := k8sfake.NewSimpleClientset(job, pod)
					logger, logMu, logEntries := newCapturingLogger()
					c := &Controller{
						clientset: kube, dynClient: dyn, gcsClient: cli,
						localBucket: "mk-bkt", incompatibleAccelPendingTimeout: time.Minute,
						nowFn: func() time.Time { return wallNow }, log: logger,
					}
					if mode == "fail_closed" {
						c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
					} else {
						c.recordSuppressedStateSlot(key, "sm-A", 0, "old-sig", 1)
					}
					posts := countStatePosts(srv)
					dm := desiredMigration{
						Namespace: "default", Name: name, LogicalKey: dmKey,
						WorkloadKind: workload.KindJob, WorkloadName: name,
						OwnerAPIVer: "batch/v1", OwnerUID: job.UID, FallbackPolicy: fb,
					}
					out := c.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
					if posts.Load() != 0 {
						t.Fatalf("expected 0 POSTs, got %d", posts.Load())
					}
					switch outcome {
					case "same_uid_mismatch":
						if out == nil || out.GetUID() != "sm-A" {
							t.Fatalf("expected sm-A returned on same-UID mismatch, got %v", out)
						}
						phase, _, _ := unstructured.NestedString(out.Object, "status", "phase")
						if phase != wantPhase {
							t.Fatalf("got phase=%q, want %q", phase, wantPhase)
						}
						logMu.Lock()
						gotMismatch := countMatchingLogs(*logEntries, "Skipping WorkloadState sync because logicalKey", nextKey, origKey)
						logMu.Unlock()
						if gotMismatch != 1 {
							t.Fatalf("expected 1 logicalKey mismatch sync log, got %d", gotMismatch)
						}
						if _, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
							t.Fatalf("expected stuck Pending Pod removed on first call, got err=%v", err)
						}
					case "not_found":
						if !saw.Load() || out != nil {
							t.Fatalf("expected nil return on sync NotFound (saw=%v), got out=%v", saw.Load(), out)
						}
						gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
						if err != nil || gotPod.DeletionTimestamp != nil || len(gotPod.OwnerReferences) == 0 {
							t.Fatalf("expected Pod kept intact on sync NotFound, got pod=%v err=%v", gotPod, err)
						}
					case "uid_changed":
						if !saw.Load() || out == nil || out.GetUID() != "sm-B" {
							t.Fatalf("expected sm-B return on sync UID change (saw=%v), got out=%v", saw.Load(), out)
						}
						gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
						if err != nil || gotPod.DeletionTimestamp != nil || len(gotPod.OwnerReferences) == 0 {
							t.Fatalf("expected Pod kept intact on sync UID change, got pod=%v err=%v", gotPod, err)
						}
					}
				})
			}
		}
	})
}

func TestWatchdogPromotionPreviousSnapshotRotationGuard(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	snapP := workload.FormatShardedSnapshotID("rot-0", time.Unix(1797043100, 0))
	snapN := workload.FormatShardedSnapshotID("rot-0", time.Unix(1797043200, 0))
	snapQ := workload.FormatShardedSnapshotID("rot-0", time.Unix(1797043300, 0))
	snapInProg := workload.FormatShardedSnapshotID("rot-0", time.Unix(1797043400, 0))
	prevTS := now.Add(-30 * time.Minute).Format(time.RFC3339)
	lastTS := now.Add(-10 * time.Minute).Format(time.RFC3339)

	for _, tc := range []struct {
		name        string
		lastID      string
		prevID      string
		wantPrevID  string
		wantPrevTS  string
		wantPDelete bool
	}{
		{name: "empty_last", lastID: "", prevID: snapP, wantPrevID: snapP, wantPrevTS: prevTS, wantPDelete: false},
		{name: "whitespace_last", lastID: "   ", prevID: snapP, wantPrevID: snapP, wantPrevTS: prevTS, wantPDelete: false},
		{name: "last_equals_in_progress", lastID: snapQ, prevID: snapP, wantPrevID: snapP, wantPrevTS: prevTS, wantPDelete: false},
		{name: "last_equals_in_progress_trimmed", lastID: " " + snapQ + " ", prevID: snapP, wantPrevID: snapP, wantPrevTS: prevTS, wantPDelete: false},
		{name: "distinct_last_rotates", lastID: snapN, prevID: snapP, wantPrevID: snapN, wantPrevTS: lastTS, wantPDelete: true},
		{name: "padded_prev_equals_last", lastID: snapN, prevID: " " + snapN + " ", wantPrevID: snapN, wantPrevTS: lastTS, wantPDelete: false},
		{name: "padded_prev_equals_in_progress", lastID: snapN, prevID: " " + snapQ + " ", wantPrevID: snapN, wantPrevTS: lastTS, wantPDelete: false},
		{name: "whitespace_prev", lastID: snapN, prevID: "   ", wantPrevID: snapN, wantPrevTS: lastTS, wantPDelete: false},
		{name: "padded_last_equals_prev", lastID: " " + snapP + " ", prevID: snapP, wantPrevID: snapP, wantPrevTS: lastTS, wantPDelete: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapQ)
			var deletes atomic.Int32
			srv.setFault(func(r *http.Request, _, _ string) int {
				if r.Method == http.MethodDelete {
					deletes.Add(1)
				}
				return 0
			})
			name := "rot-" + strings.ReplaceAll(tc.name, "_", "-")
			key := "default/" + name
			sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
				"phase":                     "Snapshotting",
				"lastSnapshotID":            tc.lastID,
				"snapshotBucket":            "mk-bkt",
				"lastSnapshotCreatedAt":     lastTS,
				"previousSnapshotID":        tc.prevID,
				"previousSnapshotBucket":    "mk-bkt",
				"previousSnapshotCreatedAt": prevTS,
				"inProgressSnapshotID":      snapQ,
				"inProgressSnapshotBucket":  "mk-bkt",
				"containerName":             "trainer",
				"crossCluster":              true,
				"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
				"captureDeadline":           now.Add(-45 * time.Second).Format(time.RFC3339),
			})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
			out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
			c.WaitAsyncDeletes()
			if replaced || out == nil {
				t.Fatalf("expected (non-nil, false), got replaced=%v out=%v", replaced, out)
			}
			gotLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
			gotPrev, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotID")
			gotPrevBkt, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotBucket")
			gotPrevTS, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotCreatedAt")
			if gotLast != snapQ || gotPrev != tc.wantPrevID || gotPrevBkt != "mk-bkt" || gotPrevTS != tc.wantPrevTS {
				t.Fatalf("got last=%q prev=%q bkt=%q ts=%q, want last=%q prev=%q bkt=mk-bkt ts=%q",
					gotLast, gotPrev, gotPrevBkt, gotPrevTS, snapQ, tc.wantPrevID, tc.wantPrevTS)
			}
			pPresent := srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer")
			if pPresent == tc.wantPDelete {
				t.Fatalf("got P present=%v, want deleted=%v", pPresent, tc.wantPDelete)
			}
			if !tc.wantPDelete && deletes.Load() != 0 {
				t.Fatalf("expected 0 GCS DELETEs, got %d", deletes.Load())
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatal("expected surviving snapshot N retained")
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapQ, "trainer") {
				t.Fatal("expected promoted snapshot Q retained")
			}
		})
	}

	t.Run("rollback_expired_last_with_padded_equal_prev_cold_restarts", func(t *testing.T) {
		cli, _ := newSignedRetryCarryGCS(t, snapN)
		const name, key = "rot-rb-padded-prev", "default/rot-rb-padded-prev"
		sm := makeOwnedJobHibernaut(name, "sm-A", "uid-job", map[string]any{
			"phase":                     "Snapshotting",
			"lastSnapshotID":            snapN,
			"snapshotBucket":            "mk-bkt",
			"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
			"previousSnapshotID":        " " + snapN + " ",
			"previousSnapshotBucket":    "mk-bkt",
			"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
			"inProgressSnapshotID":      snapInProg,
			"inProgressSnapshotBucket":  "mk-bkt",
			"containerName":             "trainer",
			"crossCluster":              true,
			"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
			"captureDeadline":           now.Add(-45 * time.Second).Format(time.RFC3339),
		})
		_ = unstructured.SetNestedField(sm.Object, workload.FallbackColdRestart, "spec", "fallbackPolicy")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: name, LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: name,
			FallbackPolicy: workload.FallbackColdRestart, CrossCluster: true,
		}
		out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
		c.WaitAsyncDeletes()
		if replaced || out == nil {
			t.Fatalf("expected (non-nil, false), got replaced=%v out=%v", replaced, out)
		}
		phase, _, _ := unstructured.NestedString(out.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
		gotPrev, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotID")
		if phase != "Migrating (ColdRestart)" || gotLast != "" || gotPrev != "" {
			t.Fatalf("expected Migrating (ColdRestart) with empty snapshot IDs, got phase=%q last=%q prev=%q", phase, gotLast, gotPrev)
		}
		if gcDel, _, _ := unstructured.NestedInt64(out.Object, "status", "gcDeletedSnapshots"); gcDel != 1 {
			t.Fatalf("expected gcDeletedSnapshots=1 (no duplicate count for padded alias), got %d", gcDel)
		}
	})
}

func TestDeferredPendingCommitRetryRearmAndNotFoundShortCircuits(t *testing.T) {
	ctx := t.Context()
	snapP := workload.FormatShardedSnapshotID("sc-0", time.Unix(1797044100, 0))
	snapN := workload.FormatShardedSnapshotID("sc-0", time.Unix(1797044200, 0))
	snapQ := workload.FormatShardedSnapshotID("sc-0", time.Unix(1797044300, 0))

	t.Run("rearms_only_existing_due_retry_for_active_in_progress", func(t *testing.T) {
		for _, mode := range []string{"due_retry_in_progress", "no_retry_in_progress", "clean_empty_skip"} {
			t.Run(mode, func(t *testing.T) {
				t0 := time.Now().UTC().Truncate(time.Second)
				now := t0
				name := "rearm-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				job := makeCrossClusterStockoutJob(name, types.UID("uid-"+name))
				cli, srv := newSignedRetryCarryGCS(t, snapN)
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				c.reconcileWorkloads(ctx)
				old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				attachHibernautLister(t, c, old)
				live := old.DeepCopy()
				_ = unstructured.SetNestedField(live.Object, "", "status", "lastSnapshotID")
				if mode != "clean_empty_skip" {
					_ = unstructured.SetNestedField(live.Object, snapN, "status", "inProgressSnapshotID")
					_ = unstructured.SetNestedField(live.Object, "Snapshotting", "status", "phase")
					c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapN)
				}
				if err := dyn.Tracker().Update(hibernautGVR, live, "default"); err != nil {
					t.Fatal(err)
				}
				if mode == "no_retry_in_progress" {
					c.lastStateHeartbeat[key] = time.Time{}
				} else {
					c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
				}
				posts := countStatePosts(srv)
				if mode == "due_retry_in_progress" {
					for _, step := range []struct {
						offset   time.Duration
						wantGets int
					}{
						{0, 1},
						{2 * time.Second, 0},
						{4 * time.Second, 0},
						{6 * time.Second, 1},
					} {
						now = t0.Add(step.offset)
						dyn.ClearActions()
						c.reconcileWorkloads(ctx)
						pending, due := c.workloadStateSyncRetryState(key, now)
						if gets := countHibernautGets(dyn); gets != step.wantGets || posts.Load() != 0 || !pending || due {
							t.Fatalf("t=+%s: got gets=%d posts=%d pending=%v due=%v, want gets=%d posts=0 pending=true due=false",
								step.offset, gets, posts.Load(), pending, due, step.wantGets)
						}
					}
					return
				}
				dyn.ClearActions()
				c.reconcileWorkloads(ctx)
				if gets := countHibernautGets(dyn); gets != 1 || posts.Load() != 0 {
					t.Fatalf("expected 1 GET and 0 POSTs, got gets=%d posts=%d", gets, posts.Load())
				}
				if pending, due := c.workloadStateSyncRetryState(key, now); pending || due {
					t.Fatalf("expected no retry armed, got pending=%v due=%v", pending, due)
				}
			})
		}
	})

	t.Run("active_holder_gc_auth_not_found_clears_pending_commit", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		const name, key = "ah-nf", "default/ah-nf"
		job := makeCrossClusterStockoutJob(name, "uid-ah")
		pod := makeOwnedSourcePodOnNode(job, name+"-0", "node-1", corev1.PodRunning, now.Add(-10*time.Minute))
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, map[string]any{
			"phase": "Running", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
			"currentNode": "node-1", "targetNode": "node-1",
			"activePod": pod.Name, "activePodUID": string(pod.UID),
			"containerName": "trainer", "crossCluster": true,
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job, pod), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		anns := old.GetAnnotations()
		delete(anns, annAuthorizedGC)
		old.SetAnnotations(anns)
		attachHibernautLister(t, c, old)
		if err := dyn.Tracker().Delete(hibernautGVR, "default", name); err != nil {
			t.Fatal(err)
		}
		dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
		out, replaced := c.syncScheduledTargetNodeChecked(ctx, old.DeepCopy(), dm)
		if !replaced || out == nil || out.GetUID() != "sm-A" {
			t.Fatalf("expected (sm-A, true) on active holder GC auth NotFound, got replaced=%v out=%v", replaced, out)
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-A", snapQ)
		c.lastStateHeartbeat[key] = time.Time{}
		posts := countStatePosts(srv)
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if p, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatalf("expected pending commit cleared on active holder GC auth NotFound, got %+v", p)
		}
		if gets := countHibernautGets(dyn); gets != 1 || posts.Load() != 0 {
			t.Fatalf("expected pass to stop after 1 GET with 0 POSTs, got gets=%d posts=%d", gets, posts.Load())
		}
	})

	t.Run("expiry_promotion_baseline_not_found_short_circuits_callers", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		for _, caller := range []string{"gc", "pending_recreate", "snapshot_storage"} {
			t.Run(caller, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				posts := countStatePosts(srv)
				name := "exp-base-" + strings.ReplaceAll(caller, "_", "-")
				key := "default/" + name
				job := makeRetryCarryKueueJob(name, "uid-job", false)
				status := map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt":     now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":        snapP,
					"previousSnapshotBucket":    "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"containerName":             "trainer",
					"restoreAttempts":           int64(2),
					"crossCluster":              true,
					"lastTransitionTime":        now.Add(-time.Minute).Format(time.RFC3339),
				}
				var kubeObjs []runtime.Object
				var pod *corev1.Pod
				if caller == "pending_recreate" {
					pod = makeOwnedSourcePodOnNode(job, name+"-0", "node-b", corev1.PodPending, now.Add(-3*time.Hour))
					kubeObjs = []runtime.Object{job, pod}
				} else if caller == "snapshot_storage" {
					pod = makeOwnedSourcePodOnNode(job, name+"-0", "node-a", corev1.PodPending, now.Add(-3*time.Hour))
					status["activePod"] = pod.Name
					kubeObjs = []runtime.Object{job, pod}
				}
				sm := makeOwnedJobHibernaut(name, "sm-A", job.UID, status)
				sm.SetAnnotations(map[string]string{
					workload.AnnotationHydratedRestoreSnapshot: snapN,
					workload.AnnotationHydratedRestoreAttempts: "2",
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var promoted, saw atomic.Bool
				var statusUpdates, metaUpdates atomic.Int32
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						statusUpdates.Add(1)
						promoted.Store(true)
						return false, nil, nil
					}
					if promoted.Load() && metaUpdates.Add(1) == 2 {
						saw.Store(true)
						return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
					}
					return false, nil, nil
				})
				kube := k8sfake.NewSimpleClientset(kubeObjs...)
				c := &Controller{
					clientset: kube, dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
					missingDesiredPasses: map[string]int{key: 5},
					missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
				}
				dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
				dyn.ClearActions()
				switch caller {
				case "gc":
					c.reconcileHibernautsAndGC(ctx, map[string]bool{})
					c.WaitAsyncDeletes()
					if _, ok := c.missingDesiredPasses[key]; ok {
						t.Fatal("expected missingDesiredPasses cleared")
					}
					if _, ok := c.missingDesiredSince[key]; ok {
						t.Fatal("expected missingDesiredSince cleared")
					}
					refSnap := c.orphanRefSnap.Load()
					if refSnap == nil || !refSnap.refs[snapN] || !refSnap.refs[snapP] {
						t.Fatalf("expected N and P recorded in orphan refs, got %+v", refSnap)
					}
					for _, a := range dyn.Actions() {
						if a.GetResource() == hibernautGVR && a.GetVerb() == "delete" {
							t.Fatal("expected no Hibernaut delete after expiry baseline NotFound")
						}
					}
				case "pending_recreate":
					out, replaced := c.syncScheduledTargetNodeChecked(ctx, sm, dm)
					c.WaitAsyncDeletes()
					if !replaced || out == nil || out.GetUID() != "sm-A" {
						t.Fatalf("expected (sm-A, true), got replaced=%v out=%v", replaced, out)
					}
				case "snapshot_storage":
					out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
					c.WaitAsyncDeletes()
					if !replaced || out == nil || out.GetUID() != "sm-A" {
						t.Fatalf("expected (sm-A, true), got replaced=%v out=%v", replaced, out)
					}
					gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
					if err != nil || len(gotPod.OwnerReferences) == 0 {
						t.Fatalf("expected lingering Pod untouched after short-circuit, got pod=%v err=%v", gotPod, err)
					}
				}
				if !saw.Load() || statusUpdates.Load() != 1 || metaUpdates.Load() != 2 {
					t.Fatalf("expected short-circuit right after baseline NotFound (saw=%v statusUpdates=%d metaUpdates=%d)",
						saw.Load(), statusUpdates.Load(), metaUpdates.Load())
				}
				if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatalf("expected 0 POSTs and N preserved, posts=%d", posts.Load())
				}
			})
		}
	})
}
