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
	"errors"
	"fmt"
	"testing"
	"time"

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
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newTestNSIndexer(objs ...runtime.Object) cache.Indexer {
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, o := range objs {
		if o != nil {
			_ = idx.Add(o)
		}
	}
	return idx
}

func makeTestLWSObj(name, uid string, replicas, size int64) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"metadata": map[string]any{
			"name": name, "namespace": "default", "uid": uid,
			"labels":      map[string]any{labelEnabled: "true", workload.LabelKueueQueueName: "team-q"},
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"replicas": replicas,
			"leaderWorkerTemplate": map[string]any{
				"size": size,
				"workerTemplate": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
					"spec": map[string]any{"containers": []any{map[string]any{
						"name": "trainer", "image": "example.invalid/train:1",
						"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
					}}},
				},
			},
		},
	}}
}

func TestLWSCacheCardinalityFailClosedAndRecordPodGroup(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797010000, 0).UTC()
	alwaysTrue := func() bool { return true }
	alwaysFalse := func() bool { return false }

	cases := []struct {
		name         string
		liveLWS      *unstructured.Unstructured
		cachedLWS    *unstructured.Unstructured
		lwsSynced    bool
		group0PG     string
		wantEvicted  bool
		wantMultiGrp bool
	}{
		{
			name:         "unsynced_2rep_no_pg",
			liveLWS:      makeTestLWSObj("lws", "uid-lws", 2, 2),
			lwsSynced:    false,
			wantMultiGrp: true,
		},
		{
			name:         "unsynced_2rep_with_group0_pg",
			liveLWS:      makeTestLWSObj("lws", "uid-lws", 2, 2),
			lwsSynced:    false,
			group0PG:     "pg-g0",
			wantMultiGrp: true,
		},
		{
			name:         "synced_wrong_uid_1rep",
			liveLWS:      makeTestLWSObj("lws", "uid-lws", 2, 2),
			cachedLWS:    makeTestLWSObj("lws", "uid-stale", 1, 2),
			lwsSynced:    true,
			wantMultiGrp: true,
		},
		{
			name:         "synced_replicas_0",
			liveLWS:      makeTestLWSObj("lws", "uid-lws", 0, 2),
			cachedLWS:    makeTestLWSObj("lws", "uid-lws", 0, 2),
			lwsSynced:    true,
			wantMultiGrp: true,
		},
		{
			name:         "synced_replicas_1_positive",
			liveLWS:      makeTestLWSObj("lws", "uid-lws", 1, 2),
			cachedLWS:    makeTestLWSObj("lws", "uid-lws", 1, 2),
			lwsSynced:    true,
			wantEvicted:  true,
			wantMultiGrp: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wlG1 := makeAdmittedKueueWorkload("wl-g1", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws", "uid-lws", "pg-g1")
			survivor := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: "lws-0-1", Namespace: "default", UID: "u-0-1",
				Labels: map[string]string{
					workload.LabelLWSName:       "lws",
					workload.LabelLWSGroupIndex: "0",
				},
				Annotations: map[string]string{gang.AnnGangDirective: `{"gen":2,"phase":"Escalating","capture":true}`},
			}}
			if tc.group0PG != "" {
				survivor.Labels[workload.LabelKueuePodGroupName] = tc.group0PG
			}
			kube := k8sfake.NewSimpleClientset(survivor)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), tc.liveLWS, wlG1)
			c := newTestGangController(t, kube, dyn, nil, true)
			c.nowFn = func() time.Time { return now }
			c.informersMu.Lock()
			c.podLister = corelisters.NewPodLister(newTestNSIndexer(survivor))
			c.podInformerSynced = alwaysTrue
			c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(wlG1), kueueWorkloadV1Beta2GVR.GroupResource())
			c.kueueWorkloadInformerSynced = alwaysTrue
			if tc.cachedLWS != nil {
				c.lwsLister = cache.NewGenericLister(newTestNSIndexer(tc.cachedLWS), lwsGVR.GroupResource())
			} else {
				c.lwsLister = cache.NewGenericLister(newTestNSIndexer(), lwsGVR.GroupResource())
			}
			if tc.lwsSynced {
				c.lwsInformerSynced = alwaysTrue
			} else {
				c.lwsInformerSynced = alwaysFalse
			}
			c.informersMu.Unlock()
			c.informersSynced.Store(true)

			g0 := 0
			gid := gang.LWSGroupGangID("uid-lws", 0)
			spec := &gang.Spec{
				ID: gid, RootUID: "uid-lws", GroupIndex: &g0,
				Namespace: "default", RootKind: workload.KindLWS, RootName: "lws",
				WKey: "default/leaderworkerset/lws/g0", Size: 2,
			}
			if got := c.isMultiGroupLWSSpec(spec); got != tc.wantMultiGrp {
				t.Fatalf("isMultiGroupLWSSpec=%v, want %v", got, tc.wantMultiGrp)
			}
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
			rec.Gen = 2
			rec.Phase = gang.PhaseEscalating
			rec.CutMode = gang.ModeFullGang
			rec.ClaimClusterID = "cluster-a"
			rec.ClaimRootUID = "uid-lws"
			rec.ClaimGen = 2
			rec.ClaimEpoch = 1
			rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "lws-0", PodUID: "u-0-0", Victim: true, State: gang.MemberCommitted, SnapshotID: "s0", SnapshotGen: 2}
			rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "lws-0-1", PodUID: "u-0-1", Victim: true, State: gang.MemberPlugged}
			if _, _, err := c.mutateGangRecord(ctx, gid, func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
				t.Fatal(err)
			}

			c.driveGangEscalation(ctx, rec, spec, gang.RootState{Exists: true})

			gotWL, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g1", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if gotEv := hasWorkloadEvictedCondition(gotWL); gotEv != tc.wantEvicted {
				t.Fatalf("workload evicted=%v, want %v", gotEv, tc.wantEvicted)
			}
			if !tc.wantEvicted {
				if rq, found, _ := unstructured.NestedString(gotWL.Object, "status", "requeueState", "requeueAt"); found && rq != "" {
					t.Fatalf("expected no requeueAt hold on sibling, got %q", rq)
				}
				if _, pErr := kube.CoreV1().Pods("default").Get(ctx, "lws-0-1", metav1.GetOptions{}); pErr != nil {
					t.Fatalf("expected survivor not deleted on deferred escalation, err=%v", pErr)
				}
				gotRec, _ := c.getGangRecord(ctx, gid)
				if gotRec.ClaimReleasePending || gotRec.ClaimFenced || gotRec.EvictedGen != 0 {
					t.Fatalf("expected no claim release or EvictedGen update, got %+v", gotRec)
				}
			}
		})
	}

	t.Run("bare_client_uid_checked_live_get_and_hibernaut_uid", func(t *testing.T) {
		lws1 := makeTestLWSObj("lws1", "uid-1", 1, 2)
		lws2 := makeTestLWSObj("lws2", "uid-2", 2, 2)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), lws1, lws2)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		g0 := 0
		if c.isMultiGroupLWSSpec(&gang.Spec{Namespace: "default", RootKind: workload.KindLWS, RootName: "lws1", RootUID: "uid-1", GroupIndex: &g0}) {
			t.Fatal("expected bare-client replicas=1 matching UID to be single-group")
		}
		if !c.isMultiGroupLWSSpec(&gang.Spec{Namespace: "default", RootKind: workload.KindLWS, RootName: "lws1", RootUID: "uid-wrong", GroupIndex: &g0}) {
			t.Fatal("expected bare-client wrong UID to fail closed as multi-group")
		}
		if !c.isMultiGroupLWSSpec(&gang.Spec{Namespace: "default", RootKind: workload.KindLWS, RootName: "lws2", RootUID: "uid-2", GroupIndex: &g0}) {
			t.Fatal("expected bare-client replicas=2 to be multi-group")
		}
		if !c.isMultiGroupLWSForHibernaut(ctx, "default", "lws1", "uid-wrong", map[string]string{workload.LabelLWSGroupIndex: "0"}) {
			t.Fatal("expected isMultiGroupLWSForHibernaut to pass UID and fail closed on mismatch")
		}
		if c.isMultiGroupLWSForHibernaut(ctx, "default", "lws1", "uid-1", map[string]string{workload.LabelLWSGroupIndex: "0"}) {
			t.Fatal("expected isMultiGroupLWSForHibernaut to return false on matching UID replicas=1")
		}
	})

	t.Run("isGangRootKueueEvicted_uses_rec_worker_pod_group", func(t *testing.T) {
		lws := makeTestLWSObj("lws-m", "uid-lws-m", 2, 2)
		unstructured.RemoveNestedField(lws.Object, "metadata", "labels", workload.LabelKueueQueueName)
		wl0 := makeAdmittedKueueWorkload("wl-0", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws-m", "uid-lws-m", "pg-0")
		_ = unstructured.SetNestedSlice(wl0.Object, []any{map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"}}, "status", "conditions")
		// Only worker pod lws-m-0-1 is cached (leader lws-m-0 is gone).
		workerPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "lws-m-0-1", Namespace: "default", UID: "u-w1",
			Labels: map[string]string{
				workload.LabelLWSName:           "lws-m",
				workload.LabelLWSGroupIndex:     "0",
				workload.LabelKueuePodGroupName: "pg-0",
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), lws, wl0)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(workerPod), dyn, nil, true)
		c.informersMu.Lock()
		c.podLister = corelisters.NewPodLister(newTestNSIndexer(workerPod))
		c.podInformerSynced = alwaysTrue
		c.lwsLister = cache.NewGenericLister(newTestNSIndexer(lws), lwsGVR.GroupResource())
		c.lwsInformerSynced = alwaysTrue
		c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(wl0), kueueWorkloadV1Beta2GVR.GroupResource())
		c.kueueWorkloadInformerSynced = alwaysTrue
		c.informersMu.Unlock()
		c.informersSynced.Store(true)

		g0 := 0
		spec := &gang.Spec{ID: gang.LWSGroupGangID("uid-lws-m", 0), RootUID: "uid-lws-m", GroupIndex: &g0, Namespace: "default", RootKind: workload.KindLWS, RootName: "lws-m", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
		rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "lws-m-0-1", PodUID: "u-w1"}
		if c.isGangRootKueueEvicted(ctx, spec, nil) {
			t.Fatal("without rec, missing leader pod cannot resolve group 0 pod-group-name")
		}
		if !c.isGangRootKueueEvicted(ctx, spec, rec) {
			t.Fatal("expected isGangRootKueueEvicted(spec, rec) to resolve evicted group 0 via worker pod")
		}
		if c.isKueueManagedRoot(ctx, spec, nil) {
			t.Fatal("without rec or queue label, expected isKueueManagedRoot=false on Ambiguous")
		}
		if !c.isKueueManagedRoot(ctx, spec, rec) {
			t.Fatal("expected isKueueManagedRoot(spec, rec) to resolve Match via worker pod")
		}
		rs, err := c.resolveGangRootStateForRecord(ctx, spec, rec)
		if err != nil || !rs.Exists || !rs.Evicted {
			t.Fatalf("expected resolveGangRootStateForRecord Evicted=true, got %+v err=%v", rs, err)
		}
	})
}

func TestKueueParentOwnerMatchingStockoutAndDeactivation(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797011000, 0).UTC()
	alwaysTrue := func() bool { return true }

	baseDM := desiredMigration{
		Namespace:            "default",
		Name:                 "js-w-0",
		LogicalKey:           "default/js-w-0",
		WorkloadKind:         workload.KindJobSet,
		WorkloadName:         "js",
		OwnerAPIVer:          "jobset.x-k8s.io/v1alpha2",
		OwnerUID:             "uid-js",
		KueueParentOwnerKind: workload.KindTrainJob,
		KueueParentOwnerName: "tj",
		KueueParentOwnerUID:  "uid-tj",
		Labels:               map[string]string{workload.LabelKueueQueueName: "team-q"},
	}
	wlRoot := makeAdmittedKueueWorkload("wl-tj", "trainer.kubeflow.org/v1alpha1", workload.KindTrainJob, "tj", "uid-tj", "")
	wlChild := makeAdmittedKueueWorkload("wl-js", "jobset.x-k8s.io/v1alpha2", workload.KindJobSet, "js", "uid-js", "")

	for _, tc := range []struct {
		name      string
		wls       []runtime.Object
		wantState kueueMatchState
		wantName  string
	}{
		{name: "root_owned", wls: []runtime.Object{wlRoot}, wantState: kueueMatchStateMatch, wantName: "wl-tj"},
		{name: "child_owned", wls: []runtime.Object{wlChild}, wantState: kueueMatchStateMatch, wantName: "wl-js"},
		{name: "both_owned_distinct", wls: []runtime.Object{wlRoot, wlChild}, wantState: kueueMatchStateAmbiguous},
		{name: "none", wls: nil, wantState: kueueMatchStateNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), tc.wls...)
			c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
			c.informersMu.Lock()
			c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(tc.wls...), kueueWorkloadV1Beta2GVR.GroupResource())
			c.kueueWorkloadInformerSynced = alwaysTrue
			c.informersMu.Unlock()
			c.informersSynced.Store(true)

			res := c.matchKueueWorkloads(ctx, baseDM)
			if res.state != tc.wantState {
				t.Fatalf("got state=%v, want %v", res.state, tc.wantState)
			}
			if tc.wantName != "" && (len(res.matches) != 1 || res.matches[0].GetName() != tc.wantName) {
				t.Fatalf("got matches=%v, want %q", res.matches, tc.wantName)
			}

			// Also verify the indexed kueueEvictionIndex path.
			evIdx := &kueueEvictionIndex{}
			evIdx.Reset()
			for _, o := range tc.wls {
				evIdx.Upsert(o)
			}
			c.informersMu.Lock()
			c.kueueEvictionIdx = evIdx
			c.informersMu.Unlock()
			c.kueueEvictionIdxReady.Store(true)
			idxRes := c.matchKueueWorkloads(ctx, baseDM)
			if idxRes.state != tc.wantState {
				t.Fatalf("indexed: got state=%v, want %v", idxRes.state, tc.wantState)
			}
		})
	}

	t.Run("same_workload_matched_by_both_views", func(t *testing.T) {
		wlPB := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
			"metadata": map[string]any{"name": "pb-1", "namespace": "default", "uid": "uid-pb-1"},
		}}
		dm := baseDM
		dm.Labels = map[string]string{workload.LabelKueuePrebuiltWorkload: "pb-1"}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), wlPB)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		c.informersMu.Lock()
		c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(wlPB), kueueWorkloadV1Beta2GVR.GroupResource())
		c.kueueWorkloadInformerSynced = alwaysTrue
		c.informersMu.Unlock()
		c.informersSynced.Store(true)
		if res := c.matchKueueWorkloads(ctx, dm); res.state != kueueMatchStateMatch || len(res.matches) != 1 || res.matches[0].GetUID() != "uid-pb-1" {
			t.Fatalf("expected unique Match when child and parent match same Workload UID, got %+v", res)
		}
	})

	t.Run("trainjob_desired_stockout_claim_release_and_terminal_deactivation", func(t *testing.T) {
		tj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "trainer.kubeflow.org/v1alpha1", "kind": workload.KindTrainJob,
			"metadata": map[string]any{
				"name": "tj", "namespace": "default", "uid": "uid-tj",
				"labels":      map[string]any{workload.LabelKueueQueueName: "team-q"},
				"annotations": map[string]any{gang.AnnMultiNode: "true", workload.AnnotationCrossCluster: "true", workload.AnnotationFallbackPolicy: workload.FallbackFail},
			},
			"spec": map[string]any{},
		}}
		js := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2", "kind": workload.KindJobSet,
			"metadata": map[string]any{
				"name": "js", "namespace": "default", "uid": "uid-js",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "trainer.kubeflow.org/v1alpha1", "kind": workload.KindTrainJob,
					"name": "tj", "uid": "uid-tj", "controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]any{"replicatedJobs": []any{map[string]any{
				"name": "w", "replicas": int64(1),
				"template": map[string]any{"spec": map[string]any{
					"completionMode": "Indexed", "parallelism": int64(2), "completions": int64(2),
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
						"spec": map[string]any{"containers": []any{map[string]any{
							"name": "trainer", "image": "example.invalid/train:1",
							"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
						}}},
					},
				}},
			}}},
		}}
		sm0Name := workload.ReplicaMigrationName(workload.KindJobSet, "js", "w", 0, 0)
		sm1Name := workload.ReplicaMigrationName(workload.KindJobSet, "js", "w", 0, 1)
		snap0 := workload.FormatShardedSnapshotID(sm0Name, now.Add(-5*time.Minute))
		snap1 := workload.FormatShardedSnapshotID(sm1Name, now.Add(-5*time.Minute))
		gcs, _ := newSignedRetryCarryGCS(t, snap0, snap1)

		wl := makeAdmittedKueueWorkload("wl-tj", "trainer.kubeflow.org/v1alpha1", workload.KindTrainJob, "tj", "uid-tj", "")
		_ = unstructured.SetNestedField(wl.Object, true, "spec", "active")
		sm0 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": sm0Name, "namespace": "default", "uid": "sm-0", "annotations": map[string]any{workload.AnnotationCrossCluster: "true"}},
			"spec":     map[string]any{"workloadKind": workload.KindJobSet, "workloadName": "js", "fallbackPolicy": workload.FallbackFail},
			"status":   map[string]any{"phase": "Migrating", "lastSnapshotID": snap0, "snapshotBucket": "mk-bkt", "containerName": "trainer", "crossCluster": true},
		}}
		sm1 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": sm1Name, "namespace": "default", "uid": "sm-1", "annotations": map[string]any{workload.AnnotationCrossCluster: "true"}},
			"spec":     map[string]any{"workloadKind": workload.KindJobSet, "workloadName": "js", "fallbackPolicy": workload.FallbackFail},
			"status":   map[string]any{"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt", "containerName": "trainer", "crossCluster": true},
		}}
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), tj, js, wl, sm0, sm1)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }

		desired, _, err := c.collectDesiredMigrations(ctx)
		if err != nil {
			t.Fatalf("collectDesiredMigrations: %v", err)
		}
		dm0, ok := desired["default/"+sm0Name]
		if !ok {
			t.Fatalf("missing desired %s", sm0Name)
		}
		if dm0.OwnerUID != "uid-js" || dm0.KueueParentOwnerKind != workload.KindTrainJob || dm0.KueueParentOwnerName != "tj" || dm0.KueueParentOwnerUID != "uid-tj" {
			t.Fatalf("unexpected TrainJob desired owner fields: %+v", dm0)
		}

		// Seed claimed cross-cluster gang record + manifest and verify stockout eviction + claim release
		// through the lister + live-GET re-check path.
		spec := &gang.Spec{
			ID: "uid-tj", RootUID: "uid-tj", Namespace: "default",
			RootKind: workload.KindTrainJob, RootName: "tj", WKey: "default/trainjob/tj", Size: 2,
		}
		st := gcsstore.GangState{
			SchemaVersion: gcsstore.GangStateSchemaVersion, WKey: spec.WKey, Namespace: "default",
			RootKind: workload.KindTrainJob, RootName: "tj", Gen: 3, Size: 2, VIPCIDR: gang.DefaultVIPCIDR,
			Complete: true, UpdatedAtUnix: now.Unix(),
			Members: []gcsstore.GangStateMember{
				{Index: 0, LogicalKey: dm0.LogicalKey, SnapshotID: snap0, Bucket: "mk-bkt"},
				{Index: 1, LogicalKey: desired["default/"+sm1Name].LogicalKey, SnapshotID: snap1, Bucket: "mk-bkt"},
			},
			LastClaimEpoch: 1,
		}
		digest := gcsstore.ComputeGangStateSelectionDigest(st)
		st.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: "uid-tj", Epoch: 1, Gen: 3,
			State: gcsstore.GangClaimStateClaimed, SelectionDigest: digest,
			ClaimExpiresUnix: now.Add(30 * time.Minute).Unix(),
		}
		if err := gcs.SaveGangStateCAS(ctx, st, "0"); err != nil {
			t.Fatal(err)
		}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
		rec.Gen = 3
		rec.Phase = gang.PhaseSuspended
		rec.ManifestWritten = true
		rec.ManifestGen = 3
		rec.ClaimClusterID = "cluster-a"
		rec.ClaimRootUID = "uid-tj"
		rec.ClaimEpoch = 1
		rec.ClaimGen = 3
		rec.ClaimSelectionDigest = digest
		rec.ClaimExpiresUnix = now.Add(30 * time.Minute).Unix()
		rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", HibernautName: sm0Name, LogicalKey: dm0.LogicalKey, Victim: true, State: gang.MemberCommitted, SnapshotID: snap0, SnapshotGen: 3, SnapshotBucket: "mk-bkt"}
		rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", HibernautName: sm1Name, LogicalKey: desired["default/"+sm1Name].LogicalKey, Victim: true, State: gang.MemberCommitted, SnapshotID: snap1, SnapshotGen: 3, SnapshotBucket: "mk-bkt"}
		if _, _, err := c.mutateGangRecord(ctx, "uid-tj", func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
			t.Fatal(err)
		}
		// Pre-sync sibling sm1 so gangStockoutDirtySiblingReason sees it clean.
		_ = c.syncWorkloadStateToGCS(ctx, sm1, desired["default/"+sm1Name].LogicalKey)
		c.lastStateSlotSig = map[string]string{"default/" + sm1Name: workloadStateSlotSignature(sm1, now)}

		c.informersMu.Lock()
		c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(wl), kueueWorkloadV1Beta2GVR.GroupResource())
		c.kueueWorkloadInformerSynced = alwaysTrue
		c.informersMu.Unlock()
		c.informersSynced.Store(true)

		pendingPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "js-w-0-0", Namespace: "default", UID: "p0",
				Annotations: map[string]string{gang.AnnGangID: "uid-tj"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		c.evictWorkloadOnStockout(ctx, sm0, dm0, pendingPod, 10*time.Minute)

		gotWL, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-tj", metav1.GetOptions{})
		if !hasWorkloadEvictedCondition(gotWL) {
			t.Fatalf("expected root-owned TrainJob Kueue Workload evicted, got %+v", gotWL.Object["status"])
		}
		gotSt, _, found, err := gcs.LoadGangState(ctx, spec.WKey)
		if err != nil || !found || gotSt.Claim != nil {
			t.Fatalf("expected gang claim released on stockout eviction, got st=%+v err=%v", gotSt, err)
		}

		// Terminal deactivation sets spec.active=false on root-owned TrainJob Workload.
		failedSM := sm0.DeepCopy()
		_ = unstructured.SetNestedField(failedSM.Object, "Failed", "status", "phase")
		c.haltParentWorkloadOnTerminalFailure(ctx, failedSM, dm0, desired)
		gotWL, _ = dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-tj", metav1.GetOptions{})
		if active, found, _ := unstructured.NestedBool(gotWL.Object, "spec", "active"); !found || active {
			t.Fatalf("expected TrainJob Kueue Workload deactivated (spec.active=false), got found=%v active=%v", found, active)
		}

		// Admission-time buildDesiredMigrationFromPodWithDeploy also populates KueueParentOwner*.
		podDM, err := c.buildDesiredMigrationFromPodWithDeploy(ctx, workload.Target{
			Namespace: "default", HibernautName: sm0Name, WorkloadKind: workload.KindJobSet, WorkloadName: "js", ReplicaKey: "w-0",
		}, pendingPod, nil)
		if err != nil || podDM.KueueParentOwnerKind != workload.KindTrainJob || podDM.KueueParentOwnerUID != "uid-tj" {
			t.Fatalf("expected admission dm to carry TrainJob parent owner, got %+v err=%v", podDM, err)
		}
	})

	t.Run("single_group_lws_leader_sets_parent_owner", func(t *testing.T) {
		lws := makeTestLWSObj("lws1", "uid-lws1", 1, 2)
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "lws1", Namespace: "default", UID: "uid-sts1",
				Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws1"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "lws1", UID: "uid-lws1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws1", workload.LabelLWSWorkerIndex: "0"}},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name: "trainer", Image: "example.invalid/train:1",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}}},
				},
			},
		}
		wl := makeAdmittedKueueWorkload("wl-lws1", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws1", "uid-lws1", "")
		kube := k8sfake.NewSimpleClientset(sts)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), lws, wl)
		c := newTestGangController(t, kube, dyn, nil, true)
		desired, _, err := c.collectDesiredMigrations(ctx)
		if err != nil || len(desired) != 1 {
			t.Fatalf("collectDesiredMigrations: len=%d err=%v", len(desired), err)
		}
		smName := workload.FixedPodMigrationName(workload.KindStatefulSet, "lws1-0")
		dm := desired["default/"+smName]
		if dm.OwnerUID != "uid-sts1" || dm.MultiGroupLWS || !dm.MultiNodeLWS ||
			dm.KueueParentOwnerKind != workload.KindLWS || dm.KueueParentOwnerUID != "uid-lws1" {
			t.Fatalf("unexpected single-group LWS leader dm: %+v", dm)
		}
		if res := c.matchKueueWorkloads(ctx, dm); res.state != kueueMatchStateMatch || res.matches[0].GetName() != "wl-lws1" {
			t.Fatalf("expected single-group LWS leader to match root-owned Workload, got %+v", res)
		}
	})
}

func TestIsKueueManagedRootLeaderAndStandbyStates(t *testing.T) {
	ctx := context.Background()
	alwaysTrue := func() bool { return true }
	wlA := makeAdmittedKueueWorkload("wl-a", "batch/v1", workload.KindJob, "j", "uid-j", "")
	wlB := makeAdmittedKueueWorkload("wl-b", "batch/v1", workload.KindJob, "j", "uid-j", "")

	for _, state := range []string{"match", "ambiguous", "unavailable", "none"} {
		for _, hasLabel := range []bool{true, false} {
			for _, standby := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s_label=%v_standby=%v", state, hasLabel, standby), func(t *testing.T) {
					var wls []runtime.Object
					switch state {
					case "match":
						wls = []runtime.Object{wlA}
					case "ambiguous":
						wls = []runtime.Object{wlA, wlB}
					}
					dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), wls...)
					c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
					c.leaderElectionEnabled.Store(true)
					c.isLeader.Store(!standby)
					c.informersMu.Lock()
					if state == "unavailable" {
						c.optionalCRDStates = map[schema.GroupVersionResource]optionalCRDState{
							kueueWorkloadV1Beta2GVR: optionalCRDStateUnsynced,
							kueueWorkloadV1Beta1GVR: optionalCRDStateAbsent,
						}
					} else {
						c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(wls...), kueueWorkloadV1Beta2GVR.GroupResource())
						c.kueueWorkloadInformerSynced = alwaysTrue
					}
					c.informersMu.Unlock()
					c.informersSynced.Store(true)

					var lbls map[string]string
					if hasLabel {
						lbls = map[string]string{workload.LabelKueueQueueName: "team-q"}
					}
					spec := &gang.Spec{ID: "uid-j", RootUID: "uid-j", Namespace: "default", RootKind: workload.KindJob, RootName: "j", RootLabels: lbls, Size: 2}
					got := c.isKueueManagedRoot(ctx, spec, nil)
					var want bool
					if standby {
						want = hasLabel
					} else {
						switch state {
						case "match":
							want = true
						case "ambiguous", "unavailable":
							want = hasLabel
						case "none":
							want = false
						}
					}
					if got != want {
						t.Fatalf("isKueueManagedRoot=%v, want %v", got, want)
					}
				})
			}
		}
	}
}

func TestHaltParentWorkloadLWSRayAndKueueDefer(t *testing.T) {
	ctx := context.Background()
	alwaysTrue := func() bool { return true }
	mkFailedSM := func(name string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"status":   map[string]any{"phase": "Failed", "message": "gang aborted"},
		}}
	}

	t.Run("multinode_lws_deactivates_kueue_and_ordinary_sts_isolates", func(t *testing.T) {
		wlLWS := makeAdmittedKueueWorkload("wl-lws", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws", "uid-lws", "")
		_ = unstructured.SetNestedField(wlLWS.Object, true, "spec", "active")
		wlSTS := makeAdmittedKueueWorkload("wl-sts", "apps/v1", workload.KindStatefulSet, "sts", "uid-sts", "")
		_ = unstructured.SetNestedField(wlSTS.Object, true, "spec", "active")
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), wlLWS, wlSTS)
		c := newTestGangController(t, kube, dyn, nil, true)

		lwsDM := desiredMigration{
			Namespace: "default", Name: "lws-0", WorkloadKind: workload.KindStatefulSet, WorkloadName: "lws",
			OwnerAPIVer: "apps/v1", OwnerUID: "uid-lsts", MultiNodeLWS: true,
			KueueParentOwnerKind: workload.KindLWS, KueueParentOwnerName: "lws", KueueParentOwnerUID: "uid-lws",
		}
		c.haltParentWorkloadOnTerminalFailure(ctx, mkFailedSM("lws-0"), lwsDM, nil)
		gotLWS, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-lws", metav1.GetOptions{})
		if active, _, _ := unstructured.NestedBool(gotLWS.Object, "spec", "active"); active {
			t.Fatal("expected multi-node LWS Kueue Workload deactivated")
		}
		if !hasEventReasonInNS(t, kube, "default", events.ReasonFallbackFailHalted) {
			t.Fatal("expected FallbackFailHalted event for multi-node LWS")
		}

		stsDM := desiredMigration{
			Namespace: "default", Name: "sts-0", WorkloadKind: workload.KindStatefulSet, WorkloadName: "sts",
			OwnerAPIVer: "apps/v1", OwnerUID: "uid-sts",
		}
		c.haltParentWorkloadOnTerminalFailure(ctx, mkFailedSM("sts-0"), stsDM, nil)
		gotSTS, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-sts", metav1.GetOptions{})
		if active, _, _ := unstructured.NestedBool(gotSTS.Object, "spec", "active"); !active {
			t.Fatal("expected ordinary StatefulSet to remain isolated without deactivating Kueue Workload")
		}
	})

	for _, tc := range []struct {
		name string
		dm   desiredMigration
	}{
		{name: "standalone_raycluster", dm: desiredMigration{Namespace: "default", Name: "rc-0", WorkloadKind: workload.KindRayCluster, WorkloadName: "rc", OwnerAPIVer: "ray.io/v1", OwnerUID: "uid-rc"}},
		{name: "standalone_rayjob", dm: desiredMigration{Namespace: "default", Name: "rj-0", WorkloadKind: workload.KindRayJob, WorkloadName: "rj", OwnerAPIVer: "ray.io/v1", OwnerUID: "uid-rj"}},
		{name: "standalone_lws", dm: desiredMigration{Namespace: "default", Name: "lws-0", WorkloadKind: workload.KindStatefulSet, WorkloadName: "lws", OwnerAPIVer: "apps/v1", OwnerUID: "uid-lsts", MultiNodeLWS: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := k8sfake.NewSimpleClientset()
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
			c := newTestGangController(t, kube, dyn, nil, true)
			c.haltParentWorkloadOnTerminalFailure(ctx, mkFailedSM(tc.dm.Name), tc.dm, nil)
			if !hasEventReasonInNS(t, kube, "default", events.ReasonFallbackFailHalted) {
				t.Fatalf("%s: expected FallbackFailHalted event for read-only-RBAC standalone workload", tc.name)
			}
		})
	}

	for _, tc := range []struct {
		name        string
		mode        string
		hasKueueLbl bool
		wantSuspend bool
	}{
		{name: "ambiguous_defers", mode: "ambiguous", hasKueueLbl: false, wantSuspend: false},
		{name: "unavailable_with_meta_defers", mode: "unavailable", hasKueueLbl: true, wantSuspend: false},
		{name: "unavailable_no_meta_suspends", mode: "unavailable", hasKueueLbl: false, wantSuspend: true},
		{name: "live_get_500_defers", mode: "get500", hasKueueLbl: true, wantSuspend: false},
		{name: "live_get_404_suspends", mode: "get404", hasKueueLbl: true, wantSuspend: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "j", Namespace: "default", UID: "uid-j"},
				Spec:       batchv1.JobSpec{Suspend: ptr.To(false)},
			}
			wlA := makeAdmittedKueueWorkload("wl-a", "batch/v1", workload.KindJob, "j", "uid-j", "")
			wlB := makeAdmittedKueueWorkload("wl-b", "batch/v1", workload.KindJob, "j", "uid-j", "")
			var cachedWLs, liveWLs []runtime.Object
			switch tc.mode {
			case "ambiguous":
				cachedWLs = []runtime.Object{wlA, wlB}
				liveWLs = cachedWLs
			case "get500":
				cachedWLs = []runtime.Object{wlA}
				liveWLs = cachedWLs
			case "get404":
				cachedWLs = []runtime.Object{wlA}
			}
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), liveWLs...)
			if tc.mode == "get500" {
				dyn.PrependReactor("get", "workloads", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewInternalError(errors.New("boom"))
				})
			}
			c := newTestGangController(t, kube, dyn, nil, true)
			c.informersMu.Lock()
			if tc.mode == "unavailable" {
				c.optionalCRDStates = map[schema.GroupVersionResource]optionalCRDState{
					kueueWorkloadV1Beta2GVR: optionalCRDStateUnsynced,
					kueueWorkloadV1Beta1GVR: optionalCRDStateAbsent,
				}
			} else {
				c.kueueWorkloadLister = cache.NewGenericLister(newTestNSIndexer(cachedWLs...), kueueWorkloadV1Beta2GVR.GroupResource())
				c.kueueWorkloadInformerSynced = alwaysTrue
			}
			c.informersMu.Unlock()
			c.informersSynced.Store(true)

			dm := desiredMigration{
				Namespace: "default", Name: "j", WorkloadKind: workload.KindJob, WorkloadName: "j",
				OwnerAPIVer: "batch/v1", OwnerUID: "uid-j",
			}
			if tc.hasKueueLbl {
				dm.Labels = map[string]string{workload.LabelKueueQueueName: "team-q"}
			}
			c.haltParentWorkloadOnTerminalFailure(ctx, mkFailedSM("j"), dm, nil)
			gotJob, err := kube.BatchV1().Jobs("default").Get(ctx, "j", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			gotSusp := gotJob.Spec.Suspend != nil && *gotJob.Spec.Suspend
			if gotSusp != tc.wantSuspend {
				t.Fatalf("job suspend=%v, want %v", gotSusp, tc.wantSuspend)
			}
		})
	}
}

func TestDriveGangEscalationRequiresMatchingGenCaptureDirective(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797012000, 0).UTC()
	for _, tc := range []struct {
		name        string
		directive   string
		wantDeleted bool
	}{
		{name: "stale_gen", directive: `{"gen":1,"phase":"Cutting","capture":true}`, wantDeleted: false},
		{name: "missing_gen", directive: `{"phase":"Cutting","capture":true}`, wantDeleted: false},
		{name: "capture_false", directive: `{"gen":2,"phase":"Cutting","capture":false}`, wantDeleted: false},
		{name: "malformed_json", directive: `{"gen":2,"capture":true`, wantDeleted: false},
		{name: "matching_gen_capture_true", directive: `{"gen":2,"phase":"Cutting","capture":true}`, wantDeleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Name: "fg-1", Namespace: "default", UID: types.UID("u-1"),
				Annotations: map[string]string{gang.AnnGangDirective: tc.directive},
			}}
			kube := k8sfake.NewSimpleClientset(pod)
			c := newTestGangController(t, kube, nil, nil, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{ID: "fg-uid", RootUID: "fg-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "fg", Size: 2}
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
			rec.Gen = 2
			rec.Phase = gang.PhaseEscalating
			rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "fg-0", PodUID: "u-0", State: gang.MemberCommitted}
			rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "fg-1", PodUID: "u-1", State: gang.MemberPlugged}
			c.driveGangEscalation(ctx, rec, spec, gang.RootState{Exists: true})
			_, err := kube.CoreV1().Pods("default").Get(ctx, "fg-1", metav1.GetOptions{})
			deleted := apierrors.IsNotFound(err)
			if deleted != tc.wantDeleted {
				t.Fatalf("deleted=%v (err=%v), want %v", deleted, err, tc.wantDeleted)
			}
		})
	}
}
