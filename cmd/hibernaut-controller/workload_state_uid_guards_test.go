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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func attachHibernautLister(t *testing.T, c *Controller, objs ...*unstructured.Unstructured) cache.Indexer {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, obj := range objs {
		if err := idx.Add(obj.DeepCopy()); err != nil {
			t.Fatal(err)
		}
	}
	c.hibernautLister = cache.NewGenericLister(idx, hibernautGVR.GroupResource())
	c.hibernautInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)
	return idx
}

func makeEvictedKueueWorkload(name string) *unstructured.Unstructured {
	wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
	_ = unstructured.SetNestedSlice(wl.Object, []any{
		map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"},
	}, "status", "conditions")
	return wl
}

func countStatePosts(srv *fakeCtrlGCSServer) *atomic.Int32 {
	var posts atomic.Int32
	srv.setFault(func(r *http.Request, _, obj string) int {
		if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
			posts.Add(1)
		}
		return 0
	})
	return &posts
}

func TestZeroSlotFilteredChargeProtection(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 25, 4, 0, 0, 0, time.UTC)
	snap1 := workload.FormatShardedSnapshotID("zf-0", time.Unix(1797020100, 0))
	snap2 := workload.FormatShardedSnapshotID("zf-0", time.Unix(1797020200, 0))

	seedPeerB := func(t *testing.T, cli *gcsstore.Client, key, name string, epoch uint64, updatedAt time.Time) {
		t.Helper()
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: updatedAt,
			Ext:       &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion, ResetEpoch: epoch},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	assertPeerB := func(t *testing.T, cli *gcsstore.Client, key string, wantEpoch uint64) {
		t.Helper()
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil || ws.HibernautUID != "B" ||
			ws.Phase != "Resumed" || ws.Ext.ResetEpoch != wantEpoch || len(ws.Ext.Slots) != 0 {
			t.Fatalf("expected B/Resumed epoch=%d empty slots, got ws=%+v err=%v", wantEpoch, ws, err)
		}
	}
	makeSM := func(name, phase string, ltt time.Time, hydratedEpoch string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: hydratedEpoch},
				"finalizers":  []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "uid-" + name, "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name},
			"status": map[string]any{
				"phase": phase, "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "kueueEvicted": false,
				"restoreAttempts": int64(0), "restoreInterruptions": int64(1),
				"lastTransitionTime": ltt.UTC().Format(time.RFC3339),
			},
		}}
	}

	t.Run("stale_cached_zero_with_carry_then_live_retry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "zf-stale-zero", "default/zf-stale-zero"
		seedPeerB(t, cli, key, name, 3, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		sm := makeSM(name, "Migrating", now.Add(-50*time.Second), "2")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedKueueWorkload(name))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)

		var orderMu sync.Mutex
		var order []string
		var posts atomic.Int32
		srv.setFault(func(r *http.Request, _, obj string) int {
			if strings.HasSuffix(obj, "state.json") {
				if r.Method == http.MethodPost {
					posts.Add(1)
				} else if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
					orderMu.Lock()
					order = append(order, "gcs-load")
					orderMu.Unlock()
				}
			}
			return 0
		})
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name {
				orderMu.Lock()
				order = append(order, "cr-get")
				orderMu.Unlock()
			}
			return false, nil, nil
		})
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		stale := sm.DeepCopy()
		_ = unstructured.SetNestedField(stale.Object, int64(0), "status", "restoreInterruptions")
		res, err := c.syncWorkloadStateToGCSWithOptions(ctx, stale, key, workloadStateSyncOptions{})
		if err != nil || res.skipped || posts.Load() != 0 {
			t.Fatalf("expected suppressed sync with 0 POSTs, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		if len(order) != 2 || order[0] != "gcs-load" || order[1] != "cr-get" {
			t.Fatalf("expected single gcs-load before cr-get, got %v", order)
		}
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 POSTs after live retry, got %d", posts.Load())
		}
		assertPeerB(t, cli, key, 3)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("resumed_past_45s_503_lagging_lister_retry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "zf-lag", "default/zf-lag"
		seedPeerB(t, cli, key, name, 3, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), "2")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedKueueWorkload(name))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)

		posts := countStatePosts(srv)
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		live, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		idx := attachHibernautLister(t, c, sm)
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			cand := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			if cand.GetResourceVersion() == sm.GetResourceVersion() {
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
			}
			return false, nil, nil
		})
		c.reconcileWorkloads(ctx)
		assertPeerB(t, cli, key, 3)
		if err := idx.Update(live); err != nil {
			t.Fatal(err)
		}
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 state.json POSTs across lagging retry and catch-up, got %d", posts.Load())
		}
		assertPeerB(t, cli, key, 3)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("resumed_past_45s_no_outage_stockout_pre_eviction", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "zf-stockout", "default/zf-stockout"
		seedPeerB(t, cli, key, name, 3, now.Add(-10*time.Second))
		posts := countStatePosts(srv)
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), "2")
		wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: name, LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: name, OwnerAPIVer: "batch/v1", OwnerUID: "uid-" + name,
			CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
		gotWL, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-"+name, metav1.GetOptions{})
		if !hasWorkloadEvictedCondition(gotWL) {
			t.Fatal("expected cross-cluster stockout not to wedge on suppressed filtered charge")
		}
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected Suspended, got %q", ph)
		}
		if posts.Load() != 0 {
			t.Fatalf("expected 0 state.json POSTs, got %d", posts.Load())
		}
		assertPeerB(t, cli, key, 3)
	})

	t.Run("filtered_suppression_preserves_carry_and_matches_raw_sig", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1, snap2)
		const name, key = "zf-raw", "default/zf-raw"
		seedPeerB(t, cli, key, name, 3, now.Add(-10*time.Second))
		posts := countStatePosts(srv)
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), "2")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.recordPendingPreTransition(key, sm.GetUID(), 2, workloadStateRawChargeSignature(sm), now.Add(-60*time.Second))
		res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
		if err != nil || res.skipped || !res.signed || res.syncedSlotSig != "" || res.liveSM == nil {
			t.Fatalf("unexpected filtered suppression result: res=%+v err=%v", res, err)
		}
		if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); hasSupp || !hasPre || !pre.ts.Equal(now.Add(-60*time.Second)) {
			t.Fatalf("expected carry retained and no empty suppression recorded, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
		}

		// With lastTransitionTime newer than B.UpdatedAt and no carry, raw slot
		// signature still matches an existing suppression entry.
		c.clearPendingPreTransition(key)
		rawSig := workloadStateSlotSignature(sm, time.Time{})
		c.recordSuppressedStateSlot(key, sm.GetUID(), 2, rawSig, 3)
		now = baseNow.Add(2 * time.Minute)
		newer := sm.DeepCopy()
		_ = unstructured.SetNestedField(newer.Object, baseNow.Add(time.Minute).UTC().Format(time.RFC3339), "status", "lastTransitionTime")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, newer, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		res, err = c.syncWorkloadStateToGCSWithOptions(ctx, newer, key, workloadStateSyncOptions{})
		if err != nil || res.skipped || !res.signed || res.syncedSlotSig != "" || posts.Load() != 0 {
			t.Fatalf("expected raw-sig suppression with 0 POSTs, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		assertPeerB(t, cli, key, 3)

		// Phase-gated charge (exhausted last, restoreTarget=prev) seeded through a
		// real suppressed sync in Suspended or Migrating stays suppressed across
		// Pending, Snapshotting, and back to Migrating (plus Resumed past 45s) for
		// both 0 and 1 interruption on P, and keeps Ext nil on Failed when no prior
		// Ext exists (preserving legacy signed v1 Failed halt).
		var failTemplate *unstructured.Unstructured
		for _, seedPhase := range []string{"Suspended", "Migrating"} {
			for _, intr := range []int64{0, 1} {
				pgName := fmt.Sprintf("zf-pg-%s-%d", strings.ToLower(seedPhase), intr)
				pgKey := "default/" + pgName
				now = baseNow
				seedPeerB(t, cli, pgKey, pgName, 3, baseNow.Add(-10*time.Second))
				posts.Store(0)
				pgSM := makeSM(pgName, seedPhase, baseNow, "2")
				_ = unstructured.SetNestedField(pgSM.Object, intr, "status", "restoreInterruptions")
				_ = unstructured.SetNestedField(pgSM.Object, snap2, "status", "previousSnapshotID")
				_ = unstructured.SetNestedField(pgSM.Object, "mk-bkt", "status", "previousSnapshotBucket")
				_ = unstructured.SetNestedField(pgSM.Object, snap2, "status", "restoreTargetSnapshotID")
				_ = unstructured.SetNestedField(pgSM.Object, snap1, "status", "exhaustedSnapshotID")
				if _, err := dyn.Resource(hibernautGVR).Namespace("default").Create(ctx, pgSM, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				if failTemplate == nil {
					failTemplate = pgSM.DeepCopy()
				}
				c.recordPhaseOnlyTransition(pgSM.GetUID(), baseNow.Add(-60*time.Second), pgSM)
				res, err = c.syncWorkloadStateToGCSWithOptions(ctx, pgSM, pgKey, workloadStateSyncOptions{})
				wantSeedSig := workloadStateSlotSignature(pgSM, now)
				if err != nil || res.skipped || res.syncedSlotSig != wantSeedSig || posts.Load() != 0 {
					t.Fatalf("%s: expected initial suppressed sync sig=%q, got res=%+v err=%v posts=%d", pgName, wantSeedSig, res, err, posts.Load())
				}
				if intr == 1 && !strings.Contains(wantSeedSig, ";") {
					t.Fatalf("%s: expected 2-slot signature in %s, got %q", pgName, seedPhase, wantSeedSig)
				}
				if supp, hasSupp, _, hasPre := c.snapshotSuppressionEntries(pgKey); !hasSupp || hasPre || supp.chargeSig != workloadStateRawChargeSignature(pgSM) {
					t.Fatalf("%s: expected suppression with chargeSig and cleared carry, got hasSupp=%v hasPre=%v supp=%+v", pgName, hasSupp, hasPre, supp)
				}
				for stepIdx, nextPhase := range []string{"Pending", "Snapshotting", "Migrating"} {
					preTS := parseHibernautStatusTime(pgSM, "lastTransitionTime")
					now = baseNow.Add(time.Duration(stepIdx+1) * time.Minute)
					next := pgSM.DeepCopy()
					_ = unstructured.SetNestedField(next.Object, nextPhase, "status", "phase")
					_ = unstructured.SetNestedField(next.Object, now.UTC().Format(time.RFC3339), "status", "lastTransitionTime")
					if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, next, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					c.recordPhaseOnlyTransition(pgSM.GetUID(), preTS, next)
					res, err = c.syncWorkloadStateToGCSWithOptions(ctx, next, pgKey, workloadStateSyncOptions{})
					wantSig := workloadStateSlotSignature(next, now)
					if err != nil || res.skipped || res.syncedSlotSig != wantSig || posts.Load() != 0 {
						t.Fatalf("%s -> %s: expected phase-gated suppression sig=%q with 0 POSTs, got res=%+v err=%v posts=%d", pgName, nextPhase, wantSig, res, err, posts.Load())
					}
					if intr == 0 && nextPhase != "Migrating" && wantSig != "" {
						t.Fatalf("%s -> %s: expected empty visible slot sig, got %q", pgName, nextPhase, wantSig)
					}
					if intr == 1 && nextPhase != "Migrating" && (wantSig == "" || strings.Contains(wantSig, ";")) {
						t.Fatalf("%s -> %s: expected 1-slot visible sig on P, got %q", pgName, nextPhase, wantSig)
					}
					assertPeerB(t, cli, pgKey, 3)
					pgSM = next
				}
				if intr == 1 {
					// Resumed past 45s filters visible slots to empty while raw slot
					// signature still reconstructs P alone; suppression must stay intact.
					resumed := pgSM.DeepCopy()
					resumedLTT := baseNow.Add(4 * time.Minute)
					now = resumedLTT.Add(50 * time.Second)
					_ = unstructured.SetNestedField(resumed.Object, "Resumed", "status", "phase")
					_ = unstructured.SetNestedField(resumed.Object, resumedLTT.UTC().Format(time.RFC3339), "status", "lastTransitionTime")
					if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, resumed, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					res, err = c.syncWorkloadStateToGCSWithOptions(ctx, resumed, pgKey, workloadStateSyncOptions{})
					if err != nil || res.skipped || res.syncedSlotSig != "" || posts.Load() != 0 {
						t.Fatalf("%s -> Resumed>=45s: expected suppression with empty syncedSlotSig, got res=%+v err=%v posts=%d", pgName, res, err, posts.Load())
					}
					// A genuine new interruption breaks both slotSig and chargeSig.
					bumped := pgSM.DeepCopy()
					now = baseNow.Add(6 * time.Minute)
					_ = unstructured.SetNestedField(bumped.Object, "Snapshotting", "status", "phase")
					_ = unstructured.SetNestedField(bumped.Object, int64(2), "status", "restoreInterruptions")
					_ = unstructured.SetNestedField(bumped.Object, now.UTC().Format(time.RFC3339), "status", "lastTransitionTime")
					if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, bumped, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, bumped, pgKey, workloadStateSyncOptions{}); err != nil {
						t.Fatalf("%s bumped: %v", pgName, err)
					}
					if posts.Load() == 0 {
						t.Fatalf("%s: expected new interruption charge to clear suppression and save", pgName)
					}
				}
			}
		}

		const failName, failKey = "zf-fail", "default/zf-fail"
		failSM := failTemplate.DeepCopy()
		failSM.SetName(failName)
		failSM.SetUID("sm-" + failName)
		_ = unstructured.SetNestedField(failSM.Object, failKey, "spec", "logicalKey")
		_ = unstructured.SetNestedField(failSM.Object, "Failed", "status", "phase")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Create(ctx, failSM, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, failSM, failKey, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		failWS, err := cli.LoadWorkloadState(ctx, failKey)
		if err != nil || failWS == nil || failWS.Ext != nil {
			t.Fatalf("expected Failed filtered save without prior Ext to keep Ext nil, got ws=%+v err=%v", failWS, err)
		}
	})

	t.Run("clean_zero_heartbeat_stays_fast_path_and_known_commit_routes_nonzero", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "zf-fast", "default/zf-fast"
		sm := makeSM(name, "Migrating", now.Add(-10*time.Second), "0")
		_ = unstructured.SetNestedField(sm.Object, int64(0), "status", "restoreInterruptions")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, a := range dyn.Actions() {
			if a.GetVerb() == "get" && a.GetResource() == hibernautGVR {
				t.Fatal("expected 0 extra Hibernaut GETs on clean zero-counter heartbeat")
			}
		}

		// When a known new commit hits zero-reset confirmation and sees same-UID
		// non-zero live counters, it routes through LoadWorkloadState + fresh GET.
		live := sm.DeepCopy()
		_ = unstructured.SetNestedField(live.Object, int64(2), "status", "restoreAttempts")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.recordSuppressedStateSlot(key, sm.GetUID(), 0, "old-sig", 1)
		var orderMu sync.Mutex
		var order []string
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") && r.URL.Query().Get("alt") == "media" {
				orderMu.Lock()
				order = append(order, "gcs-load")
				orderMu.Unlock()
			}
			return 0
		})
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name {
				orderMu.Lock()
				order = append(order, "cr-get")
				orderMu.Unlock()
			}
			return false, nil, nil
		})
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{newSnapshotCommit: true}); err != nil {
			t.Fatal(err)
		}
		if len(order) < 3 || order[0] != "cr-get" || order[1] != "gcs-load" || order[2] != "cr-get" {
			t.Fatalf("expected cr-get -> gcs-load -> cr-get when zero-reset sees live charge, got %v", order)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("expected live slot saved, got ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 {
			t.Fatalf("expected slot attempts=2, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("inconclusive_nil_live_get_retains_retry_backoff", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "zf-nil", "default/zf-nil"
		seedPeerB(t, cli, key, name, 3, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), "2")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		attachHibernautLister(t, c, live)
		posts := countStatePosts(srv)
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name {
				return true, nil, nil
			}
			return false, nil, nil
		})
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 POSTs on nil live GET, got %d", posts.Load())
		}
		if pending, due := c.workloadStateSyncRetryState(key, now); !pending || due {
			t.Fatalf("expected retry retained with fresh backoff, got pending=%v due=%v", pending, due)
		}
		assertPeerB(t, cli, key, 3)
	})

	t.Run("load_to_save_epoch_bump_race", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			initExt   *gcsstore.WorkloadStateExt
			hydEpoch  string
			wantEpoch uint64
			bump      bool
		}{
			{"epoch_0_to_1_from_nil_ext", nil, "0", 1, true},
			{"epoch_2_to_3", &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion, ResetEpoch: 2}, "2", 3, true},
			{"no_race_initializes_ext_v2_on_job", nil, "0", 0, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				now := baseNow
				cli, srv := newSignedRetryCarryGCS(t, snap1)
				name := "zf-" + strings.ReplaceAll(tc.name, "_", "-")
				key := "default/" + name
				if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
					HibernautUID: "sm-" + name, OwnerUID: "uid-" + name, ContainerName: "trainer",
					LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
					UpdatedAt: now.Add(-time.Minute),
					Ext:       tc.initExt,
				}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}
				sm := makeSM(name, "Resumed", now.Add(-50*time.Second), tc.hydEpoch)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var bumped atomic.Bool
				var postsAfterBump atomic.Int32
				var bumpErr atomic.Value
				srv.setFault(func(r *http.Request, _, obj string) int {
					if bumped.Load() && r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
						postsAfterBump.Add(1)
					}
					return 0
				})
				if tc.bump {
					dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
						if a.(k8stesting.GetAction).GetName() == name && !bumped.Load() {
							_, sErr := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
								LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
								HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
								LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
								UpdatedAt: now.Add(-5 * time.Second),
							}, gcsstore.WorkloadStateSaveOptions{
								BumpResetEpoch:      true,
								ResetSnapshotID:     snap1,
								ResetSnapshotBucket: "mk-bkt",
							})
							if sErr != nil {
								bumpErr.Store(sErr)
							}
							bumped.Store(true)
						}
						return false, nil, nil
					})
				}
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
				if v := bumpErr.Load(); v != nil {
					t.Fatalf("concurrent bump failed: %v", v)
				}
				if err != nil {
					t.Fatalf("sync failed: %v", err)
				}
				if res.syncedSlotSig != "" {
					t.Fatalf("expected empty syncedSlotSig for filtered save, got %q", res.syncedSlotSig)
				}
				if tc.bump {
					if !res.epochSuperseded {
						t.Fatalf("expected epochSuperseded=true, got %+v", res)
					}
					if postsAfterBump.Load() != 0 {
						t.Fatalf("expected 0 stale POSTs after concurrent epoch bump, got %d", postsAfterBump.Load())
					}
					assertPeerB(t, cli, key, tc.wantEpoch)
				} else {
					if res.epochSuperseded {
						t.Fatalf("unexpected epochSuperseded: %+v", res)
					}
					ws, lErr := cli.LoadWorkloadState(ctx, key)
					if lErr != nil || ws == nil || ws.Ext == nil || ws.Ext.V != gcsstore.WorkloadStateExtVersion ||
						ws.Ext.ResetEpoch != 0 || len(ws.Ext.Slots) != 0 {
						t.Fatalf("expected Job Ext{V:2, ResetEpoch:0, Slots:nil}, got ws=%+v err=%v", ws, lErr)
					}
				}
			})
		}
	})

	t.Run("slot_block_errors_preserve_observed_live_sm", func(t *testing.T) {
		for _, mode := range []string{"load_503", "second_get_503", "second_get_nil"} {
			now := baseNow
			cli, srv := newSignedRetryCarryGCS(t, snap1, snap2)
			name := "zf-obs-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			cached := makeSM(name, "Migrating", now.Add(-10*time.Second), "0")
			_ = unstructured.SetNestedField(cached.Object, int64(0), "status", "restoreInterruptions")
			live := cached.DeepCopy()
			_ = unstructured.SetNestedField(live.Object, snap2, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(live.Object, int64(1), "status", "restoreAttempts")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), live)
			var gets atomic.Int32
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == name && gets.Add(1) == 2 {
					if mode == "second_get_503" {
						return true, nil, apierrors.NewServiceUnavailable("busy")
					}
					if mode == "second_get_nil" {
						return true, nil, nil
					}
				}
				return false, nil, nil
			})
			if mode == "load_503" {
				srv.setFault(func(r *http.Request, _, obj string) int {
					if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
						return http.StatusServiceUnavailable
					}
					return 0
				})
			}
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.markWorkloadStateNewSnapshotCommit(key, cached.GetUID(), snap2)
			res, err := c.syncWorkloadStateToGCSWithOptions(ctx, cached, key, workloadStateSyncOptions{})
			if err == nil {
				t.Fatalf("%s: expected error", mode)
			}
			if res.liveSM == nil {
				t.Fatalf("%s: expected observedLiveSM preserved on error return", mode)
			}
			if gotLast, _, _ := unstructured.NestedString(res.liveSM.Object, "status", "lastSnapshotID"); gotLast != snap2 {
				t.Fatalf("%s: expected observedLiveSM lastSnapshotID=%s, got %q", mode, snap2, gotLast)
			}
		}
	})
}

func TestUIDGuardedGCRefreshAndExpiry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 4, 30, 0, 0, time.UTC)
	snapOld := workload.FormatShardedSnapshotID("ug-0", time.Unix(1797021000, 0))
	snapP := workload.FormatShardedSnapshotID("ug-0", time.Unix(1797021100, 0))
	snapN := workload.FormatShardedSnapshotID("ug-0", time.Unix(1797021200, 0))
	snapQ := workload.FormatShardedSnapshotID("ug-0", time.Unix(1797021300, 0))

	makeExpirySM := func(name string, uid types.UID, anns map[string]string) *unstructured.Unstructured {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": string(uid)},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name, "fallbackPolicy": workload.FallbackFail},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
				"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
				"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
				"containerName":             "trainer", "restoreAttempts": int64(2),
			},
		}}
		if anns != nil {
			sm.SetAnnotations(anns)
		}
		return sm
	}

	t.Run("expiry_zero_seed_replacement_variants", func(t *testing.T) {
		for _, mode := range []string{
			"noop_gc_metadata",
			"metadata_503",
			"baseline_conflict_get",
			"baseline_conflict_empty_uid",
			"baseline_put_response",
		} {
			t.Run(mode, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
				name := "ug-exp-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				origUID := types.UID("sm-" + name)
				if mode == "baseline_conflict_empty_uid" {
					origUID = ""
				}
				if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
					HibernautUID: string(origUID), ContainerName: "trainer",
					LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
					PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
					Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
				}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}
				anns := map[string]string{
					workload.AnnotationHydratedRestoreSnapshot: snapN,
					workload.AnnotationHydratedRestoreAttempts: "2",
				}
				if mode == "noop_gc_metadata" {
					anns = nil
				}
				sm := makeExpirySM(name, origUID, anns)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var promoted, replaced, baselineConflicted atomic.Bool
				var metaUpdates atomic.Int32
				rawGC, _ := json.Marshal(persistedGCAuthState{KnownIDs: []string{snapN}})
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						promoted.Store(true)
						return false, nil, nil
					}
					if !promoted.Load() {
						return false, nil, nil
					}
					n := metaUpdates.Add(1)
					switch mode {
					case "metadata_503":
						return true, nil, apierrors.NewServiceUnavailable("unavailable")
					case "baseline_conflict_get", "baseline_conflict_empty_uid":
						// Update 1 is GC auth refresh on the original UID; update 2 is baseline clear.
						if n == 2 && baselineConflicted.CompareAndSwap(false, true) {
							return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
						}
					case "baseline_put_response":
						if n == 2 {
							rep := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
							rep.SetUID("sm-replaced")
							return true, rep, nil
						}
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name || !promoted.Load() {
						return false, nil, nil
					}
					shouldReplace := (mode == "noop_gc_metadata" || mode == "metadata_503") ||
						((mode == "baseline_conflict_get" || mode == "baseline_conflict_empty_uid") && baselineConflicted.Load())
					if shouldReplace && replaced.CompareAndSwap(false, true) {
						obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
						cp := obj.(*unstructured.Unstructured).DeepCopy()
						cp.SetUID("sm-replaced")
						_ = unstructured.SetNestedField(cp.Object, snapN, "status", "lastSnapshotID")
						_ = unstructured.SetNestedField(cp.Object, now.Format(time.RFC3339), "status", "lastSnapshotCreatedAt")
						repAnns := map[string]string{
							workload.AnnotationHydratedRestoreSnapshot: snapN,
							workload.AnnotationHydratedRestoreAttempts: "1",
						}
						if mode == "noop_gc_metadata" {
							repAnns[annAuthorizedGC] = string(rawGC)
						}
						cp.SetAnnotations(repAnns)
						_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
						return true, cp, nil
					}
					return false, nil, nil
				})
				posts := countStatePosts(srv)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
					nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
				if !errors.Is(err, errHibernautUIDReplaced) {
					t.Fatalf("expected errHibernautUIDReplaced, got %v", err)
				}
				c.WaitAsyncDeletes()
				if posts.Load() != 0 {
					t.Fatalf("expected 0 exclusion POSTs, got %d", posts.Load())
				}
				if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatal("expected replacement snapshot N not deleted")
				}
				live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				if mode == "noop_gc_metadata" || mode == "metadata_503" {
					if metaUpdates.Load() != 0 {
						t.Fatalf("expected 0 metadata PUTs on replacement CR, got %d", metaUpdates.Load())
					}
					if live.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapN ||
						live.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "1" {
						t.Fatalf("expected replacement baseline untouched, got %v", live.GetAnnotations())
					}
					if mode == "metadata_503" && strings.Contains(live.GetAnnotations()[annAuthorizedGC], snapN) {
						t.Fatalf("expected replacement GC annotation untouched, got %q", live.GetAnnotations()[annAuthorizedGC])
					}
				}
			})
		}
	})

	t.Run("watchdog_promotion_and_rollback_replacement_variants", func(t *testing.T) {
		for _, mode := range []string{"terminal_completed", "metadata_503", "sync_live_sm", "prev_gc_refresh"} {
			t.Run(mode, func(t *testing.T) {
				cli, srv := newSignedRetryCarryGCS(t, snapOld, snapN, snapQ)
				name := "ug-wd-" + strings.ReplaceAll(mode, "_", "-")
				key := "default/" + name
				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
					"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
					"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
					"status": map[string]any{
						"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
						"previousSnapshotID": snapOld, "previousSnapshotBucket": "mk-bkt",
						"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
						"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
						"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
					},
				}}
				replPod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: name + "-1", Namespace: "default",
						Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
					},
					Spec:   corev1.PodSpec{NodeName: "node-b"},
					Status: corev1.PodStatus{Phase: corev1.PodPending},
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				var promoted atomic.Bool
				var postPromoGets atomic.Int32
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						promoted.Store(true)
						return false, nil, nil
					}
					if mode == "metadata_503" && promoted.Load() {
						return true, nil, apierrors.NewServiceUnavailable("unavailable")
					}
					return false, nil, nil
				})
				dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.(k8stesting.GetAction).GetName() != name || !promoted.Load() {
						return false, nil, nil
					}
					g := postPromoGets.Add(1)
					if mode == "sync_live_sm" && g == 1 {
						obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
						cp := obj.(*unstructured.Unstructured).DeepCopy()
						_ = unstructured.SetNestedField(cp.Object, int64(1), "status", "restoreAttempts")
						return true, cp, nil
					}
					if (mode == "sync_live_sm" || mode == "prev_gc_refresh") && g < 2 {
						return false, nil, nil
					}
					rep := sm.DeepCopy()
					rep.SetUID("sm-wd-replaced")
					ph := "Migrating"
					if mode == "terminal_completed" {
						ph = "Completed"
					}
					_ = unstructured.SetNestedField(rep.Object, ph, "status", "phase")
					_ = unstructured.SetNestedField(rep.Object, "node-b", "status", "targetNode")
					_ = unstructured.SetNestedField(rep.Object, snapOld, "status", "lastSnapshotID")
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, rep, nil
				})
				posts := countStatePosts(srv)
				c := &Controller{
					clientset: k8sfake.NewSimpleClientset(replPod), dynClient: dyn, gcsClient: cli,
					localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				}
				dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
				out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
				c.WaitAsyncDeletes()
				if !replaced || out == nil || out.GetUID() != "sm-wd-replaced" {
					t.Fatalf("expected replaced=true with sm-wd-replaced, got replaced=%v out=%v", replaced, out)
				}
				if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapOld, "trainer") {
					t.Fatal("expected previous snapshot delete skipped after UID replacement")
				}
				if mode != "prev_gc_refresh" && posts.Load() != 0 {
					t.Fatalf("expected 0 state.json POSTs, got %d", posts.Load())
				}
				if _, ok := c.getPendingNewSnapshotCommit(key); ok {
					t.Fatal("expected old pending commit intent cleared")
				}
				if mode == "terminal_completed" || mode == "metadata_503" {
					c.recentAgentAuthMu.Lock()
					authLen := len(c.recentAgentAuthNodes)
					c.recentAgentAuthMu.Unlock()
					if authLen != 0 {
						t.Fatalf("expected no authorized node remembered for replacement CR, got %d", authLen)
					}
				}
			})
		}

		t.Run("rollback_baseline_conflict_replacement", func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			const name, key = "ug-wd-rb", "default/ug-wd-rb"
			sm := makeExpirySM(name, "sm-"+name, map[string]string{
				workload.AnnotationHydratedRestoreSnapshot: snapN,
				workload.AnnotationHydratedRestoreAttempts: "2",
			})
			_ = unstructured.SetNestedField(sm.Object, "Snapshotting", "status", "phase")
			_ = unstructured.SetNestedField(sm.Object, snapQ, "status", "inProgressSnapshotID")
			_ = unstructured.SetNestedField(sm.Object, "mk-bkt", "status", "inProgressSnapshotBucket")
			_ = unstructured.SetNestedField(sm.Object, now.Add(-45*time.Second).Format(time.RFC3339), "status", "captureDeadline")
			_ = unstructured.SetNestedField(sm.Object, now.Add(-20*time.Second).Format(time.RFC3339), "status", "lastTransitionTime")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var conflicted atomic.Bool
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "" && conflicted.CompareAndSwap(false, true) {
					obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
					rep := obj.(*unstructured.Unstructured).DeepCopy()
					rep.SetUID("sm-rb-replaced")
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				}
				return false, nil, nil
			})
			posts := countStatePosts(srv)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, FallbackPolicy: workload.FallbackFail}
			out, replaced := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
			c.WaitAsyncDeletes()
			if !replaced || out == nil || out.GetUID() != "sm-rb-replaced" {
				t.Fatalf("expected replaced=true with sm-rb-replaced, got replaced=%v out=%v", replaced, out)
			}
			if posts.Load() != 0 {
				t.Fatalf("expected 0 state.json POSTs after baseline UID replacement, got %d", posts.Load())
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatal("expected snapshot N delete skipped after baseline UID replacement")
			}
		})
	})

	t.Run("helper_empty_uid_conflict_retry_put_response_and_failed_get", func(t *testing.T) {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "h1", "namespace": "default", "uid": "u1"},
			"status":   map[string]any{"phase": "Migrating", "targetNode": "node-a", "lastSnapshotID": snapN},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{dynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}

		// Empty expectedUID is not a wildcard.
		live, replaced, err := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h1", "", "node-a", snapN)
		if err != nil || !replaced || live == nil || live.GetUID() != "u1" {
			t.Fatalf("expected empty UID mismatch, got live=%v replaced=%v err=%v", live, replaced, err)
		}
		c.recentAgentAuthMu.Lock()
		authLen := len(c.recentAgentAuthNodes)
		c.recentAgentAuthMu.Unlock()
		if authLen != 0 {
			t.Fatal("expected node auth not remembered on UID mismatch")
		}

		// Conflict retry GET detects replacement before second PUT.
		var mode atomic.Value
		mode.Store("conflict")
		var puts atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			puts.Add(1)
			switch mode.Load().(string) {
			case "conflict":
				rep := sm.DeepCopy()
				rep.SetUID("u2")
				_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "h1", nil)
			case "put_resp":
				rep := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
				rep.SetUID("u3")
				return true, rep, nil
			}
			return false, nil, nil
		})
		live, replaced, err = c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h1", "u1", "", snapN)
		if err != nil || !replaced || live.GetUID() != "u2" || puts.Load() != 1 {
			t.Fatalf("expected conflict retry replacement with 1 PUT, got live=%v replaced=%v err=%v puts=%d", live, replaced, err, puts.Load())
		}

		// PUT response UID mismatch is also flagged.
		mode.Store("put_resp")
		live, replaced, err = c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h1", "u2", "", snapN)
		if err != nil || !replaced || live.GetUID() != "u3" {
			t.Fatalf("expected PUT response replacement, got live=%v replaced=%v err=%v", live, replaced, err)
		}

		// Failed GET keeps non-replaced nil behavior.
		dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("down")
		})
		live, replaced, err = c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, dyn, "default", "h1", "u2", "", snapN)
		if live != nil || replaced || err == nil {
			t.Fatalf("expected failed GET (nil, false, err), got live=%v replaced=%v err=%v", live, replaced, err)
		}
	})

	t.Run("deployment_tail_abi_skew_and_zero_fallback_prune_skip_on_replacement", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapP, snapQ)
		posts := countStatePosts(srv)

		// Detached Deployment GC tail.
		depOld := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "dep-1", "namespace": "default", "uid": "u-old"},
			"spec":     map[string]any{"logicalKey": "default/dep-1"},
		}}
		depRep := depOld.DeepCopy()
		depRep.SetUID("u-new")
		depDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), depRep)
		cDep := &Controller{dynClient: depDyn, gcsClient: cli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		wireSyncedTestInformersForExplicitDelete(t, cDep)
		cDep.startAsyncDeleteWorkers(t.Context(), 1)
		cDep.runDetachedDeploymentGCTail(ctx, depDyn, "default", "dep-1", depOld,
			[]deploymentSnapEntry{{id: snapN, bucket: "mk-bkt"}}, []string{snapN},
			map[string]bool{"mk-bkt": true}, []string{"mk-bkt"})
		cDep.admissionGCTailWG.Wait()
		cDep.WaitAsyncDeletes()
		if posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
			t.Fatalf("expected detached Deployment GC tail skipped, posts=%d", posts.Load())
		}

		// ClusterWideABISkew GC refresh.
		abiSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "abi-1", "namespace": "default", "uid": "u-abi"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "abi-1", "logicalKey": "default/abi-1", "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]any{
				"phase": "Running (ColdRestart)", "coldRestartCause": workload.ColdRestartCauseClusterWideABISkew,
				"lastSnapshotID": snapP, "snapshotBucket": "mk-bkt", "containerName": "trainer",
				"incompatibleSnapshotIDs": []any{snapP},
				"lastRestoreFailureTime":  now.Add(-20 * time.Minute).Format(time.RFC3339),
			},
		}}
		abiJob := makeRetryCarryKueueJob("abi-1", "uid-abi-1", false)
		abiDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), abiSM)
		var abiUpdated atomic.Bool
		abiDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				abiUpdated.Store(true)
			}
			return false, nil, nil
		})
		abiDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == "abi-1" && abiUpdated.Load() {
				rep := abiSM.DeepCopy()
				rep.SetUID("u-abi-new")
				return true, rep, nil
			}
			return false, nil, nil
		})
		cABI := &Controller{
			clientset: k8sfake.NewSimpleClientset(abiJob), dynClient: abiDyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, cABI)
		cABI.startAsyncDeleteWorkers(t.Context(), 1)
		_, abiReplaced := cABI.reconcileClusterWideABISkewGCChecked(ctx, abiSM, &desiredMigration{
			Namespace: "default", Name: "abi-1", LogicalKey: "default/abi-1",
			WorkloadKind: workload.KindJob, WorkloadName: "abi-1", FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod: &corev1.Pod{Spec: abiJob.Spec.Template.Spec},
		})
		cABI.WaitAsyncDeletes()
		if !abiUpdated.Load() || !abiReplaced || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapP, "trainer") {
			t.Fatalf("expected ABI skew GC skipped on replacement, updated=%v replaced=%v posts=%d", abiUpdated.Load(), abiReplaced, posts.Load())
		}

		// maxFallbackSnapshots=0 prune on Resumed.
		pruneSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "pr-1", "namespace": "default", "uid": "u-pr"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "pr-1", "logicalKey": "default/pr-1"},
			"status": map[string]any{
				"phase": "Resumed", "lastSnapshotID": snapQ, "snapshotBucket": "mk-bkt",
				"activePod": "pr-1-0", "activePodUID": "pod-1", "currentNode": "node-1",
			},
		}}
		prunePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-1-0", Namespace: "default", UID: "pod-1"},
			Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}}},
		}
		pruneNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		pruneDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), pruneSM)
		var pruneUpdated atomic.Bool
		pruneDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				pruneUpdated.Store(true)
			}
			return false, nil, nil
		})
		pruneDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == "pr-1" && pruneUpdated.Load() {
				rep := pruneSM.DeepCopy()
				rep.SetUID("u-pr-new")
				return true, rep, nil
			}
			return false, nil, nil
		})
		cPrune := &Controller{
			clientset: k8sfake.NewSimpleClientset(prunePod, pruneNode), dynClient: pruneDyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		_, pruneReplaced := cPrune.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, pruneSM, desiredMigration{
			Namespace: "default", Name: "pr-1", LogicalKey: "default/pr-1",
			Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
		})
		cPrune.WaitAsyncDeletes()
		if !pruneUpdated.Load() || !pruneReplaced || posts.Load() != 0 || !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapQ, "trainer") {
			t.Fatalf("expected zero-fallback prune skipped on replacement, updated=%v replaced=%v posts=%d", pruneUpdated.Load(), pruneReplaced, posts.Load())
		}
	})
}

func TestUIDReplacementStopsReconcilePassAndPreservesGCRefs(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 5, 0, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("rp-0", time.Unix(1797022100, 0))
	snapN := workload.FormatShardedSnapshotID("rp-0", time.Unix(1797022200, 0))
	snapQ := workload.FormatShardedSnapshotID("rp-0", time.Unix(1797022300, 0))
	snapR := workload.FormatShardedSnapshotID("rp-0", time.Unix(1797022400, 0))

	t.Run("watchdog_promotion_replacement_in_reconcile_workloads", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		const name, key = "rp-wd", "default/rp-wd"
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"finalizers": []any{gcFinalizer},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(2),
				"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
				"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
			},
		}}
		sm.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: workload.KindJob, Name: name, UID: job.UID, Controller: ptr.To(true),
		}})
		replPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name + "-1", Namespace: "default",
				Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
			},
			Spec:   corev1.PodSpec{NodeName: "node-b"},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var promoted atomic.Bool
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
				if last, _, _ := unstructured.NestedString(cp.Object, "status", "lastSnapshotID"); last == snapQ {
					promoted.Store(true)
				}
			}
			return false, nil, nil
		})
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name && promoted.Load() {
				rep := sm.DeepCopy()
				rep.SetUID("sm-wd-replaced")
				_ = unstructured.SetNestedField(rep.Object, "default/new-job-key", "spec", "logicalKey")
				_ = unstructured.SetNestedField(rep.Object, "", "status", "inProgressSnapshotID")
				_ = unstructured.SetNestedField(rep.Object, "Migrating", "status", "phase")
				_ = unstructured.SetNestedField(rep.Object, "node-b", "status", "targetNode")
				_ = unstructured.SetNestedField(rep.Object, snapN, "status", "lastSnapshotID")
				_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
				return true, rep, nil
			}
			return false, nil, nil
		})
		posts := countStatePosts(srv)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(replPod, job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		if !promoted.Load() {
			t.Fatal("expected watchdog promotion to run before replacement")
		}
		if posts.Load() != 0 {
			t.Fatalf("expected 0 POSTs under old logicalKey, got %d", posts.Load())
		}
		if stored, err := cli.LoadWorkloadState(ctx, key); err != nil || stored != nil {
			t.Fatalf("expected old logicalKey empty, got stored=%+v err=%v", stored, err)
		}
	})

	t.Run("plain_watchdog_get_replacement_stops_pass", func(t *testing.T) {
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		const name, key = "rp-plain", "default/rp-plain"
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		job.Annotations = map[string]string{
			workload.AnnotationCrossCluster:   "true",
			workload.AnnotationFallbackPolicy: workload.FallbackFail,
		}
		kube := k8sfake.NewSimpleClientset(job)
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"finalizers": []any{gcFinalizer},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindJob, "workloadName": name,
				"logicalKey": key, "fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]any{
				"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
				"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
				"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
			},
		}}
		sm.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: workload.KindJob, Name: name, UID: job.UID, Controller: ptr.To(true),
		}})
		rep := sm.DeepCopy()
		rep.SetUID("sm-plain-replaced")
		_ = unstructured.SetNestedField(rep.Object, "default/new-key", "spec", "logicalKey")
		_ = unstructured.SetNestedField(rep.Object, "Failed", "status", "phase")
		_ = unstructured.SetNestedField(rep.Object, "", "status", "inProgressSnapshotID")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), rep)
		dyn.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
		})
		posts := countStatePosts(srv)
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		attachHibernautLister(t, c, sm)
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 POSTs after plain watchdog GET replacement, got %d", posts.Load())
		}
		gotJob, err := kube.BatchV1().Jobs("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if gotJob.Spec.Suspend != nil && *gotJob.Spec.Suspend {
			t.Fatal("expected parent Job not halted from replacement CR")
		}
		if len(gotJob.Status.Conditions) != 0 {
			t.Fatalf("expected parent Job status untouched, got %+v", gotJob.Status.Conditions)
		}
	})

	t.Run("expiry_replacement_in_reconcile_workloads", func(t *testing.T) {
		for _, withScheduledPod := range []bool{false, true} {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			name := "rp-exp-wd"
			if withScheduledPod {
				name = "rp-exp-sync"
			}
			key := "default/" + name
			job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
			job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
			kubeObjs := []runtime.Object{job}
			if withScheduledPod {
				kubeObjs = append(kubeObjs, &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: name + "-0", Namespace: "default",
						Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
					},
					Spec:   corev1.PodSpec{NodeName: "node-a"},
					Status: corev1.PodStatus{Phase: corev1.PodPending},
				})
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"finalizers": []any{gcFinalizer},
				},
				"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"containerName":             "trainer", "crossCluster": true,
				},
			}}
			sm.SetOwnerReferences([]metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: name, UID: job.UID, Controller: ptr.To(true),
			}})
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var expired atomic.Bool
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
					if last, _, _ := unstructured.NestedString(cp.Object, "status", "lastSnapshotID"); last == snapP {
						expired.Store(true)
					}
				}
				return false, nil, nil
			})
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == name && expired.Load() {
					rep := sm.DeepCopy()
					rep.SetUID("sm-exp-replaced")
					_ = unstructured.SetNestedField(rep.Object, "default/other-key", "spec", "logicalKey")
					_ = unstructured.SetNestedField(rep.Object, snapN, "status", "lastSnapshotID")
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, rep, nil
				}
				return false, nil, nil
			})
			posts := countStatePosts(srv)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(kubeObjs...), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.reconcileWorkloads(ctx)
			c.WaitAsyncDeletes()
			if !expired.Load() {
				t.Fatalf("withScheduledPod=%v: expected expiry promotion to run", withScheduledPod)
			}
			if posts.Load() != 0 {
				t.Fatalf("withScheduledPod=%v: expected 0 POSTs after expiry UID replacement, got %d", withScheduledPod, posts.Load())
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatalf("withScheduledPod=%v: expected snapshot N not deleted", withScheduledPod)
			}
		}
	})

	t.Run("zero_reset_replacement_keeps_sig_and_avoids_duplicate_get", func(t *testing.T) {
		cli, _ := newSignedRetryCarryGCS(t, snapN)
		const name, key = "rp-zr", "default/rp-zr"
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"finalizers": []any{gcFinalizer},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
			},
		}}
		sm.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "batch/v1", Kind: workload.KindJob, Name: name, UID: job.UID, Controller: ptr.To(true),
		}})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		attachHibernautLister(t, c, live)

		// When a sync is already due, only one live GET runs (no duplicate confirm GET).
		c.recordSuppressedStateSlot(key, live.GetUID(), 0, "old-sig", 1)
		c.lastStateHeartbeat[key] = time.Time{}
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		gets := 0
		for _, a := range dyn.Actions() {
			if a.GetVerb() == "get" && a.GetResource() == hibernautGVR {
				gets++
			}
		}
		if gets != 1 {
			t.Fatalf("expected exactly 1 live GET when sync is already due, got %d", gets)
		}

		// When no sync is due, UID replacement on zero-reset GET preserves lastStateSlotSig.
		c.recordSuppressedStateSlot(key, live.GetUID(), 0, "old-sig", 1)
		c.lastStateSlotSig = map[string]string{key: "keep-sig"}
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name {
				rep := live.DeepCopy()
				rep.SetUID("sm-zr-replaced")
				return true, rep, nil
			}
			return false, nil, nil
		})
		c.reconcileWorkloads(ctx)
		if c.lastStateSlotSig[key] != "keep-sig" {
			t.Fatalf("expected lastStateSlotSig preserved on UID replacement, got %q", c.lastStateSlotSig[key])
		}
	})

	t.Run("gc_expiry_replacement_records_both_cr_refs", func(t *testing.T) {
		for _, mode := range []string{"gc_refresh", "baseline_conflict"} {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN, snapR)
			name := "rp-gc-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"annotations": map[string]any{
						workload.AnnotationHydratedRestoreSnapshot: snapN,
						workload.AnnotationHydratedRestoreAttempts: "2",
					},
				},
				"spec": map[string]any{"workloadKind": workload.KindPod, "workloadName": name, "logicalKey": key},
				"status": map[string]any{
					"phase": "Suspended", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"containerName":             "trainer", "restoreAttempts": int64(2),
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var promoted, conflicted, replaced atomic.Bool
			var metaUpdates atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					promoted.Store(true)
					return false, nil, nil
				}
				if mode == "baseline_conflict" && promoted.Load() && metaUpdates.Add(1) == 2 && conflicted.CompareAndSwap(false, true) {
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				}
				return false, nil, nil
			})
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() != name || !promoted.Load() {
					return false, nil, nil
				}
				if (mode == "gc_refresh" || conflicted.Load()) && replaced.CompareAndSwap(false, true) {
					rep := sm.DeepCopy()
					rep.SetUID("sm-gc-replaced")
					_ = unstructured.SetNestedField(rep.Object, snapR, "status", "lastSnapshotID")
					_ = unstructured.SetNestedField(rep.Object, "other-bkt", "status", "snapshotBucket")
					_ = unstructured.SetNestedField(rep.Object, "", "status", "previousSnapshotID")
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, rep, nil
				}
				return false, nil, nil
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn:                func() time.Time { return now },
				log:                  logr.Discard(),
				missingDesiredPasses: map[string]int{key: 5},
				missingDesiredSince:  map[string]time.Time{key: now.Add(-10 * time.Minute)},
			}
			c.reconcileHibernautsAndGC(ctx, map[string]bool{})
			c.WaitAsyncDeletes()
			if !replaced.Load() {
				t.Fatalf("%s: expected replacement injected during GC expiry", mode)
			}
			if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
				t.Fatalf("%s: expected snapshot N not deleted", mode)
			}
			if _, ok := c.missingDesiredPasses[key]; ok {
				t.Fatalf("%s: expected missingDesiredPasses cleared on UID replacement", mode)
			}
			refSnap := c.orphanRefSnap.Load()
			if refSnap == nil {
				t.Fatalf("%s: expected orphanRefSnap published", mode)
			}
			for _, want := range []string{snapN, snapP, snapR} {
				if !refSnap.refs[want] {
					t.Fatalf("%s: expected snapshot %s retained in orphan refs, got %v", mode, want, refSnap.refs)
				}
			}
			if !refSnap.refBuckets["other-bkt"] {
				t.Fatalf("%s: expected replacement bucket other-bkt retained, got %v", mode, refSnap.refBuckets)
			}
		}
	})
}

func TestPendingCommitUIDMismatchAndPeerClear(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 5, 30, 0, 0, time.UTC)
	snapN := workload.FormatShardedSnapshotID("pc-0", time.Unix(1797023100, 0))
	snapQ := workload.FormatShardedSnapshotID("pc-0", time.Unix(1797023200, 0))
	snapR := workload.FormatShardedSnapshotID("pc-0", time.Unix(1797023300, 0))

	setup := func(t *testing.T, name string) (*Controller, *dynamicfake.FakeDynamicClient, *gcsstore.Client, *fakeCtrlGCSServer, *unstructured.Unstructured, cache.Indexer) {
		t.Helper()
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ, snapR)
		key := "default/" + name
		job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "uid-" + name, "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "restoreAttempts": int64(0), "crossCluster": true,
			},
		}}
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
		idx := attachHibernautLister(t, c, old)
		return c, dyn, cli, srv, old, idx
	}

	t.Run("lagging_cache_keeps_replacement_intent_and_retry", func(t *testing.T) {
		for _, cachedInProg := range []bool{false, true} {
			name := "pc-rep"
			if cachedInProg {
				name = "pc-rep-inprog"
			}
			key := "default/" + name
			c, dyn, cli, srv, old, idx := setup(t, name)
			if cachedInProg {
				cached := old.DeepCopy()
				_ = unstructured.SetNestedField(cached.Object, "Snapshotting", "status", "phase")
				_ = unstructured.SetNestedField(cached.Object, snapQ, "status", "inProgressSnapshotID")
				_ = unstructured.SetNestedField(cached.Object, now.Add(time.Hour).Format(time.RFC3339), "status", "captureDeadline")
				_ = idx.Update(cached)
			}
			live := old.DeepCopy()
			live.SetUID("sm-replacement")
			_ = unstructured.SetNestedField(live.Object, "default/replacement-key", "spec", "logicalKey")
			_ = unstructured.SetNestedField(live.Object, snapQ, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(live.Object, snapN, "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(live.Object, "mk-bkt", "status", "previousSnapshotBucket")
			if err := dyn.Tracker().Update(hibernautGVR, live, "default"); err != nil {
				t.Fatal(err)
			}
			posts := countStatePosts(srv)
			c.markWorkloadStateNewSnapshotCommit(key, live.GetUID(), snapQ)
			c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
			c.reconcileWorkloads(ctx)
			if posts.Load() != 0 {
				t.Fatalf("cachedInProg=%v: expected 0 POSTs, got %d", cachedInProg, posts.Load())
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil || ws.LastSnapshotID != snapN || ws.HibernautUID != string(old.GetUID()) {
				t.Fatalf("cachedInProg=%v: expected A/N preserved under A's key, got ws=%+v err=%v", cachedInProg, ws, err)
			}
			if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.uid != "sm-replacement" || entry.snapshotID != snapQ {
				t.Fatalf("cachedInProg=%v: expected (B, Q) intent intact, got ok=%v entry=%+v", cachedInProg, ok, entry)
			}
			if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
				t.Fatalf("cachedInProg=%v: expected retry intact, got pending=%v due=%v", cachedInProg, pending, due)
			}
		}
	})

	t.Run("pending_commit_uid_mismatch_edge_cases_and_caller_retry_guards", func(t *testing.T) {
		const name, key = "pc-edge", "default/pc-edge"
		c, dyn, cli, _, old, _ := setup(t, name)
		var getMode atomic.Value
		getMode.Store("")
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			switch getMode.Load().(string) {
			case "503":
				return true, nil, apierrors.NewServiceUnavailable("busy")
			case "nil":
				return true, nil, nil
			case "not_found":
				return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
			case "live_b":
				rep := old.DeepCopy()
				rep.SetUID("sm-b")
				return true, rep, nil
			case "key_mismatch":
				cp := old.DeepCopy()
				_ = unstructured.SetNestedField(cp.Object, "default/other-key", "spec", "logicalKey")
				return true, cp, nil
			case "concurrent_other_uid":
				c.markWorkloadStateNewSnapshotCommit(key, "sm-b", snapR)
				return true, old.DeepCopy(), nil
			}
			return false, nil, nil
		})

		// 503 and nil never delete another UID's intent.
		for _, m := range []string{"503", "nil"} {
			getMode.Store(m)
			c.markWorkloadStateNewSnapshotCommit(key, "sm-b", snapQ)
			if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{}); err == nil {
				t.Fatalf("%s: expected error", m)
			}
			if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.uid != "sm-b" {
				t.Fatalf("%s: expected other-UID intent preserved, got ok=%v entry=%+v", m, ok, entry)
			}
		}

		// syncDyn == nil never deletes another UID's intent (zero-slot and slotted).
		cNoDyn := &Controller{gcsClient: cli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		for _, attempts := range []int64{0, 1} {
			cp := old.DeepCopy()
			_ = unstructured.SetNestedField(cp.Object, attempts, "status", "restoreAttempts")
			cNoDyn.markWorkloadStateNewSnapshotCommit(key, "sm-b", snapQ)
			if _, err := cNoDyn.syncWorkloadStateToGCSWithOptions(ctx, cp, key, workloadStateSyncOptions{}); err != nil {
				t.Fatalf("attempts=%d: %v", attempts, err)
			}
			if entry, ok := cNoDyn.getPendingNewSnapshotCommit(key); !ok || entry.uid != "sm-b" {
				t.Fatalf("attempts=%d: expected syncDyn=nil to keep other-UID intent, got ok=%v entry=%+v", attempts, ok, entry)
			}
		}

		// Live B deletes stale (A, Q).
		getMode.Store("live_b")
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{}); err != nil || !res.skipped {
			t.Fatalf("expected skip on live B, got res=%+v err=%v", res, err)
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected stale (A, Q) deleted when live is B")
		}

		// IsNotFound deletes (B, Q) and flags notFound.
		getMode.Store("not_found")
		c.markWorkloadStateNewSnapshotCommit(key, "sm-b", snapQ)
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{}); err != nil || !res.skipped || !res.notFound {
			t.Fatalf("expected notFound skip on NotFound, got res=%+v err=%v", res, err)
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected intent deleted on NotFound")
		}

		// Logical key mismatch deletes only when entry.uid != live.GetUID().
		getMode.Store("key_mismatch")
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, "", workloadStateSyncOptions{}); err != nil || !res.skipped {
			t.Fatalf("expected skip on key mismatch, got res=%+v err=%v", res, err)
		}
		if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.uid != old.GetUID() {
			t.Fatalf("expected same-UID intent retained on key mismatch, got ok=%v entry=%+v", ok, entry)
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-dead", snapQ)
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, "", workloadStateSyncOptions{}); err != nil || !res.skipped {
			t.Fatalf("expected skip on key mismatch, got res=%+v err=%v", res, err)
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected other-UID intent deleted on key mismatch")
		}

		// Newer concurrent other-UID entry defers without deleting.
		getMode.Store("concurrent_other_uid")
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{}); err != nil || !res.skipped {
			t.Fatalf("expected defer skip on concurrent other-UID intent, got res=%+v err=%v", res, err)
		}
		if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.uid != "sm-b" || entry.snapshotID != snapR {
			t.Fatalf("expected concurrent (sm-b, R) preserved, got ok=%v entry=%+v", ok, entry)
		}

		// Suspension and settled-suspension syncs keep retry when UID changes.
		for _, alreadyEvicted := range []bool{false, true} {
			sName := "pc-susp"
			if alreadyEvicted {
				sName = "pc-settled"
			}
			sKey := "default/" + sName
			sJob := makeRetryCarryKueueJob(sName, types.UID("uid-"+sName), true)
			sSM := old.DeepCopy()
			sSM.SetName(sName)
			sSM.SetUID(types.UID("sm-" + sName))
			sSM.SetOwnerReferences([]metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: sName, UID: sJob.UID, Controller: ptr.To(true),
			}})
			_ = unstructured.SetNestedField(sSM.Object, sName, "spec", "workloadName")
			_ = unstructured.SetNestedField(sSM.Object, sKey, "spec", "logicalKey")
			_ = unstructured.SetNestedField(sSM.Object, alreadyEvicted, "status", "kueueEvicted")
			sDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sSM, makeEvictedKueueWorkload(sName))
			sCtrl := &Controller{
				clientset: k8sfake.NewSimpleClientset(sJob), dynClient: sDyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			var suspended atomic.Bool
			sDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
					if ph, _, _ := unstructured.NestedString(cp.Object, "status", "phase"); ph == "Suspended" {
						suspended.Store(true)
						sCtrl.markWorkloadStateNewSnapshotCommit(sKey, "sm-b", snapQ)
						sCtrl.markWorkloadStateSyncRetry(sKey, now.Add(-time.Minute))
					}
				}
				return false, nil, nil
			})
			sDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == sName && suspended.Load() {
					rep := sSM.DeepCopy()
					rep.SetUID("sm-b")
					return true, rep, nil
				}
				return false, nil, nil
			})
			sCtrl.reconcileWorkloads(ctx)
			if !suspended.Load() {
				t.Fatalf("alreadyEvicted=%v: expected suspension update", alreadyEvicted)
			}
			if pending, _ := sCtrl.workloadStateSyncRetryState(sKey, now); !pending {
				t.Fatalf("alreadyEvicted=%v: expected replacement retry preserved", alreadyEvicted)
			}
		}

		// Stockout post-eviction sync keeps retry when UID changes.
		const soName, soKey = "pc-so", "default/pc-so"
		soSM := old.DeepCopy()
		soSM.SetName(soName)
		soSM.SetUID("sm-" + soName)
		_ = unstructured.SetNestedField(soSM.Object, soName, "spec", "workloadName")
		_ = unstructured.SetNestedField(soSM.Object, soKey, "spec", "logicalKey")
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
				soCtrl.markWorkloadStateNewSnapshotCommit(soKey, "sm-b", snapQ)
				soCtrl.markWorkloadStateSyncRetry(soKey, now.Add(-time.Minute))
			}
			return false, nil, nil
		})
		soDyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == soName && soSusp.Load() {
				rep := soSM.DeepCopy()
				rep.SetUID("sm-b")
				return true, rep, nil
			}
			return false, nil, nil
		})
		soCtrl.evictWorkloadOnStockout(ctx, soSM, desiredMigration{
			Namespace: "default", Name: soName, LogicalKey: soKey,
			WorkloadKind: workload.KindJob, WorkloadName: soName, OwnerAPIVer: "batch/v1", OwnerUID: "uid-" + soName,
			CrossCluster: true,
		}, nil, 5*time.Minute)
		if pending, _ := soCtrl.workloadStateSyncRetryState(soKey, now); !pending {
			t.Fatal("expected stockout post-eviction sync to preserve replacement retry")
		}
	})

	t.Run("peer_clear_persists_across_lagging_passes_and_clears_on_convergence", func(t *testing.T) {
		const name, key = "pc-clear", "default/pc-clear"
		c, dyn, cli, srv, old, idx := setup(t, name)
		cleared := old.DeepCopy()
		_ = unstructured.SetNestedField(cleared.Object, "", "status", "lastSnapshotID")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cleared, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, cleared, key, true, snapQ, snapN); err != nil {
			t.Fatal(err)
		}
		posts := countStatePosts(srv)
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapR)
		c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
		c.lastStateHeartbeat[key] = time.Time{}

		for pass := 1; pass <= 3; pass++ {
			c.reconcileWorkloads(ctx)
			after, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || after == nil || after.LastSnapshotID != "" || posts.Load() != 0 {
				t.Fatalf("pass %d: expected 0 POSTs and empty Last, got posts=%d ws=%+v err=%v", pass, posts.Load(), after, err)
			}
			if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
				t.Fatalf("pass %d: expected clean skip without retry error loop", pass)
			}
		}
		rec := &gang.Record{ID: "uid-" + name, Namespace: "default", Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "default", HibernautName: name, LogicalKey: key},
		}}
		c.passDesiredKeys = map[string]bool{key: true}
		if veto := c.gangStockoutDirtySiblingReason(ctx, rec, "default", "leader", nil); veto != "" {
			t.Fatalf("expected peer-clear skip not to veto stockout, got %q", veto)
		}

		// Inconclusive GET (503 / nil) backs off without writing stale N.
		var failMode atomic.Value
		failMode.Store("503")
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			switch failMode.Load().(string) {
			case "503":
				return true, nil, apierrors.NewServiceUnavailable("busy")
			case "nil":
				return true, nil, nil
			}
			return false, nil, nil
		})
		for _, m := range []string{"503", "nil"} {
			failMode.Store(m)
			c.clearWorkloadStateSyncRetry(key)
			c.reconcileWorkloads(ctx)
			if posts.Load() != 0 {
				t.Fatalf("%s: expected 0 POSTs, got %d", m, posts.Load())
			}
			if pending, due := c.workloadStateSyncRetryState(key, now); !pending || due {
				t.Fatalf("%s: expected retry backoff, got pending=%v due=%v", m, pending, due)
			}
		}
		failMode.Store("")
		c.clearWorkloadStateSyncRetry(key)

		// After transient GET errors clear, a lagging cache still skips without
		// advancing the heartbeat or leaving a retry behind.
		c.reconcileWorkloads(ctx)
		if after, err := cli.LoadWorkloadState(ctx, key); err != nil || after == nil || after.LastSnapshotID != "" || posts.Load() != 0 {
			t.Fatalf("expected lagging cache to keep empty Last with 0 POSTs, got posts=%d ws=%+v err=%v", posts.Load(), after, err)
		}
		if !c.lastStateHeartbeat[key].IsZero() {
			t.Fatalf("expected heartbeat not advanced on skipped sync, got %v", c.lastStateHeartbeat[key])
		}
		if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
			t.Fatal("expected clean skip to leave no pending retry")
		}

		// Cache convergence to empty Last avoids heartbeat GETs and writes.
		if err := idx.Update(cleared); err != nil {
			t.Fatal(err)
		}
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 || countHibernautGets(dyn) != 0 {
			t.Fatalf("expected 0 POSTs and 0 GETs once cache converged to empty Last, got posts=%d gets=%d", posts.Load(), countHibernautGets(dyn))
		}

		// Slot-block peer clear skips and a verified follow-up still skips until
		// live re-selects N.
		slotted := old.DeepCopy()
		_ = unstructured.SetNestedField(slotted.Object, int64(1), "status", "restoreAttempts")
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, slotted, key, workloadStateSyncOptions{}); err != nil || !res.skipped || posts.Load() != 0 {
			t.Fatalf("expected slot-block peer clear skip with 0 POSTs, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{verifyLiveSelection: true}); err != nil || !res.skipped || posts.Load() != 0 {
			t.Fatalf("expected verified follow-up skip while live Last is empty, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, old, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{verifyLiveSelection: true}); err != nil || res.skipped {
			t.Fatalf("expected verified sync after live re-selected N, got res=%+v err=%v", res, err)
		}
		if after, err := cli.LoadWorkloadState(ctx, key); err != nil || after == nil || after.LastSnapshotID != snapN {
			t.Fatalf("expected stored LastSnapshotID=%s after live re-selection, got ws=%+v err=%v", snapN, after, err)
		}

		// Prune still retains matching-UID pending commits and drops absent or mismatched ones.
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
		c.markWorkloadStateNewSnapshotCommit("default/absent", "u-gone", snapN)
		c.pruneHydrationBackoff(map[string]bool{})
		if _, keep := c.getPendingNewSnapshotCommit(key); !keep {
			t.Fatal("expected prune to keep matching-UID pending commit")
		}
		if _, absent := c.getPendingNewSnapshotCommit("default/absent"); absent {
			t.Fatal("expected prune to drop absent pending commit")
		}
		c.markWorkloadStateNewSnapshotCommit(key, "sm-other", snapN)
		c.pruneHydrationBackoff(map[string]bool{})
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected prune to drop UID-mismatched pending commit")
		}
	})
}

func TestPhaseOnlyCarryOnCollisionAndWatchdogRollback(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("cb-0", time.Unix(1797024100, 0))
	snapN := workload.FormatShardedSnapshotID("cb-0", time.Unix(1797024200, 0))
	snapQ := workload.FormatShardedSnapshotID("cb-0", time.Unix(1797024300, 0))

	t.Run("workload_key_collision_only_when_charge_sig_unchanged", func(t *testing.T) {
		for _, mutateCharge := range []bool{false, true} {
			name := "cb-col-same"
			if mutateCharge {
				name = "cb-col-diff"
			}
			key := "default/" + name
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
				},
				"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "restoreInterruptions": int64(1),
					"lastTransitionTime": now.Add(-50 * time.Second).Format(time.RFC3339),
				},
			}}
			p1 := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default", UID: "u1", Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name}},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			}
			p2 := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p2", Namespace: "default", UID: "u2", Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name}},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			if mutateCharge {
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
						_ = unstructured.SetNestedField(cp.Object, int64(2), "status", "restoreAttempts")
						return true, cp, nil
					}
					return false, nil, nil
				})
			}
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(p1, p2), dynClient: dyn,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			out := c.reconcileWorkloadKeyCollision(ctx, sm, desiredMigration{Namespace: "default", Name: name, LogicalKey: key})
			if col, _, _ := unstructured.NestedBool(out.Object, "status", "collision"); !col {
				t.Fatalf("mutateCharge=%v: expected collision status update", mutateCharge)
			}
			_, _, pre, hasPre := c.snapshotSuppressionEntries(key)
			if mutateCharge {
				if hasPre {
					t.Fatalf("expected no carry when raw charge signature changed, got %+v", pre)
				}
			} else if !hasPre || !pre.ts.Equal(now.Add(-50*time.Second)) {
				t.Fatalf("expected carry at T-50s on collision, got hasPre=%v pre=%+v", hasPre, pre)
			}
		}
	})

	t.Run("watchdog_rollback_only_when_charge_sig_unchanged", func(t *testing.T) {
		for _, mode := range []string{"unchanged", "promote_prev", "clear_last"} {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			name := "cb-wd-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			if mode == "unchanged" {
				if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
					HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
					LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", Phase: "Resumed",
					UpdatedAt: now.Add(-10 * time.Second),
					Ext:       &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion, ResetEpoch: 3},
				}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			status := map[string]any{
				"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt":    now.Add(-10 * time.Minute).Format(time.RFC3339),
				"inProgressSnapshotID":     snapQ,
				"inProgressSnapshotBucket": "mk-bkt",
				"containerName":            "trainer", "restoreInterruptions": int64(1),
				"lastTransitionTime": now.Add(-50 * time.Second).Format(time.RFC3339),
				"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
			}
			if mode == "promote_prev" || mode == "clear_last" {
				status["lastSnapshotCreatedAt"] = now.Add(-2 * time.Hour).Format(time.RFC3339)
			}
			if mode == "promote_prev" {
				status["previousSnapshotID"] = snapP
				status["previousSnapshotBucket"] = "mk-bkt"
				status["previousSnapshotCreatedAt"] = now.Add(-10 * time.Minute).Format(time.RFC3339)
				status["restoreTargetSnapshotID"] = snapP
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
				},
				"spec":   map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key, "fallbackPolicy": workload.FallbackFail},
				"status": status,
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var statusUpdated atomic.Bool
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					statusUpdated.Store(true)
				}
				return false, nil, nil
			})
			srv.setFault(func(r *http.Request, _, obj string) int {
				if statusUpdated.Load() && r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
					return http.StatusServiceUnavailable
				}
				return 0
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour,
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, FallbackPolicy: workload.FallbackFail}
			out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
			c.WaitAsyncDeletes()
			if !statusUpdated.Load() {
				t.Fatalf("%s: expected watchdog rollback status update", mode)
			}
			_, _, pre, hasPre := c.snapshotSuppressionEntries(key)
			if mode == "unchanged" {
				if !hasPre || !pre.ts.Equal(now.Add(-50*time.Second)) {
					t.Fatalf("expected carry at T-50s after rollback sync 503, got hasPre=%v pre=%+v", hasPre, pre)
				}
				srv.setFault(nil)
				if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, out, key, workloadStateSyncOptions{}); err != nil {
					t.Fatal(err)
				}
				ws, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.HibernautUID != "B" || ws.Phase != "Resumed" || len(ws.Ext.Slots) != 0 {
					t.Fatalf("expected B/Resumed preserved on retry, got ws=%+v err=%v", ws, err)
				}
			} else if hasPre {
				t.Fatalf("%s: expected no carry when rollback changed raw charge signature, got %+v", mode, pre)
			}
		}
	})
}
