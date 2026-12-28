// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"k8s.io/apimachinery/pkg/api/resource"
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

func TestDelayedWriterSuppressionAndCASRace(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC)
	hmacKey := []byte("controller-delay-hmac-0123456789")
	snap1 := workload.FormatShardedSnapshotID("dl-job-0", time.Unix(1797002100, 0))

	makeSMA := func(name, key, hydratedEpoch string, now time.Time) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-cluster-a",
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: hydratedEpoch},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "owner-a", "controller": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindJob, "workloadName": name,
				"logicalKey": key, "fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreAttempts":        int64(4),
				"lastTransitionTime":     now.Add(-5 * time.Minute).Format(time.RFC3339),
				"lastRestoreFailureTime": now.Add(-5 * time.Minute).Format(time.RFC3339),
			},
		}}
	}

	t.Run("two_consecutive_delayed_syncs_skip_put_and_preserve_b", func(t *testing.T) {
		now := baseNow
		gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		gcsCli.RetryMaxAttempts = 1
		gcsCli.SetManifestHMACKey(hmacKey, true)
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")

		const key = "default/delayed-two"
		bUpdated := now.Add(-10 * time.Second).UTC()
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "delayed-two",
			HibernautUID: "sm-cluster-b", OwnerUID: "owner-b", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: bUpdated,
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smA := makeSMA("delayed-two", key, "1", now)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smA)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		var statePosts atomic.Int32
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				statePosts.Add(1)
			}
			return 0
		})
		wantSig := workloadStateSlotSignature(smA, now)
		for i := 1; i <= 2; i++ {
			res, err := c.syncWorkloadStateToGCSWithOptions(ctx, smA, key, workloadStateSyncOptions{})
			if err != nil {
				t.Fatalf("sync #%d: %v", i, err)
			}
			if res.skipped || res.epochSuperseded || !res.signed || res.syncedSlotSig != wantSig {
				t.Fatalf("sync #%d: expected confirmed suppression with syncedSlotSig=%q, got %+v", i, wantSig, res)
			}
			ws, err := gcsCli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil || ws.Ext == nil {
				t.Fatalf("sync #%d load: ws=%+v err=%v", i, ws, err)
			}
			if ws.HibernautUID != "sm-cluster-b" || ws.OwnerUID != "owner-b" || ws.Phase != "Resumed" ||
				!ws.UpdatedAt.Equal(bUpdated) || ws.Ext.ResetEpoch != 3 || len(ws.Ext.Slots) != 0 {
				t.Fatalf("sync #%d: stale writer altered B's state: %+v ext=%+v", i, ws, ws.Ext)
			}
			now = now.Add(30 * time.Minute)
		}
		if statePosts.Load() != 0 {
			t.Fatalf("expected 0 GCS writes for suppressed empty delayed syncs, got %d", statePosts.Load())
		}

		// Surviving SecurityFingerprintMismatch merges only that slot while keeping B's identity.
		smSec := smA.DeepCopy()
		_ = unstructured.SetNestedField(smSec.Object, workload.EventReasonSecurityFingerprintMismatch, "status", "failureReason")
		_ = unstructured.SetNestedField(smSec.Object, snap1, "status", "exhaustedSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smSec, metav1.UpdateOptions{})
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, smSec, key, workloadStateSyncOptions{}); err != nil {
			t.Fatalf("security sync: %v", err)
		}
		wsSec, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || wsSec == nil || wsSec.Ext == nil {
			t.Fatalf("load security state: ws=%+v err=%v", wsSec, err)
		}
		if wsSec.HibernautUID != "sm-cluster-b" || wsSec.OwnerUID != "owner-b" || wsSec.Phase != "Resumed" || !wsSec.UpdatedAt.Equal(bUpdated) {
			t.Fatalf("security sync overwrote B's identity/metadata: %+v", wsSec)
		}
		if slot, ok := wsSec.Ext.FindSlot(snap1, "mk-bkt"); !ok || !slot.Exhausted || slot.Reason != gcsstore.WorkloadStateReasonSecurityFingerprintMismatch {
			t.Fatalf("expected SecurityFingerprintMismatch slot merged, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("concurrent_cas_race_against_b_reset", func(t *testing.T) {
		now := baseNow
		gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		gcsCli.RetryMaxAttempts = 1
		gcsCli.SetManifestHMACKey(hmacKey, true)
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")

		const key = "default/delayed-race"
		base := gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "delayed-race",
			HibernautUID: "sm-cluster-a", OwnerUID: "owner-a", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
			UpdatedAt: now.Add(-time.Minute), Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 2},
		}
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, base, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smA := makeSMA("delayed-race", key, "2", now)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smA)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		bUpdated := now.Add(-time.Second).UTC()
		var raced atomic.Bool
		var inBWrite atomic.Bool
		var aPostsAfterRace atomic.Int32
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method != http.MethodPost || !strings.HasSuffix(obj, "state.json") {
				return 0
			}
			if raced.CompareAndSwap(false, true) {
				inBWrite.Store(true)
				b := base
				b.HibernautUID, b.OwnerUID, b.Phase, b.UpdatedAt = "sm-cluster-b", "owner-b", "Resumed", bUpdated
				b.Ext = &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 2}
				if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, b, gcsstore.WorkloadStateSaveOptions{
					BumpResetEpoch: true, ResetSnapshotID: snap1, ResetSnapshotBucket: "mk-bkt",
				}); err != nil {
					t.Errorf("B reset: %v", err)
				}
				inBWrite.Store(false)
				return http.StatusPreconditionFailed
			}
			if !inBWrite.Load() {
				aPostsAfterRace.Add(1)
			}
			return 0
		})
		res1, err := c.syncWorkloadStateToGCSWithOptions(ctx, smA, key, workloadStateSyncOptions{})
		if err != nil || !raced.Load() || !res1.epochSuperseded {
			t.Fatalf("expected CAS race with epochSuperseded=true, got raced=%v res=%+v err=%v", raced.Load(), res1, err)
		}
		now = now.Add(30 * time.Minute)
		res2, err := c.syncWorkloadStateToGCSWithOptions(ctx, smA, key, workloadStateSyncOptions{})
		if err != nil || res2.epochSuperseded || res2.skipped || res2.syncedSlotSig == "" {
			t.Fatalf("expected second sync confirmed suppressed with cached sig, got res=%+v err=%v", res2, err)
		}
		if aPostsAfterRace.Load() != 0 {
			t.Fatalf("expected 0 stale writes from A after B's reset, got %d", aPostsAfterRace.Load())
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load: ws=%+v err=%v", ws, err)
		}
		if ws.HibernautUID != "sm-cluster-b" || ws.OwnerUID != "owner-b" || ws.Phase != "Resumed" ||
			!ws.UpdatedAt.Equal(bUpdated) || ws.Ext.ResetEpoch != 3 || len(ws.Ext.Slots) != 0 {
			t.Fatalf("expected B's state preserved after CAS race, got %+v ext=%+v", ws, ws.Ext)
		}
	})
}

func TestWatchdogPromotionRetryPreservesNewSnapshotCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 16, 10, 0, 0, time.UTC)
	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey([]byte("controller-wd-hmac-0123456789012"), true)

	snap1 := workload.FormatShardedSnapshotID("wd-job-0", time.Unix(1797002200, 0))
	snap2 := workload.FormatShardedSnapshotID("wd-job-0", time.Unix(1797002300, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap2, "trainer")

	const key = "default/wd-retry"
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "wd-retry",
		HibernautUID: "sm-old-a", ContainerName: "trainer",
		LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
		UpdatedAt: now.Add(-30 * time.Second),
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 2,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	smB := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": "wd-retry", "namespace": "default", "uid": "sm-new-b"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "wd-retry", "logicalKey": key},
		"status": map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
			"inProgressSnapshotID": snap2, "inProgressSnapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreAttempts": int64(2), "lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
			"captureDeadline": now.Add(-45 * time.Second).Format(time.RFC3339),
		},
	}}
	dynB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smB)
	cB := &Controller{
		clientset: k8sfake.NewSimpleClientset(), dynClient: dynB, gcsClient: gcsCli,
		localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
	}
	fakeGCS.setFault(func(r *http.Request, _, obj string) int {
		if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
			return http.StatusServiceUnavailable
		}
		return 0
	})
	dm := desiredMigration{Namespace: "default", Name: "wd-retry", LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: "wd-retry", CrossCluster: true}
	out := cB.reconcileInterruptedOrSupersededSnapshots(ctx, smB, dm)
	if pending, _ := cB.workloadStateSyncRetryState(key, now); !pending {
		t.Fatal("expected retry marked after watchdog promotion PUT 503")
	}
	fakeGCS.setFault(nil)

	// Retry without explicit newSnapshotCommit must consume pending intent and bump 2 -> 3.
	if _, err := cB.syncWorkloadStateToGCSWithOptions(ctx, out, key, workloadStateSyncOptions{}); err != nil {
		t.Fatalf("retry sync: %v", err)
	}
	// Second heartbeat must keep epoch at 3 (not bump again).
	now = now.Add(30 * time.Minute)
	if _, err := cB.syncWorkloadStateToGCSWithOptions(ctx, out, key, workloadStateSyncOptions{}); err != nil {
		t.Fatalf("heartbeat sync: %v", err)
	}
	ws, err := gcsCli.LoadWorkloadState(ctx, key)
	if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 3 || ws.LastSnapshotID != snap2 {
		t.Fatalf("expected epoch bumped once to 3 on snap2, got ws=%+v err=%v", ws, err)
	}
	if entry, ok := cB.getPendingNewSnapshotCommit(key); ok {
		t.Fatalf("expected pending commit intent cleared after successful save, got %+v", entry)
	}

	// Old cluster A's delayed 4 attempts on snap1 (hydrated at epoch 2) must be dropped.
	smA := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{
			"name": "wd-retry", "namespace": "default", "uid": "sm-old-a",
			"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
		},
		"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": "wd-retry", "logicalKey": key},
		"status": map[string]any{
			"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
			"containerName": "trainer", "crossCluster": true,
			"restoreAttempts":        int64(4),
			"lastTransitionTime":     now.Add(-40 * time.Minute).Format(time.RFC3339),
			"lastRestoreFailureTime": now.Add(-40 * time.Minute).Format(time.RFC3339),
		},
	}}
	dynA := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smA)
	cA := &Controller{
		clientset: k8sfake.NewSimpleClientset(), dynClient: dynA, gcsClient: gcsCli,
		localBucket: "mk-bkt", nowFn: func() time.Time { return now.Add(time.Minute) }, log: logr.Discard(),
	}
	if err := cA.syncWorkloadStateToGCS(ctx, smA, key); err != nil {
		t.Fatalf("old cluster delayed sync: %v", err)
	}
	wsAfter, err := gcsCli.LoadWorkloadState(ctx, key)
	if err != nil || wsAfter == nil || wsAfter.Ext == nil {
		t.Fatalf("load after delayed A: ws=%+v err=%v", wsAfter, err)
	}
	if wsAfter.HibernautUID != "sm-new-b" || wsAfter.LastSnapshotID != snap2 {
		t.Fatalf("expected B's state preserved, got %+v", wsAfter)
	}
	if slot, ok := wsAfter.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 1 {
		t.Fatalf("expected old cluster's delayed 4 attempts dropped (kept 1), got ok=%v slot=%+v", ok, slot)
	}

	// Stale pre-promotion view (inProgressSnapshotID == entry.snapshotID) retains
	// pending intent; genuine mismatch and pruneHydrationBackoff on absent CR clear it.
	smM1 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": "m1", "namespace": "default", "uid": "u1"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "m1", "logicalKey": "default/m1"},
		"status": map[string]any{
			"phase": "Snapshotting", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
			"inProgressSnapshotID": snap2, "containerName": "trainer",
		},
	}}
	if _, err := cB.dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, smM1, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	cB.markWorkloadStateNewSnapshotCommit("default/m1", "u1", snap2)
	if res, err := cB.syncWorkloadStateToGCSWithOptions(ctx, smM1, "default/m1", workloadStateSyncOptions{}); err != nil || !res.skipped {
		t.Fatalf("expected stale pre-promotion view to defer sync, got res=%+v err=%v", res, err)
	}
	if entry, ok := cB.getPendingNewSnapshotCommit("default/m1"); !ok || entry.uid != "u1" || entry.snapshotID != snap2 {
		t.Fatalf("expected stale pre-promotion view to retain pending commit intent, got ok=%v entry=%+v", ok, entry)
	}
	smM1Mismatch := smM1.DeepCopy()
	_ = unstructured.SetNestedField(smM1Mismatch.Object, "Migrating", "status", "phase")
	_ = unstructured.SetNestedField(smM1Mismatch.Object, "", "status", "inProgressSnapshotID")
	if _, err := cB.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smM1Mismatch, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if res, err := cB.syncWorkloadStateToGCSWithOptions(ctx, smM1Mismatch, "default/m1", workloadStateSyncOptions{}); err != nil || res.skipped {
		t.Fatalf("expected mismatched snapshot sync to proceed, got res=%+v err=%v", res, err)
	}
	if entry, ok := cB.getPendingNewSnapshotCommit("default/m1"); ok {
		t.Fatalf("expected snapshot mismatch to clear pending commit intent, got %+v", entry)
	}
	cB.markWorkloadStateNewSnapshotCommit("default/m2", "u2", "s2")
	cB.pruneHydrationBackoff(map[string]bool{})
	if entry, ok := cB.getPendingNewSnapshotCommit("default/m2"); ok {
		t.Fatalf("expected pruneHydrationBackoff to drop inactive pending commit intent, got %+v", entry)
	}

	// CAS keeping a newer owner's LastSnapshotID retains pending intent without returning an error.
	t.Run("cas_keeps_other_snapshot_retains_intent_without_error", func(t *testing.T) {
		const casKey = "default/wd-cas-keep"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: casKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "wd-cas-keep",
			HibernautUID: "sm-newer", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
			PreemptionCount: 10, UpdatedAt: now.Add(time.Hour),
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 5},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smC := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "wd-cas-keep", "namespace": "default", "uid": "sm-c"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "wd-cas-keep", "logicalKey": casKey},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap2, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
			},
		}}
		dynC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smC)
		cC := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynC, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		cC.markWorkloadStateNewSnapshotCommit(casKey, "sm-c", snap2)
		if _, err := cC.syncWorkloadStateToGCSWithOptions(ctx, smC, casKey, workloadStateSyncOptions{}); err != nil {
			t.Fatalf("expected nil error when CAS keeps newer snapshot, got %v", err)
		}
		if entry, ok := cC.getPendingNewSnapshotCommit(casKey); !ok || entry.snapshotID != snap2 {
			t.Fatalf("expected pending commit intent retained when CAS kept %s, got ok=%v entry=%+v", snap1, ok, entry)
		}
	})

	// Retained zero-counter LWS worker with failed watchdog promotion survives a full
	// reconcileWorkloads pass, vetoes stockout during backoff, and bumps epoch 2 -> 3 on retry.
	t.Run("retained_lws_worker_survives_reconcile_and_gc_preserve", func(t *testing.T) {
		const wKey = "default/lws-w1"
		tnow := now
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: wKey, Namespace: "default", WorkloadKind: workload.KindStatefulSet, WorkloadName: "lws-g-0",
			HibernautUID: "sm-lws-w1", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: tnow.Add(-time.Minute),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 2},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		wSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "lws-w1", "namespace": "default", "uid": "sm-lws-w1",
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": workload.KindLWS,
					"name": "lws-g", "uid": "uid-lws", "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindStatefulSet, "workloadName": "lws-g-0", "logicalKey": wKey},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap2, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
			},
		}}
		dynW := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), wSM)
		cW := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynW, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return tnow }, log: logr.Discard(),
		}
		cW.markWorkloadStateNewSnapshotCommit(wKey, "sm-lws-w1", snap2)
		cW.markWorkloadStateSyncRetry(wKey, tnow)
		cW.recordSuppressedStateSlot(wKey, "sm-lws-w1", 1, "sig-keep", 2)

		// Full reconcileWorkloads pass (lws-w1 absent from desired) must retain intent, retry, and suppression.
		cW.reconcileWorkloads(ctx)
		if _, ok := cW.getPendingNewSnapshotCommit(wKey); !ok {
			t.Fatal("expected pending commit intent retained for live LWS worker after reconcileWorkloads")
		}
		if !cW.matchSuppressedStateSlot(wKey, "sm-lws-w1", 1, "sig-keep", 2) {
			t.Fatal("expected suppressedStateSlot retained for matching-UID live CR")
		}
		rec := &gang.Record{
			ID: "uid-lws", Namespace: "default",
			Members: map[int]*gang.MemberRecord{1: {Index: 1, Namespace: "default", HibernautName: "lws-w1", LogicalKey: wKey}},
		}
		cW.passDesiredKeys = map[string]bool{"default/leader": true}
		if reason := cW.gangStockoutDirtySiblingReason(ctx, rec, "default", "leader", nil); reason == "" {
			t.Fatal("expected retained zero-counter worker to veto stockout while retry is in backoff")
		}
		tnow = tnow.Add(workloadStateSyncRetryDelay + time.Second)
		if reason := cW.gangStockoutDirtySiblingReason(ctx, rec, "default", "leader", nil); reason != "" {
			t.Fatalf("expected due retained worker to inline-sync cleanly, got veto: %s", reason)
		}
		wsW, err := gcsCli.LoadWorkloadState(ctx, wKey)
		if err != nil || wsW == nil || wsW.Ext == nil || wsW.LastSnapshotID != snap2 || wsW.Ext.ResetEpoch != 3 {
			t.Fatalf("expected retained worker retry to bump epoch 2 -> 3 on %s, got ws=%+v err=%v", snap2, wsW, err)
		}

		// Deleting CR preserved by GC during reconcileWorkloads consumes pending commit
		// (because pruning runs after GC) and clears stateSyncRetryAt on success.
		const gcKey = "default/lws-gc"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: gcKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "lws-gc",
			HibernautUID: "sm-lws-gc", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: tnow.Add(-time.Minute),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 2},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		gcSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "lws-gc", "namespace": "default", "uid": "sm-lws-gc",
				"finalizers": []any{gcFinalizer},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": "lws-gc", "logicalKey": gcKey},
			"status": map[string]any{
				"phase": "Suspended", "lastSnapshotID": snap2, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
			},
		}}
		dt := metav1.NewTime(tnow)
		gcSM.SetDeletionTimestamp(&dt)
		dynGC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), gcSM)
		cGC := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynGC, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return tnow }, log: logr.Discard(),
		}
		cGC.markWorkloadStateNewSnapshotCommit(gcKey, "sm-lws-gc", snap2)
		cGC.markWorkloadStateSyncRetry(gcKey, tnow)
		cGC.reconcileWorkloads(ctx)
		wsGC, err := gcsCli.LoadWorkloadState(ctx, gcKey)
		if err != nil || wsGC == nil || wsGC.Ext == nil || wsGC.LastSnapshotID != snap2 || wsGC.Ext.ResetEpoch != 3 {
			t.Fatalf("expected GC preserve sync to bump epoch 2 -> 3 on %s, got ws=%+v err=%v", snap2, wsGC, err)
		}
		if pending, _ := cGC.workloadStateSyncRetryState(gcKey, tnow); pending {
			t.Fatal("expected GC preserve success to clear stateSyncRetryAt")
		}

		// UID mismatch drops pending commit and suppression while keeping retry;
		// unsynced informerGen > 0 retains entries with 0 live RPCs.
		cW.markWorkloadStateNewSnapshotCommit(wKey, "sm-stale-uid", snap2)
		cW.recordSuppressedStateSlot(wKey, "sm-stale-uid", 1, "sig-old", 2)
		cW.markWorkloadStateSyncRetry(wKey, tnow)
		cW.informerGen.Store(1)
		dynW.ClearActions()
		cW.pruneHydrationBackoff(map[string]bool{})
		if len(dynW.Actions()) != 0 {
			t.Fatalf("expected 0 RPCs when informerGen > 0 and cache unsynced, got %d", len(dynW.Actions()))
		}
		if _, ok := cW.getPendingNewSnapshotCommit(wKey); !ok {
			t.Fatal("expected unsynced informerGen > 0 to retain pending commit")
		}
		cW.informerGen.Store(0)
		cW.pruneHydrationBackoff(map[string]bool{})
		if _, ok := cW.getPendingNewSnapshotCommit(wKey); ok {
			t.Fatal("expected UID mismatch to drop pending commit")
		}
		if cW.matchSuppressedStateSlot(wKey, "sm-stale-uid", 1, "sig-old", 2) {
			t.Fatal("expected UID mismatch to drop suppressedStateSlot")
		}
		if pending, _ := cW.workloadStateSyncRetryState(wKey, tnow); !pending {
			t.Fatal("expected stateSyncRetryAt retained while CR still exists")
		}
	})
}

func TestImplicitRollbackExpiryAndWatchdogRollbackFailClosed(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 16, 20, 0, 0, time.UTC)
	hmacKey := []byte("controller-rb-fc-hmac-0123456789")
	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)

	snapP := workload.FormatShardedSnapshotID("rb-fc-0", time.Unix(1797002400, 0))
	snapN := workload.FormatShardedSnapshotID("rb-fc-0", time.Unix(1797002500, 0))
	snapMissing := workload.FormatShardedSnapshotID("rb-fc-0", time.Unix(1797002600, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapP, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapN, "trainer")

	for _, mode := range []string{
		"status_503", "status_nil", "status_conflicts",
		"phase_drift", "restoring_phase_drift", "snap_drift", "bucket_drift", "uid_drift",
		"baseline_503", "baseline_nil", "baseline_retry_drift",
	} {
		t.Run("implicit_rollback_"+mode, func(t *testing.T) {
			name := "rb-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				LastSnapshotID: snapMissing, SnapshotBucket: "mk-bkt",
				PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
				Phase: "Migrating", UpdatedAt: now,
				Ext: &gcsstore.WorkloadStateExt{
					V: 2, ResetEpoch: 1,
					Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 2, Interruptions: 1, PostRestoreCrashCount: 1}},
				},
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)}}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: name + "-0", Namespace: "default",
					Labels: map[string]string{labelEnabled: "true", "job-name": name},
					Annotations: map[string]string{
						workload.AnnotationFallbackPolicy: workload.FallbackFail,
						workload.AnnotationCrossCluster:   "true",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: name, UID: job.UID,
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name: "trainer", Image: "img:v1", Command: []string{"python", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			}
			raw, _ := json.Marshal(pod)
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"annotations": map[string]any{
						workload.AnnotationHydratedRestoreSnapshot: snapMissing,
						workload.AnnotationHydratedRestoreAttempts: "3",
					},
				},
				"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key, "fallbackPolicy": workload.FallbackFail},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapMissing, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"restoreAttempts": int64(4), "restoreInterruptions": int64(5), "postRestoreCrashCount": int64(2),
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			mutateTracker := func(fn func(*unstructured.Unstructured)) {
				obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
				cp := obj.(*unstructured.Unstructured).DeepCopy()
				fn(cp)
				_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
			}
			var failBaseline atomic.Bool
			failBaseline.Store(true)
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					switch mode {
					case "restoring_phase_drift":
						cur := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
						ph, _, _ := unstructured.NestedString(cur.Object, "status", "phase")
						if ph == "Migrating" {
							mutateTracker(func(u *unstructured.Unstructured) {
								_ = unstructured.SetNestedField(u.Object, "Restoring", "status", "phase")
								_ = unstructured.SetNestedField(u.Object, snapMissing, "status", "activeRestoreSnapshotID")
							})
							return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
						}
					case "status_503":
						return true, nil, apierrors.NewServiceUnavailable("boom")
					case "status_nil":
						return true, nil, nil
					case "status_conflicts":
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					case "phase_drift":
						mutateTracker(func(u *unstructured.Unstructured) {
							_ = unstructured.SetNestedField(u.Object, "Snapshotting", "status", "phase")
						})
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					case "snap_drift":
						mutateTracker(func(u *unstructured.Unstructured) {
							_ = unstructured.SetNestedField(u.Object, snapN, "status", "lastSnapshotID")
						})
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					case "bucket_drift":
						mutateTracker(func(u *unstructured.Unstructured) {
							_ = unstructured.SetNestedField(u.Object, "other-bkt", "status", "previousSnapshotBucket")
						})
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					case "uid_drift":
						mutateTracker(func(u *unstructured.Unstructured) { u.SetUID("sm-replaced") })
						return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
					}
					return false, nil, nil
				}
				switch mode {
				case "baseline_503":
					if failBaseline.Load() {
						return true, nil, apierrors.NewServiceUnavailable("baseline boom")
					}
				case "baseline_nil":
					return true, nil, nil
				case "baseline_retry_drift":
					mutateTracker(func(u *unstructured.Unstructured) {
						_ = unstructured.SetNestedField(u.Object, "other-bkt", "status", "previousSnapshotBucket")
					})
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				}
				return false, nil, nil
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli,
				localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("expected HTTP 500 rejection (no restore-from P), got allowed=%v result=%+v", resp.Allowed, resp.Result)
			}
			if mode == "baseline_503" {
				resp2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
				live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				rt, _, _ := unstructured.NestedString(live.Object, "status", "restoreTargetSnapshotID")
				if resp2.Allowed || resp2.Result == nil || resp2.Result.Code != http.StatusInternalServerError || rt != "" {
					t.Fatalf("second admission during baseline 503: allowed=%v result=%+v rt=%q anns=%v", resp2.Allowed, resp2.Result, rt, live.GetAnnotations())
				}
				failBaseline.Store(false)
				resp3 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
				live3, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
				rt3, _, _ := unstructured.NestedString(live3.Object, "status", "restoreTargetSnapshotID")
				if !resp3.Allowed || rt3 != snapP ||
					live3.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
					live3.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
					t.Fatalf("recovery admission failed: allowed=%v result=%+v rt=%q anns=%v", resp3.Allowed, resp3.Result, rt3, live3.GetAnnotations())
				}
			}
		})
	}

	t.Run("implicit_rollback_restoring_lease_and_409_redo_and_fallback_baseline", func(t *testing.T) {
		makeJobPod := func(name string) (*batchv1.Job, []byte) {
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)}}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: name + "-0", Namespace: "default",
					Labels: map[string]string{labelEnabled: "true", "job-name": name},
					Annotations: map[string]string{
						workload.AnnotationFallbackPolicy: workload.FallbackFail,
						workload.AnnotationCrossCluster:   "true",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: name, UID: job.UID,
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name: "trainer", Image: "img:v1", Command: []string{"python", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			}
			raw, _ := json.Marshal(pod)
			return job, raw
		}

		// Attempt-0 Restoring from a dead Pod's stale lease is allowed, and a 409
		// on UpdateStatus that clears P's baseline redoes both baseline and status.
		const name = "rb-restoring-ok"
		const key = "default/" + name
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			LastSnapshotID: snapMissing, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Restoring", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 2}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key, "fallbackPolicy": workload.FallbackFail},
			"status": map[string]any{
				"phase": "Restoring", "lastSnapshotID": snapMissing, "snapshotBucket": "mk-bkt",
				"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
				"activeRestoreSnapshotID": snapMissing,
				"activeRestoreStartedAt":  now.Add(-20 * time.Minute).Format(time.RFC3339),
				"containerName":           "trainer", "crossCluster": true,
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var clearedOnce atomic.Bool
		var metaWrites atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "" {
				metaWrites.Add(1)
				return false, nil, nil
			}
			if a.GetSubresource() == "status" && clearedOnce.CompareAndSwap(false, true) {
				obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
				cp := obj.(*unstructured.Unstructured).DeepCopy()
				cp.SetAnnotations(nil)
				_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
			}
			return false, nil, nil
		})
		job, raw := makeJobPod(name)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if !resp.Allowed || metaWrites.Load() < 2 ||
			live.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			live.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected attempt-0 Restoring allowed after 409 baseline redo, got allowed=%v result=%+v metaWrites=%d anns=%v",
				resp.Allowed, resp.Result, metaWrites.Load(), live.GetAnnotations())
		}

		// validatePromotedSnapshotForBaseline rejects Restoring and non-empty inProgressSnapshotID.
		prom := &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"uid": "u1"},
			"status":   map[string]any{"phase": "Restoring", "lastSnapshotID": snapP, "snapshotBucket": "mk-bkt"},
		}}
		if err := validatePromotedSnapshotForBaseline("default", "p", snapP, "mk-bkt", captureRollbackDecisionState(prom))(prom); err == nil {
			t.Fatal("expected validatePromotedSnapshotForBaseline to reject Restoring")
		}
		_ = unstructured.SetNestedField(prom.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(prom.Object, snapN, "status", "inProgressSnapshotID")
		if err := validatePromotedSnapshotForBaseline("default", "p", snapP, "mk-bkt", captureRollbackDecisionState(prom))(prom); err == nil {
			t.Fatal("expected validatePromotedSnapshotForBaseline to reject non-empty inProgressSnapshotID")
		}

		// ensureFallbackRestoreAttemptBaseline fails closed (HTTP 500) on 503, nil response,
		// and UID drift even when cross-cluster metadata is only on the Pod.
		for _, fbMode := range []string{"meta_503", "meta_nil", "uid_drift"} {
			fbName := "rb-fb-" + strings.ReplaceAll(fbMode, "_", "-")
			fbSM := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": fbName, "namespace": "default", "uid": "sm-" + fbName},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": fbName, "logicalKey": "default/" + fbName, "fallbackPolicy": workload.FallbackFail},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"restoreTargetSnapshotID": snapP, "containerName": "trainer",
					"restoreAttempts": int64(2),
				},
			}}
			fbDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), fbSM)
			fbDyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "" {
					return false, nil, nil
				}
				switch fbMode {
				case "meta_503":
					return true, nil, apierrors.NewServiceUnavailable("boom")
				case "meta_nil":
					return true, nil, nil
				case "uid_drift":
					obj, _ := fbDyn.Tracker().Get(hibernautGVR, "default", fbName)
					cp := obj.(*unstructured.Unstructured).DeepCopy()
					cp.SetUID("sm-other")
					_ = fbDyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), fbName, nil)
				}
				return false, nil, nil
			})
			fbJob, fbRaw := makeJobPod(fbName)
			fbC := &Controller{
				clientset: k8sfake.NewSimpleClientset(fbJob), dynClient: fbDyn, gcsClient: gcsCli,
				localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
				nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			fbResp := fbC.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: fbRaw}})
			if fbResp.Allowed || fbResp.Result == nil || fbResp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("%s: expected HTTP 500 from ensureFallbackRestoreAttemptBaseline, got allowed=%v result=%+v", fbMode, fbResp.Allowed, fbResp.Result)
			}
		}
	})

	t.Run("expiry_promotion_errors_and_already_targeted_baseline", func(t *testing.T) {
		makeExp := func(name, rt string, anns map[string]any) *unstructured.Unstructured {
			meta := map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name}
			if anns != nil {
				meta["annotations"] = anns
			}
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": meta,
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name, "fallbackPolicy": workload.FallbackFail},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"restoreTargetSnapshotID":   rt, "containerName": "trainer",
					"restoreAttempts": int64(4), "restoreInterruptions": int64(2),
				},
			}}
		}
		// Failed UpdateStatus returns error instead of old expired N with nil error.
		smFail := makeExp("exp-fail", "", nil)
		dynFail := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smFail)
		dynFail.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				return true, nil, apierrors.NewServiceUnavailable("status 503")
			}
			return false, nil, nil
		})
		cFail := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynFail, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		if _, _, _, _, err := cFail.expireStaleSnapshotsIfNeededChecked(ctx, smFail, "default", nil, nil, false); err == nil {
			t.Fatal("expected error when expiry promotion UpdateStatus fails")
		}

		// Baseline-first: 2 consecutive metadata 503s abort before promoting P, then recovery succeeds.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/exp-base", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "exp-base",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 2}}},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smBase := makeExp("exp-base", "", nil)
		dynBase := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smBase)
		var failExpMeta atomic.Bool
		failExpMeta.Store(true)
		dynBase.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "" && failExpMeta.Load() {
				return true, nil, apierrors.NewServiceUnavailable("meta 503")
			}
			return false, nil, nil
		})
		cBase := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynBase, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		outBase := smBase
		for pass := 1; pass <= 2; pass++ {
			var bErr error
			outBase, _, _, _, bErr = cBase.expireStaleSnapshotsIfNeededChecked(ctx, outBase, "default", nil, nil, false)
			if bErr == nil {
				t.Fatalf("pass %d: expected error when expiry promotion baseline update fails", pass)
			}
			if last, _, _ := unstructured.NestedString(outBase.Object, "status", "lastSnapshotID"); last != snapN {
				t.Fatalf("pass %d: expected baseline-first failure to keep %s, got %q", pass, snapN, last)
			}
			if outBase.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != "" {
				t.Fatalf("pass %d: expected no baseline stamped, got %+v", pass, outBase.GetAnnotations())
			}
		}
		if wsExp, err := gcsCli.LoadWorkloadState(ctx, "default/exp-base"); err != nil || wsExp.LastSnapshotID != snapN {
			t.Fatalf("expected WorkloadState untouched before baseline succeeds, got ws=%+v err=%v", wsExp, err)
		}
		failExpMeta.Store(false)
		outRec, _, _, _, rErr := cBase.expireStaleSnapshotsIfNeededChecked(ctx, outBase, "default", nil, nil, false)
		if rErr != nil {
			t.Fatalf("expected expiry recovery after metadata 503 clears, got %v", rErr)
		}
		if last, _, _ := unstructured.NestedString(outRec.Object, "status", "lastSnapshotID"); last != snapP ||
			outRec.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			outRec.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected recovered expiry promotion of %s with baseline 2, got last=%q anns=%+v", snapP, last, outRec.GetAnnotations())
		}

		// alreadyTargeted without baseline does NOT stamp local crAtt=4.
		smAT := makeExp("exp-at-none", snapP, nil)
		dynAT := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smAT)
		cAT := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynAT, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		outAT, _, _, _, err := cAT.expireStaleSnapshotsIfNeededChecked(ctx, smAT, "default", nil, nil, false)
		if err != nil {
			t.Fatalf("alreadyTargeted expiry: %v", err)
		}
		if got := outAT.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts]; got != "" {
			t.Fatalf("expected no baseline stamped from local crAtt, got %q", got)
		}

		// alreadyTargeted with existing matching baseline "0" preserves "0".
		smZero := makeExp("exp-at-zero", snapP, map[string]any{
			workload.AnnotationHydratedRestoreSnapshot: snapP,
			workload.AnnotationHydratedRestoreAttempts: "0",
		})
		dynZero := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smZero)
		cZero := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynZero, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		outZero, _, _, _, err := cZero.expireStaleSnapshotsIfNeededChecked(ctx, smZero, "default", nil, nil, false)
		if err != nil {
			t.Fatalf("alreadyTargeted zero baseline expiry: %v", err)
		}
		if outZero.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			outZero.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "0" {
			t.Fatalf("expected existing baseline 0 preserved, got %+v", outZero.GetAnnotations())
		}
	})

	t.Run("watchdog_rollback_checks_previous_snapshot_slot", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		makeWD := func(name string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name, "fallbackPolicy": workload.FallbackFail},
				"status": map[string]any{
					"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"inProgressSnapshotID":      snapMissing, "inProgressSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
					"restoreAttempts": int64(4), "restoreInterruptions": int64(5), "postRestoreCrashCount": int64(2),
					"failureReason":      "old-n",
					"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
					"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
				},
			}}
		}
		// Exhausted P: first 503 defers, then clear read rejects P into Failed.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/wd-exh", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "wd-exh",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []gcsstore.WorkloadStateSlot{{
				SnapshotID: snapP, Bucket: "mk-bkt", Attempts: gcsstore.MaxGlobalRestoreAttemptsPerSnapshot, Exhausted: true, Reason: "global-attempts-exhausted",
			}}},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smExh := makeWD("wd-exh")
		dynExh := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smExh)
		cExh := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynExh, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dmExh := desiredMigration{Namespace: "default", Name: "wd-exh", LogicalKey: "default/wd-exh", WorkloadKind: workload.KindJob, WorkloadName: "wd-exh", FallbackPolicy: workload.FallbackFail, CrossCluster: true}
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		deferred := cExh.reconcileInterruptedOrSupersededSnapshots(ctx, smExh, dmExh)
		if ph, _, _ := unstructured.NestedString(deferred.Object, "status", "phase"); ph != "Snapshotting" {
			t.Fatalf("expected uncertain WorkloadState read to defer watchdog rollback, got phase=%q", ph)
		}
		fakeGCS.setFault(nil)
		rejected := cExh.reconcileInterruptedOrSupersededSnapshots(ctx, smExh, dmExh)
		rejPhase, _, _ := unstructured.NestedString(rejected.Object, "status", "phase")
		rejLast, _, _ := unstructured.NestedString(rejected.Object, "status", "lastSnapshotID")
		if rejPhase != "Failed" || rejLast != "" {
			t.Fatalf("expected exhausted P rejected into Failed with empty lastSnapshotID, got phase=%q last=%q", rejPhase, rejLast)
		}

		// Viable P: seeds P's counters and baseline before syncing.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/wd-ok", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "wd-ok",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []gcsstore.WorkloadStateSlot{{
				SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 2, Interruptions: 1, PostRestoreCrashCount: 1,
			}}},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smOK := makeWD("wd-ok")
		dynOK := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smOK)
		cOK := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynOK, gcsClient: gcsCli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dmOK := desiredMigration{Namespace: "default", Name: "wd-ok", LogicalKey: "default/wd-ok", WorkloadKind: workload.KindJob, WorkloadName: "wd-ok", FallbackPolicy: workload.FallbackFail, CrossCluster: true}
		var failWDMeta atomic.Bool
		failWDMeta.Store(true)
		dynOK.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "" && failWDMeta.Load() {
				return true, nil, apierrors.NewServiceUnavailable("baseline failure")
			}
			return false, nil, nil
		})
		curWD := smOK
		for pass := 1; pass <= 2; pass++ {
			curWD = cOK.reconcileInterruptedOrSupersededSnapshots(ctx, curWD, dmOK)
			ph, _, _ := unstructured.NestedString(curWD.Object, "status", "phase")
			last, _, _ := unstructured.NestedString(curWD.Object, "status", "lastSnapshotID")
			inProg, _, _ := unstructured.NestedString(curWD.Object, "status", "inProgressSnapshotID")
			if ph != "Snapshotting" || last != snapN || inProg != snapMissing {
				t.Fatalf("pass %d: expected watchdog baseline 503 to abort before status switch, got phase=%q last=%q inProg=%q", pass, ph, last, inProg)
			}
		}
		failWDMeta.Store(false)
		outOK := cOK.reconcileInterruptedOrSupersededSnapshots(ctx, curWD, dmOK)
		lastOK, _, _ := unstructured.NestedString(outOK.Object, "status", "lastSnapshotID")
		att, _, _ := unstructured.NestedInt64(outOK.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(outOK.Object, "status", "restoreInterruptions")
		crash, _, _ := unstructured.NestedInt64(outOK.Object, "status", "postRestoreCrashCount")
		fr, _, _ := unstructured.NestedString(outOK.Object, "status", "failureReason")
		if lastOK != snapP || att != 2 || intr != 1 || crash != 1 || fr != "" {
			t.Fatalf("unexpected watchdog promoted status: last=%q att=%d intr=%d crash=%d fr=%q", lastOK, att, intr, crash, fr)
		}
		if outOK.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			outOK.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected baseline 2 for %s, got %+v", snapP, outOK.GetAnnotations())
		}
		wsOK, err := gcsCli.LoadWorkloadState(ctx, "default/wd-ok")
		if err != nil || wsOK == nil || wsOK.Ext == nil {
			t.Fatalf("load watchdog promoted state: ws=%+v err=%v", wsOK, err)
		}
		if slot, ok := wsOK.Ext.FindSlot(snapP, "mk-bkt"); !ok || slot.Attempts != 2 || slot.Interruptions != 1 {
			t.Fatalf("expected synced slot 2/1/1, got ok=%v slot=%+v", ok, slot)
		}
	})
}

func TestCheckedStockoutSiblingVetoAndClaimRelease(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 16, 30, 0, 0, time.UTC)
	hmacKey := []byte("controller-so-sv-hmac-0123456789")
	snap1 := workload.FormatShardedSnapshotID("so-g-0", time.Unix(1797002700, 0))

	newGCS := func(t *testing.T, signed bool) (*gcsstore.Client, *fakeCtrlGCSServer) {
		t.Helper()
		cli, fg := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
		cli.NamespaceIsolation = true
		cli.RetryMaxAttempts = 1
		if signed {
			cli.SetManifestHMACKey(hmacKey, true)
		}
		seedCommittedSnapshotInFakeGCS(t, cli, "default", snap1, "trainer")
		return cli, fg
	}
	makeSM := func(name string, cc bool, attempts int64) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": "default/" + name},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": cc, "restoreAttempts": attempts,
			},
		}}
	}
	makeRec := func() *gang.Record {
		return &gang.Record{
			SchemaVersion: 1, ID: "uid-g", RootUID: "uid-g", Namespace: "default",
			RootKind: workload.KindJob, RootName: "g", Size: 2, Gen: 1, Rev: 1,
			Phase: gang.PhaseSuspended, CrossCluster: true, WKey: "default/g",
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "default", HibernautName: "g-0", LogicalKey: "default/g-0", State: gang.MemberCommitted},
				1: {Index: 1, Namespace: "default", HibernautName: "g-1", LogicalKey: "default/g-1", State: gang.MemberCommitted},
			},
		}
	}
	pod0 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "g-0", Namespace: "default", UID: "p-g0",
		Annotations: map[string]string{gang.AnnGangID: "uid-g"},
	}}
	isEvicted := func(dyn *dynamicfake.FakeDynamicClient) bool {
		got, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g", metav1.GetOptions{})
		return hasWorkloadEvictedCondition(got)
	}

	t.Run("stale_synced_lister_live_snapshotting_sibling_defers_and_coalesces", func(t *testing.T) {
		gcsCli, _ := newGCS(t, true)
		sm0 := makeSM("g-0", true, 0)
		sm1 := makeSM("g-1", true, 2)
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0, sm1, wl)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, gcsCli, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }
		if _, _, err := c.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return makeRec(), true, nil }); err != nil {
			t.Fatal(err)
		}
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = idx.Add(sm0.DeepCopy())
		_ = idx.Add(sm1.DeepCopy())
		c.hibernautLister = cache.NewGenericLister(idx, hibernautGVR.GroupResource())
		c.hibernautInformerSynced = func() bool { return true }
		c.informersSynced.Store(true)
		evIdx := &kueueEvictionIndex{}
		evIdx.Upsert(wl)
		c.kueueEvictionIdx = evIdx
		c.kueueWorkloadInformerSynced = func() bool { return true }
		c.kueueEvictionIdxReady.Store(true)
		c.lastStateSlotSig = map[string]string{"default/g-1": workloadStateSlotSignature(sm1, now)}
		c.passGangStockoutChecks = make(map[string]string)

		sm1Snap := sm1.DeepCopy()
		_ = unstructured.SetNestedField(sm1Snap.Object, "Snapshotting", "status", "phase")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm1Snap, metav1.UpdateOptions{})
		dyn.ClearActions()

		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		if isEvicted(dyn) {
			t.Fatal("expected live Snapshotting sibling to defer eviction despite clean stale lister")
		}
		for _, act := range dyn.Actions() {
			if act.GetVerb() == "list" {
				t.Fatalf("expected 0 live LISTs during sibling veto, got %+v", act)
			}
		}
		// Second check in the same reconcile pass coalesces with 0 extra sibling GETs.
		dyn.ClearActions()
		if reason := c.gangStockoutDirtySiblingReason(ctx, makeRec(), "default", "g-0", sm0); reason == "" {
			t.Fatal("expected coalesced veto reason")
		}
		if len(dyn.Actions()) != 0 {
			t.Fatalf("expected 0 dynamic RPCs on coalesced sibling check, got %d", len(dyn.Actions()))
		}
	})

	t.Run("self_capture_between_first_and_second_read_defers", func(t *testing.T) {
		gcsCli, _ := newGCS(t, true)
		sm0 := makeSM("g-0", true, 1) // non-zero slot triggers second live GET inside sync
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0, wl)
		var gets atomic.Int32
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == "g-0" && gets.Add(1) == 2 {
				cp := sm0.DeepCopy()
				_ = unstructured.SetNestedField(cp.Object, "Snapshotting", "status", "phase")
				_ = unstructured.SetNestedField(cp.Object, "snap-in-prog", "status", "inProgressSnapshotID")
				return true, cp, nil
			}
			return false, nil, nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm0, dm, nil, 5*time.Minute)
		if gets.Load() < 2 {
			t.Fatalf("expected second live GET during sync, got %d", gets.Load())
		}
		if isEvicted(dyn) {
			t.Fatal("expected self capture observed on sync liveSM to defer eviction")
		}
	})

	t.Run("workload_only_origin_and_no_hmac_and_retained_lws_do_not_wedge", func(t *testing.T) {
		// 1. Workload-only MultiKueue origin (no crossCluster on CRs or dm).
		gcsCli, _ := newGCS(t, true)
		sm0 := makeSM("g-0", false, 0)
		sm1 := makeSM("g-1", false, 2)
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		lbls := wl.GetLabels()
		if lbls == nil {
			lbls = map[string]string{}
		}
		lbls[workload.LabelKueueMultiKueueOrigin] = "mgr"
		wl.SetLabels(lbls)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0, sm1, wl)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, gcsCli, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }
		if _, _, err := c.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return makeRec(), true, nil }); err != nil {
			t.Fatal(err)
		}
		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g",
		}
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		if !isEvicted(dyn) {
			t.Fatal("expected Workload-only MultiKueue origin gang to inline-sync sibling and evict")
		}
		if ws1, err := gcsCli.LoadWorkloadState(ctx, "default/g-1"); err != nil || ws1 == nil || ws1.Ext == nil {
			t.Fatalf("expected sibling g-1 synced before eviction, got ws=%+v err=%v", ws1, err)
		} else if slot, ok := ws1.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 {
			t.Fatalf("expected sibling g-1 slot attempts=2, got ok=%v slot=%+v", ok, slot)
		}

		// 2. No-HMAC-key gang does not compare slot signatures.
		unsignedGCS, _ := newGCS(t, false)
		u0 := makeSM("g-0", true, 0)
		u1 := makeSM("g-1", true, 2)
		uWL := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		uDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), u0, u1, uWL)
		uC := newTestGangController(t, k8sfake.NewSimpleClientset(), uDyn, unsignedGCS, true)
		uC.localBucket = "mk-bkt"
		uC.nowFn = func() time.Time { return now }
		if _, _, err := uC.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return makeRec(), true, nil }); err != nil {
			t.Fatal(err)
		}
		dmCC := dm
		dmCC.CrossCluster = true
		uC.evictWorkloadOnStockout(ctx, u0, dmCC, pod0, 5*time.Minute)
		if !isEvicted(uDyn) {
			t.Fatal("expected no-HMAC-key gang not wedged by unsigned sibling slot signature")
		}

		// 3. Retained LWS worker sibling (absent from desired, dirty): 503 defers, then inline sync succeeds and evicts.
		lwsGCS, lwsFake := newGCS(t, true)
		l0 := makeSM("g-0", true, 0)
		l1 := makeSM("g-1", true, 3)
		l1.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS,
			Name: "lws-g", UID: "uid-lws", Controller: ptr.To(true),
		}})
		lWL := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		lDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), l0, l1, lWL)
		lC := newTestGangController(t, k8sfake.NewSimpleClientset(), lDyn, lwsGCS, true)
		lC.localBucket = "mk-bkt"
		lNow := now
		lC.nowFn = func() time.Time { return lNow }
		lC.passDesiredKeys = map[string]bool{"default/g-0": true}
		if _, _, err := lC.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return makeRec(), true, nil }); err != nil {
			t.Fatal(err)
		}
		lwsFake.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.Contains(obj, "g-1") && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		lC.evictWorkloadOnStockout(ctx, l0, dmCC, pod0, 5*time.Minute)
		if isEvicted(lDyn) {
			t.Fatal("expected retained LWS sibling inline sync 503 to defer eviction")
		}
		lwsFake.setFault(nil)
		// Still within retry backoff -> defers.
		lC.evictWorkloadOnStockout(ctx, l0, dmCC, pod0, 5*time.Minute)
		if isEvicted(lDyn) {
			t.Fatal("expected retained LWS sibling retry backoff to defer eviction")
		}
		// Once retry is due -> inline sync flushes g-1 and evicts.
		lNow = lNow.Add(workloadStateSyncRetryDelay + time.Second)
		lC.evictWorkloadOnStockout(ctx, l0, dmCC, pod0, 5*time.Minute)
		if !isEvicted(lDyn) {
			t.Fatal("expected retained LWS sibling to inline-sync and allow eviction")
		}
	})

	t.Run("reconcile_caches_signed_slot_sig_without_cross_cluster_and_for_origin_only", func(t *testing.T) {
		gcsCli, _ := newGCS(t, true)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: "plain-job", Namespace: "default", UID: "uid-plain",
				Labels: map[string]string{labelEnabled: "true", workload.LabelKueueQueueName: "q1"},
			},
			Spec: batchv1.JobSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{{
					Name: "trainer", Image: "img:v1",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			}}},
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "plain-job", "namespace": "default", "uid": "sm-plain",
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": "plain-job", "uid": "uid-plain", "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": "plain-job", "logicalKey": "default/plain-job"},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "restoreAttempts": int64(2),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		wantSig := workloadStateSlotSignature(sm, now)
		if got := c.lastStateSlotSig["default/plain-job"]; got != wantSig {
			t.Fatalf("expected signed slot sig cached without cross-cluster flag, got %q want %q", got, wantSig)
		}
	})

	t.Run("empty_last_with_pending_prev_syncs_and_true_empty_is_noop", func(t *testing.T) {
		gcsCli, fakeGCS := newGCS(t, true)
		smP := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "g-0", "namespace": "default", "uid": "sm-p"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": "default/g-p"},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": "", "previousSnapshotID": snap1,
				"previousSnapshotBucket": "mk-bkt", "restoreTargetSnapshotID": snap1,
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(2),
			},
		}}
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smP, wl)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-p",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, smP, dm, nil, 5*time.Minute)
		if !isEvicted(dyn) {
			t.Fatal("expected empty-last CR with pending P slot to sync and evict")
		}
		if ws, err := gcsCli.LoadWorkloadState(ctx, "default/g-p"); err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("expected P slot persisted, got ws=%+v err=%v", ws, err)
		} else if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 {
			t.Fatalf("expected P slot attempts=2, got ok=%v slot=%+v", ok, slot)
		}

		// Truly empty CR (no last, no prev) stays a no-op with 0 GCS writes and still evicts.
		smEmpty := makeSM("g-0", true, 0)
		_ = unstructured.SetNestedField(smEmpty.Object, "", "status", "lastSnapshotID")
		wl2 := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dyn2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smEmpty, wl2)
		c2 := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn2, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		var posts atomic.Int32
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				posts.Add(1)
			}
			return 0
		})
		dm.LogicalKey = "default/g-0"
		c2.evictWorkloadOnStockout(ctx, smEmpty, dm, nil, 5*time.Minute)
		if !isEvicted(dyn2) || posts.Load() != 0 {
			t.Fatalf("expected live-empty no-op eviction with 0 writes, got evicted=%v posts=%d", isEvicted(dyn2), posts.Load())
		}
	})

	t.Run("missing_gang_record_proceeds_without_unconditional_claim_release", func(t *testing.T) {
		gcsCli, _ := newGCS(t, true)
		sm0 := makeSM("g-0", true, 0)
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0, wl)
		c := newTestGangController(t, kube, dyn, gcsCli, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }

		// Insert a claimed gang record concurrently during the Kueue eviction update
		// (after getGangRecord observed rec == nil) to prove no unconditional release fires.
		var inserted atomic.Bool
		dyn.PrependReactor("update", "workloads", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if inserted.CompareAndSwap(false, true) {
				late := makeRec()
				late.ClaimClusterID = "cluster-a"
				late.ClaimRootUID = "uid-g"
				late.ClaimEpoch = 9
				late.ClaimGen = 1
				if _, _, err := c.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) {
					return late, true, nil
				}); err != nil {
					t.Errorf("insert late gang record: %v", err)
				}
			}
			return false, nil, nil
		})
		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		if !isEvicted(dyn) || !inserted.Load() {
			t.Fatalf("expected eviction to proceed on missing gang record, evicted=%v inserted=%v", isEvicted(dyn), inserted.Load())
		}
		got, err := c.getGangRecord(ctx, "uid-g")
		if err != nil || got == nil || got.ClaimFenced || got.ClaimReleasePending || got.ClaimEpoch != 9 {
			t.Fatalf("expected late unobserved claim untouched (no unconditional release), got=%+v err=%v", got, err)
		}
	})

	snap2 := workload.FormatShardedSnapshotID("so-g-0", time.Unix(1797002800, 0))
	snap3 := workload.FormatShardedSnapshotID("so-g-0", time.Unix(1797002900, 0))

	for _, variant := range []string{"failure_time", "inherited_only", "active_fallback_exhausted_n"} {
		t.Run("suppressed_post_stockout_"+variant, func(t *testing.T) {
			cli, _ := newGCS(t, true)
			seedCommittedSnapshotInFakeGCS(t, cli, "default", snap2, "trainer")
			a := makeSM("g-0", true, 4)
			anns := map[string]string{workload.AnnotationHydratedResetEpoch: "2"}
			_ = unstructured.SetNestedField(a.Object, now.Add(-5*time.Minute).Format(time.RFC3339), "status", "lastTransitionTime")
			switch variant {
			case "failure_time":
				_ = unstructured.SetNestedField(a.Object, now.Add(-5*time.Minute).Format(time.RFC3339), "status", "lastRestoreFailureTime")
			case "inherited_only":
				anns[workload.AnnotationHydratedRestoreSnapshot] = snap1
				anns[workload.AnnotationHydratedRestoreAttempts] = "4"
			case "active_fallback_exhausted_n":
				_ = unstructured.SetNestedField(a.Object, int64(0), "status", "restoreAttempts")
				_ = unstructured.SetNestedField(a.Object, snap2, "status", "previousSnapshotID")
				_ = unstructured.SetNestedField(a.Object, "mk-bkt", "status", "previousSnapshotBucket")
				_ = unstructured.SetNestedField(a.Object, snap2, "status", "restoreTargetSnapshotID")
				_ = unstructured.SetNestedField(a.Object, snap1, "status", "exhaustedSnapshotID")
			}
			a.SetAnnotations(anns)
			const key = "default/g-0"
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "g",
				HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
				LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
				UpdatedAt: now.Add(-10 * time.Second),
				Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), a, wl)
			c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
			c.localBucket = "mk-bkt"
			c.nowFn = func() time.Time { return now }
			dm := desiredMigration{
				Namespace: "default", Name: "g-0", LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
			}
			c.evictWorkloadOnStockout(ctx, a, dm, nil, 5*time.Minute)
			if !isEvicted(dyn) {
				t.Fatal("expected stockout eviction to proceed")
			}
			liveA, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "g-0", metav1.GetOptions{})
			if ltt, _, _ := unstructured.NestedString(liveA.Object, "status", "lastTransitionTime"); ltt != now.UTC().Format(time.RFC3339) {
				t.Fatalf("expected stockout lastTransitionTime to use c.now() (%s), got %q", now.UTC().Format(time.RFC3339), ltt)
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws.HibernautUID != "B" || ws.Phase != "Resumed" || ws.Ext.ResetEpoch != 3 || len(ws.Ext.Slots) != 0 {
				t.Fatalf("after stockout: got uid=%q phase=%q ext=%+v err=%v, want B Resumed epoch=3 slots=[]",
					ws.HibernautUID, ws.Phase, ws.Ext, err)
			}
			if variant == "inherited_only" {
				// Stateless baseline rule survives leader failover (fresh controller, empty map).
				fresh := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
				fresh.localBucket = "mk-bkt"
				fresh.nowFn = func() time.Time { return now.Add(time.Hour) }
				if _, err := fresh.syncWorkloadStateToGCSWithOptions(ctx, liveA, key, workloadStateSyncOptions{}); err != nil {
					t.Fatalf("fresh leader sync: %v", err)
				}
				ws2, err := cli.LoadWorkloadState(ctx, key)
				if err != nil || ws2.HibernautUID != "B" || len(ws2.Ext.Slots) != 0 {
					t.Fatalf("expected fresh leader to stay suppressed, got ws=%+v err=%v", ws2, err)
				}
			}
		})
	}

	t.Run("suppressed_kueue_suspension_without_failure_time_or_baseline", func(t *testing.T) {
		cli, _ := newGCS(t, true)
		const key = "default/ks-job"
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "ks-job",
			HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(-10 * time.Second),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ks-job", Namespace: "default", UID: "uid-ks",
				Labels: map[string]string{labelEnabled: "true", workload.LabelKueueQueueName: "q1"},
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(true),
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name: "trainer", Image: "img:v1",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				}},
			},
		}
		wl := makeAdmittedKueueWorkload("wl-ks", "batch/v1", workload.KindJob, "ks-job", "uid-ks", "")
		_ = unstructured.SetNestedSlice(wl.Object, []any{
			map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"},
		}, "status", "conditions")
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "ks-job", "namespace": "default", "uid": "sm-ks",
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
				"finalizers":  []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": "ks-job", "uid": "uid-ks", "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": "ks-job", "logicalKey": key},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreAttempts": int64(0), "restoreInterruptions": int64(1),
				"lastTransitionTime": now.Add(-5 * time.Minute).Format(time.RFC3339),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "ks-job", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected Kueue suspension to transition CR to Suspended, got %q", ph)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws.HibernautUID != "B" || ws.Phase != "Resumed" || len(ws.Ext.Slots) != 0 {
			t.Fatalf("expected B preserved after Kueue suspension and heartbeat, got ws=%+v err=%v", ws, err)
		}
	})

	t.Run("security_slot_same_epoch_cas_retry", func(t *testing.T) {
		cli, srv := newGCS(t, true)
		const key = "default/g-0"
		a := makeSM("g-0", true, 2)
		a.SetAnnotations(map[string]string{workload.AnnotationHydratedResetEpoch: "2"})
		_ = unstructured.SetNestedField(a.Object, now.Add(-time.Hour).Format(time.RFC3339), "status", "lastTransitionTime")
		_ = unstructured.SetNestedField(a.Object, workload.EventReasonSecurityFingerprintMismatch, "status", "failureReason")
		b := gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "g",
			HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(-10 * time.Second),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}
		if err := cli.SaveWorkloadState(ctx, b); err != nil {
			t.Fatal(err)
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), a)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }
		cUpdated := now.Add(-time.Second).UTC()
		var done atomic.Bool
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") && done.CompareAndSwap(false, true) {
				b.Phase = "Failed"
				b.UpdatedAt = cUpdated
				b.HibernautUID = "C"
				b.OwnerUID = "owner-C"
				if err := cli.SaveWorkloadState(ctx, b); err != nil {
					t.Error(err)
				}
				return http.StatusPreconditionFailed
			}
			return 0
		})
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, a, key, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || !done.Load() {
			t.Fatalf("expected CAS race completed, done=%v err=%v", done.Load(), err)
		}
		if ws.HibernautUID != "C" || ws.Phase != "Failed" || ws.OwnerUID != "owner-C" || !ws.UpdatedAt.Equal(cUpdated) {
			t.Fatalf("expected C metadata preserved, got uid=%q owner=%q phase=%q updated=%s", ws.HibernautUID, ws.OwnerUID, ws.Phase, ws.UpdatedAt)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || !slot.Exhausted || slot.Reason != gcsstore.WorkloadStateReasonSecurityFingerprintMismatch {
			t.Fatalf("expected security slot merged, got ok=%v slot=%+v", ok, slot)
		}
	})

	for _, mode := range []string{"stored_p", "stored_n_prev_p", "stored_n_no_prev", "absent", "deliberate_clear", "unrelated", "cleared_on_second_get"} {
		t.Run("pending_prev_slot_flush_"+mode, func(t *testing.T) {
			cli, srv := newGCS(t, true)
			seedCommittedSnapshotInFakeGCS(t, cli, "default", snap2, "trainer")
			seedCommittedSnapshotInFakeGCS(t, cli, "default", snap3, "trainer")
			const key = "default/g-0"
			a := makeSM("g-0", true, 2)
			for k, v := range map[string]string{
				"lastSnapshotID": "", "previousSnapshotID": snap1,
				"previousSnapshotBucket": "mk-bkt", "restoreTargetSnapshotID": snap1,
			} {
				_ = unstructured.SetNestedField(a.Object, v, "status", k)
			}
			wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), a, wl)
			c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
			c.localBucket = "mk-bkt"
			c.nowFn = func() time.Time { return now }
			dm := desiredMigration{
				Namespace: "default", Name: "g-0", LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g",
				CrossCluster: true, FallbackPolicy: workload.FallbackFail,
			}
			seedWS := func(last, prev string) {
				ws := gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "g",
					HibernautUID: "sm-g-0", OwnerUID: "uid-g", ContainerName: "trainer",
					LastSnapshotID: last, PreviousSnapshotID: prev, Phase: "Migrating",
					UpdatedAt: now.Add(-10 * time.Second),
					Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
				}
				if last != "" {
					ws.SnapshotBucket = "mk-bkt"
				}
				if prev != "" {
					ws.PreviousSnapshotBucket = "mk-bkt"
				}
				if _, err := cli.SaveWorkloadStateWithOptions(ctx, ws, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			wantLast := snap1
			wantEvicted := true
			wantZeroPosts := false
			wantPSlot := true
			switch mode {
			case "stored_p":
				seedWS(snap1, "")
			case "stored_n_prev_p":
				seedWS(snap2, snap1)
				wantLast = snap2
			case "stored_n_no_prev":
				seedWS(snap2, "")
				wantLast = snap2
			case "absent":
				// No prior record.
			case "deliberate_clear":
				seedWS("", "")
				wantLast = ""
				wantZeroPosts = true
				wantPSlot = false
			case "unrelated":
				seedWS(snap3, snap2)
				wantLast = snap3
				wantZeroPosts = true
				wantPSlot = false
			case "cleared_on_second_get":
				seedWS(snap1, "")
				wantEvicted = false
				wantZeroPosts = true
				wantPSlot = false
			}
			var posts, gets atomic.Int32
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				}
				return 0
			})
			if mode == "cleared_on_second_get" {
				dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
					if gets.Add(1) == 2 {
						cp := makeSM("g-0", true, 0)
						_ = unstructured.SetNestedField(cp.Object, "", "status", "lastSnapshotID")
						return true, cp, nil
					}
					return false, nil, nil
				})
			}
			c.evictWorkloadOnStockout(ctx, a, dm, nil, 5*time.Minute)
			if isEvicted(dyn) != wantEvicted {
				t.Fatalf("evicted=%v, want %v", isEvicted(dyn), wantEvicted)
			}
			if wantZeroPosts && posts.Load() != 0 {
				t.Fatalf("expected 0 state.json POSTs, got %d", posts.Load())
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil || ws.LastSnapshotID != wantLast {
				t.Fatalf("expected LastSnapshotID=%q, got ws=%+v err=%v", wantLast, ws, err)
			}
			if mode == "absent" && ws.PreviousSnapshotID != "" {
				t.Fatalf("expected promoted absent record to clear PreviousSnapshotID, got %q", ws.PreviousSnapshotID)
			}
			if mode == "stored_n_no_prev" && ws.PreviousSnapshotID != snap1 {
				t.Fatalf("expected PreviousSnapshotID=%q attached under %s, got %q", snap1, snap2, ws.PreviousSnapshotID)
			}
			if wantPSlot {
				if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 {
					t.Fatalf("expected P slot attempts=2, got ok=%v slot=%+v", ok, slot)
				}
			}
			if wantLast != "" {
				_, post, _, hErr := c.buildHydratedHibernautInMemory(ctx, dm, false)
				if hErr != nil || post["lastSnapshotID"] != wantLast {
					t.Fatalf("expected warm destination hydration of %s, got status=%+v err=%v", wantLast, post, hErr)
				}
				if (mode == "stored_p" || mode == "absent") && post["restoreAttempts"] != int64(2) {
					t.Fatalf("expected hydrated restoreAttempts=2, got %+v", post)
				}
			}
		})
	}

	t.Run("empty_last_retry_drain_and_needs_pass2_and_uid_guard", func(t *testing.T) {
		// Trace A: in-desired P-only sibling 503 -> backoff -> recovery -> inline flush keeps Last=snap1 and evicts.
		cli, srv := newGCS(t, true)
		a := makeSM("g-0", true, 0)
		b := makeSM("g-1", true, 2)
		for k, v := range map[string]string{
			"lastSnapshotID": "", "previousSnapshotID": snap1,
			"previousSnapshotBucket": "mk-bkt", "restoreTargetSnapshotID": snap1,
		} {
			_ = unstructured.SetNestedField(b.Object, v, "status", k)
		}
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), a, b, wl)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
		c.localBucket = "mk-bkt"
		tnow := now
		c.nowFn = func() time.Time { return tnow }
		c.passDesiredKeys = map[string]bool{"default/g-0": true, "default/g-1": true}
		if _, _, err := c.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return makeRec(), true, nil }); err != nil {
			t.Fatal(err)
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.Contains(obj, "g-1") && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		if reason := c.gangStockoutDirtySiblingReason(ctx, makeRec(), "default", "g-0", a); !strings.Contains(reason, "failed") {
			t.Fatalf("expected inline sync failure veto, got %q", reason)
		}
		srv.setFault(nil)
		tnow = tnow.Add(workloadStateSyncRetryDelay + time.Minute)
		c.pruneHydrationBackoff(c.passDesiredKeys)
		// Seed a cached clean entry to prove needsPass2 bypasses the short-circuit on retryDue.
		c.passGangStockoutChecks = map[string]string{"uid-g": ""}
		dm0 := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, a, dm0, pod0, 5*time.Minute)
		if !isEvicted(dyn) {
			t.Fatal("expected stockout to proceed after in-desired P-only sibling retry recovery")
		}
		if wsB, err := cli.LoadWorkloadState(ctx, "default/g-1"); err != nil || wsB == nil || wsB.LastSnapshotID != snap1 {
			t.Fatalf("expected inline-synced sibling g-1 to store LastSnapshotID=%s, got ws=%+v err=%v", snap1, wsB, err)
		}

		// Trace B: sorted g-0, g-1 with cleared lastSnapshotID after 503 drains retry
		// ahead of the 8-sync cap and invalid key check without permanent self-veto.
		cliB, _ := newGCS(t, true)
		e0 := makeSM("g-0", true, 0)
		e1 := makeSM("g-1", true, 0)
		_ = unstructured.SetNestedField(e0.Object, "", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(e1.Object, "", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(e1.Object, "other-ns/bad", "spec", "logicalKey")
		wlB := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dynB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), e0, e1, wlB)
		cB := newTestGangController(t, k8sfake.NewSimpleClientset(), dynB, cliB, true)
		cB.localBucket = "mk-bkt"
		bNow := now
		cB.nowFn = func() time.Time { return bNow }
		cB.passDesiredKeys = map[string]bool{"default/g-0": true, "default/g-1": true}
		recB := makeRec()
		recB.Members[1].LogicalKey = "other-ns/bad"
		if _, _, err := cB.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) { return recB.Clone(), true, nil }); err != nil {
			t.Fatal(err)
		}
		cB.markWorkloadStateSyncRetry("default/g-0", bNow)
		cB.markWorkloadStateSyncRetry("default/g-1", bNow)
		bNow = bNow.Add(workloadStateSyncRetryDelay + time.Second)
		// Matching pendingNewSnapshotCommit prevents clearing stateSyncRetryAt on empty sibling.
		cB.markWorkloadStateNewSnapshotCommit("default/g-1", "sm-g-1", snap2)
		cB.passGangStockoutChecks = make(map[string]string)
		cB.passGangStockoutInlineSyncs = gangStockoutMaxInlineSyncsPerPass
		if reason := cB.gangStockoutDirtySiblingReason(ctx, recB, "default", "g-0", e0); reason != "" {
			t.Fatalf("expected empty sibling not blocked by cap/key check, got %q", reason)
		}
		if pending, _ := cB.workloadStateSyncRetryState("default/g-1", bNow); !pending {
			t.Fatal("expected pendingNewSnapshotCommit to preserve stateSyncRetryAt")
		}
		// Without pendingNewSnapshotCommit, sorted g-0 clears both self and g-1 retries and evicts.
		cB.clearPendingNewSnapshotCommit("default/g-1", "sm-g-1", snap2)
		cB.passGangStockoutChecks = make(map[string]string)
		cB.passGangStockoutInlineSyncs = gangStockoutMaxInlineSyncsPerPass
		cB.evictWorkloadOnStockout(ctx, e0, dm0, pod0, 5*time.Minute)
		if !isEvicted(dynB) {
			t.Fatal("expected sorted g-0/g-1 with cleared lastSnapshotID to evict without self-veto")
		}
		if p0, _ := cB.workloadStateSyncRetryState("default/g-0", bNow); p0 {
			t.Fatal("expected g-0 retry cleared after live-empty GET")
		}
		if p1, _ := cB.workloadStateSyncRetryState("default/g-1", bNow); p1 {
			t.Fatal("expected g-1 retry cleared ahead of inline sync cap and key check")
		}

		// Non-empty in-desired sibling with due retry still vetoes in Pass 2.
		e1Full := e1.DeepCopy()
		_ = unstructured.SetNestedField(e1Full.Object, snap1, "status", "lastSnapshotID")
		_, _ = dynB.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, e1Full, metav1.UpdateOptions{})
		cB.markWorkloadStateSyncRetry("default/g-1", bNow.Add(-time.Minute))
		cB.passGangStockoutChecks = make(map[string]string)
		if reason := cB.gangStockoutDirtySiblingReason(ctx, recB, "default", "g-0", e0); reason == "" {
			t.Fatal("expected non-empty in-desired sibling with due retry to veto in Pass 2")
		}

		// Non-cross-cluster stockout aborts without adopting a replaced CR on sync UID mismatch.
		cliU, _ := newGCS(t, true)
		uSM := makeSM("g-0", false, 1)
		wlU := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		dynU := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), uSM, wlU)
		var uGets atomic.Int32
		dynU.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == "g-0" && uGets.Add(1) == 2 {
				rep := uSM.DeepCopy()
				rep.SetUID("sm-g-0-replaced")
				_ = dynU.Tracker().Update(hibernautGVR, rep, "default")
				return true, rep, nil
			}
			return false, nil, nil
		})
		cU := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynU, gcsClient: cliU,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dmLocal := dm0
		dmLocal.CrossCluster = false
		cU.evictWorkloadOnStockout(ctx, uSM, dmLocal, nil, 5*time.Minute)
		if isEvicted(dynU) {
			t.Fatal("expected non-cross-cluster stockout to abort on sync UID mismatch")
		}
		liveU, _ := dynU.Resource(hibernautGVR).Namespace("default").Get(ctx, "g-0", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(liveU.Object, "status", "phase"); ph == "Suspended" {
			t.Fatal("expected replaced non-cross-cluster CR not marked Suspended")
		}
	})
}
