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
	"net/http"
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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func workloadStateTestListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		trainJobGVR:             "TrainJobList",
		lwsGVR:                  "LeaderWorkerSetList",
		rayJobGVR:               "RayJobList",
		rayClusterGVR:           "RayClusterList",
	}
}

func hasWorkloadEvictedCondition(u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, raw := range conds {
		if m, ok := raw.(map[string]any); ok && m["type"] == "Evicted" && m["status"] == "True" {
			return true
		}
	}
	return false
}

func makeAdmittedKueueWorkload(name, ownerAPIVer, ownerKind, ownerName, ownerUID, podGroup string) *unstructured.Unstructured {
	meta := map[string]any{
		"name":      name,
		"namespace": "default",
		"uid":       "uid-" + name,
		"ownerReferences": []any{map[string]any{
			"apiVersion": ownerAPIVer,
			"kind":       ownerKind,
			"name":       ownerName,
			"uid":        ownerUID,
			"controller": true,
		}},
	}
	if podGroup != "" {
		meta["labels"] = map[string]any{
			workload.LabelKueuePodGroupName: podGroup,
		}
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata":   meta,
		"status": map[string]any{
			"conditions": []any{map[string]any{"type": "Admitted", "status": "True"}},
		},
	}}
}

func TestWorkloadStateV2FailedPrevAttributionAndActiveFallbackRebuild(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	hmacKey := []byte("controller-sync-hmac-key-0123456")

	gcsCli, _ := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)

	snapP := workload.FormatShardedSnapshotID("fb-job-0", time.Unix(1797001000, 0))
	snapN := workload.FormatShardedSnapshotID("fb-job-0", time.Unix(1797001100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapP, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapN, "trainer")

	t.Run("failed_prev_sync_and_gc_preserve_n_count", func(t *testing.T) {
		const key = "default/failed-prev"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "failed-prev",
			HibernautUID: "sm-fp", ContainerName: "trainer",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", FallbackPolicy: workload.FallbackFail, UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 2,
				Slots: []gcsstore.WorkloadStateSlot{
					{SnapshotID: snapN, Bucket: "mk-bkt", Attempts: 2, Reason: "cluster-local-abi-skew"},
					{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 5, Reason: "restore-failed"},
				},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":       "failed-prev",
				"namespace":  "default",
				"uid":        "sm-fp",
				"finalizers": []any{gcFinalizer},
			},
			"spec": map[string]any{
				"workloadKind":   workload.KindJob,
				"workloadName":   "failed-prev",
				"logicalKey":     key,
				"fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]any{
				"phase":                   "Failed",
				"lastSnapshotID":          snapN,
				"snapshotBucket":          "mk-bkt",
				"previousSnapshotID":      snapP,
				"previousSnapshotBucket":  "mk-bkt",
				"restoreTargetSnapshotID": snapP,
				"exhaustedSnapshotID":     snapN,
				"restoreAttempts":         int64(6),
				"containerName":           "trainer",
				"crossCluster":            true,
				"lastTransitionTime":      now.Format(time.RFC3339),
				"lastRestoreFailureTime":  now.Format(time.RFC3339),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset:   k8sfake.NewSimpleClientset(),
			dynClient:   dyn,
			gcsClient:   gcsCli,
			localBucket: "mk-bkt",
			nowFn:       func() time.Time { return now },
			log:         logr.Discard(),
		}

		if err := c.syncWorkloadStateToGCS(ctx, sm, key); err != nil {
			t.Fatalf("syncWorkloadStateToGCS: %v", err)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load after sync: ws=%+v err=%v", ws, err)
		}
		if nSlot, ok := ws.Ext.FindSlot(snapN, "mk-bkt"); !ok || nSlot.Attempts != 2 || nSlot.Exhausted {
			t.Fatalf("expected N preserved at attempts=2 unexhausted after sync, got ok=%v slot=%+v", ok, nSlot)
		}
		if pSlot, ok := ws.Ext.FindSlot(snapP, "mk-bkt"); !ok || pSlot.Attempts != 6 || !pSlot.Exhausted {
			t.Fatalf("expected P exhausted at attempts=6 after sync, got ok=%v slot=%+v", ok, pSlot)
		}

		// Mark the CR deleting and run GC preservation (which normalizes persisted
		// WorkloadState.Phase to Migrating without mutating original status.phase).
		delSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "failed-prev", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		dt := metav1.NewTime(now)
		delSM.SetDeletionTimestamp(&dt)
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Update(ctx, delSM, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.reconcileHibernautsAndGC(ctx, map[string]bool{})

		wsGC, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || wsGC == nil || wsGC.Ext == nil {
			t.Fatalf("load after GC: ws=%+v err=%v", wsGC, err)
		}
		if wsGC.Phase != "Migrating" {
			t.Fatalf("expected GC-preserved phase Migrating, got %q", wsGC.Phase)
		}
		if nSlot, ok := wsGC.Ext.FindSlot(snapN, "mk-bkt"); !ok || nSlot.Attempts != 2 || nSlot.Exhausted {
			t.Fatalf("expected N preserved at attempts=2 unexhausted after GC, got ok=%v slot=%+v", ok, nSlot)
		}
		if pSlot, ok := wsGC.Ext.FindSlot(snapP, "mk-bkt"); !ok || pSlot.Attempts != 6 || !pSlot.Exhausted {
			t.Fatalf("expected P exhausted at attempts=6 after GC, got ok=%v slot=%+v", ok, pSlot)
		}

		// SecurityFingerprintMismatch on Failed N-1 attributes exhaustion to P even
		// when exhaustedSnapshotID points at N.
		smSec := sm.DeepCopy()
		_ = unstructured.SetNestedField(smSec.Object, int64(1), "status", "restoreAttempts")
		_ = unstructured.SetNestedField(smSec.Object, workload.EventReasonSecurityFingerprintMismatch, "status", "failureReason")
		secSlot := reconstructWorkloadStateSlotFromStatus(smSec, snapN, "mk-bkt", snapP, "mk-bkt", now)
		if secSlot == nil || secSlot.SnapshotID != snapP || !secSlot.Exhausted || secSlot.Reason != workload.EventReasonSecurityFingerprintMismatch {
			t.Fatalf("expected SecurityFingerprintMismatch attributed to P, got %+v", secSlot)
		}

		// Unknown restoreTargetSnapshotID never infers N.
		smUnk := sm.DeepCopy()
		_ = unstructured.SetNestedField(smUnk.Object, "snap-unknown", "status", "restoreTargetSnapshotID")
		if got := reconstructWorkloadStateSlotFromStatus(smUnk, snapN, "mk-bkt", snapP, "mk-bkt", now); got != nil {
			t.Fatalf("expected nil slot for unknown restoreTargetSnapshotID, got %+v", got)
		}

		// Resumed cutoff is tightened to 45s.
		smRes := sm.DeepCopy()
		_ = unstructured.SetNestedField(smRes.Object, "Resumed", "status", "phase")
		_ = unstructured.SetNestedField(smRes.Object, "", "status", "restoreTargetSnapshotID")
		_ = unstructured.SetNestedField(smRes.Object, int64(1), "status", "restoreAttempts")
		_ = unstructured.SetNestedField(smRes.Object, now.Add(-40*time.Second).Format(time.RFC3339), "status", "lastTransitionTime")
		if got := reconstructWorkloadStateSlotFromStatus(smRes, snapN, "mk-bkt", snapP, "mk-bkt", now); got == nil {
			t.Fatal("expected slot reconstructed at Resumed+40s")
		}
		_ = unstructured.SetNestedField(smRes.Object, now.Add(-45*time.Second).Format(time.RFC3339), "status", "lastTransitionTime")
		if got := reconstructWorkloadStateSlotFromStatus(smRes, snapN, "mk-bkt", snapP, "mk-bkt", now); got != nil {
			t.Fatalf("expected nil slot at Resumed+45s, got %+v", got)
		}
	})

	t.Run("active_fallback_stockout_sync_repairs_n_to_6_and_remote_hydration_skips_n", func(t *testing.T) {
		const key = "default/repair-n6"
		// Simulate GCS left at N=5 after a PUT-only outage on N's 6th charge during
		// the agent's switch to N-1 (P has 0 counters on the CR).
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "repair-n6",
			HibernautUID: "sm-r6", ContainerName: "trainer",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-r6",
			UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{
					{SnapshotID: snapN, Bucket: "mk-bkt", Attempts: 5, Reason: "restore-failed"},
				},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "repair-n6", "namespace": "default", "uid": "sm-r6"},
			"spec": map[string]any{
				"workloadKind":         workload.KindJob,
				"workloadName":         "repair-n6",
				"logicalKey":           key,
				"fallbackPolicy":       workload.FallbackFail,
				"prebuiltWorkloadName": "wl-r6",
			},
			"status": map[string]any{
				"phase":                   "Migrating",
				"lastSnapshotID":          snapN,
				"snapshotBucket":          "mk-bkt",
				"previousSnapshotID":      snapP,
				"previousSnapshotBucket":  "mk-bkt",
				"restoreTargetSnapshotID": snapP,
				"exhaustedSnapshotID":     snapN,
				"restoreAttempts":         int64(0),
				"restoreInterruptions":    int64(0),
				"postRestoreCrashCount":   int64(0),
				"containerName":           "trainer",
				"crossCluster":            true,
				"lastTransitionTime":      now.Format(time.RFC3339),
			},
		}}
		sig0 := workloadStateSlotSignature(sm, now)
		if !strings.Contains(sig0, snapN+"|mk-bkt|6|0|0|true|") {
			t.Fatalf("expected non-empty signature containing rebuilt N=6 slot with zero P counters, got %q", sig0)
		}
		smWithP := sm.DeepCopy()
		_ = unstructured.SetNestedField(smWithP.Object, int64(1), "status", "restoreAttempts")
		sigBoth := workloadStateSlotSignature(smWithP, now)
		if !strings.Contains(sigBoth, snapN+"|mk-bkt|6|") || !strings.Contains(sigBoth, snapP+"|mk-bkt|1|") {
			t.Fatalf("expected signature to include both N and P slots, got %q", sigBoth)
		}
		smCold := sm.DeepCopy()
		_ = unstructured.SetNestedField(smCold.Object, "Migrating (ColdRestart)", "status", "phase")
		if got := workloadStateSlotSignature(smCold, now); got != "" {
			t.Fatalf("expected ColdRestart not to synthesize N=6 slot, got %q", got)
		}

		wl := makeAdmittedKueueWorkload("wl-r6", "batch/v1", workload.KindJob, "repair-n6", "job-r6", "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
		c := &Controller{
			clientset:   k8sfake.NewSimpleClientset(),
			dynClient:   dyn,
			gcsClient:   gcsCli,
			localBucket: "mk-bkt",
			nowFn:       func() time.Time { return now },
			log:         logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: "repair-n6", LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: "repair-n6",
			OwnerAPIVer: "batch/v1", OwnerUID: "job-r6",
			FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-r6",
			CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)

		gotWL, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-r6", metav1.GetOptions{})
		if !hasWorkloadEvictedCondition(gotWL) {
			t.Fatal("expected stockout eviction after checked sync")
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load repaired state: ws=%+v err=%v", ws, err)
		}
		if nSlot, ok := ws.Ext.FindSlot(snapN, "mk-bkt"); !ok || nSlot.Attempts != 6 || !nSlot.Exhausted {
			t.Fatalf("expected N repaired to attempts=6 exhausted, got ok=%v slot=%+v", ok, nSlot)
		}

		// Remote hydration skips exhausted N and selects P.
		remote := &Controller{
			clientset:   k8sfake.NewSimpleClientset(),
			dynClient:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds()),
			gcsClient:   gcsCli,
			localBucket: "mk-bkt",
			nowFn:       func() time.Time { return now.Add(time.Minute) },
			log:         logr.Discard(),
		}
		_, st, _, err := remote.buildHydratedHibernautInMemory(ctx, desiredMigration{
			Namespace: "default", Name: "repair-n6", LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: "repair-n6",
			OwnerUID: "job-r6-remote", FallbackPolicy: workload.FallbackFail,
			PrebuiltWorkloadName: "wl-r6", CrossCluster: true,
		}, false)
		if err != nil {
			t.Fatalf("remote hydration: %v", err)
		}
		if st["phase"] != "Migrating" || st["restoreTargetSnapshotID"] != snapP || st["exhaustedSnapshotID"] != snapN {
			t.Fatalf("expected remote hydration to skip N and target P, got status=%+v", st)
		}
	})
}

func TestWorkloadStateV2FixedEpochSyncRaceAndBaselines(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 10, 0, 0, time.UTC)
	hmacKey := []byte("controller-epoch-hmac-key-012345")

	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)

	snap1 := workload.FormatShardedSnapshotID("ep-job-0", time.Unix(1797001200, 0))
	snap0 := workload.FormatShardedSnapshotID("ep-job-0", time.Unix(1797001150, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")

	t.Run("cas_race_with_healthy_reset_does_not_resurrect_stale_counters", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		for _, tc := range []struct {
			name      string
			initEpoch uint64
			seedV2    bool
		}{
			{name: "epoch_2_to_3", initEpoch: 2, seedV2: true},
			{name: "epoch_0_to_1", initEpoch: 0, seedV2: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defer fakeGCS.setFault(nil)
				key := "default/race-" + tc.name
				var initExt *gcsstore.WorkloadStateExt
				if tc.seedV2 {
					initExt = &gcsstore.WorkloadStateExt{
						V: 2, ResetEpoch: tc.initEpoch,
						Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
					}
				}
				if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "race-" + tc.name,
					HibernautUID: "sm-race", ContainerName: "trainer",
					LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
					UpdatedAt: now.Add(-10 * time.Second), Ext: initExt,
				}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
					t.Fatal(err)
				}

				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]any{"name": "race-" + tc.name, "namespace": "default", "uid": "sm-race"},
					"spec": map[string]any{
						"workloadKind": workload.KindJob, "workloadName": "race-" + tc.name,
						"logicalKey": key, "fallbackPolicy": workload.FallbackFail,
					},
					"status": map[string]any{
						"phase": "Resumed", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
						"containerName": "trainer", "crossCluster": true,
						"restoreAttempts": int64(2), "restoreInterruptions": int64(3), "postRestoreCrashCount": int64(1),
						"lastTransitionTime": now.Add(-10 * time.Second).Format(time.RFC3339),
					},
				}}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
				c := &Controller{
					clientset:   k8sfake.NewSimpleClientset(),
					dynClient:   dyn,
					gcsClient:   gcsCli,
					localBucket: "mk-bkt",
					nowFn:       func() time.Time { return now },
					log:         logr.Discard(),
				}

				var raced atomic.Bool
				var bumpErr atomic.Value
				fakeGCS.setFault(func(r *http.Request, _, obj string) int {
					if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") && raced.CompareAndSwap(false, true) {
						// Simulate agent 60s healthy reset landing between controller's
						// live CR read and its first CAS upload attempt.
						zeroed := sm.DeepCopy()
						_ = unstructured.SetNestedField(zeroed.Object, int64(0), "status", "restoreAttempts")
						_ = unstructured.SetNestedField(zeroed.Object, int64(0), "status", "restoreInterruptions")
						_ = unstructured.SetNestedField(zeroed.Object, int64(0), "status", "postRestoreCrashCount")
						_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, zeroed, metav1.UpdateOptions{})
						if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
							LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "race-" + tc.name,
							HibernautUID: "sm-race", ContainerName: "trainer",
							LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
							UpdatedAt: now.Add(time.Second),
						}, gcsstore.WorkloadStateSaveOptions{
							BumpResetEpoch:      true,
							ResetSnapshotID:     snap1,
							ResetSnapshotBucket: "mk-bkt",
						}); err != nil {
							bumpErr.Store(err)
						}
						return http.StatusPreconditionFailed
					}
					return 0
				})

				res, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{})
				if err != nil {
					t.Fatalf("syncWorkloadStateToGCSWithOptions: %v", err)
				}
				if be := bumpErr.Load(); be != nil {
					t.Fatalf("simulated agent bump failed: %v", be)
				}
				if !raced.Load() || !res.epochSuperseded {
					t.Fatalf("expected CAS race and epochSuperseded=true, got raced=%v res=%+v", raced.Load(), res)
				}
				ws, err := gcsCli.LoadWorkloadState(ctx, key)
				if err != nil || ws == nil || ws.Ext == nil {
					t.Fatalf("load final state: ws=%+v err=%v", ws, err)
				}
				if ws.Ext.ResetEpoch != tc.initEpoch+1 {
					t.Fatalf("expected ResetEpoch=%d, got %d", tc.initEpoch+1, ws.Ext.ResetEpoch)
				}
				if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); ok {
					t.Fatalf("expected stale counters NOT resurrected into epoch %d, got %+v", ws.Ext.ResetEpoch, slot)
				}
			})
		}
	})

	t.Run("delayed_cross_cluster_sync_omits_stale_non_security_slots", func(t *testing.T) {
		const key = "default/delayed-xc"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "delayed-xc",
			HibernautUID: "sm-cluster-b", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(-10 * time.Second),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smA := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name": "delayed-xc", "namespace": "default", "uid": "sm-cluster-a",
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "1"},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindJob, "workloadName": "delayed-xc",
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
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smA)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		if err := c.syncWorkloadStateToGCS(ctx, smA, key); err != nil {
			t.Fatalf("delayed sync: %v", err)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load delayed state: ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); ok {
			t.Fatalf("expected stale non-security slot omitted, got %+v", slot)
		}

		// SecurityFingerprintMismatch is still preserved across the delayed guard.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "delayed-xc",
			HibernautUID: "sm-cluster-b", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(time.Second),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smSec := smA.DeepCopy()
		_ = unstructured.SetNestedField(smSec.Object, workload.EventReasonSecurityFingerprintMismatch, "status", "failureReason")
		_ = unstructured.SetNestedField(smSec.Object, snap1, "status", "exhaustedSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smSec, metav1.UpdateOptions{})
		if err := c.syncWorkloadStateToGCS(ctx, smSec, key); err != nil {
			t.Fatalf("delayed security sync: %v", err)
		}
		wsSec, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || wsSec == nil || wsSec.Ext == nil {
			t.Fatalf("load delayed security state: ws=%+v err=%v", wsSec, err)
		}
		if slot, ok := wsSec.Ext.FindSlot(snap1, "mk-bkt"); !ok || !slot.Exhausted || slot.Reason != workload.EventReasonSecurityFingerprintMismatch {
			t.Fatalf("expected SecurityFingerprintMismatch preserved, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("reconcile_clears_slot_sig_on_empty_and_on_superseded_epoch", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: "sig-job", Namespace: "default", UID: "uid-sig-job",
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationCrossCluster: "true"},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers: []corev1.Container{{
							Name: "trainer", Image: "img:v1",
							Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
						}},
					},
				},
			},
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name": "sig-job", "namespace": "default", "uid": "sm-sig",
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": "sig-job", "uid": "uid-sig-job", "controller": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindJob, "workloadName": "sig-job",
				"logicalKey": "default/sig-job", "fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]any{
				"phase": "Resumed", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreAttempts": int64(0), "lastTransitionTime": now.Add(-10 * time.Second).Format(time.RFC3339),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset:          k8sfake.NewSimpleClientset(job),
			dynClient:          dyn,
			gcsClient:          gcsCli,
			localBucket:        "mk-bkt",
			nowFn:              func() time.Time { return now },
			lastStateHeartbeat: map[string]time.Time{"default/sig-job": time.Now()},
			lastStateSlotSig:   map[string]string{"default/sig-job": snap1 + "|mk-bkt|1|0|0|false|"},
			log:                logr.Discard(),
		}
		var posts atomic.Int32
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				posts.Add(1)
			}
			return 0
		})
		c.reconcileWorkloads(ctx)
		if posts.Load() != 0 {
			t.Fatalf("expected 0 state.json syncs when heartbeat is fresh and slotSig is empty, got %d", posts.Load())
		}
		if _, exists := c.lastStateSlotSig["default/sig-job"]; exists {
			t.Fatalf("expected lastStateSlotSig deleted on empty slotSig, got %+v", c.lastStateSlotSig)
		}

		// When slot sync is superseded by a concurrent epoch bump, lastStateSlotSig is not cached.
		sm1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "sig-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm1.Object, int64(1), "status", "restoreAttempts")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm1, metav1.UpdateOptions{})
		var raced atomic.Bool
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") && raced.CompareAndSwap(false, true) {
				_, _ = gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
					LogicalKey: "default/sig-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "sig-job",
					HibernautUID: "sm-sig", ContainerName: "trainer",
					LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
					UpdatedAt: now.Add(time.Second),
				}, gcsstore.WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: snap1, ResetSnapshotBucket: "mk-bkt"})
				return http.StatusPreconditionFailed
			}
			return 0
		})
		c.reconcileWorkloads(ctx)
		if !raced.Load() {
			t.Fatal("expected reconcileWorkloads to trigger slot sync after clearing stale signature")
		}
		if _, exists := c.lastStateSlotSig["default/sig-job"]; exists {
			t.Fatalf("expected lastStateSlotSig NOT cached on superseded epoch, got %+v", c.lastStateSlotSig)
		}
	})

	t.Run("baseline_clears_when_attempts_below_positive_base_and_keeps_zero", func(t *testing.T) {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name": "b-job", "namespace": "default",
				"annotations": map[string]any{
					workload.AnnotationHydratedRestoreSnapshot: snap1,
					workload.AnnotationHydratedRestoreAttempts: "1",
				},
			},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "previousSnapshotID": snap0,
				"restoreAttempts": int64(0), "crossCluster": true,
			},
		}}
		if clr, seed, _ := desiredHydratedRestoreBaselineChange(sm, true); !clr || seed != "" {
			t.Fatalf("expected positive baseline cleared when attempts=0 in Migrating, got clr=%v seed=%q", clr, seed)
		}
		sm.SetAnnotations(map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap0,
			workload.AnnotationHydratedRestoreAttempts: "0",
		})
		_ = unstructured.SetNestedField(sm.Object, snap0, "status", "restoreTargetSnapshotID")
		if clr, seed, _ := desiredHydratedRestoreBaselineChange(sm, true); clr || seed != "" {
			t.Fatalf("expected seeded zero baseline preserved on N-1 fallback, got clr=%v seed=%q", clr, seed)
		}
	})
}

func TestWorkloadStateV2ImplicitRollbackAndExpiryPromotion(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 20, 0, 0, time.UTC)
	hmacKey := []byte("controller-rb-hmac-key-012345678")

	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)

	snapP := workload.FormatShardedSnapshotID("rb-job-0", time.Unix(1797001300, 0))
	snapN := workload.FormatShardedSnapshotID("rb-job-0", time.Unix(1797001400, 0))
	snapMissing := workload.FormatShardedSnapshotID("rb-job-0", time.Unix(1797001500, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapP, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapN, "trainer")

	makePodAndJob := func(name string) (*batchv1.Job, []byte) {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)},
		}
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
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return job, raw
	}

	makeSM := func(name, lastID string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"annotations": map[string]any{
					workload.AnnotationHydratedRestoreSnapshot: lastID,
					workload.AnnotationHydratedRestoreAttempts: "3",
				},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindJob, "workloadName": name,
				"logicalKey": "default/" + name, "fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": lastID, "snapshotBucket": "mk-bkt",
				"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreAttempts": int64(4), "restoreInterruptions": int64(5), "postRestoreCrashCount": int64(2),
				"failureReason": "old-n-reason",
			},
		}}
	}

	t.Run("healthy_n_does_zero_state_reads", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		var stateGets atomic.Int32
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				stateGets.Add(1)
			}
			return 0
		})
		job, raw := makePodAndJob("rb-healthy")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), makeSM("rb-healthy", snapN))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed {
			t.Fatalf("expected healthy N allowed, got %+v", resp.Result)
		}
		if stateGets.Load() != 0 {
			t.Fatalf("expected 0 state.json GETs on healthy N, got %d", stateGets.Load())
		}
	})

	t.Run("implicit_rollback_defers_503_rejects_exhausted_and_seeds_viable", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/rb-exh", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "rb-exh",
			LastSnapshotID: snapMissing, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 6, Exhausted: true}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		jobExh, rawExh := makePodAndJob("rb-exh")
		dynExh := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), makeSM("rb-exh", snapMissing))
		cExh := &Controller{
			clientset: k8sfake.NewSimpleClientset(jobExh), dynClient: dynExh, gcsClient: gcsCli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		resp503 := cExh.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawExh}})
		if resp503.Allowed || resp503.Result == nil || resp503.Result.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500 on transient state.json read, got allowed=%v result=%+v", resp503.Allowed, resp503.Result)
		}
		fakeGCS.setFault(nil)
		resp403 := cExh.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawExh}})
		if resp403.Allowed || resp403.Result == nil || resp403.Result.Code != http.StatusForbidden {
			t.Fatalf("expected 403 rejecting exhausted N-1, got allowed=%v result=%+v", resp403.Allowed, resp403.Result)
		}

		// Viable N-1 seeds target, all 3 counters, clears failureReason, and stamps baseline.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/rb-ok", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "rb-ok",
			LastSnapshotID: snapMissing, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{
					SnapshotID: snapP, Bucket: "mk-bkt",
					Attempts: 2, Interruptions: 3, PostRestoreCrashCount: 1,
				}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		jobOK, rawOK := makePodAndJob("rb-ok")
		dynOK := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), makeSM("rb-ok", snapMissing))
		cOK := &Controller{
			clientset: k8sfake.NewSimpleClientset(jobOK), dynClient: dynOK, gcsClient: gcsCli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		respOK := cOK.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawOK}})
		if !respOK.Allowed || !strings.Contains(string(respOK.Patch), snapP) {
			t.Fatalf("expected viable N-1 rollback admitted targeting %s, got allowed=%v result=%+v", snapP, respOK.Allowed, respOK.Result)
		}
		gotSM, _ := dynOK.Resource(hibernautGVR).Namespace("default").Get(ctx, "rb-ok", metav1.GetOptions{})
		rt, _, _ := unstructured.NestedString(gotSM.Object, "status", "restoreTargetSnapshotID")
		att, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreInterruptions")
		crash, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "postRestoreCrashCount")
		fr, _, _ := unstructured.NestedString(gotSM.Object, "status", "failureReason")
		if rt != snapP || att != 2 || intr != 3 || crash != 1 || fr != "" {
			t.Fatalf("unexpected seeded rollback status: rt=%q att=%d intr=%d crash=%d fr=%q", rt, att, intr, crash, fr)
		}
		if gotSM.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			gotSM.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("unexpected seeded rollback baseline annotations: %+v", gotSM.GetAnnotations())
		}
	})

	t.Run("expiry_promotion_defers_503_rejects_exhausted_and_seeds_viable", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		makeExpSM := func(name string) *unstructured.Unstructured {
			sm := makeSM(name, snapN)
			anns := sm.GetAnnotations()
			anns[workload.AnnotationMaxSnapshotAge] = "1h"
			sm.SetAnnotations(anns)
			_ = unstructured.SetNestedField(sm.Object, now.Add(-2*time.Hour).Format(time.RFC3339), "status", "lastSnapshotCreatedAt")
			_ = unstructured.SetNestedField(sm.Object, now.Add(-10*time.Minute).Format(time.RFC3339), "status", "previousSnapshotCreatedAt")
			_ = unstructured.SetNestedField(sm.Object, snapN, "status", "restoreTargetSnapshotID")
			return sm
		}

		// Exhausted prev: first defer on 503, then reject without deleting unexpired prev.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/exp-exh", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "exp-exh",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 6, Exhausted: true}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smExh := makeExpSM("exp-exh")
		dynExh := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smExh)
		cExh := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynExh, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		_, exp503, _, _, err503 := cExh.expireStaleSnapshotsIfNeededChecked(ctx, smExh, "default", nil, nil, false)
		if err503 == nil || exp503 {
			t.Fatalf("expected expiry promotion deferred on 503, got exp=%v err=%v", exp503, err503)
		}
		fakeGCS.setFault(nil)
		outExh, expired, failClosed, _, err := cExh.expireStaleSnapshotsIfNeededChecked(ctx, smExh, "default", nil, nil, false)
		if err != nil || !expired || !failClosed {
			t.Fatalf("expected exhausted prev rejected under Fail, got exp=%v fail=%v err=%v", expired, failClosed, err)
		}
		ph, _, _ := unstructured.NestedString(outExh.Object, "status", "phase")
		last, _, _ := unstructured.NestedString(outExh.Object, "status", "lastSnapshotID")
		gcDel, _, _ := unstructured.NestedInt64(outExh.Object, "status", "gcDeletedSnapshots")
		if ph != "Failed" || last != "" || gcDel != 1 {
			t.Fatalf("expected Failed, empty lastSnapshotID, gcDeletedSnapshots=1 (only expired N), got phase=%q last=%q gcDel=%d", ph, last, gcDel)
		}

		// Viable prev: seeds prev's 2/1/1 (not N's 4/5/2), clears failureReason, seeds baseline, syncs.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/exp-ok", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "exp-ok",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{
					SnapshotID: snapP, Bucket: "mk-bkt",
					Attempts: 2, Interruptions: 1, PostRestoreCrashCount: 1,
				}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		smOK := makeExpSM("exp-ok")
		dynOK := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smOK)
		cOK := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynOK, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		outOK, expOK, _, _, err := cOK.expireStaleSnapshotsIfNeededChecked(ctx, smOK, "default", nil, nil, false)
		if err != nil || expOK {
			t.Fatalf("expected viable prev promoted, got exp=%v err=%v", expOK, err)
		}
		lastOK, _, _ := unstructured.NestedString(outOK.Object, "status", "lastSnapshotID")
		rtOK, _, _ := unstructured.NestedString(outOK.Object, "status", "restoreTargetSnapshotID")
		att, _, _ := unstructured.NestedInt64(outOK.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(outOK.Object, "status", "restoreInterruptions")
		crash, _, _ := unstructured.NestedInt64(outOK.Object, "status", "postRestoreCrashCount")
		fr, _, _ := unstructured.NestedString(outOK.Object, "status", "failureReason")
		if lastOK != snapP || rtOK != "" || att != 2 || intr != 1 || crash != 1 || fr != "" {
			t.Fatalf("unexpected promoted status: last=%q rt=%q att=%d intr=%d crash=%d fr=%q", lastOK, rtOK, att, intr, crash, fr)
		}
		if outOK.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			outOK.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("unexpected promoted baseline annotations: %+v", outOK.GetAnnotations())
		}
		wsOK, err := gcsCli.LoadWorkloadState(ctx, "default/exp-ok")
		if err != nil || wsOK == nil || wsOK.Ext == nil {
			t.Fatalf("load promoted state: ws=%+v err=%v", wsOK, err)
		}
		if slot, ok := wsOK.Ext.FindSlot(snapP, "mk-bkt"); !ok || slot.Attempts != 2 || slot.Interruptions != 1 || slot.PostRestoreCrashCount != 1 {
			t.Fatalf("expected synced slot 2/1/1 (not N's 4/5/2), got ok=%v slot=%+v", ok, slot)
		}
	})
}

func TestStockoutLiveChecksWatchdogPromotionAndDeploymentEmptyFailedHalt(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 30, 0, 0, time.UTC)
	hmacKey := []byte("controller-so-hmac-key-012345678")

	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)

	snap1 := workload.FormatShardedSnapshotID("so-job-0", time.Unix(1797001600, 0))
	snap2 := workload.FormatShardedSnapshotID("so-job-0", time.Unix(1797001700, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap2, "trainer")

	t.Run("stockout_defers_on_live_get_503_snapshotting_invalid_key_and_dirty_sibling", func(t *testing.T) {
		sm0 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "g-0", "namespace": "default", "uid": "sm-g0"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": "default/g-0"},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
			},
		}}
		sm1 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "g-1", "namespace": "default", "uid": "sm-g1"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": "default/g-1"},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(2),
			},
		}}
		wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0, sm1, wl)
		c := newTestGangController(t, kube, dyn, gcsCli, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }

		rec := &gang.Record{
			SchemaVersion: 1, ID: "uid-g", RootUID: "uid-g", Namespace: "default",
			RootKind: workload.KindJob, RootName: "g", Size: 2, Gen: 1, Rev: 1,
			Phase: gang.PhaseSuspended, CrossCluster: true, WKey: "default/g",
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "default", HibernautName: "g-0", State: gang.MemberCommitted},
				1: {Index: 1, Namespace: "default", HibernautName: "g-1", State: gang.MemberCommitted},
			},
		}
		if _, _, err := c.mutateGangRecord(ctx, "uid-g", func(*gang.Record) (*gang.Record, bool, error) {
			return rec, true, nil
		}); err != nil {
			t.Fatal(err)
		}

		pod0 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "g-0", Namespace: "default", UID: "p-g0",
			Annotations: map[string]string{gang.AnnGangID: "uid-g"},
		}}
		dm := desiredMigration{
			Namespace: "default", Name: "g-0", LogicalKey: "default/g-0",
			WorkloadKind: workload.KindJob, WorkloadName: "g",
			OwnerAPIVer: "batch/v1", OwnerUID: "uid-g", CrossCluster: true,
		}
		assertNotEvicted := func(label string) {
			t.Helper()
			got, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g", metav1.GetOptions{})
			if hasWorkloadEvictedCondition(got) {
				t.Fatalf("%s: expected stockout eviction deferred", label)
			}
		}

		// 1. Live GET 503 defers.
		var failGet atomic.Bool
		failGet.Store(true)
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if failGet.Load() && a.(k8stesting.GetAction).GetName() == "g-0" {
				return true, nil, apierrors.NewServiceUnavailable("boom")
			}
			return false, nil, nil
		})
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		assertNotEvicted("live GET 503")
		failGet.Store(false)

		// 2. UID mismatch aborts.
		staleUID := sm0.DeepCopy()
		staleUID.SetUID("sm-g0-old")
		c.evictWorkloadOnStockout(ctx, staleUID, dm, pod0, 5*time.Minute)
		assertNotEvicted("UID mismatch")

		// 3. Live Snapshotting defers even when cached sm0 is Migrating.
		snapSM := sm0.DeepCopy()
		_ = unstructured.SetNestedField(snapSM.Object, "Snapshotting", "status", "phase")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, snapSM, metav1.UpdateOptions{})
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		assertNotEvicted("live Snapshotting")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm0, metav1.UpdateOptions{})

		// 4. Invalid logicalKey with non-empty lastSnapshotID defers.
		badDM := dm
		badDM.LogicalKey = "other-ns/g-0"
		c.evictWorkloadOnStockout(ctx, sm0, badDM, pod0, 5*time.Minute)
		assertNotEvicted("invalid logicalKey")

		// 5. Dirty gang sibling (unsynced slot signature) defers.
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		assertNotEvicted("dirty sibling slot signature")

		// 6. Sibling slot synced, but pending retry defers.
		c.lastStateSlotSig = map[string]string{"default/g-1": workloadStateSlotSignature(sm1, now)}
		c.markWorkloadStateSyncRetry("default/g-1", now)
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		assertNotEvicted("sibling pending retry")
		c.clearWorkloadStateSyncRetry("default/g-1")

		// 7. Sibling Snapshotting defers.
		sm1Snap := sm1.DeepCopy()
		_ = unstructured.SetNestedField(sm1Snap.Object, "Snapshotting", "status", "phase")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm1Snap, metav1.UpdateOptions{})
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		assertNotEvicted("sibling Snapshotting")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm1, metav1.UpdateOptions{})

		// 8. Once sibling is clean, eviction succeeds.
		c.evictWorkloadOnStockout(ctx, sm0, dm, pod0, 5*time.Minute)
		got, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g", metav1.GetOptions{})
		if !hasWorkloadEvictedCondition(got) {
			t.Fatal("expected stockout eviction once live checks and gang sibling are clean")
		}
	})

	t.Run("watchdog_promotion_inside_60s_clears_counters_and_commits_new_snapshot", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		const key = "default/wd-job"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "wd-job",
			HibernautUID: "sm-wd", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(-30 * time.Second),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 2,
				Slots: []gcsstore.WorkloadStateSlot{{
					SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2, Interruptions: 5, PostRestoreCrashCount: 1,
				}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		makeWDSM := func(name string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name},
				"status": map[string]any{
					"phase":                    "Snapshotting",
					"lastSnapshotID":           snap1,
					"snapshotBucket":           "mk-bkt",
					"inProgressSnapshotID":     snap2,
					"inProgressSnapshotBucket": "mk-bkt",
					"containerName":            "trainer",
					"crossCluster":             true,
					"restoreAttempts":          int64(2),
					"restoreInterruptions":     int64(5),
					"postRestoreCrashCount":    int64(1),
					"failureReason":            "prior-failure",
					"lastTransitionTime":       now.Add(-20 * time.Second).Format(time.RFC3339),
					"captureDeadline":          now.Add(-45 * time.Second).Format(time.RFC3339),
				},
			}}
		}
		sm := makeWDSM("wd-job")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{Namespace: "default", Name: "wd-job", LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: "wd-job", CrossCluster: true}
		out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		last, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
		att, _, _ := unstructured.NestedInt64(out.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(out.Object, "status", "restoreInterruptions")
		crash, _, _ := unstructured.NestedInt64(out.Object, "status", "postRestoreCrashCount")
		fr, _, _ := unstructured.NestedString(out.Object, "status", "failureReason")
		if last != snap2 || att != 0 || intr != 0 || crash != 0 || fr != "" {
			t.Fatalf("unexpected promoted status: last=%q att=%d intr=%d crash=%d fr=%q", last, att, intr, crash, fr)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load watchdog state: ws=%+v err=%v", ws, err)
		}
		if ws.Ext.ResetEpoch != 3 {
			t.Fatalf("expected NewSnapshotCommit to bump ResetEpoch 2 -> 3, got %d", ws.Ext.ResetEpoch)
		}
		if slot, ok := ws.Ext.FindSlot(snap2, "mk-bkt"); ok {
			t.Fatalf("expected no stale slot on promoted snap2, got %+v", slot)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 {
			t.Fatalf("expected previous snap1 slot preserved, got ok=%v slot=%+v", ok, slot)
		}

		// Sync failure marks retry pending.
		smErr := makeWDSM("wd-err")
		dynErr := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smErr)
		cErr := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dynErr, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		_ = cErr.reconcileInterruptedOrSupersededSnapshots(ctx, smErr, desiredMigration{
			Namespace: "default", Name: "wd-err", LogicalKey: "default/wd-err",
			WorkloadKind: workload.KindJob, WorkloadName: "wd-err", CrossCluster: true,
		})
		if pending, _ := cErr.workloadStateSyncRetryState("default/wd-err", now); !pending {
			t.Fatal("expected workloadStateSyncRetryState pending after watchdog promotion sync error")
		}
	})

	t.Run("deployment_signed_empty_failed_halts_same_template_and_allows_rollout", func(t *testing.T) {
		tpl1 := corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "d", workload.LabelPodTemplateHash: "h1"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}}},
		}
		tpl2 := corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "d", workload.LabelPodTemplateHash: "h2"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v2"}}},
		}
		th1, err := workload.ComputeTemplateHashV2(&tpl1)
		if err != nil {
			t.Fatal(err)
		}
		th2, err := workload.ComputeTemplateHashV2(&tpl2)
		if err != nil {
			t.Fatal(err)
		}
		const key = "default/dep-fail"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "dep-fail",
			OwnerUID: "dep-uid", PrebuiltWorkloadName: "wl-dep",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Suspended",
			FallbackPolicy: workload.FallbackFail, UpdatedAt: now.Add(-time.Minute),
			Ext: &gcsstore.WorkloadStateExt{V: 2, TemplateHashV2: th1, ResetEpoch: 1},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "dep-fail",
			OwnerUID: "dep-uid", PrebuiltWorkloadName: "wl-dep",
			LastSnapshotID: "", Phase: "Failed", FallbackPolicy: workload.FallbackFail, UpdatedAt: now,
		}, gcsstore.WorkloadStateSaveOptions{ExcludedSnapshotIDs: []string{snap1}}); err != nil {
			t.Fatal(err)
		}

		c := &Controller{
			clientset:   k8sfake.NewSimpleClientset(),
			dynClient:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds()),
			gcsClient:   gcsCli,
			localBucket: "mk-bkt",
			nowFn:       func() time.Time { return now },
			log:         logr.Discard(),
		}
		baseDM := desiredMigration{
			Namespace: "default", Name: "dep-fail", LogicalKey: key,
			WorkloadKind: workload.KindDeployment, WorkloadName: "dep-fail",
			OwnerUID: "dep-uid-2", PrebuiltWorkloadName: "wl-dep",
			FallbackPolicy: workload.FallbackFail, CrossCluster: true,
			DeploymentReplicas: ptr.To(int32(1)),
		}

		sameDM := baseDM
		sameDM.TemplateHash = "h1"
		sameDM.TemplateHashV2 = th1
		_, stSame, _, err := c.buildHydratedHibernautInMemory(ctx, sameDM, false)
		if err != nil || stSame["phase"] != "Failed" {
			t.Fatalf("expected same TemplateHashV2 to halt Failed, got status=%+v err=%v", stSame, err)
		}

		newDM := baseDM
		newDM.TemplateHash = "h2"
		newDM.TemplateHashV2 = th2
		_, stNew, _, err := c.buildHydratedHibernautInMemory(ctx, newDM, false)
		if err != nil || stNew["phase"] != "Pending" {
			t.Fatalf("expected new TemplateHashV2 rollout to start Pending, got status=%+v err=%v", stNew, err)
		}

		// Transient ReplicaSet GET error fails closed when dm.TemplateHashV2 is empty.
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dep-fail-h1", Namespace: "default", UID: "rs-1",
				Labels: map[string]string{workload.LabelPodTemplateHash: "h1"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "Deployment", Name: "dep-fail", UID: "dep-uid-2",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1)), Template: tpl1},
		}
		rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = rsIdx.Add(rs)
		kubeErr := k8sfake.NewSimpleClientset(rs)
		kubeErr.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("rs blip")
		})
		cErr := &Controller{
			clientset: kubeErr, dynClient: c.dynClient, gcsClient: gcsCli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now },
			rsLister: appslisters.NewReplicaSetLister(rsIdx), log: logr.Discard(),
		}
		cErr.informersSynced.Store(true)
		if _, _, _, err := cErr.buildHydratedHibernautInMemory(ctx, baseDM, false); err == nil || !strings.Contains(err.Error(), "rs blip") {
			t.Fatalf("expected deployRSErr to fail closed, got %v", err)
		}

		// Legacy signed v1 empty Failed stays excluded for Deployments.
		const v1Key = "default/dep-fail-v1"
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: v1Key, Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "dep-fail-v1",
			PrebuiltWorkloadName: "wl-dep", LastSnapshotID: "", Phase: "Failed",
			FallbackPolicy: workload.FallbackFail, UpdatedAt: now,
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		v1DM := sameDM
		v1DM.Name = "dep-fail-v1"
		v1DM.WorkloadName = "dep-fail-v1"
		v1DM.LogicalKey = v1Key
		_, stV1, _, err := c.buildHydratedHibernautInMemory(ctx, v1DM, false)
		if err != nil || stV1["phase"] != "Pending" {
			t.Fatalf("expected legacy v1 empty Failed excluded for Deployment, got status=%+v err=%v", stV1, err)
		}
	})

	t.Run("gang_exhausted_admission_uses_strictest_fallback_policy", func(t *testing.T) {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "gf-0", "namespace": "default", "uid": "sm-gf0"},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "gf", "fallbackPolicy": workload.FallbackColdRestart},
			"status":   map[string]any{"phase": "Migrating", "lastSnapshotID": snap1, "exhaustedSnapshotID": snap1},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		rec := &gang.Record{
			SchemaVersion: 1, ID: "uid-gf", RootUID: "uid-gf", Namespace: "default",
			RootKind: workload.KindJob, RootName: "gf", Size: 2, Gen: 1, Rev: 1,
			Phase: gang.PhaseSuspended, FallbackPolicy: workload.FallbackFail,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "default", HibernautName: "gf-0", State: gang.MemberCommitted, SnapshotGen: 1, SnapshotID: snap1},
			},
		}
		gctx := &gangAdmissionContext{
			spec:           &gang.Spec{ID: "uid-gf", RootUID: "uid-gf", Namespace: "default", RootKind: workload.KindJob, RootName: "gf", Index: 0, Size: 2},
			rec:            rec,
			fallbackPolicy: workload.FallbackColdRestart,
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "gf-0", Namespace: "default", UID: "p-gf0",
			Annotations: map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackColdRestart},
		}}
		rt, rb := "", ""
		_, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, sm, workload.Target{Namespace: "default", HibernautName: "gf-0"}, "gf-0", true, &rt, &rb, nil)
		var forb *gangForbiddenAdmissionError
		if !errors.As(err, &forb) {
			t.Fatalf("expected forbidden error when rec.FallbackPolicy=Fail despite Pod ColdRestart, got %v", err)
		}
	})
}

func TestKueuePendingBothStartupAndMultiGroupLWSFirstStockout(t *testing.T) {
	ctx := context.Background()
	alwaysSynced := func() bool { return true }
	newIdx := func(objs ...runtime.Object) cache.Indexer {
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		for _, o := range objs {
			_ = idx.Add(o)
		}
		return idx
	}

	t.Run("pending_both_unsynced_or_forbidden_retains_and_defers_only_kueue_gangs", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			state optionalCRDState
		}{
			{name: "unsynced", state: optionalCRDStateUnsynced},
			{name: "forbidden", state: optionalCRDStateForbidden},
		} {
			t.Run(tc.name, func(t *testing.T) {
				kueueJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
					Name: "kj", Namespace: "default", UID: "uid-kj",
					Labels: map[string]string{workload.LabelKueueQueueName: "team-q"},
				}}
				pgJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
					Name: "pgj", Namespace: "default", UID: "uid-pgj",
					Labels: map[string]string{workload.LabelKueuePodGroupName: "pg-1"},
				}}
				plainJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
					Name: "pj", Namespace: "default", UID: "uid-pj",
				}}
				makeSurvivor := func(name, uid string) *corev1.Pod {
					return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: "default", UID: types.UID(uid),
						Annotations: map[string]string{gang.AnnGangDirective: `{"gen":2,"phase":"Escalating","capture":true}`},
					}}
				}
				kube := k8sfake.NewSimpleClientset(
					kueueJob, pgJob, plainJob,
					makeSurvivor("kj-1", "u-kj-1"),
					makeSurvivor("pgj-1", "u-pgj-1"),
					makeSurvivor("pj-1", "u-pj-1"),
				)
				var deleted []string
				kube.PrependReactor("delete", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
					deleted = append(deleted, a.(k8stesting.DeleteAction).GetName())
					return false, nil, nil
				})
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
				c := newTestGangController(t, kube, dyn, nil, true)
				c.informersMu.Lock()
				c.jobLister = batchlisters.NewJobLister(newIdx(kueueJob, pgJob, plainJob))
				c.jobInformerSynced = alwaysSynced
				c.pendingOptionalGVRs = []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR}
				c.optionalCRDStates = map[schema.GroupVersionResource]optionalCRDState{
					kueueWorkloadV1Beta2GVR: tc.state,
					kueueWorkloadV1Beta1GVR: optionalCRDStateAbsent,
				}
				c.informersMu.Unlock()
				c.informersSynced.Store(true)

				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
					"metadata": map[string]any{"name": "kj", "namespace": "default", "annotations": map[string]any{annOwnerUID: "uid-kj"}},
					"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "kj"},
				}}
				if !c.hasUnfinishedKueueWorkloadForHibernaut(ctx, sm) {
					t.Fatal("expected retention to keep snapshot when both Kueue GVRs pending and one unavailable")
				}

				makeRec := func(name, uid string) *gang.Record {
					return &gang.Record{
						SchemaVersion: 1, ID: uid, RootUID: uid, Namespace: "default",
						RootKind: workload.KindJob, RootName: name, Size: 2, Gen: 2, Rev: 1,
						Phase: gang.PhaseEscalating, CutMode: gang.ModeFullGang,
						Members: map[int]*gang.MemberRecord{
							0: {Index: 0, Namespace: "default", PodName: name + "-0", PodUID: "u-" + name + "-0", State: gang.MemberCommitted},
							1: {Index: 1, Namespace: "default", PodName: name + "-1", PodUID: "u-" + name + "-1", State: gang.MemberAligned},
						},
					}
				}
				kjRec := makeRec("kj", "uid-kj")
				c.driveGangEscalation(ctx, kjRec, specFromRecord(kjRec), gang.RootState{Exists: true})
				pgRec := makeRec("pgj", "uid-pgj")
				c.driveGangEscalation(ctx, pgRec, specFromRecord(pgRec), gang.RootState{Exists: true})
				if len(deleted) != 0 {
					t.Fatalf("expected Kueue gangs to defer escalation, got deleted=%v", deleted)
				}

				pjRec := makeRec("pj", "uid-pj")
				c.driveGangEscalation(ctx, pjRec, specFromRecord(pjRec), gang.RootState{Exists: true})
				if len(deleted) != 1 || deleted[0] != "pj-1" {
					t.Fatalf("expected standalone non-Kueue gang to escalate and delete pj-1, got deleted=%v", deleted)
				}
			})
		}

		// Both confirmed Absent returns None.
		cAbs := &Controller{log: logr.Discard()}
		cAbs.pendingOptionalGVRs = []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR}
		cAbs.optionalCRDStates = map[schema.GroupVersionResource]optionalCRDState{
			kueueWorkloadV1Beta2GVR: optionalCRDStateAbsent,
			kueueWorkloadV1Beta1GVR: optionalCRDStateAbsent,
		}
		cAbs.informersSynced.Store(true)
		if res := cAbs.matchKueueWorkloads(ctx, desiredMigration{Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "j"}); res.state != kueueMatchStateNone {
			t.Fatalf("expected None when both Kueue GVRs are Absent, got %+v", res)
		}
	})

	t.Run("first_stockout_of_pod_only_multi_group_lws_evicts_only_target_group", func(t *testing.T) {
		lws := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata":   map[string]any{"name": "lws-m", "namespace": "default", "uid": "uid-lws-m"},
			"spec":       map[string]any{"replicas": int64(2), "leaderWorkerTemplate": map[string]any{"size": int64(1)}},
		}}
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "lws-m", Namespace: "default", UID: "uid-sts-lws-m",
				Labels: map[string]string{
					labelEnabled:          "true",
					workload.LabelLWSName: "lws-m",
					workload.LabelLWSSize: "1",
				},
				Annotations: map[string]string{
					workload.AnnotationStockoutEvict: "1m",
					workload.AnnotationCrossCluster:  "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "leaderworkerset.x-k8s.io/v1",
					Kind:       workload.KindLWS,
					Name:       "lws-m",
					UID:        "uid-lws-m",
					Controller: ptr.To(true),
				}},
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To(int32(2)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "lws-m"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name: "trainer", Image: "img:v1",
							Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
						}},
					},
				},
			},
		}
		makeLWSPod := func(name, uid, groupIdx, pg string, pending bool) *corev1.Pod {
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: "default", UID: types.UID(uid),
					Labels: map[string]string{
						labelEnabled:                    "true",
						workload.LabelLWSName:           "lws-m",
						workload.LabelLWSSize:           "1",
						workload.LabelLWSGroupIndex:     groupIdx,
						workload.LabelKueuePodGroupName: pg,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1", Kind: workload.KindStatefulSet,
						Name: "lws-m", UID: "uid-sts-lws-m",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}}},
			}
			if pending {
				p.Status = corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionFalse,
						Reason:             corev1.PodReasonUnschedulable,
						LastTransitionTime: metav1.NewTime(time.Now().Add(-5 * time.Minute)),
					}},
				}
			} else {
				p.Status = corev1.PodStatus{Phase: corev1.PodRunning}
			}
			return p
		}
		pod0 := makeLWSPod("lws-m-0", "u-lws-0", "0", "pg-lws-0", true)
		pod1 := makeLWSPod("lws-m-1", "u-lws-1", "1", "pg-lws-1", false)
		wl0 := makeAdmittedKueueWorkload("wl-g0", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws-m", "uid-lws-m", "pg-lws-0")
		wl1 := makeAdmittedKueueWorkload("wl-g1", "leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws-m", "uid-lws-m", "pg-lws-1")

		kube := k8sfake.NewSimpleClientset(sts, pod0, pod1)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), lws, wl0, wl1)
		c := &Controller{clientset: kube, dynClient: dyn, log: logr.Discard()}
		evIdx := &kueueEvictionIndex{}
		evIdx.Upsert(wl0)
		evIdx.Upsert(wl1)
		c.informersMu.Lock()
		c.jobLister = batchlisters.NewJobLister(newIdx())
		c.jobInformerSynced = alwaysSynced
		c.stsLister = appslisters.NewStatefulSetLister(newIdx(sts))
		c.stsInformerSynced = alwaysSynced
		c.deployLister = appslisters.NewDeploymentLister(newIdx())
		c.deployInformerSynced = alwaysSynced
		c.podLister = corelisters.NewPodLister(newIdx(pod0, pod1))
		c.podInformerSynced = alwaysSynced
		c.lwsLister = cache.NewGenericLister(newIdx(lws), lwsGVR.GroupResource())
		c.lwsInformerSynced = alwaysSynced
		c.kueueEvictionIdx = evIdx
		c.kueueWorkloadInformerSynced = alwaysSynced
		c.informersMu.Unlock()
		c.informersSynced.Store(true)
		c.kueueEvictionIdxReady.Store(true)

		desired, _, err := c.collectDesiredMigrations(ctx)
		if err != nil {
			t.Fatalf("collectDesiredMigrations: %v", err)
		}
		var dm0, dm1 desiredMigration
		for _, dm := range desired {
			switch dm.Labels[workload.LabelKueuePodGroupName] {
			case "pg-lws-0":
				dm0 = dm
			case "pg-lws-1":
				dm1 = dm
			}
		}
		if dm0.Name == "" || dm1.Name == "" {
			t.Fatalf("expected distinct per-ordinal pod-group-name labels before first eviction, got %+v", desired)
		}
		if dm0.OwnerKind != "" || dm0.OwnerUID != "uid-sts-lws-m" {
			t.Fatalf("expected leader CR owner kept on StatefulSet, got kind=%q uid=%q", dm0.OwnerKind, dm0.OwnerUID)
		}
		if dm0.KueueOwnerKind != workload.KindLWS || dm0.KueueOwnerName != "lws-m" || dm0.KueueOwnerUID != "uid-lws-m" {
			t.Fatalf("unexpected match-only LWS owner: kind=%q name=%q uid=%q", dm0.KueueOwnerKind, dm0.KueueOwnerName, dm0.KueueOwnerUID)
		}

		sm0 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": dm0.Name, "namespace": "default", "uid": "sm-lws-0"},
			"spec":     map[string]any{"workloadKind": workload.KindStatefulSet, "workloadName": "lws-m", "logicalKey": dm0.LogicalKey},
			"status":   map[string]any{"phase": "Pending", "crossCluster": true},
		}}
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Create(ctx, sm0, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.checkStockoutFailover(ctx, sm0, dm0)

		got0, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g0", metav1.GetOptions{})
		got1, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g1", metav1.GetOptions{})
		if !hasWorkloadEvictedCondition(got0) || hasWorkloadEvictedCondition(got1) {
			t.Fatalf("expected only wl-g0 evicted, got wl0=%v wl1=%v", hasWorkloadEvictedCondition(got0), hasWorkloadEvictedCondition(got1))
		}

		// MultiGroupLWS with empty OwnerUID and name-matched LWS Workload is Ambiguous.
		noUID := desiredMigration{
			Namespace: "default", WorkloadKind: workload.KindLWS, WorkloadName: "lws-m",
			MultiGroupLWS: true,
		}
		if res := evIdx.Match(noUID); res.state != kueueMatchStateAmbiguous {
			t.Fatalf("expected Ambiguous for MultiGroupLWS with empty OwnerUID, got %+v", res)
		}
		if res := selectMatchingKueueWorkloadsTriState([]*unstructured.Unstructured{wl0}, noUID); res.state != kueueMatchStateAmbiguous {
			t.Fatalf("expected Ambiguous for single name-matched LWS Workload with empty OwnerUID, got %+v", res)
		}
	})
}
