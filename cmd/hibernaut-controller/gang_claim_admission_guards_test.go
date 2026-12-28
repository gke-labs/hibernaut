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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestClaimedGangColdAdmissionAbort(t *testing.T) {
	ctx := context.Background()
	mkSM := func(name, fb string, status map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "xc", "fallbackPolicy": fb, "logicalKey": "default/" + name},
			"status":   status,
		}}
	}
	newFixture := func(t *testing.T, now time.Time) (*gcsstore.Client, *casGangGCSServer, *k8sfake.Clientset, *gang.Spec, gcsstore.GangState) {
		t.Helper()
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-xc")
		job, _ := makeIndexedGangJobAndPod("default", "xc", id, 2, 0, "", "xc-0", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		seedShard0WithUID(t, kube, "cluster-a")
		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/xc", Namespace: "default",
			RootKind: workload.KindJob, RootName: "xc", Size: 2, SurvivorHold: true,
		}
		seedC := newTestGangController(t, kube, nil, gcs, true)
		st := makeCompleteTestGangState(seedC, spec, 2, now)
		st.CreatorClusterID = "cluster-src"
		st.CreatorRootUID = "src-uid"
		srv.setState(t, gcs, st)
		return gcs, srv, kube, spec, st
	}

	t.Run("cold_restart_exhausted_and_dry_run", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		gcs, srv, kube, spec, st := newFixture(t, now)
		sm0Name, _ := gangMemberIdentity(spec, 0)
		sm1Name, _ := gangMemberIdentity(spec, 1)
		snap1 := st.Members[1].SnapshotID
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(),
			mkSM(sm0Name, workload.FallbackColdRestart, map[string]any{"phase": "Pending"}),
			mkSM(sm1Name, workload.FallbackColdRestart, map[string]any{
				"phase": "Migrating (ColdRestart)", "lastSnapshotID": snap1, "snapshotBucket": "bkt",
				"exhaustedSnapshotID": snap1, "restoreAttempts": int64(6),
			}),
		)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.nowFn = func() time.Time { return now }

		admit := func(idx int, dryRun bool) (string, *gang.Record, error) {
			t.Helper()
			_, pod := makeIndexedGangJobAndPod("default", "xc", spec.ID, 2, idx, "", fmt.Sprintf("xc-%d", idx), "", "", false)
			sp := *spec
			sp.Index = idx
			name, _ := gangMemberIdentity(&sp, idx)
			sm, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			gctx := &gangAdmissionContext{
				spec: &sp, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1",
				crossCluster: true, hibernautName: name, logicalKey: c.gangMemberLogicalKey(&sp, idx),
				fallbackPolicy: workload.FallbackColdRestart,
			}
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, dryRun); err != nil {
				t.Fatalf("gangCommitAdmit(idx=%d, dryRun=%v): %v", idx, dryRun, err)
			}
			rt, rb := "", ""
			var warns []string
			_, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, sm, workload.Target{Namespace: "default", HibernautName: name}, name, dryRun, &rt, &rb, &warns)
			return rt, gctx.rec, err
		}

		rt0, rec0, err := admit(0, false)
		if err != nil || rt0 == "" || rec0.ClaimEpoch < 1 || rec0.Phase != gang.PhaseSuspended {
			t.Fatalf("expected claimed warm admit for idx 0, got rt=%q rec=%+v err=%v", rt0, rec0, err)
		}
		_, dryRec, err := admit(1, true)
		if err != nil || dryRec.Phase != gang.PhaseAborting {
			t.Fatalf("expected dry-run cold admit to simulate abort, got phase=%s err=%v", dryRec.Phase, err)
		}
		rt1, rec1, err := admit(1, false)
		if err != nil || rt1 != "" || rec1.Phase != gang.PhaseAborting {
			t.Fatalf("expected live cold admit to abort claimed gang, got rt=%q phase=%s err=%v", rt1, rec1.Phase, err)
		}
		c.waitGangManifestFlushes(ctx)
		c.waitGangFanOut(ctx)
		stored, _ := c.getGangRecord(ctx, spec.ID)
		if stored == nil || stored.Phase != gang.PhaseAborting {
			t.Fatalf("expected stored PhaseAborting, got %+v", stored)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone {
			t.Fatalf("expected manifest tombstoned after claimed abort, got %+v", got)
		}
	})

	t.Run("cold_restart_max_snapshot_age_expiry", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		var nowUnix atomic.Int64
		nowUnix.Store(now.Unix())
		gcs, srv, kube, spec, st := newFixture(t, now)
		sm0Name, _ := gangMemberIdentity(spec, 0)
		sm1Name, _ := gangMemberIdentity(spec, 1)
		created := now.Add(-50 * time.Minute).UTC().Format(time.RFC3339)
		mig := func(i int) map[string]any {
			return map[string]any{"phase": "Migrating", "lastSnapshotID": st.Members[i].SnapshotID, "snapshotBucket": "bkt", "lastSnapshotCreatedAt": created}
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(),
			mkSM(sm0Name, workload.FallbackColdRestart, mig(0)),
			mkSM(sm1Name, workload.FallbackColdRestart, mig(1)),
		)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.defaultMaxSnapshotAge = time.Hour
		c.nowFn = func() time.Time { return time.Unix(nowUnix.Load(), 0) }

		admit := func(idx int) (string, *gang.Record) {
			t.Helper()
			_, pod := makeIndexedGangJobAndPod("default", "xc", spec.ID, 2, idx, "", fmt.Sprintf("xc-%d", idx), "", "", false)
			sp := *spec
			sp.Index = idx
			name, _ := gangMemberIdentity(&sp, idx)
			sm, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			gctx := &gangAdmissionContext{
				spec: &sp, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1",
				crossCluster: true, hibernautName: name, logicalKey: c.gangMemberLogicalKey(&sp, idx),
				fallbackPolicy: workload.FallbackColdRestart,
			}
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatalf("admit idx=%d: %v", idx, err)
			}
			rt, rb := "", ""
			var warns []string
			if _, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, sm, workload.Target{Namespace: "default", HibernautName: name}, name, false, &rt, &rb, &warns); err != nil {
				t.Fatalf("constrain idx=%d: %v", idx, err)
			}
			return rt, gctx.rec
		}

		rt0, rec0 := admit(0)
		if rt0 == "" || rec0.ClaimEpoch < 1 {
			t.Fatalf("expected claimed warm admit for idx 0, got rt=%q epoch=%d", rt0, rec0.ClaimEpoch)
		}
		nowUnix.Store(now.Add(12 * time.Minute).Unix())
		sm1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, sm1Name, metav1.GetOptions{})
		dm := desiredMigration{
			Namespace: "default", Name: sm1Name, LogicalKey: "default/" + sm1Name,
			WorkloadKind: workload.KindJob, WorkloadName: "xc",
			FallbackPolicy: workload.FallbackColdRestart, CrossCluster: true,
		}
		if _, expired, _, _ := c.expireStaleSnapshotsIfNeeded(ctx, sm1, "default", nil, &dm, false); !expired {
			t.Fatal("expected member 1 snapshot to expire after maxSnapshotAge")
		}
		rt1, rec1 := admit(1)
		c.waitGangManifestFlushes(ctx)
		c.waitGangFanOut(ctx)
		if rt1 != "" || rec1.Phase != gang.PhaseAborting {
			t.Fatalf("expected expired member 1 cold admit to abort claimed gang, got rt=%q phase=%s", rt1, rec1.Phase)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone {
			t.Fatalf("expected manifest tombstoned after age-expiry abort, got %+v", got)
		}
	})

	t.Run("fail_policy_persists_abort", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		gcs, srv, kube, spec, st := newFixture(t, now)
		sm0Name, _ := gangMemberIdentity(spec, 0)
		sm1Name, _ := gangMemberIdentity(spec, 1)
		snap1 := st.Members[1].SnapshotID
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(),
			mkSM(sm0Name, workload.FallbackFail, map[string]any{"phase": "Pending"}),
			mkSM(sm1Name, workload.FallbackFail, map[string]any{
				"phase": "Failed", "lastSnapshotID": snap1, "snapshotBucket": "bkt",
				"exhaustedSnapshotID": snap1, "restoreAttempts": int64(6),
			}),
		)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.nowFn = func() time.Time { return now }

		for idx := 0; idx < 2; idx++ {
			_, pod := makeIndexedGangJobAndPod("default", "xc", spec.ID, 2, idx, "", fmt.Sprintf("xc-%d", idx), "", "", false)
			sp := *spec
			sp.Index = idx
			name, _ := gangMemberIdentity(&sp, idx)
			sm, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			gctx := &gangAdmissionContext{
				spec: &sp, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1",
				crossCluster: true, hibernautName: name, logicalKey: c.gangMemberLogicalKey(&sp, idx),
				fallbackPolicy: workload.FallbackFail,
			}
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatalf("admit idx=%d: %v", idx, err)
			}
			rt, rb := "", ""
			var warns []string
			_, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, sm, workload.Target{Namespace: "default", HibernautName: name}, name, false, &rt, &rb, &warns)
			if idx == 0 && err != nil {
				t.Fatalf("constrain idx=0: %v", err)
			}
			if idx == 1 && err == nil {
				t.Fatal("expected Fail policy to deny exhausted member 1")
			}
		}
		c.waitGangManifestFlushes(ctx)
		c.waitGangFanOut(ctx)
		rec, _ := c.getGangRecord(ctx, spec.ID)
		if rec == nil || rec.Phase != gang.PhaseAborting {
			t.Fatalf("expected Fail deny to persist PhaseAborting, got %+v", rec)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone {
			t.Fatalf("expected manifest tombstoned under Fail policy, got %+v", got)
		}
	})

	for _, mode := range []string{"replaced_epoch2", "rebound_epoch2", "rebound_same_claim", "record_deleted", "claim_disappeared", "fenced_release_pending", "foreign_fenced", "same_claim_aborting"} {
		t.Run("drift_"+mode, func(t *testing.T) {
			now := time.Unix(1700000000, 0)
			gcs, _, kube, spec, st := newFixture(t, now)
			spec.Index = 1
			sm1Name, _ := gangMemberIdentity(spec, 1)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(),
				mkSM(sm1Name, workload.FallbackColdRestart, map[string]any{
					"phase": "Migrating (ColdRestart)", "lastSnapshotID": st.Members[1].SnapshotID,
					"snapshotBucket": "bkt", "exhaustedSnapshotID": st.Members[1].SnapshotID,
				}),
			)
			c := newTestGangController(t, kube, dyn, gcs, true)
			c.nowFn = func() time.Time { return now }
			_, pod := makeIndexedGangJobAndPod("default", "xc", spec.ID, 2, 1, "", "xc-1", "", "", false)
			gctx := &gangAdmissionContext{
				spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1",
				crossCluster: true, hibernautName: sm1Name, logicalKey: c.gangMemberLogicalKey(spec, 1),
				fallbackPolicy: workload.FallbackColdRestart,
			}
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				switch mode {
				case "replaced_epoch2":
					cur.ClaimEpoch = 2
				case "rebound_epoch2":
					cur.ClaimEpoch = 2
					cur.Members[1].PodUID = "new-pod"
				case "rebound_same_claim":
					cur.Members[1].PodUID = "new-pod"
				case "record_deleted":
					return nil, true, nil
				case "same_claim_aborting":
					cur.Phase = gang.PhaseAborting
				case "claim_disappeared":
					cur.ClearClaim()
				case "foreign_fenced":
					cur.ClearClaim()
					cur.ClaimFenced = true
					cur.ManifestWritten = false
				case "fenced_release_pending":
					cur.ClaimFenced = true
					cur.ClaimReleasePending = true
				}
				cur.Rev++
				return cur, true, nil
			}); err != nil {
				t.Fatal(err)
			}
			rt, rb := "", ""
			var warns []string
			_, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, nil, workload.Target{Namespace: "default", HibernautName: sm1Name}, sm1Name, false, &rt, &rb, &warns)
			c.waitGangManifestFlushes(ctx)
			c.waitGangFanOut(ctx)
			if mode == "same_claim_aborting" {
				if err != nil || rt != "" {
					t.Fatalf("expected same-claim Aborting to remain a cold no-op, got rt=%q err=%v", rt, err)
				}
				rec, _ := c.getGangRecord(ctx, spec.ID)
				if rec == nil || rec.Phase != gang.PhaseAborting {
					t.Fatalf("expected gang to remain Aborting, got %+v", rec)
				}
				return
			}
			var retryErr *gangRetryableAdmissionError
			if !errors.As(err, &retryErr) {
				t.Fatalf("expected retryable admission error (no cold admission), got %v", err)
			}
			if _, code := gangAdmissionErrorStatus(err); code != http.StatusServiceUnavailable {
				t.Fatalf("expected HTTP 503 for retryable claim drift, got %d", code)
			}
			rec, _ := c.getGangRecord(ctx, spec.ID)
			if mode == "record_deleted" {
				if rec != nil {
					t.Fatalf("expected deleted gang record to stay absent, got %+v", rec)
				}
				return
			}
			if rec == nil || rec.Phase != gang.PhaseSuspended {
				t.Fatalf("expected gang to remain Suspended, got %+v", rec)
			}
			if (mode == "replaced_epoch2" || mode == "rebound_epoch2") && rec.ClaimEpoch != 2 {
				t.Fatalf("expected epoch 2 intact, got %d", rec.ClaimEpoch)
			}
			if (mode == "rebound_epoch2" || mode == "rebound_same_claim") && rec.Members[1].PodUID != "new-pod" {
				t.Fatalf("expected rebound PodUID intact, got %q", rec.Members[1].PodUID)
			}
			if mode == "foreign_fenced" {
				retry := *gctx
				retry.rec, retry.slotTakeover, retry.checkedDeadUID = nil, false, ""
				if err := c.gangCommitAdmit(ctx, &retry, pod, false, false); err != nil {
					t.Fatalf("retried gangCommitAdmit: %v", err)
				}
				rt, rb, warns = "", "", nil
				if _, err := c.gangConstrainRestoreTarget(ctx, &retry, pod, nil, workload.Target{Namespace: "default", HibernautName: sm1Name}, sm1Name, false, &rt, &rb, &warns); err != nil {
					t.Fatalf("retried gangConstrainRestoreTarget: %v", err)
				}
				c.waitGangManifestFlushes(ctx)
				c.waitGangFanOut(ctx)
				rec, _ = c.getGangRecord(ctx, spec.ID)
				if rec == nil || rec.Phase != gang.PhaseAborting {
					t.Fatalf("expected retried admission to re-seed and abort, got %+v", rec)
				}
			}
		})
	}
}

func TestDeletedSourceOpenFenceIncompleteWithoutAllSnaps(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	gcs, srv := newCASGangGCS(t, "bkt")
	id := types.UID("job-inc-missing")
	kube := k8sfake.NewSimpleClientset()
	seedShard0WithUID(t, kube, "cluster-a")
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/inc-missing", Namespace: "default", RootKind: workload.KindJob, RootName: "inc-missing", Size: 2}
	st := makeCompleteTestGangState(c, spec, 2, now)
	st.CreatorClusterID = "cluster-a"
	st.CreatorRootUID = string(id)
	st.LastClaimEpoch = 3
	st.Complete = false
	st.Members[1].SnapshotID = ""
	srv.setState(t, gcs, st)
	rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
	rec.Members[1].SnapshotID = ""
	if _, _, err := c.mutateGangRecord(ctx, id, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcileDeletedSourceOpenFence(ctx, rec); err != nil {
		t.Fatal(err)
	}
	got := srv.getState(t, gcs, spec.WKey)
	if got == nil || got.Complete || got.LastClaimEpoch != 4 {
		t.Fatalf("expected incomplete manifest kept with LastClaimEpoch=4, got %+v", got)
	}
	local, _ := c.getGangRecord(ctx, id)
	if local == nil || local.OpenFencePending || !local.ClaimFenced {
		t.Fatalf("expected OpenFencePending cleared and ClaimFenced set, got %+v", local)
	}
}

func TestStaleClaimGenBranchBAndRetirement(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	const me, root = "cluster-a", "root-1"
	members := []gcsstore.GangStateMember{
		{Index: 0, SnapshotID: "s0", Bucket: "bkt", LogicalKey: "default/g-0"},
		{Index: 1, SnapshotID: "s1", Bucket: "bkt", LogicalKey: "default/g-1"},
	}
	cur := &gcsstore.GangState{
		WKey: "default/g", Namespace: "default", RootKind: workload.KindJob, RootName: "g",
		CreatorClusterID: me, CreatorRootUID: root, Gen: 3, Size: 2, Complete: true, Members: members,
	}
	digest := gcsstore.ComputeGangStateSelectionDigest(*cur)
	cur.Claim = &gcsstore.GangStateClaim{
		ClusterID: me, RootUID: root, Epoch: 7, Gen: 3,
		State: gcsstore.GangClaimStateOpening, SelectionDigest: digest, ClaimExpiresUnix: now.Add(time.Hour).Unix(),
	}
	base := gang.Record{
		ID: root, RootUID: root, WKey: "default/g", Namespace: "default",
		RootKind: workload.KindJob, RootName: "g", Gen: 3, CrossCluster: true,
	}
	for _, tc := range []struct {
		name string
		mut  func(*gang.Record)
		want bool
	}{
		{"no_tuple", func(*gang.Record) {}, true},
		{"older_gen_tuple", func(r *gang.Record) { r.ClaimClusterID, r.ClaimRootUID, r.ClaimEpoch, r.ClaimGen = me, root, 5, 2 }, true},
		{"partial_tuple_epoch_only", func(r *gang.Record) { r.ClaimEpoch = 5 }, false},
		{"partial_tuple_cluster_only", func(r *gang.Record) { r.ClaimClusterID = me }, false},
		{"current_gen_other_epoch", func(r *gang.Record) { r.ClaimClusterID, r.ClaimRootUID, r.ClaimEpoch, r.ClaimGen = me, root, 5, 3 }, false},
		{"newer_gen_tuple", func(r *gang.Record) { r.ClaimClusterID, r.ClaimRootUID, r.ClaimEpoch, r.ClaimGen = me, root, 7, 4 }, false},
	} {
		rec := base
		tc.mut(&rec)
		if got := gangClaimOwnedForTombstone(cur, cur.Claim, me, &rec, 3, digest, digest); got != tc.want {
			t.Errorf("%s: gangClaimOwnedForTombstone=%v, want %v", tc.name, got, tc.want)
		}
		next := rec
		next.Gen = 4
		c := &Controller{log: logr.Discard()}
		known, val := true, true
		err := c.checkSupersedeOlderGangManifest(ctx, cur, &next, me, root, now, &known, &val)
		if (err == nil) != tc.want {
			t.Errorf("%s: checkSupersedeOlderGangManifest err=%v, want ok=%v", tc.name, err, tc.want)
		}
	}

	// Outage with Gen=3 and stale ClaimGen=2, ambiguous gen-3 opening 503 (landed in GCS),
	// followed by abort tombstone and next-cut gen-4 supersede retiring stale claim fields.
	gcs, srv := newCASGangGCS(t, "bkt")
	kube := k8sfake.NewSimpleClientset()
	seedShard0WithUID(t, kube, me)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: "job-hist", RootUID: "job-hist", RootKind: workload.KindJob, RootName: "hist", Namespace: "default", WKey: "default/hist", Size: 2}
	st := makeCompleteTestGangState(c, spec, 3, now)
	st.CreatorClusterID = me
	st.CreatorRootUID = "job-hist"
	st.LastClaimEpoch = 3
	st.Claim = &gcsstore.GangStateClaim{
		Gen: 3, ClusterID: me, RootUID: "job-hist", Epoch: 3,
		SelectionDigest: gcsstore.ComputeGangStateSelectionDigest(st),
		State:           gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(time.Hour).Unix(),
	}
	srv.setState(t, gcs, st)
	rec := makeMappedSourceOpenPendingRecord(c, spec, 3, now)
	rec.ClaimClusterID, rec.ClaimRootUID, rec.ClaimEpoch, rec.ClaimGen = me, "job-hist", 2, 2
	rec.ClaimOpenedGen = 2
	rec.ClaimSelectionDigest = "gen-2-digest"
	rec.ClaimOpening = true
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
		t.Fatal(err)
	}
	aborted, _ := stepTestGangRecord(t, c, spec.ID, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 3, State: gang.MemberFailed, Detail: "abort after 503"}, now)
	if err := c.syncGangManifest(ctx, aborted); err != nil {
		t.Fatalf("syncGangManifest tombstone: %v", err)
	}
	if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone || got.Gen != 3 {
		t.Fatalf("expected gen-3 opening tombstoned despite stale ClaimGen=2, got %+v", got)
	}

	// Next cut gen-4 supersedes an unacked gen-3 opening and retires stale ClaimGen=2
	// without wiping ClaimFenced, OpenFencePending, or ClaimOpenedGen.
	srv.setState(t, gcs, st)
	rec4 := makeMappedSourceOpenPendingRecord(c, spec, 4, now)
	rec4.Phase = gang.PhaseSuspended
	rec4.ManifestDirty = true
	rec4.ManifestWritten = true
	rec4.ManifestGen = 4
	rec4.OpenFencePending = true
	rec4.ClaimClusterID, rec4.ClaimRootUID, rec4.ClaimEpoch, rec4.ClaimGen = me, "job-hist", 2, 2
	rec4.ClaimOpenedGen = 2
	rec4.ClaimExpiresUnix = now.Add(time.Minute).Unix()
	rec4.ClaimSelectionDigest = "gen-2-digest"
	rec4.ClaimOpening = true
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec4.Clone(), true, nil }); err != nil {
		t.Fatal(err)
	}
	// Flip ClaimFenced concurrently while gen-4 POST runs to verify retirement preserves it.
	var fencedOnce sync.Once
	srv.setHooks(nil, func(_ *http.Request, _ string, _ []byte) int {
		fencedOnce.Do(func() {
			_, _, _ = c.mutateGangRecord(ctx, spec.ID, func(r *gang.Record) (*gang.Record, bool, error) {
				r.ClaimFenced = true
				return r, true, nil
			})
		})
		return 0
	})
	if err := c.syncGangManifest(ctx, rec4); err != nil {
		t.Fatalf("syncGangManifest gen-4 supersede: %v", err)
	}
	srv.setHooks(nil, nil)
	if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Gen != 4 || !got.Complete {
		t.Fatalf("expected gen-4 manifest published, got %+v", got)
	}
	after4, _ := c.getGangRecord(ctx, spec.ID)
	if after4.ClaimClusterID != "" || after4.ClaimRootUID != "" || after4.ClaimEpoch != 0 || after4.ClaimGen != 0 ||
		after4.ClaimExpiresUnix != 0 || after4.ClaimSelectionDigest != "" || after4.ClaimOpening {
		t.Fatalf("expected stale ClaimGen=2 tuple retired, got %+v", after4)
	}
	if !after4.ClaimFenced || !after4.OpenFencePending || after4.ClaimOpenedGen != 2 {
		t.Fatalf("expected ClaimFenced, OpenFencePending, and ClaimOpenedGen preserved, got fenced=%v pending=%v openedGen=%d",
			after4.ClaimFenced, after4.OpenFencePending, after4.ClaimOpenedGen)
	}

	// ClaimReleasePending prevents retiring the stale claim tuple.
	rec5 := makeMappedSourceOpenPendingRecord(c, spec, 5, now)
	rec5.Phase = gang.PhaseSuspended
	rec5.ManifestDirty = true
	rec5.ManifestWritten = true
	rec5.ManifestGen = 5
	rec5.ClaimClusterID, rec5.ClaimRootUID, rec5.ClaimEpoch, rec5.ClaimGen = me, "job-hist", 2, 2
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec5.Clone(), true, nil }); err != nil {
		t.Fatal(err)
	}
	var relOnce sync.Once
	srv.setHooks(nil, func(_ *http.Request, _ string, _ []byte) int {
		relOnce.Do(func() {
			_, _, _ = c.mutateGangRecord(ctx, spec.ID, func(r *gang.Record) (*gang.Record, bool, error) {
				r.ClaimReleasePending = true
				return r, true, nil
			})
		})
		return 0
	})
	if err := c.syncGangManifest(ctx, rec5); err != nil {
		t.Fatalf("syncGangManifest gen-5: %v", err)
	}
	srv.setHooks(nil, nil)
	after5, _ := c.getGangRecord(ctx, spec.ID)
	if after5.ClaimGen != 2 || after5.ClaimEpoch != 2 || !after5.ClaimReleasePending {
		t.Fatalf("expected release-pending stale claim retained, got %+v", after5)
	}
}

func TestUnverifiedOpeningNotAdoptedOrTombstoned(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		name      string
		wantAdopt bool
		mutate    func(st *gcsstore.GangState, rec *gang.Record)
	}{
		{
			name: "untracked_opening_empty_digest",
			mutate: func(st *gcsstore.GangState, _ *gang.Record) {
				st.Claim.SelectionDigest = ""
			},
		},
		{
			name: "untracked_opening_foreign_creator",
			mutate: func(st *gcsstore.GangState, _ *gang.Record) {
				st.CreatorRootUID = "other-root"
			},
		},
		{
			name: "untracked_opening_zero_epoch",
			mutate: func(st *gcsstore.GangState, _ *gang.Record) {
				st.Claim.Epoch = 0
			},
		},
		{
			name: "untracked_opening_mismatched_digest",
			mutate: func(st *gcsstore.GangState, _ *gang.Record) {
				st.Members[1].SnapshotID = "other-snap"
				st.Claim.SelectionDigest = gcsstore.ComputeGangStateSelectionDigest(*st)
			},
		},
		{
			name:      "verified_opening_relabel_manifest_digest",
			wantAdopt: true,
			mutate: func(st *gcsstore.GangState, rec *gang.Record) {
				st.Members[1].SnapshotID = "relabeled-snap"
				d := gcsstore.ComputeGangStateSelectionDigest(*st)
				st.Claim.SelectionDigest = d
				rec.ManifestSelectionDigest = d
			},
		},
	} {
		t.Run("deleted_source_"+tc.name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			kube := k8sfake.NewSimpleClientset()
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{ID: "job-open", RootUID: "job-open", RootKind: workload.KindJob, RootName: "open", Namespace: "default", WKey: "default/open", Size: 2}
			st := makeCompleteTestGangState(c, spec, 3, now)
			st.CreatorClusterID = "cluster-a"
			st.CreatorRootUID = "job-open"
			st.LastClaimEpoch = 3
			st.Claim = &gcsstore.GangStateClaim{
				Gen: 3, ClusterID: "cluster-a", RootUID: "job-open", Epoch: 3,
				SelectionDigest: gcsstore.ComputeGangStateSelectionDigest(st),
				State:           gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(time.Hour).Unix(),
			}
			rec := makeMappedSourceOpenPendingRecord(c, spec, 3, now)
			tc.mutate(&st, rec)
			srv.setState(t, gcs, st)
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
				t.Fatal(err)
			}
			if err := c.reconcileDeletedSourceOpenFence(ctx, rec); err != nil {
				t.Fatal(err)
			}
			local, _ := c.getGangRecord(ctx, spec.ID)
			if local == nil || local.ClaimOpening != tc.wantAdopt {
				t.Fatalf("expected ClaimOpening=%v after reconcileDeletedSourceOpenFence, got %+v", tc.wantAdopt, local)
			}
			for i := 0; i < 3; i++ {
				c.runGangTickOnce(ctx)
			}
			got := srv.getState(t, gcs, spec.WKey)
			if got == nil || got.Tombstone != tc.wantAdopt {
				t.Fatalf("expected Tombstone=%v, got %+v", tc.wantAdopt, got)
			}
		})

		if tc.wantAdopt {
			continue
		}
		t.Run("already_opening_"+tc.name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			kube := k8sfake.NewSimpleClientset()
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{ID: "job-ao", RootUID: "job-ao", RootKind: workload.KindJob, RootName: "ao", Namespace: "default", WKey: "default/ao", Size: 2}
			st := makeCompleteTestGangState(c, spec, 3, now)
			st.CreatorClusterID = "cluster-a"
			st.CreatorRootUID = "job-ao"
			st.LastClaimEpoch = 3
			st.Claim = &gcsstore.GangStateClaim{
				Gen: 3, ClusterID: "cluster-a", RootUID: "job-ao", Epoch: 3,
				SelectionDigest: gcsstore.ComputeGangStateSelectionDigest(st),
				State:           gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(time.Hour).Unix(),
			}
			rec := makeMappedSourceOpenPendingRecord(c, spec, 3, now)
			tc.mutate(&st, rec)
			srv.setState(t, gcs, st)
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
				t.Fatal(err)
			}
			out, _, err := c.persistOpeningFenceAndAdvance(ctx, rec)
			if err == nil {
				t.Fatalf("expected persistOpeningFenceAndAdvance to reject unverified opening, got out=%+v", out)
			}
			local, _ := c.getGangRecord(ctx, spec.ID)
			if local == nil || local.ResumeOpenRev != 0 || local.ClaimOpening {
				t.Fatalf("expected unverified opening not adopted, got %+v", local)
			}
		})

		t.Run("ambiguous_503_"+tc.name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			gcs.RetryMaxAttempts = 1
			kube := k8sfake.NewSimpleClientset()
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{ID: "job-ao", RootUID: "job-ao", RootKind: workload.KindJob, RootName: "ao", Namespace: "default", WKey: "default/ao", Size: 2}
			rec := makeMappedSourceOpenPendingRecord(c, spec, 3, now)
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
				t.Fatal(err)
			}
			srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
				var st gcsstore.GangState
				if err := json.Unmarshal(body, &st); err != nil {
					t.Error(err)
					return http.StatusInternalServerError
				}
				tc.mutate(&st, rec)
				srv.setState(t, gcs, st)
				return http.StatusServiceUnavailable
			})
			out, _, err := c.persistOpeningFenceAndAdvance(ctx, rec)
			c.waitGangFanOut(ctx)
			if err == nil {
				t.Fatalf("expected ambiguous 503 readback rejected, got ClaimOpening=%v ResumeOpenRev=%d", out.ClaimOpening, out.ResumeOpenRev)
			}
			local, _ := c.getGangRecord(ctx, spec.ID)
			if local == nil || local.ResumeOpenRev != 0 || local.ClaimOpening {
				t.Fatalf("expected unverified 503 opening not promoted, got %+v", local)
			}
			switch tc.name {
			case "untracked_opening_foreign_creator":
				if !local.ClaimFenced {
					t.Fatalf("expected foreign creator on 503 readback to fence local record, got %+v", local)
				}
			case "untracked_opening_empty_digest", "untracked_opening_mismatched_digest":
				if local.ClaimFenced {
					t.Fatalf("expected digest mismatch on 503 readback not to fence local record, got %+v", local)
				}
			}
		})
	}

	t.Run("ambiguous_503_mismatched_root_rejected_and_acquired_claim_accepted", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		gcs.RetryMaxAttempts = 1
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{ID: "job-root", RootUID: "job-root", RootKind: workload.KindJob, RootName: "root-a", Namespace: "default", WKey: "default/root-a", Size: 2}
		rec := makeMappedSourceOpenPendingRecord(c, spec, 3, now)
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
			t.Fatal(err)
		}
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			var st gcsstore.GangState
			if err := json.Unmarshal(body, &st); err != nil {
				t.Error(err)
				return http.StatusInternalServerError
			}
			st.RootName = "root-other"
			srv.setState(t, gcs, st)
			return http.StatusServiceUnavailable
		})
		if _, _, err := c.persistOpeningFenceAndAdvance(ctx, rec); err == nil {
			t.Fatal("expected mismatched RootName rejected on 503 readback")
		}
		if local, _ := c.getGangRecord(ctx, spec.ID); local == nil || local.ClaimOpening || local.ClaimFenced {
			t.Fatalf("expected mismatched RootName neither promoted nor fenced, got %+v", local)
		}

		// Acquired destination claim (hasClaim=true) ignores source-creator mismatch on 503 readback.
		dstSpec := &gang.Spec{ID: "job-dst", RootUID: "job-dst", RootKind: workload.KindJob, RootName: "dst", Namespace: "default", WKey: "default/dst", Size: 2}
		dstSt := makeCompleteTestGangState(c, dstSpec, 3, now)
		dstSt.CreatorClusterID = "cluster-src"
		dstSt.CreatorRootUID = "job-src"
		dstDigest := gcsstore.ComputeGangStateSelectionDigest(dstSt)
		dstSt.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: "job-dst", Epoch: 2, Gen: 3,
			State: gcsstore.GangClaimStateClaimed, SelectionDigest: dstDigest,
			ClaimExpiresUnix: now.Add(time.Hour).Unix(),
		}
		dstSt.LastClaimEpoch = 2
		srv.setState(t, gcs, dstSt)
		dstRec := makeMappedSourceOpenPendingRecord(c, dstSpec, 3, now)
		dstRec.ClaimClusterID = "cluster-a"
		dstRec.ClaimRootUID = "job-dst"
		dstRec.ClaimEpoch = 2
		dstRec.ClaimGen = 3
		dstRec.ClaimSelectionDigest = dstDigest
		if _, _, err := c.mutateGangRecord(ctx, dstSpec.ID, func(*gang.Record) (*gang.Record, bool, error) { return dstRec.Clone(), true, nil }); err != nil {
			t.Fatal(err)
		}
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			var st gcsstore.GangState
			if err := json.Unmarshal(body, &st); err != nil {
				t.Error(err)
				return http.StatusInternalServerError
			}
			srv.setState(t, gcs, st)
			return http.StatusServiceUnavailable
		})
		adv, _, err := c.persistOpeningFenceAndAdvance(ctx, dstRec)
		c.waitGangFanOut(ctx)
		if err != nil || adv == nil || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
			t.Fatalf("expected acquired destination opening accepted on 503 readback, got adv=%+v err=%v", adv, err)
		}
	})
}

func TestRayPreClaimMetadataAndSlotValidation(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	padToExactLimit := func(pod *corev1.Pod, spec *gang.Spec, c *Controller, prevSvcs []string, gen uint64, late map[string]string) {
		lo, hi := 0, gang.MaxPodMetadataBytes
		for lo+1 < hi {
			mid := (lo + hi) / 2
			pod.Annotations["user/pad"] = strings.Repeat("p", mid)
			if validateProjectedGangPodMetadata(pod, spec, c.gang.vipCIDR, "", prevSvcs, gen, 0, late) == nil {
				lo = mid
			} else {
				hi = mid
			}
		}
		pod.Annotations["user/pad"] = strings.Repeat("p", lo)
	}

	for _, headSvc := range []string{"rj-head-old", ""} {
		name := "head_with_alias"
		if headSvc == "" {
			name = "head_without_alias"
		}
		t.Run(name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			kube := k8sfake.NewSimpleClientset()
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{
				ID: "ray-sf", RootUID: "ray-sf", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "rj",
				WKey: "ml/rayjob/rj", Size: 2, Index: 0, SlotGroup: "head", HeadServiceName: "rj-head-new",
				Hostnames: func(i int) []string { return []string{fmt.Sprintf("rj-pod-%d", i)} },
			}
			st := makeCompleteTestGangState(c, spec, 2, now)
			st.HeadServiceName = headSvc
			srv.setState(t, gcs, st)
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "rj-head", Namespace: "ml", Annotations: map[string]string{}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Command: []string{"/bin/bash", "-lc"}, Args: []string{"ray start --head"}}}},
			}
			h, _ := gangMemberIdentity(spec, 0)
			gctx := &gangAdmissionContext{
				spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
				specFP: "fp-1", crossCluster: true, hibernautName: h, logicalKey: c.gangMemberLogicalKey(spec, 0),
			}
			scratch := &gang.Record{HeadServiceName: spec.HeadServiceName}
			gang.SeedRayPreviousHeadServiceNames(scratch, st.PreviousHeadServiceNames, st.HeadServiceName)
			padToExactLimit(p, spec, c, scratch.PreviousHeadServiceNames, 2, gctx.lateMetadataAnnotations(nil, 0))
			_, _, _, _, _, err := c.prepareGangSeedOutsideLock(ctx, gctx, p, true)
			var dec *raySlotDeclineError
			if !errors.As(err, &dec) {
				t.Fatalf("expected *raySlotDeclineError before claim, got %v", err)
			}
			if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Claim != nil {
				t.Fatalf("expected no claim left after metadata rejection, got %+v", got)
			}
		})
	}

	t.Run("unassigned_worker_no_claim_and_no_slot", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		rc := makeCtrlRayCluster("ml", "rc-meta", "rc-meta-uid", 1, true, true)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		c.gcsClient = gcs
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: "rc-meta-uid", RootUID: "rc-meta-uid", ChildRootName: "rc-meta", ChildRootUID: "rc-meta-uid",
			Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "rc-meta",
			WKey: "ml/raycluster/rc-meta", Size: 2, Index: -1, SlotGroup: "workers", SlotOffset: 1, SlotCount: 1,
			HeadServiceName: "rc-meta-head-svc",
			Hostnames:       func(i int) []string { return []string{fmt.Sprintf("rc-meta-%d", i)} },
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.Members[1].SnapshotID = "snap-" + strings.Repeat("w", 120)
		st.Members[1].Bucket = "bkt-" + strings.Repeat("b", 40)
		srv.setState(t, gcs, st)

		worker := makeCtrlRayPod("ml", "rc-meta", "rc-meta-uid", "worker", "workers", true, true)
		if worker.Annotations == nil {
			worker.Annotations = map[string]string{}
		}
		gctx := &gangAdmissionContext{
			spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true,
		}
		padToExactLimit(worker, spec, c, nil, 0, gctx.lateMetadataAnnotations(nil, -1))
		_, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false)
		var dec *raySlotDeclineError
		if !errors.As(err, &dec) {
			t.Fatalf("expected *raySlotDeclineError for unassigned worker, got %v", err)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Claim != nil {
			t.Fatalf("expected no claim created for rejected worker, got %+v", got)
		}
		if local, _ := c.getGangRecord(ctx, spec.ID); local != nil {
			t.Fatalf("expected no local record or slot created, got %+v", local)
		}
	})

	t.Run("allocated_slot_validated_before_reserve", func(t *testing.T) {
		kube := k8sfake.NewSimpleClientset()
		rc := makeCtrlRayCluster("ml", "rc-slot", "rc-slot-uid", 1, true, true)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: "rc-slot-uid", RootUID: "rc-slot-uid", ChildRootName: "rc-slot", ChildRootUID: "rc-slot-uid",
			Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "rc-slot",
			WKey: "ml/raycluster/rc-slot", Size: 2, Index: -1, SlotGroup: "workers", SlotOffset: 1, SlotCount: 1,
			HeadServiceName: "rc-slot-head-svc",
			Hostnames:       func(i int) []string { return []string{fmt.Sprintf("rc-slot-%d", i)} },
		}
		seed := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false, now)
		seed.Phase = gang.PhaseSuspended
		seed.Gen = 2
		seed.Members[0].State = gang.MemberCommitted
		seed.Members[0].SnapshotID = "s0"
		seed.Members[0].SnapshotGen = 2
		seed.Members[1].State = gang.MemberCommitted
		seed.Members[1].SnapshotID = "s1"
		seed.Members[1].SnapshotGen = 2
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return seed.Clone(), true, nil }); err != nil {
			t.Fatal(err)
		}
		worker := makeCtrlRayPod("ml", "rc-slot", "rc-slot-uid", "worker", "workers", true, true)
		if worker.Annotations == nil {
			worker.Annotations = map[string]string{}
		}
		gctx := &gangAdmissionContext{spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1"}
		padToExactLimit(worker, spec, c, nil, 2, gctx.lateMetadataAnnotations(seed, -1))

		// Grow slot 1's snapshot between the initial getGangRecord and mutateGangRecord's GET.
		shardName := gang.ShardName(spec.ID)
		var gets atomic.Int32
		kube.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			ga := a.(k8stesting.GetAction)
			if ga.GetName() != shardName || gets.Add(1) != 2 {
				return false, nil, nil
			}
			obj, err := kube.Tracker().Get(ga.GetResource(), ga.GetNamespace(), ga.GetName())
			if err != nil {
				return true, nil, err
			}
			cm := obj.(*corev1.ConfigMap).DeepCopy()
			grown := seed.Clone()
			grown.Members[1].SnapshotID = "snap-" + strings.Repeat("x", 200)
			raw, _ := marshalGangRecord(grown, string(spec.ID))
			cm.Data[string(spec.ID)] = string(raw)
			_ = kube.Tracker().Update(ga.GetResource(), cm, ga.GetNamespace())
			return true, cm, nil
		})
		_, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false)
		var dec *raySlotDeclineError
		if !errors.As(err, &dec) {
			t.Fatalf("expected *raySlotDeclineError before ReserveRaySlot, got %v", err)
		}
		after, _ := c.getGangRecord(ctx, spec.ID)
		if after == nil || after.Members[1].ReservedPodName != "" {
			t.Fatalf("expected slot 1 not reserved after metadata rejection, got %+v", after)
		}
	})

	t.Run("peek_error_fails_closed_and_eligibility_mirrors_expiry_and_len", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		gcs.RetryMaxAttempts = 1
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: "ray-peek", RootUID: "ray-peek", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "rp",
			WKey: "ml/rayjob/rp", Size: 2, Index: 0, SlotGroup: "head", HeadServiceName: "rp-head",
			Hostnames: func(i int) []string { return []string{fmt.Sprintf("rp-%d", i)} },
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.PreviousHeadServiceNames = []string{strings.Repeat("old-head-", 20)}
		srv.setState(t, gcs, st)
		bigPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "rp-big", Namespace: "ml",
				Annotations: map[string]string{"user/pad": strings.Repeat("a", gang.MaxPodMetadataBytes-gang.EstimateDirectiveBytes(2)-500)},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Command: []string{"/bin/bash", "-lc"}, Args: []string{"ray start --head"}}}},
		}

		var failFirst atomic.Bool
		failFirst.Store(true)
		srv.setHooks(func(*http.Request, string) int {
			if failFirst.CompareAndSwap(true, false) {
				return http.StatusServiceUnavailable
			}
			return 0
		}, nil)
		_, _, _, _, _, err := c.hydrateGangFromBucketSingleflight(ctx, bigPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		srv.setHooks(nil, nil)
		var retryErr *gangRetryableAdmissionError
		if !errors.As(err, &retryErr) {
			t.Fatalf("expected retryable error on Ray peek 503, got %v", err)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Claim != nil {
			t.Fatalf("expected no blind claim after Ray peek 503, got %+v", got)
		}

		// Expired unclaimed manifest is ineligible for pre-claim decline and starts cold.
		exp := st
		exp.UpdatedAtUnix = now.Add(-c.effectiveGangUnclaimedTTL() - time.Hour).Unix()
		if c.rayManifestEligibleForPreClaimMetaCheck(&exp, bigPod, spec, c.gang, "fp-1", now) {
			t.Fatal("expected expired unclaimed manifest ineligible for pre-claim check")
		}
		srv.setState(t, gcs, exp)
		if rec, _, _, warn, _, hErr := c.hydrateGangFromBucketSingleflight(ctx, bigPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false); hErr != nil || rec != nil || warn == "" {
			t.Fatalf("expected expired manifest to start cold instead of declining, got rec=%v warn=%q err=%v", rec, warn, hErr)
		}

		// Duplicate/extra member entry (len(Members) != spec.Size) is ineligible and starts cold.
		extra := st
		extra.Members = append(append([]gcsstore.GangStateMember(nil), st.Members...), st.Members[1])
		if c.rayManifestEligibleForPreClaimMetaCheck(&extra, bigPod, spec, c.gang, "fp-1", now) {
			t.Fatal("expected len(Members) != Size manifest ineligible for pre-claim check")
		}
		srv.setState(t, gcs, extra)
		if rec, _, _, warn, _, hErr := c.hydrateGangFromBucketSingleflight(ctx, bigPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false); hErr != nil || rec != nil || warn == "" {
			t.Fatalf("expected mismatched-member-count manifest to start cold, got rec=%v warn=%q err=%v", rec, warn, hErr)
		}
	})

	newRayHeadFixture := func(t *testing.T, id string) (*gcsstore.Client, *casGangGCSServer, *Controller, *gang.Spec, *corev1.Pod, *gangAdmissionContext) {
		t.Helper()
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: types.UID(id), RootUID: types.UID(id), Namespace: "ml", RootKind: workload.KindRayJob, RootName: id,
			WKey: "ml/rayjob/" + id, Size: 2, Index: 0, SlotGroup: "head", HeadServiceName: id + "-head-new",
			Hostnames: func(i int) []string { return []string{fmt.Sprintf("%s-pod-%d", id, i)} },
		}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: id + "-head", Namespace: "ml", Annotations: map[string]string{}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Command: []string{"/bin/bash", "-lc"}, Args: []string{"ray start --head"}}}},
		}
		h, _ := gangMemberIdentity(spec, 0)
		gctx := &gangAdmissionContext{
			spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: h, logicalKey: c.gangMemberLogicalKey(spec, 0),
		}
		return gcs, srv, c, spec, p, gctx
	}

	for _, mode := range []string{"not_found_to_complete", "incomplete_to_complete", "cas_alias_change"} {
		t.Run("preflight_drift_"+mode, func(t *testing.T) {
			gcs, srv, c, spec, p, gctx := newRayHeadFixture(t, "ray-drift")
			st := makeCompleteTestGangState(c, spec, 2, now)
			switch mode {
			case "not_found_to_complete":
				padToExactLimit(p, spec, c, nil, 2, gctx.lateMetadataAnnotations(nil, 0))
			case "incomplete_to_complete":
				inc := st
				inc.Complete = false
				srv.setState(t, gcs, inc)
				padToExactLimit(p, spec, c, nil, 2, gctx.lateMetadataAnnotations(nil, 0))
			case "cas_alias_change":
				srv.setState(t, gcs, st)
				late := rayHydrationLateAnnotations(spec, st.Members, gctx.lateMetadataAnnotations(nil, 0))
				padToExactLimit(p, spec, c, nil, 2, late)
				st.PreviousHeadServiceNames = []string{"ray-drift-head-old-alias"}
			}
			triggerGET := int32(2)
			if mode == "cas_alias_change" {
				triggerGET = 3
			}
			var metaGets atomic.Int32
			srv.setHooks(func(r *http.Request, _ string) int {
				if r.URL.Query().Get("alt") != "media" && metaGets.Add(1) == triggerGET {
					srv.setState(t, gcs, st)
				}
				return 0
			}, nil)
			_, _, _, _, _, err := c.prepareGangSeedOutsideLock(ctx, gctx, p, true)
			if metaGets.Load() < triggerGET {
				t.Fatalf("expected at least %d metadata GETs to trigger drift, got %d", triggerGET, metaGets.Load())
			}
			var dec *raySlotDeclineError
			if !errors.As(err, &dec) {
				t.Fatalf("expected *raySlotDeclineError after preflight drift retry, got %v", err)
			}
			if srv.postCount.Load() != 0 {
				t.Fatalf("expected 0 claim POSTs on drifted oversized Ray pod, got %d", srv.postCount.Load())
			}
			if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Claim != nil {
				t.Fatalf("expected manifest unclaimed, got %+v", got)
			}
		})
	}

	t.Run("live_same_owner_claim_does_not_loop", func(t *testing.T) {
		gcs, srv, c, spec, p, gctx := newRayHeadFixture(t, "ray-own")
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.LastClaimEpoch = 4
		st.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: string(spec.RootUID), Epoch: 4, Gen: 2,
			State: gcsstore.GangClaimStateClaimed, SelectionDigest: gcsstore.ComputeGangStateSelectionDigest(st),
			ClaimExpiresUnix: now.Add(time.Hour).Unix(),
		}
		srv.setState(t, gcs, st)
		rec, _, _, _, _, err := c.prepareGangSeedOutsideLock(ctx, gctx, p, true)
		if err != nil || rec == nil || rec.ClaimEpoch != 4 {
			t.Fatalf("expected live same-owner claim hydrated without retry loop, got rec=%+v err=%v", rec, err)
		}
		if srv.postCount.Load() != 1 {
			t.Fatalf("expected single same-owner claim renewal POST, got %d", srv.postCount.Load())
		}

		// Oversized pod hitting an existing live same-owner claim declines via post-check
		// without releasing the shared claim.
		big := p.DeepCopy()
		padToExactLimit(big, spec, c, nil, 2, gctx.lateMetadataAnnotations(nil, 0))
		_, _, _, _, _, err = c.prepareGangSeedOutsideLock(ctx, gctx, big, true)
		var dec *raySlotDeclineError
		if !errors.As(err, &dec) {
			t.Fatalf("expected *raySlotDeclineError on post-check, got %v", err)
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || got.Claim == nil || got.Claim.Epoch != 4 {
			t.Fatalf("expected existing same-owner claim preserved after post-check decline, got %+v", got)
		}
	})

	t.Run("dry_run_commit_admit_includes_late_metadata", func(t *testing.T) {
		gcs, srv, c, spec, p, gctx := newRayHeadFixture(t, "ray-dry")
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.PreviousHeadServiceNames = []string{"ray-dry-head-old-alias-1", "ray-dry-head-old-alias-2"}
		srv.setState(t, gcs, st)
		padToExactLimit(p, spec, c, st.PreviousHeadServiceNames, 2, rayHydrationLateAnnotations(spec, st.Members))
		gctx.projectedLateAnns = map[string]string{"hibernaut.gke.io/projected-late": "12345678"}
		if preErr := validateProjectedGangPodMetadata(p, spec, c.gang.vipCIDR, "", nil, 0, 0, gctx.lateMetadataAnnotations(nil, 0)); preErr != nil {
			t.Fatalf("expected pod to pass pre-hydration check before manifest aliases: %v", preErr)
		}
		err := c.gangCommitAdmit(ctx, gctx, p, true, false)
		var dec *raySlotDeclineError
		if !errors.As(err, &dec) {
			t.Fatalf("expected dry-run gangCommitAdmit to reject oversized projected late metadata, got %v", err)
		}
		if srv.postCount.Load() != 0 {
			t.Fatalf("expected 0 POSTs during dry-run, got %d", srv.postCount.Load())
		}
	})
}

func TestExplicitGangWKeyStorageNormalizedReservation(t *testing.T) {
	ctx := context.Background()
	gcs, _ := newCASGangGCS(t, "bkt")
	jobA, pA := makeIndexedGangJobAndPod("ml", "ja", "job-a", 2, 0, "", "ja-0", "", "", true)
	jobB, pB := makeIndexedGangJobAndPod("ml", "jb", "job-b", 2, 0, "", "jb-0", "", "", true)
	jobA.Annotations[workload.AnnotationWorkloadKey] = "ml/team/run"
	jobB.Annotations[workload.AnnotationWorkloadKey] = "ml/team__run"
	kube := k8sfake.NewSimpleClientset(jobA, jobB)
	installConfigMapRVReactor(kube)
	seedShard0WithUID(t, kube, "cluster-a")
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds())
	c := newTestGangController(t, kube, dyn, gcs, true)
	c.initImage = "example.invalid/hibernaut:test"

	mutate := func(p *corev1.Pod) *admissionv1.AdmissionResponse {
		t.Helper()
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return c.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "ml", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw},
		})
	}
	respA := mutate(pA)
	if !respA.Allowed {
		t.Fatalf("expected first IndexedJob admitted, got %+v", respA.Result)
	}
	respB := mutate(pB)
	if respB.Allowed || respB.Result == nil || respB.Result.Code != http.StatusConflict || len(respB.Warnings) == 0 {
		t.Fatalf("expected second alias IndexedJob rejected with 409 + Warning, got allowed=%v result=%+v warnings=%v",
			respB.Allowed, respB.Result, respB.Warnings)
	}

	// Raw wkey is preserved in the reservation JSON entry for diagnostics.
	shardID := gangWKeyReservationShardID("ml", "ml/team/run")
	if shardID != gangWKeyReservationShardID("ml", "ml/team__run") ||
		gangWKeyReservationKey("ml", "ml/team/run") != gangWKeyReservationKey("ml", "ml/team__run") {
		t.Fatal("expected normalized shard ID and key to match for storage aliases")
	}
	cm, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, gang.ShardName(shardID), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var entry gangWKeyReservation
	if err := json.Unmarshal(cm.BinaryData[gangWKeyReservationKey("ml", "ml/team/run")], &entry); err != nil || entry.WKey != "ml/team/run" {
		t.Fatalf("expected raw wkey retained in reservation entry, got entry=%+v err=%v", entry, err)
	}

	// Once jobA is deleted, jobB takes over via normal liveness replacement (not permanent 409).
	if err := kube.BatchV1().Jobs("ml").Delete(ctx, jobA.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	respB2 := mutate(pB)
	if !respB2.Allowed {
		t.Fatalf("expected alias IndexedJob to replace dead owner reservation, got %+v", respB2.Result)
	}

	// Sweep deletes a dead-owner reservation stored at a legacy non-canonical
	// (shardIdx, key) directly, leaving the normalized live key intact and
	// skipping entries concurrently replaced with a different owner.
	legacyShardIdx := (gang.ShardIndex(shardID) + 1) % gang.NumStateShards
	legacyKey := gangWKeyReservationPrefix + "legacy-unnormalized-dead"
	replacedKey := gangWKeyReservationPrefix + "legacy-unnormalized-replaced"
	deadRaw, err := json.Marshal(gangWKeyReservation{
		ID: "job-a", RootUID: "job-a", NS: "ml", Kind: workload.KindJob, Name: "ja", WKey: "ml/team/run",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{legacyKey, replacedKey} {
		if _, err := c.mutateGangShardBinary(ctx, legacyShardIdx, k, func([]byte) ([]byte, bool, error) {
			return deadRaw, true, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	legacyShardName := fmt.Sprintf("%s%d", gang.StateShardPrefix, legacyShardIdx)
	seededLegacy, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, legacyShardName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := cmIdx.Add(seededLegacy.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	c.gang.shardInfMu.Lock()
	c.gang.shardInfStarted = true
	c.gang.shardLister = corelisters.NewConfigMapLister(cmIdx)
	c.gang.shardSynced = func() bool { return true }
	c.gang.shardInfMu.Unlock()
	newOwnerRaw, _ := json.Marshal(gangWKeyReservation{
		ID: "job-b", RootUID: "job-b", NS: "ml", Kind: workload.KindJob, Name: "jb", WKey: "ml/team/run",
	})
	var replacedOnce atomic.Bool
	kube.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		ga := a.(k8stesting.GetAction)
		if ga.GetName() == legacyShardName && replacedOnce.CompareAndSwap(false, true) {
			obj, gErr := kube.Tracker().Get(ga.GetResource(), ga.GetNamespace(), ga.GetName())
			if gErr == nil {
				cp := obj.(*corev1.ConfigMap).DeepCopy()
				cp.BinaryData[replacedKey] = newOwnerRaw
				_ = kube.Tracker().Update(ga.GetResource(), cp, ga.GetNamespace())
			}
		}
		return false, nil, nil
	})
	c.sweepOrphanGangWKeyReservations(ctx, []*gang.Record{{ID: "job-b"}})
	legacyCM, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, legacyShardName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := legacyCM.BinaryData[legacyKey]; exists {
		t.Fatal("expected legacy dead-owner reservation removed directly from its shard and key")
	}
	if !bytes.Equal(legacyCM.BinaryData[replacedKey], newOwnerRaw) {
		t.Fatalf("expected concurrently replaced reservation preserved, got %q", string(legacyCM.BinaryData[replacedKey]))
	}
	normCM, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, gang.ShardName(shardID), metav1.GetOptions{})
	if err != nil || len(normCM.BinaryData[gangWKeyReservationKey("ml", "ml/team/run")]) == 0 {
		t.Fatalf("expected live normalized reservation preserved, err=%v", err)
	}
}

func TestUIDLessShardClearDoesNotPoisonLiveUID(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	kube := k8sfake.NewSimpleClientset()
	installConfigMapRVReactor(kube)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.nowFn = func() time.Time { return now }
	id := types.UID("job-uidless-404")
	idx := gang.ShardIndex(id)
	shardName := gang.ShardName(id)
	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "u404", Size: 2}

	// Simulate Create(uid-1) landing and populating lastShardCM while getGangRecord
	// is in flight (after capturing its pre-GET token) without re-entering kube.Lock.
	createdCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: shardName, Namespace: c.gangNamespace(), UID: "uid-1", ResourceVersion: "10", Labels: gangStateShardLabels(),
		},
	}
	var inject404 atomic.Int32
	inject404.Store(1)
	kube.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		ga := a.(k8stesting.GetAction)
		if ga.GetName() != shardName {
			return false, nil, nil
		}
		switch inject404.Swap(0) {
		case 1:
			if err := kube.Tracker().Add(createdCM.DeepCopy()); err != nil {
				return true, nil, err
			}
			c.gang.recordLastShardCM(idx, createdCM.DeepCopy())
			return true, nil, apierrors.NewNotFound(ga.GetResource().GroupResource(), ga.GetName())
		case 2:
			return true, nil, apierrors.NewNotFound(ga.GetResource().GroupResource(), ga.GetName())
		}
		return false, nil, nil
	})

	if _, err := c.getGangRecord(ctx, id); err != nil {
		t.Fatalf("getGangRecord during concurrent Create: %v", err)
	}
	c.gang.shardInfMu.RLock()
	after404 := c.gang.lastShardCM[idx]
	poisoned := slices.Contains(c.gang.shardDeletedUIDs[idx], types.UID("uid-1"))
	c.gang.shardInfMu.RUnlock()
	if after404 == nil || after404.UID != "uid-1" || poisoned {
		t.Fatalf("stale 404 cleared or poisoned uid-1: last=%v poisoned=%v", after404, poisoned)
	}

	commit := func() {
		t.Helper()
		if _, _, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
			if cur == nil {
				cur = gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
			}
			cur.Rev++
			return cur, true, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	commit()

	// Even a 404 whose pre-GET token observed uid-1 clears without blacklisting uid-1.
	inject404.Store(2)
	if _, err := c.getGangRecord(ctx, id); err != nil {
		t.Fatalf("getGangRecord 404 after Create: %v", err)
	}
	c.gang.shardInfMu.RLock()
	poisoned = slices.Contains(c.gang.shardDeletedUIDs[idx], types.UID("uid-1"))
	c.gang.shardInfMu.RUnlock()
	if poisoned {
		t.Fatal("getGangRecord 404 poisoned uid-1")
	}
	commit()
	c.gang.shardInfMu.RLock()
	afterUpdate := c.gang.lastShardCM[idx]
	c.gang.shardInfMu.RUnlock()
	if afterUpdate == nil || afterUpdate.UID != "uid-1" {
		t.Fatalf("expected Update(uid-1) after 404 to repopulate lastShardCM, got %v", afterUpdate)
	}

	// UID-less DeletedFinalStateUnknown clears overlay without blacklisting uid-1.
	c.gang.handleShardInformerDelete(cache.DeletedFinalStateUnknown{Key: c.gangNamespace() + "/" + shardName})
	c.gang.shardInfMu.RLock()
	afterTomb := c.gang.lastShardCM[idx]
	poisoned = slices.Contains(c.gang.shardDeletedUIDs[idx], types.UID("uid-1"))
	c.gang.shardInfMu.RUnlock()
	if afterTomb != nil || poisoned {
		t.Fatalf("expected overlay cleared without blacklisting uid-1, got last=%v poisoned=%v", afterTomb, poisoned)
	}
	commit()
	c.gang.shardInfMu.RLock()
	recovered := c.gang.lastShardCM[idx]
	c.gang.shardInfMu.RUnlock()
	if recovered == nil || recovered.UID != "uid-1" {
		t.Fatalf("expected Update(uid-1) to repopulate lastShardCM, got %v", recovered)
	}
}

func TestOpeningCleanupReinsertSoftGateAndClaimTupleFanOut(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	t.Run("soft_gate_exempt_hard_gate_enforced", func(t *testing.T) {
		kube := k8sfake.NewSimpleClientset()
		installConfigMapRVReactor(kube)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c.nowFn = func() time.Time { return now }
		id := types.UID("job-soft-gate")
		shardName := gang.ShardName(id)
		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "sg", Size: 2}
		if _, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: c.gangNamespace(), UID: "uid-sg", ResourceVersion: "1", Labels: gangStateShardLabels()},
			BinaryData: map[string][]byte{"pad": bytes.Repeat([]byte("x"), gang.ShardAdmitSoftLimitBytes+1024)},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		normal := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
		if _, _, err := c.mutateGangRecord(ctx, id, func(*gang.Record) (*gang.Record, bool, error) { return normal.Clone(), true, nil }); err == nil {
			t.Fatal("expected normal insert above soft limit to fail")
		}
		cleanup := normal.Clone()
		cleanup.ClaimFenced = true
		cleanup.ClaimOpening = true
		cleanup.ManifestWritten = true
		if _, _, err := c.mutateGangRecord(ctx, id, func(*gang.Record) (*gang.Record, bool, error) { return cleanup.Clone(), true, nil }); err != nil {
			t.Fatalf("expected fenced opening cleanup insert above soft limit to succeed, got %v", err)
		}

		// Above hard growth limit, even fenced opening cleanup insert is rejected.
		cm, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, shardName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		delete(cm.Data, string(id))
		cm.BinaryData["pad"] = bytes.Repeat([]byte("x"), gang.ShardHardGrowthLimitBytes)
		if _, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.mutateGangRecord(ctx, id, func(*gang.Record) (*gang.Record, bool, error) { return cleanup.Clone(), true, nil }); err == nil {
			t.Fatal("expected fenced opening cleanup insert above hard growth limit to fail")
		}
	})

	t.Run("claim_tuple_change_without_advance_fans_out", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{ID: "job-fo", RootUID: "job-fo", RootKind: workload.KindJob, RootName: "fo", Namespace: "default", WKey: "default/fo", Size: 2}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = "job-fo"
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil }); err != nil {
			t.Fatal(err)
		}
		// Revert member 1 to MemberRestored during the opening POST so EventConfirmOpenFence does not advance.
		var once sync.Once
		srv.setHooks(nil, func(_ *http.Request, _ string, _ []byte) int {
			once.Do(func() {
				_, _, _ = c.mutateGangRecord(ctx, spec.ID, func(r *gang.Record) (*gang.Record, bool, error) {
					r.Members[1].State = gang.MemberRestored
					r.Members[1].MappedRev = 0
					r.OpenFencePending = false
					return r, true, nil
				})
			})
			return 0
		})
		out, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, rec)
		c.waitGangFanOut(ctx)
		if err != nil {
			t.Fatalf("persistOpeningFenceAndAdvance: %v", err)
		}
		if out.ResumeOpenRev != 0 || out.ClaimEpoch != 1 {
			t.Fatalf("expected claim epoch 1 without advancing to Open, got epoch=%d openRev=%d", out.ClaimEpoch, out.ResumeOpenRev)
		}
		if !fanOut {
			t.Fatal("expected fanOut=true when claim tuple changed without advancing")
		}
	})
}

func TestGangOpeningFenceSymmetricLiveVerification(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	setup := func(t *testing.T, idStr string, claimed bool) (*Controller, *gcsstore.Client, *casGangGCSServer, *gang.Spec, *gang.Record) {
		t.Helper()
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: types.UID(idStr), RootUID: types.UID(idStr),
			RootKind: workload.KindJob, RootName: idStr,
			Namespace: "default", WKey: "default/" + idStr, Size: 2,
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		if claimed {
			st.CreatorClusterID = "cluster-src"
			st.CreatorRootUID = "src-" + idStr
			srv.setState(t, gcs, st)
			rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
			if err != nil {
				t.Fatalf("hydrateGangFromBucket: %v", err)
			}
			rec.Phase = gang.PhaseResuming
			rec.Rev = 12
			rec.ResumeMapRev = 10
			rec.OpenFencePending = false
			for i := 0; i < 2; i++ {
				rec.Members[i].PodName = fmt.Sprintf("%s-%d", idStr, i)
				rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
				rec.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
				rec.Members[i].NodeName = fmt.Sprintf("n-%d", i)
				rec.Members[i].Victim = true
			}
			rec.Members[0].State = gang.MemberMapped
			rec.Members[0].MappedRev = 10
			rec.Members[1].State = gang.MemberRestored
			rec.Members[1].MappedRev = 0
			return c, gcs, srv, spec, rec
		}
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = idStr
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		rec.OpenFencePending = false
		rec.Members[0].Victim = true
		rec.Members[1].Victim = true
		rec.Members[1].State = gang.MemberRestored
		rec.Members[1].MappedRev = 0
		return c, gcs, srv, spec, rec
	}

	for _, claimed := range []bool{true, false} {
		for _, secondKind := range []string{"restored_ip_refresh", "staged"} {
			name := fmt.Sprintf("claimed=%v/%s", claimed, secondKind)
			t.Run(name, func(t *testing.T) {
				idStr := fmt.Sprintf("job-of-%v-%s", claimed, strings.ReplaceAll(secondKind, "_", "-"))
				c, gcs, srv, spec, start := setup(t, idStr, claimed)
				raw, err := marshalGangRecord(start, idStr)
				if err != nil {
					t.Fatal(err)
				}
				var resA, resB gang.TransitionResult
				var mappedSnap *gang.Record
				batch := []*gangMutateReq{
					{
						ctx: ctx, key: idStr, batchReadOnly: true,
						fn: func(cur *gang.Record) (*gang.Record, bool, error) {
							var ch bool
							ch, resA = gang.AdvanceDeferredSync(cur, gang.Event{
								Kind: gang.EventReport, Index: 1, Gen: 2,
								PodUID: cur.Members[1].PodUID, PodName: cur.Members[1].PodName,
								NodeName: cur.Members[1].NodeName, PodIP: cur.Members[1].PodIP,
								State: gang.MemberMapped, Rev: cur.ResumeMapRev, RequireOpeningFence: true,
							}, now)
							mappedSnap = cur.Clone()
							return cur, ch, nil
						},
					},
					{
						ctx: ctx, key: idStr, batchReadOnly: true,
						fn: func(cur *gang.Record) (*gang.Record, bool, error) {
							ev := gang.Event{
								Kind: gang.EventReport, Index: 0, Gen: 2,
								PodUID: cur.Members[0].PodUID, PodName: cur.Members[0].PodName,
								NodeName: cur.Members[0].NodeName, PodIP: cur.Members[0].PodIP,
							}
							if secondKind == "restored_ip_refresh" {
								ev.State = gang.MemberRestored
								ev.PodIPv6 = []string{"fd00::10"}
							} else {
								ev.State = gang.MemberStaged
								ev.PodUID = "u-0-new"
								ev.PodIP = "10.0.0.99"
								ev.ReplaceDeadSlot = true
							}
							var ch bool
							ch, resB = gang.AdvanceDeferredSync(cur, ev, now)
							return cur, ch, nil
						},
					},
				}
				_, outs, _, persisted, retry := applyGangShardBatch(gang.ShardName(spec.ID), true, map[string]string{idStr: string(raw)}, nil, batch, false)
				if retry || !persisted || !resA.Accepted || !resA.NeedsOpenFence || !resB.Accepted {
					t.Fatalf("unexpected coalesced batch: retry=%v persisted=%v resA=%+v resB=%+v", retry, persisted, resA, resB)
				}
				finalRec := outs[0].rec
				if finalRec.OpenFencePending || isReadyForOpeningFence(finalRec) {
					t.Fatalf("expected final coalesced record not ready for opening fence, got pending=%v phase=%s mapRev=%d",
						finalRec.OpenFencePending, finalRec.Phase, finalRec.ResumeMapRev)
				}
				if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
					return finalRec.Clone(), true, nil
				}); err != nil {
					t.Fatal(err)
				}

				var openingPosts atomic.Int32
				srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
					if bytes.Contains(body, []byte(`"opening"`)) {
						openingPosts.Add(1)
					}
					return 0
				})

				// 1. Passing the coalesced finalRec is gated immediately with no GCS write.
				if _, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, finalRec); oErr != nil || fanOut {
					t.Fatalf("expected entry gate skip on finalRec, got fanOut=%v err=%v", fanOut, oErr)
				}
				// 2. Passing the stale ready snapshot captured right after req A is rejected
				//    by verifyLiveReady() as benignly superseded (not foreign-owned).
				if !isReadyForOpeningFence(mappedSnap) {
					t.Fatal("expected mappedSnap to be ready before req B")
				}
				if _, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, mappedSnap); !errors.Is(oErr, errGangOpenFenceSuperseded) || fanOut {
					t.Fatalf("expected errGangOpenFenceSuperseded on stale mappedSnap, got fanOut=%v err=%v", fanOut, oErr)
				}
				if openingPosts.Load() != 0 {
					t.Fatalf("expected 0 opening POSTs, got %d", openingPosts.Load())
				}

				local, _ := c.getGangRecord(ctx, spec.ID)
				if local == nil || local.ClaimOpening || local.ClaimFenced || local.ResumeOpenRev != 0 {
					t.Fatalf("expected local record unfenced and not opening, got %+v", local)
				}
				gotSt := srv.getState(t, gcs, spec.WKey)
				if claimed {
					if gotSt == nil || gotSt.Claim == nil || gotSt.Claim.State != gcsstore.GangClaimStateClaimed {
						t.Fatalf("expected GCS claim to remain claimed, got %+v", gotSt)
					}
					if rErr := c.releaseGangClaimPreOpen(ctx, spec.ID, "test-failover"); rErr != nil {
						t.Fatalf("releaseGangClaimPreOpen: %v", rErr)
					}
					if after := srv.getState(t, gcs, spec.WKey); after == nil || after.Claim != nil {
						t.Fatalf("expected GCS claim released pre-open, got %+v", after)
					}
				} else if gotSt == nil || gotSt.Claim != nil {
					t.Fatalf("expected unclaimed GCS manifest to remain unclaimed, got %+v", gotSt)
				}
			})
		}
	}

	t.Run("cas_retry_map_change_mid_retry_stays_claimed_and_releasable", func(t *testing.T) {
		c, gcs, srv, spec, rec := setup(t, "job-of-retry", true)
		rec.Members[1].State = gang.MemberMapped
		rec.Members[1].MappedRev = rec.ResumeMapRev
		rec.OpenFencePending = true
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var posts atomic.Int32
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				if posts.Add(1) == 1 {
					// Bump GCS generation (still claimed) and advance local ResumeMapRev mid-retry.
					curSt := srv.getState(t, gcs, spec.WKey)
					curSt.UpdatedAtUnix++
					srv.setState(t, gcs, *curSt)
					_, _, _ = c.mutateGangRecord(ctx, spec.ID, func(r *gang.Record) (*gang.Record, bool, error) {
						r.ResumeMapRev = 14
						r.Rev = 15
						r.Members[0].MappedRev = 14
						r.Members[1].MappedRev = 14
						return r, true, nil
					})
					return http.StatusPreconditionFailed
				}
			}
			return 0
		})
		out, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, rec)
		if !errors.Is(oErr, errGangOpenFenceSuperseded) || fanOut {
			t.Fatalf("expected errGangOpenFenceSuperseded on mid-retry map change, got fanOut=%v err=%v", fanOut, oErr)
		}
		if posts.Load() != 1 {
			t.Fatalf("expected only 1 opening POST (no retry POST after map change), got %d", posts.Load())
		}
		if out == nil || out.ResumeMapRev != 14 || out.ClaimOpening || out.ClaimFenced || out.ResumeOpenRev != 0 {
			t.Fatalf("unexpected returned record: %+v", out)
		}
		if gotSt := srv.getState(t, gcs, spec.WKey); gotSt == nil || gotSt.Claim == nil || gotSt.Claim.State != gcsstore.GangClaimStateClaimed {
			t.Fatalf("expected GCS claim to remain claimed, got %+v", gotSt)
		}
		if rErr := c.releaseGangClaimPreOpen(ctx, spec.ID, "mid-retry-failover"); rErr != nil {
			t.Fatalf("releaseGangClaimPreOpen: %v", rErr)
		}
		if after := srv.getState(t, gcs, spec.WKey); after == nil || after.Claim != nil {
			t.Fatalf("expected GCS claim released pre-open after mid-retry abort, got %+v", after)
		}
	})

	t.Run("missing_manifest_live_check_and_clears_error", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		idStr := "job-of-missing"
		spec := &gang.Spec{
			ID: types.UID(idStr), RootUID: types.UID(idStr),
			RootKind: workload.KindJob, RootName: idStr,
			Namespace: "default", WKey: "default/" + idStr, Size: 2,
		}
		stale := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		live := stale.Clone()
		live.ResumeMapRev = 14
		live.Rev = 15
		live.OpenFencePending = false
		live.Members[1].State = gang.MemberRestored
		live.Members[1].MappedRev = 0
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
			return live.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var openingPosts atomic.Int32
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				openingPosts.Add(1)
			}
			return 0
		})
		c.gang.setGangOpenFenceError(idStr, 2, errors.New("prior transient error"))
		out, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, stale)
		if !errors.Is(oErr, errGangOpenFenceSuperseded) || fanOut {
			t.Fatalf("expected errGangOpenFenceSuperseded on missing manifest, got fanOut=%v err=%v", fanOut, oErr)
		}
		if out == nil || out.ResumeMapRev != 14 {
			t.Fatalf("expected live record returned, got %+v", out)
		}
		if openingPosts.Load() != 0 {
			t.Fatalf("expected 0 opening POSTs, got %d", openingPosts.Load())
		}
		if gotSt := srv.getState(t, gcs, spec.WKey); gotSt != nil {
			t.Fatalf("expected GCS manifest to remain absent, got %+v", gotSt)
		}
		if gotErr := c.gang.getGangOpenFenceError(idStr, 2); gotErr != "" {
			t.Fatalf("expected superseded attempt to clear stored fence error, got %q", gotErr)
		}
	})

	t.Run("older_gen_live_check_and_clears_error", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		idStr := "job-of-older"
		spec := &gang.Spec{
			ID: types.UID(idStr), RootUID: types.UID(idStr),
			RootKind: workload.KindJob, RootName: idStr,
			Namespace: "default", WKey: "default/" + idStr, Size: 2,
		}
		older := makeCompleteTestGangState(c, spec, 1, now.Add(-time.Hour))
		older.CreatorClusterID = "cluster-a"
		older.CreatorRootUID = idStr
		srv.setState(t, gcs, older)
		stale := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		live := stale.Clone()
		live.ResumeMapRev = 14
		live.Rev = 15
		live.Members[0].MappedRev = 14
		live.Members[1].MappedRev = 14
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
			return live.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var openingPosts atomic.Int32
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				openingPosts.Add(1)
			}
			return 0
		})
		c.gang.setGangOpenFenceError(idStr, 2, errors.New("prior transient error"))
		out, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, stale)
		if !errors.Is(oErr, errGangOpenFenceSuperseded) || fanOut {
			t.Fatalf("expected errGangOpenFenceSuperseded on older-gen manifest, got fanOut=%v err=%v", fanOut, oErr)
		}
		if out == nil || out.ResumeMapRev != 14 {
			t.Fatalf("expected live record returned, got %+v", out)
		}
		if openingPosts.Load() != 0 {
			t.Fatalf("expected 0 opening POSTs, got %d", openingPosts.Load())
		}
		if gotSt := srv.getState(t, gcs, spec.WKey); gotSt == nil || gotSt.Gen != 1 || gotSt.Claim != nil {
			t.Fatalf("expected older gen 1 manifest untouched, got %+v", gotSt)
		}
		if gotErr := c.gang.getGangOpenFenceError(idStr, 2); gotErr != "" {
			t.Fatalf("expected superseded attempt to clear stored fence error, got %q", gotErr)
		}
	})

	t.Run("older_gen_expired_opening_map_change_during_fallback_get", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.nowFn = func() time.Time { return now }
		idStr := "job-of-older-fb"
		spec := &gang.Spec{
			ID: types.UID(idStr), RootUID: types.UID(idStr),
			RootKind: workload.KindJob, RootName: idStr,
			Namespace: "default", WKey: "default/" + idStr, Size: 2,
		}
		older := makeCompleteTestGangState(c, spec, 1, now.Add(-2*time.Hour))
		older.CreatorClusterID = "cluster-b"
		older.CreatorRootUID = "other-root"
		older.LastClaimEpoch = 1
		older.Claim = &gcsstore.GangStateClaim{
			ClusterID:        "cluster-b",
			RootUID:          "other-root",
			Epoch:            1,
			Gen:              1,
			State:            gcsstore.GangClaimStateOpening,
			ClaimExpiresUnix: now.Add(-time.Hour).Unix(),
		}
		srv.setState(t, gcs, older)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		rec.FallbackPolicy = ""
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var (
			fbGets    atomic.Int32
			mutateErr atomic.Value
		)
		dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			if fbGets.Add(1) == 1 {
				if _, _, mErr := c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
					cur.ResumeMapRev = 14
					cur.Rev = 15
					cur.Members[0].MappedRev = 14
					cur.Members[1].MappedRev = 14
					return cur, true, nil
				}); mErr != nil {
					mutateErr.Store(mErr)
				}
			}
			return false, nil, nil
		})
		var openingPosts atomic.Int32
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				openingPosts.Add(1)
			}
			return 0
		})
		out, fanOut, oErr := c.persistOpeningFenceAndAdvance(ctx, rec)
		if v := mutateErr.Load(); v != nil {
			t.Fatalf("reactor mutateGangRecord: %v", v)
		}
		if fbGets.Load() == 0 {
			t.Fatal("expected fallback-policy dynamic GET during older expired opening supersession")
		}
		if !errors.Is(oErr, errGangOpenFenceSuperseded) || fanOut {
			t.Fatalf("expected errGangOpenFenceSuperseded after map change during fallback GET, got fanOut=%v err=%v", fanOut, oErr)
		}
		if out == nil || out.ResumeMapRev != 14 {
			t.Fatalf("expected updated live record returned, got %+v", out)
		}
		if openingPosts.Load() != 0 {
			t.Fatalf("expected 0 opening POSTs, got %d", openingPosts.Load())
		}
		if gotSt := srv.getState(t, gcs, spec.WKey); gotSt == nil || gotSt.Gen != 1 || gotSt.Claim == nil || gotSt.Claim.ClusterID != "cluster-b" {
			t.Fatalf("expected older gen 1 manifest untouched, got %+v", gotSt)
		}
	})

	t.Run("dispatch_superseded_clears_error_and_skips_backoff", func(t *testing.T) {
		c, _, srv, spec, rec := setup(t, "job-of-dispatch", false)
		rec.Members[1].State = gang.MemberMapped
		rec.Members[1].MappedRev = rec.ResumeMapRev
		rec.OpenFencePending = true
		live := rec.Clone()
		live.ResumeMapRev = 14
		live.Rev = 15
		live.Members[0].MappedRev = 14
		live.Members[1].MappedRev = 14
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
			return live.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var gets, posts atomic.Int32
		srv.setHooks(func(*http.Request, string) int {
			gets.Add(1)
			return 0
		}, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				posts.Add(1)
			}
			return 0
		})
		c.gang.setGangOpenFenceError(rec.ID, rec.Gen, errors.New("stale error"))
		c.dispatchGangOpenFence(rec, now, "deferred")
		c.waitGangManifestFlushes(ctx)
		if gets.Load() == 0 || posts.Load() != 0 {
			t.Fatalf("expected live-checked GCS GET with 0 opening POSTs, got gets=%d posts=%d", gets.Load(), posts.Load())
		}
		if gotErr := c.gang.getGangOpenFenceError(rec.ID, rec.Gen); gotErr != "" {
			t.Fatalf("expected superseded dispatch to clear stored error, got %q", gotErr)
		}
		if c.gang.isGangOpenFenceBackedOff(rec.ID, now) {
			t.Fatal("expected superseded dispatch to skip retry backoff")
		}

		// Synced shard cache prefilter clears retained error and skips GCS when
		// cached record is no longer ready, moved to a newer gen, or was deleted.
		shardName := gang.ShardName(spec.ID)
		cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		setCached := func(rv string, r *gang.Record) {
			t.Helper()
			data := map[string]string{}
			if r != nil {
				raw, mErr := marshalGangRecord(r, rec.ID)
				if mErr != nil {
					t.Fatal(mErr)
				}
				data[rec.ID] = string(raw)
			}
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: c.gangNamespace(), UID: "su-1", ResourceVersion: rv},
				Data:       data,
			}
			_ = cmIdx.Add(cm)
		}
		c.gang.shardInfMu.Lock()
		c.gang.shardInfStarted = true
		c.gang.shardLister = corelisters.NewConfigMapLister(cmIdx)
		c.gang.shardSynced = func() bool { return true }
		c.gang.lastShardCM[gang.ShardIndex(spec.ID)] = nil
		c.gang.shardInfMu.Unlock()

		running := rec.Clone()
		running.Phase = gang.PhaseRunning
		running.Rev = rec.Rev + 1
		running.OpenFencePending = false
		newerGen := rec.Clone()
		newerGen.Gen = rec.Gen + 1
		newerGen.Rev = rec.Rev + 2
		for i, cachedRec := range []*gang.Record{running, newerGen, nil} {
			setCached(fmt.Sprintf("%d", 200+i), cachedRec)
			gets.Store(0)
			c.gang.setGangOpenFenceError(rec.ID, rec.Gen, errors.New("stale error"))
			c.dispatchGangOpenFence(rec, now, "deferred")
			c.waitGangManifestFlushes(ctx)
			if gets.Load() != 0 {
				t.Fatalf("case %d: expected cached prefilter to skip GCS, got %d GETs", i, gets.Load())
			}
			if gotErr := c.gang.getGangOpenFenceError(rec.ID, rec.Gen); gotErr != "" {
				t.Fatalf("case %d: expected retained error cleared, got %q", i, gotErr)
			}
			if c.gang.isGangOpenFenceBackedOff(rec.ID, now) {
				t.Fatalf("case %d: expected no backoff", i)
			}
		}
	})
}

func TestGangOpeningFenceForeignOwnedGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	countPodUpdates := func(kube *k8sfake.Clientset) int {
		n := 0
		for _, act := range kube.Actions() {
			if act.GetVerb() == "update" && act.GetResource().Resource == "pods" {
				n++
			}
		}
		return n
	}

	cases := []struct {
		name           string
		id             string
		phase          gang.Phase
		deleted        bool
		alreadyFenced  bool
		remap          bool
		tombstone      bool
		foreignClaim   bool
		mutateLive     func(*gang.Record)
		wantSuperseded bool
		wantFenced     bool
		wantMutated    bool
	}{
		{
			name: "running_same_gen_own_tombstone", id: "job-fg-run",
			phase: gang.PhaseRunning, tombstone: true, wantSuperseded: true,
		},
		{
			name: "aborting_same_gen_own_tombstone", id: "job-fg-abort",
			phase: gang.PhaseAborting, tombstone: true, wantSuperseded: true,
		},
		{
			name: "deleted_live_record_returns_nil", id: "job-fg-del",
			deleted: true, foreignClaim: true, wantSuperseded: true,
		},
		{
			name: "already_fenced_same_claim_keeps_error", id: "job-fg-fenced",
			phase: gang.PhaseResuming, alreadyFenced: true, foreignClaim: true,
			wantSuperseded: false, wantFenced: true, wantMutated: false,
		},
		{
			name: "suspended_same_gen_foreign_claim_fences", id: "job-fg-susp",
			phase: gang.PhaseSuspended, foreignClaim: true,
			wantSuperseded: false, wantFenced: true, wantMutated: true,
		},
		{
			name: "resuming_remapped_foreign_claim_fences", id: "job-fg-remap",
			phase: gang.PhaseResuming, remap: true, foreignClaim: true,
			wantSuperseded: false, wantFenced: true, wantMutated: true,
		},
		{
			name: "resuming_claim_opened_same_gen_skips", id: "job-fg-opened",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ClaimOpenedGen = r.Gen },
			wantSuperseded: true,
		},
		{
			name: "resuming_resume_open_rev_set_skips", id: "job-fg-openrev",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ResumeOpenRev = 1 },
			wantSuperseded: true,
		},
		{
			name: "resuming_claim_release_pending_skips", id: "job-fg-relpend",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ClaimReleasePending = true },
			wantSuperseded: true,
		},
		{
			name: "resuming_manifest_tombstone_skips", id: "job-fg-mtomb",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ManifestTombstone = true },
			wantSuperseded: true,
		},
		{
			name: "resuming_changed_claim_epoch_skips", id: "job-fg-epoch",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ClaimEpoch++ },
			wantSuperseded: true,
		},
		{
			name: "resuming_changed_claim_gen_skips", id: "job-fg-cgen",
			phase: gang.PhaseResuming, foreignClaim: true,
			mutateLive:     func(r *gang.Record) { r.ClaimGen = r.Gen + 1 },
			wantSuperseded: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			p0 := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: tc.id + "-0", Namespace: "default", UID: "u-0"},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			}
			kube := k8sfake.NewSimpleClientset(p0)
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			spec := &gang.Spec{
				ID: types.UID(tc.id), RootUID: types.UID(tc.id),
				RootKind: workload.KindJob, RootName: tc.id,
				Namespace: "default", WKey: "default/" + tc.id, Size: 2,
			}
			stale := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
			var before *gang.Record
			if !tc.deleted {
				live := stale.Clone()
				live.Phase = tc.phase
				live.OpenFencePending = false
				live.LastReason = "own-reason"
				switch tc.phase {
				case gang.PhaseRunning, gang.PhaseAborting:
					live.ClearClaim()
					live.ManifestTombstone = false
					live.ManifestWritten = false
					live.ManifestDirty = false
					live.ManifestSelectionDigest = ""
					live.ResumeOpenRev = 0
					if tc.phase == gang.PhaseRunning {
						for i := 0; i < live.Size; i++ {
							live.Members[i].State = gang.MemberReady
						}
					}
				case gang.PhaseSuspended:
					live.Members[1].State = gang.MemberCommitted
					live.Members[1].MappedRev = 0
				case gang.PhaseResuming:
					if tc.remap {
						live.ResumeMapRev = 14
						live.Rev = 15
						live.Members[1].State = gang.MemberRestored
						live.Members[1].MappedRev = 0
					}
					if tc.alreadyFenced {
						live.ClaimFenced = true
					}
				}
				if tc.mutateLive != nil {
					tc.mutateLive(live)
				}
				var mErr error
				before, _, mErr = c.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
					return live.Clone(), true, nil
				})
				if mErr != nil {
					t.Fatal(mErr)
				}
			}

			st := makeCompleteTestGangState(c, spec, 2, now)
			st.CreatorClusterID = "cluster-a"
			st.CreatorRootUID = tc.id
			if tc.tombstone {
				st.Tombstone = true
			}
			if tc.foreignClaim {
				st.CreatorClusterID = "cluster-b"
				st.CreatorRootUID = "other"
				st.Claim = &gcsstore.GangStateClaim{
					ClusterID:        "cluster-b",
					RootUID:          "other",
					Epoch:            1,
					Gen:              2,
					State:            gcsstore.GangClaimStateOpening,
					ClaimExpiresUnix: now.Add(time.Hour).Unix(),
				}
			}
			srv.setState(t, gcs, st)

			c.gang.setGangOpenFenceError(tc.id, 2, errors.New("prior error"))
			kube.ClearActions()
			out, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, stale)
			c.waitGangFanOut(ctx)
			if err == nil || fanOut {
				t.Fatalf("expected non-nil err and fanOut=false, got fanOut=%v err=%v", fanOut, err)
			}
			if got := errors.Is(err, errGangOpenFenceSuperseded); got != tc.wantSuperseded {
				t.Fatalf("errors.Is(errGangOpenFenceSuperseded) = %v, want %v (err=%v)", got, tc.wantSuperseded, err)
			}
			if tc.deleted {
				if out != nil {
					t.Fatalf("expected nil returned record when live record is deleted, got %+v", out)
				}
				if gotErr := c.gang.getGangOpenFenceError(tc.id, 2); gotErr != "" {
					t.Fatalf("expected stored error cleared, got %q", gotErr)
				}
				if n := countPodUpdates(kube); n != 0 {
					t.Fatalf("expected 0 fan-out pod updates, got %d", n)
				}
				return
			}

			after, gErr := c.getGangRecord(ctx, spec.ID)
			if gErr != nil || after == nil {
				t.Fatalf("getGangRecord: rec=%+v err=%v", after, gErr)
			}
			if out == nil || out.Phase != after.Phase || out.Rev != after.Rev {
				t.Fatalf("expected returned record to match live (phase=%s rev=%d), got %+v", after.Phase, after.Rev, out)
			}
			if after.ClaimFenced != tc.wantFenced {
				t.Fatalf("ClaimFenced = %v, want %v", after.ClaimFenced, tc.wantFenced)
			}
			if tc.wantMutated {
				if after.Rev != before.Rev+1 || !strings.Contains(after.LastReason, "opening fence lost to foreign owner") {
					t.Fatalf("expected fenced mutation, got rev=%d (before %d) reason=%q", after.Rev, before.Rev, after.LastReason)
				}
				if c.gang.getGangOpenFenceError(tc.id, 2) == "" {
					t.Fatal("expected real foreign-owner error retained")
				}
				if n := countPodUpdates(kube); n == 0 {
					t.Fatal("expected fan-out pod update when newly fenced")
				}
				return
			}

			if after.Rev != before.Rev || after.LastReason != before.LastReason {
				t.Fatalf("expected unchanged record, got rev=%d reason=%q (want rev=%d reason=%q)",
					after.Rev, after.LastReason, before.Rev, before.LastReason)
			}
			if n := countPodUpdates(kube); n != 0 {
				t.Fatalf("expected 0 fan-out pod updates on skipped fence, got %d", n)
			}
			if tc.wantSuperseded {
				if gotErr := c.gang.getGangOpenFenceError(tc.id, 2); gotErr != "" {
					t.Fatalf("expected stored error cleared, got %q", gotErr)
				}
				for _, failPolicy := range []bool{false, true} {
					need, nErr := needsGangSeedOrRehydrate(after, failPolicy, now)
					if after.ClaimReleasePending {
						if need || nErr == nil {
							t.Fatalf("needsGangSeedOrRehydrate(failPolicy=%v) = (%v, %v), want (false, non-nil)", failPolicy, need, nErr)
						}
					} else if nErr != nil || need {
						t.Fatalf("needsGangSeedOrRehydrate(failPolicy=%v) = (%v, %v), want (false, nil)", failPolicy, need, nErr)
					}
				}
				if tc.phase == gang.PhaseRunning {
					probe := after.Clone()
					ch, res := gang.Advance(probe, gang.Event{
						Kind: gang.EventReport, Index: 0, Gen: 2,
						PodUID: probe.Members[0].PodUID, State: gang.MemberFailed,
						MidstreamBlocked: true, Detail: "midstream rst",
					}, now)
					if !ch || !res.Accepted || probe.Phase != gang.PhaseAborting {
						t.Fatalf("expected MidstreamBlocked to still abort, got ch=%v res=%+v phase=%s", ch, res, probe.Phase)
					}
				}
				c.dispatchGangOpenFence(stale, now, "deferred")
				c.waitGangManifestFlushes(ctx)
				if c.gang.isGangOpenFenceBackedOff(tc.id, now) {
					t.Fatal("expected superseded foreign-owned skip not to set backoff")
				}
			} else if c.gang.getGangOpenFenceError(tc.id, 2) == "" {
				t.Fatal("expected already-fenced same-claim skip to retain real error")
			}
		})
	}
}

func TestGangLiveGetRefreshesStalledShardWatch(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	pickNonZeroShardID := func(prefix string) string {
		for i := 0; i < 64; i++ {
			cand := fmt.Sprintf("%s-%d", prefix, i)
			if gang.ShardIndex(types.UID(cand)) != 0 {
				return cand
			}
		}
		t.Fatal("no non-zero shard ID found")
		return ""
	}

	newStalled := func(t *testing.T, idStr string, missingKey bool) (*Controller, *gcsstore.Client, *casGangGCSServer, *gang.Spec, int, *time.Time) {
		t.Helper()
		id := types.UID(idStr)
		shardIdx := gang.ShardIndex(id)
		shardName := gang.ShardName(id)
		job, _ := makeIndexedGangJobAndPod("default", idStr, id, 2, 0, "", "", "", "", false)
		p0 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: idStr + "-0", Namespace: "default", UID: "u-0"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.10.1.1"},
		}
		p1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: idStr + "-1", Namespace: "default", UID: "u-1"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.10.1.2"},
		}
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset(job, p0, p1)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		curNow := now
		c.nowFn = func() time.Time { return curNow }
		spec := &gang.Spec{
			ID: id, RootUID: id, RootKind: workload.KindJob, RootName: idStr,
			Namespace: "default", WKey: "default/" + idStr, Size: 2,
		}
		r100 := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		raw100, err := marshalGangRecord(r100, idStr)
		if err != nil {
			t.Fatal(err)
		}
		liveData := map[string]string{}
		if !missingKey {
			r101 := r100.Clone()
			r101.ResumeMapRev = 14
			r101.Rev = 11
			r101.Members[0].MappedRev = 14
			r101.Members[1].MappedRev = 14
			raw101, mErr := marshalGangRecord(r101, idStr)
			if mErr != nil {
				t.Fatal(mErr)
			}
			liveData[idStr] = string(raw101)
		}
		cm100 := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: shardName, Namespace: c.gangNamespace(), UID: "shard-u1",
				ResourceVersion: "100", Labels: gangStateShardLabels(),
			},
			Data: map[string]string{idStr: string(raw100)},
		}
		cm101 := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: shardName, Namespace: c.gangNamespace(), UID: "shard-u1",
				ResourceVersion: "101", Labels: gangStateShardLabels(),
			},
			Data: liveData,
		}
		if _, err := kube.CoreV1().ConfigMaps(c.gangNamespace()).Create(ctx, cm101, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = idStr
		srv.setState(t, gcs, st)

		cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = cmIdx.Add(cm100) // frozen at RV 100
		c.gang.shardInfMu.Lock()
		c.gang.shardInfStarted = true
		c.gang.shardLister = corelisters.NewConfigMapLister(cmIdx)
		c.gang.shardSynced = func() bool { return true }
		c.gang.lastShardCM[shardIdx] = cm100.DeepCopy()
		c.gang.shardInfMu.Unlock()
		return c, gcs, srv, spec, shardIdx, &curNow
	}

	t.Run("changed_map_across_two_ticks", func(t *testing.T) {
		idStr := pickNonZeroShardID("job-stall-map")
		c, gcs, srv, spec, shardIdx, curNow := newStalled(t, idStr, false)
		var openingPosts atomic.Int32
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				openingPosts.Add(1)
			}
			return 0
		})

		// Tick 1 sees frozen RV 100, fails verifyLiveReady via live GET of RV 101,
		// refreshes lastShardCM to RV 101, and skips backoff without writing GCS.
		c.runGangTickOnce(ctx)
		if openingPosts.Load() != 0 {
			t.Fatalf("tick 1: expected 0 opening POSTs on stale RV 100, got %d", openingPosts.Load())
		}
		c.gang.shardInfMu.RLock()
		last := c.gang.lastShardCM[shardIdx]
		c.gang.shardInfMu.RUnlock()
		if last == nil || last.ResourceVersion != "101" {
			t.Fatalf("tick 1: expected lastShardCM[%d] refreshed to RV 101, got %v", shardIdx, last)
		}
		cached := c.getCachedGangRecord(spec.ID)
		if cached == nil || cached.ResumeMapRev != 14 {
			t.Fatalf("tick 1: expected cached ResumeMapRev=14, got %+v", cached)
		}
		if c.gang.isGangOpenFenceBackedOff(idStr, *curNow) {
			t.Fatal("tick 1: expected no backoff after superseded opening fence")
		}

		// Tick 2 reads RV 101 from lastShardCM (informer still frozen at RV 100) and opens.
		*curNow = now.Add(time.Second)
		c.runGangTickOnce(ctx)
		if openingPosts.Load() != 1 {
			t.Fatalf("tick 2: expected 1 opening POST, got %d", openingPosts.Load())
		}
		after, err := c.getGangRecord(ctx, spec.ID)
		if err != nil || after == nil || !after.ClaimOpening || after.ResumeOpenRev == 0 {
			t.Fatalf("tick 2: expected opening fence persisted and advanced, got rec=%+v err=%v", after, err)
		}
		if gotSt := srv.getState(t, gcs, spec.WKey); gotSt == nil || gotSt.Claim == nil || gotSt.Claim.State != gcsstore.GangClaimStateOpening {
			t.Fatalf("tick 2: expected GCS manifest opening, got %+v", gotSt)
		}
	})

	t.Run("missing_key_across_two_ticks", func(t *testing.T) {
		idStr := pickNonZeroShardID("job-stall-del")
		c, _, srv, spec, shardIdx, curNow := newStalled(t, idStr, true)
		var gets, openingPosts atomic.Int32
		srv.setHooks(func(*http.Request, string) int {
			gets.Add(1)
			return 0
		}, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				openingPosts.Add(1)
			}
			return 0
		})

		// Tick 1 refreshes lastShardCM to RV 101 even when the key is absent in live CM.
		c.runGangTickOnce(ctx)
		if gets.Load() == 0 || openingPosts.Load() != 0 {
			t.Fatalf("tick 1: expected GCS GET and 0 opening POSTs, got gets=%d posts=%d", gets.Load(), openingPosts.Load())
		}
		c.gang.shardInfMu.RLock()
		last := c.gang.lastShardCM[shardIdx]
		c.gang.shardInfMu.RUnlock()
		if last == nil || last.ResourceVersion != "101" {
			t.Fatalf("tick 1: expected lastShardCM[%d] refreshed to RV 101 on missing key, got %v", shardIdx, last)
		}
		if cached := c.getCachedGangRecord(spec.ID); cached != nil {
			t.Fatalf("tick 1: expected cached record cleared after missing-key GET, got %+v", cached)
		}

		// Tick 2 no longer sees the deleted record despite the frozen RV 100 informer.
		gets.Store(0)
		*curNow = now.Add(time.Second)
		c.runGangTickOnce(ctx)
		if gets.Load() != 0 || openingPosts.Load() != 0 {
			t.Fatalf("tick 2: expected 0 GCS activity for deleted key, got gets=%d posts=%d", gets.Load(), openingPosts.Load())
		}
	})
}
