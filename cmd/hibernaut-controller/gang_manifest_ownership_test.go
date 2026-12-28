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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func seedShard0WithUID(t *testing.T, kube *k8sfake.Clientset, uid types.UID) {
	t.Helper()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      gang.StateShardPrefix + "0",
			Namespace: "hibernaut-system",
			UID:       uid,
			Labels:    gangStateShardLabels(),
		},
	}
	if _, err := kube.CoreV1().ConfigMaps("hibernaut-system").Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		if _, uErr := kube.CoreV1().ConfigMaps("hibernaut-system").Update(context.Background(), cm, metav1.UpdateOptions{}); uErr != nil {
			t.Fatalf("seed shard-0: create=%v update=%v", err, uErr)
		}
	}
}

func driveLocalSuspendAndResume(t *testing.T, c *Controller, spec *gang.Spec, wantCutGen uint64, now time.Time, snapPrefix string) *gang.Record {
	t.Helper()
	ctx := context.Background()
	step := func(ev gang.Event) *gang.Record {
		t.Helper()
		var res gang.TransitionResult
		rec, _, err := c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
			if cur == nil {
				return nil, false, fmt.Errorf("missing gang record %s", spec.ID)
			}
			ok, r := gang.Advance(cur, ev, now)
			res = r
			return cur, ok, nil
		})
		if err != nil {
			t.Fatalf("step %s/%s: %v", ev.Kind, ev.State, err)
		}
		if !res.Accepted {
			t.Fatalf("step %s/%s rejected: %s", ev.Kind, ev.State, res.Reason)
		}
		return rec
	}

	cur, err := c.getGangRecord(ctx, spec.ID)
	if err != nil || cur == nil {
		t.Fatalf("get initial record: rec=%v err=%v", cur, err)
	}
	startGen := cur.Gen
	for i := 0; i < spec.Size; i++ {
		smName, _ := gangMemberIdentity(spec, i)
		cur = step(gang.Event{
			Kind: gang.EventReport, Index: i, Gen: startGen, State: gang.MemberReady,
			PodUID: fmt.Sprintf("u-%s-%d", snapPrefix, i), PodName: fmt.Sprintf("%s-%d", spec.RootName, i),
			Namespace: spec.Namespace, NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.0.%d", i+1),
			HibernautName: smName, LogicalKey: c.gangMemberLogicalKey(spec, i),
		})
	}
	if cur.Phase != gang.PhaseRunning {
		t.Fatalf("expected Running, got %s", cur.Phase)
	}
	cur = step(gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: startGen, ForceFullGang: true, Reason: "spot"})
	if cur.Gen != wantCutGen {
		t.Fatalf("cut gen = %d, want %d", cur.Gen, wantCutGen)
	}
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{Kind: gang.EventReport, Index: i, Gen: wantCutGen, State: gang.MemberHeld})
	}
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{Kind: gang.EventReport, Index: i, Gen: wantCutGen, State: gang.MemberAligned})
	}
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{
			Kind: gang.EventReport, Index: i, Gen: wantCutGen, State: gang.MemberCommitted,
			SnapshotID: fmt.Sprintf("%s-%d", snapPrefix, i), SnapshotBucket: "bkt",
		})
	}
	if cur.Phase != gang.PhaseSuspended || !cur.ManifestDirty {
		t.Fatalf("expected Suspended+ManifestDirty, got phase=%s dirty=%v", cur.Phase, cur.ManifestDirty)
	}
	if err := c.syncGangManifest(ctx, cur); err != nil {
		t.Fatalf("syncGangManifest gen %d: %v", wantCutGen, err)
	}
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{
			Kind: gang.EventReport, Index: i, Gen: wantCutGen, State: gang.MemberRestored,
			PodUID: fmt.Sprintf("r-%s-%d", snapPrefix, i), PodName: fmt.Sprintf("%s-r-%d", spec.RootName, i),
			Namespace: spec.Namespace, NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.1.%d", i+1),
		})
	}
	if cur.Phase != gang.PhaseResuming {
		t.Fatalf("expected Resuming, got %s", cur.Phase)
	}
	mapRev := cur.ResumeMapRev
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{
			Kind: gang.EventReport, Index: i, Gen: wantCutGen, Rev: mapRev,
			State: gang.MemberMapped, RequireOpeningFence: true,
		})
	}
	if !cur.OpenFencePending || cur.ResumeOpenRev != 0 {
		t.Fatalf("expected OpenFencePending before fence, got pending=%v openRev=%d", cur.OpenFencePending, cur.ResumeOpenRev)
	}
	adv, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, cur)
	if err != nil || !fanOut || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
		t.Fatalf("persistOpeningFenceAndAdvance: fanOut=%v err=%v rec=%+v", fanOut, err, adv)
	}
	c.waitGangFanOut(ctx)
	openRev := adv.ResumeOpenRev
	for i := 0; i < spec.Size; i++ {
		cur = step(gang.Event{Kind: gang.EventReport, Index: i, Gen: wantCutGen, Rev: openRev, State: gang.MemberOpen})
	}
	if cur.Phase != gang.PhaseRunning || !cur.ManifestTombstone || cur.ClaimOpenedGen != wantCutGen {
		t.Fatalf("expected Running+ManifestTombstone+ClaimOpenedGen=%d, got phase=%s tomb=%v opened=%d",
			wantCutGen, cur.Phase, cur.ManifestTombstone, cur.ClaimOpenedGen)
	}
	return cur
}

func TestGangColdStartLeftoverManifestGenFloorSuspendAndResume(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	const leftoverGen uint64 = 4

	cases := []struct {
		name   string
		mutate func(st *gcsstore.GangState)
	}{
		{
			name:   "tombstone",
			mutate: func(st *gcsstore.GangState) { st.Tombstone = true },
		},
		{
			name: "stale_incomplete",
			mutate: func(st *gcsstore.GangState) {
				st.Complete = false
				st.Members[1].SnapshotID = ""
				st.UpdatedAtUnix = now.Add(-gang.PendingManifestTTL - time.Minute).Unix()
			},
		},
		{
			name: "expired_opening_cold_restart",
			mutate: func(st *gcsstore.GangState) {
				st.Claim = &gcsstore.GangStateClaim{
					ClusterID: "cluster-old", RootUID: "old-root", Epoch: 2, Gen: leftoverGen,
					State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(-time.Minute).Unix(),
				}
				st.LastClaimEpoch = 2
			},
		},
		{
			name:   "incompatible_spec_fp",
			mutate: func(st *gcsstore.GangState) { st.SpecFingerprint = "fp-old" },
		},
		{
			name:   "incompatible_vip_cidr",
			mutate: func(st *gcsstore.GangState) { st.VIPCIDR = "198.19.0.0/24" },
		},
		{
			name:   "incompatible_size",
			mutate: func(st *gcsstore.GangState) { st.Size = 4 },
		},
		{
			name: "expired_unclaimed_ttl",
			mutate: func(st *gcsstore.GangState) {
				st.UpdatedAtUnix = now.Add(-gang.UnclaimedManifestTTL - time.Hour).Unix()
			},
		},
		{
			name:   "incompatible_logical_key",
			mutate: func(st *gcsstore.GangState) { st.Members[0].LogicalKey = "default/other-key" },
		},
		{
			name:   "disallowed_bucket",
			mutate: func(st *gcsstore.GangState) { st.Members[0].Bucket = "forbidden-bkt" },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			id := types.UID("job-floor-" + tc.name)
			job, pod := makeIndexedGangJobAndPod("default", "train", id, 2, 0, "", "train-0", "", "", false)
			kube := k8sfake.NewSimpleClientset(job)
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			c.localBucket = "bkt"

			spec := &gang.Spec{
				ID: id, RootUID: id, WKey: "default/train", Namespace: "default",
				RootKind: workload.KindJob, RootName: "train", Size: 2, SurvivorHold: true,
			}
			st := makeCompleteTestGangState(c, spec, leftoverGen, now)
			st.CreatorClusterID = "cluster-a"
			st.CreatorRootUID = "prev-uid"
			tc.mutate(&st)
			srv.setState(t, gcs, st)

			smName, _ := gangMemberIdentity(spec, 0)
			makeGCtx := func() *gangAdmissionContext {
				return &gangAdmissionContext{
					spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
					specFP: "fp-1", crossCluster: true, hibernautName: smName,
					logicalKey: c.gangMemberLogicalKey(spec, 0),
				}
			}

			// Dry-run also seeds genFloor.
			dryGCtx := makeGCtx()
			if err := c.gangCommitAdmit(ctx, dryGCtx, pod.DeepCopy(), false, true); err != nil {
				t.Fatalf("dry-run gangCommitAdmit: %v", err)
			}
			if dryGCtx.rec.Phase != gang.PhaseForming || dryGCtx.rec.Gen != leftoverGen {
				t.Fatalf("dry-run got phase=%s gen=%d, want Forming/%d", dryGCtx.rec.Phase, dryGCtx.rec.Gen, leftoverGen)
			}

			gctx := makeGCtx()
			if err := c.gangCommitAdmit(ctx, gctx, pod.DeepCopy(), false, false); err != nil {
				t.Fatalf("gangCommitAdmit: %v", err)
			}
			if gctx.rec.Phase != gang.PhaseForming || gctx.rec.Gen != leftoverGen {
				t.Fatalf("cold admit got phase=%s gen=%d, want Forming/%d", gctx.rec.Phase, gctx.rec.Gen, leftoverGen)
			}

			resumed := driveLocalSuspendAndResume(t, c, spec, leftoverGen+1, now, "s5")
			if err := c.syncGangManifest(ctx, resumed); err != nil {
				t.Fatalf("tombstone sync: %v", err)
			}
			finalSt := srv.getState(t, gcs, spec.WKey)
			if finalSt == nil || finalSt.Gen != leftoverGen+1 || !finalSt.Tombstone {
				t.Fatalf("expected tombstoned gen %d, got %+v", leftoverGen+1, finalSt)
			}
		})
	}
}

func TestGangExplicitWorkloadKeyNewRootName(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	anns := map[string]string{workload.AnnotationWorkloadKey: "shared-run"}
	makeSpec := func(id types.UID, name string) *gang.Spec {
		return &gang.Spec{
			ID: id, RootUID: id, WKey: "default/shared-run", Namespace: "default",
			RootKind: workload.KindJob, RootName: name, Size: 2, SurvivorHold: true,
			RootAnnotations: anns,
		}
	}

	t.Run("after_tombstone_and_incompatible_complete_supersedes", func(t *testing.T) {
		for _, mode := range []string{"tombstone", "incompatible"} {
			gcs, srv := newCASGangGCS(t, "bkt")
			id2 := types.UID("uid-run2-" + mode)
			job2, pod2 := makeIndexedGangJobAndPod("default", "run-2", id2, 2, 0, "", "run-2-0", "", "", false)
			kube := k8sfake.NewSimpleClientset(job2)
			seedShard0WithUID(t, kube, "cluster-a")
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }

			spec1 := makeSpec("uid-run1", "run-1")
			st := makeCompleteTestGangState(c, spec1, 2, now)
			st.CreatorClusterID = "cluster-a"
			st.CreatorRootUID = "uid-run1"
			if mode == "tombstone" {
				st.Tombstone = true
			} else {
				st.SpecFingerprint = "fp-run1"
			}
			srv.setState(t, gcs, st)

			spec2 := makeSpec(id2, "run-2")
			smName, _ := gangMemberIdentity(spec2, 0)
			gctx := &gangAdmissionContext{
				spec: spec2, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
				specFP: "fp-run2", crossCluster: true, hibernautName: smName,
				logicalKey: c.gangMemberLogicalKey(spec2, 0),
			}
			if err := c.gangCommitAdmit(ctx, gctx, pod2.DeepCopy(), false, false); err != nil {
				t.Fatalf("%s: gangCommitAdmit: %v", mode, err)
			}
			if gctx.rec.Phase != gang.PhaseForming || gctx.rec.Gen != 2 || !gctx.rec.ExplicitWKey {
				t.Fatalf("%s: unexpected seed phase=%s gen=%d explicit=%v", mode, gctx.rec.Phase, gctx.rec.Gen, gctx.rec.ExplicitWKey)
			}
			driveLocalSuspendAndResume(t, c, spec2, 3, now, "r2-"+mode)
			got := srv.getState(t, gcs, spec2.WKey)
			if got == nil || got.Gen != 3 || got.RootName != "run-2" || got.CreatorRootUID != string(id2) {
				t.Fatalf("%s: unexpected manifest %+v", mode, got)
			}
		}
	})

	t.Run("compatible_complete_adopts_root_and_opens", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id2 := types.UID("uid-run2-adopt")
		job2, pod2 := makeIndexedGangJobAndPod("default", "run-2", id2, 2, 0, "", "run-2-0", "", "", false)
		kube := k8sfake.NewSimpleClientset(job2)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		spec1 := makeSpec("uid-run1", "run-1")
		st := makeCompleteTestGangState(c, spec1, 3, now)
		st.CreatorClusterID = "cluster-src"
		st.CreatorRootUID = "uid-run1"
		srv.setState(t, gcs, st)

		spec2 := makeSpec(id2, "run-2")
		smName, _ := gangMemberIdentity(spec2, 0)
		gctx := &gangAdmissionContext{
			spec: spec2, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName,
			logicalKey: c.gangMemberLogicalKey(spec2, 0),
		}
		if err := c.gangCommitAdmit(ctx, gctx, pod2.DeepCopy(), false, false); err != nil {
			t.Fatalf("gangCommitAdmit adopt: %v", err)
		}
		if gctx.rec.Phase != gang.PhaseSuspended || gctx.rec.Gen != 3 {
			t.Fatalf("expected warm Suspended gen 3, got %s/%d", gctx.rec.Phase, gctx.rec.Gen)
		}
		adopted := srv.getState(t, gcs, spec2.WKey)
		if adopted.RootName != "run-2" || adopted.CreatorRootUID != "uid-run1" || adopted.Claim == nil || adopted.Claim.RootUID != string(id2) {
			t.Fatalf("expected adopted RootName=run-2 preserving creator, got %+v", adopted)
		}
		// Advance to mapped and confirm Open succeeds under the adopted root name.
		mapped, _, err := c.mutateGangRecord(ctx, id2, func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.Phase = gang.PhaseResuming
			cur.Rev = 10
			cur.ResumeMapRev = 10
			cur.OpenFencePending = true
			for i := 0; i < 2; i++ {
				cur.Members[i].State = gang.MemberMapped
				cur.Members[i].MappedRev = 10
				cur.Members[i].PodUID = fmt.Sprintf("u-%d", i)
				cur.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
			}
			return cur, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		adv, _, err := c.persistOpeningFenceAndAdvance(ctx, mapped)
		if err != nil || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
			t.Fatalf("expected adopted Open to succeed, err=%v rec=%+v", err, adv)
		}
		c.waitGangFanOut(ctx)
	})

	t.Run("live_same_cluster_and_foreign_collisions_rejected", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id1, id2 := types.UID("uid-live-1"), types.UID("uid-live-2")
		job1, _ := makeIndexedGangJobAndPod("default", "run-1", id1, 2, 0, "", "run-1-0", "", "", false)
		job2, pod2 := makeIndexedGangJobAndPod("default", "run-2", id2, 2, 0, "", "run-2-0", "", "", false)
		kube := k8sfake.NewSimpleClientset(job1, job2)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		spec1 := makeSpec(id1, "run-1")
		if _, _, err := c.mutateGangRecord(ctx, id1, func(_ *gang.Record) (*gang.Record, bool, error) {
			return gang.NewRecord(spec1, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now), true, nil
		}); err != nil {
			t.Fatal(err)
		}

		spec2 := makeSpec(id2, "run-2")
		smName, _ := gangMemberIdentity(spec2, 0)
		gctx := &gangAdmissionContext{
			spec: spec2, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName,
			logicalKey: c.gangMemberLogicalKey(spec2, 0),
		}
		err := c.gangCommitAdmit(ctx, gctx, pod2.DeepCopy(), false, false)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) {
			t.Fatalf("expected gangConflictAdmissionError for live duplicate WKey, got %v", err)
		}
		if reason, code := gangAdmissionErrorStatus(err); code != http.StatusConflict || reason != metav1.StatusReasonConflict {
			t.Fatalf("expected 409 Conflict, got %d %s", code, reason)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict) {
			t.Fatal("expected Warning event on live duplicate WKey")
		}

		// Delete run-1 locally, then verify a live foreign claim still blocks run-2 even with mismatched specFP.
		if err := kube.BatchV1().Jobs("default").Delete(ctx, "run-1", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		st := makeCompleteTestGangState(c, spec1, 2, now)
		st.SpecFingerprint = "fp-different"
		st.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-b", RootUID: "uid-b", Epoch: 1, Gen: 2,
			State: gcsstore.GangClaimStateClaimed, ClaimExpiresUnix: now.Add(5 * time.Minute).Unix(),
		}
		srv.setState(t, gcs, st)
		err = c.gangCommitAdmit(ctx, gctx, pod2.DeepCopy(), false, false)
		var retryErr *gangRetryableAdmissionError
		if !errors.As(err, &retryErr) {
			t.Fatalf("expected 503 retryable error on live foreign claim despite spec mismatch, got %v", err)
		}
	})
}

func TestGangManifestSyncConflictsHydrationOrderAndSingleflight(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("uid-sync-guard")
	spec := &gang.Spec{
		ID: id, RootUID: id, WKey: "default/sg", Namespace: "default",
		RootKind: workload.KindJob, RootName: "sg", Size: 2, SurvivorHold: true,
	}

	t.Run("sync_refuses_newer_tombstone_foreign_claim_and_preserves_claimed_members", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		job, _ := makeIndexedGangJobAndPod("default", "sg", id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		// Newer tombstoned gen 3 must NOT be overwritten by delayed gen 2 flush; ManifestDirty stays true.
		tomb3 := makeCompleteTestGangState(c, spec, 3, now)
		tomb3.Tombstone = true
		srv.setState(t, gcs, tomb3)

		rec2 := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
		rec2.Gen = 2
		rec2.Target = 42
		rec2.Phase = gang.PhaseSuspended
		rec2.ManifestWritten = true
		rec2.ManifestGen = 2
		rec2.ManifestDirty = true
		for i := 0; i < 2; i++ {
			rec2.Members[i].LogicalKey = c.gangMemberLogicalKey(spec, i)
			rec2.Members[i].SnapshotID = fmt.Sprintf("snap-%d", i)
			rec2.Members[i].SnapshotGen = 2
			rec2.Members[i].SnapshotBucket = "bkt"
		}
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec2.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.syncGangManifest(ctx, rec2); err == nil {
			t.Fatal("expected syncGangManifest error on newer tombstoned gen")
		}
		if got := srv.getState(t, gcs, spec.WKey); got.Gen != 3 || !got.Tombstone {
			t.Fatalf("newer tombstone overwritten: %+v", got)
		}
		if local, _ := c.getGangRecord(ctx, id); local == nil || !local.ManifestDirty {
			t.Fatalf("expected ManifestDirty kept true on conflict, got %+v", local)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonDegraded) {
			t.Fatal("expected Warning event on manifest sync conflict")
		}

		// Foreign claim on same gen is never copied or overwritten.
		foreign := makeCompleteTestGangState(c, spec, 2, now)
		foreign.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-b", RootUID: "root-b", Epoch: 5, Gen: 2,
			State: gcsstore.GangClaimStateClaimed, ClaimExpiresUnix: now.Add(time.Minute).Unix(),
		}
		srv.setState(t, gcs, foreign)
		if err := c.syncGangManifest(ctx, rec2); err == nil {
			t.Fatal("expected syncGangManifest error on foreign claim")
		}
		if got := srv.getState(t, gcs, spec.WKey); got.Claim == nil || got.Claim.ClusterID != "cluster-b" {
			t.Fatalf("foreign claim mutated: %+v", got)
		}

		// Owned complete claimed manifest with empty member Bucket is never rewritten with default bucket.
		unbucketed := makeCompleteTestGangState(c, spec, 2, now)
		unbucketed.Members[0].Bucket = ""
		unbucketedDigest := gcsstore.ComputeGangStateSelectionDigest(unbucketed)
		unbucketed.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: string(id), Epoch: 6, Gen: 2,
			State: gcsstore.GangClaimStateClaimed, SelectionDigest: unbucketedDigest,
			ClaimExpiresUnix: now.Add(time.Minute).Unix(),
		}
		srv.setState(t, gcs, unbucketed)
		ownedRec := rec2.Clone()
		ownedRec.Members[0].SnapshotBucket = ""
		ownedRec.ClaimClusterID = "cluster-a"
		ownedRec.ClaimRootUID = string(id)
		ownedRec.ClaimEpoch = 6
		ownedRec.ClaimGen = 2
		ownedRec.ClaimSelectionDigest = unbucketedDigest
		ownedRec.HeadServiceName = "new-head"
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return ownedRec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.syncGangManifest(ctx, ownedRec); err != nil {
			t.Fatalf("syncGangManifest on owned claimed manifest: %v", err)
		}
		got := srv.getState(t, gcs, spec.WKey)
		if got.Members[0].Bucket != "" || gcsstore.ComputeGangStateSelectionDigest(*got) != unbucketedDigest {
			t.Fatalf("expected immutable claimed members preserved without bucket defaulting, got %+v", got.Members)
		}
	})

	t.Run("source_open_finishes_stale_incomplete_and_rejects_divergent_complete", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		incomp := makeCompleteTestGangState(c, spec, 2, now)
		incomp.Complete = false
		incomp.Members[1].SnapshotID = ""
		incomp.CreatorClusterID = "cluster-a"
		incomp.CreatorRootUID = string(id)
		srv.setState(t, gcs, incomp)

		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
		rec.Gen = 2
		rec.Target = 42
		rec.Phase = gang.PhaseResuming
		rec.CutMode = gang.ModeFullGang
		rec.Rev = 8
		rec.ResumeMapRev = 8
		rec.ManifestWritten = true
		rec.ManifestGen = 2
		rec.ManifestDirty = true
		rec.OpenFencePending = true
		for i := 0; i < 2; i++ {
			rec.Members[i].LogicalKey = c.gangMemberLogicalKey(spec, i)
			rec.Members[i].SnapshotID = fmt.Sprintf("snap-%d", i)
			rec.Members[i].SnapshotGen = 2
			rec.Members[i].SnapshotBucket = "bkt"
			rec.Members[i].State = gang.MemberMapped
			rec.Members[i].MappedRev = 8
			rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
			rec.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		}
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		adv, _, err := c.persistOpeningFenceAndAdvance(ctx, rec)
		if err != nil || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
			t.Fatalf("expected source open to finish incomplete manifest, err=%v rec=%+v", err, adv)
		}
		c.waitGangFanOut(ctx)
		got := srv.getState(t, gcs, spec.WKey)
		if !got.Complete || got.Members[1].SnapshotID != "snap-1" || got.Claim.SelectionDigest != gcsstore.ComputeGangStateSelectionDigest(*got) {
			t.Fatalf("expected completed manifest with matching digest, got %+v", got)
		}

		// Divergent complete manifest is rejected.
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		div := makeCompleteTestGangState(c, spec, 2, now)
		div.Members[1].SnapshotID = "other-snap"
		srv.setState(t, gcs, div)
		if _, _, err := c.persistOpeningFenceAndAdvance(ctx, rec); err == nil || !strings.Contains(err.Error(), "selection digest") {
			t.Fatalf("expected divergent complete manifest rejected on source open, got %v", err)
		}
	})

	t.Run("hydration_fence_before_mismatch_cas_stale_and_singleflight_policy", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		// Expired opening under Fail blocks even when VIPCIDR and Size mismatch.
		st := makeCompleteTestGangState(c, spec, 5, now)
		st.VIPCIDR = "198.19.0.0/24"
		st.Size = 9
		st.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-b", RootUID: "rb", Epoch: 1, Gen: 5,
			State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(-time.Minute).Unix(),
		}
		srv.setState(t, gcs, st)

		failPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail}}}
		coldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackColdRestart}}}
		if _, _, _, _, _, err := c.hydrateGangFromBucket(ctx, failPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-other", false); err == nil {
			t.Fatal("expected 503 on expired opening under Fail despite VIPCIDR/Size/SpecFP mismatch")
		}

		// Concurrent singleflight callers with ColdRestart vs Fail must not share openingColdMsg.
		var (
			wg      sync.WaitGroup
			coldErr error
			coldW   string
			coldGF  uint64
			failErr error
			inGet   atomic.Int32
		)
		release := make(chan struct{})
		srv.setHooks(func(*http.Request, string) int {
			if inGet.Add(1) == 1 {
				<-release
			}
			return 0
		}, nil)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, _, coldW, coldGF, coldErr = c.hydrateGangFromBucketSingleflight(ctx, coldPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		}()
		for inGet.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
		go func() {
			defer wg.Done()
			_, _, _, _, _, failErr = c.hydrateGangFromBucketSingleflight(ctx, failPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		}()
		close(release)
		wg.Wait()
		srv.setHooks(nil, nil)
		if coldErr != nil || coldW == "" || coldGF != 5 {
			t.Fatalf("cold caller: warn=%q genFloor=%d err=%v", coldW, coldGF, coldErr)
		}
		var retryErr *gangRetryableAdmissionError
		if !errors.As(failErr, &retryErr) {
			t.Fatalf("fail caller must get 503, got %v", failErr)
		}

		// CAS closure returns 503 (never cold) if manifest advances to a newer gen with expired opening.
		base := makeCompleteTestGangState(c, spec, 5, now)
		srv.setState(t, gcs, base)
		var swapped atomic.Bool
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			if swapped.CompareAndSwap(false, true) {
				newer := makeCompleteTestGangState(c, spec, 6, now)
				newer.Claim = &gcsstore.GangStateClaim{
					ClusterID: "cluster-b", RootUID: "rb", Epoch: 2, Gen: 6,
					State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(-time.Minute).Unix(),
				}
				srv.setState(t, gcs, newer)
				return http.StatusPreconditionFailed
			}
			return 0
		})
		rec, _, _, warn, _, err := c.hydrateGangFromBucket(ctx, coldPod, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		if rec != nil || warn != "" || !errors.As(err, &retryErr) {
			t.Fatalf("expected 503 on CAS gen change (not stale openingColdMsg), got rec=%v warn=%q err=%v", rec, warn, err)
		}
	})

	t.Run("unclaimed_tombstone_requires_creator_or_legacy_complete_digest", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		// Legacy incomplete without CreatorRootUID is deferred to retention.
		legacyIncomp := makeCompleteTestGangState(c, spec, 2, now)
		legacyIncomp.Complete = false
		srv.setState(t, gcs, legacyIncomp)
		rec := &gang.Record{
			ID: string(id), RootUID: string(id), WKey: spec.WKey, Namespace: "default",
			RootKind: workload.KindJob, RootName: "sg", Gen: 3, ManifestGen: 2,
			Phase: gang.PhaseForming, CrossCluster: true,
			ManifestSelectionDigest: gcsstore.ComputeGangStateSelectionDigest(legacyIncomp),
		}
		if err := c.tombstoneGangManifest(ctx, gcs, rec, now); err != nil {
			t.Fatal(err)
		}
		if srv.getState(t, gcs, spec.WKey).Tombstone {
			t.Fatal("expected legacy incomplete manifest without creator left untombstoned")
		}

		// Incomplete with different CreatorRootUID is left untombstoned; matching creator succeeds.
		legacyIncomp.CreatorClusterID = "cluster-a"
		legacyIncomp.CreatorRootUID = "other-uid"
		srv.setState(t, gcs, legacyIncomp)
		if err := c.tombstoneGangManifest(ctx, gcs, rec, now); err != nil {
			t.Fatal(err)
		}
		if srv.getState(t, gcs, spec.WKey).Tombstone {
			t.Fatal("expected foreign creator incomplete manifest left untombstoned")
		}
		legacyIncomp.CreatorRootUID = string(id)
		srv.setState(t, gcs, legacyIncomp)
		if err := c.tombstoneGangManifest(ctx, gcs, rec, now); err != nil {
			t.Fatal(err)
		}
		if !srv.getState(t, gcs, spec.WKey).Tombstone {
			t.Fatal("expected matching creator incomplete manifest tombstoned")
		}
	})
}
