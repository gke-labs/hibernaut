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
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func countWarningEventsForObject(t *testing.T, kube *k8sfake.Clientset, ns, kind, name, reason string) int {
	t.Helper()
	evs, err := kube.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	n := 0
	for _, ev := range evs.Items {
		if ev.Type == corev1.EventTypeWarning && ev.Reason == reason &&
			ev.InvolvedObject.Kind == kind && ev.InvolvedObject.Name == name {
			n++
		}
	}
	return n
}

func makeFencedRaySpec(id types.UID, name string, size int) *gang.Spec {
	return &gang.Spec{
		ID:              id,
		RootUID:         id,
		WKey:            "ml/raycluster/" + name,
		Namespace:       "ml",
		RootKind:        workload.KindRayCluster,
		RootName:        name,
		ChildRootName:   name,
		ChildRootUID:    id,
		HeadServiceName: name + "-head-svc",
		Size:            size,
		Index:           -1,
		SlotGroup:       "workers",
		SlotOffset:      1,
		SlotCount:       size - 1,
		SlotHint:        -1,
		MemberIdentity: func(i int) (string, string) {
			if i == 0 {
				return "ray-" + name + "-0", "headgroup-0"
			}
			return fmt.Sprintf("ray-%s-%d", name, i), fmt.Sprintf("workers-%d", i)
		},
	}
}

func makeFencedGangRecord(spec *gang.Spec, size int, gen uint64) *gang.Record {
	members := make(map[int]*gang.MemberRecord, size)
	for i := 0; i < size; i++ {
		members[i] = &gang.MemberRecord{
			Index:      i,
			Namespace:  spec.Namespace,
			State:      gang.MemberCommitted,
			SnapshotID: fmt.Sprintf("old-snap-%d", i),
		}
	}
	return &gang.Record{
		ID:              string(spec.ID),
		WKey:            spec.WKey,
		Namespace:       spec.Namespace,
		RootKind:        spec.RootKind,
		RootName:        spec.RootName,
		RootUID:         string(spec.RootUID),
		ChildRootName:   spec.ChildRootName,
		ChildRootUID:    string(spec.ChildRootUID),
		HeadServiceName: spec.HeadServiceName,
		Phase:           gang.PhaseSuspended,
		Gen:             gen,
		Rev:             7,
		Size:            size,
		VIPCIDR:         gang.DefaultVIPCIDR,
		CrossCluster:    true,
		ClaimFenced:     true,
		ClaimOpening:    false,
		Members:         members,
	}
}

func TestGangCommitAdmitRejectsFencedResizeBeforeReseed(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	cases := []struct {
		name    string
		oldSize int
		newSize int
		idx     int
	}{
		{name: "grow_2_to_3_new_idx", oldSize: 2, newSize: 3, idx: 2},
		{name: "grow_2_to_3_in_range", oldSize: 2, newSize: 3, idx: 0},
		{name: "shrink_3_to_2_in_range", oldSize: 3, newSize: 2, idx: 0},
	}
	for _, tc := range cases {
		for _, dryRun := range []bool{false, true} {
			mode := "live"
			if dryRun {
				mode = "dry_run"
			}
			t.Run(tc.name+"_"+mode, func(t *testing.T) {
				id := types.UID("fenced-job-uid")
				job, pod := makeIndexedGangJobAndPod("default", "fz", id, tc.newSize, tc.idx, "", "fz-"+strconv.Itoa(tc.idx), "", "", false)
				gcs, srv := newCASGangGCS(t, "bkt")
				kube := k8sfake.NewSimpleClientset(job)
				dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
				c := newTestGangController(t, kube, dyn, gcs, true)
				c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")
				c.nowFn = func() time.Time { return now }

				newSpec := &gang.Spec{
					ID: id, RootUID: id, WKey: "default/fz", Namespace: "default",
					RootKind: workload.KindJob, RootName: "fz", Size: tc.newSize, Index: tc.idx, SurvivorHold: true,
				}
				// Seed a claimable remote manifest matching the resized spec so a missing
				// pre-seed check would actually claim and overwrite the fenced record.
				srv.setState(t, gcs, makeCompleteTestGangState(c, newSpec, 2, now))

				seed := makeFencedGangRecord(newSpec, tc.oldSize, 2)
				raw, err := marshalGangRecord(seed, string(id))
				if err != nil {
					t.Fatal(err)
				}
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
				before, err := c.getGangRecord(ctx, id)
				if err != nil || before == nil {
					t.Fatalf("getGangRecord before: %v", err)
				}

				postsBefore := srv.postCount.Load()
				smName, _ := gangMemberIdentity(newSpec, tc.idx)
				gctx := &gangAdmissionContext{
					spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
					specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(newSpec, tc.idx),
				}
				admitErr := c.gangCommitAdmit(ctx, gctx, pod.DeepCopy(), false, dryRun)
				var conflictErr *gangConflictAdmissionError
				if !errors.As(admitErr, &conflictErr) {
					t.Fatalf("expected *gangConflictAdmissionError, got %v", admitErr)
				}
				if _, code := gangAdmissionErrorStatus(admitErr); code != http.StatusConflict {
					t.Fatalf("expected 409 status, got %d", code)
				}
				if srv.postCount.Load() != postsBefore || srv.getState(t, gcs, newSpec.WKey).Claim != nil {
					t.Fatalf("expected zero new claim writes, posts %d -> %d, claim=%+v",
						postsBefore, srv.postCount.Load(), srv.getState(t, gcs, newSpec.WKey).Claim)
				}
				after, err := c.getGangRecord(ctx, id)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("expected fenced record unchanged, err=%v before=%+v after=%+v", err, before, after)
				}
				gotEv := hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict)
				if gotEv != !dryRun {
					t.Fatalf("GangConfigConflict event = %v, want %v", gotEv, !dryRun)
				}
			})
		}
	}

	t.Run("cas_callback_rejects_concurrently_inserted_fenced_record", func(t *testing.T) {
		id := types.UID("fenced-cas-job")
		job, pod := makeIndexedGangJobAndPod("default", "fzc", id, 3, 0, "", "fzc-0", "", "", false)
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		newSpec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/fzc", Namespace: "default",
			RootKind: workload.KindJob, RootName: "fzc", Size: 3, Index: 0, SurvivorHold: true,
		}
		seed := makeFencedGangRecord(newSpec, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		var insertOnce sync.Once
		srv.setHooks(func(*http.Request, string) int {
			insertOnce.Do(func() {
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
			})
			return 0
		}, nil)
		smName, _ := gangMemberIdentity(newSpec, 0)
		gctx := &gangAdmissionContext{
			spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(newSpec, 0),
		}
		err := c.gangCommitAdmit(ctx, gctx, pod, false, false)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) {
			t.Fatalf("expected *gangConflictAdmissionError from CAS callback, got %v", err)
		}
		after, _ := c.getGangRecord(ctx, id)
		if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
			t.Fatalf("expected original fenced record untouched, got %+v", after)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict) {
			t.Fatal("expected GangConfigConflict event emitted outside CAS")
		}
	})

	t.Run("pre_claim_rejects_concurrently_inserted_fenced_record_with_claimable_manifest", func(t *testing.T) {
		id := types.UID("fenced-preclaim-job")
		job, pod := makeIndexedGangJobAndPod("default", "fzp", id, 3, 0, "", "fzp-0", "", "", false)
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		if _, cidErr := c.effectiveGangClusterID(ctx); cidErr != nil {
			t.Fatalf("effectiveGangClusterID: %v", cidErr)
		}

		newSpec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/fzp", Namespace: "default",
			RootKind: workload.KindJob, RootName: "fzp", Size: 3, Index: 0, SurvivorHold: true,
		}
		srv.setState(t, gcs, makeCompleteTestGangState(c, newSpec, 2, now))
		seed := makeFencedGangRecord(newSpec, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		var insertOnce sync.Once
		srv.setHooks(func(*http.Request, string) int {
			insertOnce.Do(func() {
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
			})
			return 0
		}, nil)
		postsBefore := srv.postCount.Load()
		smName, _ := gangMemberIdentity(newSpec, 0)
		gctx := &gangAdmissionContext{
			spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(newSpec, 0),
		}
		err := c.gangCommitAdmit(ctx, gctx, pod, false, false)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) || err != conflictErr {
			t.Fatalf("expected unwrapped *gangConflictAdmissionError, got %T: %v", err, err)
		}
		if _, code := gangAdmissionErrorStatus(err); code != http.StatusConflict {
			t.Fatalf("expected 409 status, got %d", code)
		}
		if srv.postCount.Load() != postsBefore || srv.getState(t, gcs, newSpec.WKey).Claim != nil {
			t.Fatalf("expected 0 remote POSTs and nil claim, posts %d -> %d, claim=%+v",
				postsBefore, srv.postCount.Load(), srv.getState(t, gcs, newSpec.WKey).Claim)
		}
		after, _ := c.getGangRecord(ctx, id)
		if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
			t.Fatalf("expected original fenced record untouched, got %+v", after)
		}
		if got := countWarningEventsForObject(t, kube, "default", workload.KindJob, "fzp", gang.ReasonConfigConflict); got != 1 {
			t.Fatalf("expected exactly 1 GangConfigConflict event on Job, got %d", got)
		}
	})

	for _, tc := range []struct {
		name           string
		reuseClaim     bool
		leaderElection bool
		sharedLease    bool
		wantPosts      int32
		wantClaimEpoch uint64 // 0 means Claim == nil
	}{
		{name: "rolls_back_fresh_unadopted_claim", wantPosts: 2, wantClaimEpoch: 0},
		{name: "keeps_reused_same_owner_claim", reuseClaim: true, wantPosts: 1, wantClaimEpoch: 3},
		{name: "keeps_claim_when_leader_election_enabled", leaderElection: true, wantPosts: 1, wantClaimEpoch: 1},
		{name: "keeps_claim_with_concurrent_seed_lease", sharedLease: true, wantPosts: 1, wantClaimEpoch: 1},
	} {
		t.Run("post_claim_cas_conflict_"+tc.name, func(t *testing.T) {
			id := types.UID("fenced-post-" + tc.name)
			job, pod := makeIndexedGangJobAndPod("default", "fzr", id, 3, 0, "", "fzr-0", "", "", false)
			gcs, srv := newCASGangGCS(t, "bkt")
			kube := k8sfake.NewSimpleClientset(job)
			c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c.nowFn = func() time.Time { return now }
			c.leaderElectionEnabled.Store(tc.leaderElection)
			c.isLeader.Store(tc.leaderElection)

			newSpec := &gang.Spec{
				ID: id, RootUID: id, WKey: "default/fzr", Namespace: "default",
				RootKind: workload.KindJob, RootName: "fzr", Size: 3, Index: 0, SurvivorHold: true,
			}
			st := makeCompleteTestGangState(c, newSpec, 2, now)
			if tc.reuseClaim {
				myCluster, cidErr := c.effectiveGangClusterID(ctx)
				if cidErr != nil {
					t.Fatalf("effectiveGangClusterID: %v", cidErr)
				}
				st.LastClaimEpoch = 3
				st.Claim = &gcsstore.GangStateClaim{
					ClusterID:        myCluster,
					RootUID:          string(id),
					Epoch:            3,
					Gen:              2,
					State:            gcsstore.GangClaimStateClaimed,
					SelectionDigest:  gcsstore.ComputeGangStateSelectionDigest(st),
					ClaimExpiresUnix: now.Add(20 * time.Minute).Unix(),
				}
			}
			srv.setState(t, gcs, st)
			if tc.sharedLease {
				peerKey, lErr := c.gang.acquireGangSeedLease(ctx, id)
				if lErr != nil {
					t.Fatalf("acquire peer seed lease: %v", lErr)
				}
				defer c.gang.releaseGangSeedLease(peerKey)
			}

			seed := makeFencedGangRecord(newSpec, 2, 2)
			raw, _ := marshalGangRecord(seed, string(id))
			var insertOnce sync.Once
			srv.setHooks(nil, func(*http.Request, string, []byte) int {
				insertOnce.Do(func() {
					seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
				})
				return 0
			})

			smName, _ := gangMemberIdentity(newSpec, 0)
			gctx := &gangAdmissionContext{
				spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
				specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(newSpec, 0),
			}
			err := c.gangCommitAdmit(ctx, gctx, pod, false, false)
			var conflictErr *gangConflictAdmissionError
			if !errors.As(err, &conflictErr) {
				t.Fatalf("expected *gangConflictAdmissionError, got %v", err)
			}
			if _, code := gangAdmissionErrorStatus(err); code != http.StatusConflict {
				t.Fatalf("expected 409 status, got %d", code)
			}
			after, _ := c.getGangRecord(ctx, id)
			if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
				t.Fatalf("expected original fenced record untouched, got %+v", after)
			}
			gotState := srv.getState(t, gcs, newSpec.WKey)
			if gotPosts := srv.postCount.Load(); gotPosts != tc.wantPosts {
				t.Fatalf("remote POSTs = %d, want %d (claim=%+v)", gotPosts, tc.wantPosts, gotState.Claim)
			}
			if tc.wantClaimEpoch == 0 {
				if gotState.Claim != nil || gotState.LastClaimEpoch != 1 {
					t.Fatalf("expected fresh claim released with LastClaimEpoch=1, got claim=%+v last=%d",
						gotState.Claim, gotState.LastClaimEpoch)
				}
			} else if gotState.Claim == nil || gotState.Claim.Epoch != tc.wantClaimEpoch {
				t.Fatalf("expected claim preserved at epoch %d, got %+v", tc.wantClaimEpoch, gotState.Claim)
			}
			if !hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict) {
				t.Fatal("expected GangConfigConflict event emitted outside CAS")
			}
		})
	}

	t.Run("metadata_decline_conflict_does_not_emit_config_conflict", func(t *testing.T) {
		id := types.UID("fenced-meta-job")
		job, pod := makeIndexedGangJobAndPod("default", "fzm", id, 2, 0, "", "fzm-0", "", "", false)
		if pod.Annotations == nil {
			pod.Annotations = make(map[string]string)
		}
		pod.Annotations["example.com/pad"] = strings.Repeat("x", 260*1024)
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/fzm", Namespace: "default",
			RootKind: workload.KindJob, RootName: "fzm", Size: 2, Index: 0, SurvivorHold: true,
		}
		srv.setState(t, gcs, makeCompleteTestGangState(c, spec, 2, now))
		smName, _ := gangMemberIdentity(spec, 0)
		gctx := &gangAdmissionContext{
			spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(spec, 0),
		}
		_, err := c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, true)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) {
			t.Fatalf("expected *gangConflictAdmissionError for oversized metadata, got %v", err)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonOptInDeclined) {
			t.Fatal("expected GangOptInDeclined event")
		}
		if hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict) {
			t.Fatal("expected no duplicate GangConfigConflict event on metadata decline")
		}
	})

	t.Run("controls_same_size_rehydrate_and_new_uid_succeed", func(t *testing.T) {
		id := types.UID("fenced-ok-uid")
		job, pod0 := makeIndexedGangJobAndPod("default", "fzok", id, 2, 0, "", "fzok-0", "", "", false)
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		spec2 := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/fzok", Namespace: "default",
			RootKind: workload.KindJob, RootName: "fzok", Size: 2, Index: 0, SurvivorHold: true,
		}
		srv.setState(t, gcs, makeCompleteTestGangState(c, spec2, 2, now))
		seed := makeFencedGangRecord(spec2, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		smName, _ := gangMemberIdentity(spec2, 0)
		gctx := &gangAdmissionContext{
			spec: spec2, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(spec2, 0),
		}
		if err := c.gangCommitAdmit(ctx, gctx, pod0, false, false); err != nil {
			t.Fatalf("same-size fenced rehydrate failed: %v", err)
		}
		rehyd, _ := c.getGangRecord(ctx, id)
		if rehyd == nil || rehyd.ClaimFenced || rehyd.ClaimEpoch != 1 || rehyd.Size != 2 {
			t.Fatalf("expected rehydrated epoch 1 size 2, got %+v", rehyd)
		}

		// New-UID recreated workload with size 3 starts a distinct record cleanly.
		newID := types.UID("fenced-new-uid")
		job3, pod3 := makeIndexedGangJobAndPod("default", "fzok", newID, 3, 2, "", "fzok-2", "", "", false)
		_, _ = kube.BatchV1().Jobs("default").Update(ctx, job3, metav1.UpdateOptions{})
		spec3 := &gang.Spec{
			ID: newID, RootUID: newID, WKey: "default/fzok", Namespace: "default",
			RootKind: workload.KindJob, RootName: "fzok", Size: 3, Index: 2, SurvivorHold: true,
		}
		sm3, _ := gangMemberIdentity(spec3, 2)
		gctx3 := &gangAdmissionContext{
			spec: spec3, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			hibernautName: sm3, logicalKey: c.gangMemberLogicalKey(spec3, 2),
		}
		if err := c.gangCommitAdmit(ctx, gctx3, pod3, false, false); err != nil {
			t.Fatalf("new-UID resized gangCommitAdmit failed: %v", err)
		}
		rec3, _ := c.getGangRecord(ctx, newID)
		if rec3 == nil || rec3.Size != 3 {
			t.Fatalf("expected new-UID record size 3, got %+v", rec3)
		}
	})
}

func TestGangAllocateRaySlotRejectsFencedResizeBeforeReseed(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	newRayCtrl := func(t *testing.T, kube *k8sfake.Clientset, dyn *fake.FakeDynamicClient, gcs *gcsstore.Client) *Controller {
		t.Helper()
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")
		c.gang.rayEnabled = true
		c.gang.registry = gang.NewDefaultRegistryWithRay()
		c.nowFn = func() time.Time { return now }
		return c
	}

	cases := []struct {
		name    string
		oldSize int
		newSize int
	}{
		{name: "grow_2_to_3", oldSize: 2, newSize: 3},
		{name: "shrink_3_to_2", oldSize: 3, newSize: 2},
	}
	for _, tc := range cases {
		for _, dryRun := range []bool{false, true} {
			mode := "live"
			if dryRun {
				mode = "dry_run"
			}
			t.Run(tc.name+"_"+mode, func(t *testing.T) {
				id := types.UID("rc-fenced")
				rc := makeCtrlRayCluster("ml", "demo-fz", string(id), int64(tc.newSize-1), true, true)
				kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
				dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
				gcs, srv := newCASGangGCS(t, "bkt")
				c := newRayCtrl(t, kube, dyn, gcs)

				newSpec := makeFencedRaySpec(id, "demo-fz", tc.newSize)
				srv.setState(t, gcs, makeCompleteTestGangState(c, newSpec, 2, now))

				seed := makeFencedGangRecord(newSpec, tc.oldSize, 2)
				raw, err := marshalGangRecord(seed, string(id))
				if err != nil {
					t.Fatal(err)
				}
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
				before, _ := c.getGangRecord(ctx, id)

				worker := makeCtrlRayPod("ml", "demo-fz", string(id), "worker", "workers", true, true)
				postsBefore := srv.postCount.Load()

				// Direct gangAllocateRaySlot check.
				gctx := &gangAdmissionContext{
					spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
					specFP: "fp-1", crossCluster: true,
				}
				_, slotErr := c.gangAllocateRaySlot(ctx, gctx, worker.DeepCopy(), rayPass1State{slot: -1}, false, dryRun)
				var conflictErr *gangConflictAdmissionError
				if !errors.As(slotErr, &conflictErr) {
					t.Fatalf("expected *gangConflictAdmissionError, got %v", slotErr)
				}
				var decErr *raySlotDeclineError
				if errors.As(slotErr, &decErr) {
					t.Fatalf("must not return *raySlotDeclineError (fail-open bypass), got %v", slotErr)
				}

				// Full webhook mutatePod check returns 409 Conflict with no bypass.
				rawW, _ := json.Marshal(worker)
				resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
					Operation: admissionv1.Create,
					Namespace: "ml",
					DryRun:    ptr.To(dryRun),
					Object:    runtime.RawExtension{Raw: rawW},
				})
				if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusConflict {
					t.Fatalf("expected webhook 409 Conflict, got allowed=%v result=%+v", resp.Allowed, resp.Result)
				}

				if srv.postCount.Load() != postsBefore || srv.getState(t, gcs, newSpec.WKey).Claim != nil {
					t.Fatalf("expected zero new claim writes, posts %d -> %d, claim=%+v",
						postsBefore, srv.postCount.Load(), srv.getState(t, gcs, newSpec.WKey).Claim)
				}
				after, err := c.getGangRecord(ctx, id)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatalf("expected fenced Ray record unchanged, err=%v before=%+v after=%+v", err, before, after)
				}
				gotEv := hasWarningEvent(t, kube, "ml", gang.ReasonConfigConflict)
				if gotEv != !dryRun {
					t.Fatalf("GangConfigConflict event = %v, want %v", gotEv, !dryRun)
				}
			})
		}
	}

	t.Run("cas_callback_rejects_concurrently_inserted_fenced_ray_record", func(t *testing.T) {
		id := types.UID("rc-fenced-cas")
		rc := makeCtrlRayCluster("ml", "demo-cas", string(id), 2, true, true)
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newRayCtrl(t, kube, dyn, gcs)

		newSpec := makeFencedRaySpec(id, "demo-cas", 3)
		seed := makeFencedGangRecord(newSpec, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		var insertOnce sync.Once
		srv.setHooks(func(*http.Request, string) int {
			insertOnce.Do(func() {
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
			})
			return 0
		}, nil)

		worker := makeCtrlRayPod("ml", "demo-cas", string(id), "worker", "workers", true, true)
		gctx := &gangAdmissionContext{
			spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true,
		}
		_, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) {
			t.Fatalf("expected *gangConflictAdmissionError from CAS callback, got %v", err)
		}
		after, _ := c.getGangRecord(ctx, id)
		if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
			t.Fatalf("expected original fenced Ray record untouched, got %+v", after)
		}
		if !hasWarningEvent(t, kube, "ml", gang.ReasonConfigConflict) {
			t.Fatal("expected GangConfigConflict event emitted outside CAS")
		}
	})

	t.Run("pre_claim_rejects_concurrently_inserted_fenced_ray_record_with_claimable_manifest", func(t *testing.T) {
		id := types.UID("rc-fenced-preclaim")
		rc := makeCtrlRayCluster("ml", "demo-pre", string(id), 2, true, true)
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newRayCtrl(t, kube, dyn, gcs)

		newSpec := makeFencedRaySpec(id, "demo-pre", 3)
		srv.setState(t, gcs, makeCompleteTestGangState(c, newSpec, 2, now))
		seed := makeFencedGangRecord(newSpec, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		var insertOnce sync.Once
		srv.setHooks(func(*http.Request, string) int {
			insertOnce.Do(func() {
				seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
			})
			return 0
		}, nil)

		postsBefore := srv.postCount.Load()
		worker := makeCtrlRayPod("ml", "demo-pre", string(id), "worker", "workers", true, true)
		gctx := &gangAdmissionContext{
			spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true,
		}
		_, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false)
		var conflictErr *gangConflictAdmissionError
		if !errors.As(err, &conflictErr) || err != conflictErr {
			t.Fatalf("expected unwrapped *gangConflictAdmissionError, got %T: %v", err, err)
		}
		var decErr *raySlotDeclineError
		if errors.As(err, &decErr) {
			t.Fatalf("must not return *raySlotDeclineError, got %v", err)
		}
		if _, code := gangAdmissionErrorStatus(err); code != http.StatusConflict {
			t.Fatalf("expected 409 status, got %d", code)
		}
		if srv.postCount.Load() != postsBefore || srv.getState(t, gcs, newSpec.WKey).Claim != nil {
			t.Fatalf("expected 0 remote POSTs and nil claim, posts %d -> %d, claim=%+v",
				postsBefore, srv.postCount.Load(), srv.getState(t, gcs, newSpec.WKey).Claim)
		}
		after, _ := c.getGangRecord(ctx, id)
		if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
			t.Fatalf("expected original fenced Ray record untouched, got %+v", after)
		}
		if got := countWarningEventsForObject(t, kube, "ml", workload.KindRayCluster, "demo-pre", gang.ReasonConfigConflict); got != 1 {
			t.Fatalf("expected exactly 1 GangConfigConflict event on RayCluster, got %d", got)
		}
	})

	for _, tc := range []struct {
		name           string
		reuseClaim     bool
		leaderElection bool
		wantPosts      int32
		wantClaimEpoch uint64
	}{
		{name: "rolls_back_fresh_unadopted_claim", wantPosts: 2, wantClaimEpoch: 0},
		{name: "keeps_reused_same_owner_claim", reuseClaim: true, wantPosts: 1, wantClaimEpoch: 3},
		{name: "keeps_claim_when_leader_election_enabled", leaderElection: true, wantPosts: 1, wantClaimEpoch: 1},
	} {
		t.Run("post_claim_cas_conflict_"+tc.name, func(t *testing.T) {
			id := types.UID("rc-fenced-post-" + tc.name)
			rc := makeCtrlRayCluster("ml", "demo-post", string(id), 2, true, true)
			kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
			gcs, srv := newCASGangGCS(t, "bkt")
			c := newRayCtrl(t, kube, dyn, gcs)
			c.leaderElectionEnabled.Store(tc.leaderElection)
			c.isLeader.Store(tc.leaderElection)

			newSpec := makeFencedRaySpec(id, "demo-post", 3)
			st := makeCompleteTestGangState(c, newSpec, 2, now)
			if tc.reuseClaim {
				myCluster, cidErr := c.effectiveGangClusterID(ctx)
				if cidErr != nil {
					t.Fatalf("effectiveGangClusterID: %v", cidErr)
				}
				st.LastClaimEpoch = 3
				st.Claim = &gcsstore.GangStateClaim{
					ClusterID:        myCluster,
					RootUID:          string(id),
					Epoch:            3,
					Gen:              2,
					State:            gcsstore.GangClaimStateClaimed,
					SelectionDigest:  gcsstore.ComputeGangStateSelectionDigest(st),
					ClaimExpiresUnix: now.Add(20 * time.Minute).Unix(),
				}
			}
			srv.setState(t, gcs, st)

			seed := makeFencedGangRecord(newSpec, 2, 2)
			raw, _ := marshalGangRecord(seed, string(id))
			var insertOnce sync.Once
			srv.setHooks(nil, func(*http.Request, string, []byte) int {
				insertOnce.Do(func() {
					seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
				})
				return 0
			})

			worker := makeCtrlRayPod("ml", "demo-post", string(id), "worker", "workers", true, true)
			gctx := &gangAdmissionContext{
				spec: newSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
				specFP: "fp-1", crossCluster: true,
			}
			_, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false)
			var conflictErr *gangConflictAdmissionError
			if !errors.As(err, &conflictErr) {
				t.Fatalf("expected *gangConflictAdmissionError, got %v", err)
			}
			var decErr *raySlotDeclineError
			if errors.As(err, &decErr) {
				t.Fatalf("must not return *raySlotDeclineError, got %v", err)
			}
			if _, code := gangAdmissionErrorStatus(err); code != http.StatusConflict {
				t.Fatalf("expected 409 status, got %d", code)
			}
			after, _ := c.getGangRecord(ctx, id)
			if after == nil || after.Size != 2 || !after.ClaimFenced || after.Rev != 7 {
				t.Fatalf("expected original fenced Ray record untouched, got %+v", after)
			}
			gotState := srv.getState(t, gcs, newSpec.WKey)
			if gotPosts := srv.postCount.Load(); gotPosts != tc.wantPosts {
				t.Fatalf("remote POSTs = %d, want %d (claim=%+v)", gotPosts, tc.wantPosts, gotState.Claim)
			}
			if tc.wantClaimEpoch == 0 {
				if gotState.Claim != nil || gotState.LastClaimEpoch != 1 {
					t.Fatalf("expected fresh Ray claim released with LastClaimEpoch=1, got claim=%+v last=%d",
						gotState.Claim, gotState.LastClaimEpoch)
				}
			} else if gotState.Claim == nil || gotState.Claim.Epoch != tc.wantClaimEpoch {
				t.Fatalf("expected Ray claim preserved at epoch %d, got %+v", tc.wantClaimEpoch, gotState.Claim)
			}
			if !hasWarningEvent(t, kube, "ml", gang.ReasonConfigConflict) {
				t.Fatal("expected GangConfigConflict event emitted outside CAS")
			}
		})
	}

	t.Run("controls_same_size_rehydrate_and_new_uid_succeed", func(t *testing.T) {
		id := types.UID("rc-fenced-ok")
		rc := makeCtrlRayCluster("ml", "demo-ok", string(id), 1, true, true)
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newRayCtrl(t, kube, dyn, gcs)

		spec2 := makeFencedRaySpec(id, "demo-ok", 2)
		srv.setState(t, gcs, makeCompleteTestGangState(c, spec2, 2, now))
		seed := makeFencedGangRecord(spec2, 2, 2)
		raw, _ := marshalGangRecord(seed, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		worker := makeCtrlRayPod("ml", "demo-ok", string(id), "worker", "workers", true, true)
		gctx := &gangAdmissionContext{
			spec: spec2, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true,
		}
		if _, err := c.gangAllocateRaySlot(ctx, gctx, worker, rayPass1State{slot: -1}, false, false); err != nil {
			t.Fatalf("same-size fenced Ray rehydrate failed: %v", err)
		}
		rehyd, _ := c.getGangRecord(ctx, id)
		if rehyd == nil || rehyd.ClaimFenced || rehyd.ClaimEpoch != 1 || rehyd.Size != 2 {
			t.Fatalf("expected rehydrated Ray epoch 1 size 2, got %+v", rehyd)
		}

		// New-UID recreated RayCluster with size 3 allocates cleanly.
		newID := types.UID("rc-new-uid")
		rc3 := makeCtrlRayCluster("ml", "demo-ok", string(newID), 2, true, true)
		_, _ = dyn.Resource(rayClusterGVR).Namespace("ml").Update(ctx, rc3, metav1.UpdateOptions{})
		spec3 := makeFencedRaySpec(newID, "demo-ok", 3)
		w3 := makeCtrlRayPod("ml", "demo-ok", string(newID), "worker", "workers", true, true)
		gctx3 := &gangAdmissionContext{spec: spec3, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout}
		if _, err := c.gangAllocateRaySlot(ctx, gctx3, w3, rayPass1State{slot: -1}, false, false); err != nil {
			t.Fatalf("new-UID resized Ray slot allocation failed: %v", err)
		}
		rec3, _ := c.getGangRecord(ctx, newID)
		if rec3 == nil || rec3.Size != 3 {
			t.Fatalf("expected new-UID Ray record size 3, got %+v", rec3)
		}
	})
}
