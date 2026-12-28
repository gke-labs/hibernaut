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
	"math"
	"net/http"
	"slices"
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
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestGangStockoutTwiceThenWarmRestoreOnPeerCluster(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	gcs, srv := newCASGangGCS(t, "bkt")

	idA := types.UID("job-stockout-a")
	jobA, podA0 := makeIndexedGangJobAndPod("default", "so", idA, 3, 0, "", "so-0", "", "", false)
	kubeA := k8sfake.NewSimpleClientset(jobA)
	seedShard0WithUID(t, kubeA, "cluster-a")
	cA := newTestGangController(t, kubeA, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	cA.nowFn = func() time.Time { return now }

	specA := &gang.Spec{
		ID: idA, RootUID: idA, WKey: "default/so", Namespace: "default",
		RootKind: workload.KindJob, RootName: "so", Size: 3, SurvivorHold: true,
	}
	orig := makeCompleteTestGangState(cA, specA, 2, now)
	orig.CreatorClusterID = "cluster-src"
	orig.CreatorRootUID = "uid-src"
	srv.setState(t, gcs, orig)

	smName, _ := gangMemberIdentity(specA, 0)
	var prevRev uint64
	for round := 1; round <= 2; round++ {
		gctx := &gangAdmissionContext{
			spec: specA, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
			specFP: "fp-1", crossCluster: true, hibernautName: smName,
			logicalKey: cA.gangMemberLogicalKey(specA, 0),
		}
		if err := cA.gangCommitAdmit(ctx, gctx, podA0.DeepCopy(), false, false); err != nil {
			t.Fatalf("round %d admit: %v", round, err)
		}
		if gctx.rec.Phase != gang.PhaseSuspended || gctx.rec.ClaimEpoch != uint64(round) {
			t.Fatalf("round %d: got phase=%s epoch=%d", round, gctx.rec.Phase, gctx.rec.ClaimEpoch)
		}
		if round == 2 && gctx.rec.Rev <= prevRev {
			t.Fatalf("round 2: expected monotone Rev > %d, got %d", prevRev, gctx.rec.Rev)
		}
		if round == 2 && gctx.rec.Members[0].DirectiveRev <= prevRev {
			t.Fatalf("round 2: expected recomputed DirectiveRev > %d, got %d", prevRev, gctx.rec.Members[0].DirectiveRev)
		}

		// Stage N-1 (2 of 3) members.
		staged, _, err := cA.mutateGangRecord(ctx, idA, func(cur *gang.Record) (*gang.Record, bool, error) {
			for i := 0; i < 2; i++ {
				_, res := gang.Advance(cur, gang.Event{
					Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberStaged,
					PodUID: fmt.Sprintf("u-r%d-%d", round, i), PodName: fmt.Sprintf("so-r%d-%d", round, i),
				}, now)
				if !res.Accepted {
					return nil, false, fmt.Errorf("stage %d rejected: %s", i, res.Reason)
				}
			}
			return cur, true, nil
		})
		if err != nil {
			t.Fatalf("round %d stage: %v", round, err)
		}
		if staged.RestoreGo {
			t.Fatalf("round %d: expected RestoreGo=false with N-1 staged", round)
		}

		// Stale claim ref must be a no-op.
		staleRef := gangClaimRef{gen: 2, epoch: 99, rootUID: string(idA)}
		if err := cA.releaseGangClaimPreOpenFor(ctx, idA, &staleRef, "stale"); err != nil {
			t.Fatal(err)
		}
		if cur, _ := cA.getGangRecord(ctx, idA); cur.ClaimFenced {
			t.Fatalf("round %d: stale claim ref unexpectedly fenced record", round)
		}

		// Stockout release: round 1 via explicit release, round 2 via atomic assembly timeout tick.
		if round == 1 {
			if err := cA.releaseGangClaimPreOpen(ctx, idA, "stockout"); err != nil {
				t.Fatalf("round 1 release: %v", err)
			}
		} else {
			now = now.Add(gang.DefaultAssemblyTimeout + time.Second)
			cA.runGangTickOnce(ctx)
		}
		cA.waitGangFanOut(ctx)

		local, _ := cA.getGangRecord(ctx, idA)
		if !local.ClaimFenced || local.ClaimReleasePending || local.ManifestWritten || local.ManifestDirty || local.ManifestTombstone {
			t.Fatalf("round %d: unexpected post-release local state: fenced=%v pending=%v written=%v dirty=%v tomb=%v",
				round, local.ClaimFenced, local.ClaimReleasePending, local.ManifestWritten, local.ManifestDirty, local.ManifestTombstone)
		}
		prevRev = local.Rev

		// Late non-retryable MemberFailed while fenced must be ignored and never tombstone GCS.
		afterFail, changed, err := cA.mutateGangRecord(ctx, idA, func(cur *gang.Record) (*gang.Record, bool, error) {
			ok, _ := gang.Advance(cur, gang.Event{
				Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberFailed,
				SnapshotStillValid: false, Detail: "late failure",
			}, now)
			return cur, ok, nil
		})
		if err != nil || changed || afterFail.Phase != gang.PhaseSuspended || afterFail.ManifestTombstone {
			t.Fatalf("round %d: late MemberFailed not ignored: changed=%v phase=%s tomb=%v err=%v",
				round, changed, afterFail.Phase, afterFail.ManifestTombstone, err)
		}
		if st := srv.getState(t, gcs, specA.WKey); st.Tombstone || st.Claim != nil || st.LastClaimEpoch != uint64(round) {
			t.Fatalf("round %d: expected unclaimed non-tombstoned manifest, got %+v", round, st)
		}
	}

	// Cluster B hydrates warmly and advances to opening with epoch 3.
	idB := types.UID("job-stockout-b")
	kubeB := k8sfake.NewSimpleClientset()
	seedShard0WithUID(t, kubeB, "cluster-b")
	cB := newTestGangController(t, kubeB, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	cB.gang.clusterID = "cluster-b"
	cB.nowFn = func() time.Time { return now }
	specB := *specA
	specB.ID, specB.RootUID = idB, idB
	recB, _, _, _, _, err := cB.hydrateGangFromBucket(ctx, nil, &specB, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
	if err != nil || recB == nil || recB.Phase != gang.PhaseSuspended || recB.ClaimEpoch != 3 {
		t.Fatalf("cluster B warm hydrate failed: rec=%+v err=%v", recB, err)
	}
}

func TestGangOpenFencePendingTransient503RecoveryAndForeignFence(t *testing.T) {
	ctx := context.Background()
	curNow := time.Unix(1700000000, 0)
	gcs, srv := newCASGangGCS(t, "bkt")
	id := types.UID("job-fence-503")
	job, _ := makeIndexedGangJobAndPod("default", "f503", id, 2, 0, "", "", "", "", false)
	kube := k8sfake.NewSimpleClientset(job)
	seedShard0WithUID(t, kube, "cluster-a")
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return curNow }

	spec := &gang.Spec{
		ID: id, RootUID: id, WKey: "default/f503", Namespace: "default",
		RootKind: workload.KindJob, RootName: "f503", Size: 2, SurvivorHold: true,
	}
	srv.setState(t, gcs, makeCompleteTestGangState(c, spec, 2, curNow))
	rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
	if err != nil {
		t.Fatal(err)
	}
	origSuspDL := rec.SuspendedDeadlineUnix
	rec.Phase = gang.PhaseResuming
	rec.Rev = 10
	rec.ResumeMapRev = 10
	rec.ResumeDeadlineUnix = curNow.Add(gang.DefaultResumeTimeout).Unix()
	rec.OpenFencePending = true
	for i := 0; i < 2; i++ {
		rec.Members[i].State = gang.MemberMapped
		rec.Members[i].MappedRev = 10
		rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
		rec.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
	}
	seeded, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return rec, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	origDirRev := seeded.Members[0].DirectiveRev

	// Fail storage writes with 503 for 6 consecutive resume windows (> 4).
	srv.setHooks(nil, func(*http.Request, string, []byte) int { return http.StatusServiceUnavailable })
	for w := 1; w <= 6; w++ {
		curNow = curNow.Add(gang.DefaultResumeTimeout + 5*time.Second)
		c.runGangTickOnce(ctx)
		local, _ := c.getGangRecord(ctx, id)
		if local.Phase != gang.PhaseResuming || !local.OpenFencePending || local.ResumeOpenRev != 0 {
			t.Fatalf("window %d: expected Resuming+OpenFencePending, got phase=%s pending=%v openRev=%d",
				w, local.Phase, local.OpenFencePending, local.ResumeOpenRev)
		}
		if local.ResumeRetries != 0 || local.ResumeMapRev != 10 || local.Members[0].DirectiveRev != origDirRev {
			t.Fatalf("window %d: unexpected retry/remap: retries=%d mapRev=%d dirRev=%d (want %d)",
				w, local.ResumeRetries, local.ResumeMapRev, local.Members[0].DirectiveRev, origDirRev)
		}
		if local.SuspendedDeadlineUnix != origSuspDL || local.ResumeDeadlineUnix <= curNow.Unix() {
			t.Fatalf("window %d: bad deadlines susp=%d (want %d) resume=%d now=%d",
				w, local.SuspendedDeadlineUnix, origSuspDL, local.ResumeDeadlineUnix, curNow.Unix())
		}
	}
	if !hasWarningEvent(t, kube, "default", gang.ReasonDegraded) {
		t.Fatal("expected Warning event while OpenFencePending is delayed")
	}

	// Recover via ambiguous write (server writes our opening claim but returns 503): read resolves it.
	var landed atomic.Bool
	srv.setHooks(nil, func(_ *http.Request, _ string, _ []byte) int {
		if landed.CompareAndSwap(false, true) {
			st := srv.getState(t, gcs, spec.WKey)
			st.Claim.State = gcsstore.GangClaimStateOpening
			srv.setState(t, gcs, *st)
		}
		return http.StatusServiceUnavailable
	})
	curNow = curNow.Add(5 * time.Second)
	c.runGangTickOnce(ctx)
	local, _ := c.getGangRecord(ctx, id)
	if !local.ClaimOpening || local.ResumeOpenRev == 0 || local.OpenFencePending || local.RestoreGo {
		t.Fatalf("expected warm recovery after ambiguous opening write, got %+v", local)
	}
	dir, err := gang.DirectiveFor(local, 0)
	if err != nil || dir.RestoreGo || dir.Gate != gang.GateOpen {
		t.Fatalf("expected post-Open directive with RestoreGo=false, got %+v err=%v", dir, err)
	}

	// Foreign owner during persistOpeningFenceAndAdvance fences locally while keeping snapshots.
	srv.setHooks(nil, nil)
	id2 := types.UID("job-fence-foreign")
	spec2 := &gang.Spec{
		ID: id2, RootUID: id2, WKey: "default/ff", Namespace: "default",
		RootKind: workload.KindJob, RootName: "ff", Size: 2, SurvivorHold: true,
	}
	st2 := makeCompleteTestGangState(c, spec2, 2, curNow)
	st2.Claim = &gcsstore.GangStateClaim{
		ClusterID: "cluster-b", RootUID: "rb", Epoch: 4, Gen: 2,
		State: gcsstore.GangClaimStateClaimed, ClaimExpiresUnix: curNow.Add(10 * time.Minute).Unix(),
	}
	srv.setState(t, gcs, st2)
	rec2 := seeded.Clone()
	rec2.ID, rec2.RootUID, rec2.WKey, rec2.RootName = string(id2), string(id2), spec2.WKey, spec2.RootName
	rec2.ClaimRootUID = string(id2)
	if _, _, err := c.mutateGangRecord(ctx, id2, func(_ *gang.Record) (*gang.Record, bool, error) {
		return rec2, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	fenced, _, oErr := c.persistOpeningFenceAndAdvance(ctx, rec2)
	if oErr == nil || !fenced.ClaimFenced || fenced.ManifestWritten || fenced.Members[0].SnapshotID != "snap-0" {
		t.Fatalf("expected local fence keeping snapshots without ManifestWritten, err=%v rec=%+v", oErr, fenced)
	}
	c.waitGangFanOut(ctx)
}

func TestGangRootDeletionWhileOpeningThenResubmitUnderFail(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	gcs, srv := newCASGangGCS(t, "bkt")
	id := types.UID("job-del-open")
	delTS := metav1.NewTime(now)
	p0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "do-0", Namespace: "default", UID: "u-0", DeletionTimestamp: &delTS},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	p1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "do-1", Namespace: "default", UID: "u-1"},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	// Root Job is already deleted; p0 is still terminating (not yet terminal), p1 is Failed.
	kube := k8sfake.NewSimpleClientset(p0, p1)
	seedShard0WithUID(t, kube, "cluster-a")
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }

	spec := &gang.Spec{
		ID: id, RootUID: id, WKey: "default/do", Namespace: "default",
		RootKind: workload.KindJob, RootName: "do", Size: 2, SurvivorHold: true,
		RootAnnotations: map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail},
	}
	st := makeCompleteTestGangState(c, spec, 3, now)
	digest := gcsstore.ComputeGangStateSelectionDigest(st)
	st.Claim = &gcsstore.GangStateClaim{
		ClusterID: "cluster-a", RootUID: string(id), Epoch: 2, Gen: 3,
		State: gcsstore.GangClaimStateOpening, SelectionDigest: digest,
		ClaimExpiresUnix: now.Add(gang.ClaimLeaseTTL).Unix(),
	}
	st.LastClaimEpoch = 2
	srv.setState(t, gcs, st)

	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
	rec.Gen = 3
	rec.Phase = gang.PhaseResuming
	rec.Rev = 12
	rec.ResumeMapRev = 10
	rec.ResumeOpenRev = 12
	rec.FallbackPolicy = workload.FallbackFail
	rec.ManifestWritten = true
	rec.ManifestGen = 3
	rec.ManifestSelectionDigest = digest
	rec.ClaimClusterID = "cluster-a"
	rec.ClaimRootUID = string(id)
	rec.ClaimEpoch = 2
	rec.ClaimGen = 3
	rec.ClaimSelectionDigest = digest
	rec.ClaimOpening = true
	rec.Members[0].PodName, rec.Members[0].PodUID, rec.Members[0].State = "do-0", "u-0", gang.MemberMapped
	rec.Members[1].PodName, rec.Members[1].PodUID, rec.Members[1].State = "do-1", "u-1", gang.MemberOpen
	if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return rec, true, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Tick 1: p0 has DeletionTimestamp but is still Running -> must retain record and NOT tombstone.
	c.runGangTickOnce(ctx)
	if got, _ := c.getGangRecord(ctx, id); got == nil || !got.ClaimOpening || got.ManifestTombstone {
		t.Fatalf("expected opening record retained while p0 terminates, got %+v", got)
	}
	if srv.getState(t, gcs, spec.WKey).Tombstone {
		t.Fatal("must not tombstone opening fence while member Pod is still running")
	}

	// Resubmission under Fail is blocked while p0 is still running.
	spec2 := *spec
	spec2.ID, spec2.RootUID = "job-del-open-2", "job-del-open-2"
	if _, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, &spec2, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false); err == nil {
		t.Fatal("expected resubmission under Fail blocked before tombstone")
	}

	// Remove p0: tick 2 sets ManifestTombstone and flushes exact owned tombstone; tick 3 deletes local record.
	if err := kube.CoreV1().Pods("default").Delete(ctx, "do-0", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	c.runGangTickOnce(ctx)
	if gotSt := srv.getState(t, gcs, spec.WKey); gotSt == nil || !gotSt.Tombstone {
		t.Fatalf("expected owned opening fence tombstoned after pods exited, got %+v", gotSt)
	}
	c.runGangTickOnce(ctx)
	if got, _ := c.getGangRecord(ctx, id); got != nil {
		t.Fatalf("expected local record deleted after confirmed tombstone, got %+v", got)
	}

	// Resubmission under Fail now succeeds cold with genFloor = 3.
	hyd, _, _, _, genFloor, err := c.hydrateGangFromBucket(ctx, nil, &spec2, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
	if err != nil || hyd != nil || genFloor != 3 {
		t.Fatalf("expected cold resubmission under Fail with genFloor=3, got hyd=%v floor=%d err=%v", hyd, genFloor, err)
	}
}

func TestGangRestoreSnapshotScopeAndNoStorageFence(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("job-snap-scope")
	job, pod := makeIndexedGangJobAndPod("default", "ss", id, 2, 0, "u-0", "ss-0", "n0", "10.116.0.10", false)
	pod.Annotations["hibernaut.gke.io/injected"] = "true"
	pod.Annotations[gang.AnnGangID] = string(id)
	pod.Annotations[gang.AnnGangIndex] = "0"
	pod.Annotations[gang.AnnGangSize] = "2"
	pod.Annotations[gang.AnnGangGen] = "2"
	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), job, pod)
	seedShard0WithUID(t, kube, "cluster-a")
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds())
	c := newTestGangController(t, kube, dyn, nil, true)
	c.nowFn = func() time.Time { return now }

	spec := &gang.Spec{
		ID: id, RootUID: id, WKey: "default/ss", Namespace: "default",
		RootKind: workload.KindJob, RootName: "ss", Size: 2, SurvivorHold: true,
	}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
	rec.Gen = 2
	rec.Phase = gang.PhaseCutting
	rec.CutMode = gang.ModeFullGang
	rec.ManifestWritten = true
	rec.ManifestGen = 2
	rec.Members[0].Victim = true
	rec.Members[0].PodUID = "u-0"
	rec.Members[0].PodName = "ss-0"
	rec.Members[0].NodeName = "n0"
	rec.Members[0].State = gang.MemberPlugged
	rec.Members[1].Victim = true
	rec.Members[1].State = gang.MemberPlugged
	if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return rec, true, nil
	}); err != nil {
		t.Fatal(err)
	}

	callDeny := func(state gang.MemberState, snapID string) (int, string) {
		t.Helper()
		raw, _ := json.Marshal(gang.ReportRequest{
			Action: internalauth.ActionGangReport, NodeName: "n0",
			PodNamespace: "default", PodName: "ss-0", ExpectedPodUID: "u-0",
			Gang:  gang.ActionRef{ID: string(id), Index: 0, Gen: 2},
			State: state, SnapshotID: snapID,
		})
		var code int
		var denyErr error
		c.handleGangAgentActionTyped(ctx, internalauth.ActionGangReport, "n0", raw, func(sc int, _ any, de error, _ string, _ bool) {
			code = sc
			denyErr = de
		})
		var d *agentActionDenial
		if !errors.As(denyErr, &d) {
			t.Fatalf("expected *agentActionDenial for %s/%q, got code=%d err=%v", state, snapID, code, denyErr)
		}
		return code, d.Reason
	}

	// Missing restore-from annotation is rejected for both MemberStaged and MemberRestored.
	for _, st := range []gang.MemberState{gang.MemberStaged, gang.MemberRestored} {
		if code, reason := callDeny(st, "forged-snap"); code != http.StatusForbidden || reason != agentActionDenySnapshotScope {
			t.Fatalf("missing ann %s: got %d/%s", st, code, reason)
		}
	}

	// Mismatched SnapshotID and unverified restore-from annotation are rejected.
	pod.Annotations[annRestoreFrom] = "unverified-snap"
	if _, err := kube.CoreV1().Pods("default").Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if code, reason := callDeny(gang.MemberStaged, "forged-other"); code != http.StatusForbidden || reason != agentActionDenySnapshotScope {
		t.Fatalf("mismatch: got %d/%s", code, reason)
	}
	if code, reason := callDeny(gang.MemberStaged, "unverified-snap"); code != http.StatusForbidden || reason != agentActionDenySnapshotScope {
		t.Fatalf("unverified: got %d/%s", code, reason)
	}

	// Required opening fence fails closed even when gcsClient == nil.
	if _, _, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Phase = gang.PhaseResuming
		cur.Rev = 10
		cur.ResumeMapRev = 10
		cur.Members[0].State = gang.MemberRestored
		cur.Members[0].PodIP = "10.116.0.10"
		cur.Members[1].State = gang.MemberMapped
		cur.Members[1].MappedRev = 10
		cur.Members[1].PodIP = "10.116.0.11"
		return cur, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	mapRaw, _ := json.Marshal(gang.ReportRequest{
		Action: internalauth.ActionGangReport, NodeName: "n0",
		PodNamespace: "default", PodName: "ss-0", ExpectedPodUID: "u-0",
		Gang:  gang.ActionRef{ID: string(id), Index: 0, Gen: 2, Rev: 10},
		State: gang.MemberMapped,
	})
	c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "n0", mapRaw, func(int, any, string, bool) {})
	local, _ := c.getGangRecord(ctx, id)
	if !local.OpenFencePending || local.ResumeOpenRev != 0 || local.ClaimOpening {
		t.Fatalf("expected Open halted with nil gcsClient, got pending=%v openRev=%d opening=%v",
			local.OpenFencePending, local.ResumeOpenRev, local.ClaimOpening)
	}
}

func TestGangPreOpenPreservationRebindProbeAndCapacityGuards(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &gang.Spec{ID: "g-pres", Namespace: "default", RootKind: workload.KindJob, RootName: "pres", Size: 2, SurvivorHold: true}

	// Uncommitted source capture failure in Cutting still aborts even with SnapshotStillValid=true.
	rCut := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rCut.Gen = 2
	rCut.Phase = gang.PhaseCutting
	rCut.Members[0].Victim = true
	rCut.Members[0].State = gang.MemberPlugged
	_, _ = gang.Advance(rCut, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberFailed, SnapshotStillValid: true}, now)
	if rCut.Phase != gang.PhaseAborting {
		t.Fatalf("uncommitted Cutting failure must abort, got %s", rCut.Phase)
	}

	// Committed victim in Cutting and Escalating resets to Committed and records StaleIPs.
	for _, ph := range []gang.Phase{gang.PhaseCutting, gang.PhaseEscalating} {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
		r.Gen = 2
		r.Phase = ph
		r.Members[0].Victim = true
		r.Members[0].State = gang.MemberRestored
		r.Members[0].SnapshotID = "s0"
		r.Members[0].SnapshotGen = 2
		r.Members[0].PodUID = "u0"
		r.Members[0].PodIP = "10.0.0.9"
		r.Members[0].NodeName = "n0"
		r.Members[0].StagedAtUnix = now.Unix()
		_, res := gang.Advance(r, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, PodUID: "u0", State: gang.MemberFailed, SnapshotStillValid: true}, now)
		m0 := r.Members[0]
		if !res.Accepted || r.Phase != ph || m0.State != gang.MemberCommitted || m0.PodUID != "" || m0.PodIP != "" || m0.NodeName != "" || m0.StagedAtUnix != 0 || !slices.Contains(r.StaleIPs, "10.0.0.9") {
			t.Fatalf("%s: unexpected preserved state phase=%s m0=%+v stale=%v", ph, r.Phase, m0, r.StaleIPs)
		}
	}

	// HoldM1: benign WaitTimeout stays in HoldM1 with original deadline; real failure resets MemberRestored and escalates.
	rHold := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeSurvivorHold, gang.DefaultHoldTimeout, "fp", false, now)
	rHold.Gen = 2
	rHold.Phase = gang.PhaseHoldM1
	rHold.HoldDeadlineUnix = now.Add(120 * time.Second).Unix()
	rHold.Members[0].Victim = true
	rHold.Members[0].State = gang.MemberRestored
	rHold.Members[0].SnapshotID = "s0"
	rHold.Members[0].SnapshotGen = 2
	rHold.Members[0].PodUID = "u0"
	rHold.Members[1].State = gang.MemberAligned
	_, _ = gang.Advance(rHold, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, PodUID: "u0", State: gang.MemberFailed, SnapshotStillValid: true, WaitTimeout: true}, now.Add(30*time.Second))
	if rHold.Phase != gang.PhaseHoldM1 || rHold.Members[0].State != gang.MemberCommitted || rHold.HoldDeadlineUnix != now.Add(120*time.Second).Unix() {
		t.Fatalf("HoldM1 benign loss: phase=%s state=%s dl=%d", rHold.Phase, rHold.Members[0].State, rHold.HoldDeadlineUnix)
	}
	rHold.Members[0].State = gang.MemberRestored
	rHold.Members[0].PodUID = "u0-b"
	_, _ = gang.Advance(rHold, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, PodUID: "u0-b", State: gang.MemberFailed, SnapshotStillValid: true}, now.Add(40*time.Second))
	if rHold.Phase != gang.PhaseEscalating || rHold.Members[0].State != gang.MemberCommitted {
		t.Fatalf("HoldM1 real failure: phase=%s state=%s", rHold.Phase, rHold.Members[0].State)
	}

	// MemberStaged never downgrades Mapped on same PodUID, and pre-Open Resuming blocks live rebind.
	rRes := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rRes.Gen = 2
	rRes.Phase = gang.PhaseResuming
	rRes.Members[0].Victim = true
	rRes.Members[0].State = gang.MemberMapped
	rRes.Members[0].MappedRev = 5
	rRes.Members[0].PodUID = "u0"
	_, res := gang.Advance(rRes, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, PodUID: "u0", State: gang.MemberStaged, SnapshotID: "s0"}, now)
	if !res.Accepted || rRes.Members[0].State != gang.MemberMapped || rRes.Members[0].MappedRev != 5 {
		t.Fatalf("expected Mapped not downgraded on backfill, got res=%+v m0=%+v", res, rRes.Members[0])
	}
	_, res = gang.Advance(rRes, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, PodUID: "u-other", State: gang.MemberRestored, PodIP: "10.0.0.2"}, now)
	if res.Accepted {
		t.Fatal("expected pre-Open Resuming rebind blocked without ReplaceDeadSlot")
	}

	// EventRestoreGo enforces ev.Rev == rec.Rev and at least one staged/restored member.
	rSusp := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rSusp.Gen = 2
	rSusp.Rev = 7
	rSusp.Phase = gang.PhaseSuspended
	rSusp.Members[0].State = gang.MemberCommitted
	rSusp.Members[1].State = gang.MemberCommitted
	if _, r := gang.Advance(rSusp, gang.Event{Kind: gang.EventRestoreGo, Gen: 2, Rev: 7}, now); r.Accepted {
		t.Fatal("expected EventRestoreGo rejected with zero staged members")
	}
	rSusp.Members[0].State = gang.MemberStaged
	if _, r := gang.Advance(rSusp, gang.Event{Kind: gang.EventRestoreGo, Gen: 2, Rev: 6}, now); r.Accepted {
		t.Fatal("expected EventRestoreGo rejected on stale Rev")
	}
	if _, r := gang.Advance(rSusp, gang.Event{Kind: gang.EventRestoreGo, Gen: 2, Rev: 7}, now); !r.Accepted || !rSusp.RestoreGo {
		t.Fatalf("expected EventRestoreGo accepted, got %+v", r)
	}

	// Startup probe window applies to all gang warm-restore Pods, floors at 900s, and saturates.
	if got := rayWarmRestoreProbeWindowSec(nil); got != minRestoreStartupWindowSec {
		t.Fatalf("non-gang probe window = %d, want %d", got, minRestoreStartupWindowSec)
	}
	if got := rayWarmRestoreProbeWindowSec(&gangAdmissionContext{spec: spec, restoreBarrierTimeout: 10 * time.Second}); got != 900 {
		t.Fatalf("short barrier probe window = %d, want 900", got)
	}
	bigSpec := &gang.Spec{Size: 254, DeferredResume: false}
	if got := rayWarmRestoreProbeWindowSec(&gangAdmissionContext{spec: bigSpec, restoreBarrierTimeout: 15 * time.Minute}); got != 2*900+74+60 {
		t.Fatalf("N=254 probe window = %d, want %d", got, 2*900+74+60)
	}
	if got := rayWarmRestoreProbeWindowSec(&gangAdmissionContext{spec: bigSpec, restoreBarrierTimeout: time.Duration(math.MaxInt64)}); got != math.MaxInt32 {
		t.Fatalf("overflow probe window = %d, want MaxInt32", got)
	}

	// Expired ClaimFenced && ClaimOpening re-checks under ColdRestart, stays 503 under Fail.
	fencedOpen := &gang.Record{ID: "g1", CrossCluster: true, ClaimFenced: true, ClaimOpening: true, ClaimExpiresUnix: now.Add(-time.Minute).Unix()}
	if need, err := needsGangSeedOrRehydrate(fencedOpen, true, now); need || err == nil {
		t.Fatalf("expected 503 under Fail, got need=%v err=%v", need, err)
	}
	if need, err := needsGangSeedOrRehydrate(fencedOpen, false, now); !need || err != nil {
		t.Fatalf("expected recheck under ColdRestart after expiry, got need=%v err=%v", need, err)
	}

	// Capacity rollback never revokes a sibling-adopted claim.
	ctx := context.Background()
	gcs, srv := newCASGangGCS(t, "bkt")
	kube := k8sfake.NewSimpleClientset()
	seedShard0WithUID(t, kube, "cluster-a")
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }
	capSpec := &gang.Spec{ID: "g-cap-sib", RootUID: "g-cap-sib", WKey: "default/cs", Namespace: "default", RootKind: workload.KindJob, RootName: "cs", Size: 2}
	srv.setState(t, gcs, makeCompleteTestGangState(c, capSpec, 2, now))
	seed, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, capSpec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.mutateGangRecord(ctx, capSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		return seed.Clone(), true, nil
	}); err != nil {
		t.Fatal(err)
	}
	lease, _ := c.gang.acquireGangSeedLease(ctx, capSpec.ID)
	c.handleGangAdmitCapacityError(ctx, nil, capSpec, seed, true, lease, &gangStateCapacityError{shard: "s", msg: "full"})
	c.gang.releaseGangSeedLease(lease)
	if got := srv.getState(t, gcs, capSpec.WKey); got.Claim == nil || got.Claim.Epoch != seed.ClaimEpoch {
		t.Fatalf("expected sibling-adopted claim preserved, got %+v", got)
	}
}
