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

package gang

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

type fakeReader struct {
	jobs map[string]*batchv1.Job
}

func (fakeReader) GetPod(_ context.Context, _, name string, _ types.UID) (*corev1.Pod, error) {
	return nil, apierrors.NewNotFound(corev1.Resource("pods"), name)
}

func (f fakeReader) GetJob(_ context.Context, ns, name string, _ types.UID) (*batchv1.Job, error) {
	return f.jobs[ns+"/"+name], nil
}

func (fakeReader) GetStatefulSet(_ context.Context, _, name string, _ types.UID) (*appsv1.StatefulSet, error) {
	return nil, apierrors.NewNotFound(appsv1.Resource("statefulsets"), name)
}

func (fakeReader) GetJobSet(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("jobsets"), name)
}

func (fakeReader) GetPyTorchJob(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("pytorchjobs"), name)
}

func (fakeReader) GetTrainJob(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("trainjobs"), name)
}

func (fakeReader) GetLWS(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("leaderworkersets"), name)
}

func (fakeReader) GetRayCluster(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("rayclusters"), name)
}

func (fakeReader) GetRayJob(_ context.Context, _, name string, _ types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(batchv1.Resource("rayjobs"), name)
}

func makeTestSpec(size int) *Spec {
	return &Spec{
		ID:           types.UID("gang-uid-1"),
		WKey:         "default/train",
		Namespace:    "default",
		RootKind:     "Job",
		RootName:     "train",
		Size:         size,
		SurvivorHold: true,
		Hostnames: func(i int) []string {
			return []string{
				"train-" + string(rune('0'+i)),
				"train-" + string(rune('0'+i)) + ".headless",
			}
		},
	}
}

func formRunningGang(t *testing.T, size int, mode string, now time.Time) *Record {
	t.Helper()
	rec := NewRecord(makeTestSpec(size), DefaultVIPCIDR, mode, DefaultHoldTimeout, "fp-1", false, now)
	for i := 0; i < size; i++ {
		_, res := Advance(rec, Event{
			Kind:   EventAdmit,
			Index:  i,
			PodUID: "uid-" + string(rune('0'+i)),
			HasGPU: true,
		}, now)
		if !res.Accepted {
			t.Fatalf("admit %d rejected: %s", i, res.Reason)
		}
		_, res = Advance(rec, Event{
			Kind:   EventReport,
			Index:  i,
			PodUID: "uid-" + string(rune('0'+i)),
			PodIP:  "10.0.0." + string(rune('1'+i)),
			HasGPU: true,
			Gen:    1,
			State:  MemberReady,
		}, now)
		if !res.Accepted {
			t.Fatalf("ready %d rejected: %s", i, res.Reason)
		}
	}
	if rec.Phase != PhaseRunning {
		t.Fatalf("got phase %s, want Running", rec.Phase)
	}
	return rec
}

func TestChooseCutMode(t *testing.T) {
	cases := []struct {
		mode         string
		survivorHold bool
		size         int
		disrupted    int
		forceFull    bool
		want         string
	}{
		{ModeAuto, true, 2, 1, false, ModeSurvivorHold},
		{ModeAuto, true, 2, 2, false, ModeFullGang},
		{ModeAuto, true, 4, 1, false, ModeSurvivorHold},
		{ModeAuto, true, 4, 2, false, ModeFullGang},
		{ModeAuto, true, 8, 1, false, ModeSurvivorHold},
		{ModeAuto, true, 8, 3, false, ModeSurvivorHold},
		{ModeAuto, true, 8, 4, false, ModeFullGang},
		{ModeSurvivorHold, true, 4, 3, false, ModeSurvivorHold},
		{ModeSurvivorHold, false, 4, 1, false, ModeFullGang},
		{ModeFullGang, true, 4, 1, false, ModeFullGang},
		{ModeAuto, true, 4, 1, true, ModeFullGang},
	}
	for _, tc := range cases {
		got := ChooseCutMode(tc.mode, tc.survivorHold, tc.size, tc.disrupted, tc.forceFull)
		if got != tc.want {
			t.Errorf("ChooseCutMode(%s, %v, %d, %d, %v) = %s, want %s",
				tc.mode, tc.survivorHold, tc.size, tc.disrupted, tc.forceFull, got, tc.want)
		}
	}
}

func TestMachineM1LifecycleAndSingleGenInvariant(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := formRunningGang(t, 2, ModeAuto, now)

	// Cut request from member 0 starts gen 2 in Quiescing (M1).
	changed, res := Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	if !changed || !res.Accepted || rec.Phase != PhaseQuiescing || rec.Gen != 2 || rec.CutMode != ModeSurvivorHold {
		t.Fatalf("unexpected cut start: changed=%v phase=%s gen=%d mode=%s", changed, rec.Phase, rec.Gen, rec.CutMode)
	}

	// Stale generation report rejected.
	_, stale := Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 1, State: MemberHeld}, now)
	if !stale.StaleGen {
		t.Fatalf("expected stale gen on gen=1 report")
	}

	// Both report held -> target = max(10, 12) = 12.
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 8, Min: 10, Max: 10, Flags: GateFlagNCCLSeen}}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 8, Min: 12, Max: 12, Flags: GateFlagNCCLSeen}}, now)
	if !rec.TargetSet || rec.Target != 12 {
		t.Fatalf("expected target 12, got set=%v target=%d", rec.TargetSet, rec.Target)
	}
	d0, err := DirectiveFor(rec, 0)
	if err != nil || d0.Gate != GateTarget || d0.Target != 12 {
		t.Fatalf("unexpected directive in target step: %+v err=%v", d0, err)
	}

	// Both align -> Cutting; victim 0 has capture=true, survivor 1 has capture=false.
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: Counters{Ranks: 8, Synced: 8}}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned, Counters: Counters{Ranks: 8, Synced: 8}}, now)
	if rec.Phase != PhaseCutting {
		t.Fatalf("got phase %s, want Cutting", rec.Phase)
	}
	d0, _ = DirectiveFor(rec, 0)
	d1, _ := DirectiveFor(rec, 1)
	if !d0.Capture || d1.Capture {
		t.Fatalf("expected victim capture=true survivor capture=false, got %v / %v", d0.Capture, d1.Capture)
	}
	if !AllowsRestoreOf(rec, 0, "snap-in-prog", true) || AllowsRestoreOf(rec, 1, "snap-other", true) {
		t.Fatalf("pending restore invariant mismatch during Cutting")
	}

	// Victim commits -> HoldM1.
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "snap-g2-0"}, now)
	if rec.Phase != PhaseHoldM1 {
		t.Fatalf("got phase %s, want HoldM1", rec.Phase)
	}
	if !AllowsRestoreOf(rec, 0, "snap-g2-0", false) || AllowsRestoreOf(rec, 0, "snap-old", false) || AllowsRestoreOf(rec, 1, "snap-g2-0", false) {
		t.Fatalf("single-gen invariant failed in HoldM1")
	}

	// Victim restores with new IP -> Resuming (map phase).
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "uid-0-new", PodIP: "10.0.0.9", State: MemberRestored}, now)
	if rec.Phase != PhaseResuming || rec.ResumeMapRev == 0 || rec.ResumeOpenRev != 0 {
		t.Fatalf("expected Resuming map phase, got phase=%s mapRev=%d openRev=%d", rec.Phase, rec.ResumeMapRev, rec.ResumeOpenRev)
	}
	if len(rec.StaleIPs) != 1 || rec.StaleIPs[0] != "10.0.0.1" {
		t.Fatalf("expected stale IP 10.0.0.1, got %v", rec.StaleIPs)
	}

	// Both ack map -> open step.
	mapRev := rec.ResumeMapRev
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, Rev: mapRev, State: MemberMapped}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, Rev: mapRev, State: MemberMapped}, now)
	if rec.ResumeOpenRev == 0 {
		t.Fatalf("expected ResumeOpenRev to be set after both mapped")
	}

	// Both ack open -> Running, stale cleared, prior snapshots blocked from single-member restore.
	openRev := rec.ResumeOpenRev
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, Rev: openRev, State: MemberOpen}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, Rev: openRev, State: MemberOpen}, now)
	if rec.Phase != PhaseRunning || len(rec.StaleIPs) != 0 {
		t.Fatalf("expected clean Running after resume, got phase=%s stale=%v", rec.Phase, rec.StaleIPs)
	}
	if AllowsRestoreOf(rec, 0, "snap-g2-0", false) {
		t.Fatalf("restore must be vetoed once gang returned to Running")
	}
}

func TestMachineRollbacksEscalationAbortAndRateLimit(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := formRunningGang(t, 2, ModeAuto, now)

	// Align deadline rolls back to Running preserving gen.
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	genBefore := rec.Gen
	_, res := Advance(rec, Event{Kind: EventTick}, now.Add(DefaultAlignTimeout+time.Second))
	if !res.RolledBack || rec.Phase != PhaseRunning || rec.Gen != genBefore {
		t.Fatalf("expected rollback preserving gen %d, got phase=%s gen=%d", genBefore, rec.Phase, rec.Gen)
	}

	// Counter spread > 8 (and <= 256) is allowed without warning; spread > 256 emits SpreadWarning;
	// spread > MaxCounterSpread (1<<20) rolls back to Running.
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: rec.Gen, Reason: "spot"}, now.Add(20*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 1, Max: 1, Flags: GateFlagNCCLSeen}}, now.Add(20*time.Second))
	_, res = Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 300, Max: 300, Flags: GateFlagNCCLSeen}}, now.Add(20*time.Second))
	if res.RolledBack || !rec.TargetSet || rec.Target != 300 || res.SpreadWarning == "" {
		t.Fatalf("expected spread 299 accepted with warning, got res=%+v target=%d", res, rec.Target)
	}
	Advance(rec, Event{Kind: EventTick}, now.Add(20*time.Second+DefaultAlignTimeout+time.Second))
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: rec.Gen, Reason: "spot"}, now.Add(25*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 1, Max: 1, Flags: GateFlagNCCLSeen}}, now.Add(25*time.Second))
	_, res = Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: MaxCounterSpread + 2, Max: MaxCounterSpread + 2, Flags: GateFlagNCCLSeen}}, now.Add(25*time.Second))
	if !res.RolledBack || rec.Phase != PhaseRunning {
		t.Fatalf("expected rollback on spread > MaxCounterSpread, got phase=%s", rec.Phase)
	}

	// Sync timeout rolls back to Running.
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: rec.Gen, Reason: "spot"}, now.Add(30*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 5, Max: 5, Flags: GateFlagNCCLSeen}}, now.Add(30*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 5, Max: 5, Flags: GateFlagNCCLSeen}}, now.Add(30*time.Second))
	_, res = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberAligned, Counters: Counters{Ranks: 1, Flags: GateFlagSyncTimeout}}, now.Add(31*time.Second))
	if !res.RolledBack || rec.Phase != PhaseRunning {
		t.Fatalf("expected rollback on sync timeout, got phase=%s", rec.Phase)
	}

	// Failed victim capture in Cutting transitions to Aborting (never Escalating).
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: rec.Gen, Reason: "spot"}, now.Add(40*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 5, Max: 5, Flags: GateFlagNCCLSeen}}, now.Add(40*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 1, Min: 5, Max: 5, Flags: GateFlagNCCLSeen}}, now.Add(40*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now.Add(41*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now.Add(41*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberFailed, Detail: "dump err"}, now.Add(42*time.Second))
	if rec.Phase != PhaseAborting {
		t.Fatalf("expected Aborting after failed victim capture, got %s", rec.Phase)
	}
	abortedGen := rec.Gen
	Advance(rec, Event{Kind: EventTick}, now.Add(50*time.Second))
	if rec.Phase != PhaseForming || rec.Gen != abortedGen+1 {
		t.Fatalf("expected Forming with gen+1 after abort grace, got phase=%s gen=%d", rec.Phase, rec.Gen)
	}

	// Hold timeout escalates to Escalating -> Suspended with EscalationSuspended and ManifestDirty (CrossCluster only).
	rec2 := formRunningGang(t, 2, ModeAuto, now)
	rec2.CrossCluster = true
	Advance(rec2, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	Advance(rec2, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, Counters: Counters{Ranks: 1, Min: 3, Max: 3, Flags: GateFlagNCCLSeen}}, now)
	Advance(rec2, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, Counters: Counters{Ranks: 1, Min: 3, Max: 3, Flags: GateFlagNCCLSeen}}, now)
	Advance(rec2, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now)
	Advance(rec2, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now)
	Advance(rec2, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0"}, now)
	Advance(rec2, Event{Kind: EventTick}, now.Add(DefaultHoldTimeout+time.Second))
	if rec2.Phase != PhaseEscalating || !rec2.ManifestDirty {
		t.Fatalf("expected Escalating with ManifestDirty, got phase=%s dirty=%v", rec2.Phase, rec2.ManifestDirty)
	}
	Advance(rec2, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "s1"}, now.Add(DefaultHoldTimeout+5*time.Second))
	if rec2.Phase != PhaseSuspended || !rec2.EscalationSuspended || len(rec2.PreemptedIndexes) != 1 || rec2.PreemptedIndexes[0] != 0 {
		t.Fatalf("unexpected escalated Suspended state: %+v", rec2)
	}

	// Rate limit: 6 cut starts/hour succeeds, 7th enters Degraded.
	rec3 := formRunningGang(t, 2, ModeAuto, now)
	for i := 0; i < MaxCutsPerHour; i++ {
		ts := now.Add(time.Duration(i*30) * time.Second)
		_, r := Advance(rec3, Event{Kind: EventCutRequest, Index: 0, Gen: rec3.Gen, Reason: "spot"}, ts)
		if !r.Accepted || r.Degraded {
			t.Fatalf("cut %d unexpectedly failed/degraded: %+v", i+1, r)
		}
		Advance(rec3, Event{Kind: EventTick}, ts.Add(DefaultAlignTimeout+time.Second))
	}
	genBefore7 := rec3.Gen
	revBefore7 := rec3.Rev
	changed7, r7 := Advance(rec3, Event{Kind: EventCutRequest, Index: 0, Gen: rec3.Gen, Reason: "spot"}, now.Add(5*time.Minute))
	if !changed7 || r7.Accepted || !r7.Degraded || !rec3.IsDegraded(now.Add(10*time.Minute)) {
		t.Fatalf("expected 7th cut in 1h to trigger Degraded without accepting, got changed=%v res=%+v", changed7, r7)
	}
	if r7.Reason != "cut rate limit exceeded (degraded)" || rec3.LastReason != "cut rate limit exceeded (degraded)" {
		t.Fatalf("expected 7th cut reason %q, got res=%q last=%q", "cut rate limit exceeded (degraded)", r7.Reason, rec3.LastReason)
	}
	if rec3.Phase != PhaseRunning || rec3.Gen != genBefore7 || rec3.Rev != revBefore7+1 {
		t.Fatalf("expected 7th cut to remain Running at gen %d rev %d, got phase=%s gen=%d rev=%d", genBefore7, revBefore7+1, rec3.Phase, rec3.Gen, rec3.Rev)
	}
	revAfter7 := rec3.Rev
	changed8, r8 := Advance(rec3, Event{Kind: EventCutRequest, Index: 0, Gen: rec3.Gen, Reason: "spot"}, now.Add(5*time.Minute+time.Second))
	if changed8 || r8.Accepted || !r8.Degraded || r8.Reason != "gang is rate-limited (degraded)" {
		t.Fatalf("expected 8th cut to reject immediately as degraded, got changed=%v res=%+v", changed8, r8)
	}
	if rec3.Phase != PhaseRunning || rec3.Gen != genBefore7 || rec3.Rev != revAfter7 {
		t.Fatalf("expected 8th cut to leave record unchanged, got phase=%s gen=%d rev=%d", rec3.Phase, rec3.Gen, rec3.Rev)
	}
}

func TestVIPAndHostAliasesAndIndexedJobResolver(t *testing.T) {
	cidr, err := ParseVIPCIDR("")
	if err != nil || cidr.String() != DefaultVIPCIDR {
		t.Fatalf("unexpected default VIP CIDR: %v err=%v", cidr, err)
	}
	if err := ValidateCIDRNoOverlap(cidr, []netip.Prefix{netip.MustParsePrefix("10.116.0.0/14")}); err != nil {
		t.Fatalf("unexpected overlap error: %v", err)
	}
	if err := ValidateCIDRNoOverlap(cidr, []netip.Prefix{netip.MustParsePrefix("198.18.0.0/16")}); err == nil {
		t.Fatalf("expected overlap error")
	}

	jobNoSub := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "demo",
			Namespace:   "ml",
			UID:         "job-uid-1",
			Annotations: map[string]string{AnnMultiNode: "true"},
		},
		Spec: batchv1.JobSpec{
			Completions:    ptr.To(int32(2)),
			Parallelism:    ptr.To(int32(2)),
			CompletionMode: ptr.To(batchv1.IndexedCompletion),
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo-1-abc",
			Namespace: "ml",
			Labels:    map[string]string{batchv1.JobCompletionIndexAnnotation: "1"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "demo", UID: "job-uid-1", Controller: ptr.To(true)},
			},
		},
	}
	spec, dec, err := (IndexedJobResolver{}).Resolve(context.Background(), fakeReader{jobs: map[string]*batchv1.Job{"ml/demo": jobNoSub}}, pod)
	if err != nil || dec != nil || spec == nil {
		t.Fatalf("unexpected resolve result: spec=%v dec=%v err=%v", spec, dec, err)
	}
	if len(spec.Warnings) == 0 {
		t.Fatalf("expected warning when IndexedJob subdomain is empty")
	}
	aliases, err := BuildHostAliases(spec.Size, cidr, spec.Hostnames)
	if err != nil || len(aliases) != 2 || aliases[0].IP != "198.18.0.1" || aliases[1].IP != "198.18.0.2" {
		t.Fatalf("unexpected aliases: %+v err=%v", aliases, err)
	}
	merged := MergeHostAliases([]corev1.HostAlias{{IP: "10.0.0.5", Hostnames: []string{"custom"}}}, aliases)
	if len(merged) != 3 {
		t.Fatalf("expected 3 merged hostAliases, got %+v", merged)
	}
}

func TestMachineDeadlinesResumingCutEmptyUIDAndTruncation(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &Spec{ID: "g-1", WKey: "ns/train", Namespace: "ns", RootKind: "Job", RootName: "train", Size: 2, SurvivorHold: true}

	// Forming deadline warns exactly once.
	rec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, 120*time.Second, "fp", false, now)
	if _, res := Advance(rec, Event{Kind: EventTick}, now.Add(DefaultFormingTimeout)); !res.FormingTimedOut {
		t.Fatalf("expected FormingTimedOut at deadline, got %+v", res)
	}
	if changed, res := Advance(rec, Event{Kind: EventTick}, now.Add(DefaultFormingTimeout+time.Minute)); changed || res.FormingTimedOut {
		t.Fatalf("expected FormingTimedOut emitted only once, got changed=%v res=%+v", changed, res)
	}

	// DirectiveFor carries WKey and HoldTimeoutSec.
	d0, err := DirectiveFor(rec, 0)
	if err != nil || d0.WKey != "ns/train" || d0.HoldTimeoutSec != 120 {
		t.Fatalf("unexpected directive metadata: %+v err=%v", d0, err)
	}

	// Move to Cutting and verify CutDeadlineUnix transitions to Aborting.
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 1, PodUID: "u0", PodName: "p0", PodIP: "10.0.0.1", State: MemberReady}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 1, PodUID: "u1", PodName: "p1", PodIP: "10.0.0.2", State: MemberReady}, now)
	longReason := strings.Repeat("x", MaxDetailBytes+100)
	Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: longReason}, now)
	if len(rec.LastReason) != MaxDetailBytes {
		t.Fatalf("expected LastReason truncated to %d, got %d", MaxDetailBytes, len(rec.LastReason))
	}
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld}, now)
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned}, now)
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned}, now)
	if rec.Phase != PhaseCutting || rec.CutDeadlineUnix == 0 {
		t.Fatalf("expected Cutting with deadline, got phase=%s deadline=%d", rec.Phase, rec.CutDeadlineUnix)
	}
	dCut, _ := DirectiveFor(rec, 0)
	if dCut.DeadlineUnix != rec.CutDeadlineUnix {
		t.Fatalf("directive DeadlineUnix=%d != CutDeadlineUnix=%d", dCut.DeadlineUnix, rec.CutDeadlineUnix)
	}
	cutAbort := rec.Clone()
	Advance(cutAbort, Event{Kind: EventTick}, now.Add(DefaultCutTimeout))
	if cutAbort.Phase != PhaseAborting {
		t.Fatalf("expected Cutting deadline -> Aborting, got %s", cutAbort.Phase)
	}

	// Escalating deadline -> Aborting.
	esc := rec.Clone()
	Advance(esc, Event{Kind: EventCutRequest, Index: 1, Gen: 2, Reason: "second"}, now)
	if esc.Phase != PhaseEscalating || esc.CutDeadlineUnix == 0 {
		t.Fatalf("expected Escalating with deadline, got phase=%s deadline=%d", esc.Phase, esc.CutDeadlineUnix)
	}
	Advance(esc, Event{Kind: EventTick}, now.Add(DefaultCutTimeout))
	if esc.Phase != PhaseAborting {
		t.Fatalf("expected Escalating deadline -> Aborting, got %s", esc.Phase)
	}

	// Cut request during Resuming before ResumeOpenRev preserves M1 state (escalates live survivor to Plugged).
	resRec := rec.Clone()
	Advance(resRec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "snap-0"}, now)
	Advance(resRec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0-new", PodIP: "10.0.0.9", State: MemberRestored}, now)
	Advance(resRec, Event{Kind: EventReport, Index: 1, Gen: 2, Rev: resRec.ResumeMapRev, State: MemberMapped}, now)
	Advance(resRec, Event{Kind: EventCutRequest, Index: 0, Gen: 2, Reason: "preempt-resume"}, now)
	if resRec.Phase != PhaseEscalating || resRec.Members[1].State != MemberPlugged || resRec.Members[0].SnapshotID != "snap-0" {
		t.Fatalf("expected Escalating preserving snap-0 and resetting survivor to plugged, got phase=%s m0=%+v m1=%+v", resRec.Phase, resRec.Members[0], resRec.Members[1])
	}

	// Cut request during Resuming when all members already have gen snapshot moves straight to Suspended.
	fullRes := resRec.Clone()
	Advance(fullRes, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "snap-1"}, now)
	Advance(fullRes, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0-b", PodIP: "10.0.0.10", State: MemberRestored}, now)
	Advance(fullRes, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "u1-b", PodIP: "10.0.0.11", State: MemberRestored}, now)
	Advance(fullRes, Event{Kind: EventCutRequest, Index: 1, Gen: 2, Reason: "preempt-full-resume"}, now)
	if fullRes.Phase != PhaseSuspended || fullRes.Members[1].State != MemberCommitted {
		t.Fatalf("expected Suspended on full-gang Resuming preemption before open, got phase=%s m1=%s", fullRes.Phase, fullRes.Members[1].State)
	}

	// Cut request during Resuming after ResumeOpenRev aborts.
	openRes := rec.Clone()
	Advance(openRes, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "snap-0"}, now)
	Advance(openRes, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0-new", PodIP: "10.0.0.9", State: MemberRestored}, now)
	Advance(openRes, Event{Kind: EventReport, Index: 0, Gen: 2, Rev: openRes.ResumeMapRev, State: MemberMapped}, now)
	Advance(openRes, Event{Kind: EventReport, Index: 1, Gen: 2, Rev: openRes.ResumeMapRev, State: MemberMapped}, now)
	Advance(openRes, Event{Kind: EventCutRequest, Index: 0, Gen: 2, Reason: "too-late"}, now)
	if openRes.Phase != PhaseAborting {
		t.Fatalf("expected Aborting on Resuming preemption after open, got %s", openRes.Phase)
	}

	// MidstreamBlocked in PhaseRunning -> Aborting.
	runRec := formRunningGang(t, 2, ModeAuto, now)
	Advance(runRec, Event{Kind: EventReport, Index: 0, Gen: runRec.Gen, State: MemberFailed, MidstreamBlocked: true, Detail: strings.Repeat("d", MaxDetailBytes+50)}, now)
	if runRec.Phase != PhaseAborting || len(runRec.Members[0].Detail) != MaxDetailBytes {
		t.Fatalf("expected Aborting and truncated detail, got phase=%s len=%d", runRec.Phase, len(runRec.Members[0].Detail))
	}

	// Empty-UID replacement via ReplaceDeadSlot resets Running -> Forming without fabricating a UID.
	repRun := formRunningGang(t, 2, ModeAuto, now)
	Advance(repRun, Event{Kind: EventAdmit, Index: 0, PodUID: "", PodName: "p0-new", ReplaceDeadSlot: true}, now)
	if repRun.Phase != PhaseForming || repRun.Gen != 2 || repRun.Members[0].PodUID != "" || repRun.Members[0].PodName != "p0-new" {
		t.Fatalf("unexpected empty-UID replacement state: phase=%s gen=%d m0=%+v", repRun.Phase, repRun.Gen, repRun.Members[0])
	}

	// MemberReady ReplaceDeadSlot backstop resets Running -> Forming and binds caller.
	readyRun := formRunningGang(t, 2, ModeAuto, now)
	Advance(readyRun, Event{Kind: EventReport, Index: 0, Gen: readyRun.Gen, PodUID: "u0-rep", PodName: "p0-rep", PodIP: "10.0.0.22", State: MemberReady, ReplaceDeadSlot: true}, now)
	if readyRun.Phase != PhaseForming || readyRun.Gen != 2 || readyRun.Members[0].PodUID != "u0-rep" || readyRun.Members[0].State != MemberReady {
		t.Fatalf("unexpected MemberReady replacement state: phase=%s gen=%d m0=%+v", readyRun.Phase, readyRun.Gen, readyRun.Members[0])
	}

	// TruncateText preserves UTF-8 boundaries.
	utf8Str := strings.Repeat("ą", 300) // 600 bytes (2 bytes per rune)
	if got := TruncateText(utf8Str, 5); len(got) != 4 || got != "ąą" {
		t.Fatalf("TruncateText split UTF-8 rune: %q (%d bytes)", got, len(got))
	}

	// MemberRestored arriving in PhaseCutting before MemberCommitted backfills snapshot metadata and completes cutting.
	cutRec := formRunningGang(t, 2, ModeAuto, now)
	Advance(cutRec, Event{Kind: EventCutRequest, Index: 0, Gen: cutRec.Gen, PodUID: "uid-0", Reason: "spot", CutTimeout: 660 * time.Second}, now)
	Advance(cutRec, Event{Kind: EventReport, Index: 0, Gen: cutRec.Gen, PodUID: "uid-0", HasGPU: true, State: MemberHeld, Counters: Counters{Ranks: 1, Min: 3, Max: 3, Flags: GateFlagNCCLSeen}}, now)
	Advance(cutRec, Event{Kind: EventReport, Index: 1, Gen: cutRec.Gen, PodUID: "uid-1", HasGPU: true, State: MemberHeld, Counters: Counters{Ranks: 1, Min: 3, Max: 3, Flags: GateFlagNCCLSeen}}, now)
	Advance(cutRec, Event{Kind: EventReport, Index: 0, Gen: cutRec.Gen, PodUID: "uid-0", State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now)
	Advance(cutRec, Event{Kind: EventReport, Index: 1, Gen: cutRec.Gen, PodUID: "uid-1", State: MemberAligned, Counters: Counters{Ranks: 1, Synced: 1}}, now)
	if cutRec.Phase != PhaseCutting {
		t.Fatalf("expected PhaseCutting, got %s", cutRec.Phase)
	}
	if want := now.Add(660 * time.Second).Unix(); cutRec.CutDeadlineUnix != want {
		t.Fatalf("expected preserved 660s CutDeadlineUnix %d, got %d", want, cutRec.CutDeadlineUnix)
	}
	Advance(cutRec, Event{Kind: EventReport, Index: 0, Gen: cutRec.Gen, PodUID: "uid-0-new", PodName: "p0-new", PodIP: "10.0.0.99", State: MemberRestored, SnapshotID: "snap-g2", SnapshotBucket: "bkt-a"}, now)
	if cutRec.Phase != PhaseResuming {
		t.Fatalf("expected PhaseResuming when sole victim reports MemberRestored in Cutting, got %s", cutRec.Phase)
	}
	if cutRec.Members[0].SnapshotID != "snap-g2" || cutRec.Members[0].SnapshotBucket != "bkt-a" || cutRec.Members[0].SnapshotGen != cutRec.Gen {
		t.Fatalf("expected snapshot metadata backfilled on MemberRestored, got %+v", cutRec.Members[0])
	}

	// Full-gang cut where last victim reports MemberRestored before MemberCommitted transitions to Suspended.
	fgRec := formRunningGang(t, 2, ModeFullGang, now)
	fgRec.CrossCluster = true
	Advance(fgRec, Event{Kind: EventCutRequest, Index: 0, Gen: fgRec.Gen, PodUID: "uid-0", Reason: "spot"}, now)
	fgRec.Phase = PhaseCutting
	fgRec.Members[0].Victim = true
	fgRec.Members[1].Victim = true
	fgRec.Members[0].State = MemberPlugged
	fgRec.Members[1].State = MemberCommitted
	fgRec.Members[1].SnapshotID = "snap-1"
	fgRec.Members[1].SnapshotGen = fgRec.Gen
	Advance(fgRec, Event{Kind: EventReport, Index: 0, Gen: fgRec.Gen, PodUID: "uid-0-new", PodIP: "10.0.0.88", State: MemberRestored, SnapshotID: "snap-0", SnapshotBucket: "bkt-a"}, now)
	if fgRec.Phase != PhaseSuspended || !fgRec.ManifestDirty {
		t.Fatalf("expected PhaseSuspended with ManifestDirty=true, got phase=%s dirty=%v", fgRec.Phase, fgRec.ManifestDirty)
	}

	// Full-gang cut where all members are already MemberRestored in PhaseCutting enters PhaseResuming directly.
	fgRes := formRunningGang(t, 2, ModeFullGang, now)
	fgRes.CrossCluster = true
	Advance(fgRes, Event{Kind: EventCutRequest, Index: 0, Gen: fgRes.Gen, PodUID: "uid-0", Reason: "spot"}, now)
	fgRes.Phase = PhaseCutting
	fgRes.Members[0].Victim = true
	fgRes.Members[1].Victim = true
	fgRes.Members[0].State = MemberPlugged
	fgRes.Members[1].State = MemberRestored
	fgRes.Members[1].SnapshotID = "snap-1"
	fgRes.Members[1].SnapshotGen = fgRes.Gen
	Advance(fgRes, Event{Kind: EventReport, Index: 0, Gen: fgRes.Gen, PodUID: "uid-0-new", PodIP: "10.0.0.89", State: MemberRestored, SnapshotID: "snap-0", SnapshotBucket: "bkt-a"}, now)
	if fgRes.Phase != PhaseResuming || !fgRes.ManifestWritten || fgRes.ManifestGen != fgRes.Gen || !fgRes.ManifestDirty {
		t.Fatalf("expected PhaseResuming with manifest flags set, got phase=%s written=%v gen=%d dirty=%v", fgRes.Phase, fgRes.ManifestWritten, fgRes.ManifestGen, fgRes.ManifestDirty)
	}

	// rollbackToRunning clears CutTimeoutSec so a prior cut timeout does not leak.
	rbRec := formRunningGang(t, 2, ModeAuto, now)
	rbRec.CutTimeoutSec = 660
	rollbackToRunning(rbRec, "test rollback")
	if rbRec.CutTimeoutSec != 0 {
		t.Fatalf("expected CutTimeoutSec cleared on rollbackToRunning, got %d", rbRec.CutTimeoutSec)
	}

	// Single-cluster (CrossCluster=false) gangs never mark bucket manifests dirty or written.
	hc := Counters{Ranks: 1, Min: 3, Max: 3, Flags: GateFlagNCCLSeen}
	localFG := formRunningGang(t, 2, ModeFullGang, now)
	Advance(localFG, Event{Kind: EventCutRequest, Index: 0, Gen: localFG.Gen, Reason: "spot"}, now)
	Advance(localFG, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, Counters: hc}, now)
	Advance(localFG, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, Counters: hc}, now)
	Advance(localFG, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: hc}, now)
	_, alignRes := Advance(localFG, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned, Counters: hc}, now)
	if localFG.Phase != PhaseCutting || localFG.ManifestDirty || localFG.ManifestWritten || alignRes.NeedsManifest {
		t.Fatalf("single-cluster full-gang cut must not mark manifest dirty: phase=%s dirty=%v written=%v needs=%v", localFG.Phase, localFG.ManifestDirty, localFG.ManifestWritten, alignRes.NeedsManifest)
	}
	Advance(localFG, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "ls0"}, now)
	_, commRes := Advance(localFG, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "ls1"}, now)
	if localFG.Phase != PhaseSuspended || localFG.ManifestDirty || localFG.ManifestWritten || commRes.NeedsManifest {
		t.Fatalf("single-cluster Suspended gang must not mark manifest dirty: phase=%s dirty=%v written=%v", localFG.Phase, localFG.ManifestDirty, localFG.ManifestWritten)
	}
	localEsc := formRunningGang(t, 2, ModeAuto, now)
	Advance(localEsc, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	Advance(localEsc, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, Counters: hc}, now)
	Advance(localEsc, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, Counters: hc}, now)
	Advance(localEsc, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: hc}, now)
	Advance(localEsc, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned, Counters: hc}, now)
	Advance(localEsc, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "es0"}, now)
	Advance(localEsc, Event{Kind: EventTick}, now.Add(DefaultHoldTimeout+time.Second))
	if localEsc.Phase != PhaseEscalating || localEsc.ManifestDirty || localEsc.ManifestWritten {
		t.Fatalf("single-cluster escalation must not mark manifest dirty: phase=%s dirty=%v written=%v", localEsc.Phase, localEsc.ManifestDirty, localEsc.ManifestWritten)
	}
}

func TestGangSuspendedMemberFailedSnapshotStillValid(t *testing.T) {
	now := time.Unix(1700000000, 0)
	mkSuspended := func() *Record {
		rec := formRunningGang(t, 2, ModeFullGang, now)
		hc := Counters{Ranks: 1, Synced: 1, Min: 10, Max: 10, Flags: GateFlagNCCLSeen}
		Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "kueue"}, now)
		Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, Counters: hc}, now)
		Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, Counters: hc}, now)
		Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: hc}, now)
		Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberAligned, Counters: hc}, now)
		Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0", SnapshotBucket: "bkt"}, now)
		Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "s1", SnapshotBucket: "bkt"}, now)
		if rec.Phase != PhaseSuspended {
			t.Fatalf("expected PhaseSuspended, got %s", rec.Phase)
		}
		return rec
	}

	// Retryable failure (SnapshotStillValid=true) keeps PhaseSuspended, clears PodUID, and preserves snapshot binding.
	rec := mkSuspended()
	origIP := rec.Members[1].PodIP
	changed, res := Advance(rec, Event{
		Kind:               EventReport,
		Index:              1,
		Gen:                2,
		State:              MemberFailed,
		Detail:             "cpu-features mismatch",
		SnapshotStillValid: true,
	}, now.Add(time.Second))
	if !changed || !res.Accepted || res.NeedsFanOut {
		t.Fatalf("unexpected transition result: changed=%v res=%+v", changed, res)
	}
	if rec.Phase != PhaseSuspended {
		t.Fatalf("expected PhaseSuspended, got %s", rec.Phase)
	}
	m1 := rec.Members[1]
	if m1.PodUID != "" || m1.State != MemberCommitted || m1.SnapshotID != "s1" || m1.SnapshotGen != 2 || m1.SnapshotBucket != "bkt" || m1.PodIP != origIP {
		t.Fatalf("unexpected member 1 state after retryable failure: %+v", m1)
	}
	// A replacement Pod can subsequently report restored and advance the gang cleanly.
	_, r0 := Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "new-0", PodName: "p0-new", NodeName: "n0", PodIP: "10.0.1.1", State: MemberRestored}, now.Add(2*time.Second))
	_, r1 := Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "new-1", PodName: "p1-new", NodeName: "n1", PodIP: "10.0.1.2", State: MemberRestored}, now.Add(2*time.Second))
	if !r0.Accepted || !r1.Accepted || rec.Phase != PhaseResuming {
		t.Fatalf("expected PhaseResuming after replacement restore, got phase=%s r0=%+v r1=%+v", rec.Phase, r0, r1)
	}

	// Non-retryable failure (SnapshotStillValid=false) still aborts PhaseSuspended.
	recAbort := mkSuspended()
	changed, res = Advance(recAbort, Event{
		Kind:               EventReport,
		Index:              1,
		Gen:                2,
		State:              MemberFailed,
		Detail:             "corrupt snapshot",
		SnapshotStillValid: false,
	}, now.Add(time.Second))
	if !changed || !res.Accepted || !res.NeedsFanOut || recAbort.Phase != PhaseAborting || recAbort.Members[1].State != MemberFailed {
		t.Fatalf("expected PhaseAborting on SnapshotStillValid=false, got changed=%v res=%+v phase=%s state=%s", changed, res, recAbort.Phase, recAbort.Members[1].State)
	}

	// Stale PodUID cannot unbind a newer Pod on SnapshotStillValid=true in PhaseSuspended.
	recGuard := mkSuspended()
	if recGuard.SuspendedDeadlineUnix != now.Add(DefaultSuspendedRetention).Unix() {
		t.Fatalf("expected SuspendedDeadlineUnix=%d, got %d", now.Add(DefaultSuspendedRetention).Unix(), recGuard.SuspendedDeadlineUnix)
	}
	recGuard.Members[1].PodUID = "newer-uid"
	changed, res = Advance(recGuard, Event{
		Kind:               EventReport,
		Index:              1,
		Gen:                2,
		PodUID:             "stale-uid",
		State:              MemberFailed,
		SnapshotStillValid: true,
	}, now.Add(time.Second))
	if changed || !res.Accepted || recGuard.Members[1].PodUID != "newer-uid" {
		t.Fatalf("expected mismatched PodUID ignored, got changed=%v res=%+v uid=%q", changed, res, recGuard.Members[1].PodUID)
	}
	if want := now.Add(DefaultSuspendedRetention).Unix(); rec.SuspendedDeadlineUnix != want {
		t.Fatalf("expected SuspendedDeadlineUnix=%d preserved in PhaseResuming, got %d", want, rec.SuspendedDeadlineUnix)
	}
	mapRev := rec.ResumeMapRev
	for i := 0; i < 2; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, Rev: mapRev, State: MemberMapped}, now.Add(3*time.Second))
	}
	openRev := rec.ResumeOpenRev
	for i := 0; i < 2; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, Rev: openRev, State: MemberOpen}, now.Add(4*time.Second))
	}
	if rec.Phase != PhaseRunning || rec.SuspendedDeadlineUnix != 0 {
		t.Fatalf("expected SuspendedDeadlineUnix cleared upon entering PhaseRunning, got phase=%s dl=%d", rec.Phase, rec.SuspendedDeadlineUnix)
	}
}

func TestFullGangPhaseCuttingSetsEscalationSuspendedAndRetention(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	spec := makeTestSpec(2)
	spec.SurvivorHold = false
	rec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "fp", true, now)
	rec.Phase = PhaseCutting
	rec.Gen = 2
	rec.CutMode = ModeFullGang
	rec.Members[0].Victim = true
	rec.Members[0].PodUID = "u0"
	rec.Members[0].State = MemberPlugged
	rec.Members[1].Victim = true
	rec.Members[1].PodUID = "u1"
	rec.Members[1].State = MemberPlugged

	retention := 72 * time.Hour
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", State: MemberCommitted, SnapshotID: "s0", SuspendedRetention: retention}, now)
	changed, res := Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "u1", State: MemberCommitted, SnapshotID: "s1", SuspendedRetention: retention}, now)
	if !changed || !res.Accepted || rec.Phase != PhaseSuspended {
		t.Fatalf("expected PhaseSuspended, got changed=%v res=%+v phase=%s", changed, res, rec.Phase)
	}
	if !rec.EscalationSuspended {
		t.Fatal("expected EscalationSuspended=true for standalone ModeFullGang cut entering PhaseSuspended")
	}
	if want := now.Add(retention).Unix(); rec.SuspendedDeadlineUnix != want {
		t.Fatalf("expected SuspendedDeadlineUnix=%d, got %d", want, rec.SuspendedDeadlineUnix)
	}
}

func TestReclaimDeadSuspendedRestored(t *testing.T) {
	now := time.Unix(1800000100, 0).UTC()
	newSeed := func() *Record {
		rec := NewRecord(makeTestSpec(2), DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "fp", false, now)
		rec.Phase = PhaseSuspended
		rec.Gen = 4
		rec.Rev = 10
		rec.Members[1].State = MemberRestored
		rec.Members[1].PodUID = "uid-dead"
		rec.Members[1].PodName = "rc-worker-h1g4"
		rec.Members[1].PodIP = "10.0.0.9"
		rec.Members[1].NodeName = "node-b"
		rec.Members[1].SnapshotGen = 4
		rec.Members[1].SnapshotID = "snap-1"
		rec.Members[1].ReservedPodName = "rc-worker-h1g4"
		rec.Members[1].ReservedGen = 4
		rec.Members[1].ReservedAtUnix = now.Unix()
		return rec
	}

	if ReclaimDeadSuspendedRestored(nil, 1, "uid-dead", "nil") {
		t.Fatal("expected nil record rejected")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Record)
		idx    int
		uid    string
	}{
		{"wrong_phase", func(r *Record) { r.Phase = PhaseResuming }, 1, "uid-dead"},
		{"out_of_range", func(*Record) {}, 2, "uid-dead"},
		{"nil_member", func(r *Record) { delete(r.Members, 1) }, 1, "uid-dead"},
		{"uid_mismatch", func(*Record) {}, 1, "uid-other"},
		{"empty_uid", func(r *Record) { r.Members[1].PodUID = "" }, 1, ""},
		{"wrong_snap_gen", func(r *Record) { r.Members[1].SnapshotGen = 3 }, 1, "uid-dead"},
		{"empty_snap_id", func(r *Record) { r.Members[1].SnapshotID = "   " }, 1, "uid-dead"},
		{"non_restored", func(r *Record) { r.Members[1].State = MemberCommitted }, 1, "uid-dead"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newSeed()
			tc.mutate(rec)
			prevRev := rec.Rev
			if ReclaimDeadSuspendedRestored(rec, tc.idx, tc.uid, "x") {
				t.Fatalf("expected rejection for %s", tc.name)
			}
			if rec.Rev != prevRev {
				t.Fatalf("expected Rev unchanged (%d), got %d", prevRev, rec.Rev)
			}
		})
	}

	rec := newSeed()
	longDetail := strings.Repeat("r", MaxDetailBytes+40)
	if !ReclaimDeadSuspendedRestored(rec, 1, "uid-dead", longDetail) {
		t.Fatal("expected reclaim to succeed")
	}
	m := rec.Members[1]
	if m.State != MemberCommitted || m.PodUID != "" || m.PodIP != "" || m.NodeName != "" ||
		m.ReservedPodName != "" || m.ReservedGen != 0 || m.ReservedAtUnix != 0 ||
		m.PodName != "rc-worker-h1g4" || m.SnapshotID != "snap-1" || m.SnapshotGen != 4 ||
		len(m.Detail) != MaxDetailBytes || rec.Rev != 11 {
		t.Fatalf("unexpected member/record after reclaim: m=%+v rev=%d", m, rec.Rev)
	}
}

func TestDualStackPodIPSelectionAndIPv6CIDRs(t *testing.T) {
	v6Primary := &corev1.Pod{
		Status: corev1.PodStatus{
			PodIP: "fd00:10::5",
			PodIPs: []corev1.PodIP{
				{IP: "fd00:10::5"},
				{IP: "10.116.0.5"},
				{IP: "fd00:10::2"},
				{IP: "::ffff:10.116.0.5"},
			},
		},
	}
	if ip, ok := SelectPodIPv4(v6Primary); !ok || ip != netip.MustParseAddr("10.116.0.5") {
		t.Fatalf("SelectPodIPv4(v6Primary) = (%v, %v), want 10.116.0.5", ip, ok)
	}
	wantV6 := []netip.Addr{netip.MustParseAddr("fd00:10::2"), netip.MustParseAddr("fd00:10::5")}
	if got := PodIPv6Addrs(v6Primary); !slices.Equal(got, wantV6) {
		t.Fatalf("PodIPv6Addrs = %v, want %v", got, wantV6)
	}

	v4Fallback := &corev1.Pod{Status: corev1.PodStatus{PodIP: "10.116.1.9"}}
	if ip, ok := SelectPodIPv4(v4Fallback); !ok || ip != netip.MustParseAddr("10.116.1.9") {
		t.Fatalf("SelectPodIPv4(v4Fallback) = (%v, %v), want 10.116.1.9", ip, ok)
	}
	if got := PodIPv6Addrs(v4Fallback); len(got) != 0 {
		t.Fatalf("expected no IPv6 addrs, got %v", got)
	}

	v6Only := &corev1.Pod{Status: corev1.PodStatus{PodIP: "fd00:10::9", PodIPs: []corev1.PodIP{{IP: "fd00:10::9"}}}}
	if ip, ok := SelectPodIPv4(v6Only); ok {
		t.Fatalf("expected no IPv4 on IPv6-only pod, got %v", ip)
	}

	cidrs := []string{"10.116.0.0/24", "fd00:10::/112"}
	if !IPv6InCIDRs("fd00:10::5", cidrs) {
		t.Fatal("expected fd00:10::5 inside fd00:10::/112")
	}
	if IPv6InCIDRs("fd00:20::5", cidrs) || IPv6InCIDRs("::ffff:10.116.0.5", cidrs) || IPv6InCIDRs("10.116.0.5", cidrs) {
		t.Fatal("expected out-of-range, v4-mapped, and IPv4 rejected by IPv6InCIDRs")
	}
}

func TestMachinePodIPv6PropagationAndStaleIPCap(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &Spec{ID: "g-ds", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, SurvivorHold: true}
	rec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "fp", false, now)

	_, _ = Advance(rec, Event{Kind: EventAdmit, Index: 0, PodUID: "u0", PodName: "train-0", PodIP: "10.0.0.1", PodIPv6: []string{"fd00::1"}}, now)
	_, _ = Advance(rec, Event{Kind: EventAdmit, Index: 1, PodUID: "u1", PodName: "train-1", PodIP: "10.0.0.2", PodIPv6: []string{"fd00::2"}}, now)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, PodUID: "u0", PodName: "train-0", NodeName: "n0", PodIP: "10.0.0.1", PodIPv6: []string{"fd00::1"}, State: MemberReady}, now)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 1, Gen: rec.Gen, PodUID: "u1", PodName: "train-1", NodeName: "n1", PodIP: "10.0.0.2", PodIPv6: []string{"fd00::2", "fd00::3"}, State: MemberReady}, now)

	dir0, err := DirectiveFor(rec, 0)
	if err != nil {
		t.Fatalf("DirectiveFor(0): %v", err)
	}
	if !slices.Equal(dir0.Peers["1"].IPv6, []string{"fd00::2", "fd00::3"}) {
		t.Fatalf("peer 1 IPv6 = %v, want [fd00::2 fd00::3]", dir0.Peers["1"].IPv6)
	}
	cloned := rec.Clone()
	cloned.Members[1].PodIPv6[0] = "fd00::dead"
	if rec.Members[1].PodIPv6[0] != "fd00::2" {
		t.Fatal("Clone must deep-copy MemberRecord.PodIPv6")
	}

	// StaleIPs capped at min(2*Size, MaxStalePeerIPs) = 4 for Size=2, skipping live member IPs.
	addStaleIP(rec, "10.0.0.1")
	addStaleIP(rec, "10.0.0.2")
	if len(rec.StaleIPs) != 0 {
		t.Fatalf("live member IPs must not enter StaleIPs, got %v", rec.StaleIPs)
	}
	for _, ip := range []string{"10.9.0.1", "10.9.0.2", "10.9.0.3", "10.9.0.4", "10.9.0.5", "10.9.0.6"} {
		addStaleIP(rec, ip)
	}
	if !slices.Equal(rec.StaleIPs, []string{"10.9.0.3", "10.9.0.4", "10.9.0.5", "10.9.0.6"}) {
		t.Fatalf("StaleIPs = %v, want [10.9.0.3 10.9.0.4 10.9.0.5 10.9.0.6]", rec.StaleIPs)
	}
	removeStaleIP(rec, "10.9.0.4")
	if slices.Contains(rec.StaleIPs, "10.9.0.4") {
		t.Fatalf("expected 10.9.0.4 removed from StaleIPs, got %v", rec.StaleIPs)
	}

	// Large gang is still bounded by MaxStalePeerIPs.
	big := &Record{Size: 400}
	for i := 0; i < MaxStalePeerIPs+50; i++ {
		addStaleIP(big, netip.AddrFrom4([4]byte{10, 80, byte(i / 250), byte(1 + i%250)}).String())
	}
	if len(big.StaleIPs) != MaxStalePeerIPs {
		t.Fatalf("big StaleIPs len = %d, want %d", len(big.StaleIPs), MaxStalePeerIPs)
	}
}

func TestIndexedJobResolverPopulatesMemberTemplates(t *testing.T) {
	rc := "gvisor"
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "ij", Namespace: "ml", UID: "uid-ij", Annotations: map[string]string{AnnMultiNode: "true"}},
		Spec: batchv1.JobSpec{
			Completions:    ptr.To(int32(2)),
			Parallelism:    ptr.To(int32(2)),
			CompletionMode: ptr.To(batchv1.IndexedCompletion),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Subdomain:        "headless",
					RuntimeClassName: &rc,
					Containers:       []corev1.Container{{Name: "trainer", Image: "example.invalid/t:1"}},
				},
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ij-0-a",
			Namespace: "ml",
			Labels:    map[string]string{batchv1.JobNameLabel: "ij", batchv1.JobCompletionIndexAnnotation: "0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "ij", UID: "uid-ij",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	spec, dec, err := NewDefaultRegistry().Resolve(context.Background(), &fakeReader{jobs: map[string]*batchv1.Job{"ml/ij": job}}, pod)
	if err != nil || dec != nil || spec == nil {
		t.Fatalf("Resolve = (%+v, %+v, %v), want valid spec", spec, dec, err)
	}
	if len(spec.MemberTemplates) != 1 || spec.MemberTemplates[0].Spec.RuntimeClassName == nil || *spec.MemberTemplates[0].Spec.RuntimeClassName != "gvisor" {
		t.Fatalf("expected MemberTemplates carrying runtimeClassName=gvisor, got %+v", spec.MemberTemplates)
	}
}

func TestMachinePreservesPendingManifestTombstone(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &Spec{ID: "g-tomb", Namespace: "default", RootKind: "Job", RootName: "mk", Size: 2, WKey: "default/mk", SurvivorHold: true}

	// 1. PhaseAborting -> resetToForming past DefaultAbortGrace preserves pending tombstone.
	abortRec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "", true, now)
	abortRec.Phase = PhaseAborting
	abortRec.Gen = 2
	abortRec.AbortDeadlineUnix = now.Add(DefaultAbortGrace).Unix()
	abortRec.ManifestWritten = true
	abortRec.ManifestGen = 2
	abortRec.ManifestDirty = true
	abortRec.ManifestTombstone = true
	changed, res := Advance(abortRec, Event{Kind: EventTick}, now.Add(DefaultAbortGrace+time.Second))
	if !changed || abortRec.Phase != PhaseForming || abortRec.Gen != 3 || !res.NeedsTomb {
		t.Fatalf("expected Aborting -> Forming with NeedsTomb, got changed=%v phase=%s gen=%d res=%+v", changed, abortRec.Phase, abortRec.Gen, res)
	}
	if !abortRec.ManifestTombstone || !abortRec.ManifestWritten || abortRec.ManifestGen != 2 || abortRec.ManifestDirty {
		t.Fatalf("expected pending gen-2 tombstone preserved and dirty cleared, got written=%v gen=%d dirty=%v tomb=%v",
			abortRec.ManifestWritten, abortRec.ManifestGen, abortRec.ManifestDirty, abortRec.ManifestTombstone)
	}

	// Without a pending tombstone, resetToForming still clears ManifestWritten and ManifestGen.
	cleanAbort := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "", true, now)
	cleanAbort.Phase = PhaseAborting
	cleanAbort.Gen = 2
	cleanAbort.AbortDeadlineUnix = now.Unix()
	cleanAbort.ManifestWritten = true
	cleanAbort.ManifestGen = 2
	cleanAbort.ManifestDirty = true
	if ok, _ := Advance(cleanAbort, Event{Kind: EventTick}, now); !ok || cleanAbort.ManifestWritten || cleanAbort.ManifestGen != 0 || cleanAbort.ManifestDirty || cleanAbort.ManifestTombstone {
		t.Fatalf("expected clean resetToForming to clear manifest flags, got ok=%v written=%v gen=%d dirty=%v tomb=%v",
			ok, cleanAbort.ManifestWritten, cleanAbort.ManifestGen, cleanAbort.ManifestDirty, cleanAbort.ManifestTombstone)
	}

	// 2. PhaseRunning -> PhaseQuiescing -> rollbackToRunning preserves pending tombstone.
	runRec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "", true, now)
	runRec.Phase = PhaseRunning
	runRec.Gen = 2
	runRec.ManifestWritten = true
	runRec.ManifestGen = 2
	runRec.ManifestDirty = true
	runRec.ManifestTombstone = true
	for i := 0; i < 2; i++ {
		runRec.Members[i].PodUID = "u" + string(rune('0'+i))
		runRec.Members[i].PodIP = "10.0.0." + string(rune('1'+i))
		runRec.Members[i].State = MemberReady
		runRec.Members[i].SnapshotID = "s2-" + string(rune('0'+i))
		runRec.Members[i].SnapshotGen = 2
	}
	changed, res = Advance(runRec, Event{Kind: EventCutRequest, Index: 0, Gen: 2, Reason: "preempt"}, now)
	if !changed || runRec.Phase != PhaseQuiescing || runRec.Gen != 3 || !res.NeedsTomb {
		t.Fatalf("expected Running -> Quiescing with NeedsTomb, got changed=%v phase=%s gen=%d res=%+v", changed, runRec.Phase, runRec.Gen, res)
	}
	if !runRec.ManifestTombstone || !runRec.ManifestWritten || runRec.ManifestGen != 2 || runRec.ManifestDirty {
		t.Fatalf("expected pending gen-2 tombstone preserved in Quiescing, got written=%v gen=%d dirty=%v tomb=%v",
			runRec.ManifestWritten, runRec.ManifestGen, runRec.ManifestDirty, runRec.ManifestTombstone)
	}
	changed, res = Advance(runRec, Event{Kind: EventTick}, time.Unix(runRec.AlignDeadlineUnix, 0))
	if !changed || !res.RolledBack || runRec.Phase != PhaseRunning {
		t.Fatalf("expected Quiescing rollback to Running, got changed=%v phase=%s res=%+v", changed, runRec.Phase, res)
	}
	if !runRec.ManifestTombstone || !runRec.ManifestWritten || runRec.ManifestGen != 2 || runRec.ManifestDirty {
		t.Fatalf("expected pending gen-2 tombstone preserved after rollback, got written=%v gen=%d dirty=%v tomb=%v",
			runRec.ManifestWritten, runRec.ManifestGen, runRec.ManifestDirty, runRec.ManifestTombstone)
	}

	// 3. markManifestDirty supersedes an older unflushed tombstone on a newer generation,
	// while refusing to resurrect a tombstone already marked for the same generation.
	sameGen := runRec.Clone()
	sameGen.Gen = 2
	markManifestDirty(sameGen)
	if !sameGen.ManifestTombstone || sameGen.ManifestDirty || sameGen.ManifestGen != 2 {
		t.Fatalf("expected same-gen tombstone preserved by markManifestDirty, got written=%v gen=%d dirty=%v tomb=%v",
			sameGen.ManifestWritten, sameGen.ManifestGen, sameGen.ManifestDirty, sameGen.ManifestTombstone)
	}
	markManifestDirty(runRec)
	if runRec.ManifestTombstone || !runRec.ManifestWritten || !runRec.ManifestDirty || runRec.ManifestGen != 3 {
		t.Fatalf("expected newer gen-3 markManifestDirty to supersede gen-2 tombstone, got written=%v gen=%d dirty=%v tomb=%v",
			runRec.ManifestWritten, runRec.ManifestGen, runRec.ManifestDirty, runRec.ManifestTombstone)
	}

	// 4. Legacy ManifestGen==0 with pending ManifestTombstone captures prevGen before Gen++.
	legacy := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "", true, now)
	legacy.Phase = PhaseAborting
	legacy.Gen = 4
	legacy.AbortDeadlineUnix = now.Unix()
	legacy.ManifestWritten = true
	legacy.ManifestTombstone = true
	if ok, _ := Advance(legacy, Event{Kind: EventTick}, now); !ok || legacy.Gen != 5 || legacy.ManifestGen != 4 || !legacy.ManifestTombstone {
		t.Fatalf("expected legacy ManifestGen pinned to 4, got ok=%v gen=%d manifestGen=%d tomb=%v",
			ok, legacy.Gen, legacy.ManifestGen, legacy.ManifestTombstone)
	}
}

func TestQuiescingTightensAlignDeadlineAndAlignedRejectsShrinkingRanks(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := formRunningGang(t, 2, ModeAuto, now)
	cutDL := now.Add(150 * time.Second).Unix()
	// Initial cut with 60s save estimate: 150 - 75 - 15 = 60s align budget.
	changed, res := Advance(rec, Event{
		Kind: EventCutRequest, Index: 0, Gen: 1, Reason: CutReasonSpot,
		CutDeadlineUnix: cutDL, SaveEstimate: 60 * time.Second,
	}, now)
	if !changed || !res.Accepted || rec.AlignDeadlineUnix != now.Add(60*time.Second).Unix() {
		t.Fatalf("unexpected initial quiescing state: changed=%v res=%+v alignDL=%d", changed, res, rec.AlignDeadlineUnix)
	}
	// Repeat with same save estimate 1s later does not churn or extend AlignDeadlineUnix.
	changed, res = Advance(rec, Event{
		Kind: EventCutRequest, Index: 0, Gen: 2, Reason: CutReasonSpot,
		CutDeadlineUnix: cutDL, SaveEstimate: 60 * time.Second,
	}, now.Add(time.Second))
	if changed || !res.Accepted || rec.AlignDeadlineUnix != now.Add(60*time.Second).Unix() {
		t.Fatalf("expected same-estimate repeat to be a no-op, got changed=%v alignDL=%d", changed, rec.AlignDeadlineUnix)
	}
	// Larger save estimate (96s -> 1.25*96=120s): from t+1s, timeLeft=149s -> 149-120-15=14s -> now+15s.
	changed, res = Advance(rec, Event{
		Kind: EventCutRequest, Index: 0, Gen: 2, Reason: CutReasonSpot,
		CutDeadlineUnix: cutDL, SaveEstimate: 96 * time.Second,
	}, now.Add(time.Second))
	wantAlign := now.Add(15 * time.Second).Unix()
	if !changed || !res.Accepted || !res.NeedsFanOut || rec.AlignDeadlineUnix != wantAlign {
		t.Fatalf("expected tightened alignDL=%d, got changed=%v res=%+v alignDL=%d", wantAlign, changed, res, rec.AlignDeadlineUnix)
	}
	// Smaller save estimate must not loosen AlignDeadlineUnix.
	changed, res = Advance(rec, Event{
		Kind: EventCutRequest, Index: 0, Gen: 2, Reason: CutReasonSpot,
		CutDeadlineUnix: cutDL, SaveEstimate: 20 * time.Second,
	}, now.Add(2*time.Second))
	if changed || !res.Accepted || rec.AlignDeadlineUnix != wantAlign {
		t.Fatalf("expected smaller estimate not to loosen alignDL=%d, got changed=%v alignDL=%d", wantAlign, changed, rec.AlignDeadlineUnix)
	}

	// Shrinking positive rank count on MemberAligned rolls back to Running.
	Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 8, Min: 10, Max: 10, Flags: GateFlagNCCLSeen}}, now.Add(2*time.Second))
	Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberHeld, HasGPU: true, Counters: Counters{Ranks: 8, Min: 10, Max: 10, Flags: GateFlagNCCLSeen}}, now.Add(2*time.Second))
	changed, res = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberAligned, Counters: Counters{Ranks: 7, Synced: 7}}, now.Add(3*time.Second))
	if !changed || !res.RolledBack || rec.Phase != PhaseRunning {
		t.Fatalf("expected shrinking aligned ranks (7 < 8) to roll back, got changed=%v phase=%s res=%+v", changed, rec.Phase, res)
	}
}
