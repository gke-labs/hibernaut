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

package gang

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func makeRunningTestGang(size int, mode string, hasGPU bool, now time.Time) *Record {
	spec := &Spec{
		ID:           "gang-1",
		RootUID:      "gang-1",
		WKey:         "ml/job/g1",
		Namespace:    "ml",
		RootKind:     "Job",
		RootName:     "g1",
		Size:         size,
		SurvivorHold: true,
	}
	rec := NewRecord(spec, DefaultVIPCIDR, mode, DefaultHoldTimeout, "fp", false, now)
	for i := 0; i < size; i++ {
		_, _ = Advance(rec, Event{
			Kind:     EventReport,
			Index:    i,
			Gen:      1,
			PodUID:   fmt.Sprintf("u-%d", i),
			PodName:  fmt.Sprintf("p-%d", i),
			NodeName: fmt.Sprintf("n-%d", i),
			PodIP:    fmt.Sprintf("10.0.%d.10", i),
			HasGPU:   hasGPU,
			State:    MemberReady,
		}, now)
	}
	return rec
}

func driveToCutting(t *testing.T, rec *Record, now time.Time, cutEv Event) {
	t.Helper()
	cutEv.Kind = EventCutRequest
	if cutEv.Gen == 0 {
		cutEv.Gen = rec.Gen
	}
	if _, res := Advance(rec, cutEv, now); !res.Accepted || rec.Phase != PhaseQuiescing {
		t.Fatalf("expected Quiescing after cut request, got phase=%s res=%+v", rec.Phase, res)
	}
	for i := 0; i < rec.Size; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: rec.Gen, State: MemberHeld}, now)
	}
	for i := 0; i < rec.Size; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: rec.Gen, State: MemberAligned}, now)
	}
	if rec.Phase != PhaseCutting {
		t.Fatalf("expected PhaseCutting, got %s", rec.Phase)
	}
}

func TestMaxGangSizeWideCIDRAndMetadataBudget(t *testing.T) {
	for _, tc := range []struct {
		cidr       string
		wantUsable int
		wantMax    int
	}{
		{"198.18.0.0/29", 6, 6},
		{"198.18.0.0/24", 254, 254},
		{"198.18.0.0/20", 4094, 254},
		{"198.18.0.0/16", 65534, 254},
	} {
		p, err := ParseVIPCIDR(tc.cidr)
		if err != nil {
			t.Fatalf("ParseVIPCIDR(%s): %v", tc.cidr, err)
		}
		if got := UsableIPv4ForCIDR(p); got != tc.wantUsable {
			t.Fatalf("%s usable=%d, want %d", tc.cidr, got, tc.wantUsable)
		}
		if got := MaxMembersForCIDR(p); got != tc.wantMax {
			t.Fatalf("%s max=%d, want %d", tc.cidr, got, tc.wantMax)
		}
	}

	p20 := netip.MustParsePrefix("198.18.0.0/20")
	if _, err := MemberVIP(p20, 253); err != nil {
		t.Fatalf("expected index 253 valid on /20: %v", err)
	}
	if _, err := MemberVIP(p20, 254); err == nil {
		t.Fatal("expected index 254 rejected on /20")
	}
	if _, err := BuildHostAliases(255, p20, func(i int) []string { return []string{fmt.Sprintf("p-%d", i)} }); err == nil {
		t.Fatal("expected BuildHostAliases(255) rejected on /20")
	}
	aliases, err := BuildHostAliases(254, p20, func(i int) []string {
		return IndexedJobHostnames("job", "job-svc", "ml", DefaultClusterDomain, i)
	})
	if err != nil {
		t.Fatalf("BuildHostAliases(254): %v", err)
	}
	if err := ValidatePodMetadataBudget(map[string]string{"a": "b"}, aliases, EstimateDirectiveBytes(254)); err != nil {
		t.Fatalf("expected normal N=254 metadata within 240 KiB: %v", err)
	}
	// Existing directive is not double-counted when smaller than projected.
	existing := map[string]string{AnnGangDirective: strings.Repeat("d", 1000)}
	if err := ValidatePodMetadataBudget(existing, nil, 2000); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Oversized annotations + aliases fail.
	huge := map[string]string{"pad": strings.Repeat("x", MaxPodMetadataBytes-100)}
	if err := ValidatePodMetadataBudget(huge, []corev1.HostAlias{{IP: "198.18.0.1", Hostnames: []string{strings.Repeat("h", 200)}}}, 0); err == nil {
		t.Fatal("expected aggregate annotations+aliases > 240 KiB rejected")
	}
}

func TestDirectiveRevDecouplingAndBarrierTokens(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := makeRunningTestGang(4, ModeFullGang, false, now)
	_, _ = Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	d0Before, err := DirectiveFor(rec, 0)
	if err != nil {
		t.Fatal(err)
	}
	d3Before, _ := DirectiveFor(rec, 3)
	recRevBefore := rec.Rev

	// Non-final MemberHeld increments rec.Rev without bumping any member's DirectiveRev.
	for i := 0; i < 3; i++ {
		changed, res := Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberHeld}, now)
		if !changed || res.NeedsFanOut {
			t.Fatalf("member %d held: changed=%v res=%+v", i, changed, res)
		}
	}
	if rec.Rev <= recRevBefore {
		t.Fatalf("expected rec.Rev to advance from %d, got %d", recRevBefore, rec.Rev)
	}
	d0Mid, _ := DirectiveFor(rec, 0)
	d3Mid, _ := DirectiveFor(rec, 3)
	if d0Mid.Rev != d0Before.Rev || d3Mid.Rev != d3Before.Rev {
		t.Fatalf("expected DirectiveRev unchanged on non-final held: before=(%d,%d) mid=(%d,%d)",
			d0Before.Rev, d3Before.Rev, d0Mid.Rev, d3Mid.Rev)
	}

	// Final MemberHeld sets TargetSet and bumps DirectiveRev for all members.
	_, res := Advance(rec, Event{Kind: EventReport, Index: 3, Gen: 2, State: MemberHeld}, now)
	if !res.NeedsFanOut {
		t.Fatal("expected NeedsFanOut on final MemberHeld")
	}
	d0Target, _ := DirectiveFor(rec, 0)
	if d0Target.Rev != rec.Rev || d0Target.Rev <= d0Mid.Rev {
		t.Fatalf("expected DirectiveRev bumped to %d, got %d", rec.Rev, d0Target.Rev)
	}

	// Drive to Resuming and verify ResumeMapRev and ResumeOpenRev force fresh DirectiveRev.
	for i := 0; i < 4; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberAligned}, now)
	}
	for i := 0; i < 4; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberCommitted, SnapshotID: fmt.Sprintf("s-%d", i)}, now)
	}
	for i := 0; i < 4; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, PodUID: fmt.Sprintf("r-%d", i), PodIP: fmt.Sprintf("10.1.%d.10", i), State: MemberRestored}, now)
	}
	if rec.Phase != PhaseResuming {
		t.Fatalf("expected PhaseResuming, got %s", rec.Phase)
	}
	d0Map, _ := DirectiveFor(rec, 0)
	if d0Map.Rev < rec.ResumeMapRev {
		t.Fatalf("expected map DirectiveRev %d >= ResumeMapRev %d", d0Map.Rev, rec.ResumeMapRev)
	}
	// Non-final MemberMapped keeps DirectiveRev stable.
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, Rev: d0Map.Rev, State: MemberMapped}, now)
	d1Map, _ := DirectiveFor(rec, 1)
	if d1Map.Rev != d0Map.Rev {
		t.Fatalf("expected DirectiveRev stable on non-final mapped: got %d want %d", d1Map.Rev, d0Map.Rev)
	}
	// Bumping only ResumeMapRev with identical peers/deadline still bumps DirectiveRev.
	rec.Rev++
	rec.ResumeMapRev = rec.Rev
	if !SyncDirectiveRevs(rec) {
		t.Fatal("expected SyncDirectiveRevs to bump on new ResumeMapRev barrier token")
	}
	d0Map2, _ := DirectiveFor(rec, 0)
	if d0Map2.Rev != rec.ResumeMapRev {
		t.Fatalf("expected DirectiveRev=%d after ResumeMapRev bump, got %d", rec.ResumeMapRev, d0Map2.Rev)
	}
	// Final MemberMapped sets ResumeOpenRev and bumps DirectiveRev; bumping ResumeOpenRev again also bumps.
	for i := 0; i < 4; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, Rev: d0Map2.Rev, State: MemberMapped}, now)
	}
	d0Open, _ := DirectiveFor(rec, 0)
	if rec.ResumeOpenRev == 0 || d0Open.Rev < rec.ResumeOpenRev {
		t.Fatalf("expected open DirectiveRev %d >= ResumeOpenRev %d", d0Open.Rev, rec.ResumeOpenRev)
	}
	rec.Rev++
	rec.ResumeOpenRev = rec.Rev
	if !SyncDirectiveRevs(rec) {
		t.Fatal("expected SyncDirectiveRevs to bump on new ResumeOpenRev barrier token")
	}
}

func TestLargeGangDetailCapAndStripHealthy(t *testing.T) {
	now := time.Unix(1700000000, 0)
	if MaxDetailBytesForSize(64) != MaxDetailBytes || MaxDetailBytesForSize(65) != MaxLargeGangDetailBytes {
		t.Fatalf("unexpected detail caps: 64=%d 65=%d", MaxDetailBytesForSize(64), MaxDetailBytesForSize(65))
	}
	rec := makeRunningTestGang(65, ModeFullGang, false, now)
	_, _ = Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	longDetail := strings.Repeat("z", 400)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberHeld, Detail: longDetail}, now)
	if len(rec.Members[0].Detail) != MaxLargeGangDetailBytes {
		t.Fatalf("expected detail capped at %d for N=65, got %d", MaxLargeGangDetailBytes, len(rec.Members[0].Detail))
	}
	rec.Members[1].State = MemberFailed
	rec.Members[1].Detail = "keep-failed"
	freed := StripHealthyMemberDetails(rec)
	if freed != MaxLargeGangDetailBytes || rec.Members[0].Detail != "" || rec.Members[1].Detail != "keep-failed" {
		t.Fatalf("unexpected strip result: freed=%d m0=%q m1=%q", freed, rec.Members[0].Detail, rec.Members[1].Detail)
	}
}

func TestCutBudgetAndAlignBudgetClocks(t *testing.T) {
	now := time.Unix(1700000000, 0)
	// Spot victim gets 107s cap; non-Spot uses podGrace - margin (300 - 8 = 292s).
	if got := ComputeCutDeadline(now, true, 300, 0, 0); got != now.Add(SpotCutBudget).Unix() {
		t.Fatalf("spot cut deadline=%d, want %d", got, now.Add(SpotCutBudget).Unix())
	}
	if got := ComputeCutDeadline(now, false, 300, 0, 0); got != now.Add(292*time.Second).Unix() {
		t.Fatalf("non-spot cut deadline=%d, want %d", got, now.Add(292*time.Second).Unix())
	}
	// Pod deadline is capped without extending an already-expired deadline.
	if got := ComputeCutDeadline(now, true, 300, now.Add(40*time.Second).Unix(), 0); got != now.Add(40*time.Second).Unix() {
		t.Fatalf("pod deadline min=%d, want %d", got, now.Add(40*time.Second).Unix())
	}
	if got := ComputeCutDeadline(now, true, 300, now.Add(-10*time.Second).Unix(), 0); got != now.Add(-10*time.Second).Unix() {
		t.Fatalf("expired pod deadline=%d, want %d", got, now.Add(-10*time.Second).Unix())
	}
	if got := ComputeCutDeadline(now, true, 300, now.Unix(), 0); got != now.Unix() {
		t.Fatalf("exact-now pod deadline=%d, want %d", got, now.Unix())
	}
	// Huge podGraceSec and save estimates clamp instead of overflowing int64.
	if got := ClampSecondsToDuration(-5); got != 0 {
		t.Fatalf("ClampSecondsToDuration(-5)=%s, want 0", got)
	}
	if got := ClampSecondsToDuration(math.MaxInt64); got != time.Duration(math.MaxInt64) {
		t.Fatalf("ClampSecondsToDuration(MaxInt64)=%s, want MaxInt64", got)
	}
	if got := ComputeCutDeadline(now, false, math.MaxInt64, 0, 0); got <= now.Unix() {
		t.Fatalf("expected non-overflowing future deadline for MaxInt64 grace, got %d (now=%d)", got, now.Unix())
	}
	if got := ComputeAlignBudget(292*time.Second, time.Duration(math.MaxInt64)); got != MinAlignTimeout {
		t.Fatalf("align(292,MaxInt64)=%s, want %s", got, MinAlignTimeout)
	}
	// Running cut requests with an expired deadline (<= now) are declined.
	for _, expDL := range []int64{now.Add(-5 * time.Second).Unix(), now.Unix()} {
		recExp := makeRunningTestGang(2, ModeSurvivorHold, false, now)
		changed, res := Advance(recExp, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot", CutDeadlineUnix: expDL}, now)
		if changed || res.Accepted || recExp.Phase != PhaseRunning || !strings.Contains(res.Reason, "deadline expired") {
			t.Fatalf("expected expired cut deadline %d declined, got changed=%v phase=%s res=%+v", expDL, changed, recExp.Phase, res)
		}
	}
	// Align budget clamp(timeLeft - 1.25*saveEst - 15s, 5s, 60s).
	if got := ComputeAlignBudget(107*time.Second, 60*time.Second); got != 17*time.Second {
		t.Fatalf("align(107,60)=%s, want 17s", got)
	}
	if got := ComputeAlignBudget(50*time.Second, 60*time.Second); got != MinAlignTimeout {
		t.Fatalf("align(50,60)=%s, want %s", got, MinAlignTimeout)
	}
	if got := ComputeAlignBudget(292*time.Second, 30*time.Second); got != MaxAlignTimeout {
		t.Fatalf("align(292,30)=%s, want %s", got, MaxAlignTimeout)
	}

	// During active Cutting, 2nd victim takes min(remaining, v2Deadline) and never extends.
	rec := makeRunningTestGang(3, ModeSurvivorHold, false, now)
	v1DL := now.Add(100 * time.Second).Unix()
	driveToCutting(t, rec, now, Event{Index: 0, Reason: "spot", CutDeadlineUnix: v1DL, SaveEstimate: 60 * time.Second})
	if rec.CutDeadlineUnix != v1DL {
		t.Fatalf("expected CutDeadlineUnix=%d, got %d", v1DL, rec.CutDeadlineUnix)
	}
	// Later 2nd victim with a longer deadline must NOT extend v1DL.
	recLong := rec.Clone()
	_, _ = Advance(recLong, Event{Kind: EventCutRequest, Index: 1, Gen: 2, CutDeadlineUnix: now.Add(250 * time.Second).Unix()}, now.Add(20*time.Second))
	if recLong.Phase != PhaseEscalating || recLong.CutDeadlineUnix != v1DL {
		t.Fatalf("expected Escalating keeping v1DL=%d, got phase=%s dl=%d", v1DL, recLong.Phase, recLong.CutDeadlineUnix)
	}
	// Shorter 2nd victim tightens deadline.
	v2Short := now.Add(60 * time.Second).Unix()
	_, _ = Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: 2, CutDeadlineUnix: v2Short}, now.Add(20*time.Second))
	if rec.Phase != PhaseEscalating || rec.CutDeadlineUnix != v2Short {
		t.Fatalf("expected Escalating tightened to %d, got phase=%s dl=%d", v2Short, rec.Phase, rec.CutDeadlineUnix)
	}

	// HoldM1 -> Escalating starts a fresh cut budget for uncommitted survivors.
	recHold := makeRunningTestGang(3, ModeSurvivorHold, false, now)
	driveToCutting(t, recHold, now, Event{Index: 0, Reason: "spot", CutDeadlineUnix: now.Add(30 * time.Second).Unix()})
	_, _ = Advance(recHold, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0"}, now.Add(10*time.Second))
	if recHold.Phase != PhaseHoldM1 {
		t.Fatalf("expected HoldM1, got %s", recHold.Phase)
	}
	tEsc := now.Add(120 * time.Second)
	freshDL := tEsc.Add(200 * time.Second).Unix()
	_, _ = Advance(recHold, Event{Kind: EventCutRequest, Index: 1, Gen: 2, CutDeadlineUnix: freshDL}, tEsc)
	if recHold.Phase != PhaseEscalating || recHold.CutDeadlineUnix != freshDL {
		t.Fatalf("expected fresh HoldM1->Escalating deadline %d, got phase=%s dl=%d", freshDL, recHold.Phase, recHold.CutDeadlineUnix)
	}
}

func TestStagedRestoreFanOutSuppressionAndLateArrivals(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := makeRunningTestGang(3, ModeFullGang, false, now)
	rec.HoldTimeoutSec = 10
	rec.RestoreBarrierTimeoutSec = 900
	driveToCutting(t, rec, now, Event{Index: 0, Reason: "spot"})
	for i := 0; i < 3; i++ {
		_, _ = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberCommitted, SnapshotID: fmt.Sprintf("s-%d", i)}, now)
	}
	if rec.Phase != PhaseSuspended || rec.RestoreGo {
		t.Fatalf("expected Suspended with RestoreGo=false, got phase=%s restoreGo=%v", rec.Phase, rec.RestoreGo)
	}
	d0, _ := DirectiveFor(rec, 0)
	if d0.RestoreGo || d0.HoldTimeoutSec != 10 || d0.RestoreBarrierTimeoutSec != 900 {
		t.Fatalf("unexpected directive clocks/restoreGo: %+v", d0)
	}

	// Non-final MemberStaged suppresses NeedsFanOut; final sets RestoreGo and fans out.
	for i := 0; i < 2; i++ {
		_, res := Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, PodUID: fmt.Sprintf("r-%d", i), State: MemberStaged}, now)
		if !res.Accepted || res.NeedsFanOut || rec.RestoreGo {
			t.Fatalf("non-final staged %d: res=%+v restoreGo=%v", i, res, rec.RestoreGo)
		}
	}
	_, res := Advance(rec, Event{Kind: EventReport, Index: 2, Gen: 2, PodUID: "r-2", State: MemberStaged}, now)
	if !res.Accepted || !res.NeedsFanOut || !rec.RestoreGo {
		t.Fatalf("final staged: res=%+v restoreGo=%v", res, rec.RestoreGo)
	}

	// Non-final MemberRestored suppresses NeedsFanOut; final with DeferSuspendedResume requests roster validation.
	for i := 0; i < 2; i++ {
		_, res = Advance(rec, Event{
			Kind: EventReport, Index: i, Gen: 2, PodUID: fmt.Sprintf("r-%d", i),
			PodIP: fmt.Sprintf("10.2.%d.10", i), State: MemberRestored, DeferSuspendedResume: true,
		}, now)
		if !res.Accepted || res.NeedsFanOut || res.NeedsRosterValidation {
			t.Fatalf("non-final restored %d: res=%+v", i, res)
		}
	}
	_, res = Advance(rec, Event{
		Kind: EventReport, Index: 2, Gen: 2, PodUID: "r-2",
		PodIP: "10.2.2.10", State: MemberRestored, DeferSuspendedResume: true,
	}, now)
	if !res.Accepted || res.NeedsFanOut || !res.NeedsRosterValidation || rec.Phase != PhaseSuspended {
		t.Fatalf("final deferred restored: phase=%s res=%+v", rec.Phase, res)
	}
	// Stale revision rejected by EventConfirmRoster; matching revision advances to Resuming.
	if changed, cRes := Advance(rec, Event{Kind: EventConfirmRoster, Gen: 2, Rev: rec.Rev - 1}, now); changed || cRes.Accepted {
		t.Fatalf("expected stale roster revision rejected, got changed=%v res=%+v", changed, cRes)
	}
	if changed, cRes := Advance(rec, Event{Kind: EventConfirmRoster, Gen: 2, Rev: rec.Rev}, now); !changed || !cRes.Accepted || rec.Phase != PhaseResuming {
		t.Fatalf("expected ConfirmRoster to enter Resuming, got phase=%s res=%+v", rec.Phase, cRes)
	}

	// Late MemberRestored before Open requires ReplaceDeadSlot, then updates IP and bumps ResumeMapRev.
	oldMapRev := rec.ResumeMapRev
	if _, blocked := Advance(rec, Event{
		Kind: EventReport, Index: 1, Gen: 2, PodUID: "r-1b",
		PodIP: "10.2.1.20", State: MemberRestored,
	}, now.Add(time.Second)); blocked.Accepted {
		t.Fatal("expected pre-Open late restore rejected without ReplaceDeadSlot")
	}
	_, res = Advance(rec, Event{
		Kind: EventReport, Index: 1, Gen: 2, PodUID: "r-1b",
		PodIP: "10.2.1.20", State: MemberRestored, ReplaceDeadSlot: true,
	}, now.Add(time.Second))
	if !res.Accepted || !res.NeedsFanOut || rec.ResumeMapRev <= oldMapRev {
		t.Fatalf("expected pre-Open late restore accepted with new map rev, got res=%+v old=%d new=%d", res, oldMapRev, rec.ResumeMapRev)
	}

	// RequireOpeningFence holds ResumeOpenRev=0 until EventConfirmOpenFence.
	rec.CrossCluster = true
	rec.ManifestWritten = true
	rec.ManifestGen = 2
	mapRev := rec.ResumeMapRev
	for i := 0; i < 3; i++ {
		_, res = Advance(rec, Event{Kind: EventReport, Index: i, Gen: 2, Rev: mapRev, State: MemberMapped, RequireOpeningFence: true}, now.Add(2*time.Second))
	}
	if !res.NeedsOpenFence || !rec.OpenFencePending || rec.ResumeOpenRev != 0 {
		t.Fatalf("expected OpenFencePending with ResumeOpenRev=0, got res=%+v openRev=%d", res, rec.ResumeOpenRev)
	}
	_, res = Advance(rec, Event{Kind: EventConfirmOpenFence, Gen: 2}, now.Add(3*time.Second))
	if !res.Accepted || !res.NeedsFanOut || !rec.ClaimOpening || rec.ResumeOpenRev == 0 {
		t.Fatalf("expected ConfirmOpenFence to dispatch open, got res=%+v openRev=%d", res, rec.ResumeOpenRev)
	}

	// Late join after Open is rejected; same-UID retry is idempotent; AllowsRestoreOf is false.
	if AllowsRestoreOf(rec, 1, "s-1", false) {
		t.Fatal("expected AllowsRestoreOf=false after ResumeOpenRev > 0")
	}
	if _, lateRes := Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "r-1c", PodIP: "10.2.1.30", State: MemberRestored}, now.Add(4*time.Second)); lateRes.Accepted {
		t.Fatalf("expected late restore after Open rejected, got %+v", lateRes)
	}
	if changed, sameRes := Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "r-1b", PodIP: "10.2.1.20", State: MemberRestored}, now.Add(4*time.Second)); changed || !sameRes.Accepted {
		t.Fatalf("expected same-UID restore retry idempotent, got changed=%v res=%+v", changed, sameRes)
	}

	// HoldM1 keeps NeedsFanOut on non-final MemberRestored and sets RestoreGo=true immediately.
	recM1 := makeRunningTestGang(5, ModeSurvivorHold, false, now)
	_, _ = Advance(recM1, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	_, _ = Advance(recM1, Event{Kind: EventCutRequest, Index: 1, Gen: 2, Reason: "spot"}, now)
	for i := 0; i < 5; i++ {
		_, _ = Advance(recM1, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberHeld}, now)
	}
	for i := 0; i < 5; i++ {
		_, _ = Advance(recM1, Event{Kind: EventReport, Index: i, Gen: 2, State: MemberAligned}, now)
	}
	_, _ = Advance(recM1, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0"}, now)
	_, _ = Advance(recM1, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "s1"}, now)
	if recM1.Phase != PhaseHoldM1 {
		t.Fatalf("expected HoldM1, got %s", recM1.Phase)
	}
	dM1, _ := DirectiveFor(recM1, 0)
	if !dM1.RestoreGo {
		t.Fatal("expected immediate RestoreGo=true in HoldM1")
	}
	_, res = Advance(recM1, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "r0", PodIP: "10.3.0.10", State: MemberRestored}, now)
	if !res.Accepted || !res.NeedsFanOut || recM1.Phase != PhaseHoldM1 {
		t.Fatalf("expected HoldM1 non-final MemberRestored to keep NeedsFanOut=true, got phase=%s res=%+v", recM1.Phase, res)
	}

	// Late MemberRestored is recorded in PhaseEscalating.
	_, _ = Advance(recM1, Event{Kind: EventCutRequest, Index: 2, Gen: 2, Reason: "spot"}, now)
	if recM1.Phase != PhaseEscalating {
		t.Fatalf("expected Escalating, got %s", recM1.Phase)
	}
	_, res = Advance(recM1, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "r1", PodIP: "10.3.1.10", State: MemberRestored}, now)
	if !res.Accepted || recM1.Members[1].State != MemberRestored || recM1.Members[1].PodUID != "r1" {
		t.Fatalf("expected MemberRestored recorded in Escalating, got state=%s uid=%s res=%+v", recM1.Members[1].State, recM1.Members[1].PodUID, res)
	}
}

func TestAssemblyClockResumeRecoveryAndWaitTimeout(t *testing.T) {
	if ResumeTimeoutForSize(64) != 30*time.Second || ResumeTimeoutForSize(128) != 42*time.Second || ResumeTimeoutForSize(254) != 73500*time.Millisecond {
		t.Fatalf("unexpected ResumeTimeoutForSize: 64=%s 128=%s 254=%s",
			ResumeTimeoutForSize(64), ResumeTimeoutForSize(128), ResumeTimeoutForSize(254))
	}
	now := time.Unix(1700000000, 0)
	rec := makeRunningTestGang(2, ModeFullGang, false, now)
	driveToCutting(t, rec, now, Event{Index: 0, Reason: "spot"})
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0"}, now)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, State: MemberCommitted, SnapshotID: "s1"}, now)
	rec.CrossCluster = true
	rec.ClaimClusterID = "c1"
	rec.ClaimGen = 2

	// Assembly warning at 10m, timeout + NeedsClaimRelease at 30m.
	if _, res := Advance(rec, Event{Kind: EventTick}, now.Add(9*time.Minute)); res.AssemblyWarned || res.AssemblyTimedOut {
		t.Fatalf("unexpected early assembly signal: %+v", res)
	}
	if _, res := Advance(rec, Event{Kind: EventTick}, now.Add(10*time.Minute)); !res.AssemblyWarned || res.AssemblyTimedOut {
		t.Fatalf("expected AssemblyWarned at 10m, got %+v", res)
	}
	if _, res := Advance(rec, Event{Kind: EventTick}, now.Add(30*time.Minute)); !res.AssemblyTimedOut || !res.NeedsClaimRelease {
		t.Fatalf("expected AssemblyTimedOut+NeedsClaimRelease at 30m, got %+v", res)
	}
	if !rec.ClaimFenced || !rec.ClaimReleasePending || rec.RestoreGo || rec.OpenFencePending {
		t.Fatalf("expected atomic fencing on assembly timeout, got fenced=%v pending=%v go=%v openPending=%v",
			rec.ClaimFenced, rec.ClaimReleasePending, rec.RestoreGo, rec.OpenFencePending)
	}

	// WaitTimeout clears PodUID, PodIP, NodeName, StagedAtUnix for both staged and restored
	// once the gang is unfenced (re-hydrated or unclaimed).
	rec.ClearClaim()
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "r0", NodeName: "n0", PodIP: "10.9.0.1", State: MemberRestored}, now)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "r0", State: MemberFailed, WaitTimeout: true, Detail: "timeout"}, now)
	m0 := rec.Members[0]
	if m0.State != MemberCommitted || m0.PodUID != "" || m0.PodIP != "" || m0.NodeName != "" || m0.SnapshotID != "s0" {
		t.Fatalf("expected WaitTimeout to clear binding and keep snapshot, got %+v", m0)
	}

	// Pre-Open resume timeout recovers up to 3x to Suspended without dropping snapshots; 4th aborts.
	rec.ClearClaim()
	rec.CrossCluster = false
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "r0", PodIP: "10.9.0.1", State: MemberRestored}, now)
	_, _ = Advance(rec, Event{Kind: EventReport, Index: 1, Gen: 2, PodUID: "r1", PodIP: "10.9.1.1", State: MemberRestored}, now)
	for retry := 1; retry <= MaxResumeRetries; retry++ {
		if rec.Phase != PhaseResuming {
			t.Fatalf("retry %d: expected Resuming, got %s", retry, rec.Phase)
		}
		_, res := Advance(rec, Event{Kind: EventTick}, time.Unix(rec.ResumeDeadlineUnix, 0))
		if !res.ResumeRecovered || rec.Phase != PhaseSuspended || !rec.RestoreGo || rec.ResumeRetries != retry {
			t.Fatalf("retry %d: expected recovery to Suspended, got phase=%s retries=%d res=%+v", retry, rec.Phase, rec.ResumeRetries, res)
		}
		if rec.Members[0].SnapshotID != "s0" || rec.Members[1].SnapshotID != "s1" {
			t.Fatalf("retry %d: snapshots dropped", retry)
		}
		_, _ = Advance(rec, Event{Kind: EventConfirmRoster, Gen: 2, Rev: rec.Rev}, now.Add(time.Duration(retry)*time.Minute))
	}
	_, res := Advance(rec, Event{Kind: EventTick}, time.Unix(rec.ResumeDeadlineUnix, 0))
	if res.ResumeRecovered || rec.Phase != PhaseAborting {
		t.Fatalf("expected 4th pre-Open resume timeout to abort, got phase=%s res=%+v", rec.Phase, res)
	}

	// M1 pre-Open recovery returns to HoldM1, re-enters Resuming on tick; replacing live survivor aborts.
	recM1 := makeRunningTestGang(2, ModeSurvivorHold, false, now)
	driveToCutting(t, recM1, now, Event{Index: 0, Reason: "spot"})
	_, _ = Advance(recM1, Event{Kind: EventReport, Index: 0, Gen: 2, State: MemberCommitted, SnapshotID: "s0"}, now)
	_, _ = Advance(recM1, Event{Kind: EventReport, Index: 0, Gen: 2, PodUID: "r0", PodIP: "10.9.0.2", State: MemberRestored}, now)
	_, _ = Advance(recM1, Event{Kind: EventReport, Index: 1, Gen: 2, Rev: recM1.ResumeMapRev, State: MemberMapped}, now)
	_, res = Advance(recM1, Event{Kind: EventTick}, time.Unix(recM1.ResumeDeadlineUnix, 0))
	if !res.ResumeRecovered || recM1.Phase != PhaseHoldM1 || recM1.Members[1].State != MemberPlugged {
		t.Fatalf("expected M1 recovery to HoldM1 with survivor plugged, got phase=%s m1=%s res=%+v", recM1.Phase, recM1.Members[1].State, res)
	}
	_, _ = Advance(recM1, Event{Kind: EventTick}, now.Add(35*time.Second))
	if recM1.Phase != PhaseResuming {
		t.Fatalf("expected M1 tick to re-enter Resuming, got %s", recM1.Phase)
	}
	_, _ = Advance(recM1, Event{Kind: EventAdmit, Index: 1, PodUID: "u-1-new", PodName: "p-1-new"}, now.Add(36*time.Second))
	if recM1.Phase != PhaseAborting {
		t.Fatalf("expected replacing live M1 survivor during resume to abort, got %s", recM1.Phase)
	}
}

func TestSeedRayPreviousHeadServiceNamesHopBackBirthPin(t *testing.T) {
	// Hopping back to the birth head Service keeps it pinned at index 0.
	rec := &Record{HeadServiceName: "svc-birth"}
	prev := []string{"", "svc-birth", "svc-1", "svc-2", "svc-birth", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7"}
	SeedRayPreviousHeadServiceNames(rec, prev, "svc-8")
	want := []string{"svc-birth", "svc-2", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7", "svc-8"}
	if !slices.Equal(rec.PreviousHeadServiceNames, want) {
		t.Fatalf("hop-back birth pin: got %v, want %v", rec.PreviousHeadServiceNames, want)
	}
	RecordRayHeadService(rec, "rc-9", types.UID("u-9"), "svc-9")
	if rec.PreviousHeadServiceNames[0] != "svc-birth" {
		t.Fatalf("expected birth pin preserved after hopping away again, got %v", rec.PreviousHeadServiceNames)
	}

	// When previous has no non-empty entry, currentHeadSvc == active is still skipped.
	recNoPrev := &Record{HeadServiceName: "svc-0"}
	SeedRayPreviousHeadServiceNames(recNoPrev, []string{" ", ""}, "svc-0")
	if len(recNoPrev.PreviousHeadServiceNames) != 0 {
		t.Fatalf("expected empty history when currentHeadSvc == active and no prior birth, got %v", recNoPrev.PreviousHeadServiceNames)
	}
}

func TestDirectiveBatchAndDeferredSyncParity(t *testing.T) {
	now := time.Unix(1700000000, 0)
	// N=12 exercises lexicographic peer-key ordering ("1", "10", "11", "2").
	rec := makeRunningTestGang(12, ModeFullGang, false, now)
	rec.WKey = `ml/job/tricky,"peers":{}`
	rec.LastReason = `reason <a&b> ,"peers":{}`
	rec.AllowSilentGPU = true
	rec.DeferredResume = true
	rec.Members[0].PodIPv6 = []string{"fd00::1", "fd00::2"}
	rec.Members[3].PodIP = "" // missing IP excluded from peers
	rec.Members[5].Victim = true
	rec.Members[5].State = MemberAligned
	rec.Members[6].Victim = true
	rec.Members[6].State = MemberCommitted
	rec.StaleIPs = []string{"10.9.0.2", "", rec.Members[0].PodIP, "10.9.0.1", "10.9.0.2"}
	rec.ClaimClusterID = "cluster-a"
	rec.ClaimGen = rec.Gen
	rec.ClaimEpoch = 7
	rec.AlignDeadlineUnix = now.Add(15 * time.Second).Unix()
	rec.CutDeadlineUnix = now.Add(60 * time.Second).Unix()
	rec.HoldDeadlineUnix = now.Add(120 * time.Second).Unix()
	rec.ResumeDeadlineUnix = now.Add(30 * time.Second).Unix()
	rec.AbortDeadlineUnix = now.Add(2 * time.Second).Unix()
	rec.RestoreBarrierTimeoutSec = 600

	checkParity := func(label string, r *Record) {
		t.Helper()
		SyncDirectiveRevs(r)
		batch, err := NewDirectiveBatch(r)
		if err != nil {
			t.Fatalf("%s: NewDirectiveBatch: %v", label, err)
		}
		for i := 0; i < r.Size; i++ {
			wantDir, err := DirectiveFor(r, i)
			if err != nil {
				t.Fatalf("%s[%d]: DirectiveFor: %v", label, i, err)
			}
			syncedDir, err := DirectiveForSynced(r, i)
			if err != nil {
				t.Fatalf("%s[%d]: DirectiveForSynced: %v", label, i, err)
			}
			if !reflect.DeepEqual(syncedDir, wantDir) {
				t.Fatalf("%s[%d]: DirectiveForSynced mismatch:\ngot  %+v\nwant %+v", label, i, syncedDir, wantDir)
			}
			wantJSON, err := json.Marshal(wantDir)
			if err != nil {
				t.Fatalf("%s[%d]: json.Marshal: %v", label, i, err)
			}
			gotJSON, meta, err := batch.MarshalFor(i)
			if err != nil {
				t.Fatalf("%s[%d]: MarshalFor: %v", label, i, err)
			}
			if gotJSON != string(wantJSON) {
				t.Fatalf("%s[%d]: JSON mismatch:\ngot  %s\nwant %s", label, i, gotJSON, string(wantJSON))
			}
			if meta.Gen != wantDir.Gen || meta.Rev != wantDir.Rev || meta.Phase != wantDir.Phase || meta.Gate != wantDir.Gate || meta.Capture != wantDir.Capture {
				t.Fatalf("%s[%d]: header mismatch: got %+v want %+v", label, i, meta, wantDir)
			}
			if meta.Peers != nil || meta.Stale != nil {
				t.Fatalf("%s[%d]: expected empty meta Peers/Stale", label, i)
			}
		}
	}

	cases := []struct {
		name  string
		setup func(r *Record)
	}{
		{"forming", func(r *Record) { r.Phase = PhaseForming }},
		{"running", func(r *Record) { r.Phase = PhaseRunning }},
		{"quiescing-hold", func(r *Record) { r.Phase = PhaseQuiescing; r.TargetSet = false }},
		{"quiescing-target", func(r *Record) { r.Phase = PhaseQuiescing; r.TargetSet = true; r.Target = 42 }},
		{"cutting-m1", func(r *Record) { r.Phase = PhaseCutting; r.CutMode = ModeSurvivorHold }},
		{"cutting-self-only-stale", func(r *Record) {
			r.Phase = PhaseCutting
			r.CutMode = ModeFullGang
			r.StaleIPs = []string{r.Members[0].PodIP}
		}},
		{"hold-m1", func(r *Record) { r.Phase = PhaseHoldM1 }},
		{"escalating", func(r *Record) { r.Phase = PhaseEscalating }},
		{"suspended-go", func(r *Record) { r.Phase = PhaseSuspended; r.RestoreGo = true }},
		{"resuming-map-fenced", func(r *Record) {
			r.Phase = PhaseResuming
			r.ResumeMapRev = 9
			r.ResumeOpenRev = 0
			r.ClaimFenced = true
		}},
		{"resuming-open", func(r *Record) {
			r.Phase = PhaseResuming
			r.ResumeMapRev = 9
			r.ResumeOpenRev = 10
			r.OpenDispatchedAtUnixMs = now.UnixMilli()
		}},
		{"aborting", func(r *Record) { r.Phase = PhaseAborting }},
	}
	for _, tc := range cases {
		cp := rec.Clone()
		cp.Rev += 5
		tc.setup(cp)
		checkParity(tc.name, cp)
	}

	// Single member with an IP yields empty peers for itself and one peer for others.
	solo := makeRunningTestGang(2, ModeFullGang, false, now)
	solo.Members[1].PodIP = ""
	solo.WKey = ""
	checkParity("solo-peer", solo)

	// AdvanceDeferredSync + trailing SyncDirectiveRevs matches eager Advance on Held barrier.
	eager := makeRunningTestGang(4, ModeFullGang, false, now)
	_, _ = Advance(eager, Event{Kind: EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
	deferred := eager.Clone()
	for i := 0; i < 3; i++ {
		ev := Event{Kind: EventReport, Index: i, Gen: 2, State: MemberHeld}
		_, _ = Advance(eager, ev, now)
		_, _ = AdvanceDeferredSync(deferred, ev, now)
	}
	SyncDirectiveRevs(deferred)
	if !reflect.DeepEqual(deferred, eager) {
		t.Fatalf("partial held deferred sync diverged from eager Advance")
	}
	finalEv := Event{Kind: EventReport, Index: 3, Gen: 2, State: MemberHeld}
	_, _ = Advance(eager, finalEv, now)
	_, _ = AdvanceDeferredSync(deferred, finalEv, now)
	SyncDirectiveRevs(deferred)
	if !reflect.DeepEqual(deferred, eager) {
		t.Fatalf("final held deferred sync diverged from eager Advance")
	}

	// Negative Size is rejected cleanly instead of panicking on slice allocation.
	neg := rec.Clone()
	neg.Size = -1
	if _, err := NewDirectiveBatch(neg); err == nil {
		t.Fatal("expected NewDirectiveBatch to reject negative Size")
	}
}

func TestAllMembersMappedAndIdempotentHoldM1WaitTimeout(t *testing.T) {
	now := time.Unix(1700000000, 0)
	if AllMembersMapped(nil) {
		t.Fatal("expected AllMembersMapped(nil) == false")
	}
	rec := makeRunningTestGang(2, ModeSurvivorHold, false, now)
	rec.Phase = PhaseResuming
	rec.ResumeMapRev = 0
	rec.Members[0].State = MemberMapped
	rec.Members[0].MappedRev = 10
	rec.Members[1].State = MemberMapped
	rec.Members[1].MappedRev = 10
	if AllMembersMapped(rec) {
		t.Fatal("expected AllMembersMapped == false when ResumeMapRev == 0")
	}
	rec.ResumeMapRev = 10
	if !AllMembersMapped(rec) {
		t.Fatal("expected AllMembersMapped == true when all slots mapped at ResumeMapRev")
	}
	rec.Members[1] = nil
	if AllMembersMapped(rec) {
		t.Fatal("expected AllMembersMapped == false with nil member slot")
	}

	// HoldM1 WaitTimeout clears binding once, then repeated WaitTimeout is idempotent (no Rev++).
	hold := makeRunningTestGang(2, ModeSurvivorHold, false, now)
	hold.Gen = 2
	hold.Rev = 10
	hold.Phase = PhaseHoldM1
	hold.CutMode = ModeSurvivorHold
	hold.BindDeadlineUnix = now.Add(10 * time.Second).Unix()
	hold.HoldDeadlineUnix = now.Add(200 * time.Second).Unix()
	hold.Members[0].State = MemberAligned
	hold.Members[1] = &MemberRecord{
		Index: 1, Victim: true, State: MemberStaged,
		PodUID: "u-1-new", PodIP: "10.0.1.20", PodIPv6: []string{"fd00::1"},
		NodeName: "n-1", ReservedPodName: "p-1-new", StagedAtUnix: now.Unix(),
		MappedRev: 3, OpenRev: 0, ReservedGen: 2, ReservedAtUnix: now.Unix(),
		SnapshotGen: 2, SnapshotID: "snap-1",
	}
	ch, res := Advance(hold, Event{
		Kind: EventReport, Index: 1, Gen: 2, State: MemberFailed,
		PodUID: "u-1-new", SnapshotStillValid: true, WaitTimeout: true, Detail: "first timeout",
	}, now)
	if !ch || !res.Accepted || hold.Rev != 11 || hold.Phase != PhaseHoldM1 {
		t.Fatalf("first WaitTimeout: ch=%v res=%+v rev=%d phase=%s", ch, res, hold.Rev, hold.Phase)
	}
	// Repeated WaitTimeout with different Detail must not mutate or bump Rev.
	ch2, res2 := Advance(hold, Event{
		Kind: EventReport, Index: 1, Gen: 2, State: MemberFailed,
		PodUID: "u-1-new", SnapshotStillValid: true, WaitTimeout: true, Detail: "second timeout",
	}, now.Add(time.Second))
	if ch2 || !res2.Accepted || res2.NeedsFanOut || hold.Rev != 11 || hold.Members[1].Detail != "first timeout" {
		t.Fatalf("repeated WaitTimeout must be idempotent: ch=%v res=%+v rev=%d detail=%q", ch2, res2, hold.Rev, hold.Members[1].Detail)
	}
	// A lingering reservation field still triggers a reset.
	hold.Members[1].ReservedGen = 2
	ch3, res3 := Advance(hold, Event{
		Kind: EventReport, Index: 1, Gen: 2, State: MemberFailed,
		SnapshotStillValid: true, WaitTimeout: true, Detail: "clear reservation",
	}, now.Add(2*time.Second))
	if !ch3 || !res3.Accepted || hold.Rev != 12 || hold.Members[1].ReservedGen != 0 {
		t.Fatalf("expected WaitTimeout to clear lingering ReservedGen: ch=%v res=%+v rev=%d", ch3, res3, hold.Rev)
	}
	// Non-timeout valid-snapshot failure still escalates immediately.
	ch4, res4 := Advance(hold, Event{
		Kind: EventReport, Index: 1, Gen: 2, State: MemberFailed,
		SnapshotStillValid: true, WaitTimeout: false, Detail: "restore boom",
	}, now.Add(3*time.Second))
	if !ch4 || !res4.Accepted || hold.Phase != PhaseEscalating {
		t.Fatalf("expected non-timeout failure to escalate: ch=%v res=%+v phase=%s", ch4, res4, hold.Phase)
	}
}
