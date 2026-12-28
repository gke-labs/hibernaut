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
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

var rfc1123LabelRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func newTestRayRecord(phase Phase, gen uint64, size int) *Record {
	members := make(map[int]*MemberRecord, size)
	for i := 0; i < size; i++ {
		members[i] = &MemberRecord{Index: i, Namespace: "ml", State: MemberPending}
	}
	return &Record{
		ID:        "ray-uid-1",
		Namespace: "ml",
		RootKind:  "RayCluster",
		RootName:  "demo-ray",
		Gen:       gen,
		Phase:     phase,
		Size:      size,
		Members:   members,
	}
}

func TestFormatRaySlotPodNameAndSuffix(t *testing.T) {
	got := FormatRaySlotPodName("demo-ray-workers-worker-", 2, 1)
	if got != "demo-ray-workers-worker-h2g1" {
		t.Fatalf("got %q, want demo-ray-workers-worker-h2g1", got)
	}
	longGen := strings.Repeat("a", 60) + "-"
	trunc := FormatRaySlotPodName(longGen, 12, 34)
	if len(trunc) > 63 || !rfc1123LabelRE.MatchString(trunc) {
		t.Fatalf("invalid truncated name %q (len=%d)", trunc, len(trunc))
	}
	if !strings.HasSuffix(trunc, "h12g34") {
		t.Fatalf("truncated name %q did not preserve h12g34", trunc)
	}
	// Distinct long prefixes produce distinct truncated names.
	trunc2 := FormatRaySlotPodName(strings.Repeat("b", 60)+"-", 12, 34)
	if trunc == trunc2 {
		t.Fatalf("expected distinct hashes for distinct long prefixes, both %q", trunc)
	}
	// Empty / dash-only generateName defaults cleanly.
	fallback := FormatRaySlotPodName("---", 0, 0)
	if fallback != "ray-h0g1" {
		t.Fatalf("fallback=%q, want ray-h0g1", fallback)
	}
	// Suffix preserves h<slot>g<gen> and <= 63 chars and is deterministic.
	suf1 := FormatRaySlotPodNameWithSuffix(trunc, "q", "seed-a", 0)
	suf2 := FormatRaySlotPodNameWithSuffix(trunc, "q", "seed-a", 0)
	suf3 := FormatRaySlotPodNameWithSuffix(trunc, "q", "seed-a", 1)
	if suf1 != suf2 || suf1 == suf3 {
		t.Fatalf("suffix determinism check failed: %q / %q / %q", suf1, suf2, suf3)
	}
	if len(suf1) > 63 || !rfc1123LabelRE.MatchString(suf1) {
		t.Fatalf("invalid suffixed name %q (len=%d)", suf1, len(suf1))
	}
	if !strings.Contains(suf1, "h12g34-") {
		t.Fatalf("suffixed name %q dropped h12g34 marker", suf1)
	}
}

func TestAllocateRaySlotHintAndLowestUnoccupied(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := newTestRayRecord(PhaseForming, 1, 4)
	alloc, err := AllocateRaySlot(rec, RaySlotRequest{
		Group:        "workers",
		Offset:       1,
		Count:        3,
		Hint:         3,
		Pass1Slot:    -1,
		GenerateName: "demo-w-",
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if alloc.Slot != 3 || alloc.CanonicalName != "demo-w-h3g1" || alloc.TargetGen != 1 {
		t.Fatalf("got %+v, want slot 3 demo-w-h3g1 gen 1", alloc)
	}
	ReserveRaySlot(rec, alloc.Slot, "workers", alloc.CanonicalName, alloc.TargetGen, now)

	// Same hint is now actively reserved within TTL; falls back to lowest unoccupied (1).
	alloc2, err := AllocateRaySlot(rec, RaySlotRequest{
		Group:        "workers",
		Offset:       1,
		Count:        3,
		Hint:         3,
		Pass1Slot:    -1,
		GenerateName: "demo-w-",
	}, now.Add(10*time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if alloc2.Slot != 1 {
		t.Fatalf("got slot %d, want 1", alloc2.Slot)
	}

	// After TTL expires and reserved Pod is absent, hint 3 can be reclaimed.
	alloc3, err := AllocateRaySlot(rec, RaySlotRequest{
		Group:        "workers",
		Offset:       1,
		Count:        3,
		Hint:         3,
		Pass1Slot:    -1,
		GenerateName: "demo-w-",
	}, now.Add(RaySlotReservationTTL+time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if alloc3.Slot != 3 {
		t.Fatalf("got slot %d, want 3 after TTL expiry", alloc3.Slot)
	}

	// Pass-2 reinvocation reuses Pass1Slot and Pass1Name even when reserved.
	pass2, err := AllocateRaySlot(rec, RaySlotRequest{
		Group:        "workers",
		Offset:       1,
		Count:        3,
		Hint:         1,
		Pass1Slot:    3,
		Pass1Name:    "demo-w-h3g1-q1234",
		GenerateName: "demo-w-",
	}, now.Add(5*time.Second))
	if err != nil || !pass2.ReusedPass1 || pass2.Slot != 3 || pass2.CanonicalName != "demo-w-h3g1-q1234" {
		t.Fatalf("unexpected pass-2 allocation: %+v err=%v", pass2, err)
	}
}

func TestAllocateRaySlotRestoreAndDeadReplacement(t *testing.T) {
	now := time.Unix(1700000000, 0)
	rec := newTestRayRecord(PhaseSuspended, 2, 3)
	rec.Members[1].State = MemberPlugged // uncommitted
	rec.Members[1].SnapshotGen = 2
	rec.Members[1].SnapshotID = "snap-1"
	rec.Members[2].State = MemberCommitted
	rec.Members[2].SnapshotGen = 2
	rec.Members[2].SnapshotID = "snap-2"
	rec.Members[2].PodUID = "old-uid-2"

	alloc, err := AllocateRaySlot(rec, RaySlotRequest{
		Group:        "workers",
		Offset:       1,
		Count:        2,
		Hint:         -1,
		Pass1Slot:    -1,
		GenerateName: "demo-w-",
		LiveStatus:   map[int]SlotProbe{2: {Occupancy: SlotDead, PodUID: "old-uid-2"}},
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !alloc.IsRestore || alloc.Slot != 2 || alloc.TargetGen != 2 || alloc.CheckedDeadUID != "old-uid-2" {
		t.Fatalf("unexpected restore alloc: %+v", alloc)
	}

	// Non-suspended restore phase only claims Victim slots.
	recCut := newTestRayRecord(PhaseCutting, 2, 3)
	recCut.Members[1].State = MemberCommitted
	recCut.Members[1].SnapshotGen = 2
	recCut.Members[1].SnapshotID = "snap-1"
	recCut.Members[1].Victim = false
	if _, err := AllocateRaySlot(recCut, RaySlotRequest{
		Group: "workers", Offset: 1, Count: 2, Hint: -1, Pass1Slot: -1, GenerateName: "demo-w-",
	}, now); !errors.Is(err, ErrNoAvailableRaySlot) {
		t.Fatalf("expected ErrNoAvailableRaySlot for non-victim, got %v", err)
	}

	// PhaseRunning dead-slot replacement reserves gen+1.
	recRun := newTestRayRecord(PhaseRunning, 4, 2)
	recRun.Members[1].State = MemberReady
	recRun.Members[1].PodUID = "dead-uid-1"
	repl, err := AllocateRaySlot(recRun, RaySlotRequest{
		Group: "workers", Offset: 1, Count: 1, Hint: -1, Pass1Slot: -1, GenerateName: "demo-w-",
		LiveStatus: map[int]SlotProbe{1: {Occupancy: SlotDead, PodUID: "dead-uid-1"}},
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !repl.ReplacingDead || repl.TargetGen != 5 || repl.CanonicalName != "demo-w-h1g5" || repl.CheckedDeadUID != "dead-uid-1" {
		t.Fatalf("unexpected replacement alloc: %+v", repl)
	}
}

func TestRecordRayHeadServiceBoundedHistory(t *testing.T) {
	rec := newTestRayRecord(PhaseRunning, 1, 2)
	RecordRayHeadService(rec, "rc-0", types.UID("u-0"), "rc-0-head-svc")
	for i := 1; i <= 12; i++ {
		RecordRayHeadService(rec, fmt.Sprintf("rc-%d", i), types.UID(fmt.Sprintf("u-%d", i)), fmt.Sprintf("rc-%d-head-svc", i))
	}
	if rec.HeadServiceName != "rc-12-head-svc" || rec.ChildRootName != "rc-12" || rec.ChildRootUID != "u-12" {
		t.Fatalf("unexpected current child head svc: %+v", rec)
	}
	if len(rec.PreviousHeadServiceNames) != MaxPreviousHeadServiceNames {
		t.Fatalf("len(PreviousHeadServiceNames)=%d, want %d", len(rec.PreviousHeadServiceNames), MaxPreviousHeadServiceNames)
	}
	want := []string{
		"rc-0-head-svc",
		"rc-5-head-svc", "rc-6-head-svc", "rc-7-head-svc", "rc-8-head-svc",
		"rc-9-head-svc", "rc-10-head-svc", "rc-11-head-svc",
	}
	if !slices.Equal(rec.PreviousHeadServiceNames, want) {
		t.Fatalf("unexpected retained history: got %v, want %v", rec.PreviousHeadServiceNames, want)
	}
	if rec.PreviousChildRootUID != "u-11" || rec.PreviousChildRootName != "rc-11" {
		t.Fatalf("unexpected previous child root: name=%q uid=%q", rec.PreviousChildRootName, rec.PreviousChildRootUID)
	}
	cloned := rec.Clone()
	cloned.PreviousHeadServiceNames[0] = "mutated"
	if rec.PreviousHeadServiceNames[0] != "rc-0-head-svc" {
		t.Fatalf("Clone did not deep-copy PreviousHeadServiceNames")
	}
	if cloned.PreviousChildRootUID != "u-11" || cloned.PreviousChildRootName != "rc-11" {
		t.Fatalf("Clone did not copy PreviousChildRoot fields")
	}
}

func TestAllocateRaySlotRejectsStaleDeadProbeUID(t *testing.T) {
	now := time.Unix(1700000000, 0)

	// PhaseRunning: stale dead probe for old-uid must not evict new-uid.
	recRun := newTestRayRecord(PhaseRunning, 4, 2)
	recRun.Members[1].State = MemberReady
	recRun.Members[1].PodUID = "new-uid-1"
	if _, err := AllocateRaySlot(recRun, RaySlotRequest{
		Group: "workers", Offset: 1, Count: 1, Hint: -1, Pass1Slot: -1, GenerateName: "demo-w-",
		LiveStatus: map[int]SlotProbe{1: {Occupancy: SlotDead, PodUID: "old-uid-1"}},
	}, now); !errors.Is(err, ErrNoAvailableRaySlot) {
		t.Fatalf("PhaseRunning stale dead UID should return ErrNoAvailableRaySlot, got %v", err)
	}

	// PhaseForming: stale dead probe (or empty probed UID) must not reclaim slot held by new-uid.
	recForm := newTestRayRecord(PhaseForming, 1, 2)
	recForm.Members[1].PodUID = "new-uid-1"
	for _, probe := range []SlotProbe{{Occupancy: SlotDead, PodUID: "old-uid-1"}, {Occupancy: SlotDead}} {
		if _, err := AllocateRaySlot(recForm, RaySlotRequest{
			Group: "workers", Offset: 1, Count: 1, Hint: -1, Pass1Slot: -1, GenerateName: "demo-w-",
			LiveStatus: map[int]SlotProbe{1: probe},
		}, now); !errors.Is(err, ErrNoAvailableRaySlot) {
			t.Fatalf("PhaseForming stale/empty dead probe %+v should return ErrNoAvailableRaySlot, got %v", probe, err)
		}
	}

	// PhaseSuspended restore: CheckedDeadUID stays empty on UID mismatch.
	recSusp := newTestRayRecord(PhaseSuspended, 2, 2)
	recSusp.Members[1].State = MemberCommitted
	recSusp.Members[1].SnapshotGen = 2
	recSusp.Members[1].SnapshotID = "snap-1"
	recSusp.Members[1].PodUID = "new-uid-1"
	alloc, err := AllocateRaySlot(recSusp, RaySlotRequest{
		Group: "workers", Offset: 1, Count: 1, Hint: -1, Pass1Slot: -1, GenerateName: "demo-w-",
		LiveStatus: map[int]SlotProbe{1: {Occupancy: SlotDead, PodUID: "old-uid-1"}},
	}, now)
	if err != nil || alloc.CheckedDeadUID != "" {
		t.Fatalf("PhaseSuspended stale dead UID should leave CheckedDeadUID empty, got alloc=%+v err=%v", alloc, err)
	}
}

func TestSeedRayPreviousHeadServiceNames(t *testing.T) {
	rec := &Record{HeadServiceName: "svc-active"}
	prev := []string{" ", "svc-0", "svc-1", "svc-0", "svc-active", "svc-2", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7", "svc-8"}
	SeedRayPreviousHeadServiceNames(rec, prev, "svc-9")
	if len(rec.PreviousHeadServiceNames) != MaxPreviousHeadServiceNames {
		t.Fatalf("len=%d, want %d (%v)", len(rec.PreviousHeadServiceNames), MaxPreviousHeadServiceNames, rec.PreviousHeadServiceNames)
	}
	want := []string{"svc-0", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7", "svc-8", "svc-9"}
	if !slices.Equal(rec.PreviousHeadServiceNames, want) {
		t.Fatalf("unexpected seeded head services: got %v, want %v", rec.PreviousHeadServiceNames, want)
	}

	// Exact boundary (8 entries) keeps all; 9th entry drops index 1 while pinning birth index 0.
	rec8 := &Record{HeadServiceName: "svc-8"}
	SeedRayPreviousHeadServiceNames(rec8, []string{"svc-0", "svc-1", "svc-2", "svc-3", "svc-4", "svc-5", "svc-6"}, "svc-7")
	if !slices.Equal(rec8.PreviousHeadServiceNames, []string{"svc-0", "svc-1", "svc-2", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7"}) {
		t.Fatalf("unexpected 8-entry seeded history: %v", rec8.PreviousHeadServiceNames)
	}
	RecordRayHeadService(rec8, "rc-9", types.UID("u-9"), "svc-9")
	if !slices.Equal(rec8.PreviousHeadServiceNames, []string{"svc-0", "svc-2", "svc-3", "svc-4", "svc-5", "svc-6", "svc-7", "svc-8"}) {
		t.Fatalf("unexpected 9th-entry history after birth pin: %v", rec8.PreviousHeadServiceNames)
	}
}
