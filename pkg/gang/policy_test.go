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
	"slices"
	"testing"
	"time"
)

func TestParseHoldPolicyDefaultsAndValidation(t *testing.T) {
	def, err := ParseHoldPolicy("")
	if err != nil {
		t.Fatalf("ParseHoldPolicy empty: %v", err)
	}
	for _, tc := range []struct {
		name string
		got  HoldClassPolicy
		want HoldClassPolicy
	}{
		{"spotGPU", def.SpotGPU, HoldClassPolicy{Mode: ModeAuto, BindTimeout: 480 * time.Second, HoldTimeout: 900 * time.Second, MaxHoldNodes: 8}},
		{"nonSpotGPU", def.NonSpotGPU, HoldClassPolicy{Mode: ModeAuto, BindTimeout: 480 * time.Second, HoldTimeout: 900 * time.Second, MaxHoldNodes: 8}},
		{"spotCPU", def.SpotCPU, HoldClassPolicy{Mode: ModeAuto, BindTimeout: 180 * time.Second, HoldTimeout: 300 * time.Second, MaxHoldNodes: 16}},
		{"nonSpotCPU", def.NonSpotCPU, HoldClassPolicy{Mode: ModeAuto, BindTimeout: 180 * time.Second, HoldTimeout: 300 * time.Second, MaxHoldNodes: 16}},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %+v, want %+v", tc.name, tc.got, tc.want)
		}
	}
	if def.IdleBudgetGPUHours != 0 {
		t.Fatalf("IdleBudgetGPUHours = %v, want 0", def.IdleBudgetGPUHours)
	}

	// Partial override clamps inherited bindTimeout when only holdTimeout shrinks, and preserves maxHoldNodes=0.
	custom, err := ParseHoldPolicy(`{
		"spotGPU": {"holdTimeout": "120s"},
		"nonSpotGPU": {"mode": "full-gang", "bindTimeout": "60s", "holdTimeout": "600s", "maxHoldNodes": 0},
		"spotCPU": {"maxHoldNodes": 32},
		"idleBudgetGPUHours": 2.5
	}`)
	if err != nil {
		t.Fatalf("ParseHoldPolicy custom: %v", err)
	}
	if custom.SpotGPU.HoldTimeout != 120*time.Second || custom.SpotGPU.BindTimeout != 120*time.Second || custom.SpotGPU.MaxHoldNodes != 8 {
		t.Fatalf("unexpected spotGPU: %+v", custom.SpotGPU)
	}
	if custom.NonSpotGPU.Mode != ModeFullGang || custom.NonSpotGPU.MaxHoldNodes != 0 || custom.NonSpotGPU.BindTimeout != 60*time.Second {
		t.Fatalf("unexpected nonSpotGPU: %+v", custom.NonSpotGPU)
	}
	if custom.Normalized().NonSpotGPU.MaxHoldNodes != 0 {
		t.Fatalf("Normalized must preserve explicit maxHoldNodes=0, got %d", custom.Normalized().NonSpotGPU.MaxHoldNodes)
	}
	if custom.SpotCPU.Mode != ModeAuto || custom.SpotCPU.MaxHoldNodes != 32 || custom.IdleBudgetGPUHours != 2.5 {
		t.Fatalf("unexpected spotCPU/budget: %+v / %v", custom.SpotCPU, custom.IdleBudgetGPUHours)
	}

	bad := []string{
		`{`,
		`{} {}`,
		`{"unknown": 1}`,
		`{"spotGPU": {"mode": "bogus"}}`,
		`{"spotGPU": {"holdTimeout": "5s"}}`,
		`{"spotGPU": {"holdTimeout": "31m"}}`,
		`{"spotGPU": {"bindTimeout": "600s", "holdTimeout": "300s"}}`,
		`{"spotCPU": {"maxHoldNodes": -1}}`,
		`{"spotCPU": {"maxHoldNodes": 255}}`,
		`{"idleBudgetGPUHours": -0.5}`,
	}
	for _, raw := range bad {
		if _, err := ParseHoldPolicy(raw); err == nil {
			t.Errorf("expected ParseHoldPolicy error for %s", raw)
		}
	}
}

func TestResolveHoldDecisionPrecedenceAndIdleBudget(t *testing.T) {
	def := DefaultHoldPolicy()

	// At and above maxHoldNodes for GPU (8) and CPU (16).
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: true, Size: 8, Disrupted: 1, SurvivorGPUs: 7, SurvivorHold: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 900*time.Second || d.BindTimeout != 480*time.Second || d.Class != "spotGPU" {
		t.Fatalf("spotGPU N=8 = %+v", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: true, Size: 9, Disrupted: 1, SurvivorGPUs: 8, SurvivorHold: true}); d.CutMode != ModeFullGang || d.PolicyReason != "max-hold-nodes" {
		t.Fatalf("spotGPU N=9 = %+v, want full-gang max-hold-nodes", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: false, IsGPU: false, Size: 16, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 300*time.Second || d.BindTimeout != 180*time.Second || d.Class != "nonSpotCPU" {
		t.Fatalf("nonSpotCPU N=16 = %+v", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: false, IsGPU: false, Size: 17, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeFullGang || d.PolicyReason != "max-hold-nodes" {
		t.Fatalf("nonSpotCPU N=17 = %+v, want full-gang max-hold-nodes", d)
	}
	// spotCPU defaults to auto with 180s/300s/16 and honors explicit full-gang and survivor-hold overrides.
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: false, Size: 4, Disrupted: 1, SurvivorHold: true}); d.Class != "spotCPU" || d.Mode != ModeAuto || d.CutMode != ModeSurvivorHold || d.HoldTimeout != 300*time.Second || d.BindTimeout != 180*time.Second {
		t.Fatalf("spotCPU default N=4 = %+v, want auto/survivor-hold with 180s/300s", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: false, Size: 16, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 300*time.Second || d.BindTimeout != 180*time.Second {
		t.Fatalf("spotCPU default N=16 = %+v, want survivor-hold", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: false, Size: 17, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeFullGang || d.PolicyReason != "max-hold-nodes" {
		t.Fatalf("spotCPU default N=17 = %+v, want full-gang max-hold-nodes", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: false, Size: 4, Disrupted: 1, SurvivorHold: true, ModeOverride: ModeFullGang, ModeExplicit: true}); d.Class != "spotCPU" || d.CutMode != ModeFullGang {
		t.Fatalf("spotCPU explicit full-gang = %+v, want full-gang", d)
	}
	pFullCPU := def
	pFullCPU.SpotCPU.Mode = ModeFullGang
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: pFullCPU, IsSpot: true, IsGPU: false, Size: 4, Disrupted: 1, SurvivorHold: true}); d.Class != "spotCPU" || d.Mode != ModeFullGang || d.CutMode != ModeFullGang || d.HoldTimeout != 300*time.Second || d.BindTimeout != 180*time.Second {
		t.Fatalf("spotCPU class full-gang override = %+v, want full-gang with 180s/300s", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: false, Size: 17, Disrupted: 1, SurvivorHold: true, ModeOverride: ModeSurvivorHold, ModeExplicit: true}); d.Class != "spotCPU" || d.CutMode != ModeSurvivorHold || d.HoldTimeout != 300*time.Second || d.BindTimeout != 180*time.Second {
		t.Fatalf("spotCPU explicit survivor-hold N=17 = %+v, want survivor-hold overriding maxHoldNodes", d)
	}

	// Explicit gang-mode=survivor-hold overrides maxHoldNodes and Helm mode, EXCEPT on forced M2.
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: true, Size: 16, Disrupted: 1, SurvivorGPUs: 15, SurvivorHold: true, ModeOverride: ModeSurvivorHold, ModeExplicit: true, HoldTimeoutOverride: 120 * time.Second, HoldTimeoutExplicit: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 120*time.Second || d.BindTimeout != 120*time.Second {
		t.Fatalf("explicit override = %+v", d)
	}
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: def, IsSpot: true, IsGPU: true, Size: 2, Disrupted: 1, SurvivorGPUs: 1, SurvivorHold: true, ForcedFullGang: true, ModeOverride: ModeSurvivorHold, ModeExplicit: true, HoldTimeoutOverride: 1800 * time.Second, HoldTimeoutExplicit: true}); d.CutMode != ModeFullGang || d.PolicyReason != "forced" {
		t.Fatalf("forced M2 must override annotations, got %+v", d)
	}

	// idleBudgetGPUHours: GPU 56 survivor GPUs (N=8, 8 GPUs/node, 1 victim).
	// 2 GPU-hrs -> 7200/56 = 128.57s < 180s -> snap to full-gang.
	pSnapGPU := def
	pSnapGPU.IdleBudgetGPUHours = 2.0
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: pSnapGPU, IsSpot: true, IsGPU: true, Size: 8, Disrupted: 1, SurvivorGPUs: 56, SurvivorHold: true}); d.CutMode != ModeFullGang || d.PolicyReason != "idle-budget" {
		t.Fatalf("GPU idle budget snap = %+v, want full-gang idle-budget", d)
	}
	// 4 GPU-hrs -> 14400/56 = 257.14s >= 180s -> cap hold & bind to 257s.
	pCapGPU := def
	pCapGPU.IdleBudgetGPUHours = 4.0
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: pCapGPU, IsSpot: true, IsGPU: true, Size: 8, Disrupted: 1, SurvivorGPUs: 56, SurvivorHold: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 257*time.Second || d.BindTimeout != 257*time.Second {
		t.Fatalf("GPU idle budget cap = %+v, want 257s survivor-hold", d)
	}
	// CPU 10 survivors (N=11, 1 victim): 0.1 hr -> 360/10 = 36s < 60s -> snap to full-gang.
	pSnapCPU := def
	pSnapCPU.IdleBudgetGPUHours = 0.1
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: pSnapCPU, IsSpot: true, IsGPU: false, Size: 11, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeFullGang || d.PolicyReason != "idle-budget" {
		t.Fatalf("CPU idle budget snap = %+v, want full-gang idle-budget", d)
	}
	// CPU 10 survivors: 0.25 hr -> 900/10 = 90s >= 60s -> cap hold & bind to 90s.
	pCapCPU := def
	pCapCPU.IdleBudgetGPUHours = 0.25
	if d := ResolveHoldDecision(HoldDecisionInput{Policy: pCapCPU, IsSpot: true, IsGPU: false, Size: 11, Disrupted: 1, SurvivorHold: true}); d.CutMode != ModeSurvivorHold || d.HoldTimeout != 90*time.Second || d.BindTimeout != 90*time.Second {
		t.Fatalf("CPU idle budget cap = %+v, want 90s survivor-hold", d)
	}
}

func makeRunningPolicyRecord(size int, now time.Time) *Record {
	rec := NewRecord(makeTestSpec(size), DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "fp", false, now)
	for i := 0; i < size; i++ {
		Advance(rec, Event{
			Kind:   EventReport,
			Index:  i,
			Gen:    1,
			State:  MemberReady,
			PodUID: "u-" + string(rune('0'+i)),
			PodIP:  "10.0.0." + string(rune('1'+i)),
		}, now)
	}
	return rec
}

func advanceAllToCutting(t *testing.T, rec *Record, now time.Time) {
	t.Helper()
	for i := 0; i < rec.Size; i++ {
		if _, res := Advance(rec, Event{Kind: EventReport, Index: i, Gen: rec.Gen, State: MemberHeld}, now); !res.Accepted {
			t.Fatalf("held %d rejected: %+v", i, res)
		}
	}
	for i := 0; i < rec.Size; i++ {
		if _, res := Advance(rec, Event{Kind: EventReport, Index: i, Gen: rec.Gen, State: MemberAligned}, now); !res.Accepted {
			t.Fatalf("aligned %d rejected: %+v", i, res)
		}
	}
	if rec.Phase != PhaseCutting {
		t.Fatalf("expected PhaseCutting, got %s", rec.Phase)
	}
}

func TestPreemptedIndexesCapturedBeforeMarkAllVictimsAndForceUpgrade(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()

	t.Run("running_forced_full_gang", func(t *testing.T) {
		rec := makeRunningPolicyRecord(4, now)
		changed, res := Advance(rec, Event{Kind: EventCutRequest, Index: 2, Gen: 1, ForceFullGang: true, Reason: CutReasonSchedulerPreemption}, now)
		if !changed || !res.Accepted || rec.CutMode != ModeFullGang {
			t.Fatalf("unexpected cut: changed=%v res=%+v mode=%s", changed, res, rec.CutMode)
		}
		if !slices.Equal(rec.PreemptedIndexes, []int{2}) {
			t.Fatalf("PreemptedIndexes = %v, want [2]", rec.PreemptedIndexes)
		}
		// Induced survivor cut-request must not widen PreemptedIndexes.
		Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: rec.Gen, ForceFullGang: true, Reason: CutReasonKueueEviction}, now)
		if !slices.Equal(rec.PreemptedIndexes, []int{2}) {
			t.Fatalf("induced survivor modified PreemptedIndexes = %v, want [2]", rec.PreemptedIndexes)
		}
	})

	t.Run("quiescing_second_victim_and_root_state", func(t *testing.T) {
		rec := makeRunningPolicyRecord(4, now)
		Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: 1, Reason: CutReasonSpot}, now)
		if rec.CutMode != ModeSurvivorHold {
			t.Fatalf("expected survivor-hold, got %s", rec.CutMode)
		}
		Advance(rec, Event{Kind: EventCutRequest, Index: 3, Gen: rec.Gen, Reason: CutReasonSpot}, now)
		if rec.CutMode != ModeFullGang || !slices.Equal(rec.PreemptedIndexes, []int{1, 3}) {
			t.Fatalf("mode=%s PreemptedIndexes=%v, want full-gang [1 3]", rec.CutMode, rec.PreemptedIndexes)
		}

		recRoot := makeRunningPolicyRecord(4, now)
		Advance(recRoot, Event{Kind: EventCutRequest, Index: 2, Gen: 1, Reason: CutReasonSpot}, now)
		changed, _ := Advance(recRoot, Event{Kind: EventRootState, Root: RootState{Exists: true, Deleted: true}}, now)
		if !changed || recRoot.CutMode != ModeFullGang || !slices.Equal(recRoot.PreemptedIndexes, []int{2}) {
			t.Fatalf("root deleted: changed=%v mode=%s PreemptedIndexes=%v", changed, recRoot.CutMode, recRoot.PreemptedIndexes)
		}
	})

	t.Run("cutting_already_victim_force_upgrade", func(t *testing.T) {
		rec := makeRunningPolicyRecord(4, now)
		Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: 1, Reason: CutReasonSpot}, now)
		advanceAllToCutting(t, rec, now)
		// Non-forced repeat on existing victim stays in PhaseCutting survivor-hold.
		if changed, _ := Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: rec.Gen, Reason: CutReasonSpot}, now); changed || rec.Phase != PhaseCutting {
			t.Fatalf("non-forced repeat changed=%v phase=%s", changed, rec.Phase)
		}
		// Forced repeat on existing victim upgrades to PhaseEscalating and preserves [1].
		changed, res := Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: rec.Gen, ForceFullGang: true, Reason: CutReasonSchedulerPreemption}, now.Add(5*time.Second))
		if !changed || !res.Accepted || rec.Phase != PhaseEscalating || rec.CutMode != ModeFullGang {
			t.Fatalf("forced upgrade in cutting: changed=%v res=%+v phase=%s mode=%s", changed, res, rec.Phase, rec.CutMode)
		}
		if !slices.Equal(rec.PreemptedIndexes, []int{1}) {
			t.Fatalf("PreemptedIndexes = %v, want [1]", rec.PreemptedIndexes)
		}
	})

	t.Run("hold_m1_already_victim_force_upgrade_and_bind_timeout", func(t *testing.T) {
		rec := makeRunningPolicyRecord(4, now)
		Advance(rec, Event{
			Kind:        EventCutRequest,
			Index:       0,
			Gen:         1,
			Reason:      CutReasonSpot,
			HoldTimeout: 900 * time.Second,
			BindTimeout: 480 * time.Second,
		}, now)
		advanceAllToCutting(t, rec, now)
		Advance(rec, Event{Kind: EventReport, Index: 0, Gen: rec.Gen, State: MemberCommitted, SnapshotID: "s0"}, now.Add(10*time.Second))
		if rec.Phase != PhaseHoldM1 {
			t.Fatalf("expected PhaseHoldM1, got %s", rec.Phase)
		}
		if rec.BindDeadlineUnix != now.Add(490*time.Second).Unix() || rec.HoldDeadlineUnix != now.Add(910*time.Second).Unix() {
			t.Fatalf("deadlines bind=%d hold=%d", rec.BindDeadlineUnix, rec.HoldDeadlineUnix)
		}
		// Past bindTimeout with bound replacement stays in PhaseHoldM1.
		if changed, _ := Advance(rec, Event{Kind: EventTick, HoldReplacementUnbound: false}, now.Add(500*time.Second)); changed || rec.Phase != PhaseHoldM1 {
			t.Fatalf("bound replacement should stay in HoldM1: changed=%v phase=%s", changed, rec.Phase)
		}
		// Clone for ForceFullGang upgrade on already-victim member 0.
		recForce := rec.Clone()
		changed, res := Advance(recForce, Event{Kind: EventCutRequest, Index: 0, Gen: recForce.Gen, ForceFullGang: true, Reason: CutReasonEvictionAPI}, now.Add(500*time.Second))
		if !changed || !res.Accepted || recForce.Phase != PhaseEscalating || !slices.Equal(recForce.PreemptedIndexes, []int{0}) {
			t.Fatalf("forced upgrade in hold: changed=%v res=%+v phase=%s preempted=%v", changed, res, recForce.Phase, recForce.PreemptedIndexes)
		}
		// Past bindTimeout with unbound replacement escalates to PhaseEscalating.
		changed, res = Advance(rec, Event{Kind: EventTick, HoldReplacementUnbound: true}, now.Add(500*time.Second))
		if !changed || !res.Accepted || rec.Phase != PhaseEscalating || rec.BindDeadlineUnix != 0 {
			t.Fatalf("unbound bind timeout: changed=%v res=%+v phase=%s bindDL=%d", changed, res, rec.Phase, rec.BindDeadlineUnix)
		}
	})
}
