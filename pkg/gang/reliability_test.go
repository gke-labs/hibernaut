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
	"math"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestMachineSuspendedStalePodRebindRequiresReplaceDeadSlot(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	for _, st := range []MemberState{MemberStaged, MemberRestored} {
		rec := &Record{
			SchemaVersion: 1, ID: "g1", Namespace: "default", Size: 2, Gen: 2, Rev: 5,
			Phase: PhaseSuspended,
			Members: map[int]*MemberRecord{
				0: {Index: 0, PodUID: "live-u0", PodName: "p-0", PodIP: "10.0.0.1", State: st, SnapshotID: "s0", SnapshotGen: 2},
				1: {Index: 1, PodUID: "old-u1", PodName: "p-1", State: MemberCommitted, SnapshotID: "s1", SnapshotGen: 2},
			},
		}
		changed, res := Advance(rec, Event{
			Kind: EventReport, Index: 0, Gen: 2, PodUID: "stale-u0", PodName: "p-0-old", PodIP: "10.0.0.9",
			State: st, SnapshotID: "s0",
		}, now)
		if changed || res.Accepted || rec.Members[0].PodUID != "live-u0" {
			t.Fatalf("state=%s: expected stale rebind rejected, got changed=%v res=%+v uid=%s", st, changed, res, rec.Members[0].PodUID)
		}
		changed, res = Advance(rec, Event{
			Kind: EventReport, Index: 0, Gen: 2, PodUID: "new-u0", PodName: "p-0-new", PodIP: "10.0.0.2",
			State: st, SnapshotID: "s0", ReplaceDeadSlot: true,
		}, now)
		if !changed || !res.Accepted || rec.Members[0].PodUID != "new-u0" {
			t.Fatalf("state=%s: expected verified dead-slot rebind accepted, got changed=%v res=%+v uid=%s", st, changed, res, rec.Members[0].PodUID)
		}
	}
}

func TestMachineReversibleNCCLUnprotectedAndEvictedGenReset(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	rec := &Record{
		SchemaVersion: 1, ID: "g1", Namespace: "default", Size: 2, Gen: 2, Rev: 4,
		Phase: PhaseRunning, SurvivorHold: true, EvictedGen: 2, EvictedAtUnix: now.Add(-time.Minute).Unix(),
		Members: map[int]*MemberRecord{
			0: {Index: 0, PodUID: "u0", PodIP: "10.0.0.1", HasGPU: true, State: MemberReady},
			1: {Index: 1, PodUID: "u1", PodIP: "10.0.0.2", HasGPU: false, State: MemberReady},
		},
	}

	// Non-GPU member cannot mark gang unprotected or unalignable.
	changed, res := Advance(rec, Event{
		Kind: EventReport, Index: 1, Gen: 2, PodUID: "u1", PodIP: "10.0.0.2",
		HasGPU: false, State: MemberReady, NCCLUnprotected: ptr.To(true), NCCLUnalignable: true,
	}, now)
	if changed || !res.Accepted || rec.IsNCCLUnprotected() || rec.IsNCCLUnalignable() {
		t.Fatalf("expected non-GPU unprotected ignored, got changed=%v res=%+v", changed, res)
	}

	// GPU member marks gang unprotected; cut is declined without consuming rate limit or bumping gen.
	changed, res = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady, NCCLUnprotected: ptr.To(true),
	}, now)
	if !changed || !res.Accepted || res.NeedsFanOut || !rec.IsNCCLUnprotected() {
		t.Fatalf("expected GPU unprotected without fan-out, got changed=%v res=%+v", changed, res)
	}
	// Ordinary MemberReady with nil NCCLUnprotected preserves unprotected flag.
	_, _ = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady,
	}, now)
	if !rec.IsNCCLUnprotected() {
		t.Fatal("expected nil NCCLUnprotected to preserve unprotected state")
	}
	changed, res = Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 2, Reason: CutReasonSpot}, now)
	if changed || !res.Degraded || !strings.Contains(res.Reason, ReasonNCCLNotIntercepted) || len(rec.CutStartsUnix) != 0 || rec.Gen != 2 {
		t.Fatalf("expected cut declined while unprotected, got changed=%v res=%+v gen=%d cuts=%d", changed, res, rec.Gen, len(rec.CutStartsUnix))
	}

	// Cause upgrade (NotIntercepted -> Unalignable) persists while already unprotected,
	// resists downgrade from an older (true, false) report, and changes healthy peer refusal text.
	changed, res = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady, NCCLUnprotected: ptr.To(true), NCCLUnalignable: true,
	}, now)
	if !changed || !res.Accepted || res.NeedsFanOut || !rec.IsNCCLUnalignable() {
		t.Fatalf("expected cause upgrade to unalignable, got changed=%v res=%+v unalign=%v", changed, res, rec.IsNCCLUnalignable())
	}
	changed, res = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady, NCCLUnprotected: ptr.To(true), NCCLUnalignable: false,
	}, now)
	if changed || !res.Accepted || !rec.IsNCCLUnalignable() {
		t.Fatalf("expected unalignable cause not downgraded, got changed=%v res=%+v", changed, res)
	}
	changed, res = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady,
	}, now)
	if changed || !res.Accepted || !rec.IsNCCLUnalignable() {
		t.Fatalf("expected nil NCCLUnprotected to preserve unalignable, got changed=%v res=%+v", changed, res)
	}
	changed, res = Advance(rec, Event{Kind: EventCutRequest, Index: 1, Gen: 2, Reason: CutReasonSpot}, now)
	if changed || !res.Degraded || !strings.Contains(res.Reason, ReasonNCCLUnalignable) ||
		strings.Contains(res.Reason, "no NCCL calls intercepted") || len(rec.CutStartsUnix) != 0 || rec.Gen != 2 {
		t.Fatalf("expected healthy peer cut declined with %s, got changed=%v res=%+v", ReasonNCCLUnalignable, changed, res)
	}

	// Verify !HasGPU, advanceAdmit, PodUID rebind, and resetToForming clear NCCLUnalignable.
	noGPU := rec.Clone()
	if ch, _ := Advance(noGPU, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: false, State: MemberReady,
	}, now); !ch || noGPU.Members[0].NCCLUnprotected || noGPU.Members[0].NCCLUnalignable {
		t.Fatalf("expected !HasGPU to clear unalignable, ch=%v m=%+v", ch, noGPU.Members[0])
	}
	admitRec := rec.Clone()
	admitRec.Phase = PhaseForming
	if ch, _ := Advance(admitRec, Event{
		Kind: EventAdmit, Index: 0, PodUID: "u0-new", PodName: "p0-new", HasGPU: true,
	}, now); !ch || admitRec.Members[0].NCCLUnprotected || admitRec.Members[0].NCCLUnalignable {
		t.Fatalf("expected advanceAdmit replacement to clear unalignable, ch=%v m=%+v", ch, admitRec.Members[0])
	}
	rebindRec := rec.Clone()
	rebindRec.Phase = PhaseForming
	if ch, _ := Advance(rebindRec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0-rebind", PodIP: "10.0.0.9",
		HasGPU: true, State: MemberReady,
	}, now); !ch || rebindRec.Members[0].NCCLUnprotected || rebindRec.Members[0].NCCLUnalignable {
		t.Fatalf("expected MemberReady PodUID change to clear unalignable, ch=%v m=%+v", ch, rebindRec.Members[0])
	}
	resetRec := rec.Clone()
	resetToForming(resetRec, "test-reset", now, DefaultFormingTimeout)
	if resetRec.IsNCCLUnprotected() || resetRec.IsNCCLUnalignable() || resetRec.Members[0].NCCLUnalignable {
		t.Fatalf("expected resetToForming to clear unalignable, m=%+v", resetRec.Members[0])
	}

	// Clean intercepted NCCL call clears both unprotected and unalignable; subsequent cut succeeds and resets EvictedGen.
	changed, res = Advance(rec, Event{
		Kind: EventReport, Index: 0, Gen: 2, PodUID: "u0", PodIP: "10.0.0.1",
		HasGPU: true, State: MemberReady, NCCLUnprotected: ptr.To(false), NCCLUnalignable: true,
	}, now)
	if !changed || !res.Accepted || rec.IsNCCLUnprotected() || rec.IsNCCLUnalignable() || rec.Members[0].NCCLUnalignable {
		t.Fatalf("expected recovery to clear unprotected and unalignable, got changed=%v res=%+v", changed, res)
	}
	changed, res = Advance(rec, Event{Kind: EventCutRequest, Index: 0, Gen: 2, Reason: CutReasonSpot}, now)
	if !changed || !res.Accepted || rec.Phase != PhaseQuiescing || rec.EvictedGen != 0 || rec.EvictedAtUnix != 0 {
		t.Fatalf("expected cut accepted and EvictedGen cleared, got changed=%v res=%+v phase=%s evictedGen=%d", changed, res, rec.Phase, rec.EvictedGen)
	}
}

func TestZeroWorkerRayLoopbackRewriteAndGhostLimit(t *testing.T) {
	if RayZeroWorkerLoopbackIP != "127.0.0.2" {
		t.Fatalf("RayZeroWorkerLoopbackIP = %q, want 127.0.0.2", RayZeroWorkerLoopbackIP)
	}
	got, err := RewriteRayStartLoopbackHead("ulimit -n 65536; ray start --head --node-ip-address=$MY_POD_IP --block")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "--node-ip-address=127.0.0.2") || !strings.Contains(got, "--dashboard-host=0.0.0.0") {
		t.Fatalf("unexpected rewritten command: %q", got)
	}
	// Idempotent when already set to 127.0.0.2 and 0.0.0.0.
	got2, err := RewriteRayStartLoopbackHead(got)
	if err != nil || got2 != got {
		t.Fatalf("expected idempotent rewrite, got %q err=%v", got2, err)
	}
	for _, allowed := range []string{
		"ray start --head --node-ip-address=$(MY_POD_IP) --block",
		"ray start --head --node-ip-address=${MY_POD_IP} --block",
		"ray start --head --node-ip-address=127.0.0.1 --block",
		"ray start --head --node-ip-address 127.0.0.1 --block",
		"ray start --head --node-ip-address=127.0.0.2 --block",
		"ray start --head --node-ip-address=localhost --block",
	} {
		rw, rwErr := RewriteRayStartLoopbackHead(allowed)
		if rwErr != nil || !strings.Contains(rw, "--node-ip-address=127.0.0.2") || strings.Contains(rw, "127.0.0.1") || strings.Contains(rw, "localhost") {
			t.Fatalf("RewriteRayStartLoopbackHead(%q) = %q, err=%v; want --node-ip-address=127.0.0.2", allowed, rw, rwErr)
		}
	}
	// Conflicting dashboard-host or node-ip-address rejected.
	if _, err := RewriteRayStartLoopbackHead("ray start --head --dashboard-host=127.0.0.1"); err == nil {
		t.Fatal("expected conflicting --dashboard-host=127.0.0.1 rejected")
	}
	if _, err := RewriteRayStartLoopbackHead("ray start --head --dashboard-host=127.0.0.2"); err == nil {
		t.Fatal("expected conflicting --dashboard-host=127.0.0.2 rejected")
	}
	if _, err := RewriteRayStartLoopbackHead("ray start --head --node-ip-address=10.1.2.3"); err == nil {
		t.Fatal("expected conflicting --node-ip-address rejected")
	}
	if err := ValidateRayZeroWorkerHeadStartArgs(&corev1.Container{
		Args: []string{"ray start --head --node-ip-address=127.0.0.1 --block"},
		Env:  []corev1.EnvVar{{Name: RayGenStartCmdEnvName, Value: "ray start --head --node-ip-address=localhost --block"}},
	}); err != nil {
		t.Fatalf("expected ValidateRayZeroWorkerHeadStartArgs to accept loopback placeholders, got %v", err)
	}
	if err := ValidateRayZeroWorkerHeadStartArgs(&corev1.Container{
		Args: []string{"ray start --head --node-ip-address=10.1.2.3 --block"},
	}); err == nil {
		t.Fatal("expected ValidateRayZeroWorkerHeadStartArgs to reject 10.1.2.3")
	}

	// GhostLimit clamping and malformed rejection.
	if lim, clamped := ClampRayGhostLimitBytes(1024); lim != uint32(MinRayGhostLimitBytes) || clamped {
		t.Fatalf("expected 512 MiB floor, got lim=%d clamped=%v", lim, clamped)
	}
	if lim, clamped := ClampRayGhostLimitBytes(640 << 20); lim != 640<<20 || clamped {
		t.Fatalf("expected 640 MiB, got lim=%d clamped=%v", lim, clamped)
	}
	if lim, clamped := ClampRayGhostLimitBytes(5 << 30); lim != math.MaxUint32 || !clamped {
		t.Fatalf("expected uint32 clamp, got lim=%d clamped=%v", lim, clamped)
	}
	for _, bad := range []string{"", "0", "-1", "abc", "640Mi", "1.5", "99999999999999999999999"} {
		if _, err := ParseRayObjectStoreMemory(bad); err == nil {
			t.Fatalf("expected ParseRayObjectStoreMemory(%q) to fail", bad)
		}
	}

	// 0-worker RayCluster inspects to size=1; malformed object-store-memory is declined.
	rc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata":   map[string]interface{}{"name": "solo", "namespace": "default", "uid": "rc-solo"},
		"spec": map[string]interface{}{
			"headGroupSpec": map[string]interface{}{
				"rayStartParams": map[string]interface{}{"object-store-memory": "671088640"},
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{"labels": map[string]interface{}{rayDefaultEnabledLabel: "true"}},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{"name": "ray-head", "image": "example.invalid/ray:1"}},
					},
				},
			},
			"workerGroupSpecs": []interface{}{},
		},
	}}
	layout, dec := InspectZeroWorkerRayCluster(rc, rayDefaultEnabledLabel)
	if dec != nil || layout == nil || layout.Size != 1 || len(layout.Groups) != 1 {
		t.Fatalf("expected valid size=1 layout, got layout=%+v dec=%+v", layout, dec)
	}
	for _, ip := range []string{"", "$MY_POD_IP", "$(MY_POD_IP)", "${MY_POD_IP}", "127.0.0.1", "127.0.0.2", "localhost"} {
		_ = unstructured.SetNestedField(rc.Object, ip, "spec", "headGroupSpec", "rayStartParams", "node-ip-address")
		if l, d := InspectZeroWorkerRayCluster(rc, rayDefaultEnabledLabel); d != nil || l == nil || l.Size != 1 {
			t.Fatalf("expected 0-worker rayStartParams.node-ip-address=%q accepted, got layout=%+v dec=%+v", ip, l, d)
		}
	}
	_ = unstructured.SetNestedField(rc.Object, "10.1.2.3", "spec", "headGroupSpec", "rayStartParams", "node-ip-address")
	if l, d := InspectZeroWorkerRayCluster(rc, rayDefaultEnabledLabel); l != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected 0-worker rayStartParams.node-ip-address=10.1.2.3 declined, got layout=%+v dec=%+v", l, d)
	}
	unstructured.RemoveNestedField(rc.Object, "spec", "headGroupSpec", "rayStartParams", "node-ip-address")
	_ = unstructured.SetNestedField(rc.Object, "not-a-number", "spec", "headGroupSpec", "rayStartParams", "object-store-memory")
	if layout, dec := InspectZeroWorkerRayCluster(rc, rayDefaultEnabledLabel); layout != nil || dec == nil || dec.Reason != ReasonConfigConflict {
		t.Fatalf("expected malformed object-store-memory declined, got layout=%+v dec=%+v", layout, dec)
	}
}
