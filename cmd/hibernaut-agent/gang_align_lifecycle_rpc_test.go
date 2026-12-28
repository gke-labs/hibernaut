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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

func makeTestAlignState(t *testing.T, uid string, gen uint64, gateMode string, hasGPU, allowSilent bool) (*corev1.Pod, *gangPodState) {
	t.Helper()
	pod := makeAgentTestGangPod("train-0")
	pod.UID = k8stypes.UID(uid)
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	st.hasGPU = hasGPU
	st.directive = &gang.Directive{
		V:              gang.DirectiveVersion,
		Gang:           ident.id,
		Gen:            gen,
		Rev:            1,
		Phase:          gang.PhaseQuiescing,
		Gate:           gateMode,
		Target:         10,
		AllowSilentGPU: allowSilent,
	}
	return pod, st
}

func makeIdleGateStatus(pid int, step uint64, waiting uint32, extraFlags uint32) gate.Status {
	return gate.Status{
		Magic:    gate.StatusMagic,
		Version:  gate.StatusVersion,
		PID:      uint32(pid),
		Entered:  step,
		Issued:   step,
		SyncedAt: step,
		Waiting:  waiting,
		Flags:    gang.GateFlagNCCLSeen | extraFlags,
	}
}

func writeFakeRayProcPID(t *testing.T, procRoot string, pid int, withMappedGate bool) {
	t.Helper()
	dir := filepath.Join(procRoot, fmt.Sprintf("%d", pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "environ"), []byte("LD_PRELOAD="+gang.GateLibPath+"\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte("python\x00"), 0o600); err != nil {
		t.Fatal(err)
	}
	if withMappedGate {
		mfDir := filepath.Join(dir, "map_files")
		if err := os.MkdirAll(mfDir, 0o755); err != nil {
			t.Fatal(err)
		}
		const rng = "7f0000000000-7f0000001000"
		if err := os.WriteFile(filepath.Join(mfDir, rng), []byte("fake-gate-library-bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
		mapsLine := fmt.Sprintf("%s r-xp 00000000 00:00 1 /opt/%s\n", rng, gang.GateLibName)
		if err := os.WriteFile(filepath.Join(dir, "maps"), []byte(mapsLine), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGangCompleteGateScansAndAlignRetry(t *testing.T) {
	eightPIDs := []int{101, 102, 103, 104, 105, 106, 107, 108}
	sevenPIDs := eightPIDs[:7]

	t.Run("hold_incomplete_7_of_8_expires_member_failed", func(t *testing.T) {
		_, st := makeTestAlignState(t, "u-hold-inc", 2, gang.GateHold, true, true)
		var reqs []gang.ReportRequest
		mgr := &gangManager{
			agent:             &HibernautAgent{log: logr.Discard()},
			rayEnabled:        true,
			podsRootFD:        -1,
			holdSampleTimeout: 50 * time.Millisecond,
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				return sevenPIDs, true
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				return makeIdleGateStatus(pid, 10, 1, 0), true, nil
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				reqs = append(reqs, req)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		mgr.runAlignHold(context.Background(), st, 2)
		if len(reqs) != 1 || reqs[0].State != gang.MemberFailed || !strings.Contains(reqs[0].Detail, "incomplete") {
			t.Fatalf("expected MemberFailed on persistent incomplete Hold, got %+v", reqs)
		}
	})

	t.Run("hold_transient_incomplete_recovers", func(t *testing.T) {
		_, st := makeTestAlignState(t, "u-hold-rec", 2, gang.GateHold, true, false)
		var polls atomic.Int32
		var reqs []gang.ReportRequest
		mgr := &gangManager{
			agent:             &HibernautAgent{log: logr.Discard()},
			podsRootFD:        -1,
			holdSampleTimeout: time.Second,
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				if polls.Add(1) <= 2 {
					return sevenPIDs, true
				}
				return eightPIDs, false
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				return makeIdleGateStatus(pid, 10, 1, 0), true, nil
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				reqs = append(reqs, req)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		mgr.runAlignHold(context.Background(), st, 2)
		if len(reqs) != 1 || reqs[0].State != gang.MemberHeld || reqs[0].Counters.Ranks != 8 {
			t.Fatalf("expected MemberHeld with 8 ranks, got %+v", reqs)
		}
		if polls.Load() < 4 {
			t.Fatalf("expected at least 4 polls (2 incomplete + 2 stable complete), got %d", polls.Load())
		}
		if st.lastAlignGen != 2 || st.lastAlignRanks != 8 || st.lastAlignSilentVerified {
			t.Fatalf("unexpected align state: gen=%d ranks=%d silent=%v", st.lastAlignGen, st.lastAlignRanks, st.lastAlignSilentVerified)
		}
	})

	t.Run("target_incomplete_7_of_8_recovers", func(t *testing.T) {
		_, st := makeTestAlignState(t, "u-tgt-rec", 2, gang.GateTarget, true, false)
		var polls atomic.Int32
		var reqs []gang.ReportRequest
		mgr := &gangManager{
			agent:      &HibernautAgent{log: logr.Discard()},
			podsRootFD: -1,
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				if polls.Add(1) <= 2 {
					return sevenPIDs, true
				}
				return eightPIDs, false
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				return makeIdleGateStatus(pid, 10, 1, 0), true, nil
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				reqs = append(reqs, req)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		mgr.runAlignTarget(ctx, st, 2, 10)
		if len(reqs) != 1 || reqs[0].State != gang.MemberAligned || reqs[0].Counters.Ranks != 8 {
			t.Fatalf("expected MemberAligned with 8 ranks, got %+v", reqs)
		}
	})

	t.Run("target_rejects_shrinking_ranks_for_same_gen", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			alignGen  uint64
			pids      []int
			wantCount int
		}{
			{name: "same_gen_7_of_8_blocked", alignGen: 2, pids: sevenPIDs, wantCount: 0},
			{name: "same_gen_0_of_8_silent_blocked", alignGen: 2, pids: nil, wantCount: 0},
			{name: "stale_gen_7_allowed", alignGen: 1, pids: sevenPIDs, wantCount: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, st := makeTestAlignState(t, "u-"+tc.name, 2, gang.GateTarget, true, tc.pids == nil)
				st.lastAlignGen = tc.alignGen
				st.lastAlignRanks = 8
				var reqs []gang.ReportRequest
				mgr := &gangManager{
					agent:               &HibernautAgent{log: logr.Discard()},
					rayEnabled:          true,
					podsRootFD:          -1,
					containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return tc.pids },
					readGateStatusFn: func(pid int) (gate.Status, bool, error) {
						return makeIdleGateStatus(pid, 10, 1, 0), true, nil
					},
					reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						reqs = append(reqs, req)
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					},
				}
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				defer cancel()
				mgr.runAlignTarget(ctx, st, 2, 10)
				if len(reqs) != tc.wantCount {
					t.Fatalf("reports = %d, want %d (%+v)", len(reqs), tc.wantCount, reqs)
				}
			})
		}
	})

	t.Run("abnormal_flag_beats_incomplete", func(t *testing.T) {
		for _, isTarget := range []bool{false, true} {
			gateMode := gang.GateHold
			wantState := gang.MemberHeld
			if isTarget {
				gateMode = gang.GateTarget
				wantState = gang.MemberAligned
			}
			_, st := makeTestAlignState(t, fmt.Sprintf("u-abn-%v", isTarget), 2, gateMode, true, false)
			var scans atomic.Int32
			var reqs []gang.ReportRequest
			mgr := &gangManager{
				agent:      &HibernautAgent{log: logr.Discard()},
				podsRootFD: -1,
				containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
					scans.Add(1)
					return []int{101, 102}, true
				},
				readGateStatusFn: func(pid int) (gate.Status, bool, error) {
					if pid == 101 {
						return makeIdleGateStatus(101, 10, 0, gang.GateFlagMultiProvider), true, nil
					}
					return gate.Status{}, true, fmt.Errorf("%w: bad", errUntrustedGateFile)
				},
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reqs = append(reqs, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			if isTarget {
				mgr.runAlignTarget(context.Background(), st, 2, 10)
			} else {
				mgr.runAlignHold(context.Background(), st, 2)
			}
			if scans.Load() != 1 || len(reqs) != 1 || reqs[0].State != wantState || reqs[0].Counters.Flags&gang.GateFlagMultiProvider == 0 {
				t.Fatalf("isTarget=%v: scans=%d reqs=%+v", isTarget, scans.Load(), reqs)
			}
		}
	})

	t.Run("untrusted_and_deterministic_mapped_errors_fail_fast", func(t *testing.T) {
		for _, rErr := range []error{
			fmt.Errorf("%w: mismatch", errUntrustedGateFile),
			gate.MarkDeterministicError(errors.New("bad elf")),
		} {
			for _, isTarget := range []bool{false, true} {
				gateMode := gang.GateHold
				if isTarget {
					gateMode = gang.GateTarget
				}
				_, st := makeTestAlignState(t, "u-det", 2, gateMode, true, false)
				var scans atomic.Int32
				var reqs []gang.ReportRequest
				mgr := &gangManager{
					agent:             &HibernautAgent{log: logr.Discard()},
					podsRootFD:        -1,
					holdSampleTimeout: 5 * time.Second,
					containerHostPIDsFn: func(context.Context, *corev1.Pod) []int {
						scans.Add(1)
						return []int{101}
					},
					readGateStatusFn: func(int) (gate.Status, bool, error) {
						return gate.Status{}, true, rErr
					},
					reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						reqs = append(reqs, req)
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					},
				}
				start := time.Now()
				if isTarget {
					mgr.runAlignTarget(context.Background(), st, 2, 10)
				} else {
					mgr.runAlignHold(context.Background(), st, 2)
				}
				if time.Since(start) > 500*time.Millisecond || scans.Load() != 1 || len(reqs) != 1 || reqs[0].State != gang.MemberFailed {
					t.Fatalf("err=%v isTarget=%v: scans=%d reqs=%+v", rErr, isTarget, scans.Load(), reqs)
				}
			}
		}
	})

	t.Run("wait_gate_unparked_and_all_ranks_held_reject_incomplete", func(t *testing.T) {
		pod, st := makeTestAlignState(t, "u-unpark", 2, gang.GateHold, true, false)
		st.netns = openTestDummyNetNS(t)
		st.cmdPage = openTestCmdPage(t)
		st.plugged = true
		st.pluggedGen = 2
		st.lastAlignRanks = 1
		st.directive.Phase = gang.PhaseCutting

		var incomplete atomic.Bool
		incomplete.Store(true)
		mgr := &gangManager{
			agent:      &HibernautAgent{log: logr.Discard()},
			podsRootFD: -1,
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				return []int{101}, incomplete.Load()
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				return makeIdleGateStatus(pid, 10, 0, 0), true, nil
			},
		}
		if err := mgr.waitGateUnparked(context.Background(), st, 25*time.Millisecond, true); err == nil {
			t.Fatal("expected waitGateUnparked timeout on incomplete scan")
		}
		sess := &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 2}
		if sess.allRanksStillGateHeld(context.Background()) {
			t.Fatal("expected allRanksStillGateHeld=false on incomplete scan")
		}
		incomplete.Store(false)
		if err := mgr.waitGateUnparked(context.Background(), st, 50*time.Millisecond, true); err != nil {
			t.Fatalf("expected waitGateUnparked nil on complete scan, got %v", err)
		}
		if !sess.allRanksStillGateHeld(context.Background()) {
			t.Fatal("expected allRanksStillGateHeld=true on complete scan")
		}
	})

	t.Run("cpu_and_silent_gpu_controls", func(t *testing.T) {
		origSettle := silentGPUSettleDelay
		origRayProc := rayProcRootFn
		silentGPUSettleDelay = 10 * time.Millisecond
		procRoot := t.TempDir()
		writeFakeRayProcPID(t, procRoot, 501, false)
		rayProcRootFn = func() string { return procRoot }
		t.Cleanup(func() {
			silentGPUSettleDelay = origSettle
			rayProcRootFn = origRayProc
		})

		// CPU control: no PID scan required.
		_, cpuSt := makeTestAlignState(t, "u-cpu", 2, gang.GateHold, false, false)
		var cpuReqs []gang.ReportRequest
		cpuMgr := &gangManager{
			agent:      &HibernautAgent{log: logr.Discard()},
			podsRootFD: -1,
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				cpuReqs = append(cpuReqs, req)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		cpuMgr.runAlignHold(context.Background(), cpuSt, 2)
		if len(cpuReqs) != 1 || cpuReqs[0].State != gang.MemberHeld {
			t.Fatalf("CPU hold: unexpected %+v", cpuReqs)
		}

		// Silent GPU control (complete -> verified; incomplete -> MemberFailed).
		for _, incomp := range []bool{false, true} {
			_, sSt := makeTestAlignState(t, fmt.Sprintf("u-sil-%v", incomp), 2, gang.GateHold, true, true)
			var reqs []gang.ReportRequest
			sMgr := &gangManager{
				agent:             &HibernautAgent{log: logr.Discard()},
				rayEnabled:        true,
				podsRootFD:        -1,
				holdSampleTimeout: 80 * time.Millisecond,
				containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
					return []int{501}, incomp
				},
				filterCUDAPIDs: func(context.Context, []int) ([]int, error) { return nil, nil },
				readGateStatusFn: func(int) (gate.Status, bool, error) {
					return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion}, true, nil
				},
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reqs = append(reqs, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			sMgr.runAlignHold(context.Background(), sSt, 2)
			if incomp {
				if len(reqs) != 1 || reqs[0].State != gang.MemberFailed || sSt.lastAlignSilentVerified {
					t.Fatalf("incomplete silent GPU: reqs=%+v silent=%v", reqs, sSt.lastAlignSilentVerified)
				}
			} else {
				if len(reqs) != 1 || reqs[0].State != gang.MemberHeld || reqs[0].Counters.Flags&gang.GateFlagSilentGPUVerified == 0 ||
					sSt.lastAlignGen != 2 || sSt.lastAlignRanks != 0 || !sSt.lastAlignSilentVerified {
					t.Fatalf("complete silent GPU: reqs=%+v gen=%d ranks=%d silent=%v",
						reqs, sSt.lastAlignGen, sSt.lastAlignRanks, sSt.lastAlignSilentVerified)
				}
			}
		}
	})

	t.Run("report_align_with_retry_burst_terminal_and_superseded", func(t *testing.T) {
		for _, isTarget := range []bool{false, true} {
			gateMode := gang.GateHold
			if isTarget {
				gateMode = gang.GateTarget
			}
			_, st := makeTestAlignState(t, fmt.Sprintf("u-retry-%v", isTarget), 2, gateMode, false, false)
			var calls atomic.Int32
			mgr := &gangManager{
				agent:              &HibernautAgent{log: logr.Discard()},
				podsRootFD:         -1,
				directiveRetryBase: 5 * time.Millisecond,
				reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
					if calls.Add(1) <= 2 {
						return gang.RPCResponse{Error: "busy"}, http.StatusServiceUnavailable, errors.New("503")
					}
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			if isTarget {
				mgr.runAlignTarget(context.Background(), st, 2, 10)
			} else {
				mgr.runAlignHold(context.Background(), st, 2)
			}
			if calls.Load() != 3 {
				t.Fatalf("isTarget=%v: expected 3 calls after 2x503, got %d", isTarget, calls.Load())
			}
		}

		for _, code := range []int{http.StatusBadRequest, http.StatusConflict} {
			_, st := makeTestAlignState(t, fmt.Sprintf("u-term-%d", code), 2, gang.GateHold, false, false)
			var calls atomic.Int32
			mgr := &gangManager{
				agent:              &HibernautAgent{log: logr.Discard()},
				podsRootFD:         -1,
				directiveRetryBase: 5 * time.Millisecond,
				reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
					calls.Add(1)
					return gang.RPCResponse{Error: "terminal"}, code, errors.New("terminal")
				},
			}
			mgr.runAlignHold(context.Background(), st, 2)
			if calls.Load() != 1 {
				t.Fatalf("code=%d: expected 1 call, got %d", code, calls.Load())
			}
		}

		// Directive advancing during backoff sleep wakes and stops retry.
		origBase := gangRestoreReportBaseDelay
		gangRestoreReportBaseDelay = 2 * time.Second
		t.Cleanup(func() { gangRestoreReportBaseDelay = origBase })
		_, st := makeTestAlignState(t, "u-sup", 2, gang.GateHold, false, false)
		first := make(chan struct{}, 1)
		var calls atomic.Int32
		mgr := &gangManager{
			agent:      &HibernautAgent{log: logr.Discard()},
			podsRootFD: -1,
			reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
				if calls.Add(1) == 1 {
					first <- struct{}{}
				}
				return gang.RPCResponse{Error: "busy"}, http.StatusServiceUnavailable, errors.New("503")
			},
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			mgr.runAlignHold(context.Background(), st, 2)
		}()
		<-first
		time.Sleep(15 * time.Millisecond)
		st.mu.Lock()
		st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseQuiescing, Gate: gang.GateTarget}
		st.broadcastLocked()
		st.mu.Unlock()
		select {
		case <-done:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("reportAlignWithRetry did not stop promptly when directive advanced")
		}
		if calls.Load() != 1 {
			t.Fatalf("expected 1 call after directive advance, got %d", calls.Load())
		}
	})
}

func TestGangCaptureSilentGPUGenerationGating(t *testing.T) {
	origRayProc := rayProcRootFn
	procRoot := t.TempDir()
	writeFakeRayProcPID(t, procRoot, 501, true)
	rayProcRootFn = func() string { return procRoot }
	t.Cleanup(func() { rayProcRootFn = origRayProc })

	for _, tc := range []struct {
		name       string
		alignGen   uint64
		verified   bool
		activeRank bool
		incomplete bool
		wantSilent bool
	}{
		{name: "stale_gen_active_rank", alignGen: 0, activeRank: true, wantSilent: false},
		{name: "stale_gen_incomplete_scan", alignGen: 0, incomplete: true, wantSilent: false},
		{name: "stale_gen_complete_zero_verified", alignGen: 0, wantSilent: true},
		{name: "same_gen_unverified_zero", alignGen: 2, verified: false, wantSilent: false},
		{name: "same_gen_verified_zero", alignGen: 2, verified: true, wantSilent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, st := makeTestAlignState(t, "u-cap-"+tc.name, 2, gang.GateHold, true, true)
			st.netns = openTestDummyNetNS(t)
			st.cmdPage = openTestCmdPage(t)
			st.podIP = netip.MustParseAddr("10.1.0.1")
			st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
			st.lastAlignGen = tc.alignGen
			st.lastAlignRanks = 0
			st.lastAlignSilentVerified = tc.verified
			dir := &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 3, Phase: gang.PhaseCutting, Gate: gang.GateHold, Capture: true, AllowSilentGPU: true}
			st.directive = dir

			mgr := &gangManager{
				agent:          &HibernautAgent{log: logr.Discard()},
				rayEnabled:     true,
				podsRootFD:     -1,
				statusReader:   gate.NewStatusReaderForTest(procRoot, gang.GateLibName),
				readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
				applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
				listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
					return nil, nil
				},
				containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
					return []int{501}, tc.incomplete
				},
				filterCUDAPIDs: func(context.Context, []int) ([]int, error) { return nil, nil },
				readGateStatusFn: func(pid int) (gate.Status, bool, error) {
					if tc.activeRank {
						return makeIdleGateStatus(pid, 10, 1, 0), true, nil
					}
					return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion}, true, nil
				},
			}
			sess := &gangCutSession{mgr: mgr, st: st, pod: pod}
			if err := sess.plugAndBuildManifest(context.Background(), dir); err != nil {
				t.Fatalf("plugAndBuildManifest: %v", err)
			}
			if sess.manifest.SilentGPU != tc.wantSilent {
				t.Fatalf("manifest.SilentGPU = %v, want %v", sess.manifest.SilentGPU, tc.wantSilent)
			}
		})
	}
}

func TestGangPodLifecycleListerSweepCloseAndPodsRootRace(t *testing.T) {
	t.Run("reconcile_pod_uses_lister_and_prevents_resurrection", func(t *testing.T) {
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		a := &HibernautAgent{
			podLister: corelisters.NewPodLister(indexer),
			log:       logr.Discard(),
		}
		mgr := &gangManager{
			agent:             a,
			podsRootFD:        -1,
			pods:              make(map[string]*gangPodState),
			ensureDataplaneFn: func(context.Context, *gangPodState, *corev1.Pod, bool) error { return errors.New("stop") },
		}

		stale := makeAgentTestGangPod("train-0")
		stale.UID = "u-1"
		stale.ResourceVersion = "1"

		// Missing from lister -> skipped (no resurrection after delete).
		mgr.reconcilePod(context.Background(), stale)
		if len(mgr.pods) != 0 {
			t.Fatalf("expected missing pod skipped, got %d", len(mgr.pods))
		}

		// Different UID in lister -> skipped.
		other := stale.DeepCopy()
		other.UID = "u-2"
		_ = indexer.Add(other)
		mgr.reconcilePod(context.Background(), stale)
		if len(mgr.pods) != 0 {
			t.Fatalf("expected different-UID pod skipped, got %d", len(mgr.pods))
		}

		// Terminal phases -> skipped.
		for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
			term := stale.DeepCopy()
			term.Status.Phase = phase
			_ = indexer.Update(term)
			mgr.reconcilePod(context.Background(), stale)
			if len(mgr.pods) != 0 {
				t.Fatalf("expected terminal phase %s skipped, got %d", phase, len(mgr.pods))
			}
		}

		// Latest non-terminal pod with same UID -> stored and terminating observed.
		latest := stale.DeepCopy()
		latest.ResourceVersion = "9"
		now := metav1.Now()
		latest.DeletionTimestamp = &now
		_ = indexer.Update(latest)
		mgr.reconcilePod(context.Background(), stale)
		st := mgr.pods["u-1"]
		if st == nil || st.pod.ResourceVersion != "9" || !st.terminating {
			t.Fatalf("expected latest pod stored and terminating, got %+v", st)
		}

		// Delete from lister + onPodDelete, then stale reconcilePod cannot resurrect.
		_ = indexer.Delete(latest)
		mgr.onPodDelete(latest)
		mgr.reconcilePod(context.Background(), stale)
		if len(mgr.pods) != 0 {
			t.Fatalf("expected no resurrection after onPodDelete, got %d", len(mgr.pods))
		}
	})

	t.Run("sweep_missing_pods_and_closed_fence", func(t *testing.T) {
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		a := &HibernautAgent{
			podLister:         corelisters.NewPodLister(indexer),
			podInformerSynced: func() bool { return true },
			log:               logr.Discard(),
		}
		mgr := &gangManager{
			agent:         a,
			podsRootFD:    -1,
			pods:          make(map[string]*gangPodState),
			rollbackUntil: map[string]time.Time{"u-gone": time.Now().Add(time.Minute)},
			preemptNotify: map[preemptNotifyKey]preemptNotifyState{
				{uid: "u-gone", gen: 1, phase: gang.PhaseRunning}: {acked: true},
			},
		}
		add := func(name, uid string) (*corev1.Pod, *gangPodState, *dataplane.NetNS) {
			p := makeAgentTestGangPod(name)
			p.UID = k8stypes.UID(uid)
			ident, _ := parsePodGangIdentity(p)
			st, err := newGangPodState(p, ident)
			if err != nil {
				t.Fatal(err)
			}
			ns := openTestDummyNetNS(t)
			st.netns = ns
			mgr.pods[uid] = st
			return p, st, ns
		}
		_, _, goneNS := add("gone-0", "u-gone")
		_, _, seenNS := add("seen-0", "u-seen")
		_, refSt, refNS := add("ref-0", "u-ref")
		refSt.captureRefs = 1
		listerPod, _, listerNS := add("lister-0", "u-lister")
		listerPod.Status.Phase = corev1.PodRunning
		_ = indexer.Add(listerPod)

		mgr.sweepMissingPods(map[string]struct{}{"u-seen": {}})
		if _, ok := mgr.pods["u-gone"]; ok || goneNS.FD() != -1 {
			t.Fatalf("expected u-gone swept and netns closed (fd=%d)", goneNS.FD())
		}
		if len(mgr.rollbackUntil) != 0 || len(mgr.preemptNotify) != 0 {
			t.Fatalf("expected u-gone rollback/preempt state cleared")
		}
		if mgr.pods["u-seen"] == nil || seenNS.FD() < 0 ||
			mgr.pods["u-ref"] == nil || refNS.FD() < 0 ||
			mgr.pods["u-lister"] == nil || listerNS.FD() < 0 {
			t.Fatal("expected u-seen, u-ref, and u-lister retained with open netns")
		}

		mgr.close()
		refSt.releaseCaptureRef()
		if _, err := mgr.getOrCreateState(listerPod); err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("expected closed error from getOrCreateState, got %v", err)
		}
		if len(mgr.pods) != 0 {
			t.Fatalf("expected empty pods after close, got %d", len(mgr.pods))
		}
	})

	t.Run("concurrent_open_cmd_page_and_close_race_free", func(t *testing.T) {
		for i := 0; i < 20; i++ {
			dir := t.TempDir()
			fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			pod := makeAgentTestGangPod("race-0")
			pod.UID = k8stypes.UID(fmt.Sprintf("u-race-%d", i))
			pod.Status.PodIP = "10.1.0.7"
			pod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.7"}}
			ident, _ := parsePodGangIdentity(pod)
			st, err := newGangPodState(pod, ident)
			if err != nil {
				_ = unix.Close(fd)
				t.Fatal(err)
			}
			st.netns = openTestDummyNetNS(t)
			st.rtoCapChecked = true
			mgr := &gangManager{
				agent:      &HibernautAgent{log: logr.Discard()},
				podsRootFD: fd,
				pods:       map[string]*gangPodState{string(pod.UID): st},
				ensureVIPLinkAndRouteFn: func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error) {
					return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
				},
			}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false)
			}()
			go func() {
				defer wg.Done()
				mgr.close()
			}()
			wg.Wait()
			if mgr.podsRootFD != -1 {
				t.Fatalf("iter %d: expected podsRootFD=-1, got %d", i, mgr.podsRootFD)
			}
		}
	})
}

func TestGangSandboxReplacementAndInvalidPIDError(t *testing.T) {
	makePodWithCID := func(cid string) *corev1.Pod {
		p := makeAgentTestGangPod("sbx-0")
		p.UID = "u-sbx-0"
		p.Status.PodIP = "10.1.0.5"
		p.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.5"}}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "trainer",
			ContainerID: "containerd://" + cid,
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		return p
	}

	t.Run("same_uid_same_ip_different_inode_rebuilds", func(t *testing.T) {
		oldNS := openTestDummyNetNS(t)
		newNS := openTestDummyNetNS(t)
		newDev, newIno := newNS.Inode()
		pod := makePodWithCID("cid-new")
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		st.netns = oldNS
		st.netnsCID = "cid-init"
		st.cmdPage = openTestCmdPage(t)
		st.rtoCapChecked = true
		st.routeMTUActive = true
		st.uplink = dataplane.UplinkInfo{Name: "old0", MTU: 1400}
		st.directiveApplied = true
		st.readyReported = true
		st.mappedRev = 3
		st.openRev = 4
		st.openAppliedRev = 4
		st.plugged = true
		st.pluggedGen = 2
		st.directive = &gang.Directive{
			V: 1, Gang: "g1", Gen: 2, Rev: 4, Phase: gang.PhaseRunning, Gate: gang.GateOpen,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.1.0.6", Plug: false}},
		}
		var primerCanceled, mappedCanceled, openCanceled bool
		st.primerCancel = func() { primerCanceled = true }
		st.mappedCancel = func() { mappedCanceled = true }
		st.openCancel = func() { openCanceled = true }

		var sysctlCalls, mtuCalls, linkCalls, nftCalls, readyCalls int
		mgr := &gangManager{
			agent:            &HibernautAgent{rt: &fakeTestRuntime{pid: 222}, log: logr.Discard()},
			podsRootFD:       -1,
			statNetNSInodeFn: func(int) (uint64, uint64, error) { return newDev, newIno, nil },
			openPodNetNSFn:   func(string, int) (*dataplane.NetNS, error) { return newNS, nil },
			applyTCPSysctlsFn: func(ns *dataplane.NetNS) (bool, error) {
				if ns != newNS {
					t.Error("applyTCPSysctls called on wrong netns")
				}
				if st.plugged || st.pluggedGen != 0 {
					t.Errorf("expected plugged state reset before rebuild, got plugged=%v gen=%d", st.plugged, st.pluggedGen)
				}
				sysctlCalls++
				return true, nil
			},
			disableTCPMTUProbingFn: func(ns *dataplane.NetNS) (bool, error) {
				if ns != newNS {
					t.Error("disableTCPMTUProbing called on wrong netns")
				}
				mtuCalls++
				return true, nil
			},
			ensureVIPLinkAndRouteFn: func(ns *dataplane.NetNS, _ netip.Prefix, _ netip.Addr, _ int) (dataplane.UplinkInfo, error) {
				if ns != newNS {
					t.Error("ensureVIPLinkAndRoute called on wrong netns")
				}
				linkCalls++
				return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
			},
			readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn: func(ns *dataplane.NetNS, _ *dataplane.RulesetPlan) (bool, error) {
				if ns != newNS {
					t.Error("applyRuleset called on wrong netns")
				}
				nftCalls++
				return false, nil
			},
			ensureReadyMarkerFn: func(ns *dataplane.NetNS) error {
				if ns != newNS {
					t.Error("ensureReadyMarker called on wrong netns")
				}
				readyCalls++
				return nil
			},
		}
		if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err != nil {
			t.Fatalf("ensurePodDataplaneAndCmd: %v", err)
		}
		if !primerCanceled || !mappedCanceled || !openCanceled {
			t.Fatalf("expected all cancels fired: primer=%v mapped=%v open=%v", primerCanceled, mappedCanceled, openCanceled)
		}
		if oldNS.FD() != -1 || st.netns != newNS || st.netnsCID != "cid-new" {
			t.Fatalf("unexpected netns state: oldFD=%d same=%v cid=%q", oldNS.FD(), st.netns == newNS, st.netnsCID)
		}
		if !st.rtoCapChecked || st.routeMTUActive || st.directiveApplied || st.readyReported ||
			st.mappedRev != 0 || st.openRev != 0 || st.openAppliedRev != 0 || st.plugged || st.pluggedGen != 0 ||
			st.uplink.Name != "eth0" {
			t.Fatalf("expected state reset and rebuilt: %+v", st)
		}
		if sysctlCalls != 1 || mtuCalls != 1 || linkCalls != 1 || nftCalls != 1 || readyCalls != 1 {
			t.Fatalf("unexpected rebuild counts: sysctl=%d mtu=%d link=%d nft=%d ready=%d",
				sysctlCalls, mtuCalls, linkCalls, nftCalls, readyCalls)
		}
	})

	t.Run("init_to_main_same_inode_control", func(t *testing.T) {
		oldNS := openTestDummyNetNS(t)
		oldDev, oldIno := oldNS.Inode()
		pod := makePodWithCID("cid-main")
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		st.netns = oldNS
		st.netnsCID = "cid-init"
		st.cmdPage = openTestCmdPage(t)
		st.rtoCapChecked = true
		st.readyReported = true
		st.mappedRev = 3
		canceled := false
		st.primerCancel = func() { canceled = true }

		var openCalls, sysctlCalls int
		mgr := &gangManager{
			agent:            &HibernautAgent{rt: &fakeTestRuntime{pid: 223}, log: logr.Discard()},
			podsRootFD:       -1,
			statNetNSInodeFn: func(int) (uint64, uint64, error) { return oldDev, oldIno, nil },
			openPodNetNSFn: func(string, int) (*dataplane.NetNS, error) {
				openCalls++
				return nil, errors.New("should not open")
			},
			applyTCPSysctlsFn: func(*dataplane.NetNS) (bool, error) {
				sysctlCalls++
				return true, nil
			},
			ensureVIPLinkAndRouteFn: func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error) {
				return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
			},
			readCountersFn:      func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn:      func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
			ensureReadyMarkerFn: func(*dataplane.NetNS) error { return nil },
		}
		if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err != nil {
			t.Fatalf("ensurePodDataplaneAndCmd: %v", err)
		}
		if st.netns != oldNS || oldNS.FD() < 0 || st.netnsCID != "cid-main" || openCalls != 0 || sysctlCalls != 0 ||
			canceled || !st.readyReported || st.mappedRev != 3 {
			t.Fatalf("same-inode transition unexpectedly altered state: cid=%q open=%d sysctl=%d canceled=%v ready=%v mapped=%d",
				st.netnsCID, openCalls, sysctlCalls, canceled, st.readyReported, st.mappedRev)
		}
	})

	t.Run("active_cut_and_restore_fail_closed_and_defer_close", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			phase         gang.Phase
			restoreActive bool
		}{
			{name: "active_cut", phase: gang.PhaseCutting},
			{name: "active_restore", phase: gang.PhaseResuming, restoreActive: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				oldNS := openTestDummyNetNS(t)
				newNS := openTestDummyNetNS(t)
				newDev, newIno := newNS.Inode()
				pod := makePodWithCID("cid-replaced")
				ident, _ := parsePodGangIdentity(pod)
				st, err := newGangPodState(pod, ident)
				if err != nil {
					t.Fatal(err)
				}
				st.netns = oldNS
				st.netnsCID = "cid-orig"
				st.captureRefs = 1
				st.restoreActive = tc.restoreActive
				st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 5, Rev: 1, Phase: tc.phase, Gate: gang.GateHold}

				var reports []gang.ReportRequest
				mgr := &gangManager{
					agent:            &HibernautAgent{rt: &fakeTestRuntime{pid: 224}, log: logr.Discard()},
					podsRootFD:       -1,
					statNetNSInodeFn: func(int) (uint64, uint64, error) { return newDev, newIno, nil },
					reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						reports = append(reports, req)
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					},
				}
				if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err == nil {
					t.Fatal("expected fail-closed error on active sandbox replacement")
				}
				if len(reports) != 1 || reports[0].State != gang.MemberFailed || reports[0].Gang.Gen != 5 {
					t.Fatalf("expected 1 MemberFailed for gen 5, got %+v", reports)
				}
				if st.netns != nil || oldNS.FD() < 0 {
					t.Fatalf("expected st.netns cleared and oldNS deferred-open while captureRefs=1 (fd=%d)", oldNS.FD())
				}
				st.releaseCaptureRef()
				if oldNS.FD() != -1 {
					t.Fatalf("expected oldNS closed after releaseCaptureRef, fd=%d", oldNS.FD())
				}
			})
		}
	})

	t.Run("resolve_container_zero_pid_no_nil_wrap", func(t *testing.T) {
		pod := makePodWithCID("cid-zero")
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		mgr := &gangManager{
			agent:      &HibernautAgent{rt: &fakeTestRuntime{pid: 0}, log: logr.Discard()},
			podsRootFD: -1,
		}
		err = mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false)
		if err == nil || strings.Contains(err.Error(), "%!w(") || !strings.Contains(err.Error(), "invalid host PID 0") {
			t.Fatalf("expected clean invalid host PID error, got %v", err)
		}
	})
}

func TestPostGangActionReloadsClientAndRefreshesOnTransportError(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
	}))
	defer srv.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "hibernaut-system"},
		Data: map[string][]byte{
			internalauth.SecretKeyPrestopHMAC: []byte("hmac-key"),
			internalauth.SecretKeyCACert:      caPEM,
		},
	}
	tok := writeTestSAToken(t)
	newStaleClient := func() *http.Client {
		return &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: x509.NewCertPool()},
			},
		}
	}

	t.Run("rotates_ca_on_tls_transport_error", func(t *testing.T) {
		var secretGets atomic.Int32
		cs := k8sfake.NewSimpleClientset(sec.DeepCopy())
		cs.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
			secretGets.Add(1)
			return false, nil, nil
		})
		a := &HibernautAgent{
			clientset:            cs,
			podNamespace:         "hibernaut-system",
			controllerServiceURL: srv.URL,
			saTokenPath:          tok,
			prestopHMACKey:       []byte("hmac-key"),
			authLoadedAt:         time.Now().Add(-10 * time.Second),
			controllerCABundle:   []byte("stale-ca"),
			controllerHTTPClient: newStaleClient(),
			log:                  logr.Discard(),
		}
		resp, code, err := a.postGangAction(context.Background(), internalauth.ActionGangReport, gang.ReportRequest{})
		if err != nil || code != http.StatusOK || !resp.OK {
			t.Fatalf("expected success after CA refresh, got resp=%+v code=%d err=%v", resp, code, err)
		}
		if secretGets.Load() != 1 {
			t.Fatalf("expected 1 forced Secret get, got %d", secretGets.Load())
		}
	})

	t.Run("custom_client_precedence_and_canceled_ctx_skips_refresh", func(t *testing.T) {
		var secretGets atomic.Int32
		cs := k8sfake.NewSimpleClientset(sec.DeepCopy())
		cs.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
			secretGets.Add(1)
			return false, nil, nil
		})
		a := &HibernautAgent{
			clientset:                  cs,
			podNamespace:               "hibernaut-system",
			controllerServiceURL:       srv.URL,
			saTokenPath:                tok,
			prestopHMACKey:             []byte("hmac-key"),
			authLoadedAt:               time.Now().Add(-10 * time.Second),
			controllerHTTPClient:       newStaleClient(),
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}
		if resp, code, err := a.postGangAction(context.Background(), internalauth.ActionGangReport, gang.ReportRequest{}); err != nil || code != http.StatusOK || !resp.OK {
			t.Fatalf("custom client failed: code=%d err=%v", code, err)
		}
		if secretGets.Load() != 0 {
			t.Fatalf("expected 0 Secret gets with custom client, got %d", secretGets.Load())
		}

		a.customControllerHTTPClient = nil
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, err := a.postGangAction(canceledCtx, internalauth.ActionGangReport, gang.ReportRequest{}); err == nil {
			t.Fatal("expected error on canceled ctx")
		}
		if secretGets.Load() != 0 {
			t.Fatalf("expected 0 Secret gets on canceled ctx, got %d", secretGets.Load())
		}
	})
}

type captureLogSink struct {
	mu   sync.Mutex
	msgs []string
}

func (s *captureLogSink) Init(logr.RuntimeInfo) {}
func (s *captureLogSink) Enabled(int) bool      { return true }
func (s *captureLogSink) Info(_ int, msg string, _ ...any) {
	s.mu.Lock()
	s.msgs = append(s.msgs, msg)
	s.mu.Unlock()
}
func (s *captureLogSink) Error(_ error, msg string, _ ...any) { s.Info(0, msg) }
func (s *captureLogSink) WithValues(...any) logr.LogSink      { return s }
func (s *captureLogSink) WithName(string) logr.LogSink        { return s }

func TestGangMaybeStartPrimerWarnsOnNonMidstreamError(t *testing.T) {
	pod, st := makeTestAlignState(t, "u-primer", 2, gang.GateOpen, false, false)
	st.netns = openTestDummyNetNS(t)
	st.podIP = netip.MustParseAddr("10.1.0.1")
	dir := &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	st.directive = dir

	cs := k8sfake.NewSimpleClientset()
	sink := &captureLogSink{}
	var reports atomic.Int32
	mgr := &gangManager{
		agent:          &HibernautAgent{nodeName: "node-0", clientset: cs, log: logr.New(sink)},
		podsRootFD:     -1,
		primerMode:     gang.PrimerAuto,
		detectCiliumFn: func() bool { return true },
		monitorAndPrimeFn: func(context.Context, *dataplane.NetNS, netip.Addr, netip.Addr, map[netip.Addr]netip.Addr, func() bool, func(netip.Addr, uint16, uint16)) error {
			return errors.New("netlink diag failed")
		},
		reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
			reports.Add(1)
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}

	mgr.maybeStartPrimer(context.Background(), st, dir)
	dl := time.Now().Add(2 * time.Second)
	var found bool
	for time.Now().Before(dl) {
		evs, err := cs.CoreV1().Events(pod.Namespace).List(context.Background(), metav1.ListOptions{})
		if err == nil {
			for _, ev := range evs.Items {
				if ev.Type == corev1.EventTypeWarning && ev.Reason == gang.ReasonDegraded && strings.Contains(ev.Message, "netlink diag failed") {
					found = true
					break
				}
			}
		}
		if found {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !found {
		t.Fatal("expected GangDegraded warning event for non-ErrMidstreamBlocked primer error")
	}
	if reports.Load() != 0 {
		t.Fatalf("expected 0 MemberFailed reports, got %d", reports.Load())
	}
	sink.mu.Lock()
	logged := false
	for _, m := range sink.msgs {
		if strings.Contains(m, "netlink diag failed") {
			logged = true
		}
	}
	sink.mu.Unlock()
	if !logged {
		t.Fatal("expected warning log for non-ErrMidstreamBlocked primer error")
	}
}
