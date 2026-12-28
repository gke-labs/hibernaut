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
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
)

type gangFenceRoundTripFunc func(*http.Request) (*http.Response, error)

func (f gangFenceRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

type blockingResolveRuntime struct {
	*fakeTestRuntime
	resolveFn func(context.Context, string) (int, *specs.Spec, error)
}

func (r *blockingResolveRuntime) ResolveContainer(ctx context.Context, cid string) (int, *specs.Spec, error) {
	return r.resolveFn(ctx, cid)
}

func withDeferredResumeTestSeams(t *testing.T, timeout time.Duration) {
	t.Helper()
	origTimeout := deferredResumeTimeout
	origPoll := deferredResumePollInterval
	origSig := signalProcessFn
	origPGID := getProcessGroupIDFn
	origState := readHostPIDStateFn
	origStart := readHostPIDStartTimeFn
	origRoute := setGangRouteMTUFn
	t.Cleanup(func() {
		deferredResumeTimeout = origTimeout
		deferredResumePollInterval = origPoll
		signalProcessFn = origSig
		getProcessGroupIDFn = origPGID
		readHostPIDStateFn = origState
		readHostPIDStartTimeFn = origStart
		setGangRouteMTUFn = origRoute
	})
	deferredResumeTimeout = timeout
	deferredResumePollInterval = 5 * time.Millisecond
	readHostPIDStartTimeFn = nil
	getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
	readHostPIDStateFn = func(int) (string, bool, error) { return "R", true, nil }
}

func stampPodDirective(t *testing.T, pod *corev1.Pod, dir *gang.Directive) *corev1.Pod {
	t.Helper()
	cp := pod.DeepCopy()
	if cp.Annotations == nil {
		cp.Annotations = make(map[string]string)
	}
	raw, err := json.Marshal(dir)
	if err != nil {
		t.Fatalf("marshal directive: %v", err)
	}
	cp.Annotations[gang.AnnGangDirective] = string(raw)
	return cp
}

func planHasUnpluggedPeer(plan *dataplane.RulesetPlan) bool {
	if plan == nil {
		return false
	}
	for _, p := range plan.Config.Peers {
		if !p.Plug {
			return true
		}
	}
	return false
}

func TestGangCompleteOpenRevalidatesLiveDirectiveAfterTargetResolution(t *testing.T) {
	makeOpenDir := func(rev uint64, peerIP string, claimEpoch uint64) *gang.Directive {
		return &gang.Directive{
			V:          gang.DirectiveVersion,
			Gang:       "g1",
			Gen:        2,
			Rev:        rev,
			Phase:      gang.PhaseResuming,
			Gate:       gang.GateOpen,
			Target:     7,
			ClaimEpoch: claimEpoch,
			Peers: map[string]gang.PeerEntry{
				"1": {IP: peerIP, Plug: false},
			},
		}
	}

	rejectCases := []struct {
		name       string
		deliver    func(mgr *gangManager, st *gangPodState)
		wantErrIs  error
		wantSubstr string
		wantFailed int
	}{
		{
			name: "newer_aborting",
			deliver: func(mgr *gangManager, st *gangPodState) {
				mgr.applyDirective(context.Background(), st, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
					Phase: gang.PhaseAborting, Gate: gang.GateOpen,
				})
			},
			wantSubstr: "gang generation 2 aborted while awaiting peer resume",
		},
		{
			name: "newer_gen_running",
			deliver: func(mgr *gangManager, st *gangPodState) {
				mgr.applyDirective(context.Background(), st, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 3, Rev: 1,
					Phase: gang.PhaseRunning, Gate: gang.GateOpen,
				})
			},
			wantSubstr: "gang generation 2 aborted while awaiting peer resume",
		},
		{
			name: "newer_gen_quiescing",
			deliver: func(mgr *gangManager, st *gangPodState) {
				mgr.applyDirective(context.Background(), st, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 3, Rev: 1,
					Phase: gang.PhaseQuiescing, Gate: gang.GateHold,
				})
			},
			wantSubstr: "gang generation 2 aborted while awaiting peer resume",
		},
		{
			name: "withdrawn_gate_hold",
			deliver: func(mgr *gangManager, st *gangPodState) {
				mgr.applyDirective(context.Background(), st, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
					Phase: gang.PhaseResuming, Gate: gang.GateHold,
				})
			},
			wantErrIs: errGangOpenWithdrawn,
		},
		{
			name: "claim_fenced_non_open",
			deliver: func(mgr *gangManager, st *gangPodState) {
				mgr.applyDirective(context.Background(), st, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
					Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimFenced: true,
				})
			},
			wantErrIs: errGangClaimFenced,
		},
		{
			name: "netns_lost_while_resuming_open",
			deliver: func(_ *gangManager, st *gangPodState) {
				st.mu.Lock()
				st.retireNetNSLocked()
				st.mu.Unlock()
			},
			wantSubstr: "network namespace changed or closed",
			wantFailed: 1,
		},
		{
			name: "terminating_while_resuming_open",
			deliver: func(_ *gangManager, st *gangPodState) {
				st.mu.Lock()
				st.terminating = true
				st.mu.Unlock()
			},
			wantErrIs:  errGangRestorePodTerminating,
			wantFailed: 1,
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			withDeferredResumeTestSeams(t, 2*time.Second)
			mgr, st, sess := newTestGangRestoreSession(t, "reval-"+tc.name, 2)
			sess.deferredResume = true
			sess.bindPlaceholderHostPID(100)
			if err := st.cmdPage.Write(gate.ModeHold, 2, 7, 0); err != nil {
				t.Fatalf("seed cmdPage hold: %v", err)
			}
			beforeCmd, err := st.cmdPage.Read()
			if err != nil {
				t.Fatalf("read cmdPage: %v", err)
			}

			origDir := makeOpenDir(10, "10.116.0.20", 1)
			st.mu.Lock()
			st.directive = origDir
			st.isRestorePod = true
			st.routeMTUActive = true
			ns, cidr, vip, ident := st.netns, st.cidr, st.vip, st.ident
			st.mu.Unlock()

			entered := make(chan struct{})
			release := make(chan struct{})
			mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
				close(entered)
				<-release
				return []int{100, 201}, false
			}
			var routeCalls, nftCalls, sigCalls atomic.Int32
			setGangRouteMTUFn = func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) error {
				routeCalls.Add(1)
				return nil
			}
			mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				nftCalls.Add(1)
				return false, nil
			}
			signalProcessFn = func(int, unix.Signal) error {
				sigCalls.Add(1)
				return nil
			}
			var (
				repMu   sync.Mutex
				reports []gang.ReportRequest
			)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				repMu.Lock()
				reports = append(reports, req)
				repMu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, origDir, true)
			}()
			<-entered
			tc.deliver(mgr, st)
			close(release)
			gotErr := <-errCh

			if gotErr == nil {
				t.Fatal("expected completeOpen rejection, got nil")
			}
			if tc.wantErrIs != nil && !errors.Is(gotErr, tc.wantErrIs) {
				t.Fatalf("err = %v, want errors.Is(%v)", gotErr, tc.wantErrIs)
			}
			if tc.wantSubstr != "" && !strings.Contains(gotErr.Error(), tc.wantSubstr) {
				t.Fatalf("err = %v, want substring %q", gotErr, tc.wantSubstr)
			}
			if routeCalls.Load() != 0 || nftCalls.Load() != 0 || sigCalls.Load() != 0 {
				t.Fatalf("expected zero route/nft/SIGCONT, got route=%d nft=%d sig=%d",
					routeCalls.Load(), nftCalls.Load(), sigCalls.Load())
			}
			afterCmd, err := st.cmdPage.Read()
			if err != nil {
				t.Fatalf("read cmdPage after: %v", err)
			}
			if afterCmd != beforeCmd || afterCmd.Mode != gate.ModeHold {
				t.Fatalf("expected cmdPage untouched (no ModeOpen/Wake), before=%+v after=%+v", beforeCmd, afterCmd)
			}
			st.mu.Lock()
			openApplied := st.openAppliedRev
			stillRestore := st.isRestorePod
			routeActive := st.routeMTUActive
			st.mu.Unlock()
			if openApplied != 0 || !stillRestore {
				t.Fatalf("expected openAppliedRev=0 isRestorePod=true, got %d / %v", openApplied, stillRestore)
			}
			if tc.name != "netns_lost_while_resuming_open" && !routeActive {
				t.Fatal("expected routeMTUActive to remain true when open is rejected")
			}
			repMu.Lock()
			defer repMu.Unlock()
			var openReps, failReps int
			for _, r := range reports {
				if r.State == gang.MemberOpen {
					openReps++
				}
				if r.State == gang.MemberFailed {
					failReps++
				}
			}
			if openReps != 0 || failReps != tc.wantFailed {
				t.Fatalf("expected open=0 failed=%d, got reports=%+v", tc.wantFailed, reports)
			}
		})
	}

	t.Run("after_restore_continues_waiting_after_withdrawn_open", func(t *testing.T) {
		withDeferredResumeTestSeams(t, 2*time.Second)
		mgr, st, sess := newTestGangRestoreSession(t, "reval-withdraw-loop", 2)
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		if err := st.cmdPage.Write(gate.ModeHold, 2, 7, 0); err != nil {
			t.Fatal(err)
		}
		st.isRestorePod = true

		open10 := makeOpenDir(10, "10.116.0.20", 1)
		hold11 := &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
			Phase: gang.PhaseResuming, Gate: gang.GateHold,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.21", Plug: true}},
		}
		open12 := makeOpenDir(12, "10.116.0.22", 1)

		var enumCalls atomic.Int32
		entered1 := make(chan struct{})
		release1 := make(chan struct{})
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			if enumCalls.Add(1) == 1 {
				close(entered1)
				<-release1
			}
			return []int{100, 201}, false
		}
		var (
			mu       sync.Mutex
			plans    []*dataplane.RulesetPlan
			reports  []gang.ReportRequest
			sigCalls atomic.Int32
		)
		mappedCh := make(chan struct{})
		mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
			mu.Lock()
			plans = append(plans, plan)
			mu.Unlock()
			return false, nil
		}
		signalProcessFn = func(int, unix.Signal) error {
			sigCalls.Add(1)
			return nil
		}
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			reports = append(reports, req)
			mu.Unlock()
			switch req.State {
			case gang.MemberRestored:
				return gang.RPCResponse{OK: true, Directive: open10}, http.StatusOK, nil
			case gang.MemberMapped:
				close(mappedCh)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			default:
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.AfterRestore(context.Background(), 0)
		}()
		<-entered1
		mgr.applyDirective(context.Background(), st, hold11)
		close(release1)

		<-mappedCh
		// While waiting on hold11, no unplugged plan, ModeOpen, SIGCONT, or MemberOpen may occur.
		mu.Lock()
		for _, p := range plans {
			if planHasUnpluggedPeer(p) {
				mu.Unlock()
				t.Fatalf("unexpected unplugged plan while held: %+v", p.Config.Peers)
			}
		}
		mu.Unlock()
		if cmd, err := st.cmdPage.Read(); err != nil || cmd.Mode != gate.ModeHold {
			t.Fatalf("expected cmdPage still ModeHold while held, got %+v err=%v", cmd, err)
		}
		if sigCalls.Load() != 0 {
			t.Fatalf("expected 0 SIGCONT while held, got %d", sigCalls.Load())
		}

		mgr.applyDirective(context.Background(), st, open12)
		if err := <-errCh; err != nil {
			t.Fatalf("AfterRestore after re-arrived Open: %v", err)
		}
		if !sess.resumed || sigCalls.Load() == 0 {
			t.Fatalf("expected deferred resume completed, resumed=%v sigCalls=%d", sess.resumed, sigCalls.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		var openRevs []uint64
		for _, r := range reports {
			if r.State == gang.MemberFailed {
				t.Fatalf("unexpected MemberFailed on withdrawn Open: %+v", r)
			}
			if r.State == gang.MemberOpen {
				openRevs = append(openRevs, r.Gang.Rev)
			}
		}
		if len(openRevs) != 1 || openRevs[0] != 12 {
			t.Fatalf("expected single MemberOpen for rev 12, got %v", openRevs)
		}
		last := plans[len(plans)-1]
		if len(last.Config.Peers) != 1 || last.Config.Peers[0].PodIP != netip.MustParseAddr("10.116.0.22") || last.Config.Peers[0].Plug {
			t.Fatalf("expected final unplugged peer 10.116.0.22, got %+v", last.Config.Peers)
		}
	})

	for _, tc := range rejectCases {
		if tc.wantFailed != 0 || tc.name == "newer_gen_quiescing" {
			continue
		}
		t.Run("discovery_error_"+tc.name, func(t *testing.T) {
			withDeferredResumeTestSeams(t, 40*time.Millisecond)
			mgr, st, sess := newTestGangRestoreSession(t, "discerr-"+tc.name, 2)
			sess.deferredResume = true
			sess.bindPlaceholderHostPID(100)
			if err := st.cmdPage.Write(gate.ModeHold, 2, 7, 0); err != nil {
				t.Fatalf("seed cmdPage hold: %v", err)
			}
			beforeCmd, err := st.cmdPage.Read()
			if err != nil {
				t.Fatalf("read cmdPage: %v", err)
			}

			origDir := makeOpenDir(10, "10.116.0.20", 1)
			st.mu.Lock()
			st.directive = origDir
			st.isRestorePod = true
			st.routeMTUActive = true
			ns, cidr, vip, ident := st.netns, st.cidr, st.vip, st.ident
			st.mu.Unlock()

			entered := make(chan struct{})
			release := make(chan struct{})
			var enterOnce sync.Once
			mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
				enterOnce.Do(func() { close(entered) })
				<-release
				return nil, true
			}
			var routeCalls, nftCalls, sigCalls atomic.Int32
			setGangRouteMTUFn = func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) error {
				routeCalls.Add(1)
				return nil
			}
			mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				nftCalls.Add(1)
				return false, nil
			}
			signalProcessFn = func(int, unix.Signal) error {
				sigCalls.Add(1)
				return nil
			}
			var (
				repMu   sync.Mutex
				reports []gang.ReportRequest
			)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				repMu.Lock()
				reports = append(reports, req)
				repMu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, origDir, true)
			}()
			<-entered
			tc.deliver(mgr, st)
			close(release)
			gotErr := <-errCh

			if gotErr == nil {
				t.Fatal("expected completeOpen rejection, got nil")
			}
			if tc.wantErrIs != nil && !errors.Is(gotErr, tc.wantErrIs) {
				t.Fatalf("err = %v, want errors.Is(%v)", gotErr, tc.wantErrIs)
			}
			if tc.wantSubstr != "" && !strings.Contains(gotErr.Error(), tc.wantSubstr) {
				t.Fatalf("err = %v, want substring %q", gotErr, tc.wantSubstr)
			}
			if routeCalls.Load() != 0 || nftCalls.Load() != 0 || sigCalls.Load() != 0 {
				t.Fatalf("expected zero route/nft/SIGCONT, got route=%d nft=%d sig=%d",
					routeCalls.Load(), nftCalls.Load(), sigCalls.Load())
			}
			if afterCmd, err := st.cmdPage.Read(); err != nil || afterCmd != beforeCmd || afterCmd.Mode != gate.ModeHold {
				t.Fatalf("expected cmdPage untouched, before=%+v after=%+v err=%v", beforeCmd, afterCmd, err)
			}
			st.mu.Lock()
			openApplied, stillRestore, routeActive, failedGen, active := st.openAppliedRev, st.isRestorePod, st.routeMTUActive, st.restoreFailedGen, st.restoreActive
			st.mu.Unlock()
			if openApplied != 0 || !stillRestore || !routeActive || failedGen != 0 || !active {
				t.Fatalf("unexpected state: openApplied=%d isRestore=%v routeActive=%v failedGen=%d active=%v",
					openApplied, stillRestore, routeActive, failedGen, active)
			}
			repMu.Lock()
			defer repMu.Unlock()
			if len(reports) != 0 {
				t.Fatalf("expected zero reports (no MemberFailed), got %+v", reports)
			}
		})
	}

	t.Run("after_restore_continues_waiting_after_withdrawn_open_on_discovery_error", func(t *testing.T) {
		withDeferredResumeTestSeams(t, 40*time.Millisecond)
		mgr, st, sess := newTestGangRestoreSession(t, "discerr-withdraw-loop", 2)
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		if err := st.cmdPage.Write(gate.ModeHold, 2, 7, 0); err != nil {
			t.Fatal(err)
		}
		st.isRestorePod = true

		open10 := makeOpenDir(10, "10.116.0.20", 1)
		hold11 := &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
			Phase: gang.PhaseResuming, Gate: gang.GateHold,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.21", Plug: true}},
		}
		open12 := makeOpenDir(12, "10.116.0.22", 1)

		entered1 := make(chan struct{})
		release1 := make(chan struct{})
		var enterOnce sync.Once
		var allowResolve atomic.Bool
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			if allowResolve.Load() {
				return []int{100, 201}, false
			}
			enterOnce.Do(func() { close(entered1) })
			<-release1
			return nil, true
		}
		var (
			mu       sync.Mutex
			plans    []*dataplane.RulesetPlan
			reports  []gang.ReportRequest
			sigCalls atomic.Int32
		)
		mappedCh := make(chan struct{})
		mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
			mu.Lock()
			plans = append(plans, plan)
			mu.Unlock()
			return false, nil
		}
		signalProcessFn = func(int, unix.Signal) error {
			sigCalls.Add(1)
			return nil
		}
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			reports = append(reports, req)
			mu.Unlock()
			switch req.State {
			case gang.MemberRestored:
				return gang.RPCResponse{OK: true, Directive: open10}, http.StatusOK, nil
			case gang.MemberMapped:
				close(mappedCh)
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			default:
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.AfterRestore(context.Background(), 0)
		}()
		<-entered1
		mgr.applyDirective(context.Background(), st, hold11)
		close(release1)

		select {
		case <-mappedCh:
		case err := <-errCh:
			t.Fatalf("AfterRestore exited early instead of waiting on GateHold: %v", err)
		}
		mu.Lock()
		for _, p := range plans {
			if planHasUnpluggedPeer(p) {
				mu.Unlock()
				t.Fatalf("unexpected unplugged plan while held: %+v", p.Config.Peers)
			}
		}
		mu.Unlock()
		if cmd, err := st.cmdPage.Read(); err != nil || cmd.Mode != gate.ModeHold {
			t.Fatalf("expected cmdPage still ModeHold while held, got %+v err=%v", cmd, err)
		}
		if sigCalls.Load() != 0 {
			t.Fatalf("expected 0 SIGCONT while held, got %d", sigCalls.Load())
		}

		allowResolve.Store(true)
		mgr.applyDirective(context.Background(), st, open12)
		if err := <-errCh; err != nil {
			t.Fatalf("AfterRestore after re-arrived Open: %v", err)
		}
		if !sess.resumed || sigCalls.Load() == 0 {
			t.Fatalf("expected deferred resume completed, resumed=%v sigCalls=%d", sess.resumed, sigCalls.Load())
		}
		mu.Lock()
		defer mu.Unlock()
		var openRevs []uint64
		for _, r := range reports {
			if r.State == gang.MemberFailed {
				t.Fatalf("unexpected MemberFailed on withdrawn Open with discovery error: %+v", r)
			}
			if r.State == gang.MemberOpen {
				openRevs = append(openRevs, r.Gang.Rev)
			}
		}
		if len(openRevs) != 1 || openRevs[0] != 12 {
			t.Fatalf("expected single MemberOpen for rev 12, got %v", openRevs)
		}
		last := plans[len(plans)-1]
		if len(last.Config.Peers) != 1 || last.Config.Peers[0].PodIP != netip.MustParseAddr("10.116.0.22") || last.Config.Peers[0].Plug {
			t.Fatalf("expected final unplugged peer 10.116.0.22, got %+v", last.Config.Peers)
		}
	})

	t.Run("discovery_error_while_still_open_reports_failed_with_refreshed_claim_epoch", func(t *testing.T) {
		withDeferredResumeTestSeams(t, 40*time.Millisecond)
		mgr, st, sess := newTestGangRestoreSession(t, "discerr-still-open", 2)
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		if err := st.cmdPage.Write(gate.ModeHold, 2, 7, 0); err != nil {
			t.Fatal(err)
		}
		beforeCmd, err := st.cmdPage.Read()
		if err != nil {
			t.Fatal(err)
		}

		origDir := makeOpenDir(10, "10.116.0.20", 1)
		newerOpen := makeOpenDir(11, "10.116.0.22", 5)
		st.mu.Lock()
		st.directive = origDir
		st.isRestorePod = true
		st.routeMTUActive = true
		ns, cidr, vip, ident := st.netns, st.cidr, st.vip, st.ident
		st.mu.Unlock()

		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce sync.Once
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			enterOnce.Do(func() { close(entered) })
			<-release
			return nil, true
		}
		var routeCalls, nftCalls, sigCalls atomic.Int32
		setGangRouteMTUFn = func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) error {
			routeCalls.Add(1)
			return nil
		}
		mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			nftCalls.Add(1)
			return false, nil
		}
		signalProcessFn = func(int, unix.Signal) error {
			sigCalls.Add(1)
			return nil
		}
		var (
			repMu   sync.Mutex
			reports []gang.ReportRequest
		)
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			repMu.Lock()
			reports = append(reports, req)
			repMu.Unlock()
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, origDir, true)
		}()
		<-entered
		mgr.applyDirective(context.Background(), st, newerOpen)
		close(release)
		gotErr := <-errCh

		if gotErr == nil || !strings.Contains(gotErr.Error(), "container host PID enumeration incomplete") {
			t.Fatalf("expected incomplete enumeration error, got %v", gotErr)
		}
		if routeCalls.Load() != 0 || nftCalls.Load() != 0 || sigCalls.Load() != 0 {
			t.Fatalf("expected zero route/nft/SIGCONT, got route=%d nft=%d sig=%d",
				routeCalls.Load(), nftCalls.Load(), sigCalls.Load())
		}
		if afterCmd, err := st.cmdPage.Read(); err != nil || afterCmd != beforeCmd || afterCmd.Mode != gate.ModeHold {
			t.Fatalf("expected cmdPage untouched, before=%+v after=%+v err=%v", beforeCmd, afterCmd, err)
		}
		st.mu.Lock()
		openApplied, stillRestore, routeActive, failedGen := st.openAppliedRev, st.isRestorePod, st.routeMTUActive, st.restoreFailedGen
		st.mu.Unlock()
		if openApplied != 0 || !stillRestore || !routeActive || failedGen != 2 {
			t.Fatalf("unexpected state: openApplied=%d isRestore=%v routeActive=%v failedGen=%d",
				openApplied, stillRestore, routeActive, failedGen)
		}
		repMu.Lock()
		defer repMu.Unlock()
		if len(reports) != 1 || reports[0].State != gang.MemberFailed || reports[0].Gang.Gen != 2 ||
			reports[0].ClaimEpoch != 5 || reports[0].SnapshotStillValid ||
			!strings.Contains(reports[0].Detail, "resolve deferred container processes before open") {
			t.Fatalf("expected 1 MemberFailed with ClaimEpoch=5 and stillValid=false, got %+v", reports)
		}
	})

	t.Run("newer_valid_same_gen_open_applies_new_map_and_rev", func(t *testing.T) {
		withDeferredResumeTestSeams(t, 2*time.Second)
		mgr, st, sess := newTestGangRestoreSession(t, "reval-newer-open", 2)
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		open10 := makeOpenDir(10, "10.116.0.20", 1)
		open11 := makeOpenDir(11, "10.116.0.99", 3)
		open11.Target = 19
		st.mu.Lock()
		st.directive = open10
		st.isRestorePod = true
		ns, cidr, vip, ident := st.netns, st.cidr, st.vip, st.ident
		st.mu.Unlock()

		entered := make(chan struct{})
		release := make(chan struct{})
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			close(entered)
			<-release
			return []int{100, 201}, false
		}
		var (
			appliedPlan *dataplane.RulesetPlan
			reports     []gang.ReportRequest
		)
		mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
			appliedPlan = plan
			return false, nil
		}
		signalProcessFn = func(int, unix.Signal) error { return nil }
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			reports = append(reports, req)
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, open10, true)
		}()
		<-entered
		mgr.applyDirective(context.Background(), st, open11)
		close(release)
		if err := <-errCh; err != nil {
			t.Fatalf("completeOpen: %v", err)
		}
		if appliedPlan == nil || len(appliedPlan.Config.Peers) != 1 ||
			appliedPlan.Config.Peers[0].PodIP != netip.MustParseAddr("10.116.0.99") || appliedPlan.Config.Peers[0].Plug {
			t.Fatalf("expected newer peer 10.116.0.99 applied, got %+v", appliedPlan)
		}
		if len(reports) != 1 || reports[0].State != gang.MemberOpen || reports[0].Gang.Rev != 11 {
			t.Fatalf("expected MemberOpen rev 11, got %+v", reports)
		}
		if got := sess.ackedClaimEpoch.Load(); got != 3 {
			t.Fatalf("expected ackedClaimEpoch=3, got %d", got)
		}
		if cmd, err := st.cmdPage.Read(); err != nil || cmd.Mode != gate.ModeOpen || cmd.Target != 19 {
			t.Fatalf("expected cmdPage ModeOpen target=19, got %+v err=%v", cmd, err)
		}
		st.mu.Lock()
		defer st.mu.Unlock()
		if st.openAppliedRev != 11 || st.isRestorePod || !st.directiveApplied {
			t.Fatalf("expected openAppliedRev=11 isRestorePod=false directiveApplied=true, got %d/%v/%v",
				st.openAppliedRev, st.isRestorePod, st.directiveApplied)
		}
	})

	t.Run("same_gen_running_skips_member_open_report", func(t *testing.T) {
		withDeferredResumeTestSeams(t, 2*time.Second)
		mgr, st, sess := newTestGangRestoreSession(t, "reval-running", 2)
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		open10 := makeOpenDir(10, "10.116.0.20", 1)
		run11 := &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
			Phase: gang.PhaseRunning, Gate: "",
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.44", Plug: false}},
		}
		st.directive = open10
		st.isRestorePod = true
		entered := make(chan struct{})
		release := make(chan struct{})
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			close(entered)
			<-release
			return []int{100, 201}, false
		}
		signalProcessFn = func(int, unix.Signal) error { return nil }
		var repCalls atomic.Int32
		mgr.reportFn = func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
			repCalls.Add(1)
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.completeOpen(context.Background(), st.netns, st.cidr, st.vip, st.ident, false, open10, true)
		}()
		<-entered
		mgr.applyDirective(context.Background(), st, run11)
		close(release)
		if err := <-errCh; err != nil {
			t.Fatalf("completeOpen on Running: %v", err)
		}
		if repCalls.Load() != 0 || !sess.resumed || st.isRestorePod || !st.directiveApplied {
			t.Fatalf("expected 0 reports and resumed/cleared, reps=%d resumed=%v isRestore=%v applied=%v",
				repCalls.Load(), sess.resumed, st.isRestorePod, st.directiveApplied)
		}
	})

	t.Run("pre_sigcont_recheck_blocks_resume_on_abort_and_cancel", func(t *testing.T) {
		for _, mode := range []string{"abort", "cancel"} {
			t.Run(mode, func(t *testing.T) {
				withDeferredResumeTestSeams(t, 2*time.Second)
				mgr, st, sess := newTestGangRestoreSession(t, "presig-"+mode, 2)
				sess.deferredResume = true
				sess.bindPlaceholderHostPID(100)
				open10 := makeOpenDir(10, "10.116.0.20", 1)
				st.directive = open10
				st.isRestorePod = true
				openCtx, cancelOpen := context.WithCancel(context.Background())
				defer cancelOpen()

				mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
					return []int{100, 201}, false
				}
				// applyRulesetFn runs while completeOpen holds st.mu, right before unlock and SIGCONT.
				mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
					if mode == "abort" {
						st.directive = &gang.Directive{
							V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11,
							Phase: gang.PhaseAborting, Gate: gang.GateOpen,
						}
					} else {
						cancelOpen()
					}
					return false, nil
				}
				var sigCalls atomic.Int32
				signalProcessFn = func(int, unix.Signal) error {
					sigCalls.Add(1)
					return nil
				}
				var reports []gang.ReportRequest
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reports = append(reports, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}

				err := sess.completeOpen(openCtx, st.netns, st.cidr, st.vip, st.ident, false, open10, true)
				if err == nil {
					t.Fatal("expected pre-SIGCONT rejection")
				}
				if sigCalls.Load() != 0 || sess.resumed || !st.isRestorePod || st.directiveApplied {
					t.Fatalf("expected no SIGCONT and fenced state, sig=%d resumed=%v isRestore=%v applied=%v",
						sigCalls.Load(), sess.resumed, st.isRestorePod, st.directiveApplied)
				}
				if mode == "abort" && len(reports) != 0 {
					t.Fatalf("expected 0 reports on abort, got %+v", reports)
				}
				if mode == "cancel" && (len(reports) != 1 || reports[0].State != gang.MemberFailed) {
					t.Fatalf("expected 1 MemberFailed on cancel, got %+v", reports)
				}
			})
		}
	})
}

func TestGangRestoreFailureLatchAndNetNSReopenFence(t *testing.T) {
	openDir := func(gen, rev uint64) *gang.Directive {
		return &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: gen, Rev: rev,
			Phase: gang.PhaseResuming, Gate: gang.GateOpen, Target: 5,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.30", Plug: false}},
		}
	}

	wireNoopDataplane := func(mgr *gangManager, readyCalls *atomic.Int32) {
		mgr.applyTCPSysctlsFn = func(*dataplane.NetNS) (bool, error) { return true, nil }
		mgr.disableTCPMTUProbingFn = func(*dataplane.NetNS) (bool, error) { return true, nil }
		mgr.ensureVIPLinkAndRouteFn = func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error) {
			return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
		}
		mgr.ensureReadyMarkerFn = func(*dataplane.NetNS) error {
			if readyCalls != nil {
				readyCalls.Add(1)
			}
			return nil
		}
	}

	for _, mode := range []string{"abort_session", "pre_restore"} {
		t.Run("blocked_dropped_member_failed_fences_replay_"+mode, func(t *testing.T) {
			mgr, st, sess := newTestGangRestoreSession(t, "latch-"+mode, 2)
			wireNoopDataplane(mgr, nil)
			if err := st.cmdPage.Write(gate.ModeHold, 2, 5, 0); err != nil {
				t.Fatal(err)
			}
			beforeCmd, err := st.cmdPage.Read()
			if err != nil {
				t.Fatal(err)
			}
			dir10 := openDir(2, 10)
			dir11 := openDir(2, 11)
			st.mu.Lock()
			st.directive = dir10
			st.directiveApplied = false
			st.isRestorePod = true
			st.mu.Unlock()

			var openNFT, cmdWrites, openReports atomic.Int32
			mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
				if planHasUnpluggedPeer(plan) {
					openNFT.Add(1)
				}
				return false, nil
			}
			mgr.writeCmdPageFn = func(*gate.CmdPage, uint32, uint64, uint64, uint64) error {
				cmdWrites.Add(1)
				return nil
			}

			inRPC := make(chan struct{})
			dropRPC := make(chan struct{})
			var activeDuringRPC atomic.Bool
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberOpen {
					openReports.Add(1)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				if req.State == gang.MemberFailed {
					st.mu.Lock()
					activeDuringRPC.Store(st.restoreActive)
					st.mu.Unlock()
					close(inRPC)
					<-dropRPC
					return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("dropped")
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				if mode == "abort_session" {
					sess.AbortBeforeRestore(context.Background(), "discovery failed", false)
				} else {
					mgr.agent.reportGangPreRestoreFailed(context.Background(), sess.pod, "pre-restore failed", false)
				}
			}()
			<-inRPC
			if !activeDuringRPC.Load() {
				t.Fatal("expected restoreActive to stay true during MemberFailed RPC")
			}
			// Replay equal and newer Open during the blocked MemberFailed RPC.
			mgr.applyDirective(context.Background(), st, dir10)
			mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir10))
			mgr.applyDirective(context.Background(), st, dir11)
			mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir11))

			close(dropRPC)
			<-done
			sess.Close()

			// Replay again after Close() with both equal and newer revisions.
			dir12 := openDir(2, 12)
			mgr.applyDirective(context.Background(), st, dir11)
			mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir11))
			mgr.applyDirective(context.Background(), st, dir12)
			mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir12))

			// Verify abort is still stored, broadcast, and cancels align/primer without unplugging.
			var alignCanceled, primerCanceled bool
			st.mu.Lock()
			st.alignCancel = func() { alignCanceled = true }
			st.primerCancel = func() { primerCanceled = true }
			waitCh := st.waitChanLocked()
			st.mu.Unlock()
			mgr.applyDirective(context.Background(), st, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 13,
				Phase: gang.PhaseAborting, Gate: gang.GateOpen,
				Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.30", Plug: false}},
			})
			select {
			case <-waitCh:
			default:
				t.Fatal("expected abort directive broadcast while fenced")
			}
			if !alignCanceled || !primerCanceled {
				t.Fatalf("expected align/primer canceled on phase exit, got %v/%v", alignCanceled, primerCanceled)
			}

			if openNFT.Load() != 0 || cmdWrites.Load() != 0 || openReports.Load() != 0 {
				t.Fatalf("expected zero open nft/gate write/MemberOpen, got nft=%d cmd=%d open=%d",
					openNFT.Load(), cmdWrites.Load(), openReports.Load())
			}
			if afterCmd, err := st.cmdPage.Read(); err != nil || afterCmd != beforeCmd {
				t.Fatalf("expected cmdPage unchanged, before=%+v after=%+v err=%v", beforeCmd, afterCmd, err)
			}
			st.mu.Lock()
			defer st.mu.Unlock()
			if st.restoreActive || !st.isRestorePod || st.restoreFailedGen != 2 || st.directive.Rev != 13 {
				t.Fatalf("unexpected state: active=%v isRestore=%v failedGen=%d rev=%d",
					st.restoreActive, st.isRestorePod, st.restoreFailedGen, st.directive.Rev)
			}
		})
	}

	t.Run("partial_failure_after_nft_keeps_restore_fenced", func(t *testing.T) {
		for _, mode := range []string{"sigcont", "wait_unparked", "open_ack_conflict"} {
			t.Run(mode, func(t *testing.T) {
				run := func(t *testing.T) {
					withDeferredResumeTestSeams(t, 40*time.Millisecond)
					mgr, st, sess := newTestGangRestoreSession(t, "partial-"+mode, 2)
					wireNoopDataplane(mgr, nil)
					dir10 := openDir(2, 10)
					dir11 := openDir(2, 11)
					st.directive = dir10
					st.isRestorePod = true

					hasGPU := false
					switch mode {
					case "sigcont":
						sess.deferredResume = true
						sess.bindPlaceholderHostPID(100)
						mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
							return []int{100, 201}, false
						}
						signalProcessFn = func(int, unix.Signal) error { return unix.EPERM }
					case "wait_unparked":
						hasGPU = true
						st.hasGPU = true
						mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
							return []int{201}, false
						}
						mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
							return gate.Status{Waiting: 1}, true, nil
						}
					}

					var nftCalls, cmdWrites, openReports atomic.Int32
					mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
						nftCalls.Add(1)
						return false, nil
					}
					mgr.writeCmdPageFn = func(*gate.CmdPage, uint32, uint64, uint64, uint64) error {
						cmdWrites.Add(1)
						return nil
					}
					mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						if req.State == gang.MemberOpen {
							openReports.Add(1)
							if mode == "open_ack_conflict" {
								return gang.RPCResponse{OK: false, Error: "conflict"}, http.StatusConflict, errors.New("409")
							}
						}
						return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("dropped")
					}

					if err := sess.completeOpen(context.Background(), st.netns, st.cidr, st.vip, st.ident, hasGPU, dir10, true); err == nil {
						t.Fatalf("expected completeOpen failure for %s", mode)
					}
					if nftCalls.Load() != 1 {
						t.Fatalf("expected initial nft apply once, got %d", nftCalls.Load())
					}
					openBeforeReplay := openReports.Load()
					sess.Close()

					mgr.applyDirective(context.Background(), st, dir11)
					mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir11))

					if nftCalls.Load() != 1 || cmdWrites.Load() != 0 || openReports.Load() != openBeforeReplay {
						t.Fatalf("expected zero survivor open on replay, nft=%d cmd=%d open=%d->%d",
							nftCalls.Load(), cmdWrites.Load(), openBeforeReplay, openReports.Load())
					}
					st.mu.Lock()
					defer st.mu.Unlock()
					if !st.isRestorePod || st.directiveApplied || st.restoreFailedGen != 2 {
						t.Fatalf("expected isRestorePod=true directiveApplied=false failedGen=2, got %v/%v/%d",
							st.isRestorePod, st.directiveApplied, st.restoreFailedGen)
					}
				}
				if mode == "wait_unparked" {
					synctest.Test(t, run)
				} else {
					run(t)
				}
			})
		}
	})

	t.Run("new_restore_pod_gets_ready_marker_with_closed_nft", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "new-restore-rdy", 2)
		var readyCalls, cmdWrites, openReports atomic.Int32
		wireNoopDataplane(mgr, &readyCalls)
		dir10 := openDir(2, 10)
		st.restoreActive = false
		st.isRestorePod = true
		st.directive = dir10
		var plans []*dataplane.RulesetPlan
		mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
			plans = append(plans, plan)
			return false, nil
		}
		mgr.writeCmdPageFn = func(*gate.CmdPage, uint32, uint64, uint64, uint64) error {
			cmdWrites.Add(1)
			return nil
		}
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberOpen {
				openReports.Add(1)
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}

		mgr.reconcilePod(context.Background(), stampPodDirective(t, sess.pod, dir10))
		if readyCalls.Load() != 1 {
			t.Fatalf("expected EnsureReadyMarker called once, got %d", readyCalls.Load())
		}
		if len(plans) != 1 || len(plans[0].Config.Peers) != 0 || !st.plugged {
			t.Fatalf("expected single closed nft plan with 0 peers, plans=%d plugged=%v", len(plans), st.plugged)
		}
		if cmdWrites.Load() != 0 || openReports.Load() != 0 {
			t.Fatalf("expected 0 gate writes and 0 MemberOpen, got cmd=%d open=%d", cmdWrites.Load(), openReports.Load())
		}
	})

	t.Run("controls_survivor_second_session_and_newer_gen", func(t *testing.T) {
		// 1. Ordinary survivor still opens normally.
		synctest.Test(t, func(t *testing.T) {
			mgr, st, _ := newTestGangRestoreSession(t, "ctrl-survivor", 2)
			st.restoreActive = false
			st.isRestorePod = false
			st.restoreFailedGen = 0
			var openNFT, openReports atomic.Int32
			mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
				if planHasUnpluggedPeer(plan) {
					openNFT.Add(1)
				}
				return false, nil
			}
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberOpen {
					openReports.Add(1)
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			mgr.applyDirective(context.Background(), st, openDir(2, 10))
			synctest.Wait()
			if openNFT.Load() != 1 || openReports.Load() != 1 || !st.directiveApplied {
				t.Fatalf("expected survivor to open, nft=%d open=%d applied=%v", openNFT.Load(), openReports.Load(), st.directiveApplied)
			}
		})

		// 2. Older-gen and same-gen Forming stay fenced; newer-gen Forming clears latch and isRestorePod.
		synctest.Test(t, func(t *testing.T) {
			mgrF, stF, sessF := newTestGangRestoreSession(t, "ctrl-newgen", 2)
			var readyCalls atomic.Int32
			wireNoopDataplane(mgrF, &readyCalls)
			stF.restoreActive = false
			stF.isRestorePod = true
			stF.restoreFailedGen = 2
			stF.readyReported = true
			stF.directive = nil
			mgrF.reportFn = func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			mgrF.applyDirective(context.Background(), stF, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 1, Rev: 1, Phase: gang.PhaseForming, Gate: gang.GateOpen,
			})
			if err := mgrF.ensurePodDataplaneAndCmd(context.Background(), stF, sessF.pod, false); err != nil {
				t.Fatalf("ensurePodDataplaneAndCmd on older gen: %v", err)
			}
			if !stF.isRestorePod || stF.restoreFailedGen != 2 || stF.directiveApplied || readyCalls.Load() != 0 {
				t.Fatalf("expected older-gen Forming to stay fenced, isRestore=%v failedGen=%d applied=%v ready=%d",
					stF.isRestorePod, stF.restoreFailedGen, stF.directiveApplied, readyCalls.Load())
			}
			stF.directive = openDir(2, 10)
			mgrF.applyDirective(context.Background(), stF, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11, Phase: gang.PhaseForming, Gate: gang.GateOpen,
			})
			if !stF.isRestorePod || stF.restoreFailedGen != 2 {
				t.Fatalf("expected same-gen Forming to keep failed latch, isRestore=%v failedGen=%d", stF.isRestorePod, stF.restoreFailedGen)
			}
			mgrF.applyDirective(context.Background(), stF, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseForming, Gate: gang.GateOpen,
			})
			synctest.Wait()
			stF.mu.Lock()
			isRest, fGen, applied := stF.isRestorePod, stF.restoreFailedGen, stF.directiveApplied
			stF.mu.Unlock()
			if isRest || fGen != 0 || !applied {
				t.Fatalf("expected newer-gen Forming to clear latch and apply, isRestore=%v failedGen=%d applied=%v", isRest, fGen, applied)
			}
		})

		// 3. Second restore session in the same Pod clears restoreFailedGen and completes Open.
		base := t.TempDir()
		pod := makeAgentTestGangPod("train-0")
		pod.UID = "u-ctrl-retry"
		pod.Status.PodIP = "10.116.0.10"
		pod.Status.PodIPs = []corev1.PodIP{{IP: "10.116.0.10"}}
		writeTestGangArtifact(t, base, "snap-r2", "trainer", pod, &types.GangManifest{
			ID: "g1", Gen: 2, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: "198.18.0.1",
		})
		a := &HibernautAgent{
			cfg:       &types.AgentConfig{Storage: types.StorageSpec{BasePath: base}, NodeName: "node-1"},
			clientset: k8sfake.NewSimpleClientset(),
			log:       logr.Discard(),
		}
		mgrR := &gangManager{
			agent:          a,
			podsRootFD:     -1,
			pods:           make(map[string]*gangPodState),
			readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
			reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		wireNoopDataplane(mgrR, nil)
		a.gangMgr = mgrR
		stR, err := mgrR.getOrCreateState(pod)
		if err != nil {
			t.Fatal(err)
		}
		stR.netns = openTestDummyNetNS(t)
		stR.cmdPage = openTestCmdPage(t)
		stR.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
		stR.directive = openDir(2, 10)
		stR.isRestorePod = true
		stR.restoreFailedGen = 2

		sess2, err := a.gangBeforeRestore(context.Background(), pod, "snap-r2", "trainer")
		if err != nil {
			t.Fatalf("second gangBeforeRestore: %v", err)
		}
		defer sess2.Close()
		if stR.restoreFailedGen != 0 || !stR.isRestorePod || !stR.restoreActive {
			t.Fatalf("expected gangBeforeRestore to reset latch, failedGen=%d isRestore=%v active=%v",
				stR.restoreFailedGen, stR.isRestorePod, stR.restoreActive)
		}
		if err := sess2.completeOpen(context.Background(), stR.netns, stR.cidr, stR.vip, stR.ident, false, openDir(2, 10), true); err != nil {
			t.Fatalf("second completeOpen: %v", err)
		}
		if stR.isRestorePod || !stR.directiveApplied {
			t.Fatalf("expected second session to clear isRestorePod and mark applied, got %v/%v", stR.isRestorePod, stR.directiveApplied)
		}
	})

	for _, recovery := range []string{"release_ref", "new_gen_annotation", "abort_annotation"} {
		t.Run("netns_reopen_fence_"+recovery, func(t *testing.T) {
			oldNS := openTestDummyNetNS(t)
			newNS := openTestDummyNetNS(t)
			newDev, newIno := newNS.Inode()
			pod := makeAgentTestGangPod("sbx-0")
			pod.UID = "u-sbx-fence"
			pod.Status.PodIP = "10.1.0.5"
			pod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.5"}}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:        "trainer",
				ContainerID: "containerd://cid-replaced",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			ident, _ := parsePodGangIdentity(pod)
			st, err := newGangPodState(pod, ident)
			if err != nil {
				t.Fatal(err)
			}
			st.netns = oldNS
			st.netnsCID = "cid-orig"
			st.cmdPage = openTestCmdPage(t)
			st.captureRefs = 1
			st.directive = &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 5, Rev: 1,
				Phase: gang.PhaseCutting, Gate: gang.GateHold,
			}

			var openCalls, readyCalls, failReports atomic.Int32
			a := &HibernautAgent{rt: &fakeTestRuntime{pid: 224}, log: logr.Discard()}
			mgr := &gangManager{
				agent:            a,
				podsRootFD:       -1,
				pods:             map[string]*gangPodState{string(pod.UID): st},
				statNetNSInodeFn: func(int) (uint64, uint64, error) { return newDev, newIno, nil },
				openPodNetNSFn: func(string, int) (*dataplane.NetNS, error) {
					openCalls.Add(1)
					return newNS, nil
				},
				readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
				applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					if req.State == gang.MemberFailed {
						failReports.Add(1)
						return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("dropped")
					}
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			wireNoopDataplane(mgr, &readyCalls)
			a.gangMgr = mgr

			// 1st reconcile retires oldNS and drops MemberFailed; 2nd must stay fenced.
			mgr.reconcilePod(context.Background(), pod)
			mgr.reconcilePod(context.Background(), pod)
			if openCalls.Load() != 0 || readyCalls.Load() != 0 || failReports.Load() != 2 {
				t.Fatalf("expected 0 reopen, 0 hvnrdy, 2 MemberFailed, got open=%d ready=%d fail=%d",
					openCalls.Load(), readyCalls.Load(), failReports.Load())
			}
			if st.netns != nil || !st.netnsFailed || oldNS.FD() < 0 {
				t.Fatalf("expected netns=nil, netnsFailed=true, oldNS open, got ns=%v failed=%v fd=%d",
					st.netns, st.netnsFailed, oldNS.FD())
			}

			nextPod := pod
			switch recovery {
			case "release_ref":
				st.releaseCaptureRef()
			case "new_gen_annotation":
				nextPod = stampPodDirective(t, pod, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 6, Rev: 1,
					Phase: gang.PhaseCutting, Gate: gang.GateHold,
				})
				defer st.releaseCaptureRef()
			case "abort_annotation":
				nextPod = stampPodDirective(t, pod, &gang.Directive{
					V: gang.DirectiveVersion, Gang: "g1", Gen: 5, Rev: 2,
					Phase: gang.PhaseAborting, Gate: gang.GateOpen,
				})
				defer st.releaseCaptureRef()
			}

			mgr.reconcilePod(context.Background(), nextPod)
			if openCalls.Load() != 1 || readyCalls.Load() != 1 || failReports.Load() != 2 {
				t.Fatalf("expected single reopen and hvnrdy with no extra MemberFailed, got open=%d ready=%d fail=%d",
					openCalls.Load(), readyCalls.Load(), failReports.Load())
			}
			if st.netns != newNS || st.netnsFailed {
				t.Fatalf("expected netns=newNS and netnsFailed=false, got ns=%v failed=%v", st.netns, st.netnsFailed)
			}
		})
	}

	t.Run("netns_reopen_fence_restore_active_resends_failed", func(t *testing.T) {
		oldNS := openTestDummyNetNS(t)
		newNS := openTestDummyNetNS(t)
		newDev, newIno := newNS.Inode()
		pod := makeAgentTestGangPod("sbx-restore-0")
		pod.UID = "u-sbx-restore-active"
		pod.Status.PodIP = "10.1.0.6"
		pod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.6"}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "trainer",
			ContainerID: "containerd://cid-replaced",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		st.netns = oldNS
		st.netnsCID = "cid-orig"
		st.cmdPage = openTestCmdPage(t)
		st.restoreActive = true
		st.isRestorePod = true
		st.captureRefs = 1
		defer st.releaseCaptureRef()
		st.directive = &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: 5, Rev: 1,
			Phase: gang.PhaseResuming, Gate: gang.GateHold,
		}

		var openCalls, readyCalls, failReports atomic.Int32
		var (
			repMu      sync.Mutex
			lastDetail string
		)
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 225}, log: logr.Discard()}
		mgr := &gangManager{
			agent:            a,
			podsRootFD:       -1,
			pods:             map[string]*gangPodState{string(pod.UID): st},
			statNetNSInodeFn: func(int) (uint64, uint64, error) { return newDev, newIno, nil },
			openPodNetNSFn: func(string, int) (*dataplane.NetNS, error) {
				openCalls.Add(1)
				return newNS, nil
			},
			readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberFailed {
					failReports.Add(1)
					repMu.Lock()
					lastDetail = req.Detail
					repMu.Unlock()
					return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("dropped")
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		wireNoopDataplane(mgr, &readyCalls)
		a.gangMgr = mgr

		// 1st reconcile retires oldNS and drops MemberFailed; 2nd must resend despite restoreActive.
		mgr.reconcilePod(context.Background(), pod)
		mgr.reconcilePod(context.Background(), pod)
		if openCalls.Load() != 0 || readyCalls.Load() != 0 || failReports.Load() != 2 {
			t.Fatalf("expected 0 reopen, 0 hvnrdy, 2 MemberFailed during restoreActive, got open=%d ready=%d fail=%d",
				openCalls.Load(), readyCalls.Load(), failReports.Load())
		}
		if st.netns != nil || !st.netnsFailed || oldNS.FD() < 0 {
			t.Fatalf("expected netns=nil, netnsFailed=true, oldNS open, got ns=%v failed=%v fd=%d",
				st.netns, st.netnsFailed, oldNS.FD())
		}
		ensureErr := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false)
		repMu.Lock()
		gotDetail := lastDetail
		repMu.Unlock()
		if ensureErr == nil || ensureErr.Error() != gotDetail || failReports.Load() != 3 {
			t.Fatalf("expected fenced error matching detail %q and 3 MemberFailed, err=%v fail=%d",
				gotDetail, ensureErr, failReports.Load())
		}

		// A newer generation clears netnsFailed without reopening while restoreActive stays true.
		nextPod := stampPodDirective(t, pod, &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: 6, Rev: 1,
			Phase: gang.PhaseResuming, Gate: gang.GateHold,
		})
		mgr.reconcilePod(context.Background(), nextPod)
		if st.netnsFailed || openCalls.Load() != 0 || readyCalls.Load() != 0 || failReports.Load() != 3 {
			t.Fatalf("expected netnsFailed cleared and restoreActive guard kept, failed=%v open=%d ready=%d fail=%d",
				st.netnsFailed, openCalls.Load(), readyCalls.Load(), failReports.Load())
		}
	})

	t.Run("newer_gen_forming_ingested_before_ensure_and_retired_netns_open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			newNS := openTestDummyNetNS(t)
			pod := makeAgentTestGangPod("sbx-newgen-0")
			pod.UID = "u-sbx-newgen"
			pod.Status.PodIP = "10.1.0.7"
			pod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.7"}}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:        "trainer",
				ContainerID: "containerd://cid-new",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			ident, _ := parsePodGangIdentity(pod)
			st, err := newGangPodState(pod, ident)
			if err != nil {
				t.Fatal(err)
			}
			st.cmdPage = openTestCmdPage(t)
			st.isRestorePod = true
			st.restoreFailedGen = 2
			st.directive = openDir(2, 10)

			var openCalls, readyCalls atomic.Int32
			a := &HibernautAgent{rt: &fakeTestRuntime{pid: 226}, log: logr.Discard()}
			mgr := &gangManager{
				agent:      a,
				podsRootFD: -1,
				pods:       map[string]*gangPodState{string(pod.UID): st},
				openPodNetNSFn: func(string, int) (*dataplane.NetNS, error) {
					openCalls.Add(1)
					return newNS, nil
				},
				readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
				applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
				reportFn: func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			wireNoopDataplane(mgr, &readyCalls)
			a.gangMgr = mgr

			// Same-gen directive keeps ensure skipped and latch intact.
			mgr.reconcilePod(context.Background(), stampPodDirective(t, pod, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 11, Phase: gang.PhaseForming, Gate: gang.GateOpen,
			}))
			if openCalls.Load() != 0 || readyCalls.Load() != 0 || st.restoreFailedGen != 2 || !st.isRestorePod {
				t.Fatalf("expected same-gen to skip ensure, open=%d ready=%d failedGen=%d isRestore=%v",
					openCalls.Load(), readyCalls.Load(), st.restoreFailedGen, st.isRestorePod)
			}

			// Newer-gen Forming clears restoreFailedGen before ensure so netns opens and hvnrdy runs.
			mgr.reconcilePod(context.Background(), stampPodDirective(t, pod, &gang.Directive{
				V: gang.DirectiveVersion, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseForming, Gate: gang.GateOpen,
			}))
			synctest.Wait()
			st.mu.Lock()
			gotNS, isRest, fGen, applied := st.netns, st.isRestorePod, st.restoreFailedGen, st.directiveApplied
			st.mu.Unlock()
			if openCalls.Load() != 1 || readyCalls.Load() != 1 || gotNS != newNS || isRest || fGen != 0 || !applied {
				t.Fatalf("expected single reopen and applied gen 3, open=%d ready=%d ns=%v isRestore=%v failedGen=%d applied=%v",
					openCalls.Load(), readyCalls.Load(), gotNS, isRest, fGen, applied)
			}
		})

		// If netns is retired concurrently during MemberOpen reporting, directiveApplied stays false.
		mgr, st, sess := newTestGangRestoreSession(t, "retire-during-open-ack", 2)
		dir10 := openDir(2, 10)
		st.directive = dir10
		st.isRestorePod = true
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberOpen {
				st.mu.Lock()
				st.retireNetNSLocked()
				st.mu.Unlock()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		if err := sess.completeOpen(context.Background(), st.netns, st.cidr, st.vip, st.ident, false, dir10, true); err != nil {
			t.Fatalf("completeOpen: %v", err)
		}
		st.mu.Lock()
		gotNS, applied := st.netns, st.directiveApplied
		st.mu.Unlock()
		if gotNS != nil || applied {
			t.Fatalf("expected retired netns to keep directiveApplied=false, ns=%v applied=%v", gotNS, applied)
		}
	})
}

func TestGangRestoreFenceReleaseOnAlreadyRestoredRestart(t *testing.T) {
	type cmdWrite struct {
		mode uint32
		gen  uint64
	}
	type restartFixture struct {
		agent             *HibernautAgent
		clientset         *k8sfake.Clientset
		mgr               *gangManager
		pod               *corev1.Pod
		mu                sync.Mutex
		plans             []*dataplane.RulesetPlan
		writes            []cmdWrite
		reports           []gang.ReportRequest
		isRestoreOnEnsure []bool
	}

	withTempKubeletPodsDir := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		origHost, origAlt := hostKubeletPodsDir, altHostKubeletPodsDir
		hostKubeletPodsDir = dir
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origHost
			altHostKubeletPodsDir = origAlt
		})
		return dir
	}

	writeSentinel := func(t *testing.T, podsDir string, pod *corev1.Pod) {
		t.Helper()
		ctrlDir := filepath.Join(podsDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
			t.Fatalf("mkdir control dir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile), []byte("PID=123\n"), 0o644); err != nil {
			t.Fatalf("write restore-complete sentinel: %v", err)
		}
	}

	makeDir := func(phase gang.Phase, gateMode string, gen, rev uint64) *gang.Directive {
		return &gang.Directive{
			V: gang.DirectiveVersion, Gang: "g1", Gen: gen, Rev: rev,
			Phase: phase, Gate: gateMode, Target: 5,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.30", Plug: false}},
		}
	}

	newFixture := func(t *testing.T, uid string, dir *gang.Directive) *restartFixture {
		t.Helper()
		pod := makeAgentTestGangPod("train-0")
		pod.UID = k8stypes.UID(uid)
		pod.Spec.NodeName = "node-1"
		pod.Labels[labelEnabled] = "true"
		pod.Annotations[annRestoreFrom] = "snap-1"
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = "10.116.0.10"
		pod.Status.PodIPs = []corev1.PodIP{{IP: "10.116.0.10"}}
		pod.Status.Conditions = []corev1.PodCondition{{
			Type:               corev1.PodReady,
			Status:             corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute)),
		}}
		pod = stampPodDirective(t, pod, dir)

		ns := openTestDummyNetNS(t)
		cp := openTestCmdPage(t)
		cs := k8sfake.NewSimpleClientset(pod)
		a := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset:              cs,
			dynClient:              dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
		}
		fx := &restartFixture{agent: a, clientset: cs, pod: pod}
		mgr := &gangManager{
			agent:                  a,
			podsRootFD:             -1,
			pods:                   make(map[string]*gangPodState),
			applyTCPSysctlsFn:      func(*dataplane.NetNS) (bool, error) { return true, nil },
			disableTCPMTUProbingFn: func(*dataplane.NetNS) (bool, error) { return true, nil },
			ensureVIPLinkAndRouteFn: func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error) {
				return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
			},
			ensureReadyMarkerFn: func(*dataplane.NetNS) error { return nil },
			readCountersFn:      func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn: func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
				fx.mu.Lock()
				fx.plans = append(fx.plans, plan)
				fx.mu.Unlock()
				return false, nil
			},
			writeCmdPageFn: func(page *gate.CmdPage, mode uint32, gen, target, flags uint64) error {
				fx.mu.Lock()
				fx.writes = append(fx.writes, cmdWrite{mode: mode, gen: gen})
				fx.mu.Unlock()
				return page.Write(mode, gen, target, flags)
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				fx.mu.Lock()
				fx.reports = append(fx.reports, req)
				fx.mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		mgr.ensureDataplaneFn = func(ctx context.Context, st *gangPodState, p *corev1.Pod, forceHold bool) error {
			st.mu.Lock()
			if !st.deleted {
				if st.netns == nil {
					st.netns = ns
				}
				if st.cmdPage == nil {
					st.cmdPage = cp
				}
			}
			isRest := st.isRestorePod
			st.mu.Unlock()
			fx.mu.Lock()
			fx.isRestoreOnEnsure = append(fx.isRestoreOnEnsure, isRest)
			fx.mu.Unlock()
			return mgr.ensurePodDataplaneAndCmd(ctx, st, p, forceHold)
		}
		a.gangMgr = mgr
		fx.mgr = mgr
		return fx
	}

	lookupState := func(t *testing.T, fx *restartFixture) *gangPodState {
		t.Helper()
		fx.mgr.mu.Lock()
		st := fx.mgr.pods[string(fx.pod.UID)]
		fx.mgr.mu.Unlock()
		if st == nil {
			t.Fatal("expected gangPodState to exist")
		}
		return st
	}

	countReports := func(fx *restartFixture, state gang.MemberState, gen uint64) int {
		fx.mu.Lock()
		defer fx.mu.Unlock()
		n := 0
		for _, r := range fx.reports {
			if r.State == state && r.Gang.Gen == gen {
				n++
			}
		}
		return n
	}

	t.Run("restore_done_running_open_then_quiescing_hold", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			runDir := makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10)
			fx := newFixture(t, "u-restart-run", runDir)

			// Initial reconcile without sentinel or restore-done stays closed.
			fx.mgr.reconcilePod(context.Background(), fx.pod)
			synctest.Wait()
			st := lookupState(t, fx)
			if !st.isRestorePod || !st.plugged || st.directiveApplied ||
				len(fx.plans) != 1 || len(fx.plans[0].Config.Peers) != 0 || len(fx.writes) != 0 {
				t.Fatalf("expected closed initial state, isRestore=%v plugged=%v applied=%v plans=%d writes=%+v",
					st.isRestorePod, st.plugged, st.directiveApplied, len(fx.plans), fx.writes)
			}

			// Stamp restore-done=true and reconcile: nft opens, ModeOpen written, directiveApplied=true.
			donePod := fx.pod.DeepCopy()
			donePod.Annotations[annRestoreDone] = "true"
			fx.mgr.reconcilePod(context.Background(), donePod)
			synctest.Wait()
			if st.isRestorePod || st.plugged || !st.directiveApplied || !planHasUnpluggedPeer(fx.plans[len(fx.plans)-1]) {
				t.Fatalf("expected open state after restore-done, isRestore=%v plugged=%v applied=%v",
					st.isRestorePod, st.plugged, st.directiveApplied)
			}
			if len(fx.writes) != 1 || fx.writes[0] != (cmdWrite{mode: gate.ModeOpen, gen: 2}) {
				t.Fatalf("expected single ModeOpen gen 2 write, got %+v", fx.writes)
			}

			// Next cut: gen 3 Quiescing/Hold writes ModeHold and reports MemberHeld.
			holdPod := stampPodDirective(t, donePod, makeDir(gang.PhaseQuiescing, gang.GateHold, 3, 1))
			fx.mgr.reconcilePod(context.Background(), holdPod)
			synctest.Wait()
			if len(fx.writes) != 2 || fx.writes[1] != (cmdWrite{mode: gate.ModeHold, gen: 3}) {
				t.Fatalf("expected ModeHold gen 3 write, got %+v", fx.writes)
			}
			if got := countReports(fx, gang.MemberHeld, 3); got != 1 {
				t.Fatalf("expected 1 MemberHeld gen 3 report, got %d (all=%+v)", got, fx.reports)
			}
		})
	})

	t.Run("restore_done_resuming_open_sends_member_open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			resDir := makeDir(gang.PhaseResuming, gang.GateOpen, 2, 10)
			fx := newFixture(t, "u-restart-resuming", resDir)

			fx.mgr.reconcilePod(context.Background(), fx.pod)
			synctest.Wait()
			st := lookupState(t, fx)
			if !st.isRestorePod || !st.plugged || st.directiveApplied || len(fx.writes) != 0 ||
				countReports(fx, gang.MemberOpen, 2) != 0 {
				t.Fatalf("expected closed initial Resuming/Open state, isRestore=%v plugged=%v applied=%v writes=%+v reports=%+v",
					st.isRestorePod, st.plugged, st.directiveApplied, fx.writes, fx.reports)
			}

			donePod := fx.pod.DeepCopy()
			donePod.Annotations[annRestoreDone] = "true"
			fx.mgr.reconcilePod(context.Background(), donePod)
			synctest.Wait()
			if st.isRestorePod || st.plugged || !st.directiveApplied || !planHasUnpluggedPeer(fx.plans[len(fx.plans)-1]) {
				t.Fatalf("expected open Resuming/Open state, isRestore=%v plugged=%v applied=%v",
					st.isRestorePod, st.plugged, st.directiveApplied)
			}
			if len(fx.writes) != 1 || fx.writes[0] != (cmdWrite{mode: gate.ModeOpen, gen: 2}) {
				t.Fatalf("expected ModeOpen gen 2 write, got %+v", fx.writes)
			}
			if got := countReports(fx, gang.MemberOpen, 2); got != 1 {
				t.Fatalf("expected 1 MemberOpen gen 2 report, got %d (all=%+v)", got, fx.reports)
			}
		})
	})

	for _, proof := range []string{"local_sentinel", "in_memory_completed"} {
		t.Run(proof+"_opens_immediately_without_closed_dip", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				podsDir := withTempKubeletPodsDir(t)
				fx := newFixture(t, "u-restart-"+proof, makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
				if proof == "local_sentinel" {
					writeSentinel(t, podsDir, fx.pod)
				} else {
					fx.agent.resumedAt = map[string]time.Time{string(fx.pod.UID): time.Now()}
					// Calling before state exists is a no-op; subsequent creation reads resumedAt.
					fx.mgr.markPodRestoreCompleted(context.Background(), fx.pod)
				}

				fx.mgr.reconcilePod(context.Background(), fx.pod)
				synctest.Wait()
				st := lookupState(t, fx)
				if len(fx.isRestoreOnEnsure) != 1 || fx.isRestoreOnEnsure[0] {
					t.Fatalf("expected isRestorePod=false on first ensure, got %+v", fx.isRestoreOnEnsure)
				}
				if len(fx.plans) == 0 {
					t.Fatal("expected at least one nft plan")
				}
				for i, plan := range fx.plans {
					if !planHasUnpluggedPeer(plan) {
						t.Fatalf("unexpected closed nft dip at plan[%d]: peers=%+v", i, plan.Config.Peers)
					}
				}
				if st.isRestorePod || st.plugged || !st.directiveApplied {
					t.Fatalf("expected open applied state, isRestore=%v plugged=%v applied=%v",
						st.isRestorePod, st.plugged, st.directiveApplied)
				}
				if len(fx.writes) != 1 || fx.writes[0] != (cmdWrite{mode: gate.ModeOpen, gen: 2}) {
					t.Fatalf("expected ModeOpen gen 2 write, got %+v", fx.writes)
				}
			})
		})
	}

	t.Run("mark_pod_restore_completed_without_restore_done_patch", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			fx := newFixture(t, "u-restart-mark", makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))

			fx.mgr.reconcilePod(context.Background(), fx.pod)
			synctest.Wait()
			st := lookupState(t, fx)
			if !st.isRestorePod || !st.plugged || st.directiveApplied {
				t.Fatalf("expected closed initial state, isRestore=%v plugged=%v applied=%v",
					st.isRestorePod, st.plugged, st.directiveApplied)
			}

			// Release with restore-done still missing.
			fx.mgr.markPodRestoreCompleted(context.Background(), fx.pod)
			synctest.Wait()
			if st.isRestorePod || st.plugged || !st.directiveApplied || !planHasUnpluggedPeer(fx.plans[len(fx.plans)-1]) {
				t.Fatalf("expected open state after markPodRestoreCompleted, isRestore=%v plugged=%v applied=%v",
					st.isRestorePod, st.plugged, st.directiveApplied)
			}
			if len(fx.writes) != 1 || fx.writes[0] != (cmdWrite{mode: gate.ModeOpen, gen: 2}) {
				t.Fatalf("expected ModeOpen gen 2 write, got %+v", fx.writes)
			}

			// Next gen 3 Quiescing/Hold succeeds while restore-done is still missing.
			holdPod := stampPodDirective(t, fx.pod, makeDir(gang.PhaseQuiescing, gang.GateHold, 3, 1))
			fx.mgr.reconcilePod(context.Background(), holdPod)
			synctest.Wait()
			if len(fx.writes) != 2 || fx.writes[1] != (cmdWrite{mode: gate.ModeHold, gen: 3}) {
				t.Fatalf("expected ModeHold gen 3 write, got %+v", fx.writes)
			}
			if got := countReports(fx, gang.MemberHeld, 3); got != 1 {
				t.Fatalf("expected 1 MemberHeld gen 3 report, got %d", got)
			}
		})

		// When state exists without a dataplane yet, markPodRestoreCompleted runs reconcilePod and opens.
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			fx := newFixture(t, "u-restart-mark-nodp", makeDir(gang.PhaseResuming, gang.GateOpen, 2, 10))
			st, err := fx.mgr.getOrCreateState(fx.pod)
			if err != nil || !st.isRestorePod {
				t.Fatalf("expected fenced initial state without dataplane, st=%v err=%v", st, err)
			}
			fx.mgr.markPodRestoreCompleted(context.Background(), fx.pod)
			synctest.Wait()
			if st.isRestorePod || st.plugged || !st.directiveApplied || countReports(fx, gang.MemberOpen, 2) != 1 {
				t.Fatalf("expected reconcilePod to open and send MemberOpen, isRestore=%v plugged=%v applied=%v reports=%+v",
					st.isRestorePod, st.plugged, st.directiveApplied, fx.reports)
			}
		})
	})

	t.Run("mark_pod_restore_completed_does_not_block_on_hung_member_ready", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			fx := newFixture(t, "u-restart-mark-hung", makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
			tokPath := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokPath, []byte("test-token"), 0o600); err != nil {
				t.Fatalf("write token: %v", err)
			}
			readyEntered := make(chan struct{})
			releaseReady := make(chan struct{})
			var readyOnce sync.Once
			var readyCalls atomic.Int32
			fx.agent.saTokenPath = tokPath
			fx.agent.controllerServiceURL = "http://controller.invalid"
			fx.agent.customControllerHTTPClient = &http.Client{
				Transport: gangFenceRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					var req gang.ReportRequest
					_ = json.NewDecoder(r.Body).Decode(&req)
					if req.State == gang.MemberReady {
						readyCalls.Add(1)
						readyOnce.Do(func() { close(readyEntered) })
						select {
						case <-releaseReady:
						case <-r.Context().Done():
							return nil, r.Context().Err()
						}
					}
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
					}, nil
				}),
			}

			st, err := fx.mgr.getOrCreateState(fx.pod)
			if err != nil || !st.isRestorePod {
				t.Fatalf("expected fenced initial state without dataplane, st=%v err=%v", st, err)
			}
			callCtx, cancelCall := context.WithCancel(context.Background())
			defer cancelCall()
			start := time.Now()
			fx.mgr.markPodRestoreCompleted(callCtx, fx.pod)
			if elapsed := time.Since(start); elapsed != 0 {
				t.Fatalf("expected markPodRestoreCompleted to return immediately, elapsed=%s", elapsed)
			}
			synctest.Wait()
			select {
			case <-readyEntered:
			default:
				t.Fatal("expected async reconcilePod to reach hung MemberReady RPC")
			}
			st.mu.Lock()
			isRest, applied, readyDone := st.isRestorePod, st.directiveApplied, st.readyReported
			st.mu.Unlock()
			if isRest || !applied || readyDone {
				t.Fatalf("expected open state while MemberReady hangs, isRestore=%v applied=%v readyReported=%v",
					isRest, applied, readyDone)
			}

			// Canceling the caller context must not abort the detached reconcilePod.
			cancelCall()
			synctest.Wait()
			close(releaseReady)
			synctest.Wait()
			st.mu.Lock()
			readyDone = st.readyReported
			st.mu.Unlock()
			if !readyDone || readyCalls.Load() != 1 {
				t.Fatalf("expected single MemberReady to complete after release, readyReported=%v calls=%d",
					readyDone, readyCalls.Load())
			}
		})
	})

	t.Run("mark_pod_restore_completed_bounds_and_cancels_blocked_resolve", func(t *testing.T) {
		setRunningContainer := func(pod *corev1.Pod) {
			ctrName := "trainer"
			if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
				ctrName = pod.Spec.Containers[0].Name
			}
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:        ctrName,
				ContainerID: "containerd://ctr-resolve-1",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
		}

		// Bare &gangManager{} (lazy lifecycle context init): close() cancels a
		// detached reconcile blocked inside ResolveContainer while holding st.mu.
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			fx := newFixture(t, "u-restart-resolve-close", makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
			setRunningContainer(fx.pod)
			fx.mgr.ensureDataplaneFn = nil

			type ctxObs struct {
				hasDone     bool
				hasDeadline bool
				deadline    time.Time
			}
			entered := make(chan ctxObs, 1)
			exited := make(chan error, 1)
			release := make(chan struct{})
			defer close(release)
			var calls atomic.Int32
			fx.agent.rt = &blockingResolveRuntime{
				resolveFn: func(ctx context.Context, _ string) (int, *specs.Spec, error) {
					calls.Add(1)
					dl, ok := ctx.Deadline()
					entered <- ctxObs{hasDone: ctx.Done() != nil, hasDeadline: ok, deadline: dl}
					select {
					case <-ctx.Done():
						exited <- ctx.Err()
						return 0, nil, ctx.Err()
					case <-release:
						err := errors.New("test released")
						exited <- err
						return 0, nil, err
					}
				},
			}

			st, err := fx.mgr.getOrCreateState(fx.pod)
			if err != nil || !st.isRestorePod {
				t.Fatalf("expected fenced initial state without dataplane, st=%v err=%v", st, err)
			}
			callCtx, cancelCall := context.WithCancel(context.Background())
			defer cancelCall()
			start := time.Now()
			fx.mgr.markPodRestoreCompleted(callCtx, fx.pod)
			synctest.Wait()

			var obs ctxObs
			select {
			case obs = <-entered:
			default:
				t.Fatal("expected detached reconcilePod to enter ResolveContainer")
			}
			if !obs.hasDone || !obs.hasDeadline {
				t.Fatalf("expected non-nil Done and finite deadline, got hasDone=%v hasDeadline=%v", obs.hasDone, obs.hasDeadline)
			}
			if rem := obs.deadline.Sub(start); rem <= 0 || rem > detachedReconcileTimeout {
				t.Fatalf("expected deadline within (0, %s], got %s", detachedReconcileTimeout, rem)
			}
			if st.mu.TryLock() {
				st.mu.Unlock()
				t.Fatal("expected ResolveContainer to be invoked while holding st.mu")
			}

			// Canceling the caller context must not abort the detached reconcile.
			cancelCall()
			time.Sleep(50 * time.Millisecond)
			synctest.Wait()
			select {
			case err := <-exited:
				t.Fatalf("caller cancellation aborted ResolveContainer prematurely: %v", err)
			default:
			}

			closeStart := time.Now()
			closeDone := make(chan struct{})
			go func() {
				fx.mgr.close()
				close(closeDone)
			}()
			synctest.Wait()
			select {
			case <-closeDone:
			default:
				t.Fatal("expected mgr.close() to unblock ResolveContainer without deadlocking")
			}
			if elapsed := time.Since(closeStart); elapsed >= time.Second {
				t.Fatalf("expected mgr.close() to return in < 1s, took %s", elapsed)
			}
			select {
			case err := <-exited:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected ResolveContainer canceled by close(), got %v", err)
				}
			default:
				t.Fatal("expected ResolveContainer to exit on mgr.close()")
			}

			// Calling markPodRestoreCompleted after close() is a no-op.
			fx.mgr.markPodRestoreCompleted(context.Background(), fx.pod)
			synctest.Wait()
			if calls.Load() != 1 {
				t.Fatalf("expected 1 total ResolveContainer call, got %d", calls.Load())
			}
		})

		// Without close(), the detached reconcile aborts at its finite deadline.
		synctest.Test(t, func(t *testing.T) {
			withTempKubeletPodsDir(t)
			fx := newFixture(t, "u-restart-resolve-dl", makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
			setRunningContainer(fx.pod)
			fx.mgr.ensureDataplaneFn = nil

			entered := make(chan struct{}, 1)
			exited := make(chan error, 1)
			release := make(chan struct{})
			defer close(release)
			fx.agent.rt = &blockingResolveRuntime{
				resolveFn: func(ctx context.Context, _ string) (int, *specs.Spec, error) {
					entered <- struct{}{}
					select {
					case <-ctx.Done():
						exited <- ctx.Err()
						return 0, nil, ctx.Err()
					case <-release:
						err := errors.New("test released")
						exited <- err
						return 0, nil, err
					}
				},
			}
			if _, err := fx.mgr.getOrCreateState(fx.pod); err != nil {
				t.Fatalf("getOrCreateState: %v", err)
			}
			fx.mgr.markPodRestoreCompleted(context.Background(), fx.pod)
			synctest.Wait()
			select {
			case <-entered:
			default:
				t.Fatal("expected detached reconcilePod to enter ResolveContainer")
			}
			time.Sleep(detachedReconcileTimeout - time.Millisecond)
			synctest.Wait()
			select {
			case err := <-exited:
				t.Fatalf("ResolveContainer exited before deadline: %v", err)
			default:
			}
			time.Sleep(time.Millisecond)
			synctest.Wait()
			select {
			case err := <-exited:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected DeadlineExceeded, got %v", err)
				}
			default:
				t.Fatal("expected ResolveContainer to exit when detached deadline expired")
			}
		})

		// Real wall-clock check via initGangManager (eager lifecycle context init).
		t.Run("init_gang_manager_wall_clock", func(t *testing.T) {
			withTempKubeletPodsDir(t)
			origProbe := probeGangRejectSupportFn
			probeGangRejectSupportFn = func() bool { return false }
			t.Cleanup(func() { probeGangRejectSupportFn = origProbe })
			t.Setenv(gang.EnvMultiNodeEnabled, "true")
			t.Setenv(gang.EnvMultiNodeConntrackPrimer, "auto")
			t.Setenv(gang.EnvMultiNodeRestoreMSSFix, "criu")

			fx := newFixture(t, "u-restart-resolve-init", makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
			setRunningContainer(fx.pod)
			entered := make(chan struct{}, 1)
			exited := make(chan error, 1)
			release := make(chan struct{})
			fx.agent.rt = &blockingResolveRuntime{
				resolveFn: func(ctx context.Context, _ string) (int, *specs.Spec, error) {
					entered <- struct{}{}
					select {
					case <-ctx.Done():
						exited <- ctx.Err()
						return 0, nil, ctx.Err()
					case <-release:
						err := errors.New("test released")
						exited <- err
						return 0, nil, err
					}
				},
			}
			if err := fx.agent.initGangManager(); err != nil {
				t.Fatalf("initGangManager: %v", err)
			}
			mgr := fx.agent.gangMgr
			defer mgr.close()
			defer close(release)
			if _, err := mgr.getOrCreateState(fx.pod); err != nil {
				t.Fatalf("getOrCreateState: %v", err)
			}
			mgr.markPodRestoreCompleted(context.Background(), fx.pod)
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for ResolveContainer")
			}
			closeDone := make(chan struct{})
			go func() {
				mgr.close()
				close(closeDone)
			}()
			select {
			case <-closeDone:
			case <-time.After(time.Second):
				t.Fatal("mgr.close() did not return within 1s")
			}
			select {
			case err := <-exited:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected ResolveContainer canceled, got %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("ResolveContainer did not exit within 1s")
			}
		})
	})

	for _, branch := range []string{"restore_pod_once", "reconcile_node"} {
		t.Run("already_restored_"+branch+"_releases_before_patch", func(t *testing.T) {
			podsDir := withTempKubeletPodsDir(t)
			origMeta := gceMetadataBaseURL
			origInhibit := startShutdownInhibitorFn
			gceMetadataBaseURL = ""
			startShutdownInhibitorFn = nil
			t.Cleanup(func() {
				gceMetadataBaseURL = origMeta
				startShutdownInhibitorFn = origInhibit
			})
			synctest.Test(t, func(t *testing.T) {
				fx := newFixture(t, "u-restart-"+branch, makeDir(gang.PhaseRunning, gang.GateOpen, 2, 10))
				fx.mgr.reconcilePod(context.Background(), fx.pod)
				synctest.Wait()
				st := lookupState(t, fx)
				if !st.isRestorePod || !st.plugged || st.directiveApplied {
					t.Fatalf("expected closed initial state, isRestore=%v plugged=%v applied=%v",
						st.isRestorePod, st.plugged, st.directiveApplied)
				}

				writeSentinel(t, podsDir, fx.pod)
				var patchCalls atomic.Int32
				var openBeforePatch, resumedBeforePatch atomic.Bool
				fx.clientset.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					if patchCalls.Add(1) == 1 {
						st.mu.Lock()
						openBeforePatch.Store(!st.isRestorePod && !st.plugged && st.directiveApplied)
						st.mu.Unlock()
						resumedBeforePatch.Store(fx.agent.hasInMemoryCompletedRestore(string(fx.pod.UID)))
					}
					return true, nil, apierrors.NewServiceUnavailable("apiserver down")
				})

				if branch == "restore_pod_once" {
					fx.agent.restorePodOnce(context.Background(), fx.pod, "snap-1")
				} else {
					fx.agent.reconcileNode(context.Background())
					defer fx.agent.syncShutdownInhibitor(false)
				}
				time.Sleep(5 * time.Second)
				synctest.Wait()

				if patchCalls.Load() == 0 || !openBeforePatch.Load() || !resumedBeforePatch.Load() {
					t.Fatalf("expected fence released and resumedAt set before failing patch, patches=%d open=%v resumed=%v",
						patchCalls.Load(), openBeforePatch.Load(), resumedBeforePatch.Load())
				}
				if len(fx.writes) != 1 || fx.writes[0] != (cmdWrite{mode: gate.ModeOpen, gen: 2}) {
					t.Fatalf("expected ModeOpen gen 2 write, got %+v", fx.writes)
				}
				gotPod, err := fx.clientset.CoreV1().Pods(fx.pod.Namespace).Get(context.Background(), fx.pod.Name, metav1.GetOptions{})
				if err != nil || gotPod.Annotations[annRestoreDone] != "" {
					t.Fatalf("expected restore-done patch to remain missing, pod=%v err=%v", gotPod, err)
				}
			})
		})
	}

	for _, mode := range []string{"abort_session", "pre_restore", "restore_active"} {
		t.Run("negative_stays_fenced_"+mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				withTempKubeletPodsDir(t)
				mgr, st, sess := newTestGangRestoreSession(t, "neg-"+mode, 2)
				mgr.applyTCPSysctlsFn = func(*dataplane.NetNS) (bool, error) { return true, nil }
				mgr.disableTCPMTUProbingFn = func(*dataplane.NetNS) (bool, error) { return true, nil }
				mgr.ensureVIPLinkAndRouteFn = func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error) {
					return dataplane.UplinkInfo{Name: "eth0", MTU: 1460}, nil
				}
				mgr.ensureReadyMarkerFn = func(*dataplane.NetNS) error { return nil }
				sess.pod.Annotations[annRestoreFrom] = "snap-1"
				if err := st.cmdPage.Write(gate.ModeHold, 2, 5, 0); err != nil {
					t.Fatal(err)
				}
				beforeCmd, err := st.cmdPage.Read()
				if err != nil {
					t.Fatal(err)
				}
				resDir := makeDir(gang.PhaseResuming, gang.GateOpen, 2, 11)
				st.mu.Lock()
				st.isRestorePod = true
				st.directive = resDir
				st.directiveApplied = false
				st.mu.Unlock()

				var openNFT, cmdWrites, openReports atomic.Int32
				mgr.applyRulesetFn = func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
					if planHasUnpluggedPeer(plan) {
						openNFT.Add(1)
					}
					return false, nil
				}
				mgr.writeCmdPageFn = func(*gate.CmdPage, uint32, uint64, uint64, uint64) error {
					cmdWrites.Add(1)
					return nil
				}
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					if req.State == gang.MemberOpen {
						openReports.Add(1)
					}
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}

				switch mode {
				case "abort_session":
					sess.AbortBeforeRestore(context.Background(), "failed", false)
					sess.Close()
				case "pre_restore":
					mgr.agent.reportGangPreRestoreFailed(context.Background(), sess.pod, "failed", false)
					sess.Close()
				case "restore_active":
					// Keep restoreActive=true and restoreFailedGen=0.
				}

				mgr.agent.mu.Lock()
				mgr.agent.resumedAt = map[string]time.Time{string(sess.pod.UID): time.Now()}
				mgr.agent.mu.Unlock()

				for _, ann := range []string{annRestoreDone, "hibernaut.gke.io/cold-restarted"} {
					donePod := stampPodDirective(t, sess.pod, resDir)
					donePod.Annotations[ann] = "true"
					mgr.reconcilePod(context.Background(), donePod)
					mgr.markPodRestoreCompleted(context.Background(), donePod)
				}
				synctest.Wait()

				if openNFT.Load() != 0 || cmdWrites.Load() != 0 || openReports.Load() != 0 {
					t.Fatalf("expected zero open nft/gate write/MemberOpen, got nft=%d cmd=%d open=%d",
						openNFT.Load(), cmdWrites.Load(), openReports.Load())
				}
				if afterCmd, err := st.cmdPage.Read(); err != nil || afterCmd != beforeCmd {
					t.Fatalf("expected cmdPage unchanged, before=%+v after=%+v err=%v", beforeCmd, afterCmd, err)
				}
				st.mu.Lock()
				isRest, applied, fGen, active := st.isRestorePod, st.directiveApplied, st.restoreFailedGen, st.restoreActive
				st.mu.Unlock()
				if !isRest || applied {
					t.Fatalf("expected isRestorePod=true and directiveApplied=false, got %v/%v", isRest, applied)
				}
				if mode == "restore_active" && (!active || fGen != 0) {
					t.Fatalf("expected active=true failedGen=0, got %v/%d", active, fGen)
				}
				if mode != "restore_active" && (active || fGen != 2) {
					t.Fatalf("expected active=false failedGen=2, got %v/%d", active, fGen)
				}
			})
		})
	}
}
