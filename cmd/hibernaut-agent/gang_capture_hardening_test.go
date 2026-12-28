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
	"encoding/json"
	"errors"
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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

func stampTestGangDirective(t *testing.T, pod *corev1.Pod, dir gang.Directive) {
	t.Helper()
	if dir.V == 0 {
		dir.V = gang.DirectiveVersion
	}
	raw, err := json.Marshal(dir)
	if err != nil {
		t.Fatalf("marshal directive: %v", err)
	}
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	pod.Annotations[gang.AnnGangDirective] = string(raw)
}

func writeTestSAToken(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestGangRollbackCooldownBypassForOrderedCapture(t *testing.T) {
	disableTestGCEMetadata(t)

	runningDir := gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 1, Rev: 1, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	cuttingDir := gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseCutting, Gate: gang.GateHold, Capture: true}
	escalatingDir := gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseEscalating, Gate: gang.GateHold, Capture: true}

	for _, tc := range []struct {
		name       string
		cachedDir  gang.Directive
		liveDir    gang.Directive
		reason     string
		deleting   bool
		wantBypass bool
	}{
		{name: "peer_cutting_bypasses", cachedDir: cuttingDir, liveDir: cuttingDir, reason: "GangEscalation", wantBypass: true},
		{name: "escalating_bypasses", cachedDir: escalatingDir, liveDir: escalatingDir, reason: "GangEscalation", wantBypass: true},
		{name: "stale_running_live_cutting_prestop", cachedDir: runningDir, liveDir: cuttingDir, reason: "KubeletPreStopHook", wantBypass: true},
		{name: "stale_running_live_cutting_deleting", cachedDir: runningDir, liveDir: cuttingDir, reason: "PodTerminating", deleting: true, wantBypass: true},
		{name: "ordinary_spot_retry_cooled_down", cachedDir: runningDir, liveDir: runningDir, reason: "GCESpotPreemption", wantBypass: false},
		{name: "ordinary_prestop_retry_cooled_down", cachedDir: runningDir, liveDir: runningDir, reason: "KubeletPreStopHook", wantBypass: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cachedPod := makeAgentTestGangPod("train-0")
			cachedPod.UID = k8stypes.UID("u-cd-" + tc.name)
			stampTestGangDirective(t, cachedPod, tc.cachedDir)
			if tc.deleting {
				now := metav1.Now()
				cachedPod.DeletionTimestamp = &now
			}
			livePod := cachedPod.DeepCopy()
			stampTestGangDirective(t, livePod, tc.liveDir)

			ident, _ := parsePodGangIdentity(cachedPod)
			st, err := newGangPodState(cachedPod, ident)
			if err != nil {
				t.Fatal(err)
			}
			a := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:  "node-0",
				clientset: k8sfake.NewSimpleClientset(livePod),
				log:       logr.Discard(),
			}
			var reports []gang.ReportRequest
			mgr := &gangManager{
				agent:      a,
				podsRootFD: -1,
				pods:       map[string]*gangPodState{string(cachedPod.UID): st},
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reports = append(reports, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			a.gangMgr = mgr
			mgr.recordCutRollback(string(cachedPod.UID), "transient rollback")

			// rt is nil and ContainerStatuses is empty, so a bypassed capture latches
			// capturedPods and exits cleanly at resolvePodContainerID reporting MemberFailed.
			a.capturePodOnce(context.Background(), cachedPod, tc.reason)
			gotBypass := a.capturedPods[string(cachedPod.UID)]
			if gotBypass != tc.wantBypass {
				t.Fatalf("bypassed = %v, want %v (reports=%+v)", gotBypass, tc.wantBypass, reports)
			}
			if tc.wantBypass {
				if len(reports) != 1 || reports[0].State != gang.MemberFailed || reports[0].Gang.Gen != 2 {
					t.Fatalf("expected 1 MemberFailed for gen 2, got %+v", reports)
				}
			} else if len(reports) != 0 {
				t.Fatalf("expected 0 reports while cooled down, got %+v", reports)
			}
		})
	}

	t.Run("gang_begin_cut_applies_fresher_pod_directive_without_cut_rpc", func(t *testing.T) {
		var cutCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cutCalls.Add(1)
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
		}))
		defer srv.Close()

		pod := makeAgentTestGangPod("train-0")
		pod.UID = "u-fresh-dir"
		pod.Status.PodIP = "10.1.0.1"
		pod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.1"}}
		stampTestGangDirective(t, pod, runningDir)
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		st.netns = openTestDummyNetNS(t)
		st.cmdPage = openTestCmdPage(t)
		st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}

		livePod := pod.DeepCopy()
		stampTestGangDirective(t, livePod, cuttingDir)

		a := &HibernautAgent{
			nodeName:                   "node-0",
			controllerServiceURL:       srv.URL,
			customControllerHTTPClient: srv.Client(),
			saTokenPath:                writeTestSAToken(t),
			log:                        logr.Discard(),
		}
		mgr := &gangManager{
			agent:             a,
			podsRootFD:        -1,
			pods:              map[string]*gangPodState{string(pod.UID): st},
			ensureDataplaneFn: func(context.Context, *gangPodState, *corev1.Pod, bool) error { return nil },
			readCountersFn:    func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
			applyRulesetFn:    func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
			listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
				return nil, nil
			},
		}
		a.gangMgr = mgr

		sess := a.gangBeginCut(context.Background(), livePod, captureIntent{shouldCapture: true, reasonLabel: "GangEscalation"})
		if err := sess.Wait(context.Background()); err != nil {
			sess.Close()
			t.Fatalf("gangBeginCut Wait: %v", err)
		}
		if cutCalls.Load() != 0 {
			sess.Close()
			t.Fatalf("expected 0 redundant gang-cut-request RPCs, got %d", cutCalls.Load())
		}
		// activeCuts stays held after Wait completes until Close runs.
		mgr.mu.Lock()
		heldBeforeClose := mgr.activeCuts[string(pod.UID)]
		mgr.mu.Unlock()
		if !heldBeforeClose {
			sess.Close()
			t.Fatal("expected activeCuts held after Wait until Close")
		}
		sess.Close()
		mgr.mu.Lock()
		heldAfterClose := mgr.activeCuts[string(pod.UID)]
		mgr.mu.Unlock()
		if heldAfterClose {
			t.Fatal("expected activeCuts cleared on Close")
		}
	})
}

func TestGangPreemptionCutReasonAndNotifyHardening(t *testing.T) {
	disableTestGCEMetadata(t)

	t.Run("pending_stop_and_host_maintenance_reasons", func(t *testing.T) {
		pod := makeAgentTestGangPod("train-0")
		pod.UID = "u-reason"

		a := &HibernautAgent{
			nodeName:               "node-0",
			shutdownDetailsPending: true,
			spotPreempted:          false,
			log:                    logr.Discard(),
		}
		if !a.isGCEPendingStopOnly() {
			t.Fatal("expected isGCEPendingStopOnly=true")
		}
		if got := a.gcePreemptionGangCutReason(); got != gang.CutReasonNodeShutdown {
			t.Fatalf("gcePreemptionGangCutReason = %q, want %q", got, gang.CutReasonNodeShutdown)
		}
		intent := a.classifyCaptureIntent(context.Background(), pod, "GCESpotPreemption")
		if !intent.shouldCapture || !intent.isPendingStop || intent.reasonLabel != "GCESpotPreemption" {
			t.Fatalf("unexpected intent: %+v", intent)
		}
		if got := classifyGangCutReason(pod, intent); got != gang.CutReasonNodeShutdown {
			t.Fatalf("classifyGangCutReason(pendingStop) = %q, want %q", got, gang.CutReasonNodeShutdown)
		}

		a.spotPreempted = true
		a.gcePreemptedTrue = true
		if a.isGCEPendingStopOnly() || a.gcePreemptionGangCutReason() != gang.CutReasonSpot {
			t.Fatalf("expected spot when spotPreempted=true, got pending=%v reason=%q", a.isGCEPendingStopOnly(), a.gcePreemptionGangCutReason())
		}
		if got := classifyGangCutReason(pod, captureIntent{reasonLabel: "GCESpotPreemption"}); got != gang.CutReasonSpot {
			t.Fatalf("classifyGangCutReason(spot) = %q, want %q", got, gang.CutReasonSpot)
		}

		a.gcePreemptedTrue = false
		a.gceHostMaintenance = true
		if got := a.gcePreemptionGangCutReason(); got != gang.CutReasonHostMaintenance {
			t.Fatalf("gcePreemptionGangCutReason(maint) = %q, want %q", got, gang.CutReasonHostMaintenance)
		}
		if got := classifyGangCutReason(pod, captureIntent{reasonLabel: "GCESpotPreemption", isHostMaintenance: true}); got != gang.CutReasonHostMaintenance {
			t.Fatalf("classifyGangCutReason(maint) = %q, want %q", got, gang.CutReasonHostMaintenance)
		}
	})

	t.Run("notify_preemption_filters_dedup_throttle_and_save_estimate", func(t *testing.T) {
		origDelay := gangPreemptNotifyRetryDelay
		gangPreemptNotifyRetryDelay = 60 * time.Millisecond
		t.Cleanup(func() { gangPreemptNotifyRetryDelay = origDelay })

		var (
			mu       sync.Mutex
			reqs     []gang.CutRequest
			fail503  atomic.Bool
			blockUID atomic.Value
			entered  = make(chan struct{}, 4)
			release  = make(chan struct{})
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req gang.CutRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			reqs = append(reqs, req)
			mu.Unlock()
			if b, _ := blockUID.Load().(string); b != "" && req.ExpectedPodUID == b {
				entered <- struct{}{}
				<-release
			}
			if fail503.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(gang.RPCResponse{Error: "busy", RetryAfterMs: 1})
				return
			}
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
		}))
		defer srv.Close()

		addState := func(pods map[string]*gangPodState, uid string, mutate func(*gangPodState)) *gangPodState {
			p := makeAgentTestGangPod("train-0")
			p.UID = k8stypes.UID(uid)
			ident, _ := parsePodGangIdentity(p)
			st, err := newGangPodState(p, ident)
			if err != nil {
				t.Fatal(err)
			}
			st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 1, Rev: 1, Phase: gang.PhaseRunning}
			if mutate != nil {
				mutate(st)
			}
			pods[uid] = st
			return st
		}

		pods := make(map[string]*gangPodState)
		addState(pods, "u-dir-cap", func(st *gangPodState) {
			st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 1, Rev: 2, Phase: gang.PhaseCutting, Capture: true}
		})
		addState(pods, "u-active-cap", nil)
		addState(pods, "u-captured", nil)
		addState(pods, "u-unprot", func(st *gangPodState) { st.ncclUnprotected = true })
		addState(pods, "u-unalign", func(st *gangPodState) { st.ncclUnalignable = true })
		eligible := addState(pods, "u-ref-only", func(st *gangPodState) { st.captureRefs = 1 })

		target, ok := resolvePodMigrationTarget(eligible.pod)
		if !ok {
			t.Fatal("resolvePodMigrationTarget failed")
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": target.HibernautName, "namespace": "default"},
			"status":     map[string]any{"lastSnapshotDuration": "42.2s"},
		}}
		listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
		a := &HibernautAgent{
			nodeName:                   "node-0",
			dynClient:                  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			controllerServiceURL:       srv.URL,
			customControllerHTTPClient: srv.Client(),
			saTokenPath:                writeTestSAToken(t),
			activeCaptures:             map[string]chan struct{}{"u-active-cap": make(chan struct{})},
			capturedPods:               map[string]bool{"u-captured": true},
			log:                        logr.Discard(),
		}
		mgr := &gangManager{agent: a, podsRootFD: -1, pods: pods}
		a.gangMgr = mgr

		blockUID.Store("u-ref-only")
		mgr.notifyPreemption(context.Background(), gang.CutReasonNodeShutdown)
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for u-ref-only notifyPreemption")
		}
		// Repeated tick while in-flight is suppressed.
		mgr.notifyPreemption(context.Background(), gang.CutReasonNodeShutdown)
		close(release)
		blockUID.Store("")

		waitFor := func(cond func() bool, msg string) {
			t.Helper()
			dl := time.Now().Add(2 * time.Second)
			for time.Now().Before(dl) {
				if cond() {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatal(msg)
		}
		waitFor(func() bool {
			mgr.mu.Lock()
			defer mgr.mu.Unlock()
			return mgr.preemptNotify[preemptNotifyKey{uid: "u-ref-only", gen: 1, phase: gang.PhaseRunning}].acked
		}, "timed out waiting for acked state")

		// Repeated tick after ack is suppressed for the same (uid, gen, phase).
		mgr.notifyPreemption(context.Background(), gang.CutReasonNodeShutdown)
		time.Sleep(25 * time.Millisecond)
		mu.Lock()
		if len(reqs) != 1 || reqs[0].ExpectedPodUID != "u-ref-only" || reqs[0].Reason != gang.CutReasonNodeShutdown || reqs[0].SaveEstSec != 43 {
			t.Fatalf("unexpected notify requests: %+v", reqs)
		}
		reqs = nil
		mu.Unlock()

		// Advancing (gen, phase) triggers again; transient 503 throttles then retries.
		fail503.Store(true)
		eligible.mu.Lock()
		eligible.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseQuiescing}
		eligible.mu.Unlock()
		mgr.notifyPreemption(context.Background(), gang.CutReasonSpot)
		key2 := preemptNotifyKey{uid: "u-ref-only", gen: 2, phase: gang.PhaseQuiescing}
		waitFor(func() bool {
			mgr.mu.Lock()
			defer mgr.mu.Unlock()
			st := mgr.preemptNotify[key2]
			return !st.inFlight && !st.acked && !st.retryAfter.IsZero()
		}, "timed out waiting for 503 throttle state")

		mu.Lock()
		afterFail := len(reqs)
		mu.Unlock()
		fail503.Store(false)
		// Immediately inside throttle window: suppressed.
		mgr.notifyPreemption(context.Background(), gang.CutReasonSpot)
		time.Sleep(10 * time.Millisecond)
		mu.Lock()
		if len(reqs) != afterFail {
			t.Fatalf("expected notify suppressed during throttle window, got %d > %d", len(reqs), afterFail)
		}
		mu.Unlock()

		// After throttle window: retries and acks.
		time.Sleep(70 * time.Millisecond)
		mgr.notifyPreemption(context.Background(), gang.CutReasonSpot)
		waitFor(func() bool {
			mgr.mu.Lock()
			defer mgr.mu.Unlock()
			return mgr.preemptNotify[key2].acked
		}, "timed out waiting for retry ack after throttle")
		mu.Lock()
		if len(reqs) != afterFail+1 {
			t.Fatalf("expected 1 retry RPC after throttle, got %d (before=%d)", len(reqs), afterFail)
		}
		mu.Unlock()
	})
}

func TestGangCutRateLimitDeclinesImmediately(t *testing.T) {
	disableTestGCEMetadata(t)
	t.Setenv("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", "0")
	origProc := agentProcRootPath
	agentProcRootPath = t.TempDir()
	origStatfs := statfsAvailBytesFn
	statfsAvailBytesFn = func(string) (int64, bool) { return 1 << 40, true }
	t.Cleanup(func() {
		agentProcRootPath = origProc
		statfsAvailBytesFn = origStatfs
	})

	msgs := []struct {
		name string
		msg  string
		code int
		ok   bool
	}{
		{name: "legacy_7th_409", msg: "cut rate limit exceeded", code: http.StatusConflict},
		{name: "legacy_7th_200", msg: "cut rate limit exceeded", code: http.StatusOK, ok: true},
		{name: "new_7th_409", msg: "cut rate limit exceeded (degraded)", code: http.StatusConflict},
		{name: "new_7th_200", msg: "cut rate limit exceeded (degraded)", code: http.StatusOK, ok: true},
		{name: "eighth_409", msg: "gang is rate-limited (degraded)", code: http.StatusConflict},
	}
	for _, tc := range msgs {
		t.Run(tc.name, func(t *testing.T) {
			var cutCalls, otherActions, dynWrites, podMutations, nftApplies atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var env struct {
					Action string `json:"action"`
				}
				_ = json.NewDecoder(r.Body).Decode(&env)
				if env.Action == internalauth.ActionGangCutRequest {
					cutCalls.Add(1)
					w.WriteHeader(tc.code)
					_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: tc.ok, Error: tc.msg})
					return
				}
				otherActions.Add(1)
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}))
			defer srv.Close()

			pod := makeAgentTestGangPod("train-0")
			pod.UID = k8stypes.UID("u-rl-" + tc.name)
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: "trainer", ContainerID: "containerd://cid-rl",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			stampTestGangDirective(t, pod, gang.Directive{Gang: "g1", Gen: 1, Rev: 1, Phase: gang.PhaseRunning, Gate: gang.GateOpen})

			cs := k8sfake.NewSimpleClientset(pod)
			for _, verb := range []string{"update", "patch", "delete"} {
				cs.PrependReactor(verb, "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					podMutations.Add(1)
					return false, nil, nil
				})
			}
			a := &HibernautAgent{
				cfg:                        &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:                   "node-0",
				clientset:                  cs,
				controllerServiceURL:       srv.URL,
				customControllerHTTPClient: srv.Client(),
				saTokenPath:                writeTestSAToken(t),
				log:                        logr.Discard(),
			}
			dyn := attachTestGangRestoreSM(t, a, pod, 0, 0, nil)
			for _, verb := range []string{"update", "patch", "create"} {
				dyn.PrependReactor(verb, "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
					dynWrites.Add(1)
					return false, nil, nil
				})
			}
			a.gangMgr = &gangManager{
				agent:             a,
				podsRootFD:        -1,
				pods:              make(map[string]*gangPodState),
				ensureDataplaneFn: func(context.Context, *gangPodState, *corev1.Pod, bool) error { return nil },
				applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
					nftApplies.Add(1)
					return false, nil
				},
			}

			start := time.Now()
			a.capturePodOnce(context.Background(), pod, "SimulatedPreemption")
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("expected immediate return, took %v", elapsed)
			}
			if cutCalls.Load() != 1 || otherActions.Load() != 0 || dynWrites.Load() != 0 || podMutations.Load() != 0 || nftApplies.Load() != 0 {
				t.Fatalf("unexpected side effects: cutCalls=%d other=%d dynWrites=%d podMut=%d nft=%d",
					cutCalls.Load(), otherActions.Load(), dynWrites.Load(), podMutations.Load(), nftApplies.Load())
			}
			if a.capturedPods[string(pod.UID)] {
				t.Fatal("expected capturedPods unlatched after declined rate-limited cut")
			}
		})
	}
}

func TestGangOrderedCapturePreSessionAndForceUpgradeFailures(t *testing.T) {
	disableTestGCEMetadata(t)
	origProc := agentProcRootPath
	agentProcRootPath = t.TempDir()
	origStatfs := statfsAvailBytesFn
	origNVMe := isVerifiedNVMeLocalSSDPathFn
	t.Cleanup(func() {
		agentProcRootPath = origProc
		statfsAvailBytesFn = origStatfs
		isVerifiedNVMeLocalSSDPathFn = origNVMe
	})

	orderedDir := gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseCutting, Gate: gang.GateHold, Capture: true}
	newerDir := &gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 4, Rev: 1, Phase: gang.PhaseCutting, Gate: gang.GateHold, Capture: true}

	for _, tc := range []struct {
		name       string
		ordered    bool
		reason     string
		setup      func(t *testing.T, a *HibernautAgent, pod *corev1.Pod)
		wantReport int
	}{
		{
			name: "container_id_failure_no_409_retry", ordered: true, reason: "GangEscalation", wantReport: 1,
		},
		{
			name: "runtime_refusal_no_409_retry", ordered: true, reason: "GangEscalation", wantReport: 1,
			setup: func(_ *testing.T, a *HibernautAgent, pod *corev1.Pod) {
				pod.Spec.RuntimeClassName = ptr.To("custom-runc")
				a.allowedRuntimeClasses = []string{"custom-runc"}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: "trainer", ContainerID: "containerd://cid-1",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
		},
		{
			name: "preflight_headroom_failure_no_409_retry", ordered: true, reason: "GangEscalation", wantReport: 1,
			setup: func(t *testing.T, _ *HibernautAgent, pod *corev1.Pod) {
				t.Setenv("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", "4096")
				statfsAvailBytesFn = func(string) (int64, bool) { return 0, true }
				isVerifiedNVMeLocalSSDPathFn = func(string) bool { return false }
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name: "trainer", ContainerID: "containerd://cid-1",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
		},
		{
			name: "non_ordered_capture_silent", ordered: false, reason: "SimulatedPreemption", wantReport: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statfsAvailBytesFn = origStatfs
			isVerifiedNVMeLocalSSDPathFn = origNVMe
			pod := makeAgentTestGangPod("train-0")
			pod.UID = k8stypes.UID("u-pre-" + tc.name)
			if tc.ordered {
				stampTestGangDirective(t, pod, orderedDir)
			} else {
				stampTestGangDirective(t, pod, gang.Directive{Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseRunning, Gate: gang.GateOpen})
			}
			a := &HibernautAgent{
				cfg:      &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName: "node-0",
				log:      logr.Discard(),
			}
			if tc.setup != nil {
				tc.setup(t, a, pod)
			}
			a.clientset = k8sfake.NewSimpleClientset(pod)
			attachTestGangRestoreSM(t, a, pod, 0, 0, nil)
			var reports []gang.ReportRequest
			a.gangMgr = &gangManager{
				agent:      a,
				podsRootFD: -1,
				pods:       make(map[string]*gangPodState),
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reports = append(reports, req)
					return gang.RPCResponse{Directive: newerDir, Error: "stale gen"}, http.StatusConflict, errors.New("conflict")
				},
			}
			a.capturePodOnce(context.Background(), pod, tc.reason)
			if len(reports) != tc.wantReport {
				t.Fatalf("reports = %d, want %d (%+v)", len(reports), tc.wantReport, reports)
			}
			if tc.wantReport == 1 && (reports[0].State != gang.MemberFailed || reports[0].Gang.Gen != 3 || reports[0].ExpectedPodUID != string(pod.UID)) {
				t.Fatalf("unexpected report: %+v", reports[0])
			}
		})
	}

	t.Run("force_upgrade_refusals", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			code       int
			resp       gang.RPCResponse
			ipv6Hit    bool
			wantReport int
		}{
			{name: "bad_request_400", code: http.StatusBadRequest, resp: gang.RPCResponse{Error: "invalid"}, wantReport: 1},
			{name: "declined_degraded_409", code: http.StatusConflict, resp: gang.RPCResponse{Error: "gang is degraded"}, wantReport: 1},
			{name: "direct_ipv6_detected", ipv6Hit: true, wantReport: 1},
			{name: "transient_503_silent", code: http.StatusServiceUnavailable, resp: gang.RPCResponse{Error: "busy", RetryAfterMs: 1}, wantReport: 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var cutCalls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					cutCalls.Add(1)
					w.WriteHeader(tc.code)
					_ = json.NewEncoder(w).Encode(tc.resp)
				}))
				defer srv.Close()

				pod := makeAgentTestGangPod("train-0")
				pod.UID = k8stypes.UID("u-fu-" + tc.name)
				dir := orderedDir
				dir.Peers = map[string]gang.PeerEntry{"1": {IP: "10.1.0.2", IPv6: []string{"fd00::2"}}}
				stampTestGangDirective(t, pod, dir)
				ident, _ := parsePodGangIdentity(pod)
				st, err := newGangPodState(pod, ident)
				if err != nil {
					t.Fatal(err)
				}
				st.netns = openTestDummyNetNS(t)

				a := &HibernautAgent{
					nodeName:                   "node-0",
					clientset:                  k8sfake.NewSimpleClientset(pod),
					controllerServiceURL:       srv.URL,
					customControllerHTTPClient: srv.Client(),
					saTokenPath:                writeTestSAToken(t),
					log:                        logr.Discard(),
				}
				var reports []gang.ReportRequest
				mgr := &gangManager{
					agent:      a,
					podsRootFD: -1,
					pods:       map[string]*gangPodState{string(pod.UID): st},
					listDirectIPv6Fn: func(*dataplane.NetNS, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
						if tc.ipv6Hit {
							return []dataplane.TCPSocket{{
								SrcIP: netip.MustParseAddr("fd00::1"), SrcPort: 1234,
								DstIP: netip.MustParseAddr("fd00::2"), DstPort: 5678,
							}}, nil
						}
						return nil, nil
					},
					reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						reports = append(reports, req)
						return gang.RPCResponse{Directive: newerDir, Error: "stale gen"}, http.StatusConflict, errors.New("conflict")
					},
				}
				a.gangMgr = mgr
				sess := &gangCutSession{mgr: mgr, st: st, pod: pod.DeepCopy()}
				_, _, err = sess.runAttempt(context.Background(), gang.CutReasonEvictionAPI, 0)
				if err == nil {
					t.Fatal("expected runAttempt error")
				}
				if tc.ipv6Hit && cutCalls.Load() != 0 {
					t.Fatalf("expected 0 cut calls on IPv6 refusal, got %d", cutCalls.Load())
				}
				if len(reports) != tc.wantReport {
					t.Fatalf("reports = %d, want %d (%+v)", len(reports), tc.wantReport, reports)
				}
				if tc.wantReport == 1 && (reports[0].State != gang.MemberFailed || reports[0].Gang.Gen != 3 || reports[0].ExpectedPodUID != string(pod.UID)) {
					t.Fatalf("unexpected report: %+v", reports[0])
				}
			})
		}
	})

	t.Run("gang_begin_cut_invalid_identity_no_nil_wrap", func(t *testing.T) {
		pod := makeAgentTestGangPod("bad-0")
		delete(pod.Annotations, gang.AnnGangIndex)
		a := &HibernautAgent{log: logr.Discard()}
		a.gangMgr = &gangManager{agent: a, podsRootFD: -1, pods: make(map[string]*gangPodState)}
		sess := a.gangBeginCut(context.Background(), pod, captureIntent{reasonLabel: "GCESpotPreemption"})
		defer sess.Close()
		err := sess.Wait(context.Background())
		if err == nil || strings.Contains(err.Error(), "%!w(") || !strings.Contains(err.Error(), "gang identity") {
			t.Fatalf("expected clean invalid gang identity error, got %v", err)
		}
	})
}
