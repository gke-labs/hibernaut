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
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newTestGangRestoreSession(t *testing.T, uid string, gen uint64) (*gangManager, *gangPodState, *gangRestoreSession) {
	t.Helper()
	pod := makeAgentTestGangPod("train-0")
	pod.UID = k8stypes.UID("u-" + uid)
	pod.Status.PodIP = "10.116.0.10"
	pod.Status.PodIPs = []corev1.PodIP{{IP: "10.116.0.10"}}
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatalf("newGangPodState: %v", err)
	}
	st.netns = openTestDummyNetNS(t)
	st.cmdPage = openTestCmdPage(t)
	st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
	st.podIP = netip.MustParseAddr("10.116.0.10")
	st.restoreActive = true
	st.captureRefs = 1

	a := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		clientset: k8sfake.NewSimpleClientset(),
		log:       logr.Discard(),
	}
	mgr := &gangManager{
		agent:      a,
		podsRootFD: -1,
		pods:       map[string]*gangPodState{string(pod.UID): st},
		listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
			return nil, nil
		},
		readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) {
			return dataplane.CounterSnapshot{}, nil
		},
		applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			return false, nil
		},
	}
	a.gangMgr = mgr
	sess := &gangRestoreSession{
		mgr:      mgr,
		st:       st,
		pod:      pod.DeepCopy(),
		manifest: &types.GangManifest{ID: ident.id, Gen: gen, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: "198.18.0.1"},
		routeMTU: 1460,
	}
	t.Cleanup(sess.Close)
	return mgr, st, sess
}

func TestGangRestoreBarrierTimeoutPrecedenceAndDecoupling(t *testing.T) {
	var nilSess *gangRestoreSession
	if got := nilSess.effectiveRestoreBarrierTimeout(); got != gang.DefaultRestoreBarrierTimeout {
		t.Fatalf("nil session timeout = %v, want %v", got, gang.DefaultRestoreBarrierTimeout)
	}

	mgr, st, sess := newTestGangRestoreSession(t, "timeout", 2)
	sess.pod.Annotations[gang.AnnGangHoldTimeout] = "45s"
	st.mu.Lock()
	st.directive = &gang.Directive{Gen: 2, Rev: 1, Phase: gang.PhaseSuspended, HoldTimeoutSec: 30}
	st.mu.Unlock()

	if got := sess.effectiveRestoreBarrierTimeout(); got != gang.DefaultRestoreBarrierTimeout {
		t.Fatalf("default timeout with hold overrides = %v, want %v", got, gang.DefaultRestoreBarrierTimeout)
	}

	mgr.restoreBarrierTimeout = 12 * time.Minute
	if got := sess.effectiveRestoreBarrierTimeout(); got != 12*time.Minute {
		t.Fatalf("manager timeout = %v, want 12m", got)
	}

	sess.pod.Annotations[gang.AnnGangRestoreBarrierTimeout] = "not-a-duration"
	if got := sess.effectiveRestoreBarrierTimeout(); got != 12*time.Minute {
		t.Fatalf("invalid annotation fallback = %v, want 12m", got)
	}

	sess.pod.Annotations[gang.AnnGangRestoreBarrierTimeout] = "7m"
	if got := sess.effectiveRestoreBarrierTimeout(); got != 7*time.Minute {
		t.Fatalf("annotation timeout = %v, want 7m", got)
	}

	st.mu.Lock()
	st.directive.RestoreBarrierTimeoutSec = 180
	st.mu.Unlock()
	if got := sess.effectiveRestoreBarrierTimeout(); got != 3*time.Minute {
		t.Fatalf("directive timeout = %v, want 3m", got)
	}
}

func TestGangRestoreBarrierContextLifecycle(t *testing.T) {
	t.Run("independent_of_download_ctx_and_canceled_on_delete_with_capture_ref", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "del", 2)
		dlCtx, cancelDL := context.WithCancel(context.Background())
		cancelDL()
		if dlCtx.Err() == nil {
			t.Fatal("expected canceled download context")
		}

		agentCtx, cancelAgent := context.WithCancel(context.Background())
		defer cancelAgent()
		bCtx, cancelB := sess.newBarrierContext(agentCtx)
		defer cancelB()
		if bCtx.Err() != nil {
			t.Fatalf("barrierCtx unexpectedly canceled: %v", bCtx.Err())
		}

		mgr.onPodDelete(sess.pod.DeepCopy())
		select {
		case <-bCtx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected barrierCtx canceled on onPodDelete while captureRefs > 0")
		}
		st.mu.Lock()
		pinned := st.captureRefs == 1 && st.netns != nil && st.cmdPage != nil
		st.mu.Unlock()
		if !pinned {
			t.Fatal("expected restore session resources to remain pinned until Close")
		}

		// Already-deleted state cancels immediately.
		bCtx2, cancelB2 := sess.newBarrierContext(agentCtx)
		defer cancelB2()
		if bCtx2.Err() == nil {
			t.Fatal("expected barrierCtx immediately canceled for deleted state")
		}
	})

	t.Run("canceled_on_reconcile_deletion_timestamp", func(t *testing.T) {
		mgr, _, sess := newTestGangRestoreSession(t, "term", 2)
		bCtx, cancelB := sess.newBarrierContext(context.Background())
		defer cancelB()

		termPod := sess.pod.DeepCopy()
		now := metav1.Now()
		termPod.DeletionTimestamp = &now
		mgr.reconcilePod(context.Background(), termPod)
		select {
		case <-bCtx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("expected barrierCtx canceled when reconcilePod observes DeletionTimestamp")
		}
	})
}

func TestGangWaitForRestoreGoRetriesAndSignals(t *testing.T) {
	origDelay := gangRestoreReportBaseDelay
	gangRestoreReportBaseDelay = 5 * time.Millisecond
	t.Cleanup(func() { gangRestoreReportBaseDelay = origDelay })

	t.Run("retries_staged_and_waits_for_restore_go", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "go", 2)
		mgr.restoreBarrierTimeout = 3 * time.Second
		var stagedCalls atomic.Int32
		acked := make(chan struct{})
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State != gang.MemberStaged {
				t.Errorf("unexpected state %s", req.State)
			}
			switch stagedCalls.Add(1) {
			case 1:
				return gang.RPCResponse{Error: "busy"}, http.StatusServiceUnavailable, errors.New("503")
			case 2:
				return gang.RPCResponse{OK: false}, http.StatusOK, nil
			default:
				close(acked)
				return gang.RPCResponse{
					OK:        true,
					Directive: &gang.Directive{Gen: 2, Rev: 4, Phase: gang.PhaseSuspended, RestoreGo: false},
				}, http.StatusOK, nil
			}
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- sess.WaitForRestoreGo(context.Background())
		}()

		select {
		case <-acked:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for MemberStaged ack")
		}
		select {
		case err := <-errCh:
			t.Fatalf("WaitForRestoreGo returned before restoreGo: %v", err)
		case <-time.After(30 * time.Millisecond):
		}

		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 2, Rev: 5, Phase: gang.PhaseSuspended, RestoreGo: true}
		st.broadcastLocked()
		st.mu.Unlock()

		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("WaitForRestoreGo error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for WaitForRestoreGo after restoreGo")
		}
		if got := stagedCalls.Load(); got != 3 {
			t.Fatalf("stagedCalls = %d, want 3", got)
		}
	})

	t.Run("immediate_in_hold_m1", func(t *testing.T) {
		mgr, _, sess := newTestGangRestoreSession(t, "hold", 2)
		mgr.restoreBarrierTimeout = time.Second
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 3, Phase: gang.PhaseHoldM1, RestoreGo: false},
			}, http.StatusOK, nil
		}
		if err := sess.WaitForRestoreGo(context.Background()); err != nil {
			t.Fatalf("expected immediate return in HoldM1, got %v", err)
		}
	})

	t.Run("suspended_timeout_reports_wait_timeout", func(t *testing.T) {
		mgr, _, sess := newTestGangRestoreSession(t, "to", 2)
		mgr.restoreBarrierTimeout = 60 * time.Millisecond
		var (
			mu      sync.Mutex
			reports []gang.ReportRequest
		)
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			reports = append(reports, req)
			mu.Unlock()
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, RestoreGo: false},
			}, http.StatusOK, nil
		}
		err := sess.WaitForRestoreGo(context.Background())
		if !isGangRestoreWaitTimeout(err) {
			t.Fatalf("expected errGangRestoreWaitTimeout, got %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reports) != 2 {
			t.Fatalf("expected 2 reports (staged, failed), got %+v", reports)
		}
		failReq := reports[1]
		if failReq.State != gang.MemberFailed || !failReq.SnapshotStillValid || !failReq.WaitTimeout {
			t.Fatalf("expected WaitTimeout+SnapshotStillValid failure, got %+v", failReq)
		}
	})

	t.Run("aborting_returns_error", func(t *testing.T) {
		mgr, _, sess := newTestGangRestoreSession(t, "abort", 2)
		mgr.restoreBarrierTimeout = time.Second
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 9, Phase: gang.PhaseAborting},
			}, http.StatusOK, nil
		}
		if err := sess.WaitForRestoreGo(context.Background()); err == nil || isGangRestoreWaitTimeout(err) {
			t.Fatalf("expected abort error, got %v", err)
		}
	})
}

func TestGangAfterRestoreRetriesRestoredAndMappedUntilAcked(t *testing.T) {
	origDelay := gangRestoreReportBaseDelay
	origOpenDelay := gangOpenReportBaseDelay
	gangRestoreReportBaseDelay = 5 * time.Millisecond
	gangOpenReportBaseDelay = 5 * time.Millisecond
	t.Cleanup(func() {
		gangRestoreReportBaseDelay = origDelay
		gangOpenReportBaseDelay = origOpenDelay
	})

	t.Run("retries_restored_and_mapped_without_advancing_mapped_rev", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "after", 2)
		mgr.restoreBarrierTimeout = 3 * time.Second
		var (
			mu            sync.Mutex
			restoredCalls int
			mappedRevs    []uint64
			openCalls     int
			applyCalls    atomic.Int32
		)
		mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			applyCalls.Add(1)
			return false, nil
		}
		mapDir := &gang.Directive{
			Gen: 2, Rev: 10, Phase: gang.PhaseResuming, Gate: gang.GateHold,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.11", Plug: true}},
		}
		openDir := &gang.Directive{
			Gen: 2, Rev: 11, Phase: gang.PhaseResuming, Gate: gang.GateOpen,
			Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.11", Plug: false}},
		}
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			defer mu.Unlock()
			switch req.State {
			case gang.MemberRestored:
				restoredCalls++
				if restoredCalls == 1 {
					return gang.RPCResponse{Error: "retry"}, http.StatusServiceUnavailable, errors.New("503")
				}
				if restoredCalls == 2 {
					return gang.RPCResponse{OK: false}, http.StatusOK, nil
				}
				return gang.RPCResponse{OK: true, Directive: mapDir}, http.StatusOK, nil
			case gang.MemberMapped:
				if got := applyCalls.Load(); got != 1 {
					t.Errorf("applyCalls during MemberMapped = %d, want 1", got)
				}
				mappedRevs = append(mappedRevs, req.Gang.Rev)
				if len(mappedRevs) == 1 {
					return gang.RPCResponse{Error: "retry"}, http.StatusServiceUnavailable, errors.New("503")
				}
				if len(mappedRevs) == 2 {
					return gang.RPCResponse{OK: false}, http.StatusOK, nil
				}
				return gang.RPCResponse{OK: true, Directive: openDir}, http.StatusOK, nil
			case gang.MemberOpen:
				if got := applyCalls.Load(); got != 2 {
					t.Errorf("applyCalls at MemberOpen = %d, want 2 (one map, one open)", got)
				}
				openCalls++
				return gang.RPCResponse{
					OK:        true,
					Directive: &gang.Directive{Gen: 2, Rev: 12, Phase: gang.PhaseRunning, Gate: gang.GateOpen},
				}, http.StatusOK, nil
			default:
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
		}

		if err := sess.AfterRestore(context.Background(), 0); err != nil {
			t.Fatalf("AfterRestore: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if restoredCalls != 3 {
			t.Fatalf("restoredCalls = %d, want 3", restoredCalls)
		}
		if len(mappedRevs) != 3 || mappedRevs[0] != 10 || mappedRevs[1] != 10 || mappedRevs[2] != 10 {
			t.Fatalf("mappedRevs = %v, want [10 10 10]", mappedRevs)
		}
		if openCalls != 1 {
			t.Fatalf("openCalls = %d, want 1", openCalls)
		}
		if got := applyCalls.Load(); got != 3 {
			t.Fatalf("applyCalls = %d, want 3 (one map, one open, one post-restore Running)", got)
		}
		st.mu.Lock()
		applied := st.directiveApplied
		st.mu.Unlock()
		if !applied {
			t.Fatal("expected post-restore Running directive marked applied")
		}
	})

	t.Run("pre_open_resuming_timeout_preserves_snapshot", func(t *testing.T) {
		mgr, _, sess := newTestGangRestoreSession(t, "preopen-to", 2)
		mgr.restoreBarrierTimeout = 80 * time.Millisecond
		var (
			mu      sync.Mutex
			failReq *gang.ReportRequest
		)
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberFailed {
				cp := req
				mu.Lock()
				failReq = &cp
				mu.Unlock()
			}
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 10, Phase: gang.PhaseResuming, Gate: gang.GateHold},
			}, http.StatusOK, nil
		}
		err := sess.AfterRestore(context.Background(), 0)
		if !isGangRestoreWaitTimeout(err) {
			t.Fatalf("expected errGangRestoreWaitTimeout, got %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if failReq == nil || !failReq.SnapshotStillValid || !failReq.WaitTimeout {
			t.Fatalf("expected WaitTimeout+SnapshotStillValid on pre-open Resuming timeout, got %+v", failReq)
		}
	})

	t.Run("pre_open_phases_preserve_snapshot_on_timeout", func(t *testing.T) {
		for _, ph := range []gang.Phase{gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating} {
			mgr, _, sess := newTestGangRestoreSession(t, "pre-"+string(ph), 2)
			mgr.restoreBarrierTimeout = 60 * time.Millisecond
			var (
				mu      sync.Mutex
				failReq *gang.ReportRequest
			)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberFailed {
					cp := req
					mu.Lock()
					failReq = &cp
					mu.Unlock()
				}
				return gang.RPCResponse{
					OK:        true,
					Directive: &gang.Directive{Gen: 2, Rev: 3, Phase: ph, Gate: gang.GateHold},
				}, http.StatusOK, nil
			}
			if err := sess.AfterRestore(context.Background(), 0); !isGangRestoreWaitTimeout(err) {
				t.Fatalf("phase %s: expected errGangRestoreWaitTimeout, got %v", ph, err)
			}
			mu.Lock()
			got := failReq
			mu.Unlock()
			if got == nil || !got.SnapshotStillValid || !got.WaitTimeout {
				t.Fatalf("phase %s: expected preserved failure, got %+v", ph, got)
			}
		}
		_, st, sess := newTestGangRestoreSession(t, "non-pres", 2)
		for _, dir := range []*gang.Directive{
			nil,
			{Gen: 1, Rev: 1, Phase: gang.PhaseSuspended, Gate: gang.GateHold},
			{Gen: 3, Rev: 1, Phase: gang.PhaseSuspended, Gate: gang.GateHold},
			{Gen: 2, Rev: 5, Phase: gang.PhaseResuming, Gate: gang.GateOpen},
			{Gen: 2, Rev: 6, Phase: gang.PhaseRunning, Gate: gang.GateOpen},
			{Gen: 2, Rev: 7, Phase: gang.PhaseAborting, Gate: gang.GateOpen},
		} {
			st.mu.Lock()
			st.directive = dir
			st.mu.Unlock()
			if sess.isPreOpenSnapshotPreservable() {
				t.Fatalf("expected non-preservable for directive %+v", dir)
			}
		}
	})
}

func TestGangSurvivorReportMemberMappedWithRetry(t *testing.T) {
	mgr, st, sess := newTestGangRestoreSession(t, "surv", 2)
	mgr.directiveRetryBase = 5 * time.Millisecond
	st.mu.Lock()
	st.restoreActive = false
	st.directive = &gang.Directive{Gen: 2, Rev: 7, Phase: gang.PhaseResuming, Gate: gang.GateHold}
	st.mappedPendingRev = 7
	ident := st.ident
	st.mu.Unlock()

	var calls atomic.Int32
	sawSecond := make(chan struct{})
	releaseSecond := make(chan struct{})
	mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		if req.State != gang.MemberMapped || req.Gang.Rev != 7 {
			t.Errorf("unexpected report: %+v", req)
		}
		switch calls.Add(1) {
		case 1:
			return gang.RPCResponse{Error: "unavailable"}, http.StatusServiceUnavailable, errors.New("503")
		case 2:
			close(sawSecond)
			<-releaseSecond
			return gang.RPCResponse{OK: false}, http.StatusOK, nil
		default:
			st.mu.Lock()
			revBeforeAck := st.mappedRev
			st.mu.Unlock()
			if revBeforeAck != 0 {
				t.Errorf("mappedRev advanced before ack: %d", revBeforeAck)
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.reportMemberMappedWithRetry(ctx, st, sess.pod.DeepCopy(), ident, 2, 7)
	}()

	select {
	case <-sawSecond:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry after 503")
	}
	st.mu.Lock()
	after503 := st.mappedRev
	st.mu.Unlock()
	if after503 != 0 {
		t.Fatalf("mappedRev after 503 = %d, want 0", after503)
	}
	close(releaseSecond)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reportMemberMappedWithRetry completion")
	}
	st.mu.Lock()
	gotRev, gotPending := st.mappedRev, st.mappedPendingRev
	st.mu.Unlock()
	if gotRev != 7 || gotPending != 0 || calls.Load() != 3 {
		t.Fatalf("got mappedRev=%d pending=%d calls=%d, want 7/0/3", gotRev, gotPending, calls.Load())
	}
}

func TestRestoreGoOrderingInRestorePath(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	setup := func(t *testing.T, suffix string, barrierTimeout time.Duration) (*HibernautAgent, *gangManager, *gangPodState, *corev1.Pod, *dynamicfake.FakeDynamicClient, string, string) {
		t.Helper()
		snapID := "01aa-gang-" + suffix
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "default", UID: "g1"},
		}
		pod := makeAgentTestGangPod("train-0")
		pod.UID = k8stypes.UID("u-order-" + suffix)
		pod.Labels[workload.LabelEnabled] = "true"
		pod.Annotations[gang.AnnGangGen] = "2"
		pod.Annotations[annRestoreFrom] = snapID
		pod.Spec.NodeName = "node-1"
		pod.Status = corev1.PodStatus{
			Phase:             corev1.PodRunning,
			PodIP:             "10.116.0.10",
			PodIPs:            []corev1.PodIP{{IP: "10.116.0.10"}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://cid-1"}},
		}
		target, ok := resolvePodMigrationTarget(pod)
		if !ok {
			t.Fatal("resolvePodMigrationTarget failed")
		}
		pod.Annotations[annMigrationName] = target.HibernautName
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": target.HibernautName, "namespace": "default"},
			"spec":       map[string]any{"workloadKind": "Job", "workloadName": "train"},
			"status": map[string]any{
				"phase":                "Migrating",
				"lastSnapshotID":       snapID,
				"snapshotBucket":       "test-bkt",
				"restoreAttempts":      int64(0),
				"restoreInterruptions": int64(0),
			},
		}}

		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		tmp := t.TempDir()
		artDir, err := nsmount.ResolveArtifactPath(tmp, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(artDir, "checkpoint"), 0o755); err != nil {
			t.Fatal(err)
		}
		secFP := workload.ComputePodSecurityFingerprint(&pod.Spec)
		manifestYAML := fmt.Sprintf("artifact:\n  contentUID: %s\n  containerName: trainer\nk8s:\n  podName: train-0\nsecurityFingerprint: %s\ngang:\n  id: g1\n  gen: 2\n  vipCIDR: %s\n  ownVIP: 198.18.0.1\n  socketCount: 0\n", snapID, secFP, gang.DefaultVIPCIDR)
		if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(artDir, "checkpoint", "pages-1.img"), []byte("pages"), 0o644); err != nil {
			t.Fatal(err)
		}
		up, err := gcsClient.WithNamespace("default").StartPipelinedUpload(ctx, tmp, snapID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := up.Finish(ctx); err != nil {
			t.Fatal(err)
		}

		ident, ok := parsePodGangIdentity(pod)
		if !ok {
			t.Fatal("parsePodGangIdentity failed")
		}
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		st.netns = openTestDummyNetNS(t)
		st.cmdPage = openTestCmdPage(t)
		st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
		st.podIP = netip.MustParseAddr("10.116.0.10")
		st.directive = &gang.Directive{
			Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseSuspended, Gate: gang.GateHold, RestoreGo: false,
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		a := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-1",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
				Restore:  types.RestoreSpec{RestoreTimeoutSeconds: 30, SkipCompatCheck: true},
			},
			nodeName:  "node-1",
			rt:        &fakeTestRuntime{pid: 6300},
			clientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient: dyn,
			gcsClient: gcsClient,
			resumedAt: map[string]time.Time{},
			log:       logr.Discard(),
		}
		mgr := &gangManager{
			agent:                 a,
			podsRootFD:            -1,
			restoreBarrierTimeout: barrierTimeout,
			pods:                  map[string]*gangPodState{string(pod.UID): st},
			ensureDataplaneFn:     func(context.Context, *gangPodState, *corev1.Pod, bool) error { return nil },
			listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
				return nil, nil
			},
			readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) {
				return dataplane.CounterSnapshot{}, nil
			},
			applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				return false, nil
			},
		}
		a.gangMgr = mgr
		return a, mgr, st, pod, dyn, target.HibernautName, snapID
	}

	t.Run("blocks_restore_executor_until_restore_go_then_runs_after_restore", func(t *testing.T) {
		origRestore := restoreExecutorFn
		origSentinel := writeControlSentinelFn
		t.Cleanup(func() {
			restoreExecutorFn = origRestore
			writeControlSentinelFn = origSentinel
		})
		writeControlSentinelFn = func(int, string, []byte) error { return nil }

		a, mgr, st, pod, dyn, smName, snapID := setup(t, "ok", 5*time.Second)
		var (
			mu         sync.Mutex
			events     []string
			execCalls  atomic.Int32
			stagedOnce sync.Once
			stagedCh   = make(chan struct{})
		)
		record := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
		mgr.ensureDataplaneFn = func(context.Context, *gangPodState, *corev1.Pod, bool) error {
			record("before_restore")
			return nil
		}
		mgr.listVIPSocketsFn = func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
			record("after_restore_sockets")
			return nil, nil
		}
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			switch req.State {
			case gang.MemberStaged:
				record("staged")
				stagedOnce.Do(func() { close(stagedCh) })
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			case gang.MemberRestored:
				record("restored")
				return gang.RPCResponse{
					OK: true,
					Directive: &gang.Directive{
						Gang: "g1", Gen: 2, Rev: 3, Phase: gang.PhaseRunning, Gate: gang.GateOpen,
					},
				}, http.StatusOK, nil
			default:
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
		}
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			execCalls.Add(1)
			record("restore_exec")
			return executor.RestoreResult{PlaceholderHostPID: 6300, RestoredPID: 6301}, nil
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			a.restorePodOnce(ctx, pod, snapID)
		}()

		select {
		case <-stagedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for MemberStaged report")
		}
		time.Sleep(40 * time.Millisecond)
		if execCalls.Load() != 0 {
			t.Fatalf("restoreExecutorFn ran before RestoreGo (calls=%d)", execCalls.Load())
		}

		st.mu.Lock()
		st.directive = &gang.Directive{
			Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold, RestoreGo: true,
		}
		st.broadcastLocked()
		st.mu.Unlock()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for restorePodOnce after RestoreGo")
		}
		want := []string{"before_restore", "staged", "restore_exec", "after_restore_sockets", "restored"}
		mu.Lock()
		got := slices.Clone(events)
		mu.Unlock()
		if !slices.Equal(got, want) {
			t.Fatalf("restore event order = %v, want %v", got, want)
		}
		afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, smName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if phase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase"); phase != "Resumed" {
			t.Fatalf("expected phase Resumed, got %q", phase)
		}
	})

	for _, tc := range []struct {
		name         string
		timeout      time.Duration
		wantAttempts int64
		wantFailed   bool
	}{
		{"timeout_uncharged", 80 * time.Millisecond, 0, true},
		{"claim_fenced_uncharged", 2 * time.Second, 0, false},
		{"pod_terminating_uncharged", 2 * time.Second, 0, true},
		{"aborted_charged", 2 * time.Second, 1, true},
	} {
		t.Run("staged_wait_failure_"+tc.name, func(t *testing.T) {
			origRestore := restoreExecutorFn
			t.Cleanup(func() { restoreExecutorFn = origRestore })
			var execCalls, failedReports atomic.Int32
			restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				execCalls.Add(1)
				return executor.RestoreResult{}, errors.New("must not run")
			}

			a, mgr, st, pod, dyn, smName, snapID := setup(t, tc.name, tc.timeout)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberFailed {
					failedReports.Add(1)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				if req.State == gang.MemberStaged {
					switch tc.name {
					case "claim_fenced_uncharged":
						return gang.RPCResponse{Error: gang.ErrMsgClaimFenced}, http.StatusConflict, errors.New(gang.ErrMsgClaimFenced)
					case "pod_terminating_uncharged":
						go func() {
							time.Sleep(15 * time.Millisecond)
							st.mu.Lock()
							st.terminating = true
							st.broadcastLocked()
							st.mu.Unlock()
						}()
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					case "aborted_charged":
						return gang.RPCResponse{
							OK: false,
							Directive: &gang.Directive{
								Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseAborting, Gate: gang.GateHold,
							},
						}, http.StatusConflict, errors.New("aborted")
					}
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}

			a.restorePodOnce(ctx, pod, snapID)
			if execCalls.Load() != 0 {
				t.Fatalf("restoreExecutorFn must not run on staged-wait failure (calls=%d)", execCalls.Load())
			}
			if (failedReports.Load() > 0) != tc.wantFailed {
				t.Fatalf("MemberFailed reported=%d, wantFailed=%v", failedReports.Load(), tc.wantFailed)
			}
			afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, smName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			attempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
			interruptions, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
			if attempts != tc.wantAttempts || interruptions != 0 {
				t.Fatalf("got attempts=%d interruptions=%d, want attempts=%d interruptions=0", attempts, interruptions, tc.wantAttempts)
			}
		})
	}
}

func TestClassifyGangCutReasonAndEstimateSaveSeconds(t *testing.T) {
	schedPod := &corev1.Pod{
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{
				Type:   corev1.DisruptionTarget,
				Status: corev1.ConditionTrue,
				Reason: "PreemptionByScheduler",
			}},
		},
	}
	cases := []struct {
		name   string
		pod    *corev1.Pod
		intent captureIntent
		want   string
	}{
		{"flex_start", nil, captureIntent{reasonLabel: reasonFlexStartPlannedHandoff}, reasonFlexStartPlannedHandoff},
		{"scheduler_label", nil, captureIntent{reasonLabel: "PreemptionByScheduler"}, "scheduler-preemption"},
		{"scheduler_cond_overrides_preempt", schedPod, captureIntent{reasonLabel: "preempted"}, "scheduler-preemption"},
		{"kueue_flag", nil, captureIntent{reasonLabel: "preempted", isKueueSuspend: true}, "kueue-eviction"},
		{"kueue_label", nil, captureIntent{reasonLabel: "kueue-preemption"}, "kueue-eviction"},
		{"spot", nil, captureIntent{reasonLabel: "spot-termination"}, "spot"},
		{"preempt", nil, captureIntent{reasonLabel: "gce-preempted"}, "spot"},
		{"shutdown", nil, captureIntent{reasonLabel: "node-shutdown"}, "shutdown"},
		{"default_prestop", nil, captureIntent{reasonLabel: "eviction"}, "prestop"},
		{"status_reason_preempted", &corev1.Pod{Status: corev1.PodStatus{Reason: "Preempted"}}, captureIntent{reasonLabel: "PodEviction"}, "scheduler-preemption"},
		{"eviction_api_cond", &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "EvictionByEvictionAPI"}}}}, captureIntent{reasonLabel: "PodEviction"}, "eviction-api"},
		{"host_maintenance", nil, captureIntent{reasonLabel: "GCESpotPreemption", isHostMaintenance: true}, "host-maintenance"},
		{"gang_escalation", nil, captureIntent{reasonLabel: "GangEscalation", isKueueSuspend: true}, "gang-escalation"},
	}
	for _, tc := range cases {
		if got := classifyGangCutReason(tc.pod, tc.intent); got != tc.want {
			t.Errorf("%s: classifyGangCutReason = %q, want %q", tc.name, got, tc.want)
		}
	}
	if isForcedFullGangAgentReason("gang-escalation") {
		t.Fatal("gang-escalation must not trigger redundant cut-request upgrade RPCs on already-capturing survivors")
	}
	if !isForcedFullGangAgentReason("scheduler-preemption") || !isForcedFullGangAgentReason("eviction-api") || !isForcedFullGangAgentReason(reasonFlexStartPlannedHandoff) {
		t.Fatal("expected forced full-gang agent reasons to trigger upgrade RPCs")
	}

	cpuPod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app"}}}}
	gpuPod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{
		Name: "app",
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
		},
	}}}}
	if got := estimateGangSaveSeconds(cpuPod, nil); got != int64(gang.DefaultSaveEstimate(false)/time.Second) {
		t.Fatalf("cpu default save est = %d, want %d", got, int64(gang.DefaultSaveEstimate(false)/time.Second))
	}
	if got := estimateGangSaveSeconds(gpuPod, nil); got != int64(gang.DefaultSaveEstimate(true)/time.Second) {
		t.Fatalf("gpu default save est = %d, want %d", got, int64(gang.DefaultSaveEstimate(true)/time.Second))
	}
	sm := &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"lastSnapshotDuration": "12.2s"}}}
	if got := estimateGangSaveSeconds(gpuPod, sm); got != 13 {
		t.Fatalf("12.2s save est = %d, want 13", got)
	}
	sm.Object["status"] = map[string]any{"lastSnapshotDuration": "100ms"}
	if got := estimateGangSaveSeconds(cpuPod, sm); got != 1 {
		t.Fatalf("100ms save est = %d, want 1", got)
	}
	sm.Object["status"] = map[string]any{"lastSnapshotDuration": "bogus"}
	if got := estimateGangSaveSeconds(cpuPod, sm); got != int64(gang.DefaultSaveEstimate(false)/time.Second) {
		t.Fatalf("invalid duration fallback = %d", got)
	}
}

type fakeCtxRuntimeWithName struct {
	snapshotruntime.Runtime
	fn func(ctx context.Context, id string) (string, error)
}

func (f *fakeCtxRuntimeWithName) ResolveContainerRuntimeName(ctx context.Context, id string) (string, error) {
	return f.fn(ctx, id)
}

func TestWarmPodRuntimeNameCacheAndCaptureBudget(t *testing.T) {
	t.Run("warm_skips_ineligible_no_retry_and_caches", func(t *testing.T) {
		var (
			calls     atomic.Int32
			maxRem    time.Duration
			hasDL     bool
			returnErr = true
			mu        sync.Mutex
		)
		rt := &fakeCtxRuntimeWithName{
			fn: func(ctx context.Context, _ string) (string, error) {
				calls.Add(1)
				mu.Lock()
				defer mu.Unlock()
				if dl, ok := ctx.Deadline(); ok {
					hasDL = true
					if rem := time.Until(dl); rem > maxRem {
						maxRem = rem
					}
				}
				if returnErr {
					return "", errors.New("transient containerd error")
				}
				return " " + snapshotruntime.ExpectedContainerdRuntimeName + " ", nil
			},
		}
		a := &HibernautAgent{
			rt:                    rt,
			allowedRuntimeClasses: []string{"custom-runc"},
			log:                   logr.Discard(),
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "default"},
			Spec:       corev1.PodSpec{RuntimeClassName: ptr.To("custom-runc")},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "app",
					ContainerID: "containerd://cid-1",
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		pod.Status.Phase = corev1.PodRunning
		now := metav1.Now()
		pod.DeletionTimestamp = &now
		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		pod.DeletionTimestamp = nil
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{}
		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		if calls.Load() != 0 {
			t.Fatalf("expected 0 calls for ineligible pods, got %d", calls.Load())
		}

		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		if calls.Load() != 1 {
			t.Fatalf("expected single non-retrying warm lookup on error, got %d", calls.Load())
		}
		mu.Lock()
		if !hasDL || maxRem > runtimeInfoWarmTimeout+50*time.Millisecond {
			mu.Unlock()
			t.Fatalf("expected warm timeout <= %v, got hasDL=%v rem=%v", runtimeInfoWarmTimeout, hasDL, maxRem)
		}
		returnErr = false
		mu.Unlock()

		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		if calls.Load() != 2 {
			t.Fatalf("expected 2nd call to populate cache, got %d", calls.Load())
		}
		// Subsequent warm and capture verification must hit cache without calling containerd.
		a.warmPodRuntimeNameCache(context.Background(), pod, "app")
		if err := a.verifyContainerRuntimeAllowedWithErr(context.Background(), pod, "containerd://cid-1", "capture"); err != nil {
			t.Fatalf("expected cached capture check to succeed, got %v", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected cache hit with 0 extra calls, got %d", calls.Load())
		}
	})

	t.Run("capture_total_budget_capped_at_4s", func(t *testing.T) {
		var calls atomic.Int32
		rt := &fakeCtxRuntimeWithName{
			fn: func(ctx context.Context, _ string) (string, error) {
				calls.Add(1)
				<-ctx.Done()
				return "", ctx.Err()
			},
		}
		a := &HibernautAgent{
			rt:                    rt,
			allowedRuntimeClasses: []string{"custom-runc"},
			log:                   logr.Discard(),
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"},
			Spec:       corev1.PodSpec{RuntimeClassName: ptr.To("custom-runc")},
		}
		start := time.Now()
		err := a.verifyContainerRuntimeAllowedWithErr(context.Background(), pod, "containerd://cid-slow", "capture")
		elapsed := time.Since(start)
		if err == nil || isUnsupportedRuntimeError(err) {
			t.Fatalf("expected retryable fail-closed error, got %v", err)
		}
		if elapsed < 3500*time.Millisecond || elapsed > 5500*time.Millisecond {
			t.Fatalf("capture runtime check elapsed = %v, want ~%v", elapsed, runtimeInfoCaptureTotalBudget)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected 2 attempts within 4s budget (2s + 250ms + 1.75s), got %d", got)
		}
	})
}
