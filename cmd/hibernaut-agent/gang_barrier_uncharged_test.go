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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestGangBarrierTypedCancellationAndGating(t *testing.T) {
	origDelay := gangRestoreReportBaseDelay
	gangRestoreReportBaseDelay = 5 * time.Millisecond
	t.Cleanup(func() { gangRestoreReportBaseDelay = origDelay })

	t.Run("wait_for_restore_go_pod_terminating_emits_preserved_failure", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "term-stage", 2)
		mgr.restoreBarrierTimeout = 5 * time.Second
		var (
			mu      sync.Mutex
			reports []gang.ReportRequest
		)
		stagedCh := make(chan struct{})
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			reports = append(reports, req)
			mu.Unlock()
			if req.State == gang.MemberStaged {
				select {
				case <-stagedCh:
				default:
					close(stagedCh)
				}
			}
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold},
			}, http.StatusOK, nil
		}
		bCtx, cancel := sess.newBarrierContext(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- sess.WaitForRestoreGo(bCtx) }()
		<-stagedCh
		st.mu.Lock()
		st.terminating = true
		st.broadcastLocked()
		st.mu.Unlock()
		err := <-errCh
		if !errors.Is(err, errGangRestorePodTerminating) {
			t.Fatalf("expected errGangRestorePodTerminating, got %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(reports) != 2 || reports[1].State != gang.MemberFailed || !reports[1].SnapshotStillValid || !reports[1].WaitTimeout {
			t.Fatalf("expected preserved MemberFailed after termination, got %+v", reports)
		}
	})

	t.Run("fenced_409_skips_member_failed_while_generic_409_stays_charged", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			errText    string
			wantFenced bool
		}{
			{"fenced", gang.ErrMsgClaimFenced, true},
			{"generic_conflict", "stale generation", false},
		} {
			for _, after := range []bool{false, true} {
				mgr, _, sess := newTestGangRestoreSession(t, fmt.Sprintf("%s-%t", tc.name, after), 2)
				mgr.restoreBarrierTimeout = time.Second
				var failedCalls atomic.Int32
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					if req.State == gang.MemberFailed {
						failedCalls.Add(1)
					}
					return gang.RPCResponse{OK: false, Error: tc.errText}, http.StatusConflict, errors.New(tc.errText)
				}
				var err error
				if after {
					err = sess.AfterRestore(context.Background(), 0)
				} else {
					err = sess.WaitForRestoreGo(context.Background())
				}
				if got := errors.Is(err, errGangClaimFenced); got != tc.wantFenced {
					t.Fatalf("%s after=%t: isClaimFenced=%v (err=%v), want %v", tc.name, after, got, err, tc.wantFenced)
				}
				if tc.wantFenced && failedCalls.Load() != 0 {
					t.Fatalf("%s after=%t: expected no MemberFailed on fenced 409, got %d", tc.name, after, failedCalls.Load())
				}
			}
		}
	})

	t.Run("report_until_acked_deadline_and_termination_normalized", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "ack-to", 2)
		mgr.restoreBarrierTimeout = 40 * time.Millisecond
		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 2, Rev: 1, Phase: gang.PhaseSuspended, Gate: gang.GateHold}
		st.mu.Unlock()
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
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			return gang.RPCResponse{Error: "unavailable"}, http.StatusServiceUnavailable, errors.New("503")
		}
		err := sess.AfterRestore(context.Background(), 0)
		if !errors.Is(err, errGangRestoreWaitTimeout) {
			t.Fatalf("expected errGangRestoreWaitTimeout on AfterRestore ack timeout, got %v", err)
		}
		mu.Lock()
		got := failReq
		mu.Unlock()
		if got == nil || !got.SnapshotStillValid || !got.WaitTimeout {
			t.Fatalf("expected preserved MemberFailed on AfterRestore ack timeout, got %+v", got)
		}
	})

	t.Run("wait_for_restore_go_gates_gen_post_open_and_restore_go", func(t *testing.T) {
		// Stale gen with RestoreGo=true and Resuming/GateHold with RestoreGo=false must not release.
		mgr, st, sess := newTestGangRestoreSession(t, "gate-hold", 2)
		mgr.restoreBarrierTimeout = 80 * time.Millisecond
		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 1, Rev: 9, Phase: gang.PhaseSuspended, RestoreGo: true}
		st.mu.Unlock()
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		if err := sess.WaitForRestoreGo(context.Background()); !errors.Is(err, errGangRestoreWaitTimeout) {
			t.Fatalf("expected stale gen RestoreGo ignored (timeout), got %v", err)
		}

		mgr2, _, sess2 := newTestGangRestoreSession(t, "res-nogo", 2)
		mgr2.restoreBarrierTimeout = 60 * time.Millisecond
		mgr2.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 4, Phase: gang.PhaseResuming, Gate: gang.GateHold, RestoreGo: false},
			}, http.StatusOK, nil
		}
		if err := sess2.WaitForRestoreGo(context.Background()); !errors.Is(err, errGangRestoreWaitTimeout) {
			t.Fatalf("expected Resuming without RestoreGo to stay blocked, got %v", err)
		}

		for _, dir := range []*gang.Directive{
			{Gen: 2, Rev: 5, Phase: gang.PhaseResuming, Gate: gang.GateOpen, RestoreGo: true},
			{Gen: 2, Rev: 6, Phase: gang.PhaseRunning, Gate: gang.GateOpen, RestoreGo: true},
		} {
			mgr3, _, sess3 := newTestGangRestoreSession(t, "post-open-"+string(dir.Phase), 2)
			mgr3.restoreBarrierTimeout = time.Second
			mgr3.reportFn = func(_ context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
				return gang.RPCResponse{OK: true, Directive: dir}, http.StatusOK, nil
			}
			err := sess3.WaitForRestoreGo(context.Background())
			if err == nil || isGangUnchargedBarrierError(err) {
				t.Fatalf("expected post-open %s rejected, got %v", dir.Phase, err)
			}
		}
	})

	t.Run("orphaned_staged_pod_exits_on_fence_and_rereports_on_new_epoch", func(t *testing.T) {
		mgr, st, sess := newTestGangRestoreSession(t, "fence-dir", 2)
		mgr.restoreBarrierTimeout = 2 * time.Second
		var failed atomic.Int32
		staged := make(chan struct{})
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberFailed {
				failed.Add(1)
			}
			if req.State == gang.MemberStaged {
				select {
				case <-staged:
				default:
					close(staged)
				}
			}
			return gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimEpoch: 1},
			}, http.StatusOK, nil
		}
		errCh := make(chan error, 1)
		go func() { errCh <- sess.WaitForRestoreGo(context.Background()) }()
		<-staged
		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 2, Rev: 3, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimFenced: true}
		st.broadcastLocked()
		st.mu.Unlock()
		if err := <-errCh; !errors.Is(err, errGangClaimFenced) {
			t.Fatalf("expected errGangClaimFenced on fenced directive, got %v", err)
		}
		if failed.Load() != 0 {
			t.Fatalf("expected no MemberFailed on fenced directive, got %d", failed.Load())
		}

		// New claim epoch triggers a fresh MemberStaged report before releasing on RestoreGo.
		mgr2, st2, sess2 := newTestGangRestoreSession(t, "epoch-bump", 2)
		mgr2.restoreBarrierTimeout = 2 * time.Second
		var stagedCount atomic.Int32
		firstStaged := make(chan struct{})
		mgr2.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberStaged {
				n := stagedCount.Add(1)
				if n == 1 {
					close(firstStaged)
					return gang.RPCResponse{
						OK:        true,
						Directive: &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimEpoch: 1},
					}, http.StatusOK, nil
				}
				return gang.RPCResponse{
					OK:        true,
					Directive: &gang.Directive{Gen: 2, Rev: 6, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimEpoch: 2, RestoreGo: true},
				}, http.StatusOK, nil
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		errCh2 := make(chan error, 1)
		go func() { errCh2 <- sess2.WaitForRestoreGo(context.Background()) }()
		<-firstStaged
		st2.mu.Lock()
		st2.directive = &gang.Directive{Gen: 2, Rev: 5, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimEpoch: 2, RestoreGo: true}
		st2.broadcastLocked()
		st2.mu.Unlock()
		if err := <-errCh2; err != nil {
			t.Fatalf("expected WaitForRestoreGo success after epoch re-report, got %v", err)
		}
		if got := stagedCount.Load(); got != 2 {
			t.Fatalf("expected 2 MemberStaged reports across epoch change, got %d", got)
		}
	})
}

func TestGangUnchargedBarrierFailureAccounting(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gang-wait-job", Namespace: "default", UID: "uid-gang-wait"}}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
			"status": map[string]interface{}{
				"phase":          "Restoring",
				"lastSnapshotID": "snap-gang-1",
			},
		},
	}
	cs := k8sfake.NewSimpleClientset(job)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)

	errs := []error{
		errGangRestoreWaitTimeout,
		errGangRestoreWaitTimeout,
		errGangRestorePodTerminating,
		errGangClaimFenced,
	}
	for i, waitErr := range errs {
		nodeName := "healthy-node-0"
		pod := makeSafetyTestPod(fmt.Sprintf("gw-pod-%d", i), fmt.Sprintf("uid-gw-%d", i), nodeName, job.Name, string(job.UID))
		pod.Annotations[annRestoreFrom] = "snap-gang-1"
		pod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
		pod.Annotations[gang.AnnGangID] = string(job.UID)
		pod.Annotations[gang.AnnGangIndex] = "0"
		pod.Annotations[gang.AnnGangSize] = "2"
		if _, err := cs.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: nodeName, Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  nodeName,
			nodeClass: "cpu",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		if kept := agent.handleGangStagedWaitFailure(ctx, pod, fmt.Sprintf("cid-%d", i), "snap-gang-1", "trainer", "15m", false, waitErr); kept {
			t.Fatalf("step %d (%v): expected kept=false", i, waitErr)
		}
		curSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		phase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
		att, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreInterruptions")
		preemptedNode, _, _ := unstructured.NestedString(curSM.Object, "status", "preemptedNode")
		failedNodes, _, _ := unstructured.NestedStringSlice(curSM.Object, "status", "failedRestoreNodes")
		msg, _, _ := unstructured.NestedString(curSM.Object, "status", "message")
		if phase != "Migrating" || att != 0 || intr != 0 {
			t.Fatalf("step %d (%v): got phase=%q attempts=%d interruptions=%d, want Migrating/0/0", i, waitErr, phase, att, intr)
		}
		if preemptedNode != "" || len(failedNodes) != 0 {
			t.Fatalf("step %d (%v): healthy node poisoned: preemptedNode=%q failedNodes=%v", i, waitErr, preemptedNode, failedNodes)
		}
		if strings.Contains(msg, "Spot node preemption") {
			t.Fatalf("step %d (%v): misleading message %q", i, waitErr, msg)
		}
	}

	// Real node preemption during a barrier wait still charges restoreInterruptions.
	pod := makeSafetyTestPod("gw-pod-preempt", "uid-gw-preempt", "dying-node-1", job.Name, string(job.UID))
	pod.Annotations[annRestoreFrom] = "snap-gang-1"
	if _, err := cs.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "dying-node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:  "dying-node-1",
		nodeClass: "cpu",
		clientset: cs,
		dynClient: dyn,
		log:       logr.Discard(),
	}
	agent.handleRestoreAttemptFailureWithShutdown(ctx, pod, "cid-p", "snap-gang-1", "trainer", "1m",
		fmt.Errorf("gang staged restore barrier failed: %w", errGangRestorePodTerminating),
		false, true, false, false, false)
	curSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	att, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
	intr, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreInterruptions")
	preemptedNode, _, _ := unstructured.NestedString(curSM.Object, "status", "preemptedNode")
	if att != 0 || intr != 1 || preemptedNode != "dying-node-1" {
		t.Fatalf("real preemption: got attempts=%d interruptions=%d preemptedNode=%q, want 0/1/dying-node-1", att, intr, preemptedNode)
	}
}

func TestGangSurvivorReportMemberOpenWithRetry(t *testing.T) {
	mgr, st, sess := newTestGangRestoreSession(t, "surv-open", 2)
	mgr.directiveRetryBase = 5 * time.Millisecond
	dir := gang.Directive{Gen: 2, Rev: 9, Phase: gang.PhaseResuming, Gate: gang.GateOpen}
	st.mu.Lock()
	st.restoreActive = false
	st.directive = &dir
	st.openAppliedRev = 9
	st.openPendingRev = 9
	ident := st.ident
	st.mu.Unlock()

	var calls atomic.Int32
	sawSecond := make(chan struct{})
	releaseSecond := make(chan struct{})
	mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		if req.State != gang.MemberOpen || req.Gang.Rev != 9 {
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
			revBefore := st.openRev
			st.mu.Unlock()
			if revBefore != 0 {
				t.Errorf("openRev advanced before ack: %d", revBefore)
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.reportMemberOpenWithRetry(ctx, st, sess.pod.DeepCopy(), ident, dir, false, false)
	}()

	select {
	case <-sawSecond:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for MemberOpen retry after 503")
	}
	st.mu.Lock()
	after503 := st.openRev
	st.mu.Unlock()
	if after503 != 0 {
		t.Fatalf("openRev after 503 = %d, want 0", after503)
	}
	close(releaseSecond)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reportMemberOpenWithRetry completion")
	}
	st.mu.Lock()
	gotRev, gotPending := st.openRev, st.openPendingRev
	st.mu.Unlock()
	if gotRev != 9 || gotPending != 0 || calls.Load() != 3 {
		t.Fatalf("got openRev=%d pending=%d calls=%d, want 9/0/3", gotRev, gotPending, calls.Load())
	}

	// closeLocked cancels an in-flight openCancel and clears openPendingRev.
	oCtx, oCancel := context.WithCancel(context.Background())
	st.mu.Lock()
	st.openCancel = oCancel
	st.openPendingRev = 11
	st.closeLocked()
	pendingAfterClose := st.openPendingRev
	st.mu.Unlock()
	if oCtx.Err() == nil || pendingAfterClose != 0 {
		t.Fatalf("expected closeLocked to cancel openCancel and clear openPendingRev, err=%v pending=%d", oCtx.Err(), pendingAfterClose)
	}
}
