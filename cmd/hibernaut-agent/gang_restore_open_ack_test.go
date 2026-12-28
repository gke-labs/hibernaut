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
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
)

func TestGangNormalizePreOpenBarrierErrorNeverReturnsNil(t *testing.T) {
	mgr, st, sess := newTestGangRestoreSession(t, "norm-toctou", 2)
	mgr.reportFn = func(_ context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
		return gang.RPCResponse{OK: true}, http.StatusOK, nil
	}
	ident := st.ident

	// Direct TOCTOU: waitCtx expired and parentCtx canceled after caller captured nil err.
	parentCtx, cancelParent := context.WithCancel(context.Background())
	waitCtx, cancelWait := context.WithDeadline(parentCtx, time.Now().Add(-time.Second))
	defer cancelWait()
	cancelParent()
	if got := sess.normalizePreOpenBarrierError(parentCtx, waitCtx, ident, nil); !errors.Is(got, context.Canceled) {
		t.Fatalf("expected context.Canceled when parent canceled and err is nil, got %v", got)
	}
	if got := sess.normalizePreOpenBarrierError(parentCtx, waitCtx, ident, waitCtx.Err()); got == nil {
		t.Fatal("expected non-nil error when passing waitCtx.Err() with canceled parent")
	}

	// Only waitCtx canceled (not DeadlineExceeded) with nil err and live parent still returns waitCtx.Err().
	liveParent := context.Background()
	canceledWait, cancelOnlyWait := context.WithCancel(liveParent)
	cancelOnlyWait()
	if got := sess.normalizePreOpenBarrierError(liveParent, canceledWait, ident, nil); !errors.Is(got, context.Canceled) {
		t.Fatalf("expected context.Canceled from waitCtx, got %v", got)
	}

	// Concurrent waitCtx expiry and parentCtx cancellation across WaitForRestoreGo never returns nil.
	for i := 0; i < 40; i++ {
		pCtx, pCancel := context.WithCancel(context.Background())
		wCtx, wCancel := context.WithTimeout(pCtx, 50*time.Microsecond)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-wCtx.Done()
			pCancel()
		}()
		<-wCtx.Done()
		if got := sess.normalizePreOpenBarrierError(pCtx, wCtx, ident, pCtx.Err()); got == nil {
			wCancel()
			wg.Wait()
			t.Fatalf("iteration %d: normalizePreOpenBarrierError returned nil", i)
		}
		if got := sess.normalizePreOpenBarrierError(pCtx, wCtx, ident, wCtx.Err()); got == nil {
			wCancel()
			wg.Wait()
			t.Fatalf("iteration %d: normalizePreOpenBarrierError(waitCtx.Err()) returned nil", i)
		}
		wCancel()
		wg.Wait()
	}

	// WaitForRestoreGo and AfterRestore under simultaneous timeout and parent cancel never return nil.
	mgr.restoreBarrierTimeout = time.Millisecond
	for i := 0; i < 10; i++ {
		pCtx, pCancel := context.WithCancel(context.Background())
		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold}
		st.restoreActive = true
		st.mu.Unlock()
		go func() {
			time.Sleep(time.Millisecond)
			pCancel()
		}()
		if err := sess.WaitForRestoreGo(pCtx); err == nil {
			pCancel()
			t.Fatalf("iteration %d: WaitForRestoreGo returned nil on concurrent timeout/cancel", i)
		}
		pCancel()

		pCtx2, pCancel2 := context.WithCancel(context.Background())
		st.mu.Lock()
		st.directive = &gang.Directive{Gen: 2, Rev: 2, Phase: gang.PhaseSuspended, Gate: gang.GateHold}
		st.restoreActive = true
		st.mu.Unlock()
		go func() {
			time.Sleep(time.Millisecond)
			pCancel2()
		}()
		if err := sess.AfterRestore(pCtx2, 0); err == nil {
			pCancel2()
			t.Fatalf("iteration %d: AfterRestore returned nil on concurrent timeout/cancel", i)
		}
		pCancel2()
	}
}

func TestGangRestoredMemberOpenAckRetriesPastDefaultBudget(t *testing.T) {
	t.Run("retries_20s_past_15s_budget_and_opens_once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			if gangOpenReportRetryBudget != 15*time.Second {
				t.Fatalf("unexpected default gangOpenReportRetryBudget: %s", gangOpenReportRetryBudget)
			}
			mgr, st, sess := newTestGangRestoreSession(t, "open-ack-20s", 2)
			var applyCalls atomic.Int32
			mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				applyCalls.Add(1)
				return false, nil
			}
			start := time.Now()
			dir := &gang.Directive{
				Gen:          2,
				Rev:          11,
				Phase:        gang.PhaseResuming,
				Gate:         gang.GateOpen,
				DeadlineUnix: start.Add(30 * time.Second).Unix(),
			}
			st.mu.Lock()
			st.directive = dir
			ident := st.ident
			ns := st.netns
			cidr := st.cidr
			vip := st.vip
			st.mu.Unlock()

			var (
				attempts      atomic.Int32
				sawEarlyAck   atomic.Bool
				sawUnapplied  atomic.Bool
				ackedAtOffset time.Duration
			)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State != gang.MemberOpen {
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				attempts.Add(1)
				st.mu.Lock()
				if st.openRev != 0 {
					sawEarlyAck.Store(true)
				}
				if st.openAppliedRev != dir.Rev {
					sawUnapplied.Store(true)
				}
				st.mu.Unlock()
				elapsed := time.Since(start)
				if elapsed < 20*time.Second {
					return gang.RPCResponse{OK: false, Error: "unavailable"}, http.StatusServiceUnavailable, errors.New("503")
				}
				ackedAtOffset = elapsed
				return gang.RPCResponse{OK: true, Directive: dir}, http.StatusOK, nil
			}

			if err := sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, dir, true); err != nil {
				t.Fatalf("completeOpen: %v", err)
			}
			if sawEarlyAck.Load() {
				t.Fatal("openRev advanced before acknowledged 200 + OK")
			}
			if sawUnapplied.Load() {
				t.Fatal("openAppliedRev was not recorded when physical Open ran")
			}
			if ackedAtOffset < 20*time.Second || ackedAtOffset >= 30*time.Second {
				t.Fatalf("expected ack between 20s and 30s, got %s (attempts=%d)", ackedAtOffset, attempts.Load())
			}
			st.mu.Lock()
			gotOpenRev := st.openRev
			gotAppliedRev := st.openAppliedRev
			st.restoreActive = false
			st.mu.Unlock()
			if gotOpenRev != dir.Rev || gotAppliedRev != dir.Rev {
				t.Fatalf("expected openRev=%d openAppliedRev=%d, got %d / %d", dir.Rev, dir.Rev, gotOpenRev, gotAppliedRev)
			}
			// Re-applying the same directive or calling completeOpen again must not re-run physical Open.
			mgr.applyDirective(context.Background(), st, dir)
			st.mu.Lock()
			st.restoreActive = true
			st.mu.Unlock()
			if err := sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, dir, false); err != nil {
				t.Fatalf("repeat completeOpen: %v", err)
			}
			if got := applyCalls.Load(); got != 1 {
				t.Fatalf("expected physical Open (applyRulesetFn) exactly once, got %d", got)
			}
		})
	})

	t.Run("after_restore_ignores_spent_pre_open_barrier_timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mgr, st, sess := newTestGangRestoreSession(t, "open-ack-after", 2)
			mgr.restoreBarrierTimeout = time.Second
			start := time.Now()
			openDir := &gang.Directive{
				Gen:          2,
				Rev:          12,
				Phase:        gang.PhaseResuming,
				Gate:         gang.GateOpen,
				DeadlineUnix: start.Add(30 * time.Second).Unix(),
			}
			var openAckedAt time.Duration
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberRestored {
					return gang.RPCResponse{OK: true, Directive: openDir}, http.StatusOK, nil
				}
				if req.State == gang.MemberOpen {
					if time.Since(start) < 20*time.Second {
						return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("503")
					}
					openAckedAt = time.Since(start)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			if err := sess.AfterRestore(context.Background(), 0); err != nil {
				t.Fatalf("AfterRestore: %v", err)
			}
			if openAckedAt < 20*time.Second {
				t.Fatalf("expected MemberOpen ack after 20s despite 1s pre-open barrier, got %s", openAckedAt)
			}
			st.mu.Lock()
			gotOpenRev := st.openRev
			st.mu.Unlock()
			if gotOpenRev != openDir.Rev {
				t.Fatalf("expected openRev=%d, got %d", openDir.Rev, gotOpenRev)
			}
		})
	})

	t.Run("timeout_returns_nil_without_advancing_open_rev", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mgr, st, sess := newTestGangRestoreSession(t, "open-ack-timeout", 2)
			var applyCalls atomic.Int32
			mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				applyCalls.Add(1)
				return false, nil
			}
			start := time.Now()
			dir := &gang.Directive{
				Gen:          2,
				Rev:          15,
				Phase:        gang.PhaseResuming,
				Gate:         gang.GateOpen,
				DeadlineUnix: start.Add(25 * time.Second).Unix(),
			}
			st.mu.Lock()
			st.directive = dir
			ident, ns, cidr, vip := st.ident, st.netns, st.cidr, st.vip
			st.mu.Unlock()
			mgr.reportFn = func(_ context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
				// Also verify 200 with OK=false does not advance openRev.
				return gang.RPCResponse{OK: false, Error: "not ready"}, http.StatusOK, nil
			}
			if err := sess.completeOpen(context.Background(), ns, cidr, vip, ident, false, dir, true); err != nil {
				t.Fatalf("expected nil on ack timeout so running container stays alive, got %v", err)
			}
			if elapsed := time.Since(start); elapsed < 25*time.Second {
				t.Fatalf("expected retries up to 25s deadline, stopped at %s", elapsed)
			}
			st.mu.Lock()
			gotOpen, gotApplied := st.openRev, st.openAppliedRev
			st.mu.Unlock()
			if gotOpen != 0 || gotApplied != dir.Rev || applyCalls.Load() != 1 {
				t.Fatalf("expected openRev=0 openAppliedRev=%d applyCalls=1, got %d / %d / %d",
					dir.Rev, gotOpen, gotApplied, applyCalls.Load())
			}
		})
	})

	t.Run("stops_promptly_on_supersession_and_delete", func(t *testing.T) {
		for _, mode := range []string{"superseded", "deleted"} {
			t.Run(mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					mgr, st, sess := newTestGangRestoreSession(t, "open-ack-"+mode, 2)
					start := time.Now()
					dir := &gang.Directive{
						Gen:          2,
						Rev:          10,
						Phase:        gang.PhaseResuming,
						Gate:         gang.GateOpen,
						DeadlineUnix: start.Add(60 * time.Second).Unix(),
					}
					st.mu.Lock()
					st.directive = dir
					ident := st.ident
					st.mu.Unlock()
					mgr.reportFn = func(_ context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
						return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("503")
					}
					go func() {
						time.Sleep(2 * time.Second)
						if mode == "superseded" {
							mgr.applyDirective(context.Background(), st, &gang.Directive{
								Gen: 2, Rev: 11, Phase: gang.PhaseRunning, Gate: gang.GateOpen,
							})
						} else {
							st.mu.Lock()
							st.deleted = true
							if st.openCancel != nil {
								st.openCancel()
							}
							st.mu.Unlock()
						}
					}()
					if err := sess.reportMemberOpenWithRetry(context.Background(), ident, dir); err != nil {
						t.Fatalf("expected nil on %s, got %v", mode, err)
					}
					if elapsed := time.Since(start); elapsed >= 5*time.Second {
						t.Fatalf("expected prompt stop on %s, took %s", mode, elapsed)
					}
					st.mu.Lock()
					gotOpen := st.openRev
					st.mu.Unlock()
					if gotOpen != 0 {
						t.Fatalf("expected openRev=0 without ack, got %d", gotOpen)
					}
				})
			})
		}
	})

	t.Run("same_gen_resuming_open_rev_bump_keeps_retrying_and_reapplies_after_restore", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mgr, st, sess := newTestGangRestoreSession(t, "open-ack-same-open-bump", 2)
			start := time.Now()
			openDir10 := &gang.Directive{
				Gen:          2,
				Rev:          10,
				Phase:        gang.PhaseResuming,
				Gate:         gang.GateOpen,
				DeadlineUnix: start.Add(60 * time.Second).Unix(),
			}
			openDir11 := &gang.Directive{
				Gen:          2,
				Rev:          11,
				Phase:        gang.PhaseResuming,
				Gate:         gang.GateOpen,
				DeadlineUnix: start.Add(90 * time.Second).Unix(),
			}
			var (
				mu        sync.Mutex
				ackedRevs []uint64
				bumped    atomic.Bool
			)
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.State == gang.MemberRestored {
					return gang.RPCResponse{OK: true, Directive: openDir10}, http.StatusOK, nil
				}
				if req.State == gang.MemberOpen {
					if !bumped.Load() {
						return gang.RPCResponse{OK: false}, http.StatusServiceUnavailable, errors.New("503")
					}
					mu.Lock()
					ackedRevs = append(ackedRevs, req.Gang.Rev)
					mu.Unlock()
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			go func() {
				time.Sleep(time.Second)
				mgr.applyDirective(context.Background(), st, openDir11)
				bumped.Store(true)
			}()
			if err := sess.AfterRestore(context.Background(), 0); err != nil {
				t.Fatalf("AfterRestore: %v", err)
			}
			synctest.Wait()
			mu.Lock()
			gotRevs := append([]uint64(nil), ackedRevs...)
			mu.Unlock()
			if len(gotRevs) == 0 || gotRevs[0] != 10 {
				t.Fatalf("expected rev 10 MemberOpen retry to finish after rev 11 open bump, got acked=%v", gotRevs)
			}
			st.mu.Lock()
			applied := st.directiveApplied
			curRev := st.directive.Rev
			st.mu.Unlock()
			if curRev != 11 || !applied {
				t.Fatalf("expected unapplied rev 11 directive re-applied after AfterRestore, got rev=%d applied=%v", curRev, applied)
			}
		})
	})
}

func TestGangRestoreMemberFailedCarriesAckedClaimEpoch(t *testing.T) {
	mgr, st, sess := newTestGangRestoreSession(t, "fail-epoch", 2)
	var (
		mu      sync.Mutex
		reports []gang.ReportRequest
	)
	mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		mu.Lock()
		reports = append(reports, req)
		mu.Unlock()
		if req.State == gang.MemberStaged {
			return gang.RPCResponse{
				OK: true,
				Directive: &gang.Directive{
					Gen: 2, Rev: 3, Phase: gang.PhaseSuspended, Gate: gang.GateHold,
					ClaimEpoch: 1, RestoreGo: true,
				},
			}, http.StatusOK, nil
		}
		return gang.RPCResponse{OK: true}, http.StatusOK, nil
	}
	if err := sess.WaitForRestoreGo(context.Background()); err != nil {
		t.Fatalf("WaitForRestoreGo: %v", err)
	}
	// Even if a newer epoch-2 directive arrives before this session re-stages,
	// its failure report must carry the epoch-1 claim it actually staged under.
	st.mu.Lock()
	st.directive = &gang.Directive{
		Gen: 2, Rev: 9, Phase: gang.PhaseSuspended, Gate: gang.GateHold, ClaimEpoch: 2,
	}
	st.mu.Unlock()
	sess.AbortBeforeRestore(context.Background(), "late epoch-1 restore failure", false)

	// Pre-restore failure on a fresh Pod without cached st.directive reads ClaimEpoch from AnnGangDirective.
	pod2 := makeAgentTestGangPod("train-1")
	pod2.UID = "u-fail-epoch-2"
	pod2.Annotations[gang.AnnGangGen] = "2"
	rawDir, _ := json.Marshal(gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: 2, Rev: 5, Phase: gang.PhaseSuspended, ClaimEpoch: 4})
	pod2.Annotations[gang.AnnGangDirective] = string(rawDir)
	mgr.agent.reportGangPreRestoreFailed(context.Background(), pod2, "download failed", false)

	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 3 {
		t.Fatalf("expected 3 reports, got %+v", reports)
	}
	if reports[1].State != gang.MemberFailed || reports[1].ClaimEpoch != 1 {
		t.Fatalf("expected AbortBeforeRestore ClaimEpoch=1, got %+v", reports[1])
	}
	if reports[2].State != gang.MemberFailed || reports[2].ClaimEpoch != 4 {
		t.Fatalf("expected reportGangPreRestoreFailed ClaimEpoch=4, got %+v", reports[2])
	}
}

func TestObservedPodDirectiveClaimEpochPrefersSameGenZeroOverStalePod(t *testing.T) {
	_, st, _ := newTestGangRestoreSession(t, "obs-epoch", 2)
	makePodWithDir := func(gen, rev, epoch uint64) *gang.Directive {
		return &gang.Directive{V: gang.DirectiveVersion, Gang: "g1", Gen: gen, Rev: rev, Phase: gang.PhaseSuspended, ClaimEpoch: epoch}
	}
	pod := makeAgentTestGangPod("train-obs")
	setPodDir := func(d *gang.Directive) {
		raw, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		pod.Annotations[gang.AnnGangDirective] = string(raw)
	}

	// Same-gen PhaseRunning directive with ClaimEpoch=0 must not fall back to a stale Pod annotation.
	st.mu.Lock()
	st.directive = &gang.Directive{Gen: 2, Rev: 10, Phase: gang.PhaseRunning, Gate: gang.GateOpen, ClaimEpoch: 0}
	st.mu.Unlock()
	setPodDir(makePodWithDir(2, 9, 1))
	if got := observedPodDirectiveClaimEpoch(st, pod, 2); got != 0 {
		t.Fatalf("stale pod rev 9: got epoch %d, want 0", got)
	}
	setPodDir(makePodWithDir(2, 10, 1))
	if got := observedPodDirectiveClaimEpoch(st, pod, 2); got != 0 {
		t.Fatalf("equal pod rev 10: got epoch %d, want 0", got)
	}
	// Strictly newer same-gen Pod annotation is consulted.
	setPodDir(makePodWithDir(2, 11, 3))
	if got := observedPodDirectiveClaimEpoch(st, pod, 2); got != 3 {
		t.Fatalf("newer pod rev 11: got epoch %d, want 3", got)
	}
	// Different-gen or nil st.directive falls back to same-gen Pod annotation.
	st.mu.Lock()
	st.directive = &gang.Directive{Gen: 1, Rev: 50, Phase: gang.PhaseRunning, ClaimEpoch: 0}
	st.mu.Unlock()
	setPodDir(makePodWithDir(2, 2, 5))
	if got := observedPodDirectiveClaimEpoch(st, pod, 2); got != 5 {
		t.Fatalf("different-gen st.directive: got epoch %d, want 5", got)
	}
	st.mu.Lock()
	st.directive = nil
	st.mu.Unlock()
	if got := observedPodDirectiveClaimEpoch(st, pod, 2); got != 5 {
		t.Fatalf("nil st.directive: got epoch %d, want 5", got)
	}
}
