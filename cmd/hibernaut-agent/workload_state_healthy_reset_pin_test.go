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
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func forwardTestHTTP(w http.ResponseWriter, r *http.Request, targetBase string) (int, []byte, http.Header, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	path := r.URL.EscapedPath()
	if path == "" {
		path = r.URL.Path
	}
	dst := targetBase + path
	if r.URL.RawQuery != "" {
		dst += "?" + r.URL.RawQuery
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, dst, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header = r.Header.Clone()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, nil, err
	}
	if w != nil {
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(respBody)
	}
	return resp.StatusCode, respBody, resp.Header.Clone(), nil
}

func setupHealthyResetPinFixture(t *testing.T, name, snapID string, withMemo bool) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target, func(time.Duration)) {
	t.Helper()
	ctx := context.Background()
	agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, name, snapID, 0, nil)
	gcsCli.RetryMaxAttempts = 1
	var nowMu sync.Mutex
	now := time.Now().UTC()
	agent.flexNowFn = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	sm, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
	if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
		ContainerName: "trainer", LastSnapshotID: snapID, SnapshotBucket: "mk-bkt", Phase: "Resumed",
		PreemptionCount: 1, UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 4,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapID, Bucket: "mk-bkt", Attempts: 1}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	pod.Annotations[annRestoreDone] = "true"
	pod.Annotations[workload.AnnotationRestoredAt] = now.Add(-75 * time.Second).Format(time.RFC3339Nano)
	if _, err := agent.clientset.CoreV1().Pods("default").Update(ctx, pod.DeepCopy(), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if withMemo {
		slot := gcsstore.WorkloadStateSlot{SnapshotID: snapID, Bucket: "mk-bkt", Attempts: 1}
		agent.recordRestoreAttemptEpochWithSlot(string(pod.UID), "sm-uid-"+name, snapID, "mk-bkt", 0, 4, &slot)
	}
	return agent, gcsCli, pod, target, advance
}

func TestHealthyResetPinnedBaselineAndConvergence(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("pin-0", time.Unix(1797004000, 0))
	snap2 := workload.FormatShardedSnapshotID("pin-1", time.Unix(1797004100, 0))

	for _, between := range []string{"backoff_expiry", "cancel_keep_persisted", "block_and_release"} {
		t.Run("no_memo_two_cycles_preserves_charge_"+between, func(t *testing.T) {
			name := "nm-" + strings.ReplaceAll(between, "_", "-")
			agent, gcsCli, pod, target, advance := setupHealthyResetPinFixture(t, name, snap1, false)
			uid := string(pod.UID)

			upstream := gcsCli.BaseURL
			directCli := gcsstore.NewClient("mk-bkt", "hibernaut")
			directCli.BaseURL = upstream
			directCli.NamespaceIsolation = true
			directCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)

			var mediaGets, posts atomic.Int32
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
					posts.Add(1)
				}
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
					n := mediaGets.Add(1)
					// 1st media GET is cycle 1 LoadWorkloadState; 2nd is inside cycle 1 CAS.
					// Inject an ordinary failure attempt strictly between load and CAS.
					if n == 2 {
						_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
							LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
							ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
							PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
							Ext: &gcsstore.WorkloadStateExt{
								V: 2, ResetEpoch: 4,
								Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
							},
						}, gcsstore.WorkloadStateSaveOptions{})
						if err != nil {
							t.Errorf("inject ordinary failure attempt: %v", err)
						}
					}
				}
				if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				}
			}))
			defer proxy.Close()
			gcsCli.BaseURL = proxy.URL

			// Cycle 1 pins (epoch=4, attempts=1), then skips after attempts becomes 2.
			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 2 || posts.Load() != 0 {
				t.Fatalf("expected cycle 1 load+CAS skip with 0 POSTs, mediaGets=%d posts=%d", mediaGets.Load(), posts.Load())
			}

			switch between {
			case "backoff_expiry":
				advance(healthyResetBackoffBase + time.Second)
			case "cancel_keep_persisted":
				agent.cancelAndWaitHealthyReset(uid, false)
			case "block_and_release":
				unblock := agent.blockAndCancelHealthyReset(uid)
				unblock()
			}

			// Cycle 2 must run and still reject against the pinned baseline.
			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 4 || posts.Load() != 0 {
				t.Fatalf("expected cycle 2 load+CAS skip with 0 POSTs, mediaGets=%d posts=%d", mediaGets.Load(), posts.Load())
			}

			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
			if ws.Ext.ResetEpoch != 4 || !ok || slot.Attempts != 2 {
				t.Fatalf("expected epoch=4 attempts=2 preserved, got epoch=%d ok=%v slot=%+v", ws.Ext.ResetEpoch, ok, slot)
			}
			if _, hasFailMemo := agent.lookupRestoreAttemptEpoch(uid, "sm-uid-"+name, snap1, "mk-bkt", 0); hasFailMemo {
				t.Fatal("baseline must never populate restoreAttemptEpochs")
			}
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			_, hasBO := agent.healthyResetBackoff[uid]
			bl, hasBL := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			if latched != "" || !hasBO || !hasBL || bl.epoch != 4 || bl.slot.Attempts != 1 {
				t.Fatalf("expected unlatched with backoff and pinned (4,1), got latched=%q hasBO=%v hasBL=%v bl=%+v",
					latched, hasBO, hasBL, bl)
			}

			// clearPersisted=true clears the baseline.
			agent.cancelAndWaitHealthyReset(uid, true)
			agent.mu.Lock()
			_, stillBL := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			if stillBL {
				t.Fatal("expected cancelAndWaitHealthyReset(true) to clear baseline")
			}
		})
	}

	t.Run("baseline_cleared_on_key_change_and_node_sweep", func(t *testing.T) {
		agent, _, pod, _, _ := setupHealthyResetPinFixture(t, "sweep-bl", snap1, false)
		uid := string(pod.UID)
		agent.mu.Lock()
		agent.healthyResetBaseline = map[string]healthyResetBaselineEntry{
			uid:        {key: healthyResetKey{podUID: uid, snapshotID: snap1, incarnation: "old"}, epoch: 1, hasSlot: true},
			"gone-uid": {key: healthyResetKey{podUID: "gone-uid", snapshotID: snap1}, epoch: 1, hasSlot: true},
		}
		agent.mu.Unlock()

		// Sweep drops gone-uid while keeping live pod; key change replaces old incarnation.
		agent.reconcileNode(ctx)
		agent.waitHealthyResets()
		agent.mu.Lock()
		_, hasGone := agent.healthyResetBaseline["gone-uid"]
		agent.mu.Unlock()
		if hasGone {
			t.Fatal("expected reconcileNode sweep to remove deleted pod baseline")
		}

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		_, hasLiveBL := agent.healthyResetBaseline[uid]
		agent.mu.Unlock()
		if latched != snap1 || hasLiveBL {
			t.Fatalf("expected key-changed reset to succeed and clear baseline, latched=%q hasBL=%v", latched, hasLiveBL)
		}
	})

	for _, withMemo := range []bool{true, false} {
		label := "no_memo"
		if withMemo {
			label = "with_memo"
		}
		t.Run("lost_response_503_converges_on_retry_"+label, func(t *testing.T) {
			name := "lr503-" + strings.ReplaceAll(label, "_", "-")
			agent, gcsCli, pod, target, advance := setupHealthyResetPinFixture(t, name, snap1, withMemo)
			uid := string(pod.UID)
			upstream := gcsCli.BaseURL

			var posts atomic.Int32
			var dropped atomic.Bool
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
					posts.Add(1)
					if dropped.CompareAndSwap(false, true) {
						code, _, _, err := forwardTestHTTP(nil, r, upstream)
						if err != nil || code != http.StatusOK {
							t.Errorf("expected upstream commit 200, got code=%d err=%v", code, err)
						}
						http.Error(w, "lost response", http.StatusServiceUnavailable)
						return
					}
				}
				if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				}
			}))
			defer proxy.Close()
			gcsCli.BaseURL = proxy.URL
			gcsCli.RetryMaxAttempts = 1

			// Cycle 1 commits E+1 (5) upstream, sees 503, stays unlatched with pin intact.
			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("expected 1 POST on cycle 1, got %d", posts.Load())
			}
			agent.mu.Lock()
			latched1 := agent.healthyResetPersisted[uid]
			_, hasBO1 := agent.healthyResetBackoff[uid]
			_, hasBL1 := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			if latched1 != "" || !hasBO1 || !hasBL1 {
				t.Fatalf("expected unlatched with backoff and pin after 503, latched=%q bo=%v bl=%v", latched1, hasBO1, hasBL1)
			}

			// Cycle 2 observes E+1 with 0 charges and latches without writing E+2.
			advance(healthyResetBackoffBase + time.Second)
			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("expected zero extra POSTs on cycle 2, total=%d", posts.Load())
			}
			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 {
				t.Fatalf("expected ResetEpoch=5 (no E+2), got ws=%+v err=%v", ws, err)
			}
			agent.mu.Lock()
			latched2 := agent.healthyResetPersisted[uid]
			_, hasBO2 := agent.healthyResetBackoff[uid]
			_, hasBL2 := agent.healthyResetBaseline[uid]
			_, hasEp2 := agent.restoreAttemptEpochs[uid]
			agent.mu.Unlock()
			if latched2 != snap1 || hasBO2 || hasBL2 || hasEp2 {
				t.Fatalf("expected latched and cleared, latched=%q bo=%v bl=%v ep=%v", latched2, hasBO2, hasBL2, hasEp2)
			}
		})
	}

	t.Run("lost_response_commit_then_412_latches_immediately", func(t *testing.T) {
		agent, gcsCli, pod, target, _ := setupHealthyResetPinFixture(t, "lr412", snap1, true)
		uid := string(pod.UID)
		upstream := gcsCli.BaseURL

		var posts atomic.Int32
		var first atomic.Bool
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
				if first.CompareAndSwap(false, true) {
					code, _, _, err := forwardTestHTTP(nil, r, upstream)
					if err != nil || code != http.StatusOK {
						t.Errorf("expected upstream commit 200, got code=%d err=%v", code, err)
					}
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		defer proxy.Close()
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		if posts.Load() != 1 {
			t.Fatalf("expected 1 POST (no E+2 retry write), got %d", posts.Load())
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 {
			t.Fatalf("expected ResetEpoch=5, got ws=%+v err=%v", ws, err)
		}
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		_, hasBO := agent.healthyResetBackoff[uid]
		_, hasBL := agent.healthyResetBaseline[uid]
		_, hasEp := agent.restoreAttemptEpochs[uid]
		agent.mu.Unlock()
		if latched != snap1 || hasBO || hasBL || hasEp {
			t.Fatalf("expected immediate latch and cleared memo/pin/backoff, latched=%q bo=%v bl=%v ep=%v",
				latched, hasBO, hasBL, hasEp)
		}
	})

	for _, mode := range []string{"epoch5_with_charge", "epoch5_changed_snapshot", "epoch5_failed_phase"} {
		t.Run("negative_"+mode, func(t *testing.T) {
			name := "neg-" + strings.ReplaceAll(mode, "_", "-")
			agent, gcsCli, pod, target, _ := setupHealthyResetPinFixture(t, name, snap1, true)
			uid := string(pod.UID)

			// Advance stored state to epoch 5 first, then apply the disqualifying condition.
			if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
				PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
			}, gcsstore.WorkloadStateSaveOptions{
				BumpResetEpoch: true, ResetSnapshotID: snap1, ResetSnapshotBucket: "mk-bkt", OnlyIfExists: true,
			}); err != nil {
				t.Fatal(err)
			}
			upd := gcsstore.WorkloadState{
				LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
				PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(2 * time.Second),
				Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 5},
			}
			switch mode {
			case "epoch5_with_charge":
				upd.Ext.Slots = []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1}}
			case "epoch5_changed_snapshot":
				upd.LastSnapshotID = snap2
			case "epoch5_failed_phase":
				upd.Phase = "Failed"
			}
			if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, upd, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()

			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 {
				t.Fatalf("expected epoch 5 unchanged, got ws=%+v err=%v", ws, err)
			}
			if mode == "epoch5_with_charge" {
				if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 1 {
					t.Fatalf("expected charge preserved, got ok=%v slot=%+v", ok, slot)
				}
			}
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			_, hasBO := agent.healthyResetBackoff[uid]
			_, hasEp := agent.restoreAttemptEpochs[uid]
			agent.mu.Unlock()
			if latched != "" || !hasBO || !hasEp {
				t.Fatalf("expected unlatched with backoff and memo intact, latched=%q bo=%v ep=%v", latched, hasBO, hasEp)
			}
		})
	}

	t.Run("negative_alias_slot_and_unverified_v2", func(t *testing.T) {
		key := healthyResetKey{podUID: "u1", snapshotID: snap1, bucket: "mk-bkt"}
		base := &gcsstore.WorkloadState{
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed", V2Verified: true,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 5,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "", Interruptions: 1}},
			},
		}
		if healthyResetAlreadyApplied(base, key, 4) {
			t.Fatal("expected charged empty-bucket alias slot to block convergence")
		}
		base.Ext.Slots = []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Reason: "stale-reason"}}
		if healthyResetAlreadyApplied(base, key, 4) {
			t.Fatal("expected non-empty Reason to block convergence")
		}
		base.Ext.Slots = nil
		base.V2Verified = false
		if healthyResetAlreadyApplied(base, key, 4) {
			t.Fatal("expected unverified v2 state to block convergence")
		}
		base.V2Verified = true
		if !healthyResetAlreadyApplied(base, key, 4) {
			t.Fatal("expected verified clean E+1 state to converge")
		}
	})

	t.Run("negative_concurrent_cancel_does_not_latch", func(t *testing.T) {
		agent, gcsCli, pod, target, _ := setupHealthyResetPinFixture(t, "neg-cancel", snap1, true)
		uid := string(pod.UID)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "neg-cancel",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
		}, gcsstore.WorkloadStateSaveOptions{
			BumpResetEpoch: true, ResetSnapshotID: snap1, ResetSnapshotBucket: "mk-bkt", OnlyIfExists: true,
		}); err != nil {
			t.Fatal(err)
		}
		upstream := gcsCli.BaseURL
		var mediaGets atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// 2nd media GET is inside SaveWorkloadStateWithOptions; mark job canceled while
			// still allowing the response to return so recordSuccess(true) hits the fence.
			if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && mediaGets.Add(1) == 2 {
				agent.mu.Lock()
				_ = agent.cancelHealthyResetLocked(uid)
				agent.mu.Unlock()
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		defer proxy.Close()
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		_, hasEp := agent.restoreAttemptEpochs[uid]
		_, hasBL := agent.healthyResetBaseline[uid]
		agent.mu.Unlock()
		if latched != "" || hasEp || hasBL {
			t.Fatalf("expected unlatched with stale memo and baseline cleared, latched=%q ep=%v bl=%v", latched, hasEp, hasBL)
		}
	})

	t.Run("unchanged_epoch_updated_at_churn_retries_and_succeeds", func(t *testing.T) {
		agent, gcsCli, pod, target, _ := setupHealthyResetPinFixture(t, "churn", snap1, false)
		uid := string(pod.UID)
		upstream := gcsCli.BaseURL
		directCli := gcsstore.NewClient("mk-bkt", "hibernaut")
		directCli.BaseURL = upstream
		directCli.NamespaceIsolation = true
		directCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)

		var churned atomic.Bool
		var posts atomic.Int32
		var saw412 atomic.Bool
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
				if churned.CompareAndSwap(false, true) {
					_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
						LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "churn",
						ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
						PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(5 * time.Minute),
						Ext: &gcsstore.WorkloadStateExt{
							V: 2, ResetEpoch: 4,
							Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1}},
						},
					}, gcsstore.WorkloadStateSaveOptions{})
					if err != nil {
						t.Errorf("inject UpdatedAt churn: %v", err)
					}
				}
				code, _, _, err := forwardTestHTTP(w, r, upstream)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				} else if code == http.StatusPreconditionFailed {
					saw412.Store(true)
				}
				return
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		defer proxy.Close()
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		if !saw412.Load() || posts.Load() != 2 {
			t.Fatalf("expected 412 from fake GCS then successful retry, saw412=%v posts=%d", saw412.Load(), posts.Load())
		}
		ws, err := directCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 || len(ws.Ext.Slots) != 0 {
			t.Fatalf("expected epoch 5 with cleared slots, got ws=%+v err=%v", ws, err)
		}
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		agent.mu.Unlock()
		if latched != snap1 {
			t.Fatalf("expected latched=%s, got %q", snap1, latched)
		}
	})

	t.Run("unversioned_gcs_and_s3_do_not_latch", func(t *testing.T) {
		for _, provider := range []string{"gcs", "s3"} {
			t.Run(provider, func(t *testing.T) {
				agent, gcsCli, pod, target, _ := setupHealthyResetPinFixture(t, "unver-"+provider, snap1, false)
				uid := string(pod.UID)
				seeded, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
				if err != nil || seeded == nil {
					t.Fatalf("load seeded: %v", err)
				}
				rawSeeded, err := json.Marshal(seeded)
				if err != nil {
					t.Fatal(err)
				}
				var writes atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost || r.Method == http.MethodPut {
						writes.Add(1)
						w.WriteHeader(http.StatusOK)
						return
					}
					if provider == "s3" {
						if r.Method == http.MethodHead {
							w.Header().Set("Content-Length", strconv.Itoa(len(rawSeeded)))
							w.WriteHeader(http.StatusOK)
							return
						}
						if r.Method == http.MethodGet {
							w.WriteHeader(http.StatusOK)
							_, _ = w.Write(rawSeeded)
							return
						}
					} else if r.Method == http.MethodGet {
						if r.URL.Query().Get("alt") == "media" {
							w.WriteHeader(http.StatusOK)
							_, _ = w.Write(rawSeeded)
							return
						}
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(map[string]string{
							"name":   "state.json",
							"bucket": "mk-bkt",
							"size":   strconv.Itoa(len(rawSeeded)),
						})
						return
					}
					http.NotFound(w, r)
				}))
				defer srv.Close()

				if provider == "s3" {
					s3Cli := &gcsstore.Client{
						Provider:           gcsstore.StorageProviderS3,
						Bucket:             "mk-bkt",
						Prefix:             "hibernaut",
						NamespaceIsolation: true,
						S3: gcsstore.S3Config{
							Region:            "us-east-1",
							Endpoint:          srv.URL,
							ForcePathStyle:    true,
							AllowInsecureHTTP: true,
							AccessKeyID:       "AKIAEXAMPLE",
							SecretAccessKey:   "SECRETEXAMPLE",
						},
						AllowLoopbackEndpointForTest: true,
						RetryMaxAttempts:             1,
					}
					s3Cli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
					agent.gcsClient = s3Cli
				} else {
					gcsCli.BaseURL = srv.URL
				}

				agent.ensureRunningStatus(ctx, pod)
				agent.waitHealthyResets()
				if writes.Load() != 0 {
					t.Fatalf("expected 0 writes on unversioned %s object, got %d", provider, writes.Load())
				}
				agent.mu.Lock()
				latched := agent.healthyResetPersisted[uid]
				_, hasBO := agent.healthyResetBackoff[uid]
				agent.mu.Unlock()
				if latched != "" || !hasBO {
					t.Fatalf("expected unlatched with retryable backoff, latched=%q hasBO=%v", latched, hasBO)
				}
			})
		}
	})
}

func TestHealthyResetPinPreservedAcrossDelayedRestoredContainerPatch(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("pin-id-0", time.Unix(1797005000, 0))
	const (
		cid1         = "containerd://ctr-trainer-1"
		wantIdent    = "rc=0;cid=ctr-trainer-1"
		wantKeyIdent = "cid=ctr-trainer-1"
	)

	prepareUnpatched := func(t *testing.T, name string, recordInMem bool) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target, func(time.Duration), time.Time) {
		t.Helper()
		agent, gcsCli, pod, target, advance := setupHealthyResetPinFixture(t, name, snap1, false)
		uid := string(pod.UID)
		restoredAt := agent.flexNow().Add(-75 * time.Second)
		delete(pod.Annotations, annRestoreDone)
		delete(pod.Annotations, workload.AnnotationRestoredAt)
		delete(pod.Annotations, workload.AnnotationRestoredContainer)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  cid1,
			RestartCount: 0,
			Ready:        true,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)},
			},
		}}
		if _, err := agent.clientset.CoreV1().Pods("default").Update(ctx, pod.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.mu.Lock()
		agent.resumedAt = map[string]time.Time{uid: restoredAt}
		agent.mu.Unlock()
		if recordInMem {
			agent.recordRestoredContainerIdentity(pod, cid1)
			if agent.getRestoredContainerIdentity(uid) == nil {
				t.Fatal("expected in-memory restored container identity recorded")
			}
		} else if agent.getRestoredContainerIdentity(uid) != nil {
			t.Fatal("expected no in-memory restored container identity")
		}
		if _, hasMemo := agent.lookupRestoreAttemptEpoch(uid, "sm-uid-"+name, snap1, "mk-bkt", 0); hasMemo {
			t.Fatal("expected no restoreAttemptEpochs memo")
		}
		return agent, gcsCli, pod, target, advance, restoredAt
	}

	patchAndRefetch := func(t *testing.T, agent *HibernautAgent, pod *corev1.Pod) *corev1.Pod {
		t.Helper()
		if !agent.markPodRestoreDone(ctx, pod, snap1) {
			t.Fatal("markPodRestoreDone returned false")
		}
		patched, err := agent.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("refetch pod: %v", err)
		}
		if patched.Annotations[annRestoreDone] != "true" || patched.Annotations[workload.AnnotationRestoredContainer] != wantIdent {
			t.Fatalf("unexpected patched annotations: done=%q ident=%q",
				patched.Annotations[annRestoreDone], patched.Annotations[workload.AnnotationRestoredContainer])
		}
		return patched
	}

	newDirectClient := func(upstream string) *gcsstore.Client {
		cli := gcsstore.NewClient("mk-bkt", "hibernaut")
		cli.BaseURL = upstream
		cli.NamespaceIsolation = true
		cli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
		return cli
	}

	for _, recordInMem := range []bool{true, false} {
		mode := "missing_to_present_enrichment"
		if recordInMem {
			mode = "in_memory_identity"
		}

		t.Run("competing_attempt_"+mode, func(t *testing.T) {
			name := "cid-att-" + strings.ReplaceAll(mode, "_", "-")
			agent, gcsCli, pod, target, advance, _ := prepareUnpatched(t, name, recordInMem)
			uid := string(pod.UID)
			upstream := gcsCli.BaseURL
			directCli := newDirectClient(upstream)

			var mediaGets, posts atomic.Int32
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
					posts.Add(1)
				}
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
					if mediaGets.Add(1) == 2 {
						_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
							LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
							ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
							PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
							Ext: &gcsstore.WorkloadStateExt{
								V: 2, ResetEpoch: 4,
								Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
							},
						}, gcsstore.WorkloadStateSaveOptions{})
						if err != nil {
							t.Errorf("inject competing attempt: %v", err)
						}
					}
				}
				if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				}
			}))
			defer proxy.Close()
			gcsCli.BaseURL = proxy.URL

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 2 || posts.Load() != 0 {
				t.Fatalf("cycle 1: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
			}
			agent.mu.Lock()
			bl1, hasBL1 := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			wantSuffix1 := "|"
			if recordInMem {
				wantSuffix1 = "|" + wantKeyIdent
			}
			if !hasBL1 || !strings.HasSuffix(bl1.key.incarnation, wantSuffix1) {
				t.Fatalf("cycle 1 baseline = (%v, %q), want suffix %q", hasBL1, bl1.key.incarnation, wantSuffix1)
			}

			patched := patchAndRefetch(t, agent, pod)

			// Before backoff expires, the enriched key must keep backoff and not bypass it.
			agent.ensureRunningStatus(ctx, patched)
			agent.waitHealthyResets()
			if mediaGets.Load() != 2 || posts.Load() != 0 {
				t.Fatalf("expected active backoff preserved after patch, mediaGets=%d posts=%d", mediaGets.Load(), posts.Load())
			}
			agent.mu.Lock()
			blMid := agent.healthyResetBaseline[uid]
			boMid := agent.healthyResetBackoff[uid]
			agent.mu.Unlock()
			if !strings.HasSuffix(blMid.key.incarnation, "|"+wantKeyIdent) || !strings.HasSuffix(boMid.key.incarnation, "|"+wantKeyIdent) {
				t.Fatalf("expected enriched baseline/backoff keys, bl=%q bo=%q", blMid.key.incarnation, boMid.key.incarnation)
			}

			advance(healthyResetBackoffBase + time.Second)
			agent.ensureRunningStatus(ctx, patched)
			agent.waitHealthyResets()
			if mediaGets.Load() != 4 || posts.Load() != 0 {
				t.Fatalf("cycle 2: expected mediaGets=4 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
			}

			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
			if ws.Ext.ResetEpoch != 4 || !ok || slot.Attempts != 2 {
				t.Fatalf("expected epoch=4 attempts=2 preserved, got epoch=%d ok=%v slot=%+v", ws.Ext.ResetEpoch, ok, slot)
			}
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			bl2, hasBL2 := agent.healthyResetBaseline[uid]
			bo2, hasBO2 := agent.healthyResetBackoff[uid]
			agent.mu.Unlock()
			if latched != "" || !hasBL2 || bl2.epoch != 4 || bl2.slot.Attempts != 1 || !hasBO2 || bo2.delay != 2*healthyResetBackoffBase {
				t.Fatalf("expected unlatched with pinned (4,1) and doubled backoff, latched=%q bl=(%v,%+v) bo=(%v,%+v)",
					latched, hasBL2, bl2, hasBO2, bo2)
			}
		})

		t.Run("committed_503_lost_response_"+mode, func(t *testing.T) {
			name := "cid-503-" + strings.ReplaceAll(mode, "_", "-")
			agent, gcsCli, pod, target, advance, _ := prepareUnpatched(t, name, recordInMem)
			uid := string(pod.UID)
			upstream := gcsCli.BaseURL

			var posts atomic.Int32
			var dropped atomic.Bool
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
					posts.Add(1)
					if dropped.CompareAndSwap(false, true) {
						code, _, _, err := forwardTestHTTP(nil, r, upstream)
						if err != nil || code != http.StatusOK {
							t.Errorf("expected upstream commit 200, got code=%d err=%v", code, err)
						}
						http.Error(w, "lost response", http.StatusServiceUnavailable)
						return
					}
				}
				if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				}
			}))
			defer proxy.Close()
			gcsCli.BaseURL = proxy.URL
			gcsCli.RetryMaxAttempts = 1

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("cycle 1: expected 1 POST, got %d", posts.Load())
			}

			patched := patchAndRefetch(t, agent, pod)
			advance(healthyResetBackoffBase + time.Second)
			agent.ensureRunningStatus(ctx, patched)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("cycle 2: expected 0 extra POSTs (1 total), got %d", posts.Load())
			}

			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 {
				t.Fatalf("expected ResetEpoch=5, got ws=%+v err=%v", ws, err)
			}
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			_, hasBO := agent.healthyResetBackoff[uid]
			_, hasBL := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			if latched != snap1 || hasBO || hasBL {
				t.Fatalf("expected latched once and cleared, latched=%q bo=%v bl=%v", latched, hasBO, hasBL)
			}
		})
	}

	t.Run("in_flight_enrichment_keeps_job_and_upgrades_pin_and_backoff", func(t *testing.T) {
		agent, gcsCli, pod, target, _, _ := prepareUnpatched(t, "cid-inflight", false)
		uid := string(pod.UID)
		upstream := gcsCli.BaseURL
		directCli := newDirectClient(upstream)

		entered := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		var mediaGets, posts atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
			}
			if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
				switch mediaGets.Add(1) {
				case 1:
					close(entered)
					<-release
				case 2:
					_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
						LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "cid-inflight",
						ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
						PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
						Ext: &gcsstore.WorkloadStateExt{
							V: 2, ResetEpoch: 4,
							Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
						},
					}, gcsstore.WorkloadStateSaveOptions{})
					if err != nil {
						t.Errorf("inject competing attempt: %v", err)
					}
				}
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		defer proxy.Close()
		defer releaseOnce.Do(func() { close(release) })
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		<-entered
		agent.mu.Lock()
		job1 := agent.healthyResetInFlight[uid]
		agent.mu.Unlock()

		patched := patchAndRefetch(t, agent, pod)
		agent.ensureRunningStatus(ctx, patched)
		agent.mu.Lock()
		job2 := agent.healthyResetInFlight[uid]
		canceled := job1 == nil || job1.canceled
		agent.mu.Unlock()
		if job1 == nil || job2 != job1 || canceled {
			t.Fatalf("expected in-flight job kept without cancel, same=%v canceled=%v", job2 == job1, canceled)
		}

		releaseOnce.Do(func() { close(release) })
		agent.waitHealthyResets()
		if mediaGets.Load() != 2 || posts.Load() != 0 {
			t.Fatalf("expected single in-flight skip with 0 POSTs, mediaGets=%d posts=%d", mediaGets.Load(), posts.Load())
		}
		agent.mu.Lock()
		bl, hasBL := agent.healthyResetBaseline[uid]
		bo, hasBO := agent.healthyResetBackoff[uid]
		agent.mu.Unlock()
		if !hasBL || !hasBO || !strings.HasSuffix(bl.key.incarnation, "|"+wantKeyIdent) || !strings.HasSuffix(bo.key.incarnation, "|"+wantKeyIdent) {
			t.Fatalf("expected enriched baseline and backoff from in-flight job, bl=(%v,%q) bo=(%v,%q)",
				hasBL, bl.key.incarnation, hasBO, bo.key.incarnation)
		}
	})

	t.Run("negative_different_container_identity_invalidates_pin_and_backoff", func(t *testing.T) {
		base := healthyResetKey{podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: "2026-01-01T00:00:00Z|"}
		enriched := base
		enriched.incarnation += wantIdent
		if !isHealthyResetKeyIdentityEnrichment(base, enriched) {
			t.Fatal("expected empty-to-present suffix to qualify as enrichment")
		}
		for name, pair := range map[string][2]healthyResetKey{
			"empty_to_empty":     {base, base},
			"different_nonempty": {enriched, {podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: "2026-01-01T00:00:00Z|rc=1;cid=ctr-trainer-2"}},
			"nonempty_pipe_tail": {{podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: "2026-01-01T00:00:00Z|cid=a|"}, {podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: "2026-01-01T00:00:00Z|cid=a|b"}},
			"different_time":     {base, {podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: "2026-01-01T00:00:01Z|" + wantIdent}},
			"different_pod":      {base, {podUID: "p2", crUID: "c1", snapshotID: snap1, bucket: "b1", incarnation: enriched.incarnation}},
			"different_cr":       {base, {podUID: "p1", crUID: "c2", snapshotID: snap1, bucket: "b1", incarnation: enriched.incarnation}},
			"different_snap":     {base, {podUID: "p1", crUID: "c1", snapshotID: "other", bucket: "b1", incarnation: enriched.incarnation}},
			"different_bucket":   {base, {podUID: "p1", crUID: "c1", snapshotID: snap1, bucket: "b2", incarnation: enriched.incarnation}},
		} {
			if isHealthyResetKeyIdentityEnrichment(pair[0], pair[1]) {
				t.Fatalf("case %s: expected isHealthyResetKeyIdentityEnrichment=false", name)
			}
		}

		agent, gcsCli, pod, target, _, restoredAt := prepareUnpatched(t, "cid-replace", true)
		uid := string(pod.UID)
		upstream := gcsCli.BaseURL
		directCli := newDirectClient(upstream)

		var mediaGets, posts atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
			}
			if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
				if mediaGets.Add(1) == 2 {
					_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
						LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "cid-replace",
						ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
						PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
						Ext: &gcsstore.WorkloadStateExt{
							V: 2, ResetEpoch: 4,
							Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
						},
					}, gcsstore.WorkloadStateSaveOptions{})
					if err != nil {
						t.Errorf("inject competing attempt: %v", err)
					}
				}
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		defer proxy.Close()
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		if posts.Load() != 0 {
			t.Fatalf("cycle 1: expected 0 POSTs, got %d", posts.Load())
		}
		patched := patchAndRefetch(t, agent, pod)

		// Replace with a genuinely different container identity without advancing
		// past backoff: both the old backoff and the old (4,1) pin must be cleared.
		replaced := patched.DeepCopy()
		replaced.Annotations[workload.AnnotationRestoredContainer] = "rc=1;cid=ctr-trainer-2"
		replaced.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-trainer-2",
			RestartCount: 1,
			Ready:        true,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)},
			},
		}}
		if _, err := agent.clientset.CoreV1().Pods("default").Update(ctx, replaced.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}

		agent.ensureRunningStatus(ctx, replaced)
		agent.waitHealthyResets()
		if posts.Load() != 1 {
			t.Fatalf("expected replaced container identity to clear backoff/pin and reset (1 POST), got %d", posts.Load())
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 5 {
			t.Fatalf("expected ResetEpoch=5 after replacement reset, got ws=%+v err=%v", ws, err)
		}
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		_, hasBO := agent.healthyResetBackoff[uid]
		_, hasBL := agent.healthyResetBaseline[uid]
		agent.mu.Unlock()
		if latched != snap1 || hasBO || hasBL {
			t.Fatalf("expected latched and cleared after replacement, latched=%q bo=%v bl=%v", latched, hasBO, hasBL)
		}
	})
}

func TestHealthyResetPinCanonicalContainerIdentity(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("pin-canon-0", time.Unix(1797006000, 0))
	const (
		cid1         = "containerd://ctr-trainer-1"
		cid2         = "containerd://ctr-trainer-2"
		cid3         = "containerd://ctr-trainer-3"
		wantKeyIdent = "cid=ctr-trainer-2"
		wantFullAnn  = "rc=1;cid=ctr-trainer-2;last=ctr-trainer-1"
	)

	t.Run("helper_normalization", func(t *testing.T) {
		cases := []struct {
			name     string
			rawAnn   string
			fallback *restoredContainerIdentity
			want     string
		}{
			{name: "empty_nil", want: ""},
			{name: "whitespace_nil", rawAnn: "   ", want: ""},
			{name: "fallback_cid", fallback: &restoredContainerIdentity{ContainerID: "ctr-trainer-2", RestartCount: 1, LastTermCID: "ctr-trainer-1"}, want: "cid=ctr-trainer-2"},
			{name: "fallback_cid_with_scheme", fallback: &restoredContainerIdentity{ContainerID: cid2, RestartCount: 1}, want: "cid=ctr-trainer-2"},
			{name: "fallback_rc_only", fallback: &restoredContainerIdentity{RestartCount: 0, LastTermCID: "ctr-trainer-1"}, want: "rc=0"},
			{name: "fallback_last_only", fallback: &restoredContainerIdentity{RestartCount: -1, LastTermCID: "ctr-trainer-1"}, want: ""},
			{name: "ann_full", rawAnn: wantFullAnn, want: "cid=ctr-trainer-2"},
			{name: "ann_cid_only", rawAnn: "cid=ctr-trainer-2", want: "cid=ctr-trainer-2"},
			{name: "ann_cid_and_last", rawAnn: "cid=ctr-trainer-2;last=ctr-trainer-1", want: "cid=ctr-trainer-2"},
			{name: "ann_cid_with_scheme", rawAnn: "rc=1;cid=" + cid2, want: "cid=ctr-trainer-2"},
			{name: "ann_rc_zero", rawAnn: "rc=0", want: "rc=0"},
			{name: "ann_rc_and_last", rawAnn: "rc=2;last=ctr-trainer-1", want: "rc=2"},
			{name: "ann_last_only", rawAnn: "last=ctr-trainer-1", want: "last=ctr-trainer-1"},
			{name: "ann_raw_a", rawAnn: "  ctr-a  ", want: "ctr-a"},
			{name: "ann_raw_b", rawAnn: "ctr-b", want: "ctr-b"},
			{name: "ann_overrides_fallback", rawAnn: "rc=2;cid=ctr-trainer-3", fallback: &restoredContainerIdentity{ContainerID: "ctr-trainer-2", RestartCount: 1}, want: "cid=ctr-trainer-3"},
		}
		for _, tc := range cases {
			if got := canonicalHealthyResetContainerIdentity(tc.rawAnn, tc.fallback); got != tc.want {
				t.Errorf("%s: canonicalHealthyResetContainerIdentity(%q, %+v) = %q, want %q", tc.name, tc.rawAnn, tc.fallback, got, tc.want)
			}
		}
	})

	newDirectClient := func(upstream string) *gcsstore.Client {
		cli := gcsstore.NewClient("mk-bkt", "hibernaut")
		cli.BaseURL = upstream
		cli.NamespaceIsolation = true
		cli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
		return cli
	}

	newCompetingProxy := func(t *testing.T, name string, target workload.Target, upstream string, directCli *gcsstore.Client) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
		t.Helper()
		var mediaGets, posts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
			}
			if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
				if mediaGets.Add(1) == 2 {
					_, err := directCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
						LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
						ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
						PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
						Ext: &gcsstore.WorkloadStateExt{
							V: 2, ResetEpoch: 4,
							Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
						},
					}, gcsstore.WorkloadStateSaveOptions{})
					if err != nil {
						t.Errorf("inject competing attempt: %v", err)
					}
				}
			}
			if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
			}
		}))
		t.Cleanup(srv.Close)
		return srv, &mediaGets, &posts
	}

	prepareLive := func(t *testing.T, name string) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target, func(time.Duration), time.Time) {
		t.Helper()
		agent, gcsCli, pod, target, advance := setupHealthyResetPinFixture(t, name, snap1, false)
		uid := string(pod.UID)
		restoredAt := agent.flexNow().Add(-75 * time.Second)
		delete(pod.Annotations, annRestoreDone)
		delete(pod.Annotations, workload.AnnotationRestoredAt)
		delete(pod.Annotations, workload.AnnotationRestoredContainer)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  cid2,
			RestartCount: 1,
			Ready:        true,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)},
			},
		}}
		if _, err := agent.clientset.CoreV1().Pods("default").Update(ctx, pod.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.mu.Lock()
		agent.resumedAt = map[string]time.Time{uid: restoredAt}
		agent.mu.Unlock()
		if !agent.ensureRestoredContainerIdentityFromLivePod(ctx, pod, "trainer") {
			t.Fatal("expected ensureRestoredContainerIdentityFromLivePod to record live container identity")
		}
		if id := agent.getRestoredContainerIdentity(uid); id == nil || id.ContainerID != "ctr-trainer-2" || id.RestartCount != 1 {
			t.Fatalf("unexpected recorded identity: %+v", id)
		}
		if _, hasMemo := agent.lookupRestoreAttemptEpoch(uid, "sm-uid-"+name, snap1, "mk-bkt", 0); hasMemo {
			t.Fatal("expected no restoreAttemptEpochs memo")
		}
		return agent, gcsCli, pod, target, advance, restoredAt
	}

	withPriorTermination := func(t *testing.T, agent *HibernautAgent, pod *corev1.Pod, restoredAt time.Time, patch bool) *corev1.Pod {
		t.Helper()
		updated := pod.DeepCopy()
		updated.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				ContainerID: cid1,
				ExitCode:    137,
				Reason:      "Error",
				FinishedAt:  metav1.NewTime(restoredAt.Add(-time.Second)),
			},
		}
		if _, err := agent.clientset.CoreV1().Pods(updated.Namespace).Update(ctx, updated.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if exited, code, reason := agent.hasRestoredContainerExited(updated, true); exited {
			t.Fatalf("expected unchanged running container not marked exited, code=%d reason=%q", code, reason)
		}
		if !patch {
			if updated.Annotations[annRestoreDone] != "" || updated.Annotations[workload.AnnotationRestoredContainer] != "" || updated.Annotations[workload.AnnotationRestoredAt] != "" {
				t.Fatalf("expected restore annotations absent, got %v", updated.Annotations)
			}
			return updated
		}
		if !agent.markPodRestoreDone(ctx, updated, snap1) {
			t.Fatal("markPodRestoreDone returned false")
		}
		patched, err := agent.clientset.CoreV1().Pods(updated.Namespace).Get(ctx, updated.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("refetch pod: %v", err)
		}
		if patched.Annotations[annRestoreDone] != "true" || patched.Annotations[workload.AnnotationRestoredContainer] != wantFullAnn {
			t.Fatalf("unexpected patched annotations: done=%q ident=%q",
				patched.Annotations[annRestoreDone], patched.Annotations[workload.AnnotationRestoredContainer])
		}
		return patched
	}

	assertEpochAndAttempts := func(t *testing.T, cli *gcsstore.Client, logicalKey string, wantEpoch uint64, wantAttempts int64) {
		t.Helper()
		ws, err := cli.LoadWorkloadState(ctx, logicalKey)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load state: ws=%+v err=%v", ws, err)
		}
		if ws.Ext.ResetEpoch != wantEpoch {
			t.Fatalf("ResetEpoch = %d, want %d", ws.Ext.ResetEpoch, wantEpoch)
		}
		slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
		if wantAttempts > 0 && (!ok || slot.Attempts != wantAttempts) {
			t.Fatalf("slot = (ok=%v, %+v), want attempts=%d", ok, slot, wantAttempts)
		}
		if wantAttempts == 0 && ok && slot.Attempts != 0 {
			t.Fatalf("slot = %+v, want attempts=0", slot)
		}
	}

	for _, patch := range []bool{false, true} {
		mode := "unpatched"
		if patch {
			mode = "patched"
		}

		t.Run("competing_attempt_last_term_"+mode, func(t *testing.T) {
			name := "canon-att-" + mode
			agent, gcsCli, pod, target, advance, restoredAt := prepareLive(t, name)
			uid := string(pod.UID)
			upstream := gcsCli.BaseURL
			directCli := newDirectClient(upstream)
			proxy, mediaGets, posts := newCompetingProxy(t, name, target, upstream, directCli)
			gcsCli.BaseURL = proxy.URL

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 2 || posts.Load() != 0 {
				t.Fatalf("cycle 1: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
			}

			nextPod := withPriorTermination(t, agent, pod, restoredAt, patch)
			// Before backoff expiry, populating prior termination history must keep pin and backoff.
			agent.ensureRunningStatus(ctx, nextPod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 2 || posts.Load() != 0 {
				t.Fatalf("before backoff expiry: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
			}
			assertEpochAndAttempts(t, directCli, target.LogicalKey, 4, 2)
			agent.mu.Lock()
			blMid, hasBLMid := agent.healthyResetBaseline[uid]
			boMid, hasBOMid := agent.healthyResetBackoff[uid]
			agent.mu.Unlock()
			if !hasBLMid || !hasBOMid || !strings.HasSuffix(blMid.key.incarnation, "|"+wantKeyIdent) || !strings.HasSuffix(boMid.key.incarnation, "|"+wantKeyIdent) {
				t.Fatalf("expected canonical baseline/backoff keys, bl=(%v,%q) bo=(%v,%q)",
					hasBLMid, blMid.key.incarnation, hasBOMid, boMid.key.incarnation)
			}

			advance(healthyResetBackoffBase + time.Second)
			agent.ensureRunningStatus(ctx, nextPod)
			agent.waitHealthyResets()
			if mediaGets.Load() != 4 || posts.Load() != 0 {
				t.Fatalf("cycle 2: expected mediaGets=4 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
			}
			assertEpochAndAttempts(t, directCli, target.LogicalKey, 4, 2)
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			bl2, hasBL2 := agent.healthyResetBaseline[uid]
			bo2, hasBO2 := agent.healthyResetBackoff[uid]
			agent.mu.Unlock()
			if latched != "" || !hasBL2 || bl2.epoch != 4 || bl2.slot.Attempts != 1 || !hasBO2 || bo2.delay != 2*healthyResetBackoffBase {
				t.Fatalf("expected unlatched with pinned (4,1) and doubled backoff, latched=%q bl=(%v,%+v) bo=(%v,%+v)",
					latched, hasBL2, bl2, hasBO2, bo2)
			}
		})

		t.Run("committed_503_last_term_"+mode, func(t *testing.T) {
			name := "canon-503-" + mode
			agent, gcsCli, pod, target, advance, restoredAt := prepareLive(t, name)
			uid := string(pod.UID)
			upstream := gcsCli.BaseURL
			directCli := newDirectClient(upstream)

			var mediaGets, posts atomic.Int32
			var dropped atomic.Bool
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" && strings.Contains(r.URL.Path, "state.json") {
					mediaGets.Add(1)
				}
				if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
					posts.Add(1)
					if dropped.CompareAndSwap(false, true) {
						code, _, _, err := forwardTestHTTP(nil, r, upstream)
						if err != nil || code != http.StatusOK {
							t.Errorf("expected upstream commit 200, got code=%d err=%v", code, err)
						}
						http.Error(w, "lost response", http.StatusServiceUnavailable)
						return
					}
				}
				if _, _, _, err := forwardTestHTTP(w, r, upstream); err != nil {
					http.Error(w, err.Error(), http.StatusBadGateway)
				}
			}))
			defer proxy.Close()
			gcsCli.BaseURL = proxy.URL
			gcsCli.RetryMaxAttempts = 1

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("cycle 1: expected 1 POST, got %d", posts.Load())
			}
			getsAfter1 := mediaGets.Load()

			nextPod := withPriorTermination(t, agent, pod, restoredAt, patch)
			// Before backoff expiry, populating prior termination history must not bypass backoff or repost.
			agent.ensureRunningStatus(ctx, nextPod)
			agent.waitHealthyResets()
			if mediaGets.Load() != getsAfter1 || posts.Load() != 1 {
				t.Fatalf("before backoff expiry: expected mediaGets=%d posts=1, got %d / %d", getsAfter1, mediaGets.Load(), posts.Load())
			}
			assertEpochAndAttempts(t, directCli, target.LogicalKey, 5, 0)

			advance(healthyResetBackoffBase + time.Second)
			agent.ensureRunningStatus(ctx, nextPod)
			agent.waitHealthyResets()
			if posts.Load() != 1 {
				t.Fatalf("cycle 2: expected 1 total POST, got %d", posts.Load())
			}
			assertEpochAndAttempts(t, directCli, target.LogicalKey, 5, 0)
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[uid]
			_, hasBO := agent.healthyResetBackoff[uid]
			_, hasBL := agent.healthyResetBaseline[uid]
			agent.mu.Unlock()
			if latched != snap1 || hasBO || hasBL {
				t.Fatalf("expected latched once and cleared, latched=%q bo=%v bl=%v", latched, hasBO, hasBL)
			}
		})
	}

	t.Run("lagging_container_statuses_keeps_pin", func(t *testing.T) {
		const name = "canon-lag"
		agent, gcsCli, pod, target, advance := setupHealthyResetPinFixture(t, name, snap1, false)
		uid := string(pod.UID)
		restoredAt := agent.flexNow().Add(-75 * time.Second)
		delete(pod.Annotations, annRestoreDone)
		delete(pod.Annotations, workload.AnnotationRestoredAt)
		delete(pod.Annotations, workload.AnnotationRestoredContainer)
		pod.Status.ContainerStatuses = nil
		if _, err := agent.clientset.CoreV1().Pods("default").Update(ctx, pod.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if got := workload.FormatRestoredContainerIdentity(pod, cid2); got != "cid=ctr-trainer-2" {
			t.Fatalf("expected lagging formatted identity cid=ctr-trainer-2, got %q", got)
		}
		agent.mu.Lock()
		agent.resumedAt = map[string]time.Time{uid: restoredAt}
		agent.mu.Unlock()
		agent.recordRestoredContainerIdentity(pod, cid2)

		upstream := gcsCli.BaseURL
		directCli := newDirectClient(upstream)
		proxy, mediaGets, posts := newCompetingProxy(t, name, target, upstream, directCli)
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		if mediaGets.Load() != 2 || posts.Load() != 0 {
			t.Fatalf("cycle 1: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
		}

		if !agent.markPodRestoreDone(ctx, pod, snap1) {
			t.Fatal("markPodRestoreDone while lagging returned false")
		}
		lagPatched, err := agent.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("refetch lagging pod: %v", err)
		}
		if got := lagPatched.Annotations[workload.AnnotationRestoredContainer]; got != "cid=ctr-trainer-2" {
			t.Fatalf("expected lagging annotation cid=ctr-trainer-2, got %q", got)
		}
		agent.ensureRunningStatus(ctx, lagPatched)
		agent.waitHealthyResets()
		if mediaGets.Load() != 2 || posts.Load() != 0 {
			t.Fatalf("after lagging patch: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
		}

		// Also verify cid+last without rc keeps the same canonical pin.
		lagWithLast := lagPatched.DeepCopy()
		lagWithLast.Annotations[workload.AnnotationRestoredContainer] = "cid=ctr-trainer-2;last=ctr-trainer-1"
		agent.ensureRunningStatus(ctx, lagWithLast)
		agent.waitHealthyResets()
		if mediaGets.Load() != 2 || posts.Load() != 0 {
			t.Fatalf("after cid+last: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
		}

		// Kubelet catches up with full ContainerStatuses and annotation becomes rc=1;cid=ctr-trainer-2;last=ctr-trainer-1.
		synced := lagPatched.DeepCopy()
		synced.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  cid2,
			RestartCount: 1,
			Ready:        true,
			State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)},
			},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: cid1,
					ExitCode:    137,
					Reason:      "Error",
					FinishedAt:  metav1.NewTime(restoredAt.Add(-time.Second)),
				},
			},
		}}
		if _, err := agent.clientset.CoreV1().Pods(synced.Namespace).Update(ctx, synced.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if !agent.markPodRestoreDone(ctx, synced, snap1) {
			t.Fatal("markPodRestoreDone after sync returned false")
		}
		syncedPatched, err := agent.clientset.CoreV1().Pods(synced.Namespace).Get(ctx, synced.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("refetch synced pod: %v", err)
		}
		if got := syncedPatched.Annotations[workload.AnnotationRestoredContainer]; got != wantFullAnn {
			t.Fatalf("expected synced annotation %q, got %q", wantFullAnn, got)
		}

		agent.ensureRunningStatus(ctx, syncedPatched)
		agent.waitHealthyResets()
		if mediaGets.Load() != 2 || posts.Load() != 0 {
			t.Fatalf("after sync before backoff expiry: expected mediaGets=2 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
		}

		advance(healthyResetBackoffBase + time.Second)
		agent.ensureRunningStatus(ctx, syncedPatched)
		agent.waitHealthyResets()
		if mediaGets.Load() != 4 || posts.Load() != 0 {
			t.Fatalf("cycle 2: expected mediaGets=4 posts=0, got %d / %d", mediaGets.Load(), posts.Load())
		}
		assertEpochAndAttempts(t, directCli, target.LogicalKey, 4, 2)
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		bl, hasBL := agent.healthyResetBaseline[uid]
		bo, hasBO := agent.healthyResetBackoff[uid]
		agent.mu.Unlock()
		if latched != "" || !hasBL || bl.epoch != 4 || bl.slot.Attempts != 1 ||
			!strings.HasSuffix(bl.key.incarnation, "|"+wantKeyIdent) ||
			!hasBO || bo.delay != 2*healthyResetBackoffBase {
			t.Fatalf("expected unlatched canonical pin (4,1) and doubled backoff, latched=%q bl=(%v,%+v) bo=(%v,%+v)",
				latched, hasBL, bl, hasBO, bo)
		}
	})

	t.Run("negative_different_container_id_invalidates_pin_and_backoff", func(t *testing.T) {
		const name = "canon-neg"
		agent, gcsCli, pod, target, _, restoredAt := prepareLive(t, name)
		uid := string(pod.UID)
		upstream := gcsCli.BaseURL
		directCli := newDirectClient(upstream)
		proxy, _, posts := newCompetingProxy(t, name, target, upstream, directCli)
		gcsCli.BaseURL = proxy.URL

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		if posts.Load() != 0 {
			t.Fatalf("cycle 1: expected 0 POSTs, got %d", posts.Load())
		}
		patched := withPriorTermination(t, agent, pod, restoredAt, true)

		// Change only the ContainerID to ctr-trainer-3 without advancing past backoff.
		replaced := patched.DeepCopy()
		replaced.Annotations[workload.AnnotationRestoredContainer] = "rc=1;cid=ctr-trainer-3;last=ctr-trainer-1"
		replaced.Status.ContainerStatuses[0].ContainerID = cid3
		if _, err := agent.clientset.CoreV1().Pods(replaced.Namespace).Update(ctx, replaced.DeepCopy(), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}

		agent.ensureRunningStatus(ctx, replaced)
		agent.waitHealthyResets()
		if posts.Load() != 1 {
			t.Fatalf("expected ctr-trainer-3 to clear backoff/pin and reset (1 POST), got %d", posts.Load())
		}
		assertEpochAndAttempts(t, directCli, target.LogicalKey, 5, 0)
		agent.mu.Lock()
		latched := agent.healthyResetPersisted[uid]
		_, hasBO := agent.healthyResetBackoff[uid]
		_, hasBL := agent.healthyResetBaseline[uid]
		agent.mu.Unlock()
		if latched != snap1 || hasBO || hasBL {
			t.Fatalf("expected latched and cleared after ctr-trainer-3 replacement, latched=%q bo=%v bl=%v", latched, hasBO, hasBL)
		}
	})
}
