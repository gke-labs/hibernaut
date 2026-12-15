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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

func readScaleTestRSSBytes() uint64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.Sys
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, pErr := strconv.ParseUint(fields[1], 10, 64); pErr == nil {
					return kb * 1024
				}
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.Sys
}

// TestOrphanSweepMultiBucketScale13Buckets validates multi-bucket decoupled orphan
// sweep scalability and fail-closed safety across 13 buckets (8 owned in O + 5 peer in A\O):
//   - Reconcile loop p99 < 1s while orphan sweeper runs concurrently
//   - 0 deletes on a cycle where any peer bucket fails ReferencedWorkloadSnapshots
//   - Full pass over all 8 owned buckets completes in <= 10 cycles despite one slow bucket
//   - O(namespaces) API confirmation Lists (<= 1 Hibernaut List + <= 1 Pod List per candidate namespace per cycle)
//   - 0 deletes against any peer bucket in A \ O
//   - RSS < 1.5 GiB
//
// In non-race runs (or when HIBERNAUT_SCALE_BENCH_100K=1), exercises the full 100,000-object
// dataset; under -race without the override, runs 13,000 objects across the same 13 buckets
// to keep go test -race fast while covering every concurrency invariant.
func TestOrphanSweepMultiBucketScale13Buckets(t *testing.T) {
	runFull100K := !scaleGateRaceDetectorEnabled || strings.TrimSpace(os.Getenv("HIBERNAUT_SCALE_BENCH_100K")) == "1"
	totalObjects := 13000
	if runFull100K {
		totalObjects = 100000
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	metrics.Default().EnableControllerMetrics()

	ownedBuckets := []string{
		"scale-primary-bkt",
		"scale-zone-a-bkt",
		"scale-zone-b-bkt",
		"scale-zone-c-bkt",
		"scale-zone-d-bkt",
		"scale-zone-e-bkt",
		"scale-zone-f-slow-bkt",
		"scale-retired-bkt",
	}
	peerBuckets := []string{
		"scale-peer-1-bkt",
		"scale-peer-2-bkt",
		"scale-peer-3-bkt",
		"scale-peer-4-bkt",
		"scale-peer-5-fail-bkt",
	}
	allBuckets := append(append([]string(nil), ownedBuckets...), peerBuckets...)
	if len(allBuckets) != 13 {
		t.Fatalf("expected 13 total buckets, got %d", len(allBuckets))
	}

	t.Setenv("GCS_ALLOWED_BUCKETS", strings.Join(peerBuckets, ","))
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "scale-tok")

	namespaces := []string{"ns-0", "ns-1", "ns-2", "ns-3", "ns-4"}
	baseNow := time.Unix(1798000000, 0).UTC()
	freshTS := baseNow.Add(-60 * time.Second).Unix()
	expiredTS := baseNow.Add(-2 * time.Hour).Unix()

	type scaleBucketStore struct {
		mu       sync.RWMutex
		byNS     map[string][]string // sorted snapshot IDs per namespace
		deleted  map[string]bool     // snapID -> deleted
		states   []gcsstore.WorkloadState
		stateRaw map[string][]byte
	}
	stores := make(map[string]*scaleBucketStore, len(allBuckets))
	for _, bkt := range allBuckets {
		stores[bkt] = &scaleBucketStore{
			byNS:     make(map[string][]string, len(namespaces)),
			deleted:  make(map[string]bool),
			stateRaw: make(map[string][]byte),
		}
	}

	// Distribute totalObjects across the 13 buckets (80% across O, 20% across A\O).
	// Most objects are within grace or referenced; ~40 expired orphans per owned bucket
	// ensure every owned bucket exercises live confirmation + async deletion while still
	// scanning every single object page across all 100,000 objects.
	ownedTotal := (totalObjects * 80) / 100
	peerTotal := totalObjects - ownedTotal
	perOwned := ownedTotal / len(ownedBuckets)
	perPeer := peerTotal / len(peerBuckets)
	const orphansPerOwnedBucket = 40

	expectedOrphansTotal := 0
	for bIdx, bkt := range ownedBuckets {
		st := stores[bkt]
		count := perOwned
		if bIdx == len(ownedBuckets)-1 {
			count = ownedTotal - perOwned*(len(ownedBuckets)-1)
		}
		for i := 0; i < count; i++ {
			ns := namespaces[i%len(namespaces)]
			ts := freshTS
			if i < orphansPerOwnedBucket {
				ts = expiredTS
				expectedOrphansTotal++
			}
			id := fmt.Sprintf("%04x-snap-o%02d-%06d-%d", (bIdx*4096+i)&0xffff, bIdx, i, ts)
			st.byNS[ns] = append(st.byNS[ns], id)
		}
		for _, ns := range namespaces {
			sort.Strings(st.byNS[ns])
		}
	}
	for pIdx, bkt := range peerBuckets {
		st := stores[bkt]
		count := perPeer
		if pIdx == len(peerBuckets)-1 {
			count = peerTotal - perPeer*(len(peerBuckets)-1)
		}
		for i := 0; i < count; i++ {
			ns := namespaces[i%len(namespaces)]
			id := fmt.Sprintf("%04x-snap-p%02d-%06d-%d", (pIdx*2048+i)&0xffff, pIdx, i, expiredTS)
			st.byNS[ns] = append(st.byNS[ns], id)
		}
		for _, ns := range namespaces {
			sort.Strings(st.byNS[ns])
		}
	}

	// Seed 220 active WorkloadState files across primary + peer buckets to exercise
	// bounded-parallel Phase 1 state.json downloads and active-reference protection at scale.
	stateTargets := []string{
		"scale-primary-bkt",
		"scale-peer-1-bkt",
		"scale-peer-2-bkt",
		"scale-peer-3-bkt",
		"scale-peer-4-bkt",
	}
	const seededWorkloadStates = 220
	protectedStateSnapIDs := make(map[string]string, seededWorkloadStates)
	for idx := 0; idx < seededWorkloadStates; idx++ {
		bkt := stateTargets[idx%len(stateTargets)]
		ns := namespaces[idx%len(namespaces)]
		snapID := fmt.Sprintf("ffff-snap-active-%03d-%d", idx, expiredTS)
		ws := gcsstore.WorkloadState{
			LogicalKey:     fmt.Sprintf("%s/active-wl-%03d", ns, idx),
			Namespace:      ns,
			LastSnapshotID: snapID,
			SnapshotBucket: bkt,
			Phase:          "Running",
			UpdatedAt:      baseNow,
		}
		raw, _ := json.Marshal(ws)
		objName := "hibernaut/workloads/" + gcsstore.SanitizeLogicalKey(ws.LogicalKey) + "/state.json"
		stores[bkt].states = append(stores[bkt].states, ws)
		stores[bkt].stateRaw[objName] = raw
		// Also seed the referenced snapshot in scale-primary-bkt for the first 25 states so
		// Phase 2 explicitly verifies parallel Phase 1 state.json downloads protect them from GC.
		if idx < 25 {
			stores["scale-primary-bkt"].byNS[ns] = append(stores["scale-primary-bkt"].byNS[ns], snapID)
			protectedStateSnapIDs[snapID] = ns
		}
	}
	for _, ns := range namespaces {
		sort.Strings(stores["scale-primary-bkt"].byNS[ns])
	}

	var failPeer5 atomic.Bool
	var slowBucketDelayMs atomic.Int64
	var peerDeleteCount atomic.Int64
	var ownedDeleteCount atomic.Int64
	var totalDeletesInCycle atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/storage/v1/b/"), "/")
		if len(parts) < 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		bkt := parts[0]
		st, ok := stores[bkt]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		isPeer := slices.Contains(peerBuckets, bkt)

		if r.Method == http.MethodDelete {
			if isPeer {
				peerDeleteCount.Add(1)
			} else {
				ownedDeleteCount.Add(1)
			}
			totalDeletesInCycle.Add(1)
			objPath := strings.Join(parts[2:], "/")
			segs := strings.Split(objPath, "/")
			if len(segs) >= 4 && segs[1] == "ns" {
				st.mu.Lock()
				st.deleted[segs[3]] = true
				st.mu.Unlock()
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// Object download (state.json)
		if r.Method == http.MethodGet && parts[1] == "o" && len(parts) >= 3 {
			objName := strings.Join(parts[2:], "/")
			if raw, exists := st.stateRaw[objName]; exists {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(raw)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if r.Method == http.MethodGet && parts[1] == "o" && len(parts) == 2 {
			q := r.URL.Query()
			prefix := q.Get("prefix")
			delimiter := q.Get("delimiter")
			maxResults, _ := strconv.Atoi(q.Get("maxResults"))
			if maxResults <= 0 {
				maxResults = 1000
			}
			offset := 0
			if tok := q.Get("pageToken"); tok != "" {
				offset, _ = strconv.Atoi(tok)
			}

			if strings.HasPrefix(prefix, "hibernaut/workloads/") {
				if bkt == "scale-peer-5-fail-bkt" && failPeer5.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				var items []map[string]string
				for objName := range st.stateRaw {
					items = append(items, map[string]string{
						"name":    objName,
						"updated": baseNow.Format(time.RFC3339Nano),
					})
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
				return
			}

			// Simulate one slow owned bucket (`scale-zone-f-slow-bkt`) that injects per-page latency
			// so its per-bucket timeout triggers mid-pass and cursor resumption completes across cycles.
			if bkt == "scale-zone-f-slow-bkt" {
				if delayMs := slowBucketDelayMs.Load(); delayMs > 0 {
					timer := time.NewTimer(time.Duration(delayMs) * time.Millisecond)
					select {
					case <-r.Context().Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
			}

			if delimiter == "/" {
				var page []string
				nextTok := ""
				switch prefix {
				case "hibernaut/":
					page = []string{"hibernaut/ns/", "hibernaut/workloads/"}
				case "hibernaut/ns/":
					allNS := make([]string, len(namespaces))
					for i, ns := range namespaces {
						allNS[i] = "hibernaut/ns/" + ns + "/"
					}
					end := min(offset+maxResults, len(allNS))
					if offset < len(allNS) {
						page = allNS[offset:end]
					}
					if end < len(allNS) {
						nextTok = strconv.Itoa(end)
					}
				default:
					if strings.HasPrefix(prefix, "hibernaut/ns/") {
						ns := strings.TrimSuffix(strings.TrimPrefix(prefix, "hibernaut/ns/"), "/")
						st.mu.RLock()
						all := st.byNS[ns]
						end := min(offset+maxResults, len(all))
						if offset < len(all) {
							page = make([]string, 0, end-offset)
							for _, id := range all[offset:end] {
								if !st.deleted[id] {
									page = append(page, prefix+id+"/")
								}
							}
						}
						if end < len(all) {
							nextTok = strconv.Itoa(end)
						}
						st.mu.RUnlock()
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"prefixes":      page,
					"nextPageToken": nextTok,
				})
				return
			}

			// Snapshot object listing during DeleteSnapshotInNamespace
			if strings.HasPrefix(prefix, "hibernaut/ns/") {
				rest := strings.TrimPrefix(prefix, "hibernaut/ns/")
				segs := strings.Split(strings.TrimSuffix(rest, "/"), "/")
				var items []map[string]string
				if len(segs) >= 2 {
					st.mu.RLock()
					if !st.deleted[segs[1]] {
						items = append(items, map[string]string{
							"name": prefix + "trainer/gcs-index.json",
							"size": "512",
						})
					}
					st.mu.RUnlock()
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("scale-primary-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RequireSignedManifests = false
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	// Seed 20 active Hibernaut CRs across the 5 namespaces so reconcile loop does real work concurrently.
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	var dynObjs []k8sruntime.Object
	var k8sObjs []k8sruntime.Object
	for i := 0; i < 20; i++ {
		ns := namespaces[i%len(namespaces)]
		name := fmt.Sprintf("train-job-%02d", i)
		snap := fmt.Sprintf("eeee-snap-live-%02d-%d", i, expiredTS)
		dynObjs = append(dynObjs, &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       name,
					"namespace":  ns,
					"uid":        fmt.Sprintf("uid-sm-%02d", i),
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": name,
				},
				"status": map[string]interface{}{
					"phase":          "Running",
					"lastSnapshotID": snap,
					"snapshotBucket": ownedBuckets[i%len(ownedBuckets)],
				},
			},
		})
		k8sObjs = append(k8sObjs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-0",
				Namespace: ns,
				Labels: map[string]string{
					labelEnabled:                   "true",
					"batch.kubernetes.io/job-name": name,
				},
				Annotations: map[string]string{annRestoreFrom: snap},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}

	k8sClient := k8sfake.NewSimpleClientset(k8sObjs...)
	dynClient := dynamicfakeClientForTest(scheme, listKinds, dynObjs...)

	// Track per-cycle live API Lists during orphan sweep confirmation.
	var trackLists atomic.Bool
	var cycleListMu sync.Mutex
	cyclePodLists := map[string]int{}
	cycleHibLists := map[string]int{}
	k8sClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		if trackLists.Load() {
			la, ok := action.(k8stesting.ListAction)
			if ok && la.GetNamespace() != "" && la.GetListRestrictions().Labels.String() == labelEnabled+"=true" {
				ns := la.GetNamespace()
				cycleListMu.Lock()
				cyclePodLists[ns]++
				cycleListMu.Unlock()
			}
		}
		return false, nil, nil
	})
	dynClient.PrependReactor("list", "hibernauts", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		if trackLists.Load() && action.GetNamespace() != "" {
			ns := action.GetNamespace()
			cycleListMu.Lock()
			cycleHibLists[ns]++
			cycleListMu.Unlock()
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset: k8sClient,
		dynClient: dynClient,
		gcsClient: gcsClient,
		bucketsByZone: map[string]string{
			"us-central1-a":    "scale-zone-a-bkt",
			"us-central1-b":    "scale-zone-b-bkt",
			"us-central1-c":    "scale-zone-c-bkt",
			"us-central1-f":    "scale-zone-d-bkt",
			"us-central1-ai1a": "scale-zone-e-bkt",
			"us-central1-ai1b": "scale-zone-f-slow-bkt",
		},
		retiredBuckets:             []string{"scale-retired-bkt"},
		podNamespace:               "hibernaut-system",
		podName:                    "hibernaut-controller-0",
		orphanSweepGraceSec:        600,
		orphanSweepTimeout:         20 * time.Second,
		orphanRefScanBucketTimeout: 5 * time.Second,
		orphanListBucketTimeout:    150 * time.Millisecond, // tight per-bucket budget so slow bucket resumes across cycles!
		orphanSweepPageSize:        1000,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return baseNow },
		log:                        logr.Discard(),
	}
	ctrl.leaderTerm.Store(1)
	ctrl.startLeaderInformers(ctx)
	waitForInformersReadyForTest(t, ctrl)
	ctrl.startAsyncDeleteWorkersWithQueue(ctx, 8, 1024)

	activeMigs := make(map[string]bool, 20)
	for i := 0; i < 20; i++ {
		activeMigs[fmt.Sprintf("%s/train-job-%02d", namespaces[i%len(namespaces)], i)] = true
	}

	// Start concurrent reconcile loop publishing fresh refSnapshots continuously and measuring latency.
	var recLatMu sync.Mutex
	var reconcileLatencies []time.Duration
	reconcileStop := make(chan struct{})
	var reconcileWG sync.WaitGroup
	reconcileWG.Add(1)
	go func() {
		defer reconcileWG.Done()
		for {
			select {
			case <-reconcileStop:
				return
			default:
			}
			t0 := time.Now()
			ctrl.reconcileHibernautsAndGC(ctx, activeMigs)
			dur := time.Since(t0)
			recLatMu.Lock()
			reconcileLatencies = append(reconcileLatencies, dur)
			recLatMu.Unlock()
			time.Sleep(15 * time.Millisecond)
		}
	}()

	// Wait for first refSnapshot publication.
	waitStart := time.Now()
	for ctrl.orphanRefSnap.Load() == nil && time.Since(waitStart) < 3*time.Second {
		time.Sleep(5 * time.Millisecond)
	}
	if ctrl.orphanRefSnap.Load() == nil {
		t.Fatal("timed out waiting for reconcile loop to publish orphanRefSnap")
	}

	// Cycle 1: peer-5 fails ReferencedWorkloadSnapshots -> MUST delete 0 objects across ALL buckets!
	failPeer5.Store(true)
	totalDeletesInCycle.Store(0)
	baseErrs := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
	if !ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected Cycle 1 orphan sweep to execute")
	}
	ctrl.WaitAsyncDeletes()
	if got := totalDeletesInCycle.Load(); got != 0 {
		t.Fatalf("Cycle 1 (failing peer bucket) deleted %d objects, want 0 (fail-closed)", got)
	}
	afterErrs := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
	if afterErrs <= baseErrs {
		t.Fatalf("expected hibernaut_orphan_sweep_errors_total to increment on failing peer bucket (%d -> %d)", baseErrs, afterErrs)
	}

	// Cycles 2..10: peer-5 recovers, slow bucket (`scale-zone-f-slow-bkt`) injects 25ms/page latency
	// so it spans multiple cycles via resumable cursor, while all 8 owned buckets complete a full pass in <= 10 cycles!
	failPeer5.Store(false)
	slowBucketDelayMs.Store(25)

	baselineFullPasses := make(map[string]int64, len(ownedBuckets))
	promBefore := metrics.Default().RenderText()
	for _, bkt := range ownedBuckets {
		baselineFullPasses[bkt] = parseLabeledPrometheusMetricValue(promBefore, fmt.Sprintf(`hibernaut_orphan_sweep_full_passes_total{bucket="%s"}`, bkt))
	}

	cyclesUsed := 0
	allOwnedCompleted := false
	maxPodListsPerNSInAnyCycle := 0
	maxHibListsPerNSInAnyCycle := 0
	for cycle := 1; cycle <= 10; cycle++ {
		cyclesUsed = cycle
		cycleListMu.Lock()
		clear(cyclePodLists)
		clear(cycleHibLists)
		cycleListMu.Unlock()
		trackLists.Store(true)

		if !ctrl.runOrphanSweeperOnce(ctx, 1) {
			t.Fatalf("healthy sweep cycle %d skipped unexpectedly", cycle)
		}
		trackLists.Store(false)
		ctrl.WaitAsyncDeletes()

		cycleListMu.Lock()
		for ns, n := range cyclePodLists {
			if n > maxPodListsPerNSInAnyCycle {
				maxPodListsPerNSInAnyCycle = n
			}
			// Per-candidate-namespace confirmation lists (non-empty ns) MUST stay <= 1 per cycle.
			if ns != "" && n > 1 {
				cycleListMu.Unlock()
				t.Fatalf("cycle %d: expected <= 1 live Pod List for candidate namespace %q, got %d", cycle, ns, n)
			}
		}
		for ns, n := range cycleHibLists {
			if n > maxHibListsPerNSInAnyCycle {
				maxHibListsPerNSInAnyCycle = n
			}
			if ns != "" && n > 1 {
				cycleListMu.Unlock()
				t.Fatalf("cycle %d: expected <= 1 live Hibernaut List for candidate namespace %q, got %d", cycle, ns, n)
			}
		}
		cycleListMu.Unlock()

		promNow := metrics.Default().RenderText()
		allDone := true
		for _, bkt := range ownedBuckets {
			cur := parseLabeledPrometheusMetricValue(promNow, fmt.Sprintf(`hibernaut_orphan_sweep_full_passes_total{bucket="%s"}`, bkt))
			if cur <= baselineFullPasses[bkt] {
				allDone = false
				break
			}
		}
		if allDone {
			allOwnedCompleted = true
			break
		}
	}

	close(reconcileStop)
	reconcileWG.Wait()

	if !allOwnedCompleted {
		t.Fatalf("failed to complete full pass across all %d owned buckets within 10 cycles (used=%d)", len(ownedBuckets), cyclesUsed)
	}
	if peerDeleteCount.Load() != 0 {
		t.Fatalf("expected 0 deletes against all 5 peer buckets in A\\O, got %d", peerDeleteCount.Load())
	}
	if ownedDeleteCount.Load() != int64(expectedOrphansTotal) {
		t.Fatalf("expected %d expired orphans deleted across 8 owned buckets, got %d", expectedOrphansTotal, ownedDeleteCount.Load())
	}
	stores["scale-primary-bkt"].mu.RLock()
	for snapID := range protectedStateSnapIDs {
		if stores["scale-primary-bkt"].deleted[snapID] {
			stores["scale-primary-bkt"].mu.RUnlock()
			t.Fatalf("active WorkloadState snapshot %s was erroneously deleted", snapID)
		}
	}
	stores["scale-primary-bkt"].mu.RUnlock()

	// Verify reconcile loop p99 < 1s.
	recLatMu.Lock()
	lats := append([]time.Duration(nil), reconcileLatencies...)
	recLatMu.Unlock()
	if len(lats) == 0 {
		t.Fatal("no reconcile latencies captured")
	}
	slices.Sort(lats)
	p99Idx := int(float64(len(lats)-1) * 0.99)
	p99 := lats[p99Idx]
	if p99 >= time.Second {
		t.Fatalf("reconcile loop p99=%s exceeded 1s budget while orphan sweeper ran (samples=%d)", p99, len(lats))
	}

	// Verify RSS < 1.5 GiB.
	const maxRSSBytes = uint64(1536) * 1024 * 1024
	rssBytes := readScaleTestRSSBytes()
	if rssBytes >= maxRSSBytes {
		t.Fatalf("process RSS %.1f MiB exceeded 1536 MiB (1.5 GiB) ceiling", float64(rssBytes)/(1024*1024))
	}

	t.Logf("SYNTHETIC_SCALE_GATE_PASS buckets=13(owned=8,peer=5) objects=%d workload_states=%d orphans_deleted=%d peer_deletes=%d cycles_for_full_pass=%d reconcile_samples=%d reconcile_p99=%s max_ns_pod_lists_per_cycle=%d max_ns_hib_lists_per_cycle=%d rss_mib=%.1f",
		totalObjects, seededWorkloadStates, ownedDeleteCount.Load(), peerDeleteCount.Load(), cyclesUsed, len(lats), p99.Round(time.Microsecond), maxPodListsPerNSInAnyCycle, maxHibListsPerNSInAnyCycle, float64(rssBytes)/(1024*1024))
}

func parseLabeledPrometheusMetricValue(promText, metricPrefix string) int64 {
	for _, line := range strings.Split(promText, "\n") {
		if strings.HasPrefix(line, metricPrefix+" ") {
			raw := strings.TrimSpace(strings.TrimPrefix(line, metricPrefix+" "))
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
				return v
			}
		}
	}
	return 0
}
