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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
)

type failingGenericLister struct {
	err error
}

func (f failingGenericLister) List(labels.Selector) ([]runtime.Object, error) { return nil, f.err }
func (f failingGenericLister) Get(string) (runtime.Object, error)             { return nil, f.err }
func (f failingGenericLister) ByNamespace(string) cache.GenericNamespaceLister {
	return f
}

func wireSyncedTestInformersForExplicitDelete(t *testing.T, ctrl *Controller, hibObjs ...runtime.Object) {
	t.Helper()
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	hibIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, o := range hibObjs {
		if err := hibIdx.Add(o); err != nil {
			t.Fatal(err)
		}
	}
	ctrl.podIndexer = podIdx
	ctrl.podInformerSynced = func() bool { return true }
	ctrl.hibernautLister = cache.NewGenericLister(hibIdx, hibernautGVR.GroupResource())
	ctrl.hibernautInformerSynced = func() bool { return true }
	ctrl.informersSynced.Store(true)
}

func TestExplicitStatusFirstBucketSnapshotDelete(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	origBackoffs := asyncDeleteExplicitRetryBackoffs
	t.Cleanup(func() { asyncDeleteExplicitRetryBackoffs = origBackoffs })
	asyncDeleteExplicitRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	t.Run("retries transient error and succeeds even when failed-snapshot protection is set", func(t *testing.T) {
		var listCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := listCalls.Add(1)
			if n <= 2 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":{"code":500,"message":"transient"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		defer srv.Close()

		gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
		gcsCli.BaseURL = srv.URL

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctrl := &Controller{
			gcsClient:   gcsCli,
			localBucket: "owned-bkt",
			nowFn:       func() time.Time { return now },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		// Record failed-snapshot protection; explicit status-first deletes bypass orphan-sweep protection.
		ctrl.failedSnapshotProtectedTill = map[string]time.Time{
			"aaaa-snap-retry": now.Add(24 * time.Hour),
		}
		ctrl.startAsyncDeleteWorkersWithQueue(ctx, 1, 4)

		if !ctrl.enqueueAsyncExplicitBucketSnapshotDelete(ctx, "owned-bkt", "ml", "aaaa-snap-retry") {
			t.Fatal("expected explicit status-first delete enqueued")
		}
		ctrl.WaitAsyncDeletes()
		if got := listCalls.Load(); got < 3 {
			t.Fatalf("expected transient retries to succeed on attempt >= 3, got %d HTTP calls", got)
		}
	})

	t.Run("aborts when snapshot is actively restoring in Hibernaut informer", func(t *testing.T) {
		var listCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			listCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		defer srv.Close()

		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "job-restoring", "namespace": "ml"},
				"status": map[string]interface{}{
					"phase":                   "Restoring",
					"activeRestoreSnapshotID": "bbbb-snap-active",
					"activeRestoreStartedAt":  now.Add(-time.Minute).Format(time.RFC3339),
					"abandonedSnapshots":      "bbbb-snap-active@owned-bkt=" + now.Format(time.RFC3339),
				},
			},
		}
		if err := indexer.Add(sm); err != nil {
			t.Fatal(err)
		}

		gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
		gcsCli.BaseURL = srv.URL

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctrl := &Controller{
			gcsClient:               gcsCli,
			localBucket:             "owned-bkt",
			hibernautLister:         cache.NewGenericLister(indexer, hibernautGVR.GroupResource()),
			hibernautInformerSynced: func() bool { return true },
			nowFn:                   func() time.Time { return now },
			log:                     logr.Discard(),
		}
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
			podByRestoreFromIndex: podRestoreFromIndexFunc,
		})
		ctrl.podIndexer = podIdx
		ctrl.podInformerSynced = func() bool { return true }
		ctrl.informersSynced.Store(true)
		ctrl.startAsyncDeleteWorkersWithQueue(ctx, 1, 4)

		if !ctrl.enqueueAsyncExplicitBucketSnapshotDelete(ctx, "owned-bkt", "ml", "bbbb-snap-active") {
			t.Fatal("expected explicit delete task enqueued before dequeue active-restore guard")
		}
		ctrl.WaitAsyncDeletes()
		if got := listCalls.Load(); got != 0 {
			t.Fatalf("expected 0 GCS delete/list calls while snapshot is actively restoring, got %d", got)
		}
		// Tombstone remains intact on the CR for orphan sweep after restore finishes.
		ab, _, _ := unstructured.NestedString(sm.Object, "status", "abandonedSnapshots")
		if !strings.Contains(ab, "bbbb-snap-active") {
			t.Fatalf("expected abandonedSnapshots tombstone preserved, got %q", ab)
		}
	})

	t.Run("sync fallback when queue is full deletes strictly from specified bucket", func(t *testing.T) {
		var mu sync.Mutex
		hitBuckets := make(map[string]int)
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			path := r.URL.Path
			if strings.Contains(path, "/b/blocker-bkt/") {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			} else if strings.Contains(path, "/b/") {
				rest := strings.SplitN(path, "/b/", 2)[1]
				bkt := strings.SplitN(rest, "/", 2)[0]
				mu.Lock()
				hitBuckets[bkt]++
				mu.Unlock()
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		defer srv.Close()

		gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
		gcsCli.BaseURL = srv.URL

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctrl := &Controller{
			gcsClient:     gcsCli,
			localBucket:   "local-bkt",
			bucketsByZone: map[string]string{"us-central1-a": "zonal-a-bkt", "us-central1-b": "zonal-b-bkt", "us-central1-c": "blocker-bkt"},
			nowFn:         func() time.Time { return now },
			log:           logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkersWithQueue(ctx, 1, 1)

		// Occupy worker and the 1-slot buffer with blocker tasks.
		if !ctrl.enqueueAsyncBucketSnapshotDelete(ctx, "blocker-bkt", "ml", "cccc-snap-block-1") {
			t.Fatal("expected blocker 1 enqueued")
		}
		<-entered
		if !ctrl.enqueueAsyncBucketSnapshotDelete(ctx, "blocker-bkt", "ml", "cccc-snap-block-2") {
			t.Fatal("expected blocker 2 enqueued")
		}

		// Explicit delete targeting zonal-a-bkt hits sync fallback and MUST NOT touch primary/local/zonal-b/peer.
		if ok := ctrl.enqueueAsyncExplicitBucketSnapshotDelete(ctx, "zonal-a-bkt", "ml", "dddd-snap-target"); !ok {
			t.Fatal("expected sync fallback to return true")
		}

		// Non-owned peer bucket is strictly refused.
		if ok := ctrl.enqueueAsyncExplicitBucketSnapshotDelete(ctx, "peer-ro-bkt", "ml", "eeee-snap-peer"); ok {
			t.Fatal("expected non-owned peer bucket delete to be refused")
		}

		mu.Lock()
		gotZonalA := hitBuckets["zonal-a-bkt"]
		totalBuckets := len(hitBuckets)
		mu.Unlock()
		if gotZonalA == 0 || totalBuckets != 1 {
			t.Fatalf("expected sync fallback to touch ONLY zonal-a-bkt, got %v", hitBuckets)
		}

		close(release)
		cancel()
		ctrl.WaitAsyncDeletes()
	})

	t.Run("fails closed with distinct log when informers are nil unsynced or erroring", func(t *testing.T) {
		cases := []struct {
			name  string
			setup func(c *Controller)
		}{
			{
				name: "nil_listers",
				setup: func(c *Controller) {
					// Leave informers nil.
				},
			},
			{
				name: "unsynced_pod_informer",
				setup: func(c *Controller) {
					wireSyncedTestInformersForExplicitDelete(t, c)
					c.podInformerSynced = func() bool { return false }
				},
			},
			{
				name: "unsynced_hibernaut_informer",
				setup: func(c *Controller) {
					wireSyncedTestInformersForExplicitDelete(t, c)
					c.hibernautInformerSynced = func() bool { return false }
				},
			},
			{
				name: "hibernaut_lister_error",
				setup: func(c *Controller) {
					wireSyncedTestInformersForExplicitDelete(t, c)
					c.hibernautLister = failingGenericLister{err: errors.New("cache list failed")}
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"items":[]}`))
				}))
				defer srv.Close()

				var logMu sync.Mutex
				var logs []string
				logger := funcr.New(func(prefix, args string) {
					logMu.Lock()
					logs = append(logs, prefix+" "+args)
					logMu.Unlock()
				}, funcr.Options{})

				gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
				gcsCli.BaseURL = srv.URL
				ctrl := &Controller{
					gcsClient:   gcsCli,
					localBucket: "owned-bkt",
					nowFn:       func() time.Time { return now },
					log:         logger,
				}
				tc.setup(ctrl)

				state, _ := ctrl.isSnapshotActivelyRestoringInInformers("ml", "ffff-snap-failclosed", now)
				if state != informerRestoreUnavailable {
					t.Fatalf("expected informerRestoreUnavailable, got %v", state)
				}
				ctrl.executeExplicitStatusFirstBucketDelete(context.Background(), gcsCli, "owned-bkt", "ml", "ffff-snap-failclosed", 0, false)
				if got := calls.Load(); got != 0 {
					t.Fatalf("expected 0 GCS calls when informers unavailable, got %d", got)
				}
				joined := strings.Join(logs, "\n")
				if !strings.Contains(joined, "informers unavailable/unsynced; tombstone left") {
					t.Fatalf("expected unavailable/unsynced abort log, got:\n%s", joined)
				}
				if strings.Contains(joined, "actively restoring") {
					t.Fatalf("must not misreport unavailable informers as actively restoring:\n%s", joined)
				}
			})
		}
	})

	t.Run("fenced helper drops on full without sync fallback and aborts on leader term mismatch", func(t *testing.T) {
		var targetCalls atomic.Int32
		entered := make(chan struct{})
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "/b/blocker-bkt/") {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			} else {
				targetCalls.Add(1)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		defer srv.Close()

		gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
		gcsCli.BaseURL = srv.URL
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ctrl := &Controller{
			gcsClient:     gcsCli,
			localBucket:   "owned-bkt",
			bucketsByZone: map[string]string{"us-central1-a": "blocker-bkt"},
			nowFn:         func() time.Time { return now },
			log:           logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.leaderTerm.Store(7)
		ctrl.startAsyncDeleteWorkersWithQueue(ctx, 1, 1)

		if !ctrl.enqueueAsyncBucketSnapshotDelete(ctx, "blocker-bkt", "ml", "blk-1") {
			t.Fatal("expected blocker 1 enqueued")
		}
		<-entered
		if !ctrl.enqueueAsyncBucketSnapshotDelete(ctx, "blocker-bkt", "ml", "blk-2") {
			t.Fatal("expected blocker 2 enqueued")
		}

		// Queue is full: fenced helper must return immediately with queueFull=true and 0 target GCS calls.
		start := time.Now()
		enq, full := ctrl.enqueueAsyncExplicitBucketSnapshotDeleteFenced(ctx, "owned-bkt", "ml", "snap-drop-full", 7, true)
		elapsed := time.Since(start)
		if enq || !full {
			t.Fatalf("expected drop-on-full (enqueued=false, queueFull=true), got enqueued=%v queueFull=%v", enq, full)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("expected non-blocking drop-on-full, took %v", elapsed)
		}
		if got := targetCalls.Load(); got != 0 {
			t.Fatalf("expected 0 target GCS calls on drop-on-full, got %d", got)
		}

		// Stale leader term must abort before attempting GCS deletion (both before attempt 1 and across retry).
		close(release)
		ctrl.WaitAsyncDeletes()
		ctrl.executeExplicitStatusFirstBucketDelete(ctx, gcsCli, "owned-bkt", "ml", "snap-stale-term", 6, true)
		if got := targetCalls.Load(); got != 0 {
			t.Fatalf("expected 0 GCS calls for mismatched leader term, got %d", got)
		}

		var retryCalls atomic.Int32
		retrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if retryCalls.Add(1) == 1 {
				ctrl.leaderTerm.Store(8)
				// Return 400 so gcsstore does not perform its own internal HTTP retry before
				// executeExplicitStatusFirstBucketDelete reaches the attempt-2 leader-term check.
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"non-http-retryable"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		}))
		defer retrySrv.Close()
		var retryLogMu sync.Mutex
		var retryLogs []string
		ctrl.log = funcr.New(func(prefix, args string) {
			retryLogMu.Lock()
			retryLogs = append(retryLogs, prefix+" "+args)
			retryLogMu.Unlock()
		}, funcr.Options{})
		retryGCS := gcsstore.NewClient("owned-bkt", "hibernaut")
		retryGCS.BaseURL = retrySrv.URL
		ctrl.executeExplicitStatusFirstBucketDelete(ctx, retryGCS, "owned-bkt", "ml", "snap-term-bump-mid-retry", 7, true)
		if got := retryCalls.Load(); got != 1 {
			t.Fatalf("expected retry aborted after leader term bump (1 attempt), got %d", got)
		}
		if joined := strings.Join(retryLogs, "\n"); !strings.Contains(joined, "after leadership term changed") {
			t.Fatalf("expected leader-term-changed abort log, got:\n%s", joined)
		}
	})
}
