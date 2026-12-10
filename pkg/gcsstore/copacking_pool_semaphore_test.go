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

package gcsstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func newDelayedUploadTrackingServer(t *testing.T, bucket string, delay time.Duration, trackChunksOnly bool) (*httptest.Server, *atomic.Int64, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	return newDelayedUploadTrackingServerWithBarrier(t, bucket, delay, trackChunksOnly, 0, 0)
}

func newDelayedUploadTrackingServerWithBarrier(t *testing.T, bucket string, delay time.Duration, trackChunksOnly bool, releaseAtInFlight int64, barrierTimeout time.Duration) (*httptest.Server, *atomic.Int64, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var (
		inFlightCount atomic.Int64
		peakCount     atomic.Int64
		inFlightBytes atomic.Int64
		peakBytes     atomic.Int64
		totalTracked  atomic.Int64
		barrierOnce   sync.Once
		barrierCh     = make(chan struct{})
	)
	updatePeak := func(dst *atomic.Int64, cur int64) {
		for {
			prev := dst.Load()
			if cur <= prev || dst.CompareAndSwap(prev, cur) {
				return
			}
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			name := r.URL.Query().Get("name")
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			track := !trackChunksOnly || strings.Contains(name, "/chunks/")
			if track {
				curC := inFlightCount.Add(1)
				updatePeak(&peakCount, curC)
				curB := inFlightBytes.Add(int64(len(body)))
				updatePeak(&peakBytes, curB)
				totalTracked.Add(1)
				if releaseAtInFlight > 0 {
					if curC >= releaseAtInFlight {
						barrierOnce.Do(func() { close(barrierCh) })
					} else {
						wait := barrierTimeout
						if wait <= 0 {
							wait = 2 * time.Second
						}
						timer := time.NewTimer(wait)
						select {
						case <-barrierCh:
						case <-timer.C:
						case <-r.Context().Done():
						}
						timer.Stop()
					}
				} else if delay > 0 {
					time.Sleep(delay)
				}
				inFlightCount.Add(-1)
				inFlightBytes.Add(-int64(len(body)))
			}
			crc := crc32.Checksum(body, castagnoliTable)
			crcB64 := encodeCRC32CBase64(crc)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bucket,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"generation":  "1",
				"timeCreated": time.Now().UTC().Format(time.RFC3339Nano),
			})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, &peakCount, &peakBytes, &totalTracked
}

func seedChunkedUploadFixture(t *testing.T, baseDir, contentUID string, chunkSize int64, numChunks int, seedOffset uint64, compressible bool) {
	t.Helper()
	finalDir, err := nsmount.ResolveArtifactPath(baseDir, contentUID, "trainer")
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var payload []byte
	for i := 0; i < numChunks; i++ {
		if compressible {
			payload = append(payload, makeCompressibleNonZeroBlock(int(chunkSize), seedOffset+uint64(i))...)
		} else {
			blk := make([]byte, chunkSize)
			x := uint64(0x9e3779b97f4a7c15) ^ (seedOffset + uint64(i) + 1)
			for off := 0; off < len(blk); off++ {
				x ^= x << 13
				x ^= x >> 7
				x ^= x << 17
				blk[off] = byte(x)
			}
			payload = append(payload, blk...)
		}
	}
	if err := os.WriteFile(filepath.Join(finalDir, "carriers", "cuinterpose-carrier-1.bin"), payload, 0o644); err != nil {
		t.Fatalf("write carrier: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-data"), 0o644); err != nil {
		t.Fatalf("write pstree: %v", err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

func TestExplicitMaxCompressedInflightNarrowsSharedNodePoolAcrossEightSessions(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "copack-token")
	t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "")
	t.Setenv(sharedUploadWorkersEnvVar, "")
	resetSharedNodeUploadWorkerSemForTest()

	origBudget := NodeMemoryBudgetBytes()
	t.Cleanup(func() {
		SetNodeMemoryBudgetBytes(origBudget)
		resetSharedNodeUploadWorkerSemForTest()
	})

	const chunkSize = 512 * 1024
	sampleRaw := makeCompressibleNonZeroBlock(chunkSize, 1)
	sampleComp, ok := compressChunkIfBeneficial(sampleRaw, nil)
	if !ok || len(sampleComp) == 0 {
		t.Fatalf("expected sample block to be zstd-compressible")
	}
	// Narrow node-wide cap to 3 compressed chunks across all 8 concurrent sessions.
	narrowCapBytes := int64(len(sampleComp)) * 3

	t.Run("EightConcurrentSessionsShareNarrowedActiveNodeCompPool", func(t *testing.T) {
		SetNodeMemoryBudgetBytes(2 * 1024 * 1024 * 1024) // 2 GiB -> 800 MiB node comp pool
		nodePool := activeNodeCompPool()
		if nodePool == nil {
			t.Fatal("expected non-nil activeNodeCompPool after SetNodeMemoryBudgetBytes")
		}
		origNodeCompLimit := nodePool.LimitBytes()
		if origNodeCompLimit <= narrowCapBytes {
			t.Fatalf("expected node comp pool (%d) > narrow cap (%d)", origNodeCompLimit, narrowCapBytes)
		}

		srv, _, peakBytes, totalChunks := newDelayedUploadTrackingServer(t, "copack-bkt", 35*time.Millisecond, true)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const sessionCount = 8
		sessions := make([]*PipelinedUploadSession, sessionCount)
		for i := 0; i < sessionCount; i++ {
			c := &Client{
				Bucket:                     "copack-bkt",
				Prefix:                     "hibernaut",
				BaseURL:                    srv.URL,
				Concurrency:                4,
				DownloadConcurrency:        4,
				ChunkSize:                  chunkSize,
				ChunkCompressionEnabled:    true,
				MaxCompressedInflightBytes: narrowCapBytes,
				httpClient:                 srv.Client(),
			}
			if got := c.MaxInflightUploadBytes(); got != narrowCapBytes {
				t.Fatalf("session %d Client.MaxInflightUploadBytes() = %d, want %d", i, got, narrowCapBytes)
			}
			srcBase := t.TempDir()
			uid := newTestShardedSnapshotID(fmt.Sprintf("copack-%d", i), time.Now().Add(time.Duration(i)*time.Second))
			seedChunkedUploadFixture(t, srcBase, uid, chunkSize, 4, uint64(100+i*20), true)

			sess, err := c.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("session %d StartPipelinedUpload: %v", i, err)
			}
			if sess.compByteLimiter != nodePool {
				sess.Abort()
				t.Fatalf("session %d expected narrowed shared activeNodeCompPool %p, got %p", i, nodePool, sess.compByteLimiter)
			}
			if sess.MaxInflightUploadBytes() != narrowCapBytes {
				sess.Abort()
				t.Fatalf("session %d MaxInflightUploadBytes() = %d, want %d", i, sess.MaxInflightUploadBytes(), narrowCapBytes)
			}
			sessions[i] = sess
		}
		if nodePool.LimitBytes() != narrowCapBytes {
			t.Fatalf("expected activeNodeCompPool LimitBytes narrowed to %d, got %d", narrowCapBytes, nodePool.LimitBytes())
		}

		var wg sync.WaitGroup
		errs := make([]error, sessionCount)
		for i := 0; i < sessionCount; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				stats, err := sessions[idx].Finish(ctx)
				if err != nil {
					errs[idx] = err
					return
				}
				if stats.CompressedChunks != 4 {
					errs[idx] = fmt.Errorf("session %d expected 4 compressed chunks, got %d", idx, stats.CompressedChunks)
				}
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("session %d failed: %v", i, err)
			}
		}

		if gotTotal := totalChunks.Load(); gotTotal != sessionCount*4 {
			t.Fatalf("expected %d tracked chunk uploads across 8 sessions, got %d", sessionCount*4, gotTotal)
		}
		if gotPeak := nodePool.PeakBytes(); gotPeak <= 0 || gotPeak > narrowCapBytes {
			t.Fatalf("shared node comp pool PeakBytes = %d, want in (0, %d]", gotPeak, narrowCapBytes)
		}
		if gotSrvPeak := peakBytes.Load(); gotSrvPeak <= 0 || gotSrvPeak > narrowCapBytes {
			t.Fatalf("server observed %d concurrent zstd bytes across 8 sessions, exceeding shared narrow cap %d", gotSrvPeak, narrowCapBytes)
		}
		if inFlight := nodePool.InFlightBytes(); inFlight != 0 {
			t.Fatalf("expected shared node comp pool InFlightBytes == 0 after all sessions finish, got %d", inFlight)
		}
	})

	t.Run("ExplicitCapLargerThanNodePoolNeverWidensAndZeroPreservesNodePool", func(t *testing.T) {
		SetNodeMemoryBudgetBytes(2 * 1024 * 1024 * 1024) // 2 GiB -> 800 MiB comp pool
		nodePool := activeNodeCompPool()
		origLim := nodePool.LimitBytes()
		srv, _, _, _ := newDelayedUploadTrackingServer(t, "nowiden-bkt", 0, true)

		// Zero MaxCompressedInflightBytes preserves activeNodeCompPool unmodified.
		cZero := &Client{
			Bucket:                     "nowiden-bkt",
			Prefix:                     "hibernaut",
			BaseURL:                    srv.URL,
			Concurrency:                4,
			ChunkSize:                  chunkSize,
			MaxCompressedInflightBytes: 0,
			httpClient:                 srv.Client(),
		}
		if got := cZero.MaxInflightUploadBytes(); got != origLim {
			t.Fatalf("zero override Client.MaxInflightUploadBytes() = %d, want %d", got, origLim)
		}
		sZero, err := cZero.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("zero-cap", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(zero): %v", err)
		}
		if sZero.compByteLimiter != nodePool || sZero.MaxInflightUploadBytes() != origLim {
			sZero.Abort()
			t.Fatalf("zero override changed nodePool (%p vs %p, lim %d vs %d)", sZero.compByteLimiter, nodePool, sZero.MaxInflightUploadBytes(), origLim)
		}
		sZero.Abort()

		// Explicit cap larger than nodePool must never widen nodePool.
		cWider := &Client{
			Bucket:                     "nowiden-bkt",
			Prefix:                     "hibernaut",
			BaseURL:                    srv.URL,
			Concurrency:                4,
			ChunkSize:                  chunkSize,
			MaxCompressedInflightBytes: origLim * 4,
			httpClient:                 srv.Client(),
		}
		if got := cWider.MaxInflightUploadBytes(); got != origLim {
			t.Fatalf("wider override Client.MaxInflightUploadBytes() = %d, want tighter nodePool limit %d", got, origLim)
		}
		sWider, err := cWider.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("wider-cap", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(wider): %v", err)
		}
		defer sWider.Abort()
		if sWider.compByteLimiter != nodePool || nodePool.LimitBytes() != origLim {
			t.Fatalf("wider override replaced or widened nodePool (lim=%d, want %d)", nodePool.LimitBytes(), origLim)
		}
	})

	t.Run("NilNodePoolSharesDefaultCompLimiterAcrossExplicitCapSessions", func(t *testing.T) {
		SetNodeMemoryBudgetBytes(0) // nil activeNodeCompPool
		srv, _, _, _ := newDelayedUploadTrackingServer(t, "nilpool-bkt", 0, true)

		var sessions []*PipelinedUploadSession
		defer func() {
			for _, s := range sessions {
				s.Abort()
			}
		}()
		const customCap = 24 * 1024 * 1024
		for i := 0; i < 8; i++ {
			c := &Client{
				Bucket:                     "nilpool-bkt",
				Prefix:                     "hibernaut",
				BaseURL:                    srv.URL,
				Concurrency:                2,
				ChunkSize:                  chunkSize,
				MaxCompressedInflightBytes: customCap,
				httpClient:                 srv.Client(),
			}
			s, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID(fmt.Sprintf("nilpool-%d", i), time.Now().Add(time.Duration(i)*time.Second)), "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("session %d StartPipelinedUpload: %v", i, err)
			}
			sessions = append(sessions, s)
			if s.compByteLimiter != sessions[0].compByteLimiter {
				t.Fatalf("session %d did not share default compressed limiter (%p != %p)", i, s.compByteLimiter, sessions[0].compByteLimiter)
			}
			if s.MaxInflightUploadBytes() != customCap {
				t.Fatalf("session %d MaxInflightUploadBytes() = %d, want %d", i, s.MaxInflightUploadBytes(), customCap)
			}
		}
	})

	t.Run("ConcurrentNarrowLimitAcquireReleaseRaceSafety", func(t *testing.T) {
		lim := newCompressedByteLimiter(1024)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for iter := 0; iter < 50; iter++ {
					_ = lim.NarrowLimit(int64(1024 - (id*32 + iter)))
					_ = lim.LimitBytes()
					if err := lim.Acquire(context.Background(), nil, 64); err == nil {
						lim.Release(64)
					}
					if lim.TryAcquire(32) {
						lim.Release(32)
					}
				}
			}(i)
		}
		wg.Wait()
		if got := lim.InFlightBytes(); got != 0 {
			t.Fatalf("expected InFlightBytes == 0 after concurrent stress, got %d", got)
		}
	})
}

func TestSharedNodeUploadWorkerSemaphoreOffOnAndCancellation(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "sem-token")
	t.Cleanup(resetSharedNodeUploadWorkerSemForTest)

	t.Run("ParseSharedUploadWorkerLimit", func(t *testing.T) {
		cases := []struct {
			raw        string
			defaultCap int
			want       int
		}{
			{"", 96, 96},
			{"   ", 96, 96},
			{"", 0, DefaultConcurrency},
			{"0", 96, 0},
			{"false", 96, 0},
			{"FALSE", 96, 0},
			{"off", 96, 0},
			{"OFF", 96, 0},
			{"no", 96, 0},
			{"No", 96, 0},
			{"-4", 96, 96},
			{"invalid", 96, 96},
			{"1", 96, 1},
			{"16", 96, 16},
			{"true", 96, 96},
			{"ON", 128, 128},
			{"yes", 0, DefaultConcurrency},
		}
		for _, tc := range cases {
			if got := parseSharedUploadWorkerLimit(tc.raw, tc.defaultCap); got != tc.want {
				t.Errorf("parseSharedUploadWorkerLimit(%q, %d) = %d, want %d", tc.raw, tc.defaultCap, got, tc.want)
			}
		}
	})

	const chunkSize = 128 * 1024

	t.Run("DefaultUnsetEnablesSharedSemaphoreAcrossSessions", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "")
		resetSharedNodeUploadWorkerSemForTest()
		wantDefaultCap, _ := defaultConcurrencyForHost()
		sem := sharedNodeUploadWorkerSem(0)
		if sem == nil || cap(sem) != wantDefaultCap {
			t.Fatalf("expected non-nil default upload worker semaphore with cap=%d when env unset, got %v", wantDefaultCap, sem)
		}

		srv, _, _, totalChunks := newDelayedUploadTrackingServer(t, "default-on-bkt", 10*time.Millisecond, true)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const sessionCount = 4
		sessions := make([]*PipelinedUploadSession, sessionCount)
		for i := 0; i < sessionCount; i++ {
			c := &Client{
				Bucket:                  "default-on-bkt",
				Prefix:                  "hibernaut",
				BaseURL:                 srv.URL,
				Concurrency:             4,
				ChunkSize:               chunkSize,
				ChunkCompressionEnabled: false,
				TailHedgeDelay:          time.Hour,
				httpClient:              srv.Client(),
			}
			srcBase := t.TempDir()
			uid := newTestShardedSnapshotID(fmt.Sprintf("default-on-%d", i), time.Now().Add(time.Duration(i)*time.Second))
			seedChunkedUploadFixture(t, srcBase, uid, chunkSize, 4, uint64(200+i*10), false)
			sess, err := c.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("session %d StartPipelinedUpload: %v", i, err)
			}
			if sess.uploadWorkerSem == nil || sess.uploadWorkerSem != sem || cap(sess.uploadWorkerSem) != wantDefaultCap {
				sess.Abort()
				t.Fatalf("session %d expected shared default uploadWorkerSem cap=%d (%p), got %v", i, wantDefaultCap, sem, sess.uploadWorkerSem)
			}
			sessions[i] = sess
		}

		var wg sync.WaitGroup
		errs := make([]error, sessionCount)
		for i := 0; i < sessionCount; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = sessions[idx].Finish(ctx)
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("session %d Finish: %v", i, err)
			}
		}
		if totalChunks.Load() != sessionCount*4 {
			t.Fatalf("expected %d uploaded chunks, got %d", sessionCount*4, totalChunks.Load())
		}
		if rem := len(sem); rem != 0 {
			t.Fatalf("expected shared default uploadWorkerSem drained to 0, got %d", rem)
		}

		// Explicit higher c.Concurrency (e.g. gcs.uploadConcurrency > host default) must not be
		// silently clamped down to defaultConcurrencyForHost() when the env var is unset.
		resetSharedNodeUploadWorkerSemForTest()
		higherConc := wantDefaultCap + 16
		cHigh := &Client{
			Bucket:                  "default-on-bkt",
			Prefix:                  "hibernaut",
			BaseURL:                 srv.URL,
			Concurrency:             higherConc,
			ChunkSize:               chunkSize,
			ChunkCompressionEnabled: false,
			TailHedgeDelay:          time.Hour,
			httpClient:              srv.Client(),
		}
		sHigh1, err := cHigh.StartPipelinedUpload(ctx, t.TempDir(), newTestShardedSnapshotID("default-high-1", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(high-1): %v", err)
		}
		defer sHigh1.Abort()
		if sHigh1.uploadWorkerSem == nil || cap(sHigh1.uploadWorkerSem) != higherConc {
			t.Fatalf("expected shared default uploadWorkerSem cap=%d for explicit higher Concurrency, got %v", higherConc, sHigh1.uploadWorkerSem)
		}
		sHigh2, err := cHigh.StartPipelinedUpload(ctx, t.TempDir(), newTestShardedSnapshotID("default-high-2", time.Now().Add(time.Second)), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(high-2): %v", err)
		}
		defer sHigh2.Abort()
		if sHigh2.uploadWorkerSem != sHigh1.uploadWorkerSem {
			t.Fatal("expected concurrent high-concurrency sessions to share one uploadWorkerSem channel")
		}
	})

	t.Run("ExplicitOffDisablesSharedSemaphoreAcrossSessions", func(t *testing.T) {
		for _, offVal := range []string{"off", "OFF", "0", "false", "no"} {
			t.Setenv(sharedUploadWorkersEnvVar, offVal)
			resetSharedNodeUploadWorkerSemForTest()
			if sem := sharedNodeUploadWorkerSem(0); sem != nil {
				t.Fatalf("expected nil upload worker semaphore for %q, got cap=%d", offVal, cap(sem))
			}
		}

		t.Setenv(sharedUploadWorkersEnvVar, "off")
		resetSharedNodeUploadWorkerSemForTest()
		srv, peakCount, _, totalChunks := newDelayedUploadTrackingServerWithBarrier(t, "unthrottled-bkt", 0, true, 5, 2*time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const sessionCount = 4
		sessions := make([]*PipelinedUploadSession, sessionCount)
		for i := 0; i < sessionCount; i++ {
			c := &Client{
				Bucket:                  "unthrottled-bkt",
				Prefix:                  "hibernaut",
				BaseURL:                 srv.URL,
				Concurrency:             4,
				ChunkSize:               chunkSize,
				ChunkCompressionEnabled: false,
				TailHedgeDelay:          time.Hour,
				httpClient:              srv.Client(),
			}
			srcBase := t.TempDir()
			uid := newTestShardedSnapshotID(fmt.Sprintf("off-%d", i), time.Now().Add(time.Duration(i)*time.Second))
			seedChunkedUploadFixture(t, srcBase, uid, chunkSize, 4, uint64(300+i*10), false)
			sess, err := c.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("session %d StartPipelinedUpload: %v", i, err)
			}
			if sess.uploadWorkerSem != nil {
				sess.Abort()
				t.Fatalf("expected session %d uploadWorkerSem == nil when env=off", i)
			}
			sessions[i] = sess
		}

		var wg sync.WaitGroup
		errs := make([]error, sessionCount)
		for i := 0; i < sessionCount; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = sessions[idx].Finish(ctx)
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("session %d Finish: %v", i, err)
			}
		}
		if totalChunks.Load() != sessionCount*4 {
			t.Fatalf("expected %d uploaded chunks, got %d", sessionCount*4, totalChunks.Load())
		}
		if peak := peakCount.Load(); peak <= 4 {
			t.Fatalf("expected unthrottled OFF mode to exceed 4 concurrent uploads across 4 sessions, got peak=%d", peak)
		}

		// Explicit "0" also disables uploadWorkerSem on StartPipelinedUpload.
		t.Setenv(sharedUploadWorkersEnvVar, "0")
		resetSharedNodeUploadWorkerSemForTest()
		cZero := &Client{
			Bucket:                  "unthrottled-bkt",
			Prefix:                  "hibernaut",
			BaseURL:                 srv.URL,
			Concurrency:             4,
			ChunkSize:               chunkSize,
			ChunkCompressionEnabled: false,
			TailHedgeDelay:          time.Hour,
			httpClient:              srv.Client(),
		}
		sZero, err := cZero.StartPipelinedUpload(ctx, t.TempDir(), newTestShardedSnapshotID("off-zero", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(0): %v", err)
		}
		defer sZero.Abort()
		if sZero.uploadWorkerSem != nil {
			t.Fatalf("expected uploadWorkerSem == nil when env=0, got cap=%d", cap(sZero.uploadWorkerSem))
		}
	})

	t.Run("EnabledNumericBoundsConcurrentUploadsAcrossSessions", func(t *testing.T) {
		const nodeWorkerCap = 3
		t.Setenv(sharedUploadWorkersEnvVar, strconv.Itoa(nodeWorkerCap))
		resetSharedNodeUploadWorkerSemForTest()

		srv, peakCount, _, totalChunks := newDelayedUploadTrackingServer(t, "bounded-bkt", 45*time.Millisecond, true)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		const sessionCount = 4
		sessions := make([]*PipelinedUploadSession, sessionCount)
		for i := 0; i < sessionCount; i++ {
			c := &Client{
				Bucket:                  "bounded-bkt",
				Prefix:                  "hibernaut",
				BaseURL:                 srv.URL,
				Concurrency:             8,
				ChunkSize:               chunkSize,
				ChunkCompressionEnabled: false,
				TailHedgeDelay:          time.Hour,
				httpClient:              srv.Client(),
			}
			srcBase := t.TempDir()
			uid := newTestShardedSnapshotID(fmt.Sprintf("on-%d", i), time.Now().Add(time.Duration(i)*time.Second))
			seedChunkedUploadFixture(t, srcBase, uid, chunkSize, 4, uint64(500+i*10), false)
			sess, err := c.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("session %d StartPipelinedUpload: %v", i, err)
			}
			if sess.uploadWorkerSem == nil || cap(sess.uploadWorkerSem) != nodeWorkerCap {
				sess.Abort()
				t.Fatalf("expected session %d shared uploadWorkerSem cap=%d, got %v", i, nodeWorkerCap, sess.uploadWorkerSem)
			}
			if i > 0 && sess.uploadWorkerSem != sessions[0].uploadWorkerSem {
				sess.Abort()
				t.Fatalf("session %d did not share single node uploadWorkerSem channel", i)
			}
			sessions[i] = sess
		}

		var wg sync.WaitGroup
		errs := make([]error, sessionCount)
		for i := 0; i < sessionCount; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = sessions[idx].Finish(ctx)
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("session %d Finish: %v", i, err)
			}
		}
		if totalChunks.Load() != sessionCount*4 {
			t.Fatalf("expected %d uploaded chunks, got %d", sessionCount*4, totalChunks.Load())
		}
		if peak := peakCount.Load(); peak <= 0 || peak > nodeWorkerCap {
			t.Fatalf("peak concurrent chunk uploads across 4 sessions = %d, want in (0, %d]", peak, nodeWorkerCap)
		}
		if rem := len(sessions[0].uploadWorkerSem); rem != 0 {
			t.Fatalf("expected shared uploadWorkerSem drained to 0, got %d", rem)
		}
	})

	t.Run("EnabledTrueUsesHostDefaultCapacity", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "true")
		resetSharedNodeUploadWorkerSemForTest()
		wantCap, _ := defaultConcurrencyForHost()
		sem := sharedNodeUploadWorkerSem(0)
		if sem == nil || cap(sem) != wantCap {
			t.Fatalf("expected sharedNodeUploadWorkerSem cap=%d for true, got %v", wantCap, sem)
		}
	})

	t.Run("ContextCancelAndAbortReleaseMemBufWithoutLeakingSemaphore", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "1")
		resetSharedNodeUploadWorkerSemForTest()

		sem := sharedNodeUploadWorkerSem(0)
		if sem == nil || cap(sem) != 1 {
			t.Fatalf("expected 1-slot upload worker semaphore")
		}
		// Pre-saturate the single node-wide upload worker slot so session workers block on acquire.
		sem <- struct{}{}
		releasedPreHold := false
		defer func() {
			if !releasedPreHold {
				<-sem
			}
		}()

		srv, _, _, _ := newDelayedUploadTrackingServer(t, "cancel-bkt", 0, true)
		c := &Client{
			Bucket:                  "cancel-bkt",
			Prefix:                  "hibernaut",
			BaseURL:                 srv.URL,
			Concurrency:             2,
			ChunkSize:               chunkSize,
			ChunkCompressionEnabled: false,
			httpClient:              srv.Client(),
		}

		waitForWorkerPickup := func(s *PipelinedUploadSession, label string) {
			t.Helper()
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				if len(s.taskCh) == 0 && s.inFlightUploads.Load() > 0 {
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatalf("%s: worker did not pick up queued task within 5s (taskCh=%d, inFlight=%d)", label, len(s.taskCh), s.inFlightUploads.Load())
		}

		// Case 1: Context cancellation unblocks waiting worker and invokes releaseMemBuf,
		// and Finish(context.Background()) with missing finalDir returns context.Canceled.
		ctx, cancel := context.WithCancel(context.Background())
		sess, err := c.StartPipelinedUpload(ctx, t.TempDir(), newTestShardedSnapshotID("sem-cancel", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}
		var memReleased atomic.Bool
		sess.taskCh <- uploadTask{
			objectName: sess.basePrefix + "/chunks/pages-1.img.part.0000",
			length:     1024,
			chunked:    true,
			memBuf:     make([]byte, 1024),
			releaseMemBuf: func() {
				memReleased.Store(true)
			},
		}
		waitForWorkerPickup(sess, "case 1 (ctx cancel)")
		if memReleased.Load() {
			t.Fatal("expected memBuf still held while worker waits on saturated uploadWorkerSem")
		}
		cancel()

		doneCh := make(chan error, 1)
		go func() {
			_, fErr := sess.Finish(context.Background())
			doneCh <- fErr
		}()
		select {
		case fErr := <-doneCh:
			if !errors.Is(fErr, context.Canceled) {
				t.Fatalf("expected context.Canceled from Finish after ctx cancel, got %v", fErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Finish deadlocked waiting on saturated uploadWorkerSem after context cancellation")
		}
		if !memReleased.Load() {
			t.Fatal("expected releaseMemBuf to be called when uploadWorkerSem acquisition is canceled")
		}

		// Case 2: Session Abort unblocks waiting worker cleanly too.
		sess2, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("sem-abort", time.Now().Add(time.Second)), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(abort): %v", err)
		}
		var memReleased2 atomic.Bool
		sess2.taskCh <- uploadTask{
			objectName: sess2.basePrefix + "/chunks/pages-1.img.part.0000",
			length:     1024,
			chunked:    true,
			memBuf:     make([]byte, 1024),
			releaseMemBuf: func() {
				memReleased2.Store(true)
			},
		}
		waitForWorkerPickup(sess2, "case 2 (abort)")
		if memReleased2.Load() {
			t.Fatal("expected memBuf still held while worker waits on saturated uploadWorkerSem before Abort")
		}
		sess2.Abort()
		sess2.workerWG.Wait()
		if !memReleased2.Load() {
			t.Fatal("expected releaseMemBuf to be called when uploadWorkerSem acquisition is aborted")
		}

		// Case 3: Canceling sessionCtx with no worker firstErr and missing finalDir still
		// returns context.Canceled from Finish(context.Background()) instead of WalkDir ENOENT.
		ctx3, cancel3 := context.WithCancel(context.Background())
		sess3, err := c.StartPipelinedUpload(ctx3, t.TempDir(), newTestShardedSnapshotID("sem-cancel-no-finaldir", time.Now().Add(2*time.Second)), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload(cancel-no-finaldir): %v", err)
		}
		cancel3()
		if _, fErr := sess3.Finish(context.Background()); !errors.Is(fErr, context.Canceled) {
			t.Fatalf("expected context.Canceled from Finish(Background) after sessionCtx cancel with missing finalDir, got %v", fErr)
		}

		// Release our pre-held slot and confirm semaphore is clean.
		<-sem
		releasedPreHold = true
		if len(sem) != 0 {
			t.Fatalf("expected semaphore len=0 after cancel/abort cleanup, got %d", len(sem))
		}
	})

	t.Run("NonQuotaFirstErrPreservedWhenQuotaCancelsSession", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "")
		resetSharedNodeUploadWorkerSemForTest()

		srv, _, _, _ := newDelayedUploadTrackingServer(t, "err-prec-bkt", 0, true)
		c := &Client{
			Bucket:                  "err-prec-bkt",
			Prefix:                  "hibernaut",
			BaseURL:                 srv.URL,
			Concurrency:             2,
			ChunkSize:               chunkSize,
			ChunkCompressionEnabled: false,
			TailHedgeDelay:          time.Hour,
			httpClient:              srv.Client(),
		}
		sess, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("non-quota-first-err", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}
		nonQuotaErr := errors.New("simulated non-quota upload failure")
		quotaErr := &gcsHTTPStatusError{
			Op:         "upload",
			ObjectName: "obj",
			StatusCode: http.StatusTooManyRequests,
			Body:       "Quota exceeded for rapid_zonal_bytes",
		}
		sess.setFirstErr(nonQuotaErr)
		sess.setFirstErr(quotaErr)
		if !errors.Is(sess.sessionCtx.Err(), context.Canceled) {
			t.Fatalf("expected subsequent quota setFirstErr to cancel sessionCtx, got %v", sess.sessionCtx.Err())
		}
		_, fErr := sess.Finish(context.Background())
		if !errors.Is(fErr, nonQuotaErr) {
			t.Fatalf("expected Finish(Background) to return non-quota firstErr %v instead of %v", nonQuotaErr, fErr)
		}
	})

	t.Run("CompressedAndZeroChunksDoNotPinRawBuffersUnderSaturatedSemaphore", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "1")
		resetSharedNodeUploadWorkerSemForTest()
		sem := sharedNodeUploadWorkerSem(0)
		if sem == nil || cap(sem) != 1 {
			t.Fatalf("expected 1-slot upload worker semaphore")
		}
		// Saturate the single node-wide upload worker slot.
		sem <- struct{}{}
		preHeld := true
		defer func() {
			if preHeld {
				<-sem
			}
		}()

		srv, _, _, _ := newDelayedUploadTrackingServer(t, "sat-raw-bkt", 0, true)
		c := &Client{
			Bucket:                  "sat-raw-bkt",
			Prefix:                  "hibernaut",
			BaseURL:                 srv.URL,
			Concurrency:             2,
			ChunkSize:               chunkSize,
			ChunkCompressionEnabled: true,
			httpClient:              srv.Client(),
		}
		sess, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("sat-raw", time.Now()), "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}
		defer sess.Abort()

		// Sub-case A: All-zero chunk elides immediately without waiting on uploadWorkerSem.
		zeroReleased := make(chan struct{})
		zeroDone := make(chan string, 1)
		zeroErrCh := make(chan error, 1)
		go func() {
			_, _, enc, storedSz, uErr := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
				objectName: sess.basePrefix + "/chunks/pages-0.img.part.0000",
				length:     chunkSize,
				chunked:    true,
				memBuf:     make([]byte, chunkSize),
				releaseMemBuf: func() {
					close(zeroReleased)
				},
			})
			if storedSz != 0 && uErr == nil {
				uErr = fmt.Errorf("expected storedSz=0 for zero chunk, got %d", storedSz)
			}
			zeroDone <- enc
			zeroErrCh <- uErr
		}()
		select {
		case enc := <-zeroDone:
			if uErr := <-zeroErrCh; uErr != nil {
				t.Fatalf("zero chunk elision failed: %v", uErr)
			}
			if enc != ChunkEncodingZero {
				t.Fatalf("expected ChunkEncodingZero, got %q", enc)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("zero chunk blocked on saturated uploadWorkerSem instead of eliding immediately")
		}
		select {
		case <-zeroReleased:
		case <-time.After(time.Second):
			t.Fatal("zero chunk did not release raw memBuf")
		}

		// Sub-case B: Compressible chunk releases raw memBuf BEFORE blocking on uploadWorkerSem.
		compBuf := make([]byte, chunkSize)
		for i := range compBuf {
			compBuf[i] = byte('A' + (i % 4))
		}
		compReleased := make(chan struct{})
		type compRes struct {
			enc string
			err error
		}
		compDone := make(chan compRes, 1)
		go func() {
			_, _, enc, _, uErr := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
				objectName: sess.basePrefix + "/chunks/pages-1.img.part.0000",
				length:     chunkSize,
				chunked:    true,
				memBuf:     compBuf,
				releaseMemBuf: func() {
					close(compReleased)
				},
			})
			compDone <- compRes{enc: enc, err: uErr}
		}()
		select {
		case <-compReleased:
		case <-time.After(2 * time.Second):
			t.Fatal("compressible chunk pinned raw memBuf while uploadWorkerSem was saturated")
		}
		select {
		case res := <-compDone:
			t.Fatalf("compressible chunk uploaded despite saturated uploadWorkerSem: %+v", res)
		case <-time.After(40 * time.Millisecond):
		}

		// Release the saturated upload slot and confirm the compressed upload finishes cleanly.
		<-sem
		preHeld = false
		select {
		case res := <-compDone:
			if res.err != nil {
				t.Fatalf("compressible chunk upload failed after releasing slot: %v", res.err)
			}
			if res.enc != ChunkEncodingZstd {
				t.Fatalf("expected ChunkEncodingZstd, got %q", res.enc)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("compressible chunk did not finish after uploadWorkerSem slot was freed")
		}
		if len(sem) != 0 {
			t.Fatalf("expected uploadWorkerSem drained to 0, got %d", len(sem))
		}
	})

	t.Run("PanicInsideUploadSlotReleasesSemaphoreAndChannelStaysStable", func(t *testing.T) {
		t.Setenv(sharedUploadWorkersEnvVar, "2")
		resetSharedNodeUploadWorkerSemForTest()
		sem1 := sharedNodeUploadWorkerSem(0)
		if sem1 == nil || cap(sem1) != 2 {
			t.Fatalf("expected cap=2 semaphore, got %v", sem1)
		}
		// Changing env or session concurrency mid-flight must not replace the active semaphore channel.
		t.Setenv(sharedUploadWorkersEnvVar, "9")
		sem2 := sharedNodeUploadWorkerSem(128)
		if sem2 != sem1 || cap(sem2) != 2 {
			t.Fatalf("expected sharedNodeUploadWorkerSem to keep active channel stable, got cap=%d same=%v", cap(sem2), sem2 == sem1)
		}

		sess := &PipelinedUploadSession{
			uploadWorkerSem: sem1,
			abortCh:         make(chan struct{}),
		}
		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_ = sess.runWithUploadWorkerSlot(context.Background(), func() error {
				if len(sem1) != 1 {
					t.Fatalf("expected 1 held slot inside runWithUploadWorkerSlot, got %d", len(sem1))
				}
				panic("simulated upload panic")
			})
		}()
		if !panicked {
			t.Fatal("expected panic to propagate out of runWithUploadWorkerSlot")
		}
		if len(sem1) != 0 {
			t.Fatalf("expected panic defer to release uploadWorkerSem slot, got len=%d", len(sem1))
		}
	})
}

func TestEnvMaxCompressedInflightValidationAndDefaultLimiterNarrowInPlace(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = 1024 * mib

	t.Setenv("GCE_ACCESS_TOKEN", "env-val-token")
	origBudget := NodeMemoryBudgetBytes()
	t.Cleanup(func() {
		SetNodeMemoryBudgetBytes(origBudget)
		resetSharedDefaultCompLimiterForTest()
	})

	t.Run("ZeroAndInvalidEnvDoNotNarrowLargerActiveNodeCompPool", func(t *testing.T) {
		// 10 GiB total node budget -> 4 GiB compressed pool.
		SetNodeMemoryBudgetBytes(10 * gib)
		const wantPool = 4 * gib
		if got := activeNodeCompPool().LimitBytes(); got != wantPool {
			t.Fatalf("setup pool limit = %d, want %d", got, wantPool)
		}

		srv, _, _, _ := newDelayedUploadTrackingServer(t, "env-zero-bkt", 0, true)
		for _, badVal := range []string{"0", "-16", "not-a-number", "262145"} {
			t.Setenv(maxCompressedInflightEnvVar, badVal)
			if gotBytes, ok := parseEnvMaxCompressedInflightBytes(); ok || gotBytes != 0 {
				t.Fatalf("parseEnvMaxCompressedInflightBytes(%q) = (%d, %v), want (0, false)", badVal, gotBytes, ok)
			}
			c := &Client{
				Bucket:                     "env-zero-bkt",
				Prefix:                     "hibernaut",
				BaseURL:                    srv.URL,
				Concurrency:                2,
				ChunkSize:                  128 * 1024,
				MaxCompressedInflightBytes: 0,
				httpClient:                 srv.Client(),
			}
			if got := c.MaxInflightUploadBytes(); got != wantPool {
				t.Fatalf("MaxInflightUploadBytes() with env=%q = %d, want %d", badVal, got, wantPool)
			}
			sess, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), newTestShardedSnapshotID("env-"+badVal, time.Now()), "trainer", logr.Discard())
			if err != nil {
				t.Fatalf("StartPipelinedUpload(env=%q): %v", badVal, err)
			}
			gotLim := sess.MaxInflightUploadBytes()
			sess.Abort()
			if gotLim != wantPool {
				t.Fatalf("session MaxInflightUploadBytes() with env=%q = %d, want %d (must not narrow to host default)", badVal, gotLim, wantPool)
			}
			if poolLim := activeNodeCompPool().LimitBytes(); poolLim != wantPool {
				t.Fatalf("activeNodeCompPool narrowed to %d by invalid env=%q, want %d", poolLim, badVal, wantPool)
			}
		}

		// Valid boundary values succeed.
		t.Setenv(maxCompressedInflightEnvVar, "1")
		if gotBytes, ok := parseEnvMaxCompressedInflightBytes(); !ok || gotBytes != 1*mib {
			t.Fatalf("parseEnvMaxCompressedInflightBytes(\"1\") = (%d, %v), want (%d, true)", gotBytes, ok, 1*mib)
		}
		t.Setenv(maxCompressedInflightEnvVar, "262144")
		if gotBytes, ok := parseEnvMaxCompressedInflightBytes(); !ok || gotBytes != 262144*mib {
			t.Fatalf("parseEnvMaxCompressedInflightBytes(\"262144\") = (%d, %v), want (%d, true)", gotBytes, ok, 262144*mib)
		}
	})

	t.Run("SharedDefaultCompLimiterNarrowsInPlaceWithoutSplitting", func(t *testing.T) {
		SetNodeMemoryBudgetBytes(0)
		resetSharedDefaultCompLimiterForTest()

		lim1 := sharedDefaultCompLimiter(512 * mib)
		if lim1 == nil || lim1.LimitBytes() != 512*mib {
			t.Fatalf("expected 512 MiB default limiter, got %v", lim1)
		}
		lim2 := sharedDefaultCompLimiter(128 * mib)
		if lim2 != lim1 {
			t.Fatal("expected sharedDefaultCompLimiter to narrow in place instead of allocating a separate limiter")
		}
		if lim1.LimitBytes() != 128*mib {
			t.Fatalf("expected narrowed limit 128 MiB, got %d", lim1.LimitBytes())
		}
		// Larger subsequent request must not widen or replace the shared limiter.
		lim3 := sharedDefaultCompLimiter(256 * mib)
		if lim3 != lim1 || lim1.LimitBytes() != 128*mib {
			t.Fatalf("expected sharedDefaultCompLimiter to stay at 128 MiB without widening, got same=%v limit=%d", lim3 == lim1, lim1.LimitBytes())
		}
	})
}

func TestGlobalObjectDeleteConcurrencySemaphore(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "del-sem-token")

	globalObjectDeleteSemMu.RLock()
	defaultCap := cap(globalObjectDeleteSemCh)
	globalObjectDeleteSemMu.RUnlock()
	if defaultCap != defaultGlobalObjectDeleteConcurrency {
		t.Fatalf("default global object delete semaphore cap = %d, want %d", defaultCap, defaultGlobalObjectDeleteConcurrency)
	}

	const testCap = 8
	restore := setGlobalObjectDeleteConcurrencyForTest(testCap)
	t.Cleanup(restore)

	const snapshotCount = 8
	const chunksPerSnapshot = 20
	var (
		inFlightDeletes atomic.Int64
		peakDeletes     atomic.Int64
		totalDeletes    atomic.Int64
	)
	updatePeak := func(cur int64) {
		for {
			prev := peakDeletes.Load()
			if cur <= prev || peakDeletes.CompareAndSwap(prev, cur) {
				return
			}
		}
	}

	objectsByPrefix := make(map[string][]gcsListItem, snapshotCount)
	for i := 0; i < snapshotCount; i++ {
		uid := fmt.Sprintf("del-snap-%02d", i)
		prefix := "hibernaut/" + uid + "/"
		items := make([]gcsListItem, 0, chunksPerSnapshot+1)
		items = append(items, gcsListItem{Name: prefix + "trainer/gcs-index.json", Size: "128"})
		for ch := 0; ch < chunksPerSnapshot; ch++ {
			items = append(items, gcsListItem{
				Name: fmt.Sprintf("%strainer/chunks/pages-1.img.part.%04d", prefix, ch),
				Size: "4096",
			})
		}
		objectsByPrefix[prefix] = items
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(gcsListResponse{Items: objectsByPrefix[prefix]})
		case http.MethodDelete:
			cur := inFlightDeletes.Add(1)
			updatePeak(cur)
			time.Sleep(15 * time.Millisecond)
			inFlightDeletes.Add(-1)
			totalDeletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	c := &Client{
		Bucket:     "del-sem-bkt",
		Prefix:     "hibernaut",
		BaseURL:    srv.URL,
		httpClient: srv.Client(),
	}

	var wg sync.WaitGroup
	errs := make([]error, snapshotCount)
	for i := 0; i < snapshotCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			uid := fmt.Sprintf("del-snap-%02d", idx)
			_, errs[idx] = c.DeleteSnapshot(context.Background(), uid, logr.Discard())
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("DeleteSnapshot %d failed: %v", i, err)
		}
	}
	wantTotal := int64(snapshotCount * (chunksPerSnapshot + 1))
	if got := totalDeletes.Load(); got != wantTotal {
		t.Fatalf("total DELETE requests = %d, want %d", got, wantTotal)
	}
	if peak := peakDeletes.Load(); peak <= 1 || peak > testCap {
		t.Fatalf("peak concurrent DELETE requests = %d, want in (1, %d]", peak, testCap)
	}

	// Verify context cancellation unblocks cleanly when semaphore is saturated.
	globalObjectDeleteSemMu.RLock()
	sem := globalObjectDeleteSemCh
	globalObjectDeleteSemMu.RUnlock()
	for i := 0; i < testCap; i++ {
		sem <- struct{}{}
	}
	defer func() {
		for i := 0; i < testCap; i++ {
			<-sem
		}
	}()
	cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := c.deleteObjectWithRetry(cancelCtx, "hibernaut/blocked/obj"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded when global DELETE semaphore is saturated, got %v", err)
	}
}
