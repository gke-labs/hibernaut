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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func swapNodeMemoryPoolsForTest(t *testing.T, rawPool, dlPool, compPool *compressedByteLimiter) {
	t.Helper()
	prevBudget := nodeMemoryBudgetBytesVal.Load()
	prevRaw := nodeRawMemoryPoolPtr.Load()
	prevDL := nodeDlRawMemoryPoolPtr.Load()
	prevComp := nodeCompMemoryPoolPtr.Load()

	nodeRawMemoryPoolPtr.Store(rawPool)
	nodeDlRawMemoryPoolPtr.Store(dlPool)
	nodeCompMemoryPoolPtr.Store(compPool)

	t.Cleanup(func() {
		nodeMemoryBudgetBytesVal.Store(prevBudget)
		nodeRawMemoryPoolPtr.Store(prevRaw)
		nodeDlRawMemoryPoolPtr.Store(prevDL)
		nodeCompMemoryPoolPtr.Store(prevComp)
	})
}

func makeModeratelyCompressibleChunk(size int) []byte {
	// Each 4 KiB block is 62% deterministic PRNG bytes + 38% repeated 'Z' bytes so:
	//   1. 4 x 64 KiB sample windows shrink by ~37% (passes probeSliceCompressible),
	//   2. full-chunk zstd shrinks to ~63% (passes compressChunkIfBeneficial), and
	//   3. compLen (~63%) >= cap(compDst)/2 (~51%), exercising the zero-copy zstd path.
	buf := make([]byte, size)
	rng := rand.New(rand.NewPCG(42, 99))
	const block = 4096
	const randPart = 2540
	for off := 0; off < size; off += block {
		end := min(size, off+block)
		rEnd := min(end, off+randPart)
		for i := off; i < rEnd; i += 8 {
			v := rng.Uint64()
			for b := 0; b < 8 && i+b < rEnd; b++ {
				buf[i+b] = byte(v >> (8 * b))
			}
		}
		for i := rEnd; i < end; i++ {
			buf[i] = 'Z'
		}
	}
	return buf
}

func TestCompressedByteLimiterTryAcquire(t *testing.T) {
	var nilLimiter *compressedByteLimiter
	require.True(t, nilLimiter.TryAcquire(1024))

	lim := newCompressedByteLimiter(100)
	require.True(t, lim.TryAcquire(0))
	require.Equal(t, int64(0), lim.InFlightBytes())

	// Oversize single acquisition succeeds when inFlight == 0 so oversize chunks cannot starve.
	require.True(t, lim.TryAcquire(150))
	require.Equal(t, int64(150), lim.InFlightBytes())
	require.Equal(t, int64(150), lim.PeakBytes())
	require.False(t, lim.TryAcquire(1))
	lim.Release(150)
	require.Equal(t, int64(0), lim.InFlightBytes())

	// Normal bounded grants and non-blocking denial when full.
	require.True(t, lim.TryAcquire(60))
	require.True(t, lim.TryAcquire(40))
	require.Equal(t, int64(100), lim.InFlightBytes())
	require.False(t, lim.TryAcquire(1))
	require.Equal(t, int64(100), lim.InFlightBytes())

	lim.Release(40)
	require.True(t, lim.TryAcquire(30))
	require.Equal(t, int64(90), lim.InFlightBytes())
	lim.Release(90)
	require.Equal(t, int64(0), lim.InFlightBytes())
}

func TestCarrierPath2FullRawPoolTryAcquireFallback(t *testing.T) {
	srv, _ := newFakeGCSServer(t)
	const chunkSize = 1 * 1024 * 1024
	c := newTestGCSClient(srv, "test-bucket", "hibernaut", chunkSize)
	c.ChunkCompressionEnabled = true

	// Configure a 1-chunk node raw pool and saturate it (simulating Path 1 page-server buffers).
	rawPool := newCompressedByteLimiter(chunkSize)
	require.NoError(t, rawPool.Acquire(context.Background(), nil, chunkSize))
	swapNodeMemoryPoolsForTest(t, rawPool, nil, nil)
	defer rawPool.Release(chunkSize)

	baseDir := t.TempDir()
	contentUID := "snap-tryacquire-fallback"
	containerName := "trainer"
	artDir, err := nsmount.ResolveArtifactPath(baseDir, contentUID, containerName)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(artDir, "carriers"), 0o755))

	carrierPayload := bytes.Repeat([]byte("compressible-carrier-tensor-row-01234567"), (chunkSize/40)+1)[:chunkSize]
	carrierPath := filepath.Join(artDir, "carriers", "dev0.bin")
	require.NoError(t, os.WriteFile(carrierPath, carrierPayload, 0o600))

	sess, err := c.StartPipelinedUpload(context.Background(), baseDir, contentUID, containerName, logr.Discard())
	require.NoError(t, err)
	defer sess.Abort()

	beforeMetric := metrics.Default().RenderText()

	crc, shaHex, enc, storedSz, err := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
		localPath:  carrierPath,
		relPath:    "carriers/dev0.bin",
		objectName: "hibernaut/snap-tryacquire-fallback/trainer/carriers/dev0.bin.part000000",
		offset:     0,
		length:     chunkSize,
		chunked:    true,
	})
	require.NoError(t, err)
	require.Equal(t, ChunkEncodingRaw, enc)
	require.Equal(t, int64(chunkSize), storedSz)
	require.Equal(t, crc32.Checksum(carrierPayload, castagnoliTable), crc)
	require.NotEmpty(t, shaHex)
	require.Equal(t, int64(1), sess.carrierRawFallbacks.Load())
	require.Equal(t, 0, len(sess.compSem), "compSem slot must be released on raw fallback")

	afterMetric := metrics.Default().RenderText()
	require.NotEqual(t, beforeMetric, afterMetric)
	require.Contains(t, afterMetric, "hibernaut_gcs_carrier_raw_fallback_chunks_total")
}

func TestCarrierAndPageServerMixedConcurrencyNoDeadlock(t *testing.T) {
	srv, _ := newFakeGCSServer(t)
	const chunkSize = 256 * 1024
	c := newTestGCSClient(srv, "test-bucket", "hibernaut", chunkSize)
	c.ChunkCompressionEnabled = true
	c.Concurrency = 16

	// Constrained 4-chunk raw pool + 2 compression slots: in alpha.9 this inverted
	// rawPool -> compSem (Path 1) vs compSem -> rawPool (Path 2) and deadlocked.
	rawPool := newCompressedByteLimiter(4 * chunkSize)
	compPool := newCompressedByteLimiter(8 * chunkSize)
	swapNodeMemoryPoolsForTest(t, rawPool, nil, compPool)

	baseDir := t.TempDir()
	contentUID := fmt.Sprintf("snap-mixed-%d", time.Now().UnixNano())
	containerName := "trainer"
	artDir, err := nsmount.ResolveArtifactPath(baseDir, contentUID, containerName)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(artDir, "carriers"), 0o755))

	compressibleChunk := bytes.Repeat([]byte("mixed-compressible-payload-block"), chunkSize/32)
	carrierFile := filepath.Join(artDir, "carriers", "gpu0.bin")
	carrierTotal := bytes.Repeat(compressibleChunk, 8)
	require.NoError(t, os.WriteFile(carrierFile, carrierTotal, 0o600))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := c.StartPipelinedUpload(ctx, baseDir, contentUID, containerName, logr.Discard())
	require.NoError(t, err)
	defer sess.Abort()
	// Force narrow 2-slot compSem to maximize contention between Path 1 and Path 2.
	sess.compSem = make(chan struct{}, 2)

	const pageTasks = 12
	const carrierTasks = 8
	var wg sync.WaitGroup
	errCh := make(chan error, pageTasks+carrierTasks)

	for i := 0; i < pageTasks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if acqErr := rawPool.Acquire(ctx, sess.abortCh, chunkSize); acqErr != nil {
				errCh <- acqErr
				return
			}
			mem := bytes.Clone(compressibleChunk)
			released := false
			releaseFn := func() {
				if !released {
					released = true
					rawPool.Release(chunkSize)
				}
			}
			_, _, _, _, uErr := sess.uploadTaskWithAdaptiveEncoding(ctx, uploadTask{
				relPath:       "pages-1.img",
				objectName:    fmt.Sprintf("hibernaut/%s/trainer/pages-1.img.part%06d", contentUID, idx),
				offset:        int64(idx * chunkSize),
				length:        chunkSize,
				chunked:       true,
				memBuf:        mem,
				releaseMemBuf: releaseFn,
			})
			releaseFn()
			if uErr != nil {
				errCh <- uErr
			}
		}(i)
	}

	for j := 0; j < carrierTasks; j++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _, _, _, uErr := sess.uploadTaskWithAdaptiveEncoding(ctx, uploadTask{
				localPath:  carrierFile,
				relPath:    "carriers/gpu0.bin",
				objectName: fmt.Sprintf("hibernaut/%s/trainer/carriers/gpu0.bin.part%06d", contentUID, idx),
				offset:     int64(idx * chunkSize),
				length:     chunkSize,
				chunked:    true,
			})
			if uErr != nil {
				errCh <- uErr
			}
		}(j)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("mixed Path 1 + Path 2 upload deadlocked or timed out: %v", ctx.Err())
	}
	close(errCh)
	for uErr := range errCh {
		require.NoError(t, uErr)
	}
	require.Equal(t, 0, len(sess.compSem))
	require.Equal(t, int64(0), rawPool.InFlightBytes())
}

func TestAcquireCompSlotCancellationAndAbort(t *testing.T) {
	srv, _ := newFakeGCSServer(t)
	const chunkSize = 256 * 1024
	c := newTestGCSClient(srv, "test-bucket", "hibernaut", chunkSize)
	c.ChunkCompressionEnabled = true

	baseDir := t.TempDir()
	artDir, err := nsmount.ResolveArtifactPath(baseDir, "snap-cancel", "trainer")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(artDir, 0o755))

	payload := bytes.Repeat([]byte("cancellable-compressible-chunk!!"), chunkSize/32)
	fPath := filepath.Join(artDir, "carrier.bin")
	require.NoError(t, os.WriteFile(fPath, payload, 0o600))

	sess, err := c.StartPipelinedUpload(context.Background(), baseDir, "snap-cancel", "trainer", logr.Discard())
	require.NoError(t, err)
	sess.compSem = make(chan struct{}, 1)
	sess.compSem <- struct{}{} // Occupy the single compression slot.

	// 1. Context cancellation unblocks both Path 1 (releasing memBuf) and Path 2.
	cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	var memReleased atomic.Bool
	_, _, _, _, err1 := sess.uploadTaskWithAdaptiveEncoding(cancelCtx, uploadTask{
		relPath:       "pages-1.img",
		objectName:    "hibernaut/snap-cancel/trainer/pages-1.img.part000000",
		length:        chunkSize,
		chunked:       true,
		memBuf:        bytes.Clone(payload),
		releaseMemBuf: func() { memReleased.Store(true) },
	})
	require.ErrorIs(t, err1, context.DeadlineExceeded)
	require.True(t, memReleased.Load(), "Path 1 must release memBuf when acquireCompSlot fails")

	cancelCtx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	_, _, _, _, err2 := sess.uploadTaskWithAdaptiveEncoding(cancelCtx2, uploadTask{
		localPath:  fPath,
		relPath:    "carrier.bin",
		objectName: "hibernaut/snap-cancel/trainer/carrier.bin.part000000",
		length:     chunkSize,
		chunked:    true,
	})
	require.ErrorIs(t, err2, context.DeadlineExceeded)

	// 2. Session Abort() unblocks acquireCompSlot even with an uncanceled caller context.
	errDone := make(chan error, 1)
	go func() {
		_, _, _, _, aErr := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			localPath:  fPath,
			relPath:    "carrier.bin",
			objectName: "hibernaut/snap-cancel/trainer/carrier.bin.part000001",
			length:     chunkSize,
			chunked:    true,
		})
		errDone <- aErr
	}()
	time.Sleep(20 * time.Millisecond)
	go sess.Abort()
	select {
	case aErr := <-errDone:
		require.ErrorIs(t, aErr, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("acquireCompSlot did not unblock on session Abort()")
	}
	<-sess.compSem
}

func TestZeroCopyZstdAcquiresCompBudgetBeforeReleasingCompSem(t *testing.T) {
	srv, _ := newFakeGCSServer(t)
	const chunkSize = 1 * 1024 * 1024
	c := newTestGCSClient(srv, "test-bucket", "hibernaut", chunkSize)
	c.ChunkCompressionEnabled = true

	payload := makeModeratelyCompressibleChunk(chunkSize)
	compDst := make([]byte, 0, zstdMaxEncodedLen(len(payload)))
	sampleComp, ok := compressChunkIfBeneficial(payload, compDst)
	require.True(t, ok, "expected synthetic mixed chunk to pass zstd beneficial threshold")
	require.GreaterOrEqual(t, len(sampleComp), cap(sampleComp)/2, "expected chunk to take zero-copy zstd branch")

	baseDir := t.TempDir()
	artDir, err := nsmount.ResolveArtifactPath(baseDir, "snap-zerocopy-order", "trainer")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(artDir, 0o755))

	sess, err := c.StartPipelinedUpload(context.Background(), baseDir, "snap-zerocopy-order", "trainer", logr.Discard())
	require.NoError(t, err)
	defer sess.Abort()

	// Configure a 1-slot compSem and pre-saturate compByteLimiter so zero-copy zstd blocks
	// inside acquireCompressedInflightBytes. While blocked there, compSem MUST still be held.
	sess.compSem = make(chan struct{}, 1)
	budgetLimit := int64(cap(sampleComp) * 3)
	sess.compByteLimiter = newCompressedByteLimiter(budgetLimit)
	require.NoError(t, sess.compByteLimiter.Acquire(context.Background(), nil, budgetLimit))

	doneCh := make(chan error, 1)
	go func() {
		_, _, enc, _, uErr := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			relPath:    "pages-1.img",
			objectName: "hibernaut/snap-zerocopy-order/trainer/pages-1.img.part000000",
			length:     chunkSize,
			chunked:    true,
			memBuf:     bytes.Clone(payload),
		})
		if uErr == nil && enc != ChunkEncodingZstd {
			uErr = fmt.Errorf("expected zstd encoding, got %s", enc)
		}
		doneCh <- uErr
	}()

	require.Eventually(t, func() bool {
		return len(sess.compSem) == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Give zstd compression a few ms to finish and block on compByteLimiter; compSem must remain 1!
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, 1, len(sess.compSem), "zero-copy zstd must hold compSem until compByteLimiter.Acquire succeeds")

	// Release compByteLimiter and verify upload finishes cleanly and releases both compSem and compByteLimiter.
	sess.compByteLimiter.Release(budgetLimit)
	select {
	case uErr := <-doneCh:
		require.NoError(t, uErr)
	case <-time.After(3 * time.Second):
		t.Fatal("zero-copy zstd upload did not complete after releasing compByteLimiter")
	}
	require.Equal(t, 0, len(sess.compSem))
	require.Equal(t, int64(0), sess.compByteLimiter.InFlightBytes())
}

func TestLiveTailAcquiresDownloadPoolBeforeHTTPGetAndWatchdog(t *testing.T) {
	const chunkLen = 64 * 1024
	payload := bytes.Repeat([]byte("livetail-dlpool-order-test-bytes"), chunkLen/32)
	crcB64 := encodeCRC32CBase64(crc32.Checksum(payload, castagnoliTable))

	var getRequests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
			getRequests.Add(1)
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := newTestGCSClient(srv, "test-bucket", "hibernaut", DefaultChunkSize)
	// Short 80ms stall timeout: if watchdog started before dlPool.Acquire (alpha.9 bug),
	// waiting 200ms on dlPool would trip a false stall timeout AND open an HTTP socket early!
	c.DownloadStallTimeout = 80 * time.Millisecond
	c.RetryMaxAttempts = 1

	dlPool := newCompressedByteLimiter(int64(DefaultChunkSize))
	require.NoError(t, dlPool.Acquire(context.Background(), nil, int64(DefaultChunkSize)))
	swapNodeMemoryPoolsForTest(t, nil, dlPool, nil)

	stageDir := t.TempDir()
	lt := &liveTailSession{
		client:    c,
		chunkSize: DefaultChunkSize,
	}
	f, err := os.OpenFile(filepath.Join(stageDir, "pages-1.img"), os.O_CREATE|os.O_RDWR, 0o600)
	require.NoError(t, err)
	defer f.Close()

	resCh := make(chan error, 1)
	go func() {
		buf := make([]byte, 32*1024)
		_, dErr := lt.downloadTailChunkOnce(context.Background(), f, tailTask{
			canonicalKey: "hibernaut/snap-lt/trainer/pages-1.img.part000000",
			objectName:   "hibernaut/snap-lt/trainer/pages-1.img.part000000",
			relPath:      "pages-1.img",
			part:         0,
			encoding:     ChunkEncodingRaw,
			wireSize:     chunkLen,
		}, buf)
		resCh <- dErr
	}()

	// Wait 200ms (> 2.5x DownloadStallTimeout) while dlPool is full: zero HTTP GETs may fire!
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, int64(0), getRequests.Load(), "LiveTail must not issue HTTP GET before acquiring dlPool")

	dlPool.Release(int64(DefaultChunkSize))

	select {
	case dErr := <-resCh:
		require.NoError(t, dErr)
	case <-time.After(2 * time.Second):
		t.Fatal("downloadTailChunkOnce did not finish after dlPool release")
	}
	require.Equal(t, int64(1), getRequests.Load())
	require.Equal(t, int64(0), dlPool.InFlightBytes())
}

func TestCheckBucketAccessAndHTTPTransportCount(t *testing.T) {
	t.Run("transport count", func(t *testing.T) {
		var nilClient *Client
		require.Equal(t, 0, nilClient.HTTPTransportCount())
		t.Setenv("GCS_HTTP_TRANSPORTS", "6")
		c := NewClient("my-bucket", "hibernaut")
		require.Equal(t, 6, c.HTTPTransportCount())
	})

	t.Run("200 metadata and 200 list", func(t *testing.T) {
		srv, _ := newFakeGCSServer(t)
		c := newTestGCSClient(srv, "valid-bucket", "hibernaut", DefaultChunkSize)
		loc, err := c.CheckBucketAccess(context.Background())
		require.NoError(t, err)
		require.Equal(t, "US-CENTRAL1", loc)
	})

	t.Run("403 metadata objectAdmin only with 200 list succeeds", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/o") {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(gcsListResponse{})
				return
			}
			http.Error(w, "missing storage.buckets.get", http.StatusForbidden)
		}))
		defer srv.Close()

		c := newTestGCSClient(srv, "object-admin-bucket", "hibernaut", DefaultChunkSize)
		c.RetryMaxAttempts = 1
		loc, err := c.CheckBucketAccess(context.Background())
		require.NoError(t, err)
		require.Equal(t, "", loc)
	})

	t.Run("403 on both metadata and list fails", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "access denied to foreign bucket", http.StatusForbidden)
		}))
		defer srv.Close()

		c := newTestGCSClient(srv, "foreign-bucket", "hibernaut", DefaultChunkSize)
		c.RetryMaxAttempts = 1
		_, err := c.CheckBucketAccess(context.Background())
		require.Error(t, err)
		var statusErr *gcsHTTPStatusError
		require.True(t, errors.As(err, &statusErr))
		require.Equal(t, http.StatusForbidden, statusErr.StatusCode)
	})

	t.Run("404 non-existent bucket fails immediately", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "bucket not found", http.StatusNotFound)
		}))
		defer srv.Close()

		c := newTestGCSClient(srv, "missing-bucket", "hibernaut", DefaultChunkSize)
		c.RetryMaxAttempts = 1
		_, err := c.CheckBucketAccess(context.Background())
		require.Error(t, err)
		var statusErr *gcsHTTPStatusError
		require.True(t, errors.As(err, &statusErr))
		require.Equal(t, http.StatusNotFound, statusErr.StatusCode)
	})
}
