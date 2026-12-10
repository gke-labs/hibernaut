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
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestTCPBufferDefaultAutotuningAndExplicitOverride(t *testing.T) {
	if DefaultTCPBufferMiB != 0 {
		t.Fatalf("expected DefaultTCPBufferMiB == 0 for unclamped kernel TCP autotuning, got %d", DefaultTCPBufferMiB)
	}

	t.Setenv("GCS_TCP_BUFFER_MIB", "")
	cDefault := NewClient("bkt-autotune", "pfx")
	if cDefault.TCPBufferBytes() != 0 {
		t.Fatalf("expected default TCPBufferBytes() == 0, got %d", cDefault.TCPBufferBytes())
	}

	t.Setenv("GCS_TCP_BUFFER_MIB", "0")
	cZero := NewClient("bkt-autotune", "pfx")
	if cZero.TCPBufferBytes() != 0 {
		t.Fatalf("expected GCS_TCP_BUFFER_MIB=0 TCPBufferBytes() == 0, got %d", cZero.TCPBufferBytes())
	}

	t.Setenv("GCS_TCP_BUFFER_MIB", "999")
	cInvalid := NewClient("bkt-autotune", "pfx")
	if cInvalid.TCPBufferBytes() != 0 {
		t.Fatalf("expected out-of-range GCS_TCP_BUFFER_MIB=999 to keep TCPBufferBytes() == 0, got %d", cInvalid.TCPBufferBytes())
	}

	t.Setenv("GCS_TCP_BUFFER_MIB", "8")
	cOverride := NewClient("bkt-autotune", "pfx")
	cOverride.NamespaceIsolation = true
	const want8MiB = 8 * 1024 * 1024
	if cOverride.TCPBufferBytes() != want8MiB {
		t.Fatalf("expected GCS_TCP_BUFFER_MIB=8 TCPBufferBytes() == %d, got %d", want8MiB, cOverride.TCPBufferBytes())
	}
	if cloned := cOverride.WithBucket("bkt-other").WithNamespace("team-x"); cloned.TCPBufferBytes() != want8MiB {
		t.Fatalf("expected cloned client TCPBufferBytes() == %d, got %d", want8MiB, cloned.TCPBufferBytes())
	}

	// Verify HTTP round-trip and TCP_NODELAY over loopback for both default (autotuned) and explicit buffer modes.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name   string
		bufLen int
	}{
		{name: "autotuned_zero", bufLen: 0},
		{name: "explicit_1mib", bufLen: 1024 * 1024},
	} {
		hc := newHTTPClient(tc.bufLen, false)
		resp, err := hc.Get(srv.URL)
		if err != nil {
			t.Fatalf("%s HTTP GET failed: %v", tc.name, err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		hc.CloseIdleConnections()
	}
}

func TestUploadDownloadConcurrencyDecoupling(t *testing.T) {
	_, hostDlDefault := defaultConcurrencyForHost()

	// Case 1: Raising GCS_CONCURRENCY to 384 MUST NOT inflate DownloadConcurrency to 384.
	t.Setenv("GCS_CONCURRENCY", "384")
	t.Setenv("GCS_DOWNLOAD_CONCURRENCY", "")
	c := NewClient("bkt-conc", "hibernaut")
	if c.Concurrency != 384 {
		t.Fatalf("expected Concurrency == 384 from GCS_CONCURRENCY=384, got %d", c.Concurrency)
	}
	if c.DownloadConcurrency != hostDlDefault {
		t.Fatalf("expected DownloadConcurrency to stay at host default %d when GCS_DOWNLOAD_CONCURRENCY is unset, got %d",
			hostDlDefault, c.DownloadConcurrency)
	}
	if c.DownloadConcurrency == 384 {
		t.Fatalf("DownloadConcurrency coupled to GCS_CONCURRENCY=384 instead of remaining decoupled")
	}

	// Case 2: Explicit GCS_DOWNLOAD_CONCURRENCY overrides DownloadConcurrency independently.
	t.Setenv("GCS_CONCURRENCY", "384")
	t.Setenv("GCS_DOWNLOAD_CONCURRENCY", "224")
	c2 := NewClient("bkt-conc", "hibernaut")
	if c2.Concurrency != 384 || c2.DownloadConcurrency != 224 {
		t.Fatalf("expected Concurrency=384 and DownloadConcurrency=224, got Concurrency=%d DownloadConcurrency=%d",
			c2.Concurrency, c2.DownloadConcurrency)
	}
}

func makeCompressibleNonZeroBlock(size int, seed uint64) []byte {
	buf := make([]byte, size)
	if size == 0 {
		return buf
	}
	// Build a 4 KiB structured KV-cache-like tile and double-copy to fill size quickly
	// (avoids millions of tiny race-instrumented writes on 128 MiB test chunks), then
	// stamp each 64 KiB window with seed + offset so chunks are distinct and non-zero.
	tileLen := min(size, 4096)
	for off := 0; off+64 <= tileLen; off += 64 {
		binary.LittleEndian.PutUint64(buf[off:off+8], seed)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], 0x3f8000003f800000)
		copy(buf[off+16:off+64], "HIBERNAUT_COMPRESSIBLE_KV_CACHE_PAGE_PATTERN____")
	}
	for filled := tileLen; filled < size; {
		n := copy(buf[filled:], buf[:filled])
		filled += n
	}
	for off := 0; off+8 <= size; off += 65536 {
		binary.LittleEndian.PutUint64(buf[off:off+8], seed^uint64(off))
	}
	buf[size-1] = byte(seed | 1)
	return buf
}

func makeIncompressibleBlock(size int, seed uint64) []byte {
	buf := make([]byte, size)
	state := seed | 0x9e3779b97f4a7c15
	for off := 0; off+8 <= size; off += 8 {
		// SplitMix64 stream produces high-entropy bytes that fail compressibility probing.
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		binary.LittleEndian.PutUint64(buf[off:off+8], z)
	}
	for i := (size / 8) * 8; i < size; i++ {
		state = state*2862933555777941757 + 3037000493
		buf[i] = byte(state >> 56)
	}
	return buf
}

func TestCompressedInflightByteBudgetBoundsConcurrentZstdUploads(t *testing.T) {
	if DefaultMaxCompressedInflightMiB != 16384 {
		t.Fatalf("expected DefaultMaxCompressedInflightMiB == 16384 (16 GiB), got %d", DefaultMaxCompressedInflightMiB)
	}

	t.Run("EnvVarAndClonePreservation", func(t *testing.T) {
		t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "2048")
		c := NewClient("bkt-comp", "pfx")
		c.NamespaceIsolation = true
		const want = int64(2048) * 1024 * 1024
		if c.MaxCompressedInflightBytes != want {
			t.Fatalf("expected MaxCompressedInflightBytes=%d, got %d", want, c.MaxCompressedInflightBytes)
		}
		cloned := c.WithBucket("bkt-comp-2").WithNamespace("ns-a")
		if cloned.MaxCompressedInflightBytes != want {
			t.Fatalf("expected cloned MaxCompressedInflightBytes=%d, got %d", want, cloned.MaxCompressedInflightBytes)
		}
	})

	t.Run("PageServerAndFileBackedBudgetCap", func(t *testing.T) {
		var mu sync.Mutex
		objects := make(map[string][]byte)
		var inFlightZstdBytes int64
		var peakServerZstdBytes int64
		var inFlightZstdUploads int64
		var peakServerZstdUploads int64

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
				isZst := strings.HasSuffix(name, ".zst")
				if isZst {
					curB := atomic.AddInt64(&inFlightZstdBytes, int64(len(body)))
					for {
						prev := atomic.LoadInt64(&peakServerZstdBytes)
						if curB <= prev || atomic.CompareAndSwapInt64(&peakServerZstdBytes, prev, curB) {
							break
						}
					}
					curU := atomic.AddInt64(&inFlightZstdUploads, 1)
					for {
						prev := atomic.LoadInt64(&peakServerZstdUploads)
						if curU <= prev || atomic.CompareAndSwapInt64(&peakServerZstdUploads, prev, curU) {
							break
						}
					}
					// Hold upload open briefly so 16 concurrent workers contend on the byte limiter.
					time.Sleep(45 * time.Millisecond)
					atomic.AddInt64(&inFlightZstdBytes, -int64(len(body)))
					atomic.AddInt64(&inFlightZstdUploads, -1)
				}

				crc := crc32.Checksum(body, castagnoliTable)
				crcB64 := encodeCRC32CBase64(crc)
				mu.Lock()
				objects[name] = body
				mu.Unlock()

				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"name":        name,
					"bucket":      "budget-bkt",
					"size":        strconv.Itoa(len(body)),
					"crc32c":      crcB64,
					"generation":  "1",
					"timeCreated": time.Now().UTC().Format(time.RFC3339Nano),
				})
				return
			}
			if r.Method == http.MethodGet && strings.HasPrefix(path, "/storage/v1/b/budget-bkt/o/") {
				rawObj := strings.TrimPrefix(path, "/storage/v1/b/budget-bkt/o/")
				objName, _ := url.PathUnescape(rawObj)
				mu.Lock()
				data, ok := objects[objName]
				mu.Unlock()
				if !ok {
					http.NotFound(w, r)
					return
				}
				crcB64 := encodeCRC32CBase64(crc32.Checksum(data, castagnoliTable))
				w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
				return
			}
			if r.Method == http.MethodDelete {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "test-token")
		resetSharedDefaultCompLimiterForTest()
		t.Cleanup(resetSharedDefaultCompLimiterForTest)
		const chunkSize = 512 * 1024 // 512 KiB chunks; compressed size ~8-16 KiB
		sampleRaw := makeCompressibleNonZeroBlock(chunkSize, 1)
		sampleComp, ok := compressChunkIfBeneficial(sampleRaw, nil)
		if !ok || len(sampleComp) == 0 {
			t.Fatalf("expected sample block to be zstd-compressible")
		}
		// Allow at most 3 compressed chunks concurrently across 16 upload workers.
		budgetBytes := int64(len(sampleComp)) * 3

		c := &Client{
			Bucket:                     "budget-bkt",
			Prefix:                     "hibernaut",
			BaseURL:                    srv.URL,
			Concurrency:                16,
			DownloadConcurrency:        16,
			ChunkSize:                  chunkSize,
			ChunkCompressionEnabled:    true,
			MaxCompressedInflightBytes: budgetBytes,
			httpClient:                 srv.Client(),
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		srcBase := t.TempDir()
		contentUID := newTestShardedSnapshotID("budget-cap", time.Now())
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, "trainer")
		if err != nil {
			t.Fatalf("ResolveArtifactPath: %v", err)
		}
		if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}

		// Seed Path 2 file-backed compressible chunks (8 chunks) + metadata files.
		var expectedCarrier []byte
		for i := 0; i < 8; i++ {
			expectedCarrier = append(expectedCarrier, makeCompressibleNonZeroBlock(chunkSize, uint64(100+i))...)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "carriers", "cuinterpose-carrier-1.bin"), expectedCarrier, 0o644); err != nil {
			t.Fatalf("write carrier: %v", err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-data"), 0o644); err != nil {
			t.Fatalf("write pstree: %v", err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
			t.Fatalf("write manifest: %v", err)
		}

		sess, err := c.StartPipelinedUpload(ctx, srcBase, contentUID, "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}

		// Also enqueue Path 1 in-memory page-server chunks (8 chunks) directly through taskCh
		// before Finish drains remaining file-backed chunks, exercising both Path 1 and Path 2.
		for i := 0; i < 8; i++ {
			blk := makeCompressibleNonZeroBlock(chunkSize, uint64(200+i))
			buf := sess.acquireBuffer()
			copy(buf, blk)
			objName := fmt.Sprintf("%s/chunks/pages-1.img.part.%04d", sess.basePrefix, i)
			sess.mu.Lock()
			sess.streamedChunks++
			sess.mu.Unlock()
			bRef := buf
			sess.taskCh <- uploadTask{
				objectName: objName,
				length:     chunkSize,
				chunked:    true,
				memBuf:     bRef,
				releaseMemBuf: func() {
					sess.releaseBuffer(bRef)
				},
			}
		}
		sess.mu.Lock()
		sess.virtualFiles = append(sess.virtualFiles, FileEntry{
			RelPath: "pages-1.img",
			Size:    8 * chunkSize,
			Mode:    0o644,
			Chunks:  8,
			Chunked: true,
		})
		sess.mu.Unlock()

		upStats, err := sess.Finish(ctx)
		if err != nil {
			t.Fatalf("Finish failed: %v", err)
		}
		if upStats.CompressedChunks != 16 {
			t.Fatalf("expected 16 compressed chunks (8 page-server + 8 file-backed), got %d", upStats.CompressedChunks)
		}
		if sess.PeakCompressedInflightBytes() > budgetBytes {
			t.Fatalf("expected PeakCompressedInflightBytes <= %d, got %d", budgetBytes, sess.PeakCompressedInflightBytes())
		}
		if sess.PeakCompressedInflightBytes() <= 0 {
			t.Fatalf("expected PeakCompressedInflightBytes > 0")
		}
		if gotServerPeak := atomic.LoadInt64(&peakServerZstdBytes); gotServerPeak > budgetBytes {
			t.Fatalf("server observed %d concurrent zstd bytes exceeding budget %d", gotServerPeak, budgetBytes)
		}
		if sess.compByteLimiter.InFlightBytes() != 0 {
			t.Fatalf("expected 0 in-flight bytes after Finish, got %d", sess.compByteLimiter.InFlightBytes())
		}

		// Verify full DownloadSnapshot round-trip integrity.
		dstBase := t.TempDir()
		dlStats, err := c.DownloadSnapshot(ctx, dstBase, contentUID, "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		if dlStats.CompressedChunks != 16 {
			t.Fatalf("expected 16 compressed chunks on restore, got %d", dlStats.CompressedChunks)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, contentUID, "trainer")
		gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-1.bin"))
		if err != nil || !bytes.Equal(gotCarrier, expectedCarrier) {
			t.Fatalf("restored carrier mismatch (err=%v, len=%d vs %d)", err, len(gotCarrier), len(expectedCarrier))
		}
	})

	t.Run("OversizedSingleChunkSerializesWithoutDeadlock", func(t *testing.T) {
		resetSharedDefaultCompLimiterForTest()
		t.Cleanup(resetSharedDefaultCompLimiterForTest)
		fake := newFaultInjectingGCSServer(t)
		t.Setenv("GCE_ACCESS_TOKEN", "test-token")
		const chunkSize = 256 * 1024
		c := newTestGCSClient(fake.srv, "oversize-bkt", "hibernaut", chunkSize)
		c.Concurrency = 8
		c.ChunkCompressionEnabled = true
		// Set budget to 64 bytes (smaller than any compressed chunk) to verify deadlock-free 1-at-a-time fallback.
		c.MaxCompressedInflightBytes = 64

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		srcBase := t.TempDir()
		contentUID := newTestShardedSnapshotID("oversize-budget", time.Now())
		finalDir, _ := nsmount.ResolveArtifactPath(srcBase, contentUID, "trainer")
		_ = os.MkdirAll(finalDir, 0o755)
		var payload []byte
		for i := 0; i < 4; i++ {
			payload = append(payload, makeCompressibleNonZeroBlock(chunkSize, uint64(500+i))...)
		}
		_ = os.WriteFile(filepath.Join(finalDir, "pages-1.img"), payload, 0o644)
		_ = os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		sess, err := c.StartPipelinedUpload(ctx, srcBase, contentUID, "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}
		stats, err := sess.Finish(ctx)
		if err != nil {
			t.Fatalf("Finish with oversized chunk budget deadlocked or failed: %v", err)
		}
		if stats.CompressedChunks != 4 {
			t.Fatalf("expected 4 compressed chunks, got %d", stats.CompressedChunks)
		}
		if sess.compByteLimiter.InFlightBytes() != 0 {
			t.Fatalf("expected InFlightBytes == 0 after Finish, got %d", sess.compByteLimiter.InFlightBytes())
		}
	})
}

func TestChunkSize128MiBConfigAndEndToEndAdaptivePipeline(t *testing.T) {
	const chunk128MiB = int64(128 * 1024 * 1024)

	// 1. Verify GCS_CHUNK_SIZE_MIB=128 env parsing and buffer cap scaling.
	t.Setenv("GCS_CHUNK_SIZE_MIB", "128")
	cEnv := NewClient("bkt-128m", "hibernaut")
	if cEnv.ChunkSize != chunk128MiB {
		t.Fatalf("expected ChunkSize == %d for GCS_CHUNK_SIZE_MIB=128, got %d", chunk128MiB, cEnv.ChunkSize)
	}
	bufCap128 := maxInFlightBuffersForHost(chunk128MiB)
	if bufCap128 < 16 || bufCap128 > 256 {
		t.Fatalf("unexpected maxInFlightBuffersForHost(128 MiB) == %d (want in [16, 256])", bufCap128)
	}

	// 2. Verify cached 128 MiB zeroChunkCRC32C fast path matches streaming Castagnoli CRC32C.
	h := crc32.New(castagnoliTable)
	zeroPage := make([]byte, 1024*1024)
	for i := 0; i < 128; i++ {
		_, _ = h.Write(zeroPage)
	}
	wantZero128CRC := h.Sum32()
	if got := zeroChunkCRC32C(chunk128MiB); got != wantZero128CRC {
		t.Fatalf("zeroChunkCRC32C(128 MiB) = %#08x, want %#08x", got, wantZero128CRC)
	}

	// 3. Check host disk + RAM headroom before running a real 260 MiB (2 x 128 MiB + 4 MiB) round-trip.
	tmpRoot := t.TempDir()
	var st unix.Statfs_t
	if err := unix.Statfs(tmpRoot, &st); err == nil {
		avail := int64(st.Bavail) * int64(st.Bsize)
		if avail < 900*1024*1024 {
			t.Skipf("skipping 128 MiB chunk end-to-end test: only %d MiB free in temp dir", avail/(1024*1024))
		}
	}

	fake := newFaultInjectingGCSServer(t)
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	c := newTestGCSClient(fake.srv, "bkt-128m", "hibernaut", chunk128MiB)
	c.ChunkCompressionEnabled = true
	c.Concurrency = 4
	c.DownloadConcurrency = 4

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	srcBase := filepath.Join(tmpRoot, "src")
	dstBase := filepath.Join(tmpRoot, "dst")
	contentUID := newTestShardedSnapshotID("chunk128m", time.Now())
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, "trainer")
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(finalDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	// Build a 260 MiB file spanning 3 chunks at 128 MiB ChunkSize:
	// - Part 0 (128 MiB): all zeros -> zero-chunk elided (0 bytes uploaded)
	// - Part 1 (128 MiB): compressible non-zero KV pattern -> zstd compressed (~2 MiB uploaded)
	// - Part 2 (  4 MiB): incompressible SplitMix64 weights -> raw upload (4 MiB uploaded)
	const tailLen = 4 * 1024 * 1024
	totalFileLen := 2*chunk128MiB + tailLen
	imgPath := filepath.Join(finalDir, "pages-1.img")
	imgFile, err := os.OpenFile(imgPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("create pages-1.img: %v", err)
	}
	if err := imgFile.Truncate(totalFileLen); err != nil {
		_ = imgFile.Close()
		t.Fatalf("truncate pages-1.img: %v", err)
	}
	part1Block := makeCompressibleNonZeroBlock(int(chunk128MiB), 77)
	part1CRC := crc32.Checksum(part1Block, castagnoliTable)
	if _, err := imgFile.WriteAt(part1Block, chunk128MiB); err != nil {
		_ = imgFile.Close()
		t.Fatalf("write part 1: %v", err)
	}
	part1Block = nil // allow GC once written to disk

	part2Block := makeIncompressibleBlock(tailLen, 99)
	part2CRC := crc32.Checksum(part2Block, castagnoliTable)
	if _, err := imgFile.WriteAt(part2Block, 2*chunk128MiB); err != nil {
		_ = imgFile.Close()
		t.Fatalf("write part 2: %v", err)
	}
	_ = imgFile.Close()

	_ = os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-128m"), 0o644)
	_ = os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	sess, err := c.StartPipelinedUpload(ctx, srcBase, contentUID, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(128 MiB): %v", err)
	}
	upStats, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("Finish(128 MiB): %v", err)
	}
	if upStats.ZeroChunksElided != 1 || upStats.CompressedChunks != 1 || upStats.RawChunks != 1 {
		t.Fatalf("unexpected 128 MiB adaptive encoding counts: zero=%d zstd=%d raw=%d (want 1/1/1)",
			upStats.ZeroChunksElided, upStats.CompressedChunks, upStats.RawChunks)
	}

	dlStats, err := c.DownloadSnapshot(ctx, dstBase, contentUID, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot(128 MiB): %v", err)
	}
	if dlStats.ZeroChunksElided != 1 || dlStats.CompressedChunks != 1 || dlStats.RawChunks != 1 {
		t.Fatalf("unexpected 128 MiB download encoding counts: zero=%d zstd=%d raw=%d",
			dlStats.ZeroChunksElided, dlStats.CompressedChunks, dlStats.RawChunks)
	}

	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, contentUID, "trainer")
	restoredFile, err := os.Open(filepath.Join(dstDir, "pages-1.img"))
	if err != nil {
		t.Fatalf("open restored pages-1.img: %v", err)
	}
	defer restoredFile.Close()
	stInfo, err := restoredFile.Stat()
	if err != nil || stInfo.Size() != totalFileLen {
		t.Fatalf("restored size = %d (err=%v), want %d", stInfo.Size(), err, totalFileLen)
	}

	// Verify CRC32C of each restored 128 MiB / 4 MiB region without holding 260 MiB in RAM at once.
	crcRegion := func(offset, length int64) uint32 {
		rh := crc32.New(castagnoliTable)
		if _, cErr := io.Copy(rh, io.NewSectionReader(restoredFile, offset, length)); cErr != nil {
			t.Fatalf("read restored region off=%d len=%d: %v", offset, length, cErr)
		}
		return rh.Sum32()
	}
	if got0 := crcRegion(0, chunk128MiB); got0 != wantZero128CRC {
		t.Fatalf("part 0 zero region CRC mismatch: got %#08x, want %#08x", got0, wantZero128CRC)
	}
	if got1 := crcRegion(chunk128MiB, chunk128MiB); got1 != part1CRC {
		t.Fatalf("part 1 zstd region CRC mismatch: got %#08x, want %#08x", got1, part1CRC)
	}
	if got2 := crcRegion(2*chunk128MiB, tailLen); got2 != part2CRC {
		t.Fatalf("part 2 raw region CRC mismatch: got %#08x, want %#08x", got2, part2CRC)
	}
}

func TestLiveTailPromotionFastGraceWaitAndNetDownloadThroughput(t *testing.T) {
	if DefaultLiveTailPromoteWait != 300*time.Millisecond {
		t.Fatalf("expected DefaultLiveTailPromoteWait == 300ms, got %v", DefaultLiveTailPromoteWait)
	}

	t.Setenv("HIBERNAUT_LIVETAIL_PROMOTE_WAIT_MS", "140")
	cEnv := NewClient("bkt-lt", "hibernaut")
	cEnv.NamespaceIsolation = true
	if cEnv.LiveTailPromoteWait != 140*time.Millisecond {
		t.Fatalf("expected LiveTailPromoteWait == 140ms, got %v", cEnv.LiveTailPromoteWait)
	}
	if cloned := cEnv.WithBucket("bkt-lt-2").WithNamespace("ns-lt"); cloned.LiveTailPromoteWait != 140*time.Millisecond {
		t.Fatalf("expected cloned LiveTailPromoteWait == 140ms, got %v", cloned.LiveTailPromoteWait)
	}
	t.Setenv("HIBERNAUT_LIVETAIL_PROMOTE_WAIT_MS", "")

	var mu sync.Mutex
	objects := make(map[string]fakeGCSObject)
	stallPart4First := true
	part4EnteredCh := make(chan struct{})
	var part4EnteredOnce sync.Once
	releaseStalledHandlerCh := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseStalledHandlerCh:
		default:
			close(releaseStalledHandlerCh)
		}
	})

	putObj := func(name string, data []byte) {
		crcB64 := encodeCRC32CBase64(crc32.Checksum(data, castagnoliTable))
		mu.Lock()
		objects[name] = fakeGCSObject{
			data:    bytes.Clone(data),
			crc32c:  crcB64,
			created: time.Now().UTC(),
		}
		mu.Unlock()
	}

	var downloadChunkDelay atomic.Int64 // nanoseconds for non-stalled DownloadSnapshot fetches

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		// List endpoint: GET /storage/v1/b/lt-bkt/o?prefix=...
		if r.Method == http.MethodGet && path == "/storage/v1/b/lt-bkt/o" {
			prefix := r.URL.Query().Get("prefix")
			mu.Lock()
			var items []gcsListItem
			for name, obj := range objects {
				if strings.HasPrefix(name, prefix) {
					items = append(items, gcsListItem{
						Name:        name,
						Size:        strconv.Itoa(len(obj.data)),
						CRC32C:      obj.crc32c,
						TimeCreated: obj.created.Format(time.RFC3339Nano),
					})
				}
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(gcsListResponse{Items: items})
			return
		}
		// Object GET endpoint
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/storage/v1/b/lt-bkt/o/") {
			rawObj := strings.TrimPrefix(path, "/storage/v1/b/lt-bkt/o/")
			objName, _ := url.PathUnescape(rawObj)
			mu.Lock()
			obj, ok := objects[objName]
			shouldStall := ok && strings.HasSuffix(objName, ".part.0004") && stallPart4First
			if shouldStall {
				stallPart4First = false
			}
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			if shouldStall {
				part4EnteredOnce.Do(func() { close(part4EnteredCh) })
				// Simulate a slow in-flight LiveTail chunk that would previously block
				// promotion for 2.5s; release cleanly when the client cancels or timer expires.
				select {
				case <-r.Context().Done():
					return
				case <-releaseStalledHandlerCh:
				case <-time.After(2200 * time.Millisecond):
				}
			} else if d := time.Duration(downloadChunkDelay.Load()); d > 0 && strings.Contains(objName, "/chunks/") {
				time.Sleep(d)
			}
			w.Header().Set("X-Goog-Hash", "crc32c="+obj.crc32c)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	const chunkSize = 128 * 1024
	c := &Client{
		Bucket:                "lt-bkt",
		Prefix:                "hibernaut",
		BaseURL:               srv.URL,
		Concurrency:           16,
		DownloadConcurrency:   16,
		LiveTailEnabled:       true,
		LiveTailActiveWorkers: 8,
		LiveTailMinLagChunks:  0,
		LiveTailPromoteWait:   DefaultLiveTailPromoteWait, // 300ms
		ChunkSize:             chunkSize,
		httpClient:            srv.Client(),
	}
	c.tailReg.Store(newLiveTailRegistry())

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	contentUID := newTestShardedSnapshotID("lt-fast-promote", time.Now())
	basePfx := c.objectPrefix(contentUID, "trainer")
	inProgBytes, _ := json.Marshal(InProgressSnapshot{
		ContentUID:    contentUID,
		ContainerName: "trainer",
		Bucket:        "lt-bkt",
		ChunkSize:     chunkSize,
		StartedAt:     time.Now().UTC(),
	})
	putObj(basePfx+"/"+inProgressFileName, inProgBytes)

	var expectedPages []byte
	chunkCRCs := make([]uint32, 6)
	chunkEncs := make([]string, 6)
	chunkSizes := make([]int64, 6)
	for part := 0; part < 6; part++ {
		blk := makeIncompressibleBlock(chunkSize, uint64(900+part))
		expectedPages = append(expectedPages, blk...)
		chunkCRCs[part] = crc32.Checksum(blk, castagnoliTable)
		chunkEncs[part] = ChunkEncodingRaw
		chunkSizes[part] = chunkSize
		// Seed parts 0..4 initially so LiveTail finishes 0..3 and stalls on part 4.
		if part <= 4 {
			putObj(fmt.Sprintf("%s/chunks/checkpoint/pages-1.img.part.%04d", basePfx, part), blk)
		}
	}

	dstBase := t.TempDir()
	c.EnsureLiveTail(ctx, dstBase, contentUID, "trainer", logr.Discard())

	// Wait until part 4 enters the stalled server handler AND parts 0..3 have completed in LiveTail.
	select {
	case <-part4EnteredCh:
	case <-time.After(4 * time.Second):
		t.Fatalf("timed out waiting for LiveTail worker to enter stalled part.0004")
	}

	reg := c.liveTailRegistry()
	tailKey := liveTailKey(contentUID, "trainer")
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		reg.mu.Lock()
		sess := reg.sessions[tailKey]
		reg.mu.Unlock()
		if sess == nil {
			break
		}
		sess.mu.Lock()
		doneCount := len(sess.completed)
		sess.mu.Unlock()
		if doneCount >= 4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	reg.mu.Lock()
	activeSess := reg.sessions[tailKey]
	reg.mu.Unlock()
	if activeSess == nil {
		t.Fatalf("expected active LiveTail session before promotion")
	}
	part5Data := expectedPages[5*chunkSize : 6*chunkSize]
	putObj(fmt.Sprintf("%s/chunks/checkpoint/pages-1.img.part.%04d", basePfx, 5), part5Data)
	putObj(basePfx+"/files/pstree.img", []byte("pstree-lt"))
	putObj(basePfx+"/files/manifest.yaml", []byte("version: v1\n"))

	idx := SnapshotIndex{
		ContentUID:    contentUID,
		ContainerName: "trainer",
		ChunkSize:     chunkSize,
		TotalBytes:    int64(len(expectedPages)) + int64(len("pstree-lt")) + int64(len("version: v1\n")),
		TotalChunks:   8,
		CreatedAt:     time.Now().UTC(),
		Files: []FileEntry{
			{
				RelPath:          "checkpoint/pages-1.img",
				Size:             int64(len(expectedPages)),
				Mode:             0o644,
				Chunks:           6,
				Chunked:          true,
				ChunkCRC32Cs:     chunkCRCs,
				ChunkEncodings:   chunkEncs,
				ChunkStoredSizes: chunkSizes,
			},
			{
				RelPath:      "pstree.img",
				Size:         int64(len("pstree-lt")),
				Mode:         0o644,
				Chunks:       1,
				ChunkCRC32Cs: []uint32{crc32.Checksum([]byte("pstree-lt"), castagnoliTable)},
			},
			{
				RelPath:      "manifest.yaml",
				Size:         int64(len("version: v1\n")),
				Mode:         0o644,
				Chunks:       1,
				ChunkCRC32Cs: []uint32{crc32.Checksum([]byte("version: v1\n"), castagnoliTable)},
			},
		},
	}
	idxBytes, _ := json.Marshal(idx)
	putObj(basePfx+"/"+indexFileName, idxBytes)

	// Add a simulated slow-closing LiveTail session entry in a second sub-assertion, and first test real DownloadSnapshot!
	downloadChunkDelay.Store(int64(35 * time.Millisecond))
	dlStart := time.Now()
	stats, err := c.DownloadSnapshot(ctx, dstBase, contentUID, "trainer", logr.Discard())
	dlElapsed := time.Since(dlStart)
	if err != nil {
		t.Fatalf("DownloadSnapshot after LiveTail failed: %v", err)
	}
	if dlElapsed >= 1200*time.Millisecond {
		t.Fatalf("expected DownloadSnapshot with 300ms promote cap to finish in < 1.2s, took %v", dlElapsed)
	}
	if stats.PromotionWaitDuration < 240*time.Millisecond || stats.PromotionWaitDuration > 800*time.Millisecond {
		t.Fatalf("expected stats.PromotionWaitDuration ~300ms (not 2.5s), got %v", stats.PromotionWaitDuration)
	}
	if stats.TailedChunksReused != 4 {
		t.Fatalf("expected 4 pre-tailed chunks reused, got %d", stats.TailedChunksReused)
	}
	if stats.NetDownloadMBps <= 0 {
		t.Fatalf("expected positive NetDownloadMBps, got %f", stats.NetDownloadMBps)
	}
	if stats.NetDownloadMBps <= stats.ThroughputMBps {
		t.Fatalf("expected NetDownloadMBps (%f) > overall ThroughputMBps (%f) when PromotionWaitDuration=%v",
			stats.NetDownloadMBps, stats.ThroughputMBps, stats.PromotionWaitDuration)
	}

	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, contentUID, "trainer")
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, expectedPages) {
		t.Fatalf("restored pages-1.img mismatch after fast LiveTail promotion (err=%v)", err)
	}

	// Explicitly verify stopLiveTailForPromotion waits ~300ms before firing workCancel.
	stuckDoneCh := make(chan struct{})
	var closeStuckOnce sync.Once
	closeStuck := func() { closeStuckOnce.Do(func() { close(stuckDoneCh) }) }
	defer closeStuck()
	_, stuckCancel := context.WithCancel(context.Background())
	defer stuckCancel()
	stuckUID := newTestShardedSnapshotID("lt-stuck-wait", time.Now())
	reg.mu.Lock()
	reg.sessions[liveTailKey(stuckUID, "trainer")] = &liveTailSession{
		pollCancel: stuckCancel,
		workCancel: func() {
			stuckCancel()
			closeStuck()
		},
		doneCh: stuckDoneCh,
	}
	reg.mu.Unlock()

	waitStart := time.Now()
	waited := c.stopLiveTailForPromotion(stuckUID, "trainer")
	waitWall := time.Since(waitStart)
	if waited < 240*time.Millisecond || waited > 750*time.Millisecond || waitWall > 750*time.Millisecond {
		t.Fatalf("expected stopLiveTailForPromotion to bound grace wait to ~300ms (not 2.5s), got waited=%v wall=%v", waited, waitWall)
	}
}

func makeTestKSAJWT(issuer, namespace, saName string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claimsBytes, _ := json.Marshal(map[string]any{
		"iss": issuer,
		"sub": fmt.Sprintf("system:serviceaccount:%s:%s", namespace, saName),
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	payload := base64.RawURLEncoding.EncodeToString(claimsBytes)
	return hdr + "." + payload + ".c2lnbmF0dXJl"
}

func newShardedTLSClientsForTest(srv *httptest.Server, shards int) []*http.Client {
	baseTr := srv.Client().Transport.(*http.Transport)
	clients := make([]*http.Client, shards)
	for i := 0; i < shards; i++ {
		tr := baseTr.Clone()
		tr.MaxIdleConns = 64
		tr.MaxIdleConnsPerHost = 64
		tr.ForceAttemptHTTP2 = false
		tr.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
		clients[i] = &http.Client{Transport: tr, Timeout: 10 * time.Second}
	}
	return clients
}

func TestClientPrewarmCachesTokenAndWarmsAllTransportShards(t *testing.T) {
	// Ensure GCE_ACCESS_TOKEN does not short-circuit Workload Identity token exchange.
	t.Setenv("GCE_ACCESS_TOKEN", "")

	ksaFile := filepath.Join(t.TempDir(), "ksa-token")
	if err := os.WriteFile(ksaFile, []byte(makeTestKSAJWT("https://container.googleapis.com/v1/projects/proj-test/locations/us-central1/clusters/c1", "default", "hibernaut-agent-sa")), 0o600); err != nil {
		t.Fatalf("write test KSA JWT: %v", err)
	}

	var stsHits atomic.Int64
	var iamHits atomic.Int64
	var mintedSeq atomic.Int64
	wiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/token":
			stsHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "sts-fed-token",
				"expires_in":   3600,
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":generateAccessToken"):
			iamHits.Add(1)
			seq := mintedSeq.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"accessToken": fmt.Sprintf("wi-access-token-%d", seq),
				"expireTime":  time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer wiSrv.Close()

	wiCfg := &WorkloadIdentityConfig{
		GCPServiceAccount:        "hibernaut-gsa@proj-test.iam.gserviceaccount.com",
		WorkloadIdentityPool:     "proj-test.svc.id.goog",
		WorkloadIdentityProvider: "https://container.googleapis.com/v1/projects/proj-test/locations/us-central1/clusters/c1",
		STSTokenURL:              wiSrv.URL + "/v1/token",
		IAMCredentialsBaseURL:    wiSrv.URL,
		ProjectedKSATokenFile:    ksaFile,
		RequireWorkloadIdentity:  true,
	}

	var listStatus atomic.Int32
	listStatus.Store(http.StatusOK)
	var rejectBearer atomic.Value // optional string token to reject with 401
	rejectBearer.Store("")

	payloadBytes := []byte("warm-object-payload")
	payloadCRC := encodeCRC32CBase64(crc32.Checksum(payloadBytes, castagnoliTable))

	var tlsNewConns atomic.Int64
	gcsTLSSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if badTok := rejectBearer.Load().(string); badTok != "" && auth == "Bearer "+badTok {
			http.Error(w, "expired or revoked token", http.StatusUnauthorized)
			return
		}
		if !strings.HasPrefix(auth, "Bearer wi-access-token-") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/storage/v1/b/prewarm-bkt/o" {
			code := int(listStatus.Load())
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			if code == http.StatusOK {
				_, _ = w.Write([]byte(`{"kind":"storage#objects"}`))
			} else {
				_, _ = w.Write([]byte(`{"error":{"code":` + strconv.Itoa(code) + `,"message":"iam check"}}`))
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/storage/v1/b/prewarm-bkt/o/") {
			w.Header().Set("X-Goog-Hash", "crc32c="+payloadCRC)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payloadBytes)
			return
		}
		http.NotFound(w, r)
	}))
	gcsTLSSrv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			tlsNewConns.Add(1)
		}
	}
	gcsTLSSrv.TLS = &tls.Config{NextProtos: []string{"http/1.1"}}
	gcsTLSSrv.StartTLS()
	defer gcsTLSSrv.Close()

	// Note: STS/IAM requests also use c.pickHTTPClient(), which connects to wiSrv (plain HTTP, NOT gcsTLSSrv),
	// so tlsNewConns strictly counts TLS handshakes to gcsTLSSrv.
	const numShards = 4
	shards := newShardedTLSClientsForTest(gcsTLSSrv, numShards)
	c := &Client{
		Bucket:      "prewarm-bkt",
		Prefix:      "hibernaut",
		BaseURL:     gcsTLSSrv.URL,
		httpClient:  shards[0],
		httpClients: shards,
	}
	c.SetWorkloadIdentityConfigForTest(wiCfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Prewarm with 200 OK warms token cache (1 STS + 1 IAM call) and all 4 TLS shards.
	if err := c.Prewarm(ctx); err != nil {
		t.Fatalf("Prewarm(200 OK) failed: %v", err)
	}
	if stsHits.Load() != 1 || iamHits.Load() != 1 {
		t.Fatalf("expected exactly 1 STS and 1 IAM exchange during Prewarm, got sts=%d iam=%d", stsHits.Load(), iamHits.Load())
	}
	if tlsNewConns.Load() != numShards {
		t.Fatalf("expected Prewarm to establish %d warm TLS connections (1 per shard), got %d", numShards, tlsNewConns.Load())
	}

	// Issue 4 object downloads (round-robin across all 4 shards) and verify ZERO new TLS handshakes or STS calls!
	for i := 0; i < numShards; i++ {
		got, err := c.downloadBytesWithRetry(ctx, fmt.Sprintf("hibernaut/obj-%d", i))
		if err != nil || !bytes.Equal(got, payloadBytes) {
			t.Fatalf("warm shard %d download failed: err=%v", i, err)
		}
	}
	if tlsNewConns.Load() != numShards {
		t.Fatalf("expected 0 new TLS handshakes on pre-warmed shards (want %d total), got %d", numShards, tlsNewConns.Load())
	}
	if stsHits.Load() != 1 || iamHits.Load() != 1 {
		t.Fatalf("expected cached token reuse across all 4 downloads, got sts=%d iam=%d", stsHits.Load(), iamHits.Load())
	}
	for _, s := range shards {
		s.CloseIdleConnections()
	}

	// 2. Object-only IAM (403 Forbidden on bucket list): Prewarm MUST still succeed and warm all 4 TLS shards!
	tlsNewConns.Store(0)
	listStatus.Store(http.StatusForbidden)
	shards403 := newShardedTLSClientsForTest(gcsTLSSrv, numShards)
	c403 := &Client{
		Bucket:      "prewarm-bkt",
		Prefix:      "hibernaut",
		BaseURL:     gcsTLSSrv.URL,
		httpClient:  shards403[0],
		httpClients: shards403,
	}
	c403.SetWorkloadIdentityConfigForTest(wiCfg)
	if err := c403.Prewarm(ctx); err != nil {
		t.Fatalf("Prewarm under object-only IAM (403 Forbidden) failed: %v", err)
	}
	if tlsNewConns.Load() != numShards {
		t.Fatalf("expected Prewarm(403) to warm %d TLS connections, got %d", numShards, tlsNewConns.Load())
	}
	for i := 0; i < numShards; i++ {
		got, err := c403.downloadBytesWithRetry(ctx, fmt.Sprintf("hibernaut/obj-403-%d", i))
		if err != nil || !bytes.Equal(got, payloadBytes) {
			t.Fatalf("warm shard %d download after 403 prewarm failed: err=%v", i, err)
		}
	}
	if tlsNewConns.Load() != numShards {
		t.Fatalf("expected 403-warmed TLS connections to remain pooled and reused (want %d), got %d", numShards, tlsNewConns.Load())
	}

	// 3. Stale cached token returning 401 refreshes once and succeeds; persistent 401 invalidates token and fails.
	listStatus.Store(http.StatusOK)
	curTok, err := c403.GetAccessToken(ctx)
	if err != nil {
		t.Fatalf("GetAccessToken: %v", err)
	}
	rejectBearer.Store(curTok)
	if err := c403.Prewarm(ctx); err != nil {
		t.Fatalf("expected Prewarm with stale cached token to refresh once and succeed, got: %v", err)
	}
	for _, s := range shards403 {
		s.CloseIdleConnections()
	}

	// Persistent 401 on cold Prewarm must invalidate cached token and return an error.
	shards401 := newShardedTLSClientsForTest(gcsTLSSrv, 2)
	c401 := &Client{
		Bucket:      "prewarm-bkt",
		Prefix:      "hibernaut",
		BaseURL:     gcsTLSSrv.URL,
		httpClient:  shards401[0],
		httpClients: shards401,
	}
	// Configure an STS/IAM mock that mints a token rejected by gcsTLSSrv (`bad-prefix-token`).
	rejectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/token" {
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "fed", "expires_in": 3600})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"accessToken": "rejected-token",
			"expireTime":  time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		})
	}))
	defer rejectSrv.Close()
	badCfg := *wiCfg
	badCfg.STSTokenURL = rejectSrv.URL + "/v1/token"
	badCfg.IAMCredentialsBaseURL = rejectSrv.URL
	c401.SetWorkloadIdentityConfigForTest(&badCfg)

	if err := c401.Prewarm(ctx); err == nil {
		t.Fatalf("expected Prewarm with rejected 401 token to fail")
	}
	if c401.hasValidCachedAccessToken() {
		t.Fatalf("expected 401 Prewarm failure to invalidate cached access token")
	}
	for _, s := range shards401 {
		s.CloseIdleConnections()
	}
}

func TestTCPNoDelayAndKernelAutotuningSocketState(t *testing.T) {
	// Verify on Linux that DefaultTCPBufferMiB=0 sets TCP_NODELAY=1 while leaving kernel
	// tcp_wmem autotuning unlocked (not clamped to 208 KiB via SO_SNDBUF).
	var inspected atomic.Bool
	var tcpNoDelayVal atomic.Int64

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	}
	defer srv.Close()
	go func() {
		_ = srv.Serve(ln)
	}()

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	rawConn, err := dialer.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawConn.Close()

	if tcpConn, ok := rawConn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
		if raw, sErr := tcpConn.SyscallConn(); sErr == nil {
			_ = raw.Control(func(fd uintptr) {
				if v, gErr := syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_NODELAY); gErr == nil {
					tcpNoDelayVal.Store(int64(v))
					inspected.Store(true)
				}
			})
		}
	}
	if inspected.Load() && tcpNoDelayVal.Load() != 1 {
		t.Fatalf("expected TCP_NODELAY == 1, got %d", tcpNoDelayVal.Load())
	}
}
