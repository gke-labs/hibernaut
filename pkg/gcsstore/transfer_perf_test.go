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

func TestAcquireCompressedBufSizeClassesAndSafety(t *testing.T) {
	t.Run("SizeClassesAndDoubleReleaseOnceSafety", func(t *testing.T) {
		cases := []struct {
			name       string
			reqLen     int
			wantCap    int
			expectPool bool
		}{
			{name: "zero_bytes", reqLen: 0, wantCap: 0, expectPool: false},
			{name: "class_8m_small", reqLen: 1024, wantCap: compressedSlab8MiB, expectPool: true},
			{name: "class_8m_exact", reqLen: compressedSlab8MiB, wantCap: compressedSlab8MiB, expectPool: true},
			{name: "class_16m_boundary", reqLen: compressedSlab8MiB + 1, wantCap: compressedSlab16MiB, expectPool: true},
			{name: "class_16m_exact", reqLen: compressedSlab16MiB, wantCap: compressedSlab16MiB, expectPool: true},
			{name: "class_32m_boundary", reqLen: compressedSlab16MiB + 1, wantCap: compressedSlab32MiB, expectPool: true},
			{name: "class_32m_exact", reqLen: compressedSlab32MiB, wantCap: compressedSlab32MiB, expectPool: true},
			{name: "class_68m_boundary", reqLen: compressedSlab32MiB + 1, wantCap: compressedSlab68MiB, expectPool: true},
			{name: "class_68m_near64m", reqLen: 64*1024*1024 + 512, wantCap: compressedSlab68MiB, expectPool: true},
			{name: "class_68m_exact", reqLen: compressedSlab68MiB, wantCap: compressedSlab68MiB, expectPool: true},
			{name: "fallback_over_68m", reqLen: compressedSlab68MiB + 4096, wantCap: compressedSlab68MiB + 4096, expectPool: false},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				beforeReturns := compressedSlabReturns.Load()
				buf, release := acquireCompressedBuf(tc.reqLen)
				if len(buf) != tc.reqLen {
					t.Fatalf("len(buf) = %d, want %d", len(buf), tc.reqLen)
				}
				if cap(buf) != tc.wantCap {
					t.Fatalf("cap(buf) = %d, want %d", cap(buf), tc.wantCap)
				}
				if len(buf) > 0 {
					buf[0] = 0x5a
					buf[len(buf)-1] = 0xa5
				}
				// Invoke release multiple times concurrently to verify sync.Once idempotency.
				var wg sync.WaitGroup
				for i := 0; i < 4; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						release()
					}()
				}
				wg.Wait()

				gotDelta := compressedSlabReturns.Load() - beforeReturns
				wantDelta := int64(0)
				if tc.expectPool {
					wantDelta = 1
				}
				if gotDelta != wantDelta {
					t.Fatalf("compressedSlabReturns delta = %d, want %d", gotDelta, wantDelta)
				}
			})
		}
	})

	t.Run("NonRecyclingOnUploadErrorAndUnconditionalByteLimiterRelease", func(t *testing.T) {
		t.Setenv("GCE_ACCESS_TOKEN", "perf-test-token")
		var failUploads atomic.Bool
		failUploads.Store(true)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if failUploads.Load() && strings.Contains(r.URL.Path, "/upload/storage/v1/b/") {
				// Return non-retryable 403 Forbidden so uploadBytesWithMode fails cleanly.
				http.Error(w, "simulated upload rejection", http.StatusForbidden)
				return
			}
			crcB64 := encodeCRC32CBase64(crc32.Checksum(body, castagnoliTable))
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        r.URL.Query().Get("name"),
				"bucket":      "perf-test-bkt",
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"generation":  "1",
				"timeCreated": time.Now().UTC().Format(time.RFC3339Nano),
			})
		}))
		defer srv.Close()

		const chunkSize = 512 * 1024
		resetSharedDefaultCompLimiterForTest()
		t.Cleanup(resetSharedDefaultCompLimiterForTest)
		c := newTestGCSClient(srv, "perf-test-bkt", "hibernaut", chunkSize)
		c.ChunkCompressionEnabled = true
		c.MaxCompressedInflightBytes = 64 * 1024 * 1024

		baseDir := t.TempDir()
		artDir, err := nsmount.ResolveArtifactPath(baseDir, "snap-perf-err", "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(artDir, 0o755); err != nil {
			t.Fatal(err)
		}

		sess, err := c.StartPipelinedUpload(context.Background(), baseDir, "snap-perf-err", "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Abort()

		// Highly compressible non-zero chunk (~8-16 KiB compressed < cap/2) so it exercises acquireCompressedBuf.
		compressible := makeCompressibleNonZeroBlock(chunkSize, 42)
		carrierPath := filepath.Join(artDir, "carrier.bin")
		if err := os.WriteFile(carrierPath, compressible, 0o600); err != nil {
			t.Fatal(err)
		}

		// 1. Failing Path 1 (in-memory) and Path 2 (file-backed) uploads MUST NOT recycle slab to sync.Pool,
		//    and MUST release compByteLimiter permits unconditionally.
		beforeFailReturns := compressedSlabReturns.Load()
		var memReleased atomic.Bool
		_, _, _, _, err1 := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			relPath:       "pages-1.img",
			objectName:    sess.basePrefix + "/chunks/pages-1.img.part.0000",
			length:        chunkSize,
			chunked:       true,
			memBuf:        bytes.Clone(compressible),
			releaseMemBuf: func() { memReleased.Store(true) },
		})
		if err1 == nil {
			t.Fatalf("expected Path 1 upload failure on HTTP 403")
		}
		if !memReleased.Load() {
			t.Fatalf("expected Path 1 raw memBuf to be released on upload error")
		}
		if sess.compByteLimiter.InFlightBytes() != 0 {
			t.Fatalf("Path 1 leaked compByteLimiter bytes on error: got %d", sess.compByteLimiter.InFlightBytes())
		}

		_, _, _, _, err2 := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			localPath:  carrierPath,
			relPath:    "carrier.bin",
			objectName: sess.basePrefix + "/chunks/carrier.bin.part.0000",
			offset:     0,
			length:     chunkSize,
			chunked:    true,
		})
		if err2 == nil {
			t.Fatalf("expected Path 2 upload failure on HTTP 403")
		}
		if sess.compByteLimiter.InFlightBytes() != 0 {
			t.Fatalf("Path 2 leaked compByteLimiter bytes on error: got %d", sess.compByteLimiter.InFlightBytes())
		}
		if got := compressedSlabReturns.Load() - beforeFailReturns; got != 0 {
			t.Fatalf("expected 0 slab pool returns on failed HTTP uploads, got %d", got)
		}

		// 2. Clean uploads (err == nil) MUST recycle slabs to sync.Pool and keep compByteLimiter at 0.
		failUploads.Store(false)
		beforeOKReturns := compressedSlabReturns.Load()
		_, _, enc1, _, okErr1 := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			relPath:    "pages-1.img",
			objectName: sess.basePrefix + "/chunks/pages-1.img.part.0001",
			length:     chunkSize,
			chunked:    true,
			memBuf:     bytes.Clone(compressible),
		})
		if okErr1 != nil || enc1 != ChunkEncodingZstd {
			t.Fatalf("Path 1 clean zstd upload failed: err=%v enc=%q", okErr1, enc1)
		}
		_, _, enc2, _, okErr2 := sess.uploadTaskWithAdaptiveEncoding(context.Background(), uploadTask{
			localPath:  carrierPath,
			relPath:    "carrier.bin",
			objectName: sess.basePrefix + "/chunks/carrier.bin.part.0001",
			offset:     0,
			length:     chunkSize,
			chunked:    true,
		})
		if okErr2 != nil || enc2 != ChunkEncodingZstd {
			t.Fatalf("Path 2 clean zstd upload failed: err=%v enc=%q", okErr2, enc2)
		}
		if got := compressedSlabReturns.Load() - beforeOKReturns; got != 2 {
			t.Fatalf("expected 2 slab pool returns on clean Path 1 + Path 2 zstd uploads, got %d", got)
		}
		if sess.compByteLimiter.InFlightBytes() != 0 {
			t.Fatalf("expected 0 compByteLimiter in-flight bytes after clean uploads, got %d", sess.compByteLimiter.InFlightBytes())
		}
	})

	t.Run("ConcurrentRaceStress", func(t *testing.T) {
		sizes := []int{
			64 * 1024,
			compressedSlab8MiB,
			compressedSlab8MiB + 512,
			compressedSlab16MiB,
			compressedSlab16MiB + 1024,
		}
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for iter := 0; iter < 32; iter++ {
					sz := sizes[(workerID+iter)%len(sizes)]
					buf, release := acquireCompressedBuf(sz)
					tag := byte((workerID*37 + iter) & 0xff)
					buf[0] = tag
					buf[len(buf)/2] = tag ^ 0x55
					buf[len(buf)-1] = tag ^ 0xaa
					if buf[0] != tag || buf[len(buf)/2] != (tag^0x55) || buf[len(buf)-1] != (tag^0xaa) {
						t.Errorf("concurrent memory aliasing detected on worker %d iter %d", workerID, iter)
						return
					}
					if iter%7 == 0 {
						// Simulate dropped slab on failed upload: do not call release().
						continue
					}
					release()
					release()
				}
			}(g)
		}
		wg.Wait()
	})
}

func TestDownloadBufSizeAndHTTP412MetadataFastPath(t *testing.T) {
	gotWorkerBuf := int(downloadWorkerBufSize)
	if gotWorkerBuf != 4*1024*1024 {
		t.Fatalf("expected downloadWorkerBufSize == 4 MiB, got %d", gotWorkerBuf)
	}
	if gotWorkerBuf != int(downloadWriteBlockSize) {
		t.Fatalf("expected downloadWorkerBufSize (%d) == downloadWriteBlockSize (%d)", gotWorkerBuf, downloadWriteBlockSize)
	}

	t.Setenv("GCE_ACCESS_TOKEN", "precond-412-token")
	ctx := context.Background()

	payload := makeIncompressibleBlock(128*1024, 777)
	validCRC := crc32.Checksum(payload, castagnoliTable)
	validCRCB64 := encodeCRC32CBase64(validCRC)

	var (
		mu            sync.Mutex
		metaCRCField  = validCRCB64
		metaSizeField = strconv.Itoa(len(payload))
		servedBody    = bytes.Clone(payload)
		uploadCount   atomic.Int64
		metaGetCount  atomic.Int64
		mediaGetCount atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			uploadCount.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			http.Error(w, "Precondition Failed: object already exists", http.StatusPreconditionFailed)
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(path, "/storage/v1/b/") {
			if r.URL.Query().Get("alt") == "media" {
				mediaGetCount.Add(1)
				mu.Lock()
				bodyCopy := bytes.Clone(servedBody)
				mu.Unlock()
				w.Header().Set("Content-Length", strconv.Itoa(len(bodyCopy)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(bodyCopy)
				return
			}
			metaGetCount.Add(1)
			mu.Lock()
			crcStr := metaCRCField
			szStr := metaSizeField
			mu.Unlock()
			resp := map[string]string{
				"name":        "hibernaut/snap-412/trainer/chunks/carrier.bin.part.0000",
				"bucket":      "precond-412-bkt",
				"size":        szStr,
				"generation":  "99",
				"timeCreated": time.Now().UTC().Format(time.RFC3339Nano),
			}
			if crcStr != "" {
				resp["crc32c"] = crcStr
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := newTestGCSClient(srv, "precond-412-bkt", "hibernaut", 128*1024)
	objName := "hibernaut/snap-412/trainer/chunks/carrier.bin.part.0000"

	tmpFile := filepath.Join(t.TempDir(), "carrier.bin")
	if err := os.WriteFile(tmpFile, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Metadata (Size, CRC32C) match fast-path across bytes, memSlice, and fileSlice uploads:
	//    MUST succeed with 0 GET ?alt=media body downloads!
	mediaGetCount.Store(0)
	metaGetCount.Store(0)

	gotCRC1, err := c.uploadBytesWithMode(ctx, nil, objName, payload, "application/zstd", uploadModeImmutable, true)
	if err != nil || gotCRC1 != validCRC {
		t.Fatalf("uploadBytesWithMode 412 fast-path failed: crc=%#08x want=%#08x err=%v", gotCRC1, validCRC, err)
	}
	gotCRC2, gotSHA2, err := c.uploadMemSliceWithSession(ctx, nil, objName, payload, true, false)
	if err != nil || gotCRC2 != validCRC || len(gotSHA2) != 64 {
		t.Fatalf("uploadMemSliceWithSession 412 fast-path failed: crc=%#08x sha=%q err=%v", gotCRC2, gotSHA2, err)
	}
	gotCRC3, gotSHA3, err := c.uploadSliceWithSession(ctx, nil, uploadTask{
		localPath:  tmpFile,
		relPath:    "carriers/carrier.bin",
		objectName: objName,
		offset:     0,
		length:     int64(len(payload)),
		chunked:    true,
	}, true)
	if err != nil || gotCRC3 != validCRC || gotSHA3 != gotSHA2 {
		t.Fatalf("uploadSliceWithSession 412 fast-path failed: crc=%#08x sha=%q err=%v", gotCRC3, gotSHA3, err)
	}
	if got := mediaGetCount.Load(); got != 0 {
		t.Fatalf("expected 0 GET ?alt=media body downloads on HTTP 412 metadata match, got %d", got)
	}
	if got := metaGetCount.Load(); got != 3 {
		t.Fatalf("expected 3 metadata GET calls across 3 HTTP 412 uploads, got %d", got)
	}

	// 2. Metadata CRC32C mismatch fails closed immediately with ErrPreconditionFailed and 0 body GETs!
	mu.Lock()
	metaCRCField = encodeCRC32CBase64(validCRC ^ 0xffffffff)
	mu.Unlock()
	mediaGetCount.Store(0)
	beforeUp := uploadCount.Load()
	_, crcMismatchErr := c.uploadBytesWithMode(ctx, nil, objName, payload, "application/zstd", uploadModeImmutable, true)
	if !errors.Is(crcMismatchErr, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on 412 metadata CRC32C mismatch, got %v", crcMismatchErr)
	}
	if got := mediaGetCount.Load(); got != 0 {
		t.Fatalf("expected 0 body GETs on metadata CRC32C mismatch, got %d", got)
	}
	if upDelta := uploadCount.Load() - beforeUp; upDelta != 1 {
		t.Fatalf("expected non-retryable fail-closed 412 mismatch (1 upload), got %d", upDelta)
	}

	// 3. Metadata Size mismatch fails closed immediately with ErrPreconditionFailed and 0 body GETs!
	mu.Lock()
	metaCRCField = validCRCB64
	metaSizeField = strconv.Itoa(len(payload) - 1)
	mu.Unlock()
	_, sizeMismatchErr := c.uploadBytesWithMode(ctx, nil, objName, payload, "application/zstd", uploadModeImmutable, true)
	if !errors.Is(sizeMismatchErr, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on 412 metadata Size mismatch, got %v", sizeMismatchErr)
	}
	if got := mediaGetCount.Load(); got != 0 {
		t.Fatalf("expected 0 body GETs on metadata Size mismatch, got %d", got)
	}

	// 4. Fallback when CRC32C metadata is absent: downloads body once, verifies CRC32C, and fails closed if tampered.
	mu.Lock()
	metaCRCField = ""
	metaSizeField = strconv.Itoa(len(payload))
	servedBody = bytes.Clone(payload)
	mu.Unlock()
	mediaGetCount.Store(0)
	if _, err := c.uploadBytesWithMode(ctx, nil, objName, payload, "application/zstd", uploadModeImmutable, true); err != nil {
		t.Fatalf("expected fallback body verification to succeed when CRC32C metadata is absent, got %v", err)
	}
	if got := mediaGetCount.Load(); got != 1 {
		t.Fatalf("expected 1 body GET when CRC32C metadata is absent, got %d", got)
	}

	mu.Lock()
	corrupted := bytes.Clone(payload)
	corrupted[0] ^= 0xff
	servedBody = corrupted
	mu.Unlock()
	mediaGetCount.Store(0)
	if _, err := c.uploadBytesWithMode(ctx, nil, objName, payload, "application/zstd", uploadModeImmutable, true); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected fallback body verification to reject corrupted remote body with ErrPreconditionFailed, got %v", err)
	}
	if got := mediaGetCount.Load(); got != 1 {
		t.Fatalf("expected 1 body GET before failing closed on tampered body, got %d", got)
	}
}

func writeMockSysfsNIC(t *testing.T, netRoot, name string, withDevice bool, operstate, speed string, asSymlink bool) {
	t.Helper()
	var targetDir string
	if asSymlink {
		backingRoot := filepath.Join(filepath.Dir(netRoot), "devices_pci", name)
		if err := os.MkdirAll(backingRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		targetDir = backingRoot
		if err := os.Symlink(backingRoot, filepath.Join(netRoot, name)); err != nil {
			t.Fatal(err)
		}
	} else {
		targetDir = filepath.Join(netRoot, name)
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if withDevice {
		// Use a relative symlink whose target need not exist, matching Linux /sys/class/net/<iface>/device.
		if err := os.Symlink("../../../0000:00:04.0", filepath.Join(targetDir, "device")); err != nil {
			t.Fatal(err)
		}
	}
	if operstate != "" {
		if err := os.WriteFile(filepath.Join(targetDir, "operstate"), []byte(operstate+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if speed != "" {
		if err := os.WriteFile(filepath.Join(targetDir, "speed"), []byte(speed+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNICSpeedDetectionAndAutotuning(t *testing.T) {
	t.Run("SysfsG2Standard32GbpsIgnoresVirtualAndDownLinks", func(t *testing.T) {
		base := t.TempDir()
		netDir := filepath.Join(base, "sys_class_net")
		if err := os.MkdirAll(netDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeMockSysfsNIC(t, netDir, "lo", false, "unknown", "100000", false)
		writeMockSysfsNIC(t, netDir, "veth123abc", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "docker0", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "cali999", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "cilium_net", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "cni0", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "tun0", true, "up", "400000", false)
		writeMockSysfsNIC(t, netDir, "bond0", false, "up", "", false)
		writeMockSysfsNIC(t, netDir, "eth_virtual_nodev", false, "up", "200000", false)
		writeMockSysfsNIC(t, netDir, "eth1", true, "down", "200000", true)
		writeMockSysfsNIC(t, netDir, "eth0", true, "up", "32000", true)

		missingHostDir := filepath.Join(base, "missing_host_sys_class_net")
		got := detectNICSpeedMbpsFromSysfs(missingHostDir, netDir)
		if got != 32_000 {
			t.Fatalf("detectNICSpeedMbpsFromSysfs = %d Mbps, want 32000", got)
		}
	})

	t.Run("SysfsA3Mega200GbpsPlus8TCPXONICsTakesMaxNotSum", func(t *testing.T) {
		base := t.TempDir()
		netDir := filepath.Join(base, "a3_mega_net")
		if err := os.MkdirAll(netDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeMockSysfsNIC(t, netDir, "lo", false, "unknown", "-1", false)
		writeMockSysfsNIC(t, netDir, "eth0", true, "up", "200000", true)
		for i := 1; i <= 8; i++ {
			writeMockSysfsNIC(t, netDir, fmt.Sprintf("gpu%d", i), true, "up", "200000", true)
		}

		got := detectNICSpeedMbpsFromSysfs(netDir)
		if got != 200_000 {
			t.Fatalf("detectNICSpeedMbpsFromSysfs across primary + 8 TCPXO NICs = %d Mbps, want 200000 (max, not sum)", got)
		}
	})

	t.Run("SysfsUnreadableOrNegativeOneSpeedFallback", func(t *testing.T) {
		base := t.TempDir()
		netDir := filepath.Join(base, "virtio_unknown_speed")
		if err := os.MkdirAll(netDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeMockSysfsNIC(t, netDir, "ens4", true, "up", "-1", true)

		if got := detectNICSpeedMbpsFromSysfs(netDir); got != 0 {
			t.Fatalf("expected 0 Mbps fallback for speed=-1, got %d", got)
		}
		if got := detectNICSpeedMbpsFromSysfs(filepath.Join(base, "does_not_exist")); got != 0 {
			t.Fatalf("expected 0 Mbps fallback for missing sysfs dir, got %d", got)
		}
	})

	t.Run("ChunkSizeAndConcurrencyMatrixAndNewClientEnvOverrides", func(t *testing.T) {
		const (
			gib = int64(1024 * 1024 * 1024)
			tib = 1024 * gib
			mib = int64(1024 * 1024)
		)

		matrix := []struct {
			name        string
			ram         int64
			cpus        int
			nicMbps     int
			envChunkMiB string
			wantChunk   int64
			wantUp      int
			wantDL      int
		}{
			{
				name:      "unreadable_nic_small_ram_fallback_unchanged",
				ram:       16 * gib,
				cpus:      4,
				nicMbps:   0,
				wantChunk: 64 * mib,
				wantUp:    DefaultConcurrency,
				wantDL:    DefaultDownloadConcurrency,
			},
			{
				name:      "unreadable_nic_1tib_ram_fallback_unchanged",
				ram:       1800 * gib,
				cpus:      208,
				nicMbps:   0,
				wantChunk: 64 * mib,
				wantUp:    352,
				wantDL:    224,
			},
			{
				name:      "sub_10gbps_4cpu_clamps_to_24_32",
				ram:       16 * gib,
				cpus:      4,
				nicMbps:   4_000,
				wantChunk: 64 * mib,
				wantUp:    24,
				wantDL:    32,
			},
			{
				name:      "g2_standard_4_10gbps_default_64mib_chunk",
				ram:       16 * gib,
				cpus:      4,
				nicMbps:   10_000,
				wantChunk: 64 * mib,
				wantUp:    64,
				wantDL:    64,
			},
			{
				name:        "g2_standard_4_10gbps_opt_in_nic_chunk_autotune",
				ram:         16 * gib,
				cpus:        4,
				nicMbps:     10_000,
				envChunkMiB: "0",
				wantChunk:   32 * mib,
				wantUp:      64,
				wantDL:      64,
			},
			{
				name:      "g2_standard_8_16gbps_restores_64_upload_floor",
				ram:       32 * gib,
				cpus:      8,
				nicMbps:   16_000,
				wantChunk: 64 * mib,
				wantUp:    64,
				wantDL:    64,
			},
			{
				name:      "g2_standard_12_32gbps_restores_96_upload_floor",
				ram:       48 * gib,
				cpus:      12,
				nicMbps:   32_000,
				wantChunk: 64 * mib,
				wantUp:    96,
				wantDL:    96,
			},
			{
				name:        "medium_ram_slow_25gbps_nic_opt_in_autotune",
				ram:         96 * gib,
				cpus:        8,
				nicMbps:     25_000,
				envChunkMiB: "0",
				wantChunk:   32 * mib,
				wantUp:      64,
				wantDL:      64,
			},
			{
				name:      "g2_standard_32_32gbps",
				ram:       128 * gib,
				cpus:      32,
				nicMbps:   32_000,
				wantChunk: 64 * mib,
				wantUp:    96,
				wantDL:    96,
			},
			{
				name:      "g2_standard_96_32gbps_preserves_256gib_tier",
				ram:       384 * gib,
				cpus:      96,
				nicMbps:   32_000,
				wantChunk: 64 * mib,
				wantUp:    96,
				wantDL:    128,
			},
			{
				name:        "a3_highgpu_100gbps_opt_in_autotune_keeps_64mib",
				ram:         1800 * gib,
				cpus:        208,
				nicMbps:     100_000,
				envChunkMiB: "0",
				wantChunk:   64 * mib,
				wantUp:      352,
				wantDL:      224,
			},
			{
				name:      "a3_megagpu_200gbps_208cpu_scales_to_384_256",
				ram:       1800 * gib,
				cpus:      208,
				nicMbps:   200_000,
				wantChunk: 64 * mib,
				wantUp:    384,
				wantDL:    256,
			},
		}

		origProbe := hostAutotuneProbeFn
		t.Cleanup(func() { hostAutotuneProbeFn = origProbe })

		for _, tc := range matrix {
			t.Run(tc.name, func(t *testing.T) {
				t.Setenv("GCS_UPLOAD_CONCURRENCY", "")
				t.Setenv("GCS_CONCURRENCY", "")
				t.Setenv("GCS_DOWNLOAD_CONCURRENCY", "")
				t.Setenv("GCS_CHUNK_SIZE_MIB", tc.envChunkMiB)

				hostAutotuneProbeFn = func() (int64, int, int, bool) {
					return tc.ram, tc.cpus, tc.nicMbps, true
				}
				c := NewClient("autotune-test-bkt", "hibernaut")
				if c.ChunkSize != tc.wantChunk {
					t.Fatalf("ChunkSize = %d, want %d", c.ChunkSize, tc.wantChunk)
				}
				if c.Concurrency != tc.wantUp || c.DownloadConcurrency != tc.wantDL {
					t.Fatalf("Concurrency/DownloadConcurrency = %d/%d, want %d/%d",
						c.Concurrency, c.DownloadConcurrency, tc.wantUp, tc.wantDL)
				}
			})
		}

		// Verify explicit env vars always win over NIC/CPU autotuning.
		hostAutotuneProbeFn = func() (int64, int, int, bool) {
			return 16 * gib, 4, 10_000, true
		}
		t.Setenv("GCS_UPLOAD_CONCURRENCY", "111")
		t.Setenv("GCS_DOWNLOAD_CONCURRENCY", "144")
		t.Setenv("GCS_CHUNK_SIZE_MIB", "128")
		cOverride := NewClient("autotune-test-bkt", "hibernaut")
		if cOverride.Concurrency != 111 || cOverride.DownloadConcurrency != 144 || cOverride.ChunkSize != 128*mib {
			t.Fatalf("env overrides ignored: got up=%d dl=%d chunk=%d",
				cOverride.Concurrency, cOverride.DownloadConcurrency, cOverride.ChunkSize)
		}
	})
}
