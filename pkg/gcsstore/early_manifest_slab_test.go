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
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

type captureLogSink struct {
	mu      sync.Mutex
	entries []string
}

func (s *captureLogSink) Init(logr.RuntimeInfo) {}
func (s *captureLogSink) Enabled(int) bool      { return true }
func (s *captureLogSink) Info(_ int, msg string, keysAndValues ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, fmt.Sprintf("%s %v", msg, keysAndValues))
}
func (s *captureLogSink) Error(err error, msg string, keysAndValues ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, fmt.Sprintf("ERR %v %s %v", err, msg, keysAndValues))
}
func (s *captureLogSink) WithValues(...any) logr.LogSink { return s }
func (s *captureLogSink) WithName(string) logr.LogSink   { return s }

func (s *captureLogSink) Joined() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.entries, "\n")
}

func TestSignedEarlyManifestLiveTailAndFinishIsolation(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "track-hmac-token")
	ctx := context.Background()
	f := newFaultInjectingGCSServer(t)

	hmacKey := []byte("test-idx-secret-hmac-key-32bytes")
	const chunkSize = 256 * 1024

	newSignedClient := func() *Client {
		base := NewClient("rt3-bkt", "hibernaut")
		base.NamespaceIsolation = true
		base.BaseURL = f.srv.URL
		base.ChunkSize = chunkSize
		base.RequireSignedManifests = true
		base.SetManifestHMACKey(hmacKey, true)
		base.LiveTailEnabled = true
		base.LiveTailMinLagChunks = 0
		return base.WithNamespace("ml-prod")
	}

	t.Run("a_LiveTailAndPreflightSucceedMidCaptureWithSignedEarlyManifest", func(t *testing.T) {
		writer := newSignedClient()
		reader := newSignedClient()

		snapID := "01aa-rt3-midcapture"
		srcBase := t.TempDir()
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
			t.Fatal(err)
		}

		earlyManifest := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\nphase: pre-criu\n")
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), earlyManifest, 0o644); err != nil {
			t.Fatal(err)
		}

		sess, err := writer.StartPipelinedUpload(ctx, srcBase, snapID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Abort()
		if err := sess.UploadEarlyManifest(ctx, earlyManifest); err != nil {
			t.Fatalf("UploadEarlyManifest failed: %v", err)
		}
		sess.StartSidecarStreaming(finalDir)

		// Verify final files/manifest.yaml does NOT exist yet, only .early + .early.hmac.
		prefix := writer.objectPrefix(snapID, "trainer")
		if _, notFound, err := reader.downloadOptionalBytesWithRetry(ctx, prefix+"/files/manifest.yaml"); err != nil || !notFound {
			t.Fatalf("expected final files/manifest.yaml to be absent mid-capture (notFound=%v, err=%v)", notFound, err)
		}

		gotEarly, err := reader.DownloadManifestBytes(ctx, snapID, "trainer")
		if err != nil {
			t.Fatalf("DownloadManifestBytes mid-capture via manifest.yaml.early failed: %v", err)
		}
		if !bytes.Equal(gotEarly, earlyManifest) {
			t.Fatalf("early manifest mismatch: got %q, want %q", string(gotEarly), string(earlyManifest))
		}

		carrierData := bytes.Repeat([]byte("GPUWEIGHT"), chunkSize*2/9+1)[:chunkSize*2]
		carrierPath := filepath.Join(finalDir, "carriers", "cuinterpose-carrier-901.bin")
		if err := os.WriteFile(carrierPath, carrierData, 0o600); err != nil {
			t.Fatal(err)
		}
		var wm [8]byte
		binary.LittleEndian.PutUint64(wm[:], uint64(len(carrierData)))
		if err := os.WriteFile(carrierPath+".wm", wm[:], 0o600); err != nil {
			t.Fatal(err)
		}

		dstBase := t.TempDir()
		dstDir, err := nsmount.ResolveArtifactPath(dstBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		tailedCarrier := filepath.Join(dstDir+".tailing", "carriers", "cuinterpose-carrier-901.bin")

		reader.EnsureLiveTail(ctx, dstBase, snapID, "trainer", logr.Discard())
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if fi, stErr := os.Stat(tailedCarrier); stErr == nil && fi.Size() >= int64(len(carrierData)) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		reader.stopLiveTailForPromotion(snapID, "trainer")

		fi, err := os.Stat(tailedCarrier)
		if err != nil || fi.Size() != int64(len(carrierData)) {
			t.Fatalf("expected LiveTail to stage %d carrier bytes with signed manifest.yaml.early, stat err=%v", len(carrierData), err)
		}
	})

	t.Run("b_TamperedOrUnsignedEarlyManifestRejectedWhenSignedRequired", func(t *testing.T) {
		writer := newSignedClient()
		reader := newSignedClient()

		snapID := "02bb-rt3-tampered"
		earlyManifest := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\n")
		if err := writer.UploadEarlyManifest(ctx, snapID, "trainer", earlyManifest); err != nil {
			t.Fatalf("UploadEarlyManifest failed: %v", err)
		}

		prefix := writer.objectPrefix(snapID, "trainer")
		chunkPayload := bytes.Repeat([]byte("CHUNKDATA"), chunkSize/9+1)[:chunkSize]
		f.seedObject("rt3-bkt", prefix+"/chunks/carriers/cuinterpose-carrier-1.bin.part.0000", chunkPayload)
		f.seedObject("rt3-bkt", prefix+"/chunks/carriers/cuinterpose-carrier-1.bin.part.0001", chunkPayload)

		// Tamper with files/manifest.yaml.early in GCS while keeping .early.hmac from original payload.
		f.seedObject("rt3-bkt", prefix+"/files/manifest.yaml.early",
			[]byte("artifact:\n  contentUID: "+snapID+"\n  containerName: attacker\n"))

		if _, err := reader.DownloadManifestBytes(ctx, snapID, "trainer"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "hmac") {
			t.Fatalf("expected DownloadManifestBytes to reject tampered manifest.yaml.early, got %v", err)
		}

		dstBase := t.TempDir()
		dstDir, err := nsmount.ResolveArtifactPath(dstBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		tailDir := dstDir + ".tailing"
		reader.EnsureLiveTail(ctx, dstBase, snapID, "trainer", logr.Discard())

		// LiveTail must abort on tampered manifest.yaml.early and remove .tailing.
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if _, stErr := os.Stat(tailDir); os.IsNotExist(stErr) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		reader.stopLiveTailForPromotion(snapID, "trainer")
		if _, stErr := os.Stat(tailDir); !os.IsNotExist(stErr) {
			t.Fatalf("expected LiveTail to abort and remove %s on tampered manifest.yaml.early, stat err=%v", tailDir, stErr)
		}
	})

	t.Run("c_FinishWritesFinalManifestWithoutRacingConcurrentEarlyReaders", func(t *testing.T) {
		writer := newSignedClient()
		reader := newSignedClient()

		snapID := "03cc-rt3-concurrent-finish"
		srcBase := t.TempDir()
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(finalDir, 0o755); err != nil {
			t.Fatal(err)
		}

		earlyBytes := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\nstage: early\n")
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), earlyBytes, 0o644); err != nil {
			t.Fatal(err)
		}

		sess, err := writer.StartPipelinedUpload(ctx, srcBase, snapID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		if err := sess.UploadEarlyManifest(ctx, earlyBytes); err != nil {
			sess.Abort()
			t.Fatalf("UploadEarlyManifest failed: %v", err)
		}

		// Simulate post-CRIU rewrite of local manifest.yaml (adding lsmLabels) right before Finish().
		finalBytes := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\nstage: final\nlsmLabels:\n  process: unconfined\n")
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), finalBytes, 0o644); err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), bytes.Repeat([]byte("P"), 4096), 0o644); err != nil {
			sess.Abort()
			t.Fatal(err)
		}

		stopReaders := make(chan struct{})
		var readerWG sync.WaitGroup
		var readErr atomic.Pointer[error]
		var totalReads atomic.Int64

		for r := 0; r < 8; r++ {
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				for {
					select {
					case <-stopReaders:
						return
					default:
					}
					got, dErr := reader.DownloadManifestBytes(ctx, snapID, "trainer")
					if dErr != nil {
						cp := dErr
						readErr.CompareAndSwap(nil, &cp)
						return
					}
					if !bytes.Equal(got, earlyBytes) && !bytes.Equal(got, finalBytes) {
						cp := fmt.Errorf("torn manifest read: %q", string(got))
						readErr.CompareAndSwap(nil, &cp)
						return
					}
					totalReads.Add(1)
				}
			}()
		}

		for totalReads.Load() < 16 && readErr.Load() == nil {
			time.Sleep(2 * time.Millisecond)
		}

		if _, err := sess.Finish(ctx); err != nil {
			close(stopReaders)
			readerWG.Wait()
			t.Fatalf("Finish() failed: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
		close(stopReaders)
		readerWG.Wait()

		if ep := readErr.Load(); ep != nil {
			t.Fatalf("concurrent DownloadManifestBytes failed during Finish() transition: %v", *ep)
		}

		// Committed restore must return authoritative final manifest.yaml and reject tampered final manifest.yaml
		// even though valid files/manifest.yaml.early still exists in GCS.
		gotCommitted, err := reader.DownloadManifestBytes(ctx, snapID, "trainer")
		if err != nil {
			t.Fatalf("post-Finish DownloadManifestBytes failed: %v", err)
		}
		if !bytes.Equal(gotCommitted, finalBytes) {
			t.Fatalf("expected committed DownloadManifestBytes to return finalBytes, got %q", string(gotCommitted))
		}

		prefix := writer.objectPrefix(snapID, "trainer")
		f.seedObject("rt3-bkt", prefix+"/files/manifest.yaml", []byte("tampered-final-manifest\n"))
		if _, err := reader.DownloadManifestBytes(ctx, snapID, "trainer"); err == nil {
			t.Fatal("expected committed DownloadManifestBytes to reject tampered final files/manifest.yaml")
		}
	})

	t.Run("d_RequireSignedManifestsRefusesUnindexedChunksWithoutEarlyManifestAndAbortsOnDisappearance", func(t *testing.T) {
		writer := newSignedClient()
		reader := newSignedClient()

		snapID := "04dd-rt3-missing-and-disappearing-early"
		prefix := writer.objectPrefix(snapID, "trainer")
		chunkPayload := bytes.Repeat([]byte("RAWCHUNK"), chunkSize/8)
		f.seedObject("rt3-bkt", prefix+"/chunks/carriers/cuinterpose-carrier-7.bin.part.0000", chunkPayload)
		f.seedObject("rt3-bkt", prefix+"/chunks/carriers/cuinterpose-carrier-7.bin.part.0001", chunkPayload)

		dstBase := t.TempDir()
		dstDir, err := nsmount.ResolveArtifactPath(dstBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		tailDir := dstDir + ".tailing"
		tailedFile := filepath.Join(tailDir, "carriers", "cuinterpose-carrier-7.bin")

		// 1. Without files/manifest.yaml.early (+ .hmac), RequireSignedManifests MUST NOT stage chunks.
		reader.EnsureLiveTail(ctx, dstBase, snapID, "trainer", logr.Discard())
		time.Sleep(150 * time.Millisecond)
		if _, stErr := os.Stat(tailedFile); !os.IsNotExist(stErr) {
			reader.AbortLiveTail(dstBase, snapID, "trainer", logr.Discard())
			t.Fatalf("expected zero chunks staged into .tailing while manifest.yaml.early is absent, got stat err=%v", stErr)
		}

		// 2. Once signed manifest.yaml.early arrives, chunks are staged into .tailing.
		earlyManifest := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\n")
		if err := writer.UploadEarlyManifest(ctx, snapID, "trainer", earlyManifest); err != nil {
			reader.AbortLiveTail(dstBase, snapID, "trainer", logr.Discard())
			t.Fatalf("UploadEarlyManifest failed: %v", err)
		}
		stageDeadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(stageDeadline) {
			if fi, stErr := os.Stat(tailedFile); stErr == nil && fi.Size() >= int64(2*chunkSize) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if fi, stErr := os.Stat(tailedFile); stErr != nil || fi.Size() != int64(2*chunkSize) {
			reader.AbortLiveTail(dstBase, snapID, "trainer", logr.Discard())
			t.Fatalf("expected 2 chunks staged after signed manifest.yaml.early arrived, fi=%v err=%v", fi, stErr)
		}

		// 3. If manifest.yaml.early disappears while !committed after verifiedEarlyTag was set,
		//    LiveTail must abort immediately and clean/remove .tailing!
		f.mu.Lock()
		delete(f.buckets["rt3-bkt"], prefix+"/files/manifest.yaml.early")
		delete(f.buckets["rt3-bkt"], prefix+"/files/manifest.yaml.early.hmac")
		f.mu.Unlock()

		cleanDeadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(cleanDeadline) {
			if _, stErr := os.Stat(tailDir); os.IsNotExist(stErr) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		reader.stopLiveTailForPromotion(snapID, "trainer")
		if _, stErr := os.Stat(tailDir); !os.IsNotExist(stErr) {
			t.Fatalf("expected .tailing directory %s removed when verified early manifest disappeared, stat err=%v", tailDir, stErr)
		}
	})
}

func TestWorkerFloorOptInChunkAutotuneAndMaxInflight(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "stream-perf-token")
	origProbe := hostAutotuneProbeFn
	resetSharedNodeUploadWorkerSemForTest()
	t.Cleanup(func() {
		hostAutotuneProbeFn = origProbe
		resetSharedNodeUploadWorkerSemForTest()
	})

	const (
		gib = int64(1024 * 1024 * 1024)
		mib = int64(1024 * 1024)
	)

	// 1. < 64 GiB RAM VMs on >= 10 Gbps, >= 16 Gbps, and >= 32 Gbps NICs retain the 64 / 96 worker floor.
	t.Setenv("GCS_UPLOAD_CONCURRENCY", "")
	t.Setenv("GCS_CONCURRENCY", "")
	t.Setenv("GCS_DOWNLOAD_CONCURRENCY", "")
	t.Setenv("GCS_CHUNK_SIZE_MIB", "")

	hostAutotuneProbeFn = func() (int64, int, int, bool) {
		return 16 * gib, 4, 10_000, true // g2-standard-4 with real 10 Gbps GCE NIC
	}
	c10 := NewClient("perf08a-bkt", "hibernaut")
	if c10.Concurrency != 64 || c10.DownloadConcurrency != 64 {
		t.Fatalf("expected 64/64 upload/download workers on g2-standard-4 (16 GiB RAM, 4 vCPU, 10 Gbps NIC), got %d/%d",
			c10.Concurrency, c10.DownloadConcurrency)
	}
	if c10.ChunkSize != DefaultChunkSize {
		t.Fatalf("expected DefaultChunkSize (64 MiB) when GCS_CHUNK_SIZE_MIB unset, got %d", c10.ChunkSize)
	}

	hostAutotuneProbeFn = func() (int64, int, int, bool) {
		return 32 * gib, 8, 16_000, true // g2-standard-8 with 16 Gbps NIC
	}
	c16 := NewClient("perf08a-bkt", "hibernaut")
	if c16.Concurrency != 64 || c16.DownloadConcurrency != 64 {
		t.Fatalf("expected 64/64 upload/download workers on g2-standard-8 (32 GiB RAM, 8 vCPU, 16 Gbps NIC), got %d/%d",
			c16.Concurrency, c16.DownloadConcurrency)
	}

	hostAutotuneProbeFn = func() (int64, int, int, bool) {
		return 48 * gib, 12, 32_000, true // g2-standard-12 with 32 Gbps NIC
	}
	c32 := NewClient("perf08a-bkt", "hibernaut")
	if c32.Concurrency != 96 || c32.DownloadConcurrency != 96 {
		t.Fatalf("expected 96/96 workers on 48 GiB RAM / 32 Gbps NIC VM, got %d/%d",
			c32.Concurrency, c32.DownloadConcurrency)
	}

	// Verify ActiveNodeUploaderReserveMiB reflects the active node compByteLimiter tier and narrower env override.
	prevBudget := NodeMemoryBudgetBytes()
	t.Cleanup(func() { SetNodeMemoryBudgetBytes(prevBudget) })
	t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "")
	SetNodeMemoryBudgetBytes(5 * gib)
	if got := ActiveNodeUploaderReserveMiB(); got != 2048 {
		t.Fatalf("ActiveNodeUploaderReserveMiB(5 GiB) = %d, want 2048", got)
	}
	SetNodeMemoryBudgetBytes(9 * gib)
	if got := ActiveNodeUploaderReserveMiB(); got != 3686 {
		t.Fatalf("ActiveNodeUploaderReserveMiB(9 GiB) = %d, want 3686", got)
	}
	SetNodeMemoryBudgetBytes(50 * gib)
	if got := ActiveNodeUploaderReserveMiB(); got != 20480 {
		t.Fatalf("ActiveNodeUploaderReserveMiB(50 GiB) = %d, want 20480", got)
	}
	t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "512")
	if got := ActiveNodeUploaderReserveMiB(); got != 512 {
		t.Fatalf("ActiveNodeUploaderReserveMiB with narrower GCS_MAX_COMPRESSED_INFLIGHT_MIB=512 = %d, want 512", got)
	}
	t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "")

	// 2. GCS_CHUNK_SIZE_MIB=64 keeps 64 MiB; GCS_CHUNK_SIZE_MIB=0 opts into NIC-based autotune (32 MiB on <= 50 Gbps, 64 MiB on > 50 Gbps).
	t.Setenv("GCS_CHUNK_SIZE_MIB", "64")
	cExplicit64 := NewClient("perf08a-bkt", "hibernaut")
	if cExplicit64.ChunkSize != 64*mib {
		t.Fatalf("expected 64 MiB chunk size with GCS_CHUNK_SIZE_MIB=64, got %d", cExplicit64.ChunkSize)
	}

	t.Setenv("GCS_CHUNK_SIZE_MIB", "0")
	cAuto32 := NewClient("perf08a-bkt", "hibernaut")
	if cAuto32.ChunkSize != 32*mib {
		t.Fatalf("expected 32 MiB opt-in autotuned chunk size on 32 Gbps NIC with GCS_CHUNK_SIZE_MIB=0, got %d", cAuto32.ChunkSize)
	}

	hostAutotuneProbeFn = func() (int64, int, int, bool) {
		return 1800 * gib, 208, 100_000, true
	}
	cAuto100 := NewClient("perf08a-bkt", "hibernaut")
	if cAuto100.ChunkSize != 64*mib {
		t.Fatalf("expected 64 MiB opt-in autotuned chunk size on 100 Gbps NIC with GCS_CHUNK_SIZE_MIB=0, got %d", cAuto100.ChunkSize)
	}

	// 3. Explicit GCS_UPLOAD_CONCURRENCY > 0 overrides autotuning, StartPipelinedUpload logs NIC/worker/chunk settings,
	//    and MaxInflightUploadBytes() is exposed on both Client and PipelinedUploadSession.
	t.Setenv("GCS_UPLOAD_CONCURRENCY", "72")
	t.Setenv("GCS_CHUNK_SIZE_MIB", "")
	t.Setenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB", "256")
	hostAutotuneProbeFn = func() (int64, int, int, bool) {
		return 32 * gib, 8, 16_000, true
	}
	f := newFaultInjectingGCSServer(t)
	cExp := NewClient("perf08a-bkt", "hibernaut")
	cExp.BaseURL = f.srv.URL
	if cExp.Concurrency != 72 {
		t.Fatalf("expected GCS_UPLOAD_CONCURRENCY=72 to win, got %d", cExp.Concurrency)
	}
	if cExp.MaxInflightUploadBytes() != 256*mib {
		t.Fatalf("Client.MaxInflightUploadBytes() = %d, want %d", cExp.MaxInflightUploadBytes(), 256*mib)
	}

	sink := &captureLogSink{}
	logger := logr.New(sink)
	sess, err := cExp.StartPipelinedUpload(context.Background(), t.TempDir(), "01aa-log-check", "trainer", logger)
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}
	defer sess.Abort()

	if sess.MaxInflightUploadBytes() != 256*mib {
		t.Fatalf("Session.MaxInflightUploadBytes() = %d, want %d", sess.MaxInflightUploadBytes(), 256*mib)
	}
	logs := sink.Joined()
	for _, wantSubstr := range []string{"nic_speed_mbps", "16000", "upload_workers", "72", "chunk_size_mib", "64"} {
		if !strings.Contains(logs, wantSubstr) {
			t.Fatalf("expected StartPipelinedUpload log to contain %q, got:\n%s", wantSubstr, logs)
		}
	}
}

func TestCompByteLimiterAccountsSlabCapacityAndSlabFenceRaceStress(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "slab-reuse-token")
	resetSharedDefaultCompLimiterForTest()
	t.Cleanup(resetSharedDefaultCompLimiterForTest)
	ctx := context.Background()
	f := newFaultInjectingGCSServer(t)

	// 1. Verify compByteLimiter charges full allocated backing slice capacity cap(slab) (8 MiB)
	//    rather than compressed byte length (~a few KiB) on both Path 1 and Path 2.
	const chunkSize = 512 * 1024
	client := NewClient("slab-bkt", "hibernaut")
	client.BaseURL = f.srv.URL
	client.ChunkSize = chunkSize
	client.ChunkCompressionEnabled = true
	client.MaxCompressedInflightBytes = 32 * 1024 * 1024 // 32 MiB >= 8 MiB slab class

	baseDir := t.TempDir()
	sess, err := client.StartPipelinedUpload(ctx, baseDir, "01aa-slab-cap", "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Abort()

	compressible := bytes.Repeat([]byte("ABCD1234EFGH5678"), chunkSize/16)
	_, _, enc, storedSz, err := sess.uploadTaskWithAdaptiveEncoding(ctx, uploadTask{
		relPath:    "pages-1.img",
		objectName: sess.basePrefix + "/chunks/pages-1.img.part.0000",
		length:     chunkSize,
		chunked:    true,
		memBuf:     bytes.Clone(compressible),
	})
	if err != nil || enc != ChunkEncodingZstd {
		t.Fatalf("Path 1 zstd upload failed: err=%v enc=%q", err, enc)
	}
	if storedSz >= compressedSlab8MiB/4 {
		t.Fatalf("expected small compressed payload << 8 MiB, got %d", storedSz)
	}
	if peak := sess.PeakCompressedInflightBytes(); peak < compressedSlab8MiB {
		t.Fatalf("expected compByteLimiter to account cap(slab) >= %d bytes, got peak=%d (storedSz=%d)",
			compressedSlab8MiB, peak, storedSz)
	}

	// 2. High-concurrency go test -race stress test on slabFence & pooled slab reuse.
	t.Run("SlabFenceHighConcurrencyRaceStress", func(t *testing.T) {
		defer runtime.GC()
		for _, classLen := range []int{4096, compressedSlab8MiB + 128, compressedSlab16MiB + 256, compressedSlab32MiB + 512} {
			buf, fence := acquireCompressedBufWithBudget(classLen, 256*1024*1024)
			buf[0] = 0x5a
			buf[len(buf)-1] = 0xa5
			if !fence.Release() || fence.Release() || !fence.Released() {
				t.Fatalf("unexpected single-thread slabFence lifecycle for classLen=%d", classLen)
			}
		}

		sizes := []int{
			4096,
			64 * 1024,
			compressedSlab8MiB,
			compressedSlab8MiB + 128,
		}
		const workers = 32
		const iters = 32

		beforeReturns := compressedSlabReturns.Load()
		var expectedReturns atomic.Int64
		var wg sync.WaitGroup

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					reqLen := sizes[(workerID*7+i)%len(sizes)]
					buf, fence := acquireCompressedBufWithBudget(reqLen, 256*1024*1024)
					if fence.Released() {
						t.Errorf("freshly acquired slabFence already marked Released()")
						return
					}
					stamp := byte((workerID*31 + i*17 + 1) & 0xff)
					buf[0] = stamp
					buf[len(buf)/2] = ^stamp
					buf[len(buf)-1] = stamp ^ 0x3c
					if buf[0] != stamp || buf[len(buf)/2] != ^stamp || buf[len(buf)-1] != (stamp^0x3c) {
						t.Errorf("concurrent slab data corruption on worker %d iter %d", workerID, i)
						return
					}

					// Race multiple goroutines calling fence.Release() simultaneously; exactly one may win.
					var winCount atomic.Int32
					var relWG sync.WaitGroup
					for r := 0; r < 4; r++ {
						relWG.Add(1)
						go func() {
							defer relWG.Done()
							if fence.Release() {
								winCount.Add(1)
							}
						}()
					}
					relWG.Wait()
					if gotWins := winCount.Load(); gotWins != 1 {
						t.Errorf("expected exactly 1 winning fence.Release(), got %d", gotWins)
						return
					}
					if !fence.Released() {
						t.Errorf("expected fence.Released() == true after Release()")
						return
					}
					expectedReturns.Add(1)
				}
			}(w)
		}
		wg.Wait()

		if gotDelta := compressedSlabReturns.Load() - beforeReturns; gotDelta != expectedReturns.Load() {
			t.Fatalf("compressedSlabReturns delta = %d, want %d", gotDelta, expectedReturns.Load())
		}
	})
}

func TestReserveStagingBytesLocalSSDNoRamOvercharge(t *testing.T) {
	origStatfs := statfsStagingFn
	t.Cleanup(func() { statfsStagingFn = origStatfs })

	ssdDir := filepath.Join(t.TempDir(), "local-ssd")
	if err := os.MkdirAll(ssdDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Simulate a 375 GiB ext4 NVMe Local SSD (!isTmpfs).
	statfsStagingFn = func(_ string, buf *unix.Statfs_t) error {
		*buf = unix.Statfs_t{
			Type:   0xef53, // EXT4_SUPER_MAGIC
			Bsize:  4096,
			Blocks: (375 * 1024 * 1024 * 1024) / 4096,
			Bavail: (350 * 1024 * 1024 * 1024) / 4096,
			Fsid:   unix.Fsid{Val: [2]int32{0x1122, 0x3344}},
		}
		return nil
	}

	// Host has 48 GiB MemTotal, 10 GiB MemAvailable (ramReserve = min(4 GiB, 2.4 GiB) = 2.4 GiB).
	memFileOK := filepath.Join(t.TempDir(), "meminfo-ssd-ok")
	if err := os.WriteFile(memFileOK, []byte(
		"MemTotal:       50331648 kB\nMemAvailable:   10485760 kB\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	// Reserving 30 GiB on Local SSD must SUCCEED even though 30 GiB > 10 GiB MemAvailable,
	// and must NOT add 30 GiB to ReservedUnwrittenTmpfsBytes().
	const thirtyGiB = int64(30) * 1024 * 1024 * 1024
	res, err := ReserveStagingBytes(ssdDir, memFileOK, thirtyGiB, false)
	if err != nil {
		t.Fatalf("expected 30 GiB Local-SSD staging reservation to succeed with 10 GiB MemAvailable, got %v", err)
	}
	defer res.Release()

	if gotTmpfs := ReservedUnwrittenTmpfsBytes(); gotTmpfs != 0 {
		t.Fatalf("expected 0 bytes charged to ReservedUnwrittenTmpfsBytes for Local SSD, got %d", gotTmpfs)
	}
	if gotFS := ReservedUnwrittenStagingBytes(ssdDir); gotFS != thirtyGiB {
		t.Fatalf("expected %d bytes tracked on Local SSD filesystem, got %d", thirtyGiB, gotFS)
	}
	res.Release()

	// If host MemAvailable drops below ramReserve (1 GiB < 2.4 GiB), Local-SSD check still guards host RAM reserve.
	memFileLow := filepath.Join(t.TempDir(), "meminfo-ssd-low")
	if err := os.WriteFile(memFileLow, []byte(
		"MemTotal:       50331648 kB\nMemAvailable:   1048576 kB\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReserveStagingBytes(ssdDir, memFileLow, thirtyGiB, false); err == nil {
		t.Fatal("expected ReserveStagingBytes on Local SSD to fail when host MemAvailable < ramReserve")
	}
}

func TestPodCgroupCouplingInShouldPunchSidecarChunk(t *testing.T) {
	// 1. Node-level no-deadlock invariant: MaxCarrierNodeHeadroomReserveBytes (68 GiB ceiling; 16-22 GiB default) << DefaultSkipSidecarHolePunchMinAvailBytes (256 GiB).
	if MaxCarrierNodeHeadroomReserveBytes != int64(68*1024*1024*1024) {
		t.Fatalf("MaxCarrierNodeHeadroomReserveBytes = %d, want 68 GiB", MaxCarrierNodeHeadroomReserveBytes)
	}
	if MaxCarrierNodeHeadroomReserveBytes >= DefaultSkipSidecarHolePunchMinAvailBytes {
		t.Fatalf("deadlock invariant violated: MaxCarrierNodeHeadroomReserveBytes (%d) >= DefaultSkipSidecarHolePunchMinAvailBytes (%d)",
			MaxCarrierNodeHeadroomReserveBytes, DefaultSkipSidecarHolePunchMinAvailBytes)
	}

	// 2. Simulated 512 GiB MemAvailable host + 1 TiB tmpfs (768 GiB free):
	//    - memory.max = "max" -> shouldPunchSidecarChunk() == false
	//    - memory.max = 24 GiB, memory.current = 10 GiB -> shouldPunchSidecarChunk() == true!
	t.Setenv("GCE_ACCESS_TOKEN", "cgroup-limit-token")
	origStatfs := statfsStagingFn
	t.Cleanup(func() { statfsStagingFn = origStatfs })

	statfsStagingFn = func(_ string, buf *unix.Statfs_t) error {
		*buf = unix.Statfs_t{
			Type:   unix.TMPFS_MAGIC,
			Bsize:  4096,
			Blocks: (1024 * 1024 * 1024 * 1024) / 4096, // 1 TiB tmpfs
			Bavail: (768 * 1024 * 1024 * 1024) / 4096,  // 768 GiB free
		}
		return nil
	}

	meminfo512GiB := filepath.Join(t.TempDir(), "meminfo-512g")
	// 680 GiB MemTotal, 512 GiB MemAvailable (536,870,912 kB).
	if err := os.WriteFile(meminfo512GiB, []byte(
		"MemTotal:       713031680 kB\nMemAvailable:   536870912 kB\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	f := newFaultInjectingGCSServer(t)
	c := NewClient("cg-bkt", "hibernaut")
	c.BaseURL = f.srv.URL
	c.ProcMeminfoPath = meminfo512GiB
	c.SidecarHolePunchEnabled = true

	sess, err := c.StartPipelinedUpload(context.Background(), t.TempDir(), "01aa-cg-punch", "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Abort()

	cgUnlimited := filepath.Join(t.TempDir(), "cgroup-unlimited")
	if err := os.MkdirAll(cgUnlimited, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(cgUnlimited, "memory.max"), []byte("max\n"), 0o644)
	_ = os.WriteFile(filepath.Join(cgUnlimited, "memory.current"), []byte("10737418240\n"), 0o644)

	sess.SetTargetCgroupPaths(cgUnlimited)
	if sess.shouldPunchSidecarChunk() {
		t.Fatal("expected shouldPunchSidecarChunk() == false on 512 GiB MemAvailable host when pod memory.max == \"max\"")
	}

	cgFinite24GiB := filepath.Join(t.TempDir(), "cgroup-24gib")
	if err := os.MkdirAll(cgFinite24GiB, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(cgFinite24GiB, "memory.max"), []byte("25769803776\n"), 0o644)     // 24 GiB
	_ = os.WriteFile(filepath.Join(cgFinite24GiB, "memory.current"), []byte("10737418240\n"), 0o644) // 10 GiB

	sess.SetTargetCgroupPaths(cgUnlimited, cgFinite24GiB)
	if !sess.shouldPunchSidecarChunk() {
		t.Fatal("expected shouldPunchSidecarChunk() == true on 512 GiB MemAvailable host when pod cgroup has memory.max=24GiB, memory.current=10GiB")
	}
}
