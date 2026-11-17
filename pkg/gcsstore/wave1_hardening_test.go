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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/go-logr/logr"
	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestWave1NewBug01CarrierUploadInvariants(t *testing.T) {
	ctx := context.Background()

	t.Run("scanOnce_finalDir_fallback", func(t *testing.T) {
		srv, backend := newFakeGCSServer(t)
		chunkSize := int64(128 * 1024)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)
		client.ChunkCompressionEnabled = false

		srcBase := t.TempDir()
		uid := newTestShardedSnapshotID("w1-finaldir-fallback", time.Now())
		containerName := "trainer"
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
		if err != nil {
			t.Fatal(err)
		}
		stagingDir := filepath.Join(filepath.Dir(finalDir), ".tmp", "tx-fallback-1")
		if err := os.MkdirAll(filepath.Join(stagingDir, "carriers"), 0o755); err != nil {
			t.Fatal(err)
		}

		sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, containerName, logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sess.StartSidecarStreaming(stagingDir)

		// Rename stagingDir -> finalDir BEFORE writing any committed .wm carrier chunks,
		// so stagingDir/carriers returns ENOENT and scanOnce must fall back to finalDir/carriers.
		if err := os.MkdirAll(filepath.Dir(finalDir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(stagingDir, finalDir); err != nil {
			t.Fatal(err)
		}

		carrierData := makeIncompressibleBlock(int(chunkSize)+8192, 701)
		carrierPath := filepath.Join(finalDir, "carriers", "cuinterpose-carrier-701.bin")
		if err := os.WriteFile(carrierPath, carrierData, 0o600); err != nil {
			t.Fatal(err)
		}
		var wmBuf [8]byte
		binary.LittleEndian.PutUint64(wmBuf[:], uint64(len(carrierData)))
		if err := os.WriteFile(carrierPath+".wm", wmBuf[:], 0o600); err != nil {
			t.Fatal(err)
		}

		part0Key := "hibernaut/" + uid + "/" + containerName + "/chunks/carriers/cuinterpose-carrier-701.bin.part.0000"
		deadline := time.Now().Add(2500 * time.Millisecond)
		streamedFromFinalDir := false
		for time.Now().Before(deadline) {
			backend.mu.RLock()
			_, ok := backend.buckets["local-usc1"][part0Key]
			backend.mu.RUnlock()
			if ok {
				streamedFromFinalDir = true
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !streamedFromFinalDir {
			sess.Abort()
			t.Fatalf("expected scanOnce finalDir fallback to upload %s before Finish()", part0Key)
		}

		if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte(`{"version":1}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-fb"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		if _, err := sess.Finish(ctx); err != nil {
			t.Fatalf("Finish failed: %v", err)
		}

		dstBase := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
		got, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-701.bin"))
		if err != nil || !bytes.Equal(got, carrierData) {
			t.Fatalf("restored carrier mismatch after finalDir scanOnce fallback (err=%v)", err)
		}
	})

	t.Run("recordObjectResult_fail_closed_on_conflict", func(t *testing.T) {
		srv, _ := newFakeGCSServer(t)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", 64*1024)

		newSess := func(suffix string) *PipelinedUploadSession {
			s, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-rec-"+suffix, "trainer", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Abort)
			return s
		}

		// Idempotent identical recording must succeed without setting firstErr.
		s1 := newSess("crc")
		s1.recordObjectResult("obj/part.0000", 0x11223344, "abcd1234", ChunkEncodingRaw, 4096)
		s1.recordObjectResult("obj/part.0000", 0x11223344, "abcd1234", ChunkEncodingRaw, 4096)
		if gotErr := s1.firstErr.Load(); gotErr != nil {
			t.Fatalf("expected idempotent recordObjectResult to succeed, got %v", gotErr)
		}
		// Conflicting CRC32C must fail closed.
		s1.recordObjectResult("obj/part.0000", 0x99887766, "abcd1234", ChunkEncodingRaw, 4096)
		if gotErr := s1.firstErr.Load(); gotErr == nil || !strings.Contains(gotErr.Error(), "integrity conflict") {
			t.Fatalf("expected CRC32C conflict to set integrity conflict error, got %v", gotErr)
		}

		// Conflicting encoding must fail closed.
		s2 := newSess("enc")
		s2.recordObjectResult("obj/part.0000", 0x11223344, "abcd1234", ChunkEncodingRaw, 4096)
		s2.recordObjectResult("obj/part.0000", 0x11223344, "abcd1234", ChunkEncodingZstd, 2048)
		if gotErr := s2.firstErr.Load(); gotErr == nil || !strings.Contains(gotErr.Error(), "integrity conflict") {
			t.Fatalf("expected encoding conflict to set integrity conflict error, got %v", gotErr)
		}

		// Conflicting SHA-256 must fail closed.
		s3 := newSess("sha")
		s3.recordObjectResult("obj/part.0000", 0x11223344, "abcd1234", ChunkEncodingRaw, 4096)
		s3.recordObjectResult("obj/part.0000", 0x11223344, "ffff9999", ChunkEncodingRaw, 4096)
		if gotErr := s3.firstErr.Load(); gotErr == nil || !strings.Contains(gotErr.Error(), "integrity conflict") {
			t.Fatalf("expected SHA-256 conflict to set integrity conflict error, got %v", gotErr)
		}
	})

	t.Run("finish_hole_punched_carrier_tail_and_fail_closed_on_gap", func(t *testing.T) {
		srv, backend := newFakeGCSServer(t)
		chunkSize := int64(128 * 1024)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)
		client.ChunkCompressionEnabled = false

		// Case A: Chunk 0 streamed and hole-punched (zeroed on disk), tail chunk 1 unstreamed above punched offset ->
		// Finish() uploads ONLY chunk 1 without re-reading chunk 0 from zeroed disk, and DownloadSnapshot restores original chunk 0 + chunk 1!
		srcBase := t.TempDir()
		uidOK := newTestShardedSnapshotID("w1-punch-tail-ok", time.Now())
		finalDirOK, _ := nsmount.ResolveArtifactPath(srcBase, uidOK, "trainer")
		if err := os.MkdirAll(filepath.Join(finalDirOK, "carriers"), 0o755); err != nil {
			t.Fatal(err)
		}
		origChunk0 := makeIncompressibleBlock(int(chunkSize), 801)
		tailChunk1 := makeIncompressibleBlock(16384, 802)

		sessOK, err := client.StartPipelinedUpload(ctx, srcBase, uidOK, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		part0Obj := sessOK.basePrefix + "/chunks/carriers/cuinterpose-carrier-9.bin.part.0000"
		if err := client.uploadBytesWithRetry(ctx, part0Obj, origChunk0, "application/octet-stream"); err != nil {
			t.Fatal(err)
		}
		c0Sum := sha256.Sum256(origChunk0)
		sessOK.recordObjectResult(part0Obj, crc32.Checksum(origChunk0, castagnoliTable), hex.EncodeToString(c0Sum[:]), ChunkEncodingRaw, chunkSize)
		sessOK.markSidecarChunkQueued("carriers/cuinterpose-carrier-9.bin", 0)
		sessOK.sidecarPunchMu.Lock()
		sessOK.punchedBytesByRel["carriers/cuinterpose-carrier-9.bin"] = chunkSize
		sessOK.maxPunchedEndByRel["carriers/cuinterpose-carrier-9.bin"] = chunkSize
		sessOK.holePunchedRanges["carriers/cuinterpose-carrier-9.bin"] = []byteRange{{start: 0, end: chunkSize}}
		sessOK.sidecarPunchMu.Unlock()

		// On disk, [0, chunkSize) is all zeros (simulating FALLOC_FL_PUNCH_HOLE readback!), followed by tailChunk1.
		diskPunched := append(make([]byte, chunkSize), tailChunk1...)
		if err := os.WriteFile(filepath.Join(finalDirOK, "carriers", "cuinterpose-carrier-9.bin"), diskPunched, 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(finalDirOK, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(finalDirOK, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		if _, err := sessOK.Finish(ctx); err != nil {
			t.Fatalf("expected Finish to upload only unpunched tail chunk 1 and succeed, got %v", err)
		}
		dstBase := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstBase, uidOK, "trainer", logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uidOK, "trainer")
		gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-9.bin"))
		wantFull := append(append([]byte(nil), origChunk0...), tailChunk1...)
		if err != nil || !bytes.Equal(gotCarrier, wantFull) {
			t.Fatalf("restored carrier corrupted by punched zero bytes (err=%v)", err)
		}

		// Case B: Hole-punched carrier missing chunk 0 in objectCRCs -> Finish() MUST fail closed instead of reading zeroed hole!
		srcGap := t.TempDir()
		uidGap := newTestShardedSnapshotID("w1-punch-gap-fail", time.Now().Add(time.Second))
		finalDirGap, _ := nsmount.ResolveArtifactPath(srcGap, uidGap, "trainer")
		if err := os.MkdirAll(filepath.Join(finalDirGap, "carriers"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDirGap, "carriers", "cuinterpose-carrier-10.bin"), diskPunched, 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(finalDirGap, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(finalDirGap, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		sessGap, err := client.StartPipelinedUpload(ctx, srcGap, uidGap, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sessGap.sidecarPunchMu.Lock()
		sessGap.punchedBytesByRel["carriers/cuinterpose-carrier-10.bin"] = chunkSize
		sessGap.maxPunchedEndByRel["carriers/cuinterpose-carrier-10.bin"] = chunkSize
		sessGap.holePunchedRanges["carriers/cuinterpose-carrier-10.bin"] = []byteRange{{start: 0, end: chunkSize}}
		sessGap.sidecarPunchMu.Unlock()

		if _, err := sessGap.Finish(ctx); err == nil {
			t.Fatalf("expected Finish() to fail closed when chunk 0 below hole-punched offset is missing")
		}
		backend.mu.RLock()
		_, committedGap := backend.buckets["local-usc1"][sessGap.basePrefix+"/"+indexFileName]
		backend.mu.RUnlock()
		if committedGap {
			t.Fatalf("expected failed Finish() not to commit gcs-index.json")
		}
	})
}

func TestWave1S2PathConfinementSymlinkRejectionAndModeSanitization(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	// 1. Upload side: symlinks in localDir must be skipped (never recorded as LinkTarget) and setuid/setgid/sticky stripped.
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("w1-s2-confine", time.Now())
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	if err := os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	outsideSecret := filepath.Join(t.TempDir(), "host-secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("DO-NOT-TOUCH"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideSecret, filepath.Join(srcDir, "evil-symlink.img")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Dir(outsideSecret), filepath.Join(srcDir, "evil-symdir")); err != nil {
		t.Fatal(err)
	}
	pstreePath := filepath.Join(srcDir, "pstree.img")
	if err := os.WriteFile(pstreePath, []byte("clean-pstree"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(pstreePath, 0o755|os.ModeSetuid|os.ModeSetgid|os.ModeSticky)
	if err := os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), []byte("clean-pages"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatalf("upload with symlinks in localDir failed: %v", err)
	}

	idx, err := client.VerifySnapshotCommitted(ctx, uid, containerName)
	if err != nil {
		t.Fatalf("VerifySnapshotCommitted failed: %v", err)
	}
	for _, fe := range idx.Files {
		if fe.LinkTarget != "" {
			t.Fatalf("expected zero LinkTarget entries in SnapshotIndex, found %+v", fe)
		}
		if strings.Contains(fe.RelPath, "evil-") {
			t.Fatalf("expected symlink %q to be excluded from SnapshotIndex", fe.RelPath)
		}
		if fe.Mode&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
			t.Fatalf("expected setuid/setgid/sticky bits stripped in SnapshotIndex for %q, got mode %v", fe.RelPath, fe.Mode)
		}
	}

	// 2. Pre-existing symlinks inside localDir (both file symlink and directory symlink) must NEVER redirect writes outside localDir!
	dstBase := t.TempDir()
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatal(err)
	}
	outsideDir := t.TempDir()
	outsideVictim := filepath.Join(outsideDir, "pages-1.img")
	if err := os.WriteFile(outsideVictim, []byte("UNTOUCHED-OUTSIDE-PAGES"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Symlink(outsideSecret, filepath.Join(dstDir, "pstree.img"))
	_ = os.Symlink(outsideDir, filepath.Join(dstDir, "checkpoint"))

	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot over pre-existing symlinks failed: %v", err)
	}
	if gotSecret, _ := os.ReadFile(outsideSecret); string(gotSecret) != "DO-NOT-TOUCH" {
		t.Fatalf("DownloadSnapshot followed file symlink and overwrote host file outside localDir!")
	}
	if gotVictim, _ := os.ReadFile(outsideVictim); string(gotVictim) != "UNTOUCHED-OUTSIDE-PAGES" {
		t.Fatalf("DownloadSnapshot followed directory symlink and overwrote file outside localDir!")
	}
	restoredSt, err := os.Lstat(filepath.Join(dstDir, "pstree.img"))
	if err != nil || !restoredSt.Mode().IsRegular() {
		t.Fatalf("expected restored pstree.img to be regular file, err=%v", err)
	}

	// 3. Mode sanitization on download when gcs-index.json carries setuid/setgid/sticky bits,
	// plus rejection of LinkTarget != "" and path traversal RelPaths.
	idxKey := client.objectPrefix(uid, containerName) + "/" + indexFileName
	backend.mu.RLock()
	origIdxObj := backend.buckets["local-usc1"][idxKey]
	backend.mu.RUnlock()

	var modeIdx SnapshotIndex
	if err := json.Unmarshal(origIdxObj.data, &modeIdx); err != nil {
		t.Fatal(err)
	}
	for i := range modeIdx.Files {
		if modeIdx.Files[i].RelPath == "pstree.img" {
			modeIdx.Files[i].Mode = 0o755 | os.ModeSetuid | os.ModeSetgid | os.ModeSticky
		}
	}
	modeBytes, _ := json.Marshal(modeIdx)
	backend.mu.Lock()
	backend.buckets["local-usc1"][idxKey] = fakeGCSObject{
		data:    modeBytes,
		crc32c:  encodeCRC32CBase64(crc32.Checksum(modeBytes, castagnoliTable)),
		created: time.Now().UTC(),
	}
	backend.mu.Unlock()

	modeDst := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, modeDst, uid, containerName, logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot with setuid mode in index failed: %v", err)
	}
	modeDstDir, _ := nsmount.ResolveArtifactPath(modeDst, uid, containerName)
	stMode, err := os.Lstat(filepath.Join(modeDstDir, "pstree.img"))
	if err != nil {
		t.Fatal(err)
	}
	if stMode.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 || stMode.Mode().Perm() != 0o755 {
		t.Fatalf("expected restored file mode sanitized to 0755 without suid/sgid/sticky, got %v", stMode.Mode())
	}

	badEntries := []FileEntry{
		{RelPath: "symlink.img", LinkTarget: "/etc/passwd", Mode: 0o644},
		{RelPath: "../escape.img", Size: 4, Chunks: 1, Mode: 0o644},
		{RelPath: "/etc/passwd", Size: 4, Chunks: 1, Mode: 0o644},
		{RelPath: "checkpoint/../../escape.img", Size: 4, Chunks: 1, Mode: 0o644},
		{RelPath: ".", Size: 4, Chunks: 1, Mode: 0o644},
	}
	for idxCase, badFE := range badEntries {
		var badIdx SnapshotIndex
		_ = json.Unmarshal(origIdxObj.data, &badIdx)
		badIdx.Files = append(badIdx.Files, badFE)
		rawBad, _ := json.Marshal(badIdx)
		backend.mu.Lock()
		backend.buckets["local-usc1"][idxKey] = fakeGCSObject{
			data:    rawBad,
			crc32c:  encodeCRC32CBase64(crc32.Checksum(rawBad, castagnoliTable)),
			created: time.Now().UTC(),
		}
		backend.mu.Unlock()

		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, containerName, logr.Discard()); err == nil {
			t.Fatalf("case %d (%+v): expected DownloadSnapshot to reject unsafe FileEntry", idxCase, badFE)
		}
		if _, err := client.VerifySnapshotCommitted(ctx, uid, containerName); err == nil {
			t.Fatalf("case %d (%+v): expected VerifySnapshotCommitted to reject unsafe FileEntry", idxCase, badFE)
		}
	}
}

func TestWave1R5AndBug38WorkloadStateHardening(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	client := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	client.RetryMaxAttempts = 2

	// Verify newTestShardedSnapshotID uses UTC Unix seconds (not nanoseconds).
	fixedTime := time.Unix(1760000123, 987654321).UTC()
	shardedID := newTestShardedSnapshotID("trainer/rank-0", fixedTime)
	if !IsValidSnapshotID(shardedID) || !strings.HasSuffix(shardedID, "-1760000123") {
		t.Fatalf("expected sharded snapshot ID to use Unix seconds (-1760000123), got %q", shardedID)
	}

	now := time.Now().UTC()
	if err := client.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:              "ns-a/job-migrating-active",
		Namespace:               "ns-a",
		LastSnapshotID:          "snap-mig-last",
		PreviousSnapshotID:      "snap-mig-prev",
		ActiveRestoreSnapshotID: "snap-mig-active-restore",
		Phase:                   "Migrating",
		UpdatedAt:               now.Add(-72 * time.Hour), // 3 days old (< 7d MultiKueue TTL)
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:     "ns-a/job-migrating-expired",
		Namespace:      "ns-a",
		LastSnapshotID: "snap-mig-8d-expired",
		Phase:          "Migrating",
		UpdatedAt:      now.Add(-8 * 24 * time.Hour), // > 7d -> must expire
	}); err != nil {
		t.Fatal(err)
	}

	refs, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("ReferencedWorkloadSnapshots failed: %v", err)
	}
	for _, want := range []string{"snap-mig-last", "snap-mig-prev", "snap-mig-active-restore"} {
		if !refs[want] {
			t.Fatalf("expected %q to be protected in ReferencedWorkloadSnapshots, got %v", want, refs)
		}
	}
	if refs["snap-mig-8d-expired"] {
		t.Fatalf("expected 8d-old Migrating WorkloadState to expire past 7d cap, got %v", refs)
	}

	// (a): Persistent HTTP 500 while reading one state.json MUST fail closed (never silently omit active snapshots!).
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "job-migrating-active/state.json",
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusInternalServerError,
		RemainingCount: 5,
	})
	if _, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour); err == nil || !strings.Contains(err.Error(), "read workload state") {
		t.Fatalf("expected ReferencedWorkloadSnapshots to fail closed on HTTP 500, got %v", err)
	}
	// Clear remaining rule count.
	fake.mu.Lock()
	fake.rules = nil
	fake.mu.Unlock()

	// (b): Legitimate concurrent DeleteWorkloadState 404 between LIST and GET must continue cleanly.
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "job-migrating-expired/state.json",
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusNotFound,
		RemainingCount: 1,
	})
	refsAfter404, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	if err != nil || !refsAfter404["snap-mig-active-restore"] {
		t.Fatalf("expected concurrent 404 on another WorkloadState to continue cleanly, got refs=%v err=%v", refsAfter404, err)
	}

	// (c): Corrupt JSON in state.json MUST fail closed!
	fake.seedObject("state-bkt", "hibernaut/workloads/ns-a__corrupt/state.json", []byte(`{"lastSnapshotID":`))
	if _, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour); err == nil || !strings.Contains(err.Error(), "parse workload state") {
		t.Fatalf("expected ReferencedWorkloadSnapshots to fail closed on corrupt JSON, got %v", err)
	}
}

func TestWave1NewBug02AndS13IntegrityInvariants(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	// Finish must fail closed if any chunked file lacks recorded CRC32C for all chunks.
	srcMissing := t.TempDir()
	uidMissing := newTestShardedSnapshotID("w1-missing-chunk-crc", time.Now())
	finalMissing, _ := nsmount.ResolveArtifactPath(srcMissing, uidMissing, "trainer")
	_ = os.MkdirAll(finalMissing, 0o755)
	_ = os.WriteFile(filepath.Join(finalMissing, "pstree.img"), []byte("pstree"), 0o644)
	_ = os.WriteFile(filepath.Join(finalMissing, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	sess, err := client.StartPipelinedUpload(ctx, srcMissing, uidMissing, "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	// Record chunk 0 only, omitting chunk 1 for a 2-chunk virtual file.
	c0Obj := sess.basePrefix + "/chunks/pages-1.img.part.0000"
	sess.recordObjectResult(c0Obj, 0xAABBCCDD, zeroChunkSHA256(chunkSize), ChunkEncodingZero, 0)
	sess.mu.Lock()
	sess.virtualFiles = append(sess.virtualFiles, FileEntry{
		RelPath: "pages-1.img",
		Size:    2 * chunkSize,
		Mode:    0o600,
		Chunks:  2,
		Chunked: true,
	})
	sess.mu.Unlock()

	if _, err := sess.Finish(ctx); err == nil || !strings.Contains(err.Error(), "missing recorded CRC32C") {
		t.Fatalf("expected Finish() to fail closed on missing chunk CRC32C, got %v", err)
	}

	// S-13: Single-object CRC32C recorded on upload, verified on download, and 0-byte empty file handled cleanly.
	srcSingle := t.TempDir()
	uidSingle := newTestShardedSnapshotID("w1-single-crc", time.Now().Add(time.Second))
	dirSingle, _ := nsmount.ResolveArtifactPath(srcSingle, uidSingle, "trainer")
	_ = os.MkdirAll(dirSingle, 0o755)
	pstreePayload := []byte("single-object-pstree-payload-s13")
	wantCRC := crc32.Checksum(pstreePayload, castagnoliTable)
	_ = os.WriteFile(filepath.Join(dirSingle, "pstree.img"), pstreePayload, 0o644)
	_ = os.WriteFile(filepath.Join(dirSingle, "empty.lock"), nil, 0o644)
	_ = os.WriteFile(filepath.Join(dirSingle, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	if _, err := uploadDirHelper(ctx, client, srcSingle, uidSingle, "trainer"); err != nil {
		t.Fatalf("upload single-object + empty file failed: %v", err)
	}
	idx, err := client.VerifySnapshotCommitted(ctx, uidSingle, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	var sawPstreeCRC, sawEmpty bool
	for _, fe := range idx.Files {
		switch fe.RelPath {
		case "pstree.img":
			if fe.CRC32C != wantCRC {
				t.Fatalf("expected single-object fe.CRC32C=%#08x, got %#08x", wantCRC, fe.CRC32C)
			}
			sawPstreeCRC = true
		case "empty.lock":
			if fe.Size != 0 || fe.CRC32C != 0 {
				t.Fatalf("unexpected empty file entry: %+v", fe)
			}
			sawEmpty = true
		}
	}
	if !sawPstreeCRC || !sawEmpty {
		t.Fatalf("missing expected FileEntries (sawPstreeCRC=%v sawEmpty=%v)", sawPstreeCRC, sawEmpty)
	}

	dstOK := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstOK, uidSingle, "trainer", logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot with 0-byte and single-object file failed: %v", err)
	}
	dstOKDir, _ := nsmount.ResolveArtifactPath(dstOK, uidSingle, "trainer")
	if emptyBytes, err := os.ReadFile(filepath.Join(dstOKDir, "empty.lock")); err != nil || len(emptyBytes) != 0 {
		t.Fatalf("expected 0-byte empty.lock, got len=%d err=%v", len(emptyBytes), err)
	}

	// Verify fe.CRC32C alone (even if ChunkCRC32Cs and SHA256 are cleared for legacy single-object format) catches tampered GCS object!
	idxKey := client.objectPrefix(uidSingle, "trainer") + "/" + indexFileName
	pstreeKey := client.objectPrefix(uidSingle, "trainer") + "/files/pstree.img"
	var legacyIdx SnapshotIndex
	backend.mu.RLock()
	_ = json.Unmarshal(backend.buckets["local-usc1"][idxKey].data, &legacyIdx)
	backend.mu.RUnlock()
	for i := range legacyIdx.Files {
		if legacyIdx.Files[i].RelPath == "pstree.img" {
			legacyIdx.Files[i].ChunkCRC32Cs = nil
			legacyIdx.Files[i].SHA256 = ""
			legacyIdx.Files[i].ChunkSHA256s = nil
		}
	}
	legacyBytes, _ := json.Marshal(legacyIdx)
	tamperedPstree := []byte("tampered-single-object-bytes!!!!") // same length (32 bytes)
	backend.mu.Lock()
	backend.buckets["local-usc1"][idxKey] = fakeGCSObject{
		data:   legacyBytes,
		crc32c: encodeCRC32CBase64(crc32.Checksum(legacyBytes, castagnoliTable)),
	}
	backend.buckets["local-usc1"][pstreeKey] = fakeGCSObject{
		data:   tamperedPstree,
		crc32c: encodeCRC32CBase64(crc32.Checksum(tamperedPstree, castagnoliTable)),
	}
	backend.mu.Unlock()

	if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uidSingle, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "CRC32C mismatch") {
		t.Fatalf("expected single-object fe.CRC32C verification to reject tampered pstree.img, got %v", err)
	}
}

func TestWave1S1S3S4SHA256KeyRotationAndMetadataBinding(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(512 * 1024)

	t.Run("S-1_per_chunk_and_single_object_SHA256", func(t *testing.T) {
		client := newTestGCSClient(srv, "local-usc1", "hibernaut-s1", chunkSize)
		hmacKey := bytes.Repeat([]byte{0x4D}, 32)
		client.SetManifestHMACKey(hmacKey, true)

		srcBase := t.TempDir()
		uid := newTestShardedSnapshotID("w1-s1-sha256", time.Now())
		srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
		_ = os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755)

		// 3 chunks: chunk 0 = all zeros, chunk 1 = compressible pattern, chunk 2 = incompressible random
		part0 := make([]byte, chunkSize)
		part1 := makeCompressibleNonZeroBlock(int(chunkSize), 11)
		part2 := makeIncompressibleBlock(int(chunkSize), 22)
		pages := append(append(append([]byte(nil), part0...), part1...), part2...)
		pstree := []byte("pstree-sha256-verified")

		_ = os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pages, 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), pstree, 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
			t.Fatalf("upload failed: %v", err)
		}
		idx, err := client.VerifySnapshotCommitted(ctx, uid, "trainer")
		if err != nil {
			t.Fatalf("VerifySnapshotCommitted failed: %v", err)
		}

		wantPstreeSHA := sha256.Sum256(pstree)
		wantPart0SHA := sha256.Sum256(part0)
		wantPart1SHA := sha256.Sum256(part1)
		wantPart2SHA := sha256.Sum256(part2)

		for _, fe := range idx.Files {
			switch fe.RelPath {
			case "pstree.img":
				if fe.SHA256 != hex.EncodeToString(wantPstreeSHA[:]) {
					t.Fatalf("pstree.img SHA256=%q, want %x", fe.SHA256, wantPstreeSHA)
				}
			case "checkpoint/pages-1.img":
				if len(fe.ChunkSHA256s) != 3 {
					t.Fatalf("expected 3 ChunkSHA256s, got %d", len(fe.ChunkSHA256s))
				}
				if fe.ChunkSHA256s[0] != hex.EncodeToString(wantPart0SHA[:]) ||
					fe.ChunkSHA256s[1] != hex.EncodeToString(wantPart1SHA[:]) ||
					fe.ChunkSHA256s[2] != hex.EncodeToString(wantPart2SHA[:]) {
					t.Fatalf("unexpected uncompressed ChunkSHA256s: %+v", fe.ChunkSHA256s)
				}
			}
		}

		// Re-sign index with a corrupted ChunkSHA256s[1] (simulating a 32-bit CRC32C collision) -> DownloadSnapshot MUST fail closed on SHA-256!
		idxKey := client.objectPrefix(uid, "trainer") + "/" + indexFileName
		badSHAIdx := *idx
		badSHAIdx.Files = append([]FileEntry(nil), idx.Files...)
		for i := range badSHAIdx.Files {
			if badSHAIdx.Files[i].RelPath == "checkpoint/pages-1.img" {
				cp := append([]string(nil), badSHAIdx.Files[i].ChunkSHA256s...)
				cp[1] = strings.Repeat("0", 64)
				badSHAIdx.Files[i].ChunkSHA256s = cp
			}
		}
		newSig, err := ComputeSnapshotIndexHMAC(badSHAIdx, hmacKey)
		if err != nil {
			t.Fatal(err)
		}
		badSHAIdx.HMACSHA256 = newSig
		rawBad, _ := json.Marshal(badSHAIdx)
		backend.mu.Lock()
		backend.buckets["local-usc1"][idxKey] = fakeGCSObject{
			data:   rawBad,
			crc32c: encodeCRC32CBase64(crc32.Checksum(rawBad, castagnoliTable)),
		}
		backend.mu.Unlock()

		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
			t.Fatalf("expected DownloadSnapshot to fail closed on ChunkSHA256s mismatch, got %v", err)
		}

		// HIBERNAUT_CHUNK_SHA256=false disables SHA-256 emission cleanly while preserving download compatibility.
		t.Setenv("HIBERNAUT_CHUNK_SHA256", "false")
		uidNoSHA := newTestShardedSnapshotID("w1-s1-nosha", time.Now().Add(time.Second))
		srcBase2 := t.TempDir()
		srcDir2, _ := nsmount.ResolveArtifactPath(srcBase2, uidNoSHA, "trainer")
		_ = os.MkdirAll(srcDir2, 0o755)
		_ = os.WriteFile(filepath.Join(srcDir2, "pstree.img"), pstree, 0o644)
		_ = os.WriteFile(filepath.Join(srcDir2, "manifest.yaml"), []byte("version: v1\n"), 0o644)
		if _, err := uploadDirHelper(ctx, client, srcBase2, uidNoSHA, "trainer"); err != nil {
			t.Fatal(err)
		}
		idxNoSHA, err := client.VerifySnapshotCommitted(ctx, uidNoSHA, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		for _, fe := range idxNoSHA.Files {
			if fe.SHA256 != "" || len(fe.ChunkSHA256s) != 0 {
				t.Fatalf("expected empty SHA256 fields when HIBERNAUT_CHUNK_SHA256=false, got %+v", fe)
			}
		}
		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uidNoSHA, "trainer", logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot with HIBERNAUT_CHUNK_SHA256=false failed: %v", err)
		}
	})

	t.Run("S-3_dual_key_rotation_and_fail_closed_untrusted_keyID", func(t *testing.T) {
		keyOld := bytes.Repeat([]byte{0x11}, 32)
		keyNew := bytes.Repeat([]byte{0x22}, 32)
		keyRogue := bytes.Repeat([]byte{0x99}, 32)

		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "env-primary-secret-key")
		t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "env-previous-secret-key")
		envClient := NewClient("local-usc1", "hibernaut-s3")
		if envClient.ManifestHMACKeyID == "" || envClient.PreviousManifestHMACKeyID == "" || envClient.ManifestHMACKeyID == envClient.PreviousManifestHMACKeyID {
			t.Fatalf("expected NewClient to load both HIBERNAUT_MANIFEST_HMAC_KEY and HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY")
		}
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "")
		t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "")

		uploadSigned := func(uid string, signKey []byte) {
			writer := newTestGCSClient(srv, "local-usc1", "hibernaut-s3", chunkSize)
			writer.SetManifestHMACKey(signKey, true)
			sb := t.TempDir()
			sd, _ := nsmount.ResolveArtifactPath(sb, uid, "trainer")
			_ = os.MkdirAll(sd, 0o755)
			_ = os.WriteFile(filepath.Join(sd, "pstree.img"), []byte("pstree-"+uid), 0o644)
			_ = os.WriteFile(filepath.Join(sd, "manifest.yaml"), []byte("version: v1\n"), 0o644)
			if _, err := uploadDirHelper(ctx, writer, sb, uid, "trainer"); err != nil {
				t.Fatalf("upload %s failed: %v", uid, err)
			}
		}

		uidOld := newTestShardedSnapshotID("s3-old-key", time.Now())
		uidNew := newTestShardedSnapshotID("s3-new-key", time.Now().Add(time.Second))
		uidRogue := newTestShardedSnapshotID("s3-rogue-key", time.Now().Add(2*time.Second))
		uploadSigned(uidOld, keyOld)
		uploadSigned(uidNew, keyNew)
		uploadSigned(uidRogue, keyRogue)

		// Configure reader with RequireSignedManifests=false (opportunistic mode!) + dual keys, and test WithBucket/WithNamespace cloning.
		baseReader := newTestGCSClient(srv, "other-bkt", "hibernaut-s3", chunkSize)
		baseReader.NamespaceIsolation = true
		baseReader.SetManifestHMACKeys(keyNew, keyOld, false)
		reader := baseReader.WithBucket("local-usc1")
		nsClone := reader.WithNamespace("team-rot")
		if nsClone.PreviousManifestHMACKeyID != DeriveHMACKeyID(keyOld) {
			t.Fatalf("WithNamespace/WithBucket did not preserve PreviousManifestHMACKeyID")
		}

		// Both primary-signed and previous-signed snapshots must verify and download cleanly.
		if _, err := reader.DownloadSnapshot(ctx, t.TempDir(), uidOld, "trainer", logr.Discard()); err != nil {
			t.Fatalf("expected snapshot signed with PreviousManifestHMACKey to succeed during rotation, got %v", err)
		}
		if _, err := reader.DownloadSnapshot(ctx, t.TempDir(), uidNew, "trainer", logr.Discard()); err != nil {
			t.Fatalf("expected snapshot signed with primary ManifestHMACKey to succeed, got %v", err)
		}

		// CRITICAL S-3 invariant: Snapshot signed with an untrusted HMACKeyID MUST fail closed EVEN WHEN RequireSignedManifests == false!
		if _, err := reader.DownloadSnapshot(ctx, t.TempDir(), uidRogue, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "untrusted keyId") {
			t.Fatalf("expected untrusted HMACKeyID to fail closed even with RequireSignedManifests=false, got %v", err)
		}
	})

	t.Run("S-4_index_and_livetail_metadata_binding", func(t *testing.T) {
		base := newTestGCSClient(srv, "local-usc1", "hibernaut-s4", chunkSize)
		base.NamespaceIsolation = true
		hmacKey := bytes.Repeat([]byte{0x7E}, 32)
		base.SetManifestHMACKey(hmacKey, true)

		alpha := base.WithNamespace("team-alpha")
		beta := base.WithNamespace("team-beta")

		uidA := newTestShardedSnapshotID("s4-alpha", time.Now())
		sb := t.TempDir()
		sd, _ := nsmount.ResolveArtifactPath(sb, uidA, "trainer")
		_ = os.MkdirAll(sd, 0o755)
		_ = os.WriteFile(filepath.Join(sd, "pstree.img"), []byte("alpha-data"), 0o644)
		_ = os.WriteFile(filepath.Join(sd, "manifest.yaml"), []byte("version: v1\n"), 0o644)
		if _, err := uploadDirHelper(ctx, alpha, sb, uidA, "trainer"); err != nil {
			t.Fatal(err)
		}
		idxA, err := alpha.VerifySnapshotCommitted(ctx, uidA, "trainer")
		if err != nil || idxA.Namespace != "team-alpha" {
			t.Fatalf("expected idx.Namespace == team-alpha, got idx=%+v err=%v", idxA, err)
		}

		// Replay signed team-alpha gcs-index.json into team-beta's GCS path (and into a wrong containerName / wrong UID path):
		// HMAC signature is genuinely valid under hmacKey, so ONLY S-4 metadata binding catches the replay!
		alphaIdxKey := alpha.objectPrefix(uidA, "trainer") + "/" + indexFileName
		backend.mu.RLock()
		signedIdxObj := backend.buckets["local-usc1"][alphaIdxKey]
		backend.mu.RUnlock()

		uidWrong := newTestShardedSnapshotID("s4-wrong-uid", time.Now().Add(time.Second))
		betaReplayKey := beta.objectPrefix(uidA, "trainer") + "/" + indexFileName
		wrongUIDKey := alpha.objectPrefix(uidWrong, "trainer") + "/" + indexFileName
		wrongCtrKey := alpha.objectPrefix(uidA, "sidecar") + "/" + indexFileName

		backend.mu.Lock()
		backend.buckets["local-usc1"][betaReplayKey] = signedIdxObj
		backend.buckets["local-usc1"][wrongUIDKey] = signedIdxObj
		backend.buckets["local-usc1"][wrongCtrKey] = signedIdxObj
		backend.mu.Unlock()

		if _, err := beta.VerifySnapshotCommitted(ctx, uidA, "trainer"); err == nil || !strings.Contains(err.Error(), "namespace mismatch") {
			t.Fatalf("expected cross-namespace index replay to fail closed, got %v", err)
		}
		if _, err := beta.DownloadSnapshot(ctx, t.TempDir(), uidA, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "namespace mismatch") {
			t.Fatalf("expected DownloadSnapshot cross-namespace replay to fail closed, got %v", err)
		}
		if _, err := alpha.DownloadSnapshot(ctx, t.TempDir(), uidWrong, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "contentUID mismatch") {
			t.Fatalf("expected DownloadSnapshot contentUID replay to fail closed, got %v", err)
		}
		if _, err := alpha.DownloadSnapshot(ctx, t.TempDir(), uidA, "sidecar", logr.Discard()); err == nil || !strings.Contains(err.Error(), "containerName mismatch") {
			t.Fatalf("expected DownloadSnapshot containerName replay to fail closed, got %v", err)
		}

		// Also verify LiveTail aborts on mismatched InProgressSnapshot metadata without leaving .tailing dir.
		uidLT := newTestShardedSnapshotID("s4-livetail-mismatch", time.Now().Add(2*time.Second))
		ltPfx := beta.objectPrefix(uidLT, "trainer")
		badIP, _ := json.Marshal(InProgressSnapshot{
			ContentUID:    uidLT,
			ContainerName: "trainer",
			Namespace:     "team-alpha", // Mismatches beta ("team-beta")!
			ChunkSize:     chunkSize,
			StartedAt:     time.Now().UTC(),
		})
		chunk0 := bytes.Repeat([]byte{0x33}, int(chunkSize))
		backend.mu.Lock()
		backend.buckets["local-usc1"][ltPfx+"/"+inProgressFileName] = fakeGCSObject{
			data:   badIP,
			crc32c: encodeCRC32CBase64(crc32.Checksum(badIP, castagnoliTable)),
		}
		backend.buckets["local-usc1"][ltPfx+"/chunks/pages-1.img.part.0000"] = fakeGCSObject{
			data:   chunk0,
			crc32c: encodeCRC32CBase64(crc32.Checksum(chunk0, castagnoliTable)),
		}
		backend.mu.Unlock()

		ltBase := t.TempDir()
		beta.EnsureLiveTail(ctx, ltBase, uidLT, "trainer", logr.Discard())
		ltDir, _ := nsmount.ResolveArtifactPath(ltBase, uidLT, "trainer")
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if _, statErr := os.Stat(ltDir + ".tailing"); os.IsNotExist(statErr) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, statErr := os.Stat(ltDir + ".tailing"); !os.IsNotExist(statErr) {
			t.Fatalf("expected LiveTail to abort and remove .tailing dir on in-progress.json namespace mismatch")
		}
	})
}

func TestWave1PageServerSecurityCloseStatusAndFastAbort(t *testing.T) {
	ctx := context.Background()

	t.Run("error", func(t *testing.T) {
		fake := newFaultInjectingGCSServer(t)
		client := newTestGCSClient(fake.srv, "ps-bkt", "hibernaut", 64*1024)
		client.RetryMaxAttempts = 1

		fake.addRule(gcsFaultRule{
			Op:             "upload",
			PathContains:   "/chunks/",
			Kind:           faultHTTPStatus,
			StatusCode:     http.StatusInternalServerError,
			RemainingCount: 10,
		})

		sess, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-ps-err-1", "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Abort()

		conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		dstID := (uint64(42) << 8) | psTypePID
		_ = writePSHeader(conn, psCmdOpen2, 0, 0, dstID)
		var ack [1]byte
		_, _ = io.ReadFull(conn, ack[:])

		// Send 1 full 64 KiB chunk (16 * 4 KiB pages) so worker fails uploading it before psCmdClose.
		addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
		_ = writePSHeader(conn, addCmd, 16, 0x7f0000000000, dstID)
		_, _ = conn.Write(bytes.Repeat([]byte{0x5A}, 16*criuPageSize))

		deadline := time.Now().Add(2 * time.Second)
		for sess.firstErr.Load() == nil && time.Now().Before(deadline) {
			time.Sleep(15 * time.Millisecond)
		}
		if sess.firstErr.Load() == nil {
			t.Fatalf("expected chunk upload failure to populate sess.firstErr")
		}

		if err := writePSHeader(conn, psCmdClose, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		var statusBuf [4]byte
		if _, err := io.ReadFull(conn, statusBuf[:]); err != nil {
			t.Fatalf("read psCmdClose status: %v", err)
		}
		closeCode := int32(binary.LittleEndian.Uint32(statusBuf[:]))
		if closeCode == 0 {
			t.Fatalf("expected non-zero psCmdClose status when sess.firstErr != nil, got 0")
		}
	})

	t.Run("allowlist", func(t *testing.T) {
		srv, _ := newFakeGCSServer(t)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", 64*1024)

		liveMem := bytes.Repeat([]byte{0xC3}, 4*criuPageSize)
		vaddr := uint64(uintptr(unsafe.Pointer(&liveMem[0])))

		// 1. Unauthorized PID rejected fail-closed.
		sessDeny, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-pid-deny", "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sessDeny.SetAllowedDirectDumpPIDs([]int{os.Getpid()})

		conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sessDeny.PageServerPort()))
		if err != nil {
			t.Fatal(err)
		}
		dstID := (uint64(55) << 8) | psTypePID
		_ = writePSHeader(conn, psCmdOpen2, 0, 0, dstID)
		var ack [1]byte
		_, _ = io.ReadFull(conn, ack[:])

		var directHdr [32]byte
		directCmd := uint32(psCmdAddF) | (uint32(pePresent|peDirectProcVM) << 16)
		binary.LittleEndian.PutUint32(directHdr[0:4], directCmd)
		binary.LittleEndian.PutUint32(directHdr[4:8], uint32(os.Getpid()+100000)) // NOT in allowlist!
		binary.LittleEndian.PutUint64(directHdr[8:16], 4)
		binary.LittleEndian.PutUint64(directHdr[16:24], vaddr)
		binary.LittleEndian.PutUint64(directHdr[24:32], dstID)
		_, _ = conn.Write(directHdr[:])
		_ = conn.Close()

		if _, err := sessDeny.Finish(ctx); err == nil || !strings.Contains(err.Error(), "not in allowed direct-dump PIDs") {
			t.Fatalf("expected unauthorized PE_DIRECT_PROC_VM PID to fail closed, got %v", err)
		}

		// 2. Authorized PID succeeds end-to-end.
		srcOK := t.TempDir()
		uidOK := "snap-pid-allow"
		finalOK, _ := nsmount.ResolveArtifactPath(srcOK, uidOK, "trainer")
		_ = os.MkdirAll(finalOK, 0o755)
		_ = os.WriteFile(filepath.Join(finalOK, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(finalOK, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		sessAllow, err := client.StartPipelinedUpload(ctx, srcOK, uidOK, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sessAllow.SetAllowedDirectDumpPIDs([]int{os.Getpid()})

		conn2, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sessAllow.PageServerPort()))
		if err != nil {
			t.Fatal(err)
		}
		_ = writePSHeader(conn2, psCmdOpen2, 0, 0, dstID)
		_, _ = io.ReadFull(conn2, ack[:])
		binary.LittleEndian.PutUint32(directHdr[4:8], uint32(os.Getpid()))
		_, _ = conn2.Write(directHdr[:])
		_ = writePSHeader(conn2, psCmdClose, 0, 0, 0)
		var statusBuf [4]byte
		if _, err := io.ReadFull(conn2, statusBuf[:]); err != nil {
			t.Fatal(err)
		}
		_ = conn2.Close()
		if binary.LittleEndian.Uint32(statusBuf[:]) != 0 {
			t.Fatalf("expected close status 0 for authorized PID")
		}
		if _, err := sessAllow.Finish(ctx); err != nil {
			t.Fatalf("Finish with authorized PID failed: %v", err)
		}
		_ = liveMem[0]
	})

	t.Run("probes", func(t *testing.T) {
		srv, _ := newFakeGCSServer(t)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", 64*1024)

		srcBase := t.TempDir()
		uid := newTestShardedSnapshotID("w1-acquire-ps-fd", time.Now())
		finalDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
		_ = os.MkdirAll(finalDir, 0o755)
		_ = os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		port := sess.PageServerPort()

		// Send two stray local probes BEFORE acquisition (one immediate EOF, one garbage initial frame).
		probeEOF, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			t.Fatal(err)
		}
		_ = probeEOF.Close()

		probeGarbage, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = probeGarbage.Write(bytes.Repeat([]byte{0xFF}, 32))
		_ = probeGarbage.Close()
		time.Sleep(40 * time.Millisecond)
		if gotErr := sess.firstErr.Load(); gotErr != nil {
			t.Fatalf("expected stray TCP probes not to poison sess.firstErr, got %v", gotErr)
		}

		// Acquire self-connected AF_INET socket FD; listener must close immediately!
		psFile, err := sess.AcquirePageServerClientFile()
		if err != nil {
			t.Fatalf("AcquirePageServerClientFile failed: %v", err)
		}

		// Verify listening TCP port is CLOSED immediately (zero open hostNetwork TCP port!).
		if lateConn, dialErr := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 150*time.Millisecond); dialErr == nil {
			_ = lateConn.Close()
			_ = psFile.Close()
			t.Fatalf("expected page-server TCP listener on 127.0.0.1:%d to be closed immediately after AcquirePageServerClientFile", port)
		}

		// Verify underlying FD is a real AF_INET TCP socket supporting TCP_NODELAY (as required by CRIU --ps-socket).
		if err := syscall.SetsockoptInt(int(psFile.Fd()), syscall.IPPROTO_TCP, syscall.TCP_NODELAY, 1); err != nil {
			_ = psFile.Close()
			t.Fatalf("expected acquired FD to be an AF_INET TCP socket supporting TCP_NODELAY, got %v", err)
		}

		fc, err := net.FileConn(psFile)
		_ = psFile.Close()
		if err != nil {
			t.Fatalf("net.FileConn on acquired socket failed: %v", err)
		}
		dstID := (uint64(88) << 8) | psTypePID
		if err := writePSHeader(fc, psCmdOpen2, 0, 0, dstID); err != nil {
			t.Fatal(err)
		}
		var ack [1]byte
		if _, err := io.ReadFull(fc, ack[:]); err != nil {
			t.Fatal(err)
		}
		wantPages := makeIncompressibleBlock(8*criuPageSize, 1919)
		addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
		if err := writePSHeader(fc, addCmd, 8, 0x7f0000000000, dstID); err != nil {
			t.Fatal(err)
		}
		if _, err := fc.Write(wantPages); err != nil {
			t.Fatal(err)
		}
		if err := writePSHeader(fc, psCmdClose, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		var closeStatus [4]byte
		if _, err := io.ReadFull(fc, closeStatus[:]); err != nil {
			t.Fatal(err)
		}
		_ = fc.Close()
		if binary.LittleEndian.Uint32(closeStatus[:]) != 0 {
			t.Fatalf("expected closeStatus == 0, got %d", binary.LittleEndian.Uint32(closeStatus[:]))
		}

		if _, err := sess.Finish(ctx); err != nil {
			t.Fatalf("Finish over acquired socket failed: %v", err)
		}
		dstBase := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
		gotPages, err := os.ReadFile(filepath.Join(dstDir, "pages-65537.img"))
		if err != nil || !bytes.Equal(gotPages, wantPages) {
			t.Fatalf("restored pages mismatch over AcquirePageServerClientFile (err=%v)", err)
		}
	})

	t.Run("conn", func(t *testing.T) {
		uploadEntered := make(chan struct{})
		unblockStall := make(chan struct{})
		var enteredOnce sync.Once
		stallSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.Query().Get("name"), "/chunks/") {
				_, _ = io.Copy(io.Discard, r.Body)
				enteredOnce.Do(func() { close(uploadEntered) })
				select {
				case <-r.Context().Done():
				case <-unblockStall:
				}
				return
			}
			body, _ := io.ReadAll(r.Body)
			crcB64 := encodeCRC32CBase64(crc32.Checksum(body, castagnoliTable))
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":   r.URL.Query().Get("name"),
				"size":   fmt.Sprintf("%d", len(body)),
				"crc32c": crcB64,
			})
		}))
		defer stallSrv.Close()
		defer close(unblockStall)

		client := newTestGCSClient(stallSrv, "stall-bkt", "hibernaut", 64*1024)
		client.UploadStallTimeout = 10 * time.Second
		client.RetryBaseDelay = 2 * time.Second
		client.RetryMaxDelay = 5 * time.Second

		sess, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-fast-abort", "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}

		// Open a page-server connection, stream 1 chunk (which stalls in HTTP upload), and leave the socket open & idle in ReadFull!
		conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		dstID := (uint64(91) << 8) | psTypePID
		_ = writePSHeader(conn, psCmdOpen2, 0, 0, dstID)
		var ack [1]byte
		_, _ = io.ReadFull(conn, ack[:])
		addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
		_ = writePSHeader(conn, addCmd, 16, 0x7f0000000000, dstID)
		_, _ = conn.Write(bytes.Repeat([]byte{0x77}, 16*criuPageSize))

		select {
		case <-uploadEntered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for chunk upload to enter stalled server handler")
		}

		t0 := time.Now()
		sess.Abort()
		elapsed := time.Since(t0)
		if elapsed > 500*time.Millisecond {
			t.Fatalf("expected Abort() fast drain in < 500ms despite stalled HTTP upload & idle page-server conn, took %v", elapsed)
		}
	})
}

func TestWave1NewBug20LiveTailPromotionUnmountAndPrune(t *testing.T) {
	ctx := context.Background()
	srv, _ := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false

	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("w1-bug20-lt", time.Now())
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	_ = os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755)

	pages := makeIncompressibleBlock(2*int(chunkSize), 2020)
	_ = os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pages, 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-20"), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatalf("upload failed: %v", err)
	}

	stageTailDir := func(localDir string) {
		tailDir := localDir + ".tailing"
		_ = os.RemoveAll(tailDir)
		_ = os.MkdirAll(filepath.Join(tailDir, "checkpoint"), 0o755)
		part0 := pages[:chunkSize]
		_ = os.WriteFile(filepath.Join(tailDir, "checkpoint", "pages-1.img"), part0, 0o600)

		// Plant unindexed rogue files and directories in.tailing before promotion (B-b).
		_ = os.WriteFile(filepath.Join(tailDir, "unverified-root-extra.img"), []byte("rogue-1"), 0o600)
		_ = os.WriteFile(filepath.Join(tailDir, "checkpoint", "unverified-extra.bin"), []byte("rogue-2"), 0o600)
		_ = os.MkdirAll(filepath.Join(tailDir, "rogue-subdir", "nested"), 0o755)
		_ = os.WriteFile(filepath.Join(tailDir, "rogue-subdir", "nested", "payload.bin"), []byte("rogue-3"), 0o600)

		p0SHA := sha256.Sum256(part0)
		canonKey := client.objectPrefix(uid, containerName) + "/chunks/checkpoint/pages-1.img.part.0000"
		tm := tailedManifest{
			ContentUID:    uid,
			ContainerName: containerName,
			ChunkSize:     chunkSize,
			CompletedAt:   time.Now().UTC(),
			Chunks: map[string]tailedChunkMeta{
				canonKey: {
					ObjectName: canonKey,
					RelPath:    "checkpoint/pages-1.img",
					Part:       0,
					Offset:     0,
					Size:       chunkSize,
					Encoding:   ChunkEncodingRaw,
					CRC32C:     crc32.Checksum(part0, castagnoliTable),
					HasCRC32C:  true,
					SHA256:     hex.EncodeToString(p0SHA[:]),
				},
			},
		}
		rawTM, _ := json.Marshal(tm)
		_ = os.WriteFile(filepath.Join(tailDir, tailedManifestFileName), rawTM, 0o600)
	}

	dstBase := t.TempDir()
	localDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	_ = os.MkdirAll(localDir, 0o755)
	mountedSentinel := filepath.Join(localDir, "mounted-sentinel.txt")
	_ = os.WriteFile(mountedSentinel, []byte("ACTIVE-MOUNT-DATA"), 0o600)
	stageTailDir(localDir)

	origUnmount := unmountDetachDirFn
	var unmountCalls []string
	var failUnmount bool
	var umu sync.Mutex
	unmountDetachDirFn = func(target string) error {
		umu.Lock()
		defer umu.Unlock()
		unmountCalls = append(unmountCalls, target)
		if failUnmount && target == localDir {
			return syscall.EBUSY
		}
		return nil
	}
	t.Cleanup(func() { unmountDetachDirFn = origUnmount })

	// B-c(1): When unmount of existing localDir fails (EBUSY), DownloadSnapshot must fail closed WITHOUT deleting mounted files!
	failUnmount = true
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err == nil {
		t.Fatalf("expected DownloadSnapshot to fail when existing localDir unmount returns EBUSY")
	}
	if gotSentinel, err := os.ReadFile(mountedSentinel); err != nil || string(gotSentinel) != "ACTIVE-MOUNT-DATA" {
		t.Fatalf("expected active mount contents to remain intact when unmount fails, got err=%v data=%q", err, string(gotSentinel))
	}

	// B-c(2) + B-b: Allow unmount to succeed, re-stage .tailing with unindexed files, and verify promotion + pruning!
	umu.Lock()
	failUnmount = false
	unmountCalls = nil
	umu.Unlock()
	stageTailDir(localDir)

	dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot after LiveTail promotion failed: %v", err)
	}
	if dlStats.TailedChunksReused != 1 {
		t.Fatalf("expected TailedChunksReused == 1, got %+v", dlStats)
	}
	umu.Lock()
	calledOnLocalDir := false
	for _, p := range unmountCalls {
		if p == localDir {
			calledOnLocalDir = true
		}
	}
	umu.Unlock()
	if !calledOnLocalDir {
		t.Fatalf("expected promoteTailedDirectoryForTarget to attempt unmount on existing localDir %s", localDir)
	}

	// Verify restored indexed files match AND all unindexed rogue files/dirs were pruned!
	gotPages, err := os.ReadFile(filepath.Join(localDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, pages) {
		t.Fatalf("restored pages-1.img mismatch after promotion")
	}
	for _, prunedPath := range []string{
		filepath.Join(localDir, "unverified-root-extra.img"),
		filepath.Join(localDir, "checkpoint", "unverified-extra.bin"),
		filepath.Join(localDir, "rogue-subdir"),
	} {
		if _, statErr := os.Lstat(prunedPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected unindexed artifact %s to be pruned after LiveTail promotion, got statErr=%v", prunedPath, statErr)
		}
	}
}

func TestWave1S9S12AndWorkloadIdentityPoolingSingleflight(t *testing.T) {
	t.Run("S-9_zstd_decoder_allows_gt64MiB_single_segment_and_caps_window_at_32MiB", func(t *testing.T) {
		// 1. 68 MiB compressible single-segment zstd frame (window <= 8 MiB, frame content size > 64 MiB)
		// must decode cleanly without tripping a 64 MiB MaxMemory cap!
		const size68MiB = 68 * 1024 * 1024
		raw68 := bytes.Repeat([]byte("HIBERNAUT-ZSTD-SINGLE-SEGMENT-68MIB-WINDOW-TEST!"), size68MiB/48)
		enc := zstdEncoderPool.Get().(*zstd.Encoder)
		compressed := enc.EncodeAll(raw68, nil)
		zstdEncoderPool.Put(enc)

		dec := zstdDecoderPool.Get().(*zstd.Decoder)
		defer func() {
			_ = dec.Reset(nil)
			zstdDecoderPool.Put(dec)
		}()
		if err := dec.Reset(bytes.NewReader(compressed)); err != nil {
			t.Fatalf("zstd decoder Reset failed on 68 MiB frame: %v", err)
		}
		decodedLen, err := io.Copy(io.Discard, dec)
		if err != nil || decodedLen != int64(len(raw68)) {
			t.Fatalf("expected 68 MiB single-segment zstd frame to decode cleanly, got len=%d err=%v", decodedLen, err)
		}
		raw68 = nil // release before next check

		// 2. Zstd frame advertising a 64 MiB window (Window_Descriptor = 0x80 -> exponent = 10 + (0x80>>3) = 26 -> 64 MiB > 32 MiB cap)
		// MUST be rejected by WithDecoderMaxWindow(32 << 20)!
		// Zstd magic (0xFD2FB528 LE) + Frame_Header_Descriptor (0x00 = multi-segment, Window_Descriptor present) + Window_Descriptor (0x80 = 64 MiB) + empty last raw block (0x01, 0x00, 0x00).
		oversizedWindowFrame := []byte{0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x80, 0x01, 0x00, 0x00}
		if err := dec.Reset(bytes.NewReader(oversizedWindowFrame)); err == nil {
			if _, copyErr := io.Copy(io.Discard, dec); copyErr == nil {
				t.Fatalf("expected zstd frame requiring 64 MiB window to be rejected by 32 MiB MaxWindow cap")
			}
		}
	})

	t.Run("S-12_non_retryable_local_filesystem_errors_fail_immediately", func(t *testing.T) {
		for _, fsErr := range []error{
			syscall.ENOSPC,
			syscall.EROFS,
			syscall.EACCES,
			syscall.EPERM,
			fmt.Errorf("write staging tmpfs: %w", syscall.ENOSPC),
		} {
			retry, _, _ := classifyGCSRetry(context.Background(), fsErr, 100*time.Millisecond)
			if retry {
				t.Fatalf("expected classifyGCSRetry(%v) to return retry=false", fsErr)
			}
		}

		srv, _ := newFakeGCSServer(t)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", 64*1024)
		client.RetryMaxAttempts = 6
		client.RetryBaseDelay = 200 * time.Millisecond

		var attempts int
		t0 := time.Now()
		err := client.doWithGCSRetry(context.Background(), "download", "obj", func(_ int) error {
			attempts++
			return fmt.Errorf("pwrite64 /dev/shm: %w", syscall.ENOSPC)
		})
		if !errors.Is(err, syscall.ENOSPC) || attempts != 1 || time.Since(t0) > 100*time.Millisecond {
			t.Fatalf("expected ENOSPC to fail immediately on attempt 1 without backoff, got attempts=%d elapsed=%v err=%v",
				attempts, time.Since(t0), err)
		}
	})

	t.Run("refresh", func(t *testing.T) {
		t.Setenv("GCE_ACCESS_TOKEN", "")

		var newTCPConns atomic.Int64
		var mintHits atomic.Int64
		var responseDelay atomic.Int64

		metaSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if d := time.Duration(responseDelay.Load()); d > 0 {
				select {
				case <-time.After(d):
				case <-r.Context().Done():
					return
				}
			}
			seq := mintHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"access_token":"pooled-tok-%d","expires_in":3600}`, seq)
		}))
		metaSrv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
			if st == http.StateNew {
				newTCPConns.Add(1)
			}
		}
		metaSrv.Start()
		defer metaSrv.Close()

		// Construct Client without pre-populated httpClient/httpClients so pickTokenHTTPClient exercises ts.httpClient pooling!
		c := &Client{Bucket: "wi-pool-bkt", Prefix: "hibernaut"}
		c.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
			MetadataBaseURL: metaSrv.URL,
		})

		ctx := context.Background()
		for i := 0; i < 4; i++ {
			c.invalidateAccessToken()
			tok, err := c.GetAccessToken(ctx)
			if err != nil || !strings.HasPrefix(tok, "pooled-tok-") {
				t.Fatalf("refresh %d failed: tok=%q err=%v", i, tok, err)
			}
		}
		if gotConns := newTCPConns.Load(); gotConns != 1 {
			t.Fatalf("expected pooled token *http.Client to reuse 1 keep-alive TCP connection across 4 refreshes, got %d", gotConns)
		}

		// Singleflight + context.WithoutCancel: canceling caller A's short ctx MUST NOT fail concurrent caller B!
		c.invalidateAccessToken()
		mintHits.Store(0)
		responseDelay.Store(int64(140 * time.Millisecond))

		shortCtx, cancelShort := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancelShort()
		longCtx, cancelLong := context.WithTimeout(ctx, 2*time.Second)
		defer cancelLong()

		var wg sync.WaitGroup
		var errA, errB error
		var tokB string
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, errA = c.GetAccessToken(shortCtx)
		}()
		go func() {
			defer wg.Done()
			tokB, errB = c.GetAccessToken(longCtx)
		}()
		wg.Wait()

		if errA == nil {
			t.Fatalf("expected short-deadline caller A to return context deadline error")
		}
		if errB != nil || tokB != "pooled-tok-1" {
			t.Fatalf("expected concurrent caller B to succeed via detached singleflight refresh, got tok=%q err=%v", tokB, errB)
		}
		if hits := mintHits.Load(); hits != 1 {
			t.Fatalf("expected singleflight to coalesce concurrent refreshes into 1 HTTP call, got %d", hits)
		}

		// Proactive background refresh when < 10 minutes remain: GetAccessToken serves cached token immediately
		// without holding ts.mu across network I/O, while refreshing in the background!
		ts := c.tokenState()
		ts.mu.Lock()
		ts.cachedToken = "still-valid-near-expiry"
		ts.tokenExpiry = time.Now().Add(4 * time.Minute)
		ts.tokenRawExpiry = time.Now().Add(5 * time.Minute)
		ts.proactiveTriggered = false
		ts.proactiveRetryAfter = time.Time{}
		ts.mu.Unlock()

		responseDelay.Store(int64(120 * time.Millisecond))
		callStart := time.Now()
		immTok, err := c.GetAccessToken(ctx)
		callDur := time.Since(callStart)
		if err != nil || immTok != "still-valid-near-expiry" {
			t.Fatalf("expected immediate cached token return during proactive refresh window, got tok=%q err=%v", immTok, err)
		}
		if callDur > 40*time.Millisecond {
			t.Fatalf("expected proactive refresh not to block caller (want <40ms while server sleeps 120ms), took %v", callDur)
		}

		ts.bgWG.Wait()
		responseDelay.Store(0)
		refreshedTok, err := c.GetAccessToken(ctx)
		if err != nil || refreshedTok != "pooled-tok-2" {
			t.Fatalf("expected background proactive refresh to update cached token to pooled-tok-2, got tok=%q err=%v", refreshedTok, err)
		}
	})
}

func TestWave2DataPlaneAndScopeHardening(t *testing.T) {
	ctx := context.Background()

	t.Run("and_S-4_LiveTail_0600_permissions_zero_tmp_and_tamper_redownload", func(t *testing.T) {
		srv, backend := newFakeGCSServer(t)
		chunkSize := int64(64 * 1024)
		writer := newTestGCSClient(srv, "lt-bkt", "hibernaut", chunkSize)
		hmacKey := []byte("0123456789abcdef0123456789abcdef")
		writer.SetManifestHMACKeys(hmacKey, nil, true)

		srcBase := t.TempDir()
		snapID := newTestShardedSnapshotID("w2-livetail", time.Now())
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		sess, err := writer.StartPipelinedUpload(ctx, srcBase, snapID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sess.StartSidecarStreaming(finalDir)

		origCarrier := bytes.Repeat([]byte("ABCD1234"), int(chunkSize)*2/8)
		carrierPath := filepath.Join(finalDir, "carriers", "cuinterpose-carrier-701.bin")
		if err := os.WriteFile(carrierPath, origCarrier, 0o600); err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		var wmBuf [8]byte
		binary.LittleEndian.PutUint64(wmBuf[:], uint64(len(origCarrier)))
		if err := os.WriteFile(carrierPath+".wm", wmBuf[:], 0o600); err != nil {
			sess.Abort()
			t.Fatal(err)
		}

		// Wait until sidecar streaming has uploaded part.0001 while gcs-index.json is still uncommitted!
		part1Prefix := "hibernaut/" + snapID + "/trainer/chunks/carriers/cuinterpose-carrier-701.bin.part.0001"
		upDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(upDeadline) {
			found := false
			backend.mu.RLock()
			for k := range backend.buckets["lt-bkt"] {
				if strings.HasPrefix(k, part1Prefix) {
					found = true
					break
				}
			}
			backend.mu.RUnlock()
			if found {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}

		dstBase := t.TempDir()
		reader := newTestGCSClient(srv, "lt-bkt", "hibernaut", chunkSize)
		reader.SetManifestHMACKeys(hmacKey, nil, true)
		reader.LiveTailEnabled = true
		reader.LiveTailMinLagChunks = 0

		dstDir, err := nsmount.ResolveArtifactPath(dstBase, snapID, "trainer")
		if err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		tailDir := dstDir + ".tailing"
		tailedFile := filepath.Join(tailDir, "carriers", "cuinterpose-carrier-701.bin")

		reader.EnsureLiveTail(ctx, dstBase, snapID, "trainer", logr.Discard())
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if fi, stErr := os.Stat(tailedFile); stErr == nil && fi.Size() >= int64(len(origCarrier)) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		reader.stopLiveTailForPromotion(snapID, "trainer")

		fi, err := os.Stat(tailedFile)
		if err != nil {
			sess.Abort()
			t.Fatalf("expected tailed carrier to exist in %s: %v", tailDir, err)
		}
		if perm := fi.Mode().Perm(); perm != 0o600 {
			sess.Abort()
			t.Fatalf("expected LiveTail file mode 0600, got %04o", perm)
		}
		_ = filepath.WalkDir(tailDir, func(p string, d os.DirEntry, _ error) error {
			if d != nil && strings.Contains(d.Name(), ".tmp") {
				t.Errorf("unexpected temporary file left in LiveTail staging dir: %s", p)
			}
			return nil
		})

		// Commit the snapshot on GCS.
		if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte(`{"version":1}`), 0o600); err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-ok"), 0o644); err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		if _, err := sess.Finish(ctx); err != nil {
			t.Fatal(err)
		}

		// Tamper with byte 0 of the LiveTail file on disk before promotion -> DownloadSnapshot must detect
		// the CRC32C mismatch on the promoted tailed chunk and re-download the clean chunk from GCS!
		f, err := os.OpenFile(tailedFile, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.WriteAt([]byte{0xff, 0xfe, 0xfd, 0xfc}, 0)
		_ = f.Close()

		if _, err := reader.DownloadSnapshot(ctx, dstBase, snapID, "trainer", logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot after local tailed-chunk tamper failed: %v", err)
		}
		repaired, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-701.bin"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(repaired, origCarrier) {
			t.Fatalf("expected DownloadSnapshot to re-fetch clean chunk after .tailed.json tamper")
		}
	})

	t.Run("rejection", func(t *testing.T) {
		srv, _ := newFakeGCSServer(t)
		keyOld := []byte("old-hmac-key-0123456789abcdef012")
		keyNew := []byte("new-hmac-key-fedcba9876543210987")

		oldClient := newTestGCSClient(srv, "ws-bkt", "hibernaut", 64*1024)
		oldClient.SetManifestHMACKeys(keyOld, nil, true)

		st := WorkloadState{
			LogicalKey:     "default/train-job",
			Namespace:      "default",
			LastSnapshotID: "1234-snap-good-1760000100",
			Phase:          "Suspended",
			UpdatedAt:      time.Now().UTC(),
		}
		if err := oldClient.SaveWorkloadState(ctx, st); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		rotatedClient := newTestGCSClient(srv, "ws-bkt", "hibernaut", 64*1024)
		rotatedClient.SetManifestHMACKeys(keyNew, keyOld, true)

		loaded, err := rotatedClient.LoadWorkloadState(ctx, st.LogicalKey)
		if err != nil || loaded == nil || loaded.LastSnapshotID != st.LastSnapshotID {
			t.Fatalf("expected rotated client to accept state.json signed with previous key: loaded=%+v err=%v", loaded, err)
		}

		// Tamper with LastSnapshotID without re-signing -> both LoadWorkloadState and ReferencedWorkloadSnapshots reject!
		tampered := *loaded
		tampered.LastSnapshotID = "9999-attacker-snap-1760000200"
		rawTampered, _ := json.Marshal(tampered)
		rawWriter := newTestGCSClient(srv, "ws-bkt", "hibernaut", 64*1024)
		if err := rawWriter.uploadBytesWithRetry(ctx, rotatedClient.workloadStateObjectName(st.LogicalKey), rawTampered, "application/json"); err != nil {
			t.Fatal(err)
		}
		if _, err := rotatedClient.LoadWorkloadState(ctx, st.LogicalKey); err == nil || !strings.Contains(err.Error(), "HMAC-SHA256 verification failed") {
			t.Fatalf("expected LoadWorkloadState to reject tampered state.json, got %v", err)
		}
		if _, err := rotatedClient.ReferencedWorkloadSnapshots(ctx, time.Hour); err == nil || !strings.Contains(err.Error(), "HMAC-SHA256 verification failed") {
			t.Fatalf("expected ReferencedWorkloadSnapshots to reject active tampered state.json, got %v", err)
		}
	})

	t.Run("sibling_container_shareProcessNamespace_rejected_while_child_in_same_cgroup_accepted", func(t *testing.T) {
		origInoFn := readPIDNamespaceInodeFn
		origCgFn := readProcessCgroupPathFn
		defer func() {
			readPIDNamespaceInodeFn = origInoFn
			readProcessCgroupPathFn = origCgFn
		}()

		selfPID := os.Getpid()
		nsByPID := map[int]uint64{
			selfPID: 4026531836, // Host PID namespace
			100001:  4026539999, // Shared pod PID namespace
			100002:  4026539999, // Forked child in container A
			200001:  4026539999, // Sibling container B sharing PID namespace
		}
		cgByPID := map[int]string{
			selfPID: "/system.slice/hibernaut-agent",
			100001:  "/kubepods.slice/pod123/cri-containerd-aaa.scope",
			100002:  "/kubepods.slice/pod123/cri-containerd-aaa.scope/slurm_step_0",
			200001:  "/kubepods.slice/pod123/cri-containerd-bbb-sidecar.scope",
		}
		readPIDNamespaceInodeFn = func(pid int) uint64 { return nsByPID[pid] }
		readProcessCgroupPathFn = func(pid int) string { return cgByPID[pid] }

		sess := &PipelinedUploadSession{pageSrv: &directPageServer{}}
		if sess.isAllowedDirectDumpPID(100001) {
			t.Fatalf("expected nil allowlist to fail closed before SetAllowedDirectDumpScope")
		}
		sess.SetAllowedDirectDumpScope([]int{100001}, nil)
		if !sess.isAllowedDirectDumpPID(100001) {
			t.Fatalf("expected root PID 100001 to be allowed")
		}
		if !sess.isAllowedDirectDumpPID(100002) {
			t.Fatalf("expected forked child PID 100002 inside same PID-ns and container cgroup subtree to be allowed")
		}
		if sess.isAllowedDirectDumpPID(200001) {
			t.Fatalf("expected sibling container PID 200001 in different container cgroup to be rejected despite shared PID-ns")
		}
	})

	t.Run("Tier1_and_regression_checks", func(t *testing.T) {
		origBudget := NodeMemoryBudgetBytes()
		t.Cleanup(func() { SetNodeMemoryBudgetBytes(origBudget) })

		SetNodeMemoryBudgetBytes(2 * 1024 * 1024 * 1024) // 2 GiB -> 1.2 GiB raw, 600 MiB dl-raw, 800 MiB comp
		srv, _ := newFakeGCSServer(t)
		client := newTestGCSClient(srv, "tier1-bkt", "hibernaut", 64*1024)

		srcBase := t.TempDir()
		finalDir, err := nsmount.ResolveArtifactPath(srcBase, "snap-tier1", "trainer")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(finalDir, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-tier1"), 0o600)
		_ = os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o600)

		sess, err := client.StartPipelinedUpload(ctx, srcBase, "snap-tier1", "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		if sess.compByteLimiter != activeNodeCompPool() {
			sess.Abort()
			t.Fatalf("expected StartPipelinedUpload to wire activeNodeCompPool, got %p!= %p", sess.compByteLimiter, activeNodeCompPool())
		}

		// Open a pre-handover stray TCP connection that even sends a valid OPEN2 frame BEFORE handover;
		// AcquirePageServerClientFile must evict it cleanly without poisoning s.firstErr!
		strayConn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
		if err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		var openHdr [32]byte
		binary.LittleEndian.PutUint32(openHdr[0:4], psCmdOpen2)
		binary.LittleEndian.PutUint64(openHdr[24:32], (uint64(99)<<8)|psTypePID)
		_, _ = strayConn.Write(openHdr[:])
		var ack [1]byte
		_, _ = io.ReadFull(strayConn, ack[:])

		psFile, err := sess.AcquirePageServerClientFile()
		if err != nil {
			_ = strayConn.Close()
			sess.Abort()
			t.Fatalf("AcquirePageServerClientFile: %v", err)
		}
		// Stray pre-handover socket must reach EOF/closed promptly.
		_ = strayConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, sErr := strayConn.Read(ack[:]); sErr == nil {
			_ = strayConn.Close()
			_ = psFile.Close()
			sess.Abort()
			t.Fatalf("expected pre-handover connection to be closed on AcquirePageServerClientFile")
		}
		_ = strayConn.Close()

		realConn, err := net.FileConn(psFile)
		_ = psFile.Close()
		if err != nil {
			sess.Abort()
			t.Fatal(err)
		}
		var closeHdr [32]byte
		binary.LittleEndian.PutUint32(closeHdr[0:4], psCmdClose)
		if _, err := realConn.Write(closeHdr[:]); err != nil {
			_ = realConn.Close()
			sess.Abort()
			t.Fatal(err)
		}
		var closeStatus [4]byte
		if _, err := io.ReadFull(realConn, closeStatus[:]); err != nil {
			_ = realConn.Close()
			sess.Abort()
			t.Fatal(err)
		}
		_ = realConn.Close()
		if _, err := sess.Finish(ctx); err != nil {
			t.Fatalf("Finish after pre-handover eviction failed: %v", err)
		}

		// Download raw-pool sub-limiter is capped at <= 50% of activeNodeRawPool().
		dlPool := activeNodeDownloadRawPool()
		rawPool := activeNodeRawPool()
		if dlPool == nil || rawPool == nil || dlPool.LimitBytes() > rawPool.LimitBytes()/2 {
			t.Fatalf("expected dlRawPool <= 50%% of rawPool, got dl=%d raw=%d", dlPool.LimitBytes(), rawPool.LimitBytes())
		}

		// verifyExistingImmutableObjectOn412 rejects same-size same-CRC32C object with mismatched SHA-256!
		origPayload := []byte("real-criu-pagemap-bytes-01234567")
		origCRC := crc32.Checksum(origPayload, castagnoliTable)
		if err := client.uploadBytesWithRetry(ctx, "hibernaut/collision-test.bin", origPayload, "application/octet-stream"); err != nil {
			t.Fatal(err)
		}
		wrongSHA := strings.Repeat("a", 64)
		if vErr := client.verifyExistingImmutableObjectOn412(ctx, "hibernaut/collision-test.bin", int64(len(origPayload)), origCRC, wrongSHA); vErr == nil || !errors.Is(vErr, ErrPreconditionFailed) {
			t.Fatalf("expected HTTP 412 check to reject SHA-256 mismatch even when size and CRC32C match, got %v", vErr)
		}

		// verifyExistingImmutableObjectOn412 rejects missing/zero generation, stale timeCreated,
		// pins ?alt=media&generation=<gen> on SHA-256 check, and rejects unhedged attempt-0 pre-squatted pages-*.img!
		var seenMediaGen atomic.Value
		sumOrig := sha256.Sum256(origPayload)
		origSHAHex := hex.EncodeToString(sumOrig[:])
		genMode := "valid"
		genSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("alt") == "media" {
				seenMediaGen.Store(r.URL.Query().Get("generation"))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(origPayload)
				return
			}
			crcB64 := encodeCRC32CBase64(origCRC)
			genField := "42"
			createdField := time.Now().UTC().Format(time.RFC3339Nano)
			switch genMode {
			case "zero":
				genField = "0"
			case "stale":
				createdField = time.Now().UTC().Add(-3 * time.Hour).Format(time.RFC3339Nano)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        "hibernaut/gen-check.bin",
				"bucket":      "tier1-bkt",
				"size":        fmt.Sprintf("%d", len(origPayload)),
				"crc32c":      crcB64,
				"generation":  genField,
				"timeCreated": createdField,
			})
		}))
		defer genSrv.Close()
		genClient := newTestGCSClient(genSrv, "tier1-bkt", "hibernaut", 64*1024)
		if vErr := genClient.verifyExistingImmutableObjectOn412(ctx, "hibernaut/gen-check.bin", int64(len(origPayload)), origCRC, origSHAHex); vErr != nil {
			t.Fatalf("expected valid generation=42 HTTP 412 verification to pass, got %v", vErr)
		}
		if gotGen, _ := seenMediaGen.Load().(string); gotGen != "42" {
			t.Fatalf("expected?alt=media SHA-256 check to pin generation=42, got %q", gotGen)
		}
		genMode = "zero"
		if vErr := genClient.verifyExistingImmutableObjectOn412(ctx, "hibernaut/gen-check.bin", int64(len(origPayload)), origCRC, origSHAHex); vErr == nil || !errors.Is(vErr, ErrPreconditionFailed) {
			t.Fatalf("expected generation=0 to fail closed on HTTP 412, got %v", vErr)
		}
		genMode = "stale"
		if vErr := genClient.verifyExistingImmutableObjectOn412(ctx, "hibernaut/gen-check.bin", int64(len(origPayload)), origCRC, origSHAHex); vErr == nil || !errors.Is(vErr, ErrPreconditionFailed) {
			t.Fatalf("expected stale (>2h) object creation timestamp to fail closed on HTTP 412, got %v", vErr)
		}

		// Pre-squatted page-server chunk on unhedged attempt 0 in an active PipelinedUploadSession must fail closed!
		squatUID := "snap-squat-attempt0"
		squatDir, _ := nsmount.ResolveArtifactPath(srcBase, squatUID, "trainer")
		_ = os.MkdirAll(squatDir, 0o755)
		squatSess, err := client.StartPipelinedUpload(ctx, srcBase, squatUID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		squatObj := squatSess.basePrefix + "/chunks/pages-65537.img.part.0000"
		if err := client.uploadBytesWithRetry(ctx, squatObj, origPayload, "application/octet-stream"); err != nil {
			squatSess.Abort()
			t.Fatal(err)
		}
		if _, _, sqErr := client.uploadMemSliceWithSession(ctx, squatSess, squatObj, origPayload, true, false); sqErr == nil || !errors.Is(sqErr, ErrPreconditionFailed) {
			squatSess.Abort()
			t.Fatalf("expected pre-squatted page-server chunk on unhedged attempt 0 to fail closed, got %v", sqErr)
		}
		squatSess.Abort()

		// nextUploadTask exits immediately when abortCh is closed during pageStreamActive.
		abortSess := &PipelinedUploadSession{
			taskCh:        make(chan uploadTask, 1),
			sidecarTaskCh: make(chan uploadTask, 1),
			scanDoneCh:    make(chan struct{}),
			abortCh:       make(chan struct{}),
		}
		abortSess.pageStreamActive.Store(true)
		close(abortSess.abortCh)
		doneSpin := make(chan bool, 1)
		go func() {
			_, _, _, ok := abortSess.nextUploadTask(abortSess.taskCh, abortSess.sidecarTaskCh, false)
			doneSpin <- ok
		}()
		select {
		case ok := <-doneSpin:
			if ok {
				t.Fatalf("expected nextUploadTask to return ok=false on closed abortCh")
			}
		case <-time.After(250 * time.Millisecond):
			t.Fatalf("nextUploadTask hung or spun on closed abortCh")
		}
	})
}

func TestValidateBucketName(t *testing.T) {
	valid := []string{"my-hibernaut-bucket", "bkt_01.prod", "abc"}
	for _, b := range valid {
		if err := ValidateBucketName(b); err != nil {
			t.Fatalf("expected %q to be valid, got %v", b, err)
		}
	}
	invalid := []string{
		"",
		"   ",
		"<YOUR_GCS_SNAPSHOT_BUCKET>",
		"gs://my-bucket",
		"My-Uppercase-Bucket",
		"ab",
		"-leading-dash",
		"trailing-dash-",
		"bucket/with/slash",
	}
	for _, b := range invalid {
		if err := ValidateBucketName(b); err == nil {
			t.Fatalf("expected %q to be rejected by ValidateBucketName", b)
		}
	}
}

func TestAtomicFirstErrHeterogeneousConcreteErrorTypes(t *testing.T) {
	var fe atomicFirstErr
	errs := []error{
		context.DeadlineExceeded,
		&gcsHTTPStatusError{StatusCode: 503, Op: "probe"},
		os.ErrPermission,
		fmt.Errorf("wrapped: %w", io.ErrUnexpectedEOF),
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		e := errs[i%len(errs)]
		go func() {
			defer wg.Done()
			fe.StoreIfNil(e)
		}()
	}
	wg.Wait()
	if got := fe.Load(); got == nil {
		t.Fatalf("expected first error to be recorded")
	}
}

func TestSidecarHolePunchHighRAMSkipAndPooledSectionReader(t *testing.T) {
	ctx := context.Background()
	srv, _ := newFakeGCSServer(t)

	// 1. Verify shouldPunchSidecarChunk skips hole-punching when MemAvailable >= threshold
	// and engages hole-punching when MemAvailable OR staging filesystem Bavail drops below threshold.
	origStatfs := statfsStagingFn
	t.Cleanup(func() { statfsStagingFn = origStatfs })
	var fakeFSBavailGiB atomic.Int64
	fakeFSBavailGiB.Store(600) // 600 GiB free out of 1536 GiB tmpfs (>= max(128 GiB, 384 GiB))
	statfsStagingFn = func(_ string, buf *unix.Statfs_t) error {
		const blockSize = 4096
		const totalBlocks = (1536 * 1024 * 1024 * 1024) / blockSize
		availBlocks := uint64((fakeFSBavailGiB.Load() * 1024 * 1024 * 1024) / blockSize)
		*buf = unix.Statfs_t{
			Type:   unix.TMPFS_MAGIC,
			Bsize:  blockSize,
			Blocks: totalBlocks,
			Bavail: availBlocks,
			Bfree:  availBlocks,
		}
		return nil
	}

	memFile := filepath.Join(t.TempDir(), "meminfo")
	writeMem := func(availGiB int64) {
		raw := fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\n", 1880*1024*1024, availGiB*1024*1024)
		if err := os.WriteFile(memFile, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeMem(400) // 400 GiB available >= 256 GiB default threshold

	client := newTestGCSClient(srv, "local-usc1", "hibernaut-ram-skip", 5*1024*1024)
	client.SidecarHolePunchEnabled = true
	client.ProcMeminfoPath = memFile
	client.SkipSidecarHolePunchMinAvailBytes = DefaultSkipSidecarHolePunchMinAvailBytes

	sessHigh, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-ram-high", "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sessHigh.Abort)
	if sessHigh.shouldPunchSidecarChunk() {
		t.Fatalf("expected shouldPunchSidecarChunk=false when MemAvailable is 400 GiB and tmpfs Bavail is 600 GiB")
	}

	// MemAvailable stays 400 GiB (>= 256 GiB), but tmpfs Bavail drops to 64 GiB (< max(128 GiB, totalFS/4)):
	// shouldPunchSidecarChunk MUST return true to prevent tmpfs ENOSPC!
	fakeFSBavailGiB.Store(64)
	sessLowFS, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-fs-low", "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sessLowFS.Abort)
	if !sessLowFS.shouldPunchSidecarChunk() {
		t.Fatalf("expected shouldPunchSidecarChunk=true when tmpfs Bavail is 64 GiB despite 400 GiB MemAvailable")
	}
	fakeFSBavailGiB.Store(600)

	writeMem(128) // 128 GiB available < 256 GiB threshold
	sessLow, err := client.StartPipelinedUpload(ctx, t.TempDir(), "snap-ram-low", "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sessLow.Abort)
	if !sessLow.shouldPunchSidecarChunk() {
		t.Fatalf("expected shouldPunchSidecarChunk=true when MemAvailable is 128 GiB (< 256 GiB)")
	}

	// 2. Verify > 4 MiB incompressible file-backed upload through pooledSectionReader round-trips byte-for-byte.
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("w4-pooled-section", time.Now())
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
		t.Fatal(err)
	}
	payload := makeIncompressibleBlock(9*1024*1024+12345, 4242)
	if err := os.WriteFile(filepath.Join(finalDir, "carriers", "cuinterpose-carrier-1.bin"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	upSess, err := client.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := upSess.Finish(ctx); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	got, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-1.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("pooledSectionReader carrier round-trip mismatch (err=%v, len=%d want=%d)", err, len(got), len(payload))
	}
}

func TestStreamedMemSliceHashingAndMultiConnPrewarm(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(512 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut-stream-mem", chunkSize)
	client.ChunkCompressionEnabled = true

	// 1. Verify streamed raw memBuf upload computes exact CRC32C and SHA-256 on the wire,
	// handles HTTP 412 idempotent match cleanly, and rejects HTTP 412 SHA-256 collision/tampering.
	rawA := makeIncompressibleBlock(int(chunkSize), 9191)
	wantCRCA := crc32.Checksum(rawA, castagnoliTable)
	sumA := sha256.Sum256(rawA)
	wantSHAA := hex.EncodeToString(sumA[:])

	objName := "hibernaut-stream-mem/snap-mem-412/trainer/chunks/pages-1.img.part.0000"
	gotCRC, gotSHA, err := client.uploadMemSliceWithSession(ctx, nil, objName, rawA, true, false)
	if err != nil {
		t.Fatalf("uploadMemSliceWithSession primary failed: %v", err)
	}
	if gotCRC != wantCRCA || gotSHA != wantSHAA {
		t.Fatalf("streamed memBuf digest mismatch: crc=%08x/%08x sha=%s/%s", gotCRC, wantCRCA, gotSHA, wantSHAA)
	}

	// Idempotent HTTP 412 replay with identical bytes must succeed and return full CRC32C + SHA-256.
	gotCRC2, gotSHA2, err := client.uploadMemSliceWithSession(ctx, nil, objName, rawA, true, false)
	if err != nil {
		t.Fatalf("uploadMemSliceWithSession idempotent 412 failed: %v", err)
	}
	if gotCRC2 != wantCRCA || gotSHA2 != wantSHAA {
		t.Fatalf("streamed memBuf 412 digest mismatch: crc=%08x/%08x sha=%s/%s", gotCRC2, wantCRCA, gotSHA2, wantSHAA)
	}

	// Tamper stored object bytes while keeping same length -> HTTP 412 verification must fail closed.
	tampered := bytes.Clone(rawA)
	tampered[123] ^= 0xff
	backend.mu.Lock()
	backend.buckets["local-usc1"][objName] = fakeGCSObject{
		data:    tampered,
		crc32c:  encodeCRC32CBase64(crc32.Checksum(tampered, castagnoliTable)),
		created: time.Now().UTC(),
	}
	backend.mu.Unlock()
	if _, _, err := client.uploadMemSliceWithSession(ctx, nil, objName, rawA, true, false); err == nil {
		t.Fatalf("expected uploadMemSliceWithSession HTTP 412 verification to reject tampered existing chunk")
	}

	// 2. Verify PrewarmConnections(ctx, 12) opens multiple distinct keep-alive TCP connections per shard.
	var newConns atomic.Int32
	tlsSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"kind":"storage#objects"}`))
	}))
	tlsSrv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			newConns.Add(1)
		}
	}
	tlsSrv.StartTLS()
	defer tlsSrv.Close()

	t.Setenv("GCE_ACCESS_TOKEN", "warm-token")
	baseClient := tlsSrv.Client()
	baseTr := baseClient.Transport.(*http.Transport)
	shards := make([]*http.Client, 3)
	for i := range shards {
		tr := baseTr.Clone()
		tr.MaxIdleConns = 32
		tr.MaxIdleConnsPerHost = 32
		tr.MaxConnsPerHost = 32
		tr.ForceAttemptHTTP2 = false
		shards[i] = &http.Client{Transport: tr}
	}
	warmClient := &Client{
		Bucket:      "warm-bkt",
		Prefix:      "hibernaut",
		BaseURL:     tlsSrv.URL,
		httpClient:  shards[0],
		httpClients: shards,
	}
	if err := warmClient.PrewarmConnections(ctx, 12); err != nil {
		t.Fatalf("PrewarmConnections(12) failed: %v", err)
	}
	if got := newConns.Load(); got != 12 {
		t.Fatalf("expected PrewarmConnections(12) across 3 HTTP/1.1 shards to open 12 distinct TLS connections, got %d", got)
	}
}
