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
	"encoding/base64"
	"encoding/json"
	"errors"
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
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestDownloadManifestBytesHMACAndNotFound(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	f := newFaultInjectingGCSServer(t)

	hmacKey := []byte("0123456789abcdef0123456789abcdef")
	baseClient := NewClient("test-bkt", "hibernaut")
	baseClient.NamespaceIsolation = true
	baseClient.BaseURL = f.srv.URL
	baseClient.ChunkSize = 256 * 1024
	baseClient.RequireSignedManifests = true
	baseClient.ManifestHMACKey = hmacKey
	client := baseClient.WithNamespace("ml-team")

	// 1. Missing manifest returns ErrManifestNotFound.
	_, err := client.DownloadManifestBytes(ctx, "01aa-snap-missing", "trainer")
	if !errors.Is(err, ErrManifestNotFound) {
		t.Fatalf("expected ErrManifestNotFound for absent manifest.yaml, got %v", err)
	}

	// 2. Committed snapshot with signed gcs-index.json + manifest.yaml.hmac verifies cleanly,
	//    and tampering with manifest.yaml in GCS is rejected.
	snapID := "01aa-snap-signed"
	srcBase := t.TempDir()
	artDir, err := nsmount.ResolveArtifactPath(srcBase, snapID, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(artDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestData := []byte("artifact:\n  contentUID: " + snapID + "\n  containerName: trainer\nk8s:\n  podName: trainer-0\n")
	if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), manifestData, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o644); err != nil {
		t.Fatal(err)
	}
	sess, err := client.StartPipelinedUpload(ctx, srcBase, snapID, "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatal(err)
	}

	gotBytes, err := client.DownloadManifestBytes(ctx, snapID, "trainer")
	if err != nil {
		t.Fatalf("DownloadManifestBytes on valid signed snapshot failed: %v", err)
	}
	if string(gotBytes) != string(manifestData) {
		t.Fatalf("manifest mismatch: got %q, want %q", string(gotBytes), string(manifestData))
	}

	// Tamper with manifest.yaml object in GCS: DownloadManifestBytes must reject HMAC/SHA-256 mismatch.
	manifestObj := client.objectPrefix(snapID, "trainer") + "/files/manifest.yaml"
	f.seedObject("test-bkt", manifestObj, []byte("artifact:\n  contentUID: "+snapID+"\n  containerName: tampered\n"))
	if _, err := client.DownloadManifestBytes(ctx, snapID, "trainer"); err == nil {
		t.Fatal("expected DownloadManifestBytes to reject tampered manifest.yaml")
	}

	// 3. In-progress upload (no gcs-index.json yet, only manifest.yaml + manifest.yaml.hmac)
	//    verifies standalone .hmac signature cleanly and rejects unsigned manifests when RequireSignedManifests=true.
	inProgSnap := "02bb-snap-inprog"
	inProgManifestObj := client.objectPrefix(inProgSnap, "trainer") + "/files/manifest.yaml"
	inProgRaw := []byte("artifact:\n  contentUID: " + inProgSnap + "\n  containerName: trainer\n")
	f.seedObject("test-bkt", inProgManifestObj, inProgRaw)

	if _, err := client.DownloadManifestBytes(ctx, inProgSnap, "trainer"); err == nil || !strings.Contains(strings.ToLower(err.Error()), "hmac") {
		t.Fatalf("expected unsigned in-progress manifest to fail when RequireSignedManifests=true, got %v", err)
	}

	sig := ComputeManifestBytesHMAC(inProgSnap, "trainer", "ml-team", inProgRaw, hmacKey)
	f.seedObject("test-bkt", client.objectPrefix(inProgSnap, "trainer")+"/manifest.yaml.hmac", []byte(sig+"\n"))
	gotInProg, err := client.DownloadManifestBytes(ctx, inProgSnap, "trainer")
	if err != nil || string(gotInProg) != string(inProgRaw) {
		t.Fatalf("expected standalone manifest.yaml.hmac verification to succeed, got %q (err=%v)", string(gotInProg), err)
	}
}

func TestEphemeralSpillover20PercentNodefsFloor(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	origStatfs := statfsStagingFn
	t.Cleanup(func() { statfsStagingFn = origStatfs })

	tmpfsDir := filepath.Join(t.TempDir(), "checkpoints")
	ephemDir := filepath.Join(t.TempDir(), "ephemeral-staging")
	if err := os.MkdirAll(tmpfsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(ephemDir, 0o700); err != nil {
		t.Fatal(err)
	}
	meminfoPath := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   4194304 kB\n"), 0o644)

	const totalNodefsBlocks = uint64(100000) // 100,000 * 4096 = ~400 MiB
	var ephemFreeBlocks atomic.Uint64
	ephemFreeBlocks.Store(21000) // 21% free initially

	statfsStagingFn = func(path string, buf *unix.Statfs_t) error {
		clean := filepath.Clean(path)
		if strings.HasPrefix(clean, filepath.Clean(tmpfsDir)) {
			// Tight tmpfs forces DownloadSnapshot to attempt /ephemeral-staging spillover.
			*buf = unix.Statfs_t{
				Type:   unix.TMPFS_MAGIC,
				Bsize:  4096,
				Blocks: 10000,
				Bavail: 50,
			}
			return nil
		}
		*buf = unix.Statfs_t{
			Type:   0xef53, // ext4 boot nodefs
			Bsize:  4096,
			Blocks: totalNodefsBlocks,
			Bavail: ephemFreeBlocks.Load(),
		}
		return nil
	}

	// Requiring 8,000 blocks (8%) on 21% free nodefs leaves 13% < 20% floor -> MUST fail!
	if _, err := ReserveEphemeralSpilloverBytes(ephemDir, 8000*4096); err == nil || !strings.Contains(err.Error(), "20% floor") {
		t.Fatalf("expected ReserveEphemeralSpilloverBytes to reject spillover dropping below 20%% floor, got %v", err)
	}

	// With 35% free (35,000 blocks), requiring 8,000 blocks leaves 27% >= 20% floor -> succeeds!
	ephemFreeBlocks.Store(35000)
	res, err := ReserveEphemeralSpilloverBytes(ephemDir, 8000*4096)
	if err != nil {
		t.Fatalf("expected ReserveEphemeralSpilloverBytes to succeed with 27%% remaining free space, got %v", err)
	}
	res.Release()

	// Verify DownloadSnapshot refuses spillover when boot nodefs would drop below 20%.
	f := newFaultInjectingGCSServer(t)
	c := NewClient("test-bkt", "hibernaut")
	c.RequireSignedManifests = false
	c.BaseURL = f.srv.URL
	c.ChunkSize = 256 * 1024
	c.ProcMeminfoPath = meminfoPath
	c.EphemeralStagingBasePath = ephemDir

	seedRoot := t.TempDir()
	snapID := "01aa-snap-spillover"
	seedDir, _ := nsmount.ResolveArtifactPath(seedRoot, snapID, "trainer")
	_ = os.MkdirAll(filepath.Join(seedDir, "checkpoint"), 0o755)
	_ = os.WriteFile(filepath.Join(seedDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+snapID+"\n  containerName: trainer\n"), 0o644)
	_ = os.WriteFile(filepath.Join(seedDir, "pstree.img"), []byte("pstree"), 0o644)
	nonZeroPages := make([]byte, 512*1024)
	for i := range nonZeroPages {
		nonZeroPages[i] = byte((i*17 + 5) & 0xff)
	}
	_ = os.WriteFile(filepath.Join(seedDir, "checkpoint", "pages-1.img"), nonZeroPages, 0o644)
	upSess, err := c.StartPipelinedUpload(ctx, seedRoot, snapID, "trainer", logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := upSess.Finish(ctx); err != nil {
		t.Fatal(err)
	}

	ephemFreeBlocks.Store(19500) // 19.5% free (< 20% floor)
	if _, dlErr := c.DownloadSnapshot(ctx, tmpfsDir, snapID, "trainer", logr.Discard()); dlErr == nil || !strings.Contains(dlErr.Error(), "20% floor") {
		t.Fatalf("expected DownloadSnapshot spillover rejected by 20%% boot nodefs floor, got %v", dlErr)
	}
}

func TestSharedCompressionSemaphoreAndLiveTailRawPool(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	f := newFaultInjectingGCSServer(t)

	SetNodeCompressionSlotsForTest(2)
	t.Cleanup(func() { SetNodeCompressionSlotsForTest(0) })

	semA := sharedNodeCompSem()
	semB := sharedNodeCompSem()
	if semA != semB || cap(semA) != 2 {
		t.Fatalf("expected process-wide shared compression semaphore of capacity 2, got cap=%d same=%v", cap(semA), semA == semB)
	}

	resetSharedDefaultCompLimiterForTest()
	t.Cleanup(resetSharedDefaultCompLimiterForTest)
	limA := sharedDefaultCompLimiter(128 * 1024 * 1024)
	limB := sharedDefaultCompLimiter(128 * 1024 * 1024)
	if limA != limB {
		t.Fatal("expected sharedDefaultCompLimiter to share single node-wide limiter across sessions")
	}

	// Run two concurrent co-packed PipelinedUploadSessions and verify both complete cleanly
	// while sharing the 2-slot node compression semaphore.
	makeUploadClient := func() *Client {
		c := NewClient("test-bkt", "hibernaut")
		c.RequireSignedManifests = false
		c.BaseURL = f.srv.URL
		c.ChunkSize = 256 * 1024
		c.Concurrency = 6
		c.ChunkCompressionEnabled = true
		return c
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for idx, snapID := range []string{"01aa-snap-copack-a", "02bb-snap-copack-b"} {
		wg.Add(1)
		go func(i int, sid string) {
			defer wg.Done()
			base := t.TempDir()
			artDir, err := nsmount.ResolveArtifactPath(base, sid, "trainer")
			if err != nil {
				errCh <- err
				return
			}
			if err := os.MkdirAll(filepath.Join(artDir, "checkpoint"), 0o755); err != nil {
				errCh <- err
				return
			}
			_ = os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+sid+"\n  containerName: trainer\n"), 0o644)
			_ = os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o644)
			buf := make([]byte, 768*1024)
			for j := range buf {
				buf[j] = byte((j/64 + i) & 0x0f) // compressible payload
			}
			_ = os.WriteFile(filepath.Join(artDir, "checkpoint", "pages-1.img"), buf, 0o644)

			c := makeUploadClient()
			sess, err := c.StartPipelinedUpload(ctx, base, sid, "trainer", logr.Discard())
			if err != nil {
				errCh <- err
				return
			}
			if sess.compSem != semA {
				sess.Abort()
				errCh <- errors.New("PipelinedUploadSession did not bind shared node compression semaphore")
				return
			}
			if _, err := sess.Finish(ctx); err != nil {
				errCh <- err
			}
		}(idx, snapID)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent co-packed StartPipelinedUpload failed: %v", err)
		}
	}

	// Verify LiveTail chunk download acquires from activeNodeRawPool(): exhausting
	// nodeRawMemoryPoolPtr blocks downloadTailChunkOnce until bytes are released.
	pool := newCompressedByteLimiter(int64(DefaultChunkSize))
	origRawPool := nodeRawMemoryPoolPtr.Load()
	nodeRawMemoryPoolPtr.Store(pool)
	t.Cleanup(func() { nodeRawMemoryPoolPtr.Store(origRawPool) })

	if err := pool.Acquire(ctx, nil, int64(DefaultChunkSize)); err != nil {
		t.Fatal(err)
	}

	tailSnap := "03cc-snap-livetail"
	ltClient := NewClient("test-bkt", "hibernaut")
	ltClient.RequireSignedManifests = false
	ltClient.BaseURL = f.srv.URL
	ltClient.ChunkSize = 256 * 1024
	chunkObj := ltClient.objectPrefix(tailSnap, "trainer") + "/chunks/checkpoint/pages-1.img.chunk.00000000"
	chunkData := []byte("live-tail-chunk-payload-bytes")
	f.seedObject("test-bkt", chunkObj, chunkData)

	outPath := filepath.Join(t.TempDir(), "pages-1.img")
	outFile, err := os.OpenFile(outPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = outFile.Close() })

	ltSess := &liveTailSession{
		client:    ltClient,
		chunkSize: 256 * 1024,
	}
	task := tailTask{
		objectName: chunkObj,
		relPath:    "checkpoint/pages-1.img",
		part:       0,
		wireSize:   int64(len(chunkData)),
		encoding:   ChunkEncodingRaw,
	}
	buf := make([]byte, 64*1024)

	shortCtx, cancelShort := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancelShort()
	if _, err := ltSess.downloadTailChunkOnce(shortCtx, outFile, task, buf); err == nil {
		pool.Release(int64(DefaultChunkSize))
		t.Fatal("expected downloadTailChunkOnce to block on exhausted activeNodeRawPool() until shortCtx expired")
	}

	pool.Release(int64(DefaultChunkSize))
	if meta, err := ltSess.downloadTailChunkOnce(ctx, outFile, task, buf); err != nil || meta.Size != int64(len(chunkData)) {
		t.Fatalf("expected downloadTailChunkOnce to succeed once activeNodeRawPool() released, got meta=%+v err=%v", meta, err)
	}
}

func TestWIRetriesNoWrongAudienceFallbackAndWorkloadStateCAS(t *testing.T) {
	ctx := context.Background()

	t.Run("Workload_Identity_STS_and_IAM_jittered_retries_and_no_DefaultKSATokenFile_fallback", func(t *testing.T) {
		origDelays := tokenExchangeRetryDelays
		tokenExchangeRetryDelays = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 10 * time.Millisecond}
		t.Cleanup(func() { tokenExchangeRetryDelays = origDelays })

		// 1. Missing ProjectedKSATokenFile with KubeAPIServerURL=="" MUST NOT fall back to DefaultKSATokenFile.
		defaultTokFile := filepath.Join(t.TempDir(), "default-ksa-token")
		_ = os.WriteFile(defaultTokFile, []byte("wrong-audience-default-ksa-jwt"), 0o600)

		cNoFallback := NewClient("test-bkt", "hibernaut")
		_, _, err := cNoFallback.mintAccessTokenOnce(ctx, &WorkloadIdentityConfig{
			WorkloadIdentityPool:  "my-proj.svc.id.goog",
			ProjectedKSATokenFile: filepath.Join(t.TempDir(), "missing-projected-token"),
			DefaultKSATokenFile:   defaultTokFile,
			KubeAPIServerURL:      "",
		})
		if err == nil || !strings.Contains(err.Error(), "no Kubernetes ServiceAccount token available") {
			t.Fatalf("expected missing projected token without KubeAPIServerURL to fail without reading DefaultKSATokenFile, got %v", err)
		}

		// 2. Transient 503 + 429 on STS and IAM generateAccessToken succeed within 3 retries.
		jwtHeader := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
		jwtClaims, _ := json.Marshal(map[string]any{
			"iss": "https://container.googleapis.com/v1/projects/my-proj/locations/us-central1/clusters/c1",
			"aud": "my-proj.svc.id.goog",
			"sub": "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
			"exp": time.Now().Add(time.Hour).Unix(),
		})
		validJWT := jwtHeader + "." + base64.RawURLEncoding.EncodeToString(jwtClaims) + ".c2ln"
		projTokFile := filepath.Join(t.TempDir(), "projected-wi-token")
		_ = os.WriteFile(projTokFile, []byte(validJWT), 0o600)

		var stsCalls atomic.Int32
		stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := stsCalls.Add(1)
			if n <= 2 {
				http.Error(w, "transient STS overload", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"access_token": "federated-sts-tok",
				"expires_in":   3600,
			})
		}))
		t.Cleanup(stsSrv.Close)

		var iamCalls atomic.Int32
		iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := iamCalls.Add(1)
			if n <= 2 {
				http.Error(w, "rate limited", http.StatusTooManyRequests)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"accessToken": "fake-impersonated-gsa-token",
				"expireTime":  time.Now().UTC().Add(45 * time.Minute).Format(time.RFC3339),
			})
		}))
		t.Cleanup(iamSrv.Close)

		cRetry := NewClient("test-bkt", "hibernaut")
		tok, exp, err := cRetry.mintAccessTokenOnce(ctx, &WorkloadIdentityConfig{
			WorkloadIdentityPool:  "my-proj.svc.id.goog",
			GCPServiceAccount:     "hibernaut-gsa@my-proj.iam.gserviceaccount.com",
			ProjectedKSATokenFile: projTokFile,
			STSTokenURL:           stsSrv.URL,
			IAMCredentialsBaseURL: iamSrv.URL,
		})
		if err != nil {
			t.Fatalf("expected STS + IAM jittered retries to recover from transient 503/429, got %v", err)
		}
		if tok != "fake-impersonated-gsa-token" || exp <= 0 {
			t.Fatalf("unexpected minted token=%q expiresIn=%d", tok, exp)
		}
		if stsCalls.Load() != 3 || iamCalls.Load() != 3 {
			t.Fatalf("expected 3 STS calls and 3 IAM calls, got sts=%d iam=%d", stsCalls.Load(), iamCalls.Load())
		}
	})

	t.Run("SaveWorkloadState_ifGenerationMatch_CAS_and_412_read_modify_merge", func(t *testing.T) {
		t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
		f := newFaultInjectingGCSServer(t)
		hmacKey := []byte("workload-state-hmac-secret-key!!")

		c := NewClient("test-bkt", "hibernaut")
		c.BaseURL = f.srv.URL
		c.ManifestHMACKey = hmacKey
		c.RequireSignedManifests = true

		// Initial create must send ifGenerationMatch=0.
		if err := c.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:           "ml-team/train-job",
			Namespace:            "ml-team",
			WorkloadKind:         "Job",
			WorkloadName:         "train-job",
			PrebuiltWorkloadName: "prebuilt-wl-1",
			ExplicitWorkloadKey:  true,
			SpecFingerprint:      "fp-v1",
			ContainerName:        "trainer",
			LastSnapshotID:       "01aa-snap-100",
			SnapshotBucket:       "test-bkt",
			Phase:                "Migrating",
			PreemptionCount:      1,
			ColdRestartCount:     0,
			FallbackPolicy:       "ColdRestart",
		}); err != nil {
			t.Fatalf("initial SaveWorkloadState failed: %v", err)
		}

		queries := f.snapshotUploadQueries()
		if len(queries) == 0 || queries[len(queries)-1].IfGenerationMatch != "0" {
			t.Fatalf("expected initial SaveWorkloadState to set ifGenerationMatch=0, got %+v", queries)
		}

		// Inject a one-shot HTTP 412 on upload while concurrently seeding a newer generation in GCS
		// (PreemptionCount=3, LastSnapshotID="03cc-snap-300"), then attempt a stale write.
		// Read-modify-merge must preserve PreemptionCount=3 and LastSnapshotID="03cc-snap-300"!
		newerState := WorkloadState{
			LogicalKey:           "ml-team/train-job",
			Namespace:            "ml-team",
			WorkloadKind:         "Job",
			WorkloadName:         "train-job",
			PrebuiltWorkloadName: "prebuilt-wl-1",
			ExplicitWorkloadKey:  true,
			SpecFingerprint:      "fp-v1",
			ContainerName:        "trainer",
			LastSnapshotID:       "03cc-snap-300",
			SnapshotBucket:       "test-bkt",
			PreviousSnapshotID:   "02bb-snap-200",
			Phase:                "Migrating",
			PreemptionCount:      3,
			ColdRestartCount:     2,
			FallbackPolicy:       "ColdRestart",
			UpdatedAt:            time.Now().UTC().Add(5 * time.Second),
		}
		sigNewer, sErr := ComputeWorkloadStateHMAC(newerState, hmacKey)
		if sErr != nil {
			t.Fatal(sErr)
		}
		newerState.HMACKeyID = DeriveHMACKeyID(hmacKey)
		newerState.HMACSHA256 = sigNewer
		newerRaw, _ := json.Marshal(newerState)
		f.seedObject("test-bkt", c.workloadStateObjectName("ml-team/train-job"), newerRaw)
		// A newer WorkloadState only ever references a committed snapshot; makes
		// the merge refuse to keep a newer-looking checkpoint whose gcs-index.json is a definitive 404.
		f.seedObject("test-bkt", c.WithNamespace("ml-team").objectPrefix("03cc-snap-300", "trainer")+"/"+indexFileName, []byte(`{"contentUID":"03cc-snap-300","namespace":"ml-team"}`))
		f.addRule(gcsFaultRule{
			Op:             "upload",
			PathContains:   "state.json",
			Kind:           faultHTTPStatus,
			StatusCode:     http.StatusPreconditionFailed,
			RemainingCount: 1,
		})

		staleAttempt := WorkloadState{
			LogicalKey:       "ml-team/train-job",
			Namespace:        "ml-team",
			WorkloadKind:     "Job",
			WorkloadName:     "train-job",
			ContainerName:    "trainer",
			LastSnapshotID:   "01aa-snap-100",
			SnapshotBucket:   "test-bkt",
			Phase:            "Resumed",
			PreemptionCount:  1,
			ColdRestartCount: 0,
			FallbackPolicy:   "ColdRestart",
			UpdatedAt:        time.Now().UTC().Add(-10 * time.Second),
		}
		if err := c.SaveWorkloadState(ctx, staleAttempt); err != nil {
			t.Fatalf("SaveWorkloadState CAS retry failed: %v", err)
		}

		loaded, err := c.LoadWorkloadState(ctx, "ml-team/train-job")
		if err != nil || loaded == nil {
			t.Fatalf("LoadWorkloadState after CAS merge failed: %v", err)
		}
		if loaded.PreemptionCount != 3 || loaded.ColdRestartCount != 2 || loaded.LastSnapshotID != "03cc-snap-300" {
			t.Fatalf("stale SaveWorkloadState clobbered newer fields: %+v", loaded)
		}
		if loaded.PrebuiltWorkloadName != "prebuilt-wl-1" || !loaded.ExplicitWorkloadKey || loaded.SpecFingerprint != "fp-v1" {
			t.Fatalf("expected workload identity fields preserved across CAS merge, got %+v", loaded)
		}
	})
}

func TestNamespaceIndexCheckSignedWorkloadStateAndWIPoolValidation(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	f := newFaultInjectingGCSServer(t)

	// 1. validateSnapshotIndexMetadata rejects empty idx.Namespace when c.Namespace != "".
	nsBase := NewClient("test-bkt", "hibernaut")
	nsBase.NamespaceIsolation = true
	nsClient := nsBase.WithNamespace("team-alpha")
	err := nsClient.validateSnapshotIndexMetadata(SnapshotIndex{
		ContentUID:    "01aa-snap-sec11",
		Namespace:     "",
		ContainerName: "trainer",
	}, "01aa-snap-sec11", "trainer")
	if err == nil || !strings.Contains(err.Error(), "namespace mismatch") {
		t.Fatalf("expected empty idx.Namespace rejected when c.Namespace is set, got %v", err)
	}

	// 2. ReferencedWorkloadSnapshots fails closed on unsigned state.json when RequireSignedManifests=true
	//    (passes !c.RequireSignedManifests instead of hardcoded true).
	strictClient := NewClient("test-bkt", "hibernaut")
	strictClient.BaseURL = f.srv.URL
	strictClient.RequireSignedManifests = true
	strictClient.ManifestHMACKey = []byte("strict-hmac-key-for-sec11-test!!")

	unsignedState := WorkloadState{
		LogicalKey:     "team-alpha/job-1",
		Namespace:      "team-alpha",
		WorkloadKind:   "Job",
		WorkloadName:   "job-1",
		LastSnapshotID: "01aa-snap-forged",
		UpdatedAt:      time.Now().UTC(),
	}
	rawUnsigned, _ := json.Marshal(unsignedState)
	unsignedObj := strictClient.workloadStateObjectName("team-alpha/job-1")
	f.seedObject("test-bkt", unsignedObj, rawUnsigned)

	refs, err := strictClient.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	if err == nil || !strings.Contains(err.Error(), "missing required HMAC-SHA256 signature") {
		t.Fatalf("expected unsigned state.json rejected when RequireSignedManifests=true, got refs=%v err=%v", refs, err)
	}
	if refs["01aa-snap-forged"] {
		t.Fatalf("unsigned state.json snapshot returned: %v", refs)
	}

	// Remove unsigned object; signed state.json IS honored when RequireSignedManifests=true.
	if err := strictClient.DeleteWorkloadState(ctx, "team-alpha/job-1"); err != nil {
		t.Fatal(err)
	}
	signedState := unsignedState
	signedState.LogicalKey = "team-alpha/job-2"
	signedState.WorkloadName = "job-2"
	signedState.LastSnapshotID = "02bb-snap-authentic"
	sigAuthentic, sigErr := ComputeWorkloadStateHMAC(signedState, strictClient.ManifestHMACKey)
	if sigErr != nil {
		t.Fatal(sigErr)
	}
	signedState.HMACKeyID = DeriveHMACKeyID(strictClient.ManifestHMACKey)
	signedState.HMACSHA256 = sigAuthentic
	rawSigned, _ := json.Marshal(signedState)
	f.seedObject("test-bkt", strictClient.workloadStateObjectName("team-alpha/job-2"), rawSigned)

	refs2, err := strictClient.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	if err != nil {
		t.Fatalf("ReferencedWorkloadSnapshots signed check failed: %v", err)
	}
	if !refs2["02bb-snap-authentic"] {
		t.Fatalf("expected authentic signed state.json snapshot protected, got %v", refs2)
	}

	// 3. IsValidWorkloadIdentityPool and IsValidWorkloadIdentityAudience enforce <project>.svc.id.goog.
	validPools := []string{
		"my-gke-project.svc.id.goog",
		"google.com:my-internal-proj.svc.id.goog",
	}
	for _, p := range validPools {
		if !IsValidWorkloadIdentityPool(p) || !IsValidWorkloadIdentityAudience(p) {
			t.Fatalf("expected pool %q to be valid", p)
		}
	}
	if !IsValidWorkloadIdentityAudience("identitynamespace:my-gke-project.svc.id.goog:https://container.googleapis.com/v1/projects/my-gke-project/locations/us-central1/clusters/c1") {
		t.Fatal("expected STS identitynamespace audience for .svc.id.goog pool to be valid")
	}
	invalidPools := []string{
		"",
		"https://kubernetes.default.svc",
		"evil.example.com",
		"../traversal.svc.id.goog",
		"proj/extra.svc.id.goog",
		".svc.id.goog",
	}
	for _, p := range invalidPools {
		if IsValidWorkloadIdentityPool(p) || IsValidWorkloadIdentityAudience(p) {
			t.Fatalf("expected pool/audience %q to be rejected", p)
		}
	}
}
