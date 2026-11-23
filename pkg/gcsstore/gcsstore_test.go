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
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

type fakeGCSObject struct {
	data    []byte
	crc32c  string
	created time.Time
}

type fakeGCSBackend struct {
	mu      sync.RWMutex
	buckets map[string]map[string]fakeGCSObject
}

func newFakeGCSServer(t *testing.T) (*httptest.Server, *fakeGCSBackend) {
	t.Helper()
	b := &fakeGCSBackend{
		buckets: make(map[string]map[string]fakeGCSObject),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}

		// Upload endpoint: POST /upload/storage/v1/b/{bucket}/o?uploadType=media&name={name}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/upload/storage/v1/b/")
			parts := strings.SplitN(rest, "/", 2)
			if len(parts) != 2 || parts[1] != "o" {
				http.Error(w, "bad upload path", http.StatusBadRequest)
				return
			}
			bucket, _ := url.PathUnescape(parts[0])
			name := r.URL.Query().Get("name")
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			actualCRC := crc32.Checksum(body, castagnoliTable)
			crcB64 := encodeCRC32CBase64(actualCRC)
			if hdrCRC, ok := extractGoogHashCRC32C(r.Header.Values("X-Goog-Hash")); ok && hdrCRC != actualCRC {
				http.Error(w, "upload crc32c mismatch", http.StatusBadRequest)
				return
			}
			b.mu.Lock()
			if b.buckets[bucket] == nil {
				b.buckets[bucket] = make(map[string]fakeGCSObject)
			}
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := b.buckets[bucket][name]; exists {
					b.mu.Unlock()
					http.Error(w, "precondition failed: object already exists", http.StatusPreconditionFailed)
					return
				}
			}
			created := time.Now().UTC()
			b.buckets[bucket][name] = fakeGCSObject{
				data:    body,
				crc32c:  crcB64,
				created: created,
			}
			b.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bucket,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"generation":  "1",
				"timeCreated": created.Format(time.RFC3339Nano),
			})
			return
		}

		// Storage JSON API: /storage/v1/b/{bucket}, /storage/v1/b/{bucket}/o, or /storage/v1/b/{bucket}/o/{object}
		if strings.HasPrefix(path, "/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/storage/v1/b/")
			if r.Method == http.MethodGet && !strings.Contains(rest, "/") {
				bucket, _ := url.PathUnescape(rest)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]string{
					"name":     bucket,
					"location": "US-CENTRAL1",
				})
				return
			}
			parts := strings.SplitN(rest, "/o", 2)
			if len(parts) != 2 {
				http.Error(w, "bad storage path", http.StatusBadRequest)
				return
			}
			bucket, _ := url.PathUnescape(parts[0])
			suffix := parts[1]

			// List objects: GET /storage/v1/b/{bucket}/o
			if r.Method == http.MethodGet && (suffix == "" || suffix == "/") {
				prefix := r.URL.Query().Get("prefix")
				delimiter := r.URL.Query().Get("delimiter")
				var items []gcsListItem
				prefixSet := make(map[string]bool)

				b.mu.RLock()
				objs := b.buckets[bucket]
				var keys []string
				for k := range objs {
					if strings.HasPrefix(k, prefix) {
						keys = append(keys, k)
					}
				}
				sort.Strings(keys)
				for _, k := range keys {
					obj := objs[k]
					if delimiter != "" {
						rel := strings.TrimPrefix(k, prefix)
						if idx := strings.Index(rel, delimiter); idx >= 0 {
							prefixSet[prefix+rel[:idx+len(delimiter)]] = true
							continue
						}
					}
					items = append(items, gcsListItem{
						Name:        k,
						Size:        strconv.Itoa(len(obj.data)),
						CRC32C:      obj.crc32c,
						TimeCreated: obj.created.Format(time.RFC3339Nano),
					})
				}
				b.mu.RUnlock()

				var prefixes []string
				for p := range prefixSet {
					prefixes = append(prefixes, p)
				}
				sort.Strings(prefixes)
				resp := gcsListResponse{
					Items:    items,
					Prefixes: prefixes,
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(resp)
				return
			}

			if strings.HasPrefix(suffix, "/") {
				objName, err := url.PathUnescape(strings.TrimPrefix(suffix, "/"))
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				switch r.Method {
				case http.MethodGet:
					b.mu.RLock()
					obj, ok := b.buckets[bucket][objName]
					b.mu.RUnlock()
					if !ok {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					if r.URL.Query().Get("alt") != "media" {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_ = json.NewEncoder(w).Encode(map[string]string{
							"name":        objName,
							"bucket":      bucket,
							"size":        strconv.Itoa(len(obj.data)),
							"crc32c":      obj.crc32c,
							"generation":  "1",
							"timeCreated": obj.created.Format(time.RFC3339Nano),
						})
						return
					}
					w.Header().Set("X-Goog-Hash", "crc32c="+obj.crc32c)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(obj.data)
					return
				case http.MethodDelete:
					b.mu.Lock()
					if b.buckets[bucket] != nil {
						delete(b.buckets[bucket], objName)
					}
					b.mu.Unlock()
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
		}

		http.Error(w, "unhandled route: "+r.Method+" "+path, http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	return srv, b
}

func newTestGCSClient(srv *httptest.Server, bucket, prefix string, chunkSize int64) *Client {
	c := NewClient(bucket, prefix)
	c.RequireSignedManifests = false
	c.BaseURL = srv.URL
	c.ChunkSize = chunkSize
	c.Concurrency = 8
	c.DownloadConcurrency = 8
	c.RetryBaseDelay = 5 * time.Millisecond
	c.RetryMaxDelay = 20 * time.Millisecond
	c.httpClient = srv.Client()
	c.httpClients = []*http.Client{srv.Client()}
	st := c.tokenState()
	st.mu.Lock()
	st.cachedToken = "fake-unit-test-token"
	st.tokenExpiry = time.Now().Add(time.Hour)
	st.mu.Unlock()
	return c
}

func uploadDirHelper(ctx context.Context, c *Client, localBasePath, contentUID, containerName string) (TransferStats, error) {
	sess, err := c.StartPipelinedUpload(ctx, localBasePath, contentUID, containerName, logr.Discard())
	if err != nil {
		return TransferStats{}, err
	}
	return sess.Finish(ctx)
}

func newTestShardedSnapshotID(baseName string, now time.Time) string {
	clean := sanitizeSnapshotBaseName(baseName)
	rawID := fmt.Sprintf("snap-%s-%d", clean, now.UTC().Unix())
	sum := crc32.Checksum([]byte(rawID), castagnoliTable)
	return fmt.Sprintf("%04x-%s", sum&0xffff, rawID)
}

func TestUploadDownloadCRC32CMmapInterleaveAndInvalidation(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024) // 256 KiB chunks for fast multi-chunk unit tests
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	contentUID := "snap-unit-crc-100"
	containerName := "trainer"
	srcDir, err := nsmount.ResolveArtifactPath(srcBase, contentUID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Write a 1280 KiB pages-1.img (5 chunks at 256 KiB, >= 1 MiB mmap threshold) + manifest.yaml.
	pagesBytes := make([]byte, 1280*1024)
	for i := range pagesBytes {
		pagesBytes[i] = byte((i*31 + 17) & 0xff)
	}
	manifestYAML := []byte("version: v1\nk8s:\n  podName: trainer-0\n")
	if err := os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pagesBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), manifestYAML, 0o644); err != nil {
		t.Fatal(err)
	}

	upStats, err := uploadDirHelper(ctx, client, srcBase, contentUID, containerName)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if !upStats.CRC32CVerified || upStats.TotalChunks < 4 {
		t.Fatalf("unexpected Upload stats: %+v", upStats)
	}

	// Verify Step 2c lightweight manifest fetch.
	fetchedManifest, err := client.DownloadManifestBytes(ctx, contentUID, containerName)
	if err != nil {
		t.Fatalf("DownloadManifestBytes failed: %v", err)
	}
	if !bytes.Equal(fetchedManifest, manifestYAML) {
		t.Fatalf("manifest mismatch: got %q want %q", string(fetchedManifest), string(manifestYAML))
	}

	// Verify Step 1 + 2a + O-4 download (CRC32C + interleaved + pooled pwrite64 without MAP_SHARED mmap).
	dstBase := t.TempDir()
	dlStats, err := client.DownloadSnapshot(ctx, dstBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	if !dlStats.CRC32CVerified || !dlStats.Interleaved || dlStats.MmapUsed {
		t.Fatalf("expected CRC32CVerified, Interleaved, and MmapUsed=false (pooled pwrite64); got %+v", dlStats)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, contentUID, containerName)
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotPages, pagesBytes) {
		t.Fatalf("downloaded pages-1.img differs from original")
	}

	// Repeat DownloadSnapshot hits .gcs-staged.json fast path without network calls.
	cachedStats, err := client.DownloadSnapshot(ctx, dstBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("cached DownloadSnapshot failed: %v", err)
	}
	if cachedStats.StreamMode != "local-staged-hit" {
		t.Fatalf("expected StreamMode=local-staged-hit, got %q", cachedStats.StreamMode)
	}

	// Step 2e: InvalidateStagedMarker marks directory dirty for CRIU auto-dedup hole punching,
	// forcing a fresh download if reused.
	if err := InvalidateStagedMarker(dstBase, contentUID, containerName); err != nil {
		t.Fatalf("InvalidateStagedMarker failed: %v", err)
	}
	// Mutate local pages-1.img to simulate CRIU hole-punching, then verify DownloadSnapshot re-fetches clean data.
	if err := os.WriteFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"), []byte("hole-punched"), 0o644); err != nil {
		t.Fatal(err)
	}
	refetchedStats, err := client.DownloadSnapshot(ctx, dstBase, contentUID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("re-download after InvalidateStagedMarker failed: %v", err)
	}
	if refetchedStats.StreamMode == "local-staged-hit" {
		t.Fatalf("expected full re-download after InvalidateStagedMarker, got local-staged-hit")
	}
	gotPagesAfter, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPagesAfter, pagesBytes) {
		t.Fatalf("re-downloaded pages-1.img did not restore original bytes")
	}

	// Step 1 negative test: corrupt a chunk byte in fake GCS and verify DownloadSnapshot rejects it via zstd/CRC32C verification.
	partObj := "hibernaut/" + contentUID + "/" + containerName + "/chunks/checkpoint/pages-1.img.part.0001"
	backend.mu.Lock()
	orig, foundPart := backend.buckets["local-usc1"][partObj]
	if !foundPart {
		partObj += ".zst"
		orig, foundPart = backend.buckets["local-usc1"][partObj]
	}
	if !foundPart {
		backend.mu.Unlock()
		t.Fatalf("expected chunk object %s in bucket", partObj)
	}
	corrupt := append([]byte(nil), orig.data...)
	corrupt[len(corrupt)-1] ^= 0xff
	backend.buckets["local-usc1"][partObj] = fakeGCSObject{
		data:    corrupt,
		crc32c:  encodeCRC32CBase64(crc32.Checksum(corrupt, castagnoliTable)), // valid HTTP CRC, but mismatches zstd frame / SnapshotIndex.ChunkCRC32Cs!
		created: orig.created,
	}
	backend.mu.Unlock()

	corruptDst := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, corruptDst, contentUID, containerName, logr.Discard()); err == nil {
		t.Fatalf("expected DownloadSnapshot to fail on corrupted chunk CRC32C mismatch")
	}
}

func TestWithBucketCrossBucketStateAndPartialProgress(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	sharedClient := newTestGCSClient(srv, "shared-us", "hibernaut", chunkSize)
	localClient := sharedClient.WithBucket("local-usc1")

	if localClient.Bucket != "local-usc1" || sharedClient.Bucket != "shared-us" {
		t.Fatalf("WithBucket mutated receiver or set wrong bucket: shared=%s local=%s", sharedClient.Bucket, localClient.Bucket)
	}

	// Write WorkloadState to shared multi-region bucket recording SnapshotBucket="local-usc1".
	ws := WorkloadState{
		LogicalKey:     "default/job-a",
		LastSnapshotID: "snap-local-1",
		SnapshotBucket: "local-usc1",
		Phase:          "Suspended",
	}
	if err := sharedClient.SaveWorkloadState(ctx, ws); err != nil {
		t.Fatalf("SaveWorkloadState failed: %v", err)
	}
	readWS, err := sharedClient.LoadWorkloadState(ctx, "default/job-a")
	if err != nil || readWS == nil || readWS.SnapshotBucket != "local-usc1" {
		t.Fatalf("unexpected LoadWorkloadState: %+v (err=%v)", readWS, err)
	}

	// Seed an interrupted snapshot (in-progress.json + 2 partial chunks, no gcs-index.json) in local-usc1
	// and verify InspectSnapshotProgress reports exact partial bytes and chunk counts.
	uid := "snap-interrupted-77"
	started := time.Now().Add(-10 * time.Second).UTC()
	ipMeta, _ := json.Marshal(InProgressSnapshot{
		ContentUID:    uid,
		ContainerName: "trainer",
		Bucket:        "local-usc1",
		ChunkSize:     chunkSize,
		StartedAt:     started,
	})
	chunkData := bytes.Repeat([]byte{0xab}, int(chunkSize))
	crcStr := encodeCRC32CBase64(crc32.Checksum(chunkData, castagnoliTable))
	backend.mu.Lock()
	backend.buckets["local-usc1"] = map[string]fakeGCSObject{
		"hibernaut/" + uid + "/trainer/" + inProgressFileName: {
			data: ipMeta, crc32c: encodeCRC32CBase64(crc32.Checksum(ipMeta, castagnoliTable)), created: started,
		},
		"hibernaut/" + uid + "/trainer/chunks/checkpoint/pages-1.img.part.0000": {
			data: chunkData, crc32c: crcStr, created: started.Add(2 * time.Second),
		},
		"hibernaut/" + uid + "/trainer/chunks/checkpoint/pages-1.img.part.0001": {
			data: chunkData, crc32c: crcStr, created: started.Add(4 * time.Second),
		},
	}
	backend.mu.Unlock()

	prog, err := localClient.InspectSnapshotProgress(ctx, uid, "trainer")
	if err != nil {
		t.Fatalf("InspectSnapshotProgress failed: %v", err)
	}
	if prog.Committed || prog.UploadedChunks != 2 || prog.UploadedBytes != 2*chunkSize {
		t.Fatalf("unexpected partial SnapshotProgress: %+v", prog)
	}
}

func TestLiveChunkTailingAndPromotion(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	uid := "snap-livetail-200"
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	_ = os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755)

	pages := make([]byte, 3*int(chunkSize)+12345)
	for i := range pages {
		pages[i] = byte((i * 7) & 0xff)
	}
	_ = os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pages, 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-stub"), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	// Upload complete snapshot first, then temporarily hide gcs-index.json to simulate in-flight streaming.
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatal(err)
	}
	idxKey := "hibernaut/" + uid + "/" + containerName + "/" + indexFileName
	ipKey := "hibernaut/" + uid + "/" + containerName + "/" + inProgressFileName
	ipBytes, _ := json.Marshal(InProgressSnapshot{
		ContentUID:    uid,
		ContainerName: containerName,
		Bucket:        "local-usc1",
		ChunkSize:     chunkSize,
		StartedAt:     time.Now().UTC(),
	})

	backend.mu.Lock()
	savedIdx := backend.buckets["local-usc1"][idxKey]
	delete(backend.buckets["local-usc1"], idxKey)
	backend.buckets["local-usc1"][ipKey] = fakeGCSObject{
		data:    ipBytes,
		crc32c:  encodeCRC32CBase64(crc32.Checksum(ipBytes, castagnoliTable)),
		created: time.Now().UTC(),
	}
	backend.mu.Unlock()

	dstBase := t.TempDir()
	client.EnsureLiveTail(ctx, dstBase, uid, containerName, logr.Discard())

	// Give the background live-tailer one poll cycle to pull in-flight chunks.
	time.Sleep(450 * time.Millisecond)

	// Restore gcs-index.json commit marker and run DownloadSnapshot; verify tailed chunks are promoted!
	backend.mu.Lock()
	backend.buckets["local-usc1"][idxKey] = savedIdx
	delete(backend.buckets["local-usc1"], ipKey)
	backend.mu.Unlock()

	dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot after EnsureLiveTail failed: %v", err)
	}
	if dlStats.TailedChunksReused == 0 {
		t.Fatalf("expected TailedChunksReused > 0 after live-tailing, got %+v", dlStats)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, pages) {
		t.Fatalf("live-tailed + promoted pages-1.img did not match original bytes")
	}
}

func TestLiveChunkTailingFrontierLagPacing(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(64 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)
	client.LiveTailActiveWorkers = 4
	client.LiveTailMinLagChunks = 2 // Hold back 2 newest chunks when >= 8 chunks exist

	srcBase := t.TempDir()
	uid := "snap-livetail-lag-201"
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	_ = os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755)

	// 8 chunks total (7 full + 1 tail) -> effectiveLag = min(2, 8/4) = 2 chunks held back while uncommitted.
	pages := make([]byte, 7*int(chunkSize)+7777)
	for i := range pages {
		pages[i] = byte((i * 13) & 0xff)
	}
	_ = os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pages, 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-stub"), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatal(err)
	}
	idxKey := "hibernaut/" + uid + "/" + containerName + "/" + indexFileName
	ipKey := "hibernaut/" + uid + "/" + containerName + "/" + inProgressFileName
	ipBytes, _ := json.Marshal(InProgressSnapshot{
		ContentUID:    uid,
		ContainerName: containerName,
		Bucket:        "local-usc1",
		ChunkSize:     chunkSize,
		StartedAt:     time.Now().UTC(),
	})

	backend.mu.Lock()
	savedIdx := backend.buckets["local-usc1"][idxKey]
	delete(backend.buckets["local-usc1"], idxKey)
	baseTime := time.Now().Add(-10 * time.Second).UTC()
	for part := 0; part < 8; part++ {
		partKey := "hibernaut/" + uid + "/" + containerName + "/chunks/checkpoint/pages-1.img.part.000" + strconv.Itoa(part)
		for _, k := range []string{partKey, partKey + ".zst"} {
			if obj, ok := backend.buckets["local-usc1"][k]; ok {
				obj.created = baseTime.Add(time.Duration(part) * time.Second)
				backend.buckets["local-usc1"][k] = obj
			}
		}
	}
	backend.buckets["local-usc1"][ipKey] = fakeGCSObject{
		data:    ipBytes,
		crc32c:  encodeCRC32CBase64(crc32.Checksum(ipBytes, castagnoliTable)),
		created: baseTime,
	}
	backend.mu.Unlock()

	dstBase := t.TempDir()
	client.EnsureLiveTail(ctx, dstBase, uid, containerName, logr.Discard())
	time.Sleep(450 * time.Millisecond)

	// Commit gcs-index.json; DownloadSnapshot should reuse the 6 pre-tailed chunks and fetch the 2 held-back frontier chunks + 2 metadata files.
	backend.mu.Lock()
	backend.buckets["local-usc1"][idxKey] = savedIdx
	delete(backend.buckets["local-usc1"], ipKey)
	backend.mu.Unlock()

	dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	if dlStats.TailedChunksReused != 6 {
		t.Fatalf("expected exactly 6 pre-tailed chunks (2 held back behind upload frontier), got %d (%+v)", dlStats.TailedChunksReused, dlStats)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, pages) {
		t.Fatalf("downloaded pages-1.img mismatch after paced live-tailing")
	}
}

func TestSidecarCarrierLiveStreamingAndRenameSurvival(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	uid := "snap-sidecar-stream-300"
	containerName := "trainer"
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	if err != nil {
		t.Fatal(err)
	}
	stagingDir := filepath.Join(filepath.Dir(finalDir), ".tmp", "tx-sidecar-1")
	carriersDir := filepath.Join(stagingDir, "carriers")
	if err := os.MkdirAll(carriersDir, 0o755); err != nil {
		t.Fatal(err)
	}

	sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	sess.StartSidecarStreaming(stagingDir)

	carrierPayload := make([]byte, 3*int(chunkSize)+23456)
	for i := range carrierPayload {
		carrierPayload[i] = byte((i*19 + 5) & 0xff)
	}
	carrierFile := filepath.Join(carriersDir, "cuinterpose-carrier-17.bin")
	f, err := os.OpenFile(carrierFile, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	// Write first 2 full chunks while cuinterpose.state does not yet exist.
	if _, err := f.Write(carrierPayload[:2*int(chunkSize)]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(260 * time.Millisecond)

	// Verify the first 2 chunks were already streamed to GCS before cuinterpose.state or Finish().
	backend.mu.RLock()
	part0Base := "hibernaut/" + uid + "/" + containerName + "/chunks/carriers/cuinterpose-carrier-17.bin.part.0000"
	part1Base := "hibernaut/" + uid + "/" + containerName + "/chunks/carriers/cuinterpose-carrier-17.bin.part.0001"
	_, hasPart0Raw := backend.buckets["local-usc1"][part0Base]
	_, hasPart0Zst := backend.buckets["local-usc1"][part0Base+".zst"]
	_, hasPart1Raw := backend.buckets["local-usc1"][part1Base]
	_, hasPart1Zst := backend.buckets["local-usc1"][part1Base+".zst"]
	hasPart0 := hasPart0Raw || hasPart0Zst
	hasPart1 := hasPart1Raw || hasPart1Zst
	backend.mu.RUnlock()
	if !hasPart0 || !hasPart1 {
		t.Fatalf("expected live sidecar streaming to upload parts 0 and 1 before DtoH completed (part0=%v part1=%v)", hasPart0, hasPart1)
	}

	// Write remaining bytes + tail, close carrier file, publish cuinterpose.state + CRIU metadata, then rename stagingDir -> finalDir.
	if _, err := f.Write(carrierPayload[2*int(chunkSize):]); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := os.WriteFile(filepath.Join(stagingDir, "cuinterpose.state"), []byte(`{"version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stagingDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(finalDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(stagingDir, finalDir); err != nil {
		t.Fatal(err)
	}

	upStats, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("sess.Finish failed: %v", err)
	}
	if upStats.StreamMode != StreamModePageServerSidecar || upStats.StreamedChunks < 4 {
		t.Fatalf("expected StreamMode=%s and StreamedChunks>=4, got %+v", StreamModePageServerSidecar, upStats)
	}

	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-17.bin"))
	if err != nil || !bytes.Equal(gotCarrier, carrierPayload) {
		t.Fatalf("downloaded sidecar carrier mismatch (err=%v, len=%d vs %d)", err, len(gotCarrier), len(carrierPayload))
	}
}

func TestPartialDownloadFailureCleansUpAndNeverReturnsBogusStagedHit(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	uid := "snap-partial-dl-401"
	containerName := "trainer"
	srcDir, err := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	pagesBytes := make([]byte, 1280*1024)
	for i := range pagesBytes {
		pagesBytes[i] = byte((i*13 + 91) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pagesBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-v009"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatalf("upload failed: %v", err)
	}

	// Temporarily remove one middle chunk from GCS so DownloadSnapshot fails mid-flight
	// after creating manifest.yaml, pstree.img, and truncating pages-1.img.
	var removedKey string
	var removedObj fakeGCSObject
	backend.mu.Lock()
	for k, obj := range backend.buckets["local-usc1"] {
		if strings.Contains(k, "pages-1.img.part.0002") {
			removedKey = k
			removedObj = obj
			delete(backend.buckets["local-usc1"], k)
			break
		}
	}
	backend.mu.Unlock()
	if removedKey == "" {
		t.Fatal("failed to locate middle pages-1.img chunk in fake GCS")
	}

	dstBase := t.TempDir()
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err == nil {
		t.Fatal("expected DownloadSnapshot to fail when a middle chunk is missing")
	}
	if _, statErr := os.Stat(dstDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected failed DownloadSnapshot to remove incomplete localDir, got statErr=%v", statErr)
	}

	// Restore the missing chunk and verify retry performs a full verified download
	// rather than returning a bogus local-staged-hit with zero-filled holes.
	backend.mu.Lock()
	backend.buckets["local-usc1"][removedKey] = removedObj
	backend.mu.Unlock()

	dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("retry DownloadSnapshot failed: %v", err)
	}
	if dlStats.StreamMode == "local-staged-hit" {
		t.Fatalf("retry unexpectedly treated failed directory as local-staged-hit")
	}
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, pagesBytes) {
		t.Fatalf("pages-1.img mismatch after retry (err=%v)", err)
	}

	// Also verify that an unverified directory containing manifest.yaml + pstree.img +
	// zeroed pages-1.img WITHOUT .gcs-staged.json is never trusted as staged.
	dstBaseUnmarked := t.TempDir()
	unmarkedDir, _ := nsmount.ResolveArtifactPath(dstBaseUnmarked, uid, containerName)
	if err := os.MkdirAll(filepath.Join(unmarkedDir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(unmarkedDir, "manifest.yaml"), []byte("stale"), 0o644)
	_ = os.WriteFile(filepath.Join(unmarkedDir, "pstree.img"), []byte("stale"), 0o644)
	_ = os.WriteFile(filepath.Join(unmarkedDir, "checkpoint", "pages-1.img"), make([]byte, len(pagesBytes)), 0o644)

	dlStats2, err := client.DownloadSnapshot(ctx, dstBaseUnmarked, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot over unmarked dir failed: %v", err)
	}
	if dlStats2.StreamMode == "local-staged-hit" {
		t.Fatal("unmarked directory without .gcs-staged.json must never return local-staged-hit")
	}
	gotPages2, err := os.ReadFile(filepath.Join(unmarkedDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages2, pagesBytes) {
		t.Fatalf("unmarked directory was not overwritten with verified GCS bytes (err=%v)", err)
	}
}

func TestCheckStagingHeadroomAndMeminfoGuard(t *testing.T) {
	ctx := context.Background()
	srv, _ := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	uid := "snap-headroom-402"
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	_ = os.MkdirAll(srcDir, 0o755)
	_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), bytes.Repeat([]byte("p"), 512*1024), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
		t.Fatalf("upload failed: %v", err)
	}

	meminfoFile := filepath.Join(t.TempDir(), "meminfo")
	// 64 GiB MemTotal, only 1 GiB MemAvailable -> below both background (8 GiB) and foreground (3.2 GiB) reserves.
	tightMeminfo := "MemTotal:       67108864 kB\nMemFree:          524288 kB\nMemAvailable:    1048576 kB\n"
	if err := os.WriteFile(meminfoFile, []byte(tightMeminfo), 0o644); err != nil {
		t.Fatal(err)
	}
	totalB, availB, ok := ParseProcMeminfo(tightMeminfo)
	if !ok || totalB != 64*1024*1024*1024 || availB != 1024*1024*1024 {
		t.Fatalf("unexpected ParseProcMeminfo result: total=%d avail=%d ok=%v", totalB, availB, ok)
	}

	client.ProcMeminfoPath = meminfoFile
	dstBase := t.TempDir()
	client.EnsureLiveTail(ctx, dstBase, "snap-inprog-tight", containerName, logr.Discard())
	reg := client.liveTailRegistry()
	reg.mu.Lock()
	activeCount := len(reg.sessions)
	reg.mu.Unlock()
	if activeCount != 0 {
		t.Fatalf("expected EnsureLiveTail to skip starting session when MemAvailable is tight, got %d sessions", activeCount)
	}

	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err == nil || !strings.Contains(err.Error(), "MemAvailable") {
		t.Fatalf("expected foreground DownloadSnapshot to fail cleanly on tight MemAvailable, got %v", err)
	}

	// Increase MemAvailable to 32 GiB -> foreground DownloadSnapshot must succeed.
	ampleMeminfo := "MemTotal:       67108864 kB\nMemFree:        30000000 kB\nMemAvailable:   33554432 kB\n"
	if err := os.WriteFile(meminfoFile, []byte(ampleMeminfo), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
		t.Fatalf("expected DownloadSnapshot to succeed once MemAvailable is ample, got %v", err)
	}
}

func TestSidecarStreamerSkipsSparseHoleUntilContiguous(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)

	srcBase := t.TempDir()
	uid := "snap-sparse-sidecar-403"
	containerName := "trainer"
	srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
	carriersDir := filepath.Join(srcDir, "carriers")
	if err := os.MkdirAll(carriersDir, 0o755); err != nil {
		t.Fatal(err)
	}

	sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}

	carrierPath := filepath.Join(carriersDir, "cuinterpose-carrier-99.bin")
	f, err := os.OpenFile(carrierPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	chunk0 := bytes.Repeat([]byte{0x5A}, int(chunkSize))
	chunk1 := bytes.Repeat([]byte{0xA5}, int(chunkSize))
	// Write chunk1 at offset chunkSize FIRST, leaving [0, chunkSize) as a sparse filesystem hole
	// (st.Blocks*512 < st.Size and SEEK_DATA(0) == chunkSize != 0).
	if _, err := f.WriteAt(chunk1, chunkSize); err != nil {
		t.Fatal(err)
	}

	hasHoleAtZero := !sidecarChunkFullyWritten(carrierPath, "", 0, chunkSize)
	sess.StartSidecarStreaming(srcDir)
	if hasHoleAtZero {
		time.Sleep(250 * time.Millisecond)
		backend.mu.RLock()
		var premature int
		for k := range backend.buckets["local-usc1"] {
			if strings.Contains(k, "cuinterpose-carrier-99.bin") {
				premature++
			}
		}
		backend.mu.RUnlock()
		if premature != 0 {
			t.Fatalf("expected 0 sidecar chunks uploaded while chunk 0 is a sparse hole, got %d", premature)
		}
	}

	// Fill chunk 0 so [0, 2*chunkSize) is contiguous and verify live streaming uploads both chunks.
	if _, err := f.WriteAt(chunk0, 0); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	var liveUploaded int
	for time.Now().Before(deadline) {
		backend.mu.RLock()
		liveUploaded = 0
		for k := range backend.buckets["local-usc1"] {
			if strings.Contains(k, "cuinterpose-carrier-99.bin") {
				liveUploaded++
			}
		}
		backend.mu.RUnlock()
		if liveUploaded >= 2 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if liveUploaded < 2 {
		t.Fatalf("expected 2 contiguous sidecar chunks to stream live before Finish, got %d", liveUploaded)
	}

	_ = os.WriteFile(filepath.Join(srcDir, "cuinterpose.state"), []byte("state-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-ok"), 0o644)
	_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
	gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-99.bin"))
	wantCarrier := append(append([]byte{}, chunk0...), chunk1...)
	if err != nil || !bytes.Equal(gotCarrier, wantCarrier) {
		t.Fatalf("downloaded carrier mismatch after filling hole (err=%v, len=%d)", err, len(gotCarrier))
	}
}

func TestAbortOrphanLiveTails(t *testing.T) {
	ctx := context.Background()
	srv, _ := newFakeGCSServer(t)
	client := newTestGCSClient(srv, "local-usc1", "hibernaut", 256*1024)

	dstBase := t.TempDir()
	client.EnsureLiveTail(ctx, dstBase, "snap-orphan-tail", "trainer", logr.Discard())
	client.EnsureLiveTail(ctx, dstBase, "snap-active-tail", "trainer", logr.Discard())

	aborted := client.AbortOrphanLiveTails(dstBase, map[string]bool{"snap-active-tail": true}, 0, logr.Discard())
	if aborted != 1 {
		t.Fatalf("expected 1 orphan live-tail session aborted, got %d", aborted)
	}
	orphanDir, _ := nsmount.ResolveArtifactPath(dstBase, "snap-orphan-tail", "trainer")
	if _, err := os.Stat(orphanDir + ".tailing"); !os.IsNotExist(err) {
		t.Fatalf("expected orphan .tailing dir removed, got stat err=%v", err)
	}
	client.AbortLiveTail(dstBase, "snap-active-tail", "trainer", logr.Discard())
}

func TestSidecarChunkFullyWrittenRejectsInteriorHoleAndIsO1OnTmpfs(t *testing.T) {
	testRoot := t.TempDir()
	if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
		if shmDir, mkErr := os.MkdirTemp("/dev/shm", "hib-sidecar-o1-*"); mkErr == nil {
			testRoot = shmDir
			t.Cleanup(func() { _ = os.RemoveAll(shmDir) })
		}
	}

	// 1. Interior sparse hole inside [0, 256 KiB): [0, 64 KiB) data, [64 KiB, 192 KiB) hole, [192 KiB, 256 KiB) data.
	interiorPath := filepath.Join(testRoot, "interior-hole.bin")
	ihf, err := os.OpenFile(interiorPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	block64K := bytes.Repeat([]byte{0x42}, 64*1024)
	if _, err := ihf.WriteAt(block64K, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := ihf.WriteAt(block64K, 192*1024); err != nil {
		t.Fatal(err)
	}
	var ihSt unix.Stat_t
	if err := unix.Fstat(int(ihf.Fd()), &ihSt); err != nil {
		t.Fatal(err)
	}
	if ihSt.Blocks*512 < ihSt.Size {
		if sidecarOpenChunkFullyWritten(int(ihf.Fd()), &ihSt, 0, 256*1024) {
			t.Fatalf("expected interior sparse hole to be rejected (blocks*512=%d, size=%d)", ihSt.Blocks*512, ihSt.Size)
		}
	}
	// Fill the interior hole [64 KiB, 192 KiB) and verify it passes.
	if _, err := ihf.WriteAt(bytes.Repeat([]byte{0x43}, 128*1024), 64*1024); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fstat(int(ihf.Fd()), &ihSt); err != nil {
		t.Fatal(err)
	}
	if !sidecarOpenChunkFullyWritten(int(ihf.Fd()), &ihSt, 0, 256*1024) {
		t.Fatalf("expected filled contiguous chunk to pass")
	}
	_ = ihf.Close()

	// 2. O(1) latency verification on a 256 MiB contiguous file across 1,280 probes (equivalent to an 80 GiB carrier).
	largePath := filepath.Join(testRoot, "contiguous-256m.bin")
	lf, err := os.OpenFile(largePath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	buf16M := bytes.Repeat([]byte{0x7F}, 16*1024*1024)
	for i := 0; i < 16; i++ {
		if _, err := lf.Write(buf16M); err != nil {
			t.Skipf("skipping 256 MiB tmpfs O(1) benchmark due to space constraint: %v", err)
		}
	}
	var lSt unix.Stat_t
	if err := unix.Fstat(int(lf.Fd()), &lSt); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	const chunk = int64(256 * 1024)
	for i := int64(0); i < 1024; i++ {
		if !sidecarOpenChunkFullyWritten(int(lf.Fd()), &lSt, i*chunk, chunk) {
			t.Fatalf("expected contiguous chunk %d to pass", i)
		}
	}
	elapsed := time.Since(start)
	if elapsed > 100*time.Millisecond {
		t.Fatalf("expected 1,024 sidecarOpenChunkFullyWritten checks to be O(1) (<100ms), took %s", elapsed)
	}
}

func TestV0010SignedManifestIndexNamespaceIsolationAndSuspendedRetention(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)
	chunkSize := int64(256 * 1024)

	t.Run("SnapshotIndex HMAC-SHA256 signing and tamper rejection", func(t *testing.T) {
		client := newTestGCSClient(srv, "local-usc1", "hibernaut", chunkSize)
		hmacKey := bytes.Repeat([]byte{0x5C}, 32)
		client.SetManifestHMACKey(hmacKey, true)

		srcBase := t.TempDir()
		uid := "snap-hmac-signed-501"
		containerName := "trainer"
		srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
		_ = os.MkdirAll(srcDir, 0o755)
		_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-signed"), 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\ndriverVersion: 570.124.06\n"), 0o644)

		if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
			t.Fatalf("upload failed: %v", err)
		}

		// Verified download with matching HMAC key must succeed.
		dstBase := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
			t.Fatalf("expected valid HMAC-signed snapshot download to succeed, got %v", err)
		}

		// Tamper with manifest.yaml in GCS (updating CRC32C in gcs-index.json WITHOUT valid HMAC key) -> must fail closed!
		indexKey := "hibernaut/" + uid + "/" + containerName + "/gcs-index.json"
		backend.mu.Lock()
		origIdxObj := backend.buckets["local-usc1"][indexKey]
		tamperedIdx := bytes.ReplaceAll(origIdxObj.data, []byte("570.124.06"), []byte("580.999.99"))
		if bytes.Equal(tamperedIdx, origIdxObj.data) {
			// Tamper a file CRC32C field since gcs-index.json stores FileEntry + CRC32C.
			var parsed SnapshotIndex
			_ = json.Unmarshal(origIdxObj.data, &parsed)
			parsed.Files[0].CRC32C ^= 0xDEADBEEF
			tamperedIdx, _ = json.Marshal(parsed)
		}
		backend.buckets["local-usc1"][indexKey] = fakeGCSObject{data: tamperedIdx}
		backend.mu.Unlock()

		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, containerName, logr.Discard()); err == nil || !strings.Contains(err.Error(), "HMAC-SHA256") {
			t.Fatalf("expected tampered gcs-index.json to fail HMAC-SHA256 verification, got %v", err)
		}

		// Restore original index and tamper raw manifest.yaml bytes -> DownloadManifestBytes / DownloadSnapshot must reject CRC32C mismatch!
		backend.mu.Lock()
		backend.buckets["local-usc1"][indexKey] = origIdxObj
		for k, obj := range backend.buckets["local-usc1"] {
			if strings.Contains(k, uid) && strings.Contains(k, "manifest.yaml") {
				backend.buckets["local-usc1"][k] = fakeGCSObject{data: []byte("version: v1\nskipCompat: hacked\n")}
				_ = obj
			}
		}
		backend.mu.Unlock()

		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, containerName, logr.Discard()); err == nil {
			t.Fatalf("expected tampered manifest.yaml object to fail integrity verification")
		}
	})

	t.Run("GCS_NAMESPACE_ISOLATION prevents cross-namespace snapshot reads", func(t *testing.T) {
		baseClient := newTestGCSClient(srv, "local-usc1", "hibernaut-iso", chunkSize)
		baseClient.NamespaceIsolation = true

		teamAClient := baseClient.WithNamespace("team-a")
		teamBClient := baseClient.WithNamespace("team-b")

		srcBase := t.TempDir()
		uid := "snap-ns-iso-502"
		srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
		_ = os.MkdirAll(srcDir, 0o755)
		_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("team-a-secret-weights"), 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		if _, err := uploadDirHelper(ctx, teamAClient, srcBase, uid, "trainer"); err != nil {
			t.Fatalf("team-a upload failed: %v", err)
		}
		if _, err := teamBClient.DownloadSnapshot(ctx, t.TempDir(), uid, "trainer", logr.Discard()); err == nil {
			t.Fatalf("expected team-b client to be isolated from team-a snapshot namespace")
		}
		if _, err := teamAClient.DownloadSnapshot(ctx, t.TempDir(), uid, "trainer", logr.Discard()); err != nil {
			t.Fatalf("expected team-a client to download its own snapshot, got %v", err)
		}
	})

	t.Run("RequireWorkloadIdentity fails closed when GCP_SERVICE_ACCOUNT is unset", func(t *testing.T) {
		t.Setenv("GCP_REQUIRE_WORKLOAD_IDENTITY", "true")
		t.Setenv("GCP_SERVICE_ACCOUNT", "")
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
		t.Setenv("GCP_KSA_TOKEN_FILE", filepath.Join(t.TempDir(), "missing-proj"))
		wiClient := NewClient("local-usc1", "hibernaut")
		if _, err := wiClient.GetAccessToken(ctx); err == nil || !strings.Contains(err.Error(), "GCP_REQUIRE_WORKLOAD_IDENTITY") {
			t.Fatalf("expected RequireWorkloadIdentity without GSA/KSA to fail closed, got %v", err)
		}
	})

	t.Run("Suspended and Migrating multi-cluster WorkloadState retained for 7d while active Running expires after 24h", func(t *testing.T) {
		retClient := newTestGCSClient(srv, "local-usc1", "hibernaut-ret", chunkSize)
		now := time.Now().UTC()

		// 48h-old Suspended WorkloadState -> MUST remain referenced (< 7d)!
		if err := retClient.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:     "slurm/job-suspended-48h",
			Namespace:      "slurm",
			LastSnapshotID: "snap-suspended-48h",
			Phase:          "Suspended",
			UpdatedAt:      now.Add(-48 * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		// 48h-old Migrating WorkloadState -> MUST also remain referenced (< 7d)!
		if err := retClient.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:     "slurm/job-migrating-48h",
			Namespace:      "slurm",
			LastSnapshotID: "snap-migrating-48h",
			Phase:          "Migrating",
			UpdatedAt:      now.Add(-48 * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		// 30h-old Running WorkloadState -> stale (> 24h), NOT referenced.
		if err := retClient.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:     "slurm/job-stale-running-30h",
			Namespace:      "slurm",
			LastSnapshotID: "snap-stale-30h",
			Phase:          "Running",
			UpdatedAt:      now.Add(-30 * time.Hour),
		}); err != nil {
			t.Fatal(err)
		}

		refs, err := retClient.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
		if err != nil {
			t.Fatalf("ReferencedWorkloadSnapshots failed: %v", err)
		}
		if !refs["snap-suspended-48h"] {
			t.Fatalf("expected 48h-old Suspended snapshot to remain protected from orphan sweep (7d retention), got refs=%v", refs)
		}
		if !refs["snap-migrating-48h"] {
			t.Fatalf("expected 48h-old Migrating snapshot to remain protected from orphan sweep (7d retention), got refs=%v", refs)
		}
		if refs["snap-stale-30h"] {
			t.Fatalf("expected 30h-old Running snapshot to expire past 24h maxStateAge, got refs=%v", refs)
		}
	})
}

func TestV010Alpha2ZeroElisionAdaptiveZstdSidecarPunchAndSpillover(t *testing.T) {
	ctx := context.Background()
	srv, backend := newFakeGCSServer(t)

	t.Run("O-3 and O-4: Zero-chunk elision, adaptive zstd, high-entropy raw bypass, LiveTail and HMAC", func(t *testing.T) {
		// Use 512 KiB chunks (>= compressionProbeThresholdBytes = 256 KiB) to exercise multi-window sampling.
		chunkSize := int64(512 * 1024)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut-a2", chunkSize)
		hmacKey := bytes.Repeat([]byte{0x3A}, 32)
		client.SetManifestHMACKey(hmacKey, true)

		srcBase := t.TempDir()
		uid := "snap-alpha2-mixed-601"
		containerName := "trainer"
		srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
		if err := os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755); err != nil {
			t.Fatal(err)
		}

		// Build 4 chunks (2 MiB total):
		// - chunk 0: all zeros -> "zero" (0 GCS objects uploaded)
		// - chunk 1: structured CPU RAM pattern -> "zst" (.part.0001.zst)
		// - chunk 2: ChaCha8 random bytes (dense BF16/FP8 GPU weights) -> "raw" (.part.0002)
		// - chunk 3: all zeros -> "zero" (0 GCS objects uploaded)
		pages := make([]byte, 4*int(chunkSize))
		structured := pages[int(chunkSize) : 2*int(chunkSize)]
		pattern := []byte(`{"epoch":12,"step":4800,"lr":0.0001,"dataloader_worker":3,"pinned":true}` + "\n")
		for off := 0; off < len(structured); off += len(pattern) {
			copy(structured[off:], pattern)
		}
		rng := rand.NewChaCha8([32]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
		_, _ = rng.Read(pages[2*int(chunkSize) : 3*int(chunkSize)])

		if err := os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), pages, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-alpha2"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		upStats, err := uploadDirHelper(ctx, client, srcBase, uid, containerName)
		if err != nil {
			t.Fatalf("upload failed: %v", err)
		}
		if upStats.ZeroChunksElided != 2 {
			t.Fatalf("expected 2 zero chunks elided, got %d (%+v)", upStats.ZeroChunksElided, upStats)
		}
		if upStats.CompressedChunks != 1 {
			t.Fatalf("expected 1 zstd-compressed chunk, got %d (%+v)", upStats.CompressedChunks, upStats)
		}
		if upStats.RawChunks != 1 {
			t.Fatalf("expected 1 high-entropy raw chunk bypass, got %d (%+v)", upStats.RawChunks, upStats)
		}
		if upStats.StoredBytes >= upStats.TotalBytes/2 {
			t.Fatalf("expected stored wire bytes (%d) < 50%% of logical bytes (%d)", upStats.StoredBytes, upStats.TotalBytes)
		}

		baseChunkPrefix := "hibernaut-a2/" + uid + "/" + containerName + "/chunks/checkpoint/pages-1.img.part."
		backend.mu.RLock()
		_, hasZero0Raw := backend.buckets["local-usc1"][baseChunkPrefix+"0000"]
		_, hasZero0Zst := backend.buckets["local-usc1"][baseChunkPrefix+"0000.zst"]
		_, hasComp1Zst := backend.buckets["local-usc1"][baseChunkPrefix+"0001.zst"]
		_, hasRaw2Raw := backend.buckets["local-usc1"][baseChunkPrefix+"0002"]
		_, hasRaw2Zst := backend.buckets["local-usc1"][baseChunkPrefix+"0002.zst"]
		backend.mu.RUnlock()
		if hasZero0Raw || hasZero0Zst {
			t.Fatalf("expected zero chunk 0 to elide GCS upload completely")
		}
		if !hasComp1Zst {
			t.Fatalf("expected structured chunk 1 to upload as .part.0001.zst")
		}
		if !hasRaw2Raw || hasRaw2Zst {
			t.Fatalf("expected ChaCha8 chunk 2 to bypass zstd and upload as raw .part.0002")
		}

		// Simulate in-flight LiveTail over mixed (.zst + raw + elided zero) chunks before gcs-index.json commits.
		idxKey := "hibernaut-a2/" + uid + "/" + containerName + "/" + indexFileName
		ipKey := "hibernaut-a2/" + uid + "/" + containerName + "/" + inProgressFileName
		ipBytes, _ := json.Marshal(InProgressSnapshot{
			ContentUID:    uid,
			ContainerName: containerName,
			Bucket:        "local-usc1",
			ChunkSize:     chunkSize,
			StartedAt:     time.Now().UTC(),
		})
		backend.mu.Lock()
		savedIdx := backend.buckets["local-usc1"][idxKey]
		delete(backend.buckets["local-usc1"], idxKey)
		backend.buckets["local-usc1"][ipKey] = fakeGCSObject{
			data:    ipBytes,
			crc32c:  encodeCRC32CBase64(crc32.Checksum(ipBytes, castagnoliTable)),
			created: time.Now().UTC(),
		}
		backend.mu.Unlock()

		dstBase := t.TempDir()
		client.EnsureLiveTail(ctx, dstBase, uid, containerName, logr.Discard())
		time.Sleep(450 * time.Millisecond)

		backend.mu.Lock()
		backend.buckets["local-usc1"][idxKey] = savedIdx
		delete(backend.buckets["local-usc1"], ipKey)
		backend.mu.Unlock()

		dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard())
		if err != nil {
			t.Fatalf("DownloadSnapshot after mixed LiveTail failed: %v", err)
		}
		if dlStats.MmapUsed {
			t.Fatalf("expected MmapUsed=false (pwrite64 path), got true")
		}
		if dlStats.ZeroChunksElided != 2 || dlStats.TailedChunksReused < 1 {
			t.Fatalf("expected ZeroChunksElided=2 and TailedChunksReused>=1, got %+v", dlStats)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
		gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
		if err != nil || !bytes.Equal(gotPages, pages) {
			t.Fatalf("restored mixed pages-1.img mismatch (err=%v, len=%d)", err, len(gotPages))
		}

		// Tamper ChunkEncodings[2] from "raw" to "zero" in gcs-index.json without HMAC key -> must fail closed!
		var tampered SnapshotIndex
		if err := json.Unmarshal(savedIdx.data, &tampered); err != nil {
			t.Fatal(err)
		}
		for i := range tampered.Files {
			if tampered.Files[i].RelPath == "checkpoint/pages-1.img" {
				tampered.Files[i].ChunkEncodings[2] = ChunkEncodingZero
			}
		}
		tamperedBytes, _ := json.Marshal(tampered)
		backend.mu.Lock()
		backend.buckets["local-usc1"][idxKey] = fakeGCSObject{data: tamperedBytes}
		backend.mu.Unlock()

		if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, containerName, logr.Discard()); err == nil || !strings.Contains(err.Error(), "HMAC-SHA256") {
			t.Fatalf("expected tampered ChunkEncodings in gcs-index.json to fail HMAC-SHA256 verification, got %v", err)
		}
	})

	t.Run("O-1a: Sidecar carrier hole-punching releases tmpfs blocks during live streaming", func(t *testing.T) {
		testRoot := t.TempDir()
		onShm := false
		if info, err := os.Stat("/dev/shm"); err == nil && info.IsDir() {
			if shmDir, mkErr := os.MkdirTemp("/dev/shm", "hib-sidecar-punch-*"); mkErr == nil {
				testRoot = shmDir
				onShm = true
				t.Cleanup(func() { _ = os.RemoveAll(shmDir) })
			}
		}

		chunkSize := int64(512 * 1024)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut-punch", chunkSize)
		client.SidecarHolePunchEnabled = true
		client.SkipSidecarHolePunchMinAvailBytes = -1

		uid := "snap-alpha2-punch-602"
		containerName := "trainer"
		finalDir, err := nsmount.ResolveArtifactPath(testRoot, uid, containerName)
		if err != nil {
			t.Fatal(err)
		}
		stagingDir := filepath.Join(filepath.Dir(finalDir), ".tmp", "tx-punch-1")
		carriersDir := filepath.Join(stagingDir, "carriers")
		if err := os.MkdirAll(carriersDir, 0o755); err != nil {
			t.Fatal(err)
		}

		sess, err := client.StartPipelinedUpload(ctx, testRoot, uid, containerName, logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sess.StartSidecarStreaming(stagingDir)

		// 8 chunks = 4 MiB total; write first 6 chunks (3 MiB) and wait for live upload + hole punch.
		carrierBytes := make([]byte, 8*int(chunkSize))
		rng := rand.NewChaCha8([32]byte{9, 8, 7, 6, 5, 4, 3, 2, 1})
		_, _ = rng.Read(carrierBytes)

		carrierPath := filepath.Join(carriersDir, "cuinterpose-carrier-77.bin")
		cf, err := os.OpenFile(carrierPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer cf.Close()

		firstBatchLen := 6 * int(chunkSize)
		if _, err := cf.Write(carrierBytes[:firstBatchLen]); err != nil {
			t.Skipf("skipping sidecar hole-punch test due to tmpfs space constraint: %v", err)
		}

		deadline := time.Now().Add(3 * time.Second)
		var st unix.Stat_t
		punchedObserved := false
		for time.Now().Before(deadline) {
			if err := unix.Fstat(int(cf.Fd()), &st); err == nil {
				if sess.uploadedChunks.Load() >= 4 && st.Blocks*512 < int64(firstBatchLen) {
					punchedObserved = true
					break
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		if onShm && !punchedObserved {
			t.Fatalf("expected tmpfs carrier blocks*512 (%d) < written bytes (%d) after live chunk uploads (%d)",
				st.Blocks*512, firstBatchLen, sess.uploadedChunks.Load())
		}

		// Write final 2 chunks AFTER earlier chunks were hole-punched; streamer must still upload them!
		if _, err := cf.Write(carrierBytes[firstBatchLen:]); err != nil {
			t.Fatal(err)
		}
		_ = cf.Close()
		_ = os.WriteFile(filepath.Join(stagingDir, "cuinterpose.state"), []byte(`{"version":1}`), 0o600)
		_ = os.WriteFile(filepath.Join(stagingDir, "pstree.img"), []byte("pstree-punch"), 0o644)
		_ = os.WriteFile(filepath.Join(stagingDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)
		_ = os.MkdirAll(filepath.Dir(finalDir), 0o755)
		if err := os.Rename(stagingDir, finalDir); err != nil {
			t.Fatal(err)
		}

		upStats, err := sess.Finish(ctx)
		if err != nil {
			t.Fatalf("sess.Finish failed after sidecar hole-punching: %v", err)
		}
		if upStats.StreamedChunks < 6 {
			t.Fatalf("expected >=6 chunks streamed live with hole-punching active, got %+v", upStats)
		}

		dstBase := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstBase, uid, containerName, logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, containerName)
		gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-77.bin"))
		if err != nil || !bytes.Equal(gotCarrier, carrierBytes) {
			t.Fatalf("restored carrier mismatch after sidecar hole-punching (err=%v, len=%d)", err, len(gotCarrier))
		}
	})

	t.Run("O-1b: Automatic ephemeral disk spillover when tmpfs MemAvailable is tight", func(t *testing.T) {
		chunkSize := int64(256 * 1024)
		client := newTestGCSClient(srv, "local-usc1", "hibernaut-spill", chunkSize)

		srcBase := t.TempDir()
		uid := "snap-alpha2-spill-603"
		containerName := "trainer"
		srcDir, _ := nsmount.ResolveArtifactPath(srcBase, uid, containerName)
		_ = os.MkdirAll(filepath.Join(srcDir, "checkpoint"), 0o755)
		payload := bytes.Repeat([]byte("spillover-ram-heavy-workload-"), 32*1024)
		_ = os.WriteFile(filepath.Join(srcDir, "checkpoint", "pages-1.img"), payload, 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "pstree.img"), []byte("pstree-spill"), 0o644)
		_ = os.WriteFile(filepath.Join(srcDir, "manifest.yaml"), []byte("version: v1\n"), 0o644)

		if _, err := uploadDirHelper(ctx, client, srcBase, uid, containerName); err != nil {
			t.Fatalf("upload failed: %v", err)
		}

		// Force tight MemAvailable (1 GiB available out of 64 GiB -> tmpfs headroom check fails).
		meminfoFile := filepath.Join(t.TempDir(), "meminfo-tight")
		tightMeminfo := "MemTotal:       67108864 kB\nMemFree:          524288 kB\nMemAvailable:    1048576 kB\n"
		if err := os.WriteFile(meminfoFile, []byte(tightMeminfo), 0o644); err != nil {
			t.Fatal(err)
		}
		client.ProcMeminfoPath = meminfoFile

		// Mock bindMountDirFn and unmountDetachDirFn for unprivileged go test execution.
		origBind := bindMountDirFn
		origUnmount := unmountDetachDirFn
		var mu sync.Mutex
		mountedDsts := make(map[string]string)
		unmountedDsts := make(map[string]bool)
		bindMountDirFn = func(src, dst string) error {
			mu.Lock()
			defer mu.Unlock()
			if err := os.Remove(dst); err != nil {
				return err
			}
			mountedDsts[dst] = src
			return os.Symlink(src, dst)
		}
		unmountDetachDirFn = func(target string) error {
			mu.Lock()
			defer mu.Unlock()
			if _, ok := mountedDsts[target]; ok {
				unmountedDsts[target] = true
				_ = os.Remove(target)
			}
			return nil
		}
		t.Cleanup(func() {
			bindMountDirFn = origBind
			unmountDetachDirFn = origUnmount
		})

		localBase := t.TempDir()
		ephBase := t.TempDir()
		client.EphemeralStagingBasePath = ephBase

		dlStats, err := client.DownloadSnapshot(ctx, localBase, uid, containerName, logr.Discard())
		if err != nil {
			t.Fatalf("expected DownloadSnapshot to succeed via ephemeral spillover, got %v", err)
		}
		if !dlStats.SpilloverUsed {
			t.Fatalf("expected SpilloverUsed=true, got %+v", dlStats)
		}

		localDir, _ := nsmount.ResolveArtifactPath(localBase, uid, containerName)
		ephDir, _ := nsmount.ResolveArtifactPath(ephBase, uid, containerName)
		gotViaLocal, err := os.ReadFile(filepath.Join(localDir, "checkpoint", "pages-1.img"))
		if err != nil || !bytes.Equal(gotViaLocal, payload) {
			t.Fatalf("expected localDir spillover mount to serve restored bytes, err=%v", err)
		}
		gotViaEph, err := os.ReadFile(filepath.Join(ephDir, "checkpoint", "pages-1.img"))
		if err != nil || !bytes.Equal(gotViaEph, payload) {
			t.Fatalf("expected bytes physically stored under ephDir, err=%v", err)
		}

		CleanupSnapshotArtifactRoot(localBase, ephBase, uid)
		mu.Lock()
		wasUnmounted := unmountedDsts[localDir]
		mu.Unlock()
		if !wasUnmounted {
			t.Fatalf("expected CleanupSnapshotArtifactRoot to detach spillover mount %s", localDir)
		}
		if _, err := os.Stat(filepath.Join(ephBase, "artifacts", uid)); !os.IsNotExist(err) {
			t.Fatalf("expected ephemeral snapshot root removed after CleanupSnapshotArtifactRoot, got err=%v", err)
		}
	})
}

func TestWave4DisjointMemoryPoolsStagingReservationAndLiveTailYieldRefs(t *testing.T) {
	ctx := context.Background()

	t.Run("SetNodeMemoryBudgetBytes splits raw and compressed pools without self-deadlock", func(t *testing.T) {
		origBudget := NodeMemoryBudgetBytes()
		t.Cleanup(func() { SetNodeMemoryBudgetBytes(origBudget) })

		SetNodeMemoryBudgetBytes(1024 * 1024 * 1024) // 1 GiB
		rawPool := activeNodeRawPool()
		compPool := activeNodeCompPool()
		if rawPool == nil || compPool == nil || rawPool == compPool {
			t.Fatalf("expected distinct raw and comp memory pools, got raw=%p comp=%p", rawPool, compPool)
		}
		rawLim := rawPool.LimitBytes()
		compLim := compPool.LimitBytes()
		if rawLim <= 0 || compLim <= 0 {
			t.Fatalf("expected positive raw/comp limits, got raw=%d comp=%d", rawLim, compLim)
		}

		// Exhaust 100% of rawPool -> acquiring from compPool must STILL succeed immediately without deadlocking!
		if err := rawPool.Acquire(ctx, nil, rawLim); err != nil {
			t.Fatalf("acquire full rawPool failed: %v", err)
		}
		defer rawPool.Release(rawLim)

		compCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		if err := compPool.Acquire(compCtx, nil, DefaultChunkSize); err != nil {
			t.Fatalf("expected disjoint compPool acquire to succeed while rawPool is 100%% held, got %v", err)
		}
		compPool.Release(DefaultChunkSize)
	})

	t.Run("b: StagingReservation prevents concurrent multi-pod over-admission and AccountWritten/Release are exact", func(t *testing.T) {
		origStatfs := statfsStagingFn
		t.Cleanup(func() { statfsStagingFn = origStatfs })
		statfsStagingFn = func(_ string, buf *unix.Statfs_t) error {
			*buf = unix.Statfs_t{
				Type:   unix.TMPFS_MAGIC,
				Bsize:  4096,
				Blocks: 16 * 1024 * 1024, // 64 GiB tmpfs
				Bavail: 16 * 1024 * 1024,
			}
			return nil
		}
		memFile := filepath.Join(t.TempDir(), "meminfo-res")
		// 64 GiB MemTotal, 20 GiB MemAvailable; foreground reserve = min(4 GiB, 64/20=3.2 GiB) = 3.2 GiB -> ~16.8 GiB usable.
		memText := "MemTotal:       67108864 kB\nMemFree:        20971520 kB\nMemAvailable:   20971520 kB\n"
		if err := os.WriteFile(memFile, []byte(memText), 0o644); err != nil {
			t.Fatal(err)
		}
		baseDir := t.TempDir()
		const tenGiB = int64(10) * 1024 * 1024 * 1024
		res1, err := ReserveStagingBytes(baseDir, memFile, tenGiB, false)
		if err != nil {
			t.Fatalf("expected first 10 GiB reservation to succeed, got %v", err)
		}
		defer res1.Release()

		if got := ReservedUnwrittenTmpfsBytes(); got < tenGiB {
			t.Fatalf("expected >= 10 GiB unwritten tmpfs reservation, got %d", got)
		}
		if gotFS := ReservedUnwrittenStagingBytes(baseDir); gotFS < tenGiB {
			t.Fatalf("expected >= 10 GiB unwritten filesystem reservation, got %d", gotFS)
		}

		// Concurrent Pod 2 also asking for 10 GiB (total 20 GiB + 3.2 GiB reserve > 20 GiB MemAvailable) must be rejected!
		if _, err2 := ReserveStagingBytes(baseDir, memFile, tenGiB, false); err2 == nil {
			t.Fatal("expected second concurrent 10 GiB reservation to fail over-admission guard")
		}

		// Account 6 GiB written -> remaining unwritten drops to 4 GiB; idempotent Release clears remaining 4 GiB.
		res1.AccountWritten(6 * 1024 * 1024 * 1024)
		if got := ReservedUnwrittenTmpfsBytes(); got != 4*1024*1024*1024 {
			t.Fatalf("expected 4 GiB remaining unwritten reservation after AccountWritten(6 GiB), got %d", got)
		}
		res1.Release()
		res1.Release()
		if got := ReservedUnwrittenTmpfsBytes(); got != 0 {
			t.Fatalf("expected 0 unwritten reservation after Release, got %d", got)
		}
	})

	t.Run("AcquireLiveTailYield reference-counts overlapping multi-pod yields", func(t *testing.T) {
		SetLiveTailYield(false)
		rel1 := AcquireLiveTailYield()
		rel2 := AcquireLiveTailYield()
		if !LiveTailYielded() {
			t.Fatal("expected LiveTailYielded=true while two leases are active")
		}
		rel1()
		rel1() // idempotent
		if !LiveTailYielded() {
			t.Fatal("releasing first capture cleared LiveTailYielded while second capture was still active")
		}
		rel2()
		if LiveTailYielded() {
			t.Fatal("expected LiveTailYielded=false once all leases released")
		}
	})
}

func TestSidecarWatermarkDoubleReadAndMonotonicClamping(t *testing.T) {
	t.Run("concurrent writer across 32-bit boundaries produces zero torn reads and monotonic watermarks", func(t *testing.T) {
		dir := t.TempDir()
		carrierPath := filepath.Join(dir, "cuinterpose-carrier-0.bin")
		wmPath := carrierPath + ".wm"
		wmFile, err := os.OpenFile(wmPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer wmFile.Close()

		var initBuf [8]byte
		if _, err := wmFile.WriteAt(initBuf[:], 0); err != nil {
			t.Fatal(err)
		}

		// Step across multiple 2^32 boundaries so any hypothetical 32-bit high/low tear is immediately visible.
		steps := make([]uint64, 4096)
		validSet := make(map[uint64]bool, len(steps)+1)
		validSet[0] = true
		for i := range steps {
			val := (uint64(i/256) << 32) | uint64(0xFFFF0000+uint32(i)*64)
			steps[i] = val
			validSet[val] = true
		}

		doneCh := make(chan struct{})
		var readerWG sync.WaitGroup
		for r := 0; r < 4; r++ {
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				var prev uint64
				for {
					select {
					case <-doneCh:
						return
					default:
					}
					wm, exists := readSidecarCommittedWatermark(carrierPath, "")
					if !exists {
						t.Errorf("expected exists=true on active watermark file")
						return
					}
					if !validSet[wm] {
						t.Errorf("observed torn watermark %#x not in committed writer sequence", wm)
						return
					}
					if wm < prev {
						t.Errorf("watermark regressed from %#x to %#x during monotonic writes", prev, wm)
						return
					}
					prev = wm
				}
			}()
		}

		var wbuf [8]byte
		for _, v := range steps {
			binary.LittleEndian.PutUint64(wbuf[:], v)
			if _, err := unix.Pwrite(int(wmFile.Fd()), wbuf[:], 0); err != nil {
				t.Fatal(err)
			}
		}
		close(doneCh)
		readerWG.Wait()

		finalWM, exists := readSidecarCommittedWatermark(carrierPath, "")
		if !exists || finalWM != steps[len(steps)-1] {
			t.Fatalf("expected final watermark %#x (exists=true), got %#x (exists=%v)", steps[len(steps)-1], finalWM, exists)
		}

		// Deterministic torn-read sequence: a single Pread would return the torn 64-bit word
		// 0x00000002_deadbeef, whereas double-read retries until two consecutive reads match (0x200000000),
		// and under continuous advancement across all 8 pairs returns min(lastPair) conservatively.
		seq := []uint64{0x00000002_deadbeef, 0x00000001_00000000, 0x00000002_00000000, 0x00000002_00000000}
		idx := 0
		gotMatched, okM := readSidecarCommittedWatermarkFromReader(func() (uint64, bool) {
			v := seq[min(idx, len(seq)-1)]
			idx++
			return v, true
		})
		if !okM || gotMatched != 0x00000002_00000000 {
			t.Fatalf("expected double-read retry to reject torn value and settle at 0x200000000, got %#x (ok=%v)", gotMatched, okM)
		}
		adv := uint64(100)
		gotLowerBound, okLB := readSidecarCommittedWatermarkFromReader(func() (uint64, bool) {
			adv += 64
			return adv, true
		})
		// After 8 pairs: last pair is (100+15*64=1060, 100+16*64=1124), so min(v1,v2) == 1060.
		if !okLB || gotLowerBound != 1060 {
			t.Fatalf("expected conservative min(v1,v2)=1060 on continuously advancing watermark, got %d (ok=%v)", gotLowerBound, okLB)
		}
	})

	t.Run("runSidecarStreamer clamps watermark monotonically across transient regression and streams live before Finish", func(t *testing.T) {
		ctx := context.Background()
		srv, _ := newFakeGCSServer(t)
		const chunkSize = 64 * 1024
		client := newTestGCSClient(srv, "wm-mono-bkt", "hibernaut", chunkSize)

		baseDir := t.TempDir()
		uid := "01aa-wm-monotonic"
		finalDir, err := nsmount.ResolveArtifactPath(baseDir, uid, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		carriersDir := filepath.Join(finalDir, "carriers")
		if err := os.MkdirAll(carriersDir, 0o755); err != nil {
			t.Fatal(err)
		}
		carrierPath := filepath.Join(carriersDir, "cuinterpose-carrier-0.bin")
		wmPath := carrierPath + ".wm"
		payload := bytes.Repeat([]byte("WATERMARK-MONOTONIC-STRIPE-DATA!"), (4*chunkSize)/32)
		carrierFile, err := os.OpenFile(carrierPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer carrierFile.Close()
		wmFile, err := os.OpenFile(wmPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer wmFile.Close()

		// Initially write 2 chunks (128 KiB) of carrier data, while .wm already records 3 chunks (192 KiB).
		if _, err := unix.Pwrite(int(carrierFile.Fd()), payload[:2*chunkSize], 0); err != nil {
			t.Fatal(err)
		}

		writeWM := func(v uint64) {
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], v)
			if _, err := unix.Pwrite(int(wmFile.Fd()), b[:], 0); err != nil {
				t.Fatal(err)
			}
		}
		writeWM(3 * chunkSize)

		sess, err := client.StartPipelinedUpload(ctx, baseDir, uid, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		sess.StartSidecarStreaming(finalDir)

		// Wait until chunks 0 and 1 have been enqueued while maxCommittedWMByRel records 3*chunkSize.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			sess.mu.Lock()
			sc := sess.streamedChunks
			sess.mu.Unlock()
			if sc >= 2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		// Now transiently regress .wm on disk to 1*chunkSize AND append chunk 2 via Pwrite (to 3*chunkSize):
		// monotonic clamping MUST preserve committedWM=3*chunkSize and stream chunk 2 LIVE before Finish!
		writeWM(1 * chunkSize)
		if _, err := unix.Pwrite(int(carrierFile.Fd()), payload[2*chunkSize:3*chunkSize], 2*chunkSize); err != nil {
			t.Fatal(err)
		}
		streamedThree := false
		deadline2 := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline2) {
			sess.mu.Lock()
			sc := sess.streamedChunks
			sess.mu.Unlock()
			if sc >= 3 {
				streamedThree = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !streamedThree {
			sess.Abort()
			t.Fatalf("expected monotonic watermark clamping to stream chunk 2 live before Finish despite transient .wm regression")
		}

		if _, err := unix.Pwrite(int(carrierFile.Fd()), payload[3*chunkSize:], 3*chunkSize); err != nil {
			t.Fatal(err)
		}
		writeWM(uint64(len(payload)))
		if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte("state"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := sess.Finish(ctx); err != nil {
			t.Fatalf("Finish failed: %v", err)
		}

		dstDir := t.TempDir()
		if _, err := client.DownloadSnapshot(ctx, dstDir, uid, "trainer", logr.Discard()); err != nil {
			t.Fatalf("DownloadSnapshot failed: %v", err)
		}
		restoredArt, _ := nsmount.ResolveArtifactPath(dstDir, uid, "trainer")
		gotCarrier, err := os.ReadFile(filepath.Join(restoredArt, "carriers", "cuinterpose-carrier-0.bin"))
		if err != nil || !bytes.Equal(gotCarrier, payload) {
			t.Fatalf("restored carrier mismatch (len=%d want=%d err=%v)", len(gotCarrier), len(payload), err)
		}
	})
}
