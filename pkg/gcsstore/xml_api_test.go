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
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type fakeZonalObj struct {
	data    []byte
	gen     int64
	crc32c  string
	modTime time.Time
}

type fakeGCSZonalServer struct {
	mu                    sync.Mutex
	objects               map[string]map[string]fakeZonalObj
	genSeq                int64
	jsonUploadHits        atomic.Int64
	jsonMetaHits          atomic.Int64
	bucketGetHits         atomic.Int64
	xmlPutHits            atomic.Int64
	xmlGetHits            atomic.Int64
	xmlHeadHits           atomic.Int64
	xmlListHits           atomic.Int64
	xmlDeleteHits         atomic.Int64
	corruptEchoCRC32COnce atomic.Bool
	zonalBuckets          map[string]bool
}

func newFakeGCSZonalServer(zonalBuckets ...string) *fakeGCSZonalServer {
	zb := make(map[string]bool, len(zonalBuckets))
	for _, b := range zonalBuckets {
		zb[b] = true
	}
	return &fakeGCSZonalServer{
		objects:      make(map[string]map[string]fakeZonalObj),
		zonalBuckets: zb,
	}
}

func (s *fakeGCSZonalServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-gcs-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		p := r.URL.Path
		// Track any accidental storage.buckets.get calls (must remain 0!).
		if strings.HasPrefix(p, "/storage/v1/b/") && !strings.Contains(strings.TrimPrefix(p, "/storage/v1/b/"), "/") {
			s.bucketGetHits.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"storage.buckets.get permission denied"}}`))
			return
		}
		// GCS JSON API paths: reject Zonal buckets with HTTP 400 Zonal/Rapid Storage error.
		if strings.HasPrefix(p, "/upload/storage/v1/b/") || strings.HasPrefix(p, "/storage/v1/b/") {
			rest := strings.TrimPrefix(p, "/upload/storage/v1/b/")
			rest = strings.TrimPrefix(rest, "/storage/v1/b/")
			bucket, _, _ := strings.Cut(rest, "/")
			if strings.HasPrefix(p, "/upload/storage/v1/b/") {
				s.jsonUploadHits.Add(1)
			} else {
				s.jsonMetaHits.Add(1)
			}
			if s.zonalBuckets[bucket] {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"The requested JSON API operation is not supported for a Zonal bucket with hierarchical namespace enabled."}}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}

		// GCS XML API paths: /<bucket> or /<bucket>/<object>
		trimmed := strings.TrimPrefix(p, "/")
		bucket, key, hasSlash := strings.Cut(trimmed, "/")
		if bucket == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !hasSlash || key == "" {
			if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
				s.xmlListHits.Add(1)
				s.handleXMLList(w, r, bucket)
				return
			}
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			s.xmlPutHits.Add(1)
			s.handleXMLPut(w, r, bucket, key)
		case http.MethodHead:
			s.xmlHeadHits.Add(1)
			s.handleXMLHead(w, r, bucket, key)
		case http.MethodGet:
			s.xmlGetHits.Add(1)
			s.handleXMLGet(w, r, bucket, key)
		case http.MethodDelete:
			s.xmlDeleteHits.Add(1)
			s.handleXMLDelete(w, r, bucket, key)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

func (s *fakeGCSZonalServer) handleXMLPut(w http.ResponseWriter, r *http.Request, bucket, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	crcVal := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
	crcBytes := []byte{byte(crcVal >> 24), byte(crcVal >> 16), byte(crcVal >> 8), byte(crcVal)}
	crcB64 := base64.StdEncoding.EncodeToString(crcBytes)

	// Validate client-supplied x-goog-hash: crc32c=<b64> like real GCS XML API.
	if reqHash := strings.TrimSpace(r.Header.Get("x-goog-hash")); reqHash != "" {
		if wantCRC, ok := extractGoogHashCRC32C([]string{reqHash}); ok && wantCRC != crcVal {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("<Error><Code>BadDigest</Code><Message>CRC32C mismatch</Message></Error>"))
			return
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	bkt := s.objects[bucket]
	if bkt == nil {
		bkt = make(map[string]fakeZonalObj)
		s.objects[bucket] = bkt
	}
	existing, exists := bkt[key]
	if igm := strings.TrimSpace(r.Header.Get("x-goog-if-generation-match")); igm != "" {
		if igm == "0" && exists {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if igm != "0" && (!exists || strconv.FormatInt(existing.gen, 10) != igm) {
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
	}
	s.genSeq++
	gen := s.genSeq
	bkt[key] = fakeZonalObj{
		data:    append([]byte(nil), body...),
		gen:     gen,
		crc32c:  crcB64,
		modTime: time.Now().UTC(),
	}
	echoCRC := crcB64
	if s.corruptEchoCRC32COnce.CompareAndSwap(true, false) {
		echoCRC = base64.StdEncoding.EncodeToString([]byte{0, 0, 0, 0})
	}
	w.Header().Set("x-goog-generation", strconv.FormatInt(gen, 10))
	w.Header().Set("x-goog-hash", "crc32c="+echoCRC)
	w.WriteHeader(http.StatusOK)
}

func (s *fakeGCSZonalServer) handleXMLHead(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, exists := s.objects[bucket][key]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.Header().Set("x-goog-generation", strconv.FormatInt(obj.gen, 10))
	w.Header().Set("x-goog-hash", "crc32c="+obj.crc32c)
	w.Header().Set("Last-Modified", obj.modTime.UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

func (s *fakeGCSZonalServer) handleXMLGet(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	obj, exists := s.objects[bucket][key]
	s.mu.Unlock()
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("x-goog-generation", strconv.FormatInt(obj.gen, 10))
	w.Header().Set("x-goog-hash", "crc32c="+obj.crc32c)
	if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
		spec := strings.TrimPrefix(rng, "bytes=")
		startStr, endStr, ok := strings.Cut(spec, "-")
		if ok {
			start, err1 := strconv.Atoi(startStr)
			end := len(obj.data) - 1
			var err2 error
			if endStr != "" {
				end, err2 = strconv.Atoi(endStr)
			}
			if err1 == nil && err2 == nil && start >= 0 && start < len(obj.data) {
				if end >= len(obj.data) {
					end = len(obj.data) - 1
				}
				slice := obj.data[start : end+1]
				w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(obj.data)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(obj.data)
}

func (s *fakeGCSZonalServer) handleXMLDelete(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bkt := s.objects[bucket]
	existing, exists := bkt[key]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if igm := strings.TrimSpace(r.Header.Get("x-goog-if-generation-match")); igm != "" && strconv.FormatInt(existing.gen, 10) != igm {
		w.WriteHeader(http.StatusPreconditionFailed)
		return
	}
	delete(bkt, key)
	w.WriteHeader(http.StatusNoContent)
}

func (s *fakeGCSZonalServer) handleXMLList(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	s.mu.Lock()
	bkt := s.objects[bucket]
	var keys []string
	for k := range bkt {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var res s3ListBucketResult
	seen := make(map[string]bool)
	for _, k := range keys {
		if delimiter != "" {
			rest := strings.TrimPrefix(k, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				if !seen[cp] {
					seen[cp] = true
					res.CommonPrefixes = append(res.CommonPrefixes, s3ListCommonPrefix{Prefix: cp})
				}
				continue
			}
		}
		obj := bkt[k]
		res.Contents = append(res.Contents, s3ListObjectItem{
			Key:          k,
			Size:         int64(len(obj.data)),
			LastModified: obj.modTime.UTC().Format(time.RFC3339),
		})
	}
	s.mu.Unlock()
	out, _ := xml.Marshal(res)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

func TestGCSZonalAutoFallbackXMLAndZeroBucketGetIAM(t *testing.T) {
	ResetXMLBucketCacheForTest()
	defer ResetXMLBucketCacheForTest()

	srv := newFakeGCSZonalServer("zonal-rapid-bkt")
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	c := NewClient("zonal-rapid-bkt", "hibernaut")
	c.BaseURL = ts.URL
	c.Protocol = GCSProtocolAuto
	c.AllowLoopbackEndpointForTest = true
	c.tokenPtr.Store(&tokenState{cachedToken: "test-gcs-token", tokenExpiry: time.Now().Add(time.Hour)})
	c.ChunkSize = 64 * 1024
	c.Concurrency = 4
	c.DownloadConcurrency = 4
	c.RequireSignedManifests = true
	c.ManifestHMACKey = []byte("fedcba9876543210fedcba9876543210")
	c = c.WithNamespace("ml-zonal")

	ctx := context.Background()

	// 1. First write triggers JSON 400 Zonal rejection -> transparent switch & cache to XML API!
	srcBase := t.TempDir()
	srcSnapDir := filepath.Join(srcBase, "artifacts", "snap-zonal-1", "containers", "trainer")
	if err := os.MkdirAll(srcSnapDir, 0o755); err != nil {
		t.Fatalf("mkdir srcSnapDir: %v", err)
	}
	payload := bytes.Repeat([]byte("rapid-storage-zonal-bucket-payload-xyz"), 4000)
	if err := os.WriteFile(filepath.Join(srcSnapDir, "pages-1.img"), payload, 0o600); err != nil {
		t.Fatalf("write pages-1.img: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcSnapDir, "pstree.img"), []byte("pstree-data"), 0o600); err != nil {
		t.Fatalf("write pstree.img: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcSnapDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
		t.Fatalf("write manifest.yaml: %v", err)
	}

	sess, err := c.StartPipelinedUpload(ctx, srcBase, "snap-zonal-1", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload on Zonal bucket: %v", err)
	}
	upStats, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("PipelinedUploadSession.Finish on Zonal bucket: %v", err)
	}
	if !c.shouldUseGCSXML() {
		t.Fatal("expected bucket to be cached in XML mode after Zonal JSON 400 rejection")
	}
	if srv.bucketGetHits.Load() != 0 {
		t.Fatalf("expected 0 storage.buckets.get calls, got %d", srv.bucketGetHits.Load())
	}
	if srv.xmlPutHits.Load() == 0 {
		t.Fatal("expected XML PUT requests for Zonal bucket upload")
	}

	// Record JSON hit count right after bucket switched to XML; subsequent operations must NOT hit JSON again!
	jsonAfterSwitch := srv.jsonUploadHits.Load() + srv.jsonMetaHits.Load()

	// 2. Verify committed index, DownloadSnapshot, SaveWorkloadState CAS, DeleteWorkloadStateIfGenerationMatch, DeleteSnapshot.
	if _, err := c.VerifySnapshotCommitted(ctx, "snap-zonal-1", "trainer"); err != nil {
		t.Fatalf("VerifySnapshotCommitted over XML: %v", err)
	}
	dstBase := t.TempDir()
	dlStats, err := c.DownloadSnapshot(ctx, dstBase, "snap-zonal-1", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot over XML: %v", err)
	}
	if dlStats.TotalChunks != upStats.TotalChunks {
		t.Fatalf("downloaded %d chunks, want %d", dlStats.TotalChunks, upStats.TotalChunks)
	}
	gotPages, err := os.ReadFile(filepath.Join(dstBase, "artifacts", "snap-zonal-1", "containers", "trainer", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, payload) {
		t.Fatalf("restored pages-1.img mismatch over XML (err=%v)", err)
	}

	// 3. Verify x-goog-if-generation-match CAS 412 handling & echoed CRC32C mismatch rejection.
	v1 := []byte("v1")
	v1CRC := crc32.Checksum(v1, crc32.MakeTable(crc32.Castagnoli))
	if _, err := c.uploadBytesOnceWithGeneration(ctx, ctx, "hibernaut/cas-test.json", v1, "application/json", v1CRC, uploadModeExclusiveCreate, "0", nil); err != nil {
		t.Fatalf("initial XML exclusive create: %v", err)
	}
	v2 := []byte("v2")
	v2CRC := crc32.Checksum(v2, crc32.MakeTable(crc32.Castagnoli))
	if _, err := c.uploadBytesOnceWithGeneration(ctx, ctx, "hibernaut/cas-test.json", v2, "application/json", v2CRC, uploadModeExclusiveCreate, "0", nil); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on XML x-goog-if-generation-match=0 conflict, got %v", err)
	}
	srv.corruptEchoCRC32COnce.Store(true)
	goodBytes := []byte("good-bytes")
	goodCRC := crc32.Checksum(goodBytes, crc32.MakeTable(crc32.Castagnoli))
	if _, err := c.uploadBytesOnceWithGeneration(ctx, ctx, "hibernaut/crc-bad.bin", goodBytes, "application/octet-stream", goodCRC, uploadModeExclusiveCreate, "0", nil); err == nil || !strings.Contains(err.Error(), "CRC32C") {
		t.Fatalf("expected CRC32C mismatch error on corrupted XML echoed hash, got %v", err)
	}

	// 4. SaveWorkloadState & generation-matched Delete over XML API.
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:     "ml-zonal/job-1",
		Namespace:      "ml-zonal",
		LastSnapshotID: "snap-zonal-1",
		SnapshotBucket: "zonal-rapid-bkt",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState over XML: %v", err)
	}
	st, gen, err := c.LoadWorkloadStateWithGeneration(ctx, "ml-zonal/job-1")
	if err != nil || st == nil || gen == "" {
		t.Fatalf("LoadWorkloadStateWithGeneration over XML = (%+v, %q, %v)", st, gen, err)
	}
	if err := c.DeleteWorkloadStateIfGenerationMatch(ctx, "ml-zonal/job-1", "999999"); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on XML mismatched generation delete, got %v", err)
	}
	if err := c.DeleteWorkloadStateIfGenerationMatch(ctx, "ml-zonal/job-1", gen); err != nil {
		t.Fatalf("DeleteWorkloadStateIfGenerationMatch over XML: %v", err)
	}

	delStats, err := c.DeleteSnapshot(ctx, "snap-zonal-1", logr.Discard())
	if err != nil || delStats.DeletedObjects < 4 {
		t.Fatalf("DeleteSnapshot over XML = (%+v, %v), want >= 4 deleted", delStats, err)
	}

	// Verify ZERO additional JSON API calls occurred once XML mode was cached, and ZERO storage.buckets.get calls!
	jsonFinal := srv.jsonUploadHits.Load() + srv.jsonMetaHits.Load()
	if jsonFinal != jsonAfterSwitch {
		t.Fatalf("expected 0 JSON calls after XML cache warm-up, saw %d -> %d", jsonAfterSwitch, jsonFinal)
	}
	if srv.bucketGetHits.Load() != 0 {
		t.Fatalf("expected 0 storage.buckets.get calls, got %d", srv.bucketGetHits.Load())
	}

	// Verify exact live Google Cloud Rapid Storage HTTP 400 rejection message triggers XML fallback.
	if !isZonalOrRapidStorageJSONRejection(http.StatusBadRequest, `{"error":{"code":400,"message":"This bucket requires appendable objects."}}`) {
		t.Fatal("expected real GCS Rapid Storage 'This bucket requires appendable objects.' 400 response to trigger XML fallback")
	}

	// Verify verifyGCSXMLUploadHeaders rejects non-positive or non-numeric x-goog-generation.
	for _, badGen := range []string{"0", "-1", "not-a-gen"} {
		hdr := http.Header{}
		hdr.Set("X-Goog-Generation", badGen)
		if err := verifyGCSXMLUploadHeaders(hdr, "obj", 0); err == nil {
			t.Errorf("expected verifyGCSXMLUploadHeaders to reject X-Goog-Generation=%q", badGen)
		}
	}
	goodHdr := http.Header{}
	goodHdr.Set("X-Goog-Generation", "42")
	if err := verifyGCSXMLUploadHeaders(goodHdr, "obj", 0); err != nil {
		t.Errorf("expected verifyGCSXMLUploadHeaders to accept X-Goog-Generation=42, got %v", err)
	}
}

func TestV012ReviewFixesGCSXMLRange200AndOptionalSHA256(t *testing.T) {
	ctx := context.Background()

	// 1. hashFileSectionCRCAndOptionalSHA256 skips SHA-256 computation when wantSHA=false
	// while still producing the exact CRC32C checksum.
	tmpFile := filepath.Join(t.TempDir(), "slice.bin")
	payload := []byte("hibernaut-rapid-storage-crc32c-only-slice-payload")
	if err := os.WriteFile(tmpFile, payload, 0o600); err != nil {
		t.Fatalf("write tmpFile: %v", err)
	}
	f, err := os.Open(tmpFile)
	if err != nil {
		t.Fatalf("open tmpFile: %v", err)
	}
	defer f.Close()

	wantCRC := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	crcOff, shaOff, err := hashFileSectionCRCAndOptionalSHA256(f, 0, int64(len(payload)), false)
	if err != nil {
		t.Fatalf("hashFileSectionCRCAndOptionalSHA256(wantSHA=false): %v", err)
	}
	if shaOff != "" || crcOff != wantCRC {
		t.Fatalf("wantSHA=false returned (crc=%#x, sha=%q), want (%#x, \"\")", crcOff, shaOff, wantCRC)
	}
	crcOn, shaOn, err := hashFileSectionCRCAndOptionalSHA256(f, 0, int64(len(payload)), true)
	if err != nil {
		t.Fatalf("hashFileSectionCRCAndOptionalSHA256(wantSHA=true): %v", err)
	}
	if len(shaOn) != 64 || crcOn != wantCRC {
		t.Fatalf("wantSHA=true returned (crc=%#x, sha=%q), want (%#x, 64-hex)", crcOn, shaOn, wantCRC)
	}

	// 2. GCS XML DownloadObjectRange rejects HTTP 200 OK full-object responses when Range is requested.
	full200Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0123456789abcdef"))
	}))
	defer full200Srv.Close()

	cXML := NewClient("xml-range-bkt", "hibernaut")
	cXML.BaseURL = full200Srv.URL
	cXML.Protocol = GCSProtocolXML
	cXML.AllowLoopbackEndpointForTest = true
	cXML.RetryMaxAttempts = 1
	cXML.tokenPtr.Store(&tokenState{cachedToken: "tok", tokenExpiry: time.Now().Add(time.Hour)})
	if _, err := cXML.DownloadObjectRange(ctx, "hibernaut/obj", 0, 4); err == nil {
		t.Fatal("expected GCS XML DownloadObjectRange to reject HTTP 200 OK full-body response on ranged request")
	}
}

func TestV012Round7ReviewZonal501ImmediateXMLFallbackAndNo501Retry(t *testing.T) {
	ctx := context.Background()
	ResetXMLBucketCacheForTest()
	defer ResetXMLBucketCacheForTest()

	// 1. classifyGCSRetry must NOT treat permanent HTTP 501 Not Implemented as a transient 5xx.
	retry, reason, _ := classifyGCSRetry(ctx, &gcsHTTPStatusError{
		Op:         "list",
		ObjectName: "hibernaut/",
		StatusCode: http.StatusNotImplemented,
		Body:       "Not Implemented",
	}, 50*time.Millisecond)
	if retry {
		t.Fatalf("expected HTTP 501 Not Implemented to be non-retryable, got retry=true reason=%q", reason)
	}

	// 2. Zonal/HNS JSON list returning HTTP 501 under gcs.protocol=auto must switch to XML
	// after a SINGLE JSON probe (not 5 wasted retry attempts with exponential backoff).
	var jsonListHits atomic.Int32
	var xmlListHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/storage/v1/b/") {
			jsonListHits.Add(1)
			w.WriteHeader(http.StatusNotImplemented)
			_, _ = w.Write([]byte(`{"error":{"code":501,"message":"Operation is not implemented for this bucket."}}`))
			return
		}
		if r.URL.Path == "/zonal-501-bkt" && r.URL.Query().Get("list-type") == "2" {
			xmlListHits.Add(1)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>hibernaut/snap-1/trainer/gcs-index.json</Key><Size>12</Size><LastModified>2026-11-26T00:00:00.000Z</LastModified></Contents></ListBucketResult>`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	c := NewClient("zonal-501-bkt", "hibernaut")
	c.BaseURL = srv.URL
	c.Protocol = GCSProtocolAuto
	c.AllowLoopbackEndpointForTest = true
	c.RetryMaxAttempts = 5
	c.RetryBaseDelay = 10 * time.Millisecond
	c.tokenPtr.Store(&tokenState{cachedToken: "tok", tokenExpiry: time.Now().Add(time.Hour)})

	items, err := c.listObjectsWithPrefix(ctx, "hibernaut/")
	if err != nil {
		t.Fatalf("listObjectsWithPrefix with 501 auto-XML fallback failed: %v", err)
	}
	if len(items) != 1 || items[0].Name != "hibernaut/snap-1/trainer/gcs-index.json" {
		t.Fatalf("unexpected listed items: %+v", items)
	}
	if got := jsonListHits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 JSON probe before switching to XML on HTTP 501, got %d hits", got)
	}
	if got := xmlListHits.Load(); got != 1 {
		t.Fatalf("expected 1 XML list call after fallback, got %d hits", got)
	}
}
