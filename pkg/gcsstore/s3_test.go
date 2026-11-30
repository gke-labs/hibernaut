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
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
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

func trimETag(e string) string {
	return strings.Trim(strings.TrimSpace(e), "\"")
}

type fakeS3Object struct {
	data        []byte
	contentType string
	etag        string
	crc32c      string
	modTime     time.Time
}

type fakeS3Server struct {
	mu                     sync.Mutex
	objects                map[string]map[string]fakeS3Object // bucket -> key -> obj
	forceDeleteIfMatch501  atomic.Bool
	rejectUnsignedAuth     bool
	lastAuthHeader         string
	requestCount           atomic.Int64
	putCount               atomic.Int64
	conflictOnNextStatePut atomic.Bool
	requireSecretKey       string
	requireAccessKeyID     string
	maxKeysCap             int
}

func newFakeS3Server(accessKey, secretKey string) *fakeS3Server {
	return &fakeS3Server{
		objects:            make(map[string]map[string]fakeS3Object),
		rejectUnsignedAuth: true,
		requireAccessKeyID: accessKey,
		requireSecretKey:   secretKey,
	}
}

func (s *fakeS3Server) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requestCount.Add(1)
		auth := r.Header.Get("Authorization")
		if s.rejectUnsignedAuth {
			if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 ") || !strings.Contains(auth, "Credential="+s.requireAccessKeyID+"/") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code><Message>Missing or invalid SigV4 Authorization header</Message></Error>"))
				return
			}
			if r.Header.Get("X-Amz-Date") == "" || r.Header.Get("X-Amz-Content-Sha256") == "" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("<Error><Code>InvalidRequest</Code></Error>"))
				return
			}
		}
		s.mu.Lock()
		s.lastAuthHeader = auth
		s.mu.Unlock()

		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		bucket, key, hasSlash := strings.Cut(trimmed, "/")
		if bucket == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !hasSlash || key == "" {
			if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
				s.handleListV2(w, r, bucket)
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
			s.handlePut(w, r, bucket, key)
		case http.MethodHead:
			s.handleHead(w, r, bucket, key)
		case http.MethodGet:
			s.handleGet(w, r, bucket, key)
		case http.MethodDelete:
			s.handleDelete(w, r, bucket, key)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

func (s *fakeS3Server) handlePut(w http.ResponseWriter, r *http.Request, bucket, key string) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if payloadHash := r.Header.Get("X-Amz-Content-Sha256"); payloadHash != "" && payloadHash != "UNSIGNED-PAYLOAD" {
		sum := sha256.Sum256(body)
		if hex.EncodeToString(sum[:]) != payloadHash {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("<Error><Code>XAmzContentSHA256Mismatch</Code></Error>"))
			return
		}
	}
	s.putCount.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	bkt := s.objects[bucket]
	if bkt == nil {
		bkt = make(map[string]fakeS3Object)
		s.objects[bucket] = bkt
	}
	existing, exists := bkt[key]
	if inm := strings.TrimSpace(r.Header.Get("If-None-Match")); inm == "*" && exists {
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte("<Error><Code>PreconditionFailed</Code></Error>"))
		return
	}
	if im := strings.TrimSpace(r.Header.Get("If-Match")); im != "" {
		if strings.HasSuffix(key, "/state.json") && s.conflictOnNextStatePut.CompareAndSwap(true, false) {
			// Simulate concurrent writer bumping PreemptionCount & ETag before our PUT lands.
			existing.etag = fmt.Sprintf("\"%x\"", md5.Sum(append(append([]byte{}, existing.data...), '!')))
			bkt[key] = existing
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte("<Error><Code>PreconditionFailed</Code></Error>"))
			return
		}
		if !exists || trimETag(existing.etag) != trimETag(im) {
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte("<Error><Code>PreconditionFailed</Code></Error>"))
			return
		}
	}
	md5Sum := md5.Sum(body)
	etag := fmt.Sprintf("\"%x\"", md5Sum)
	crcVal := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
	crcBytes := []byte{byte(crcVal >> 24), byte(crcVal >> 16), byte(crcVal >> 8), byte(crcVal)}
	crcB64 := base64.StdEncoding.EncodeToString(crcBytes)
	bkt[key] = fakeS3Object{
		data:        append([]byte(nil), body...),
		contentType: r.Header.Get("Content-Type"),
		etag:        etag,
		crc32c:      crcB64,
		modTime:     time.Now().UTC(),
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("x-amz-checksum-crc32c", crcB64)
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleHead(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	obj, exists := s.objects[bucket][key]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("x-amz-checksum-crc32c", obj.crc32c)
	w.Header().Set("Last-Modified", obj.modTime.UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
}

func (s *fakeS3Server) handleGet(w http.ResponseWriter, r *http.Request, bucket, key string) {
	s.mu.Lock()
	obj, exists := s.objects[bucket][key]
	s.mu.Unlock()
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("x-amz-checksum-crc32c", obj.crc32c)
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

func (s *fakeS3Server) handleDelete(w http.ResponseWriter, r *http.Request, bucket, key string) {
	im := strings.TrimSpace(r.Header.Get("If-Match"))
	if im != "" && s.forceDeleteIfMatch501.Load() {
		w.WriteHeader(http.StatusNotImplemented)
		_, _ = w.Write([]byte("<Error><Code>NotImplemented</Code></Error>"))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bkt := s.objects[bucket]
	existing, exists := bkt[key]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if im != "" && trimETag(existing.etag) != trimETag(im) {
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte("<Error><Code>PreconditionFailed</Code></Error>"))
		return
	}
	delete(bkt, key)
	w.WriteHeader(http.StatusNoContent)
}

func (s *fakeS3Server) handleListV2(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	delimiter := q.Get("delimiter")
	token := q.Get("continuation-token")
	maxKeys := 1000
	if mk := q.Get("max-keys"); mk != "" {
		if n, err := strconv.Atoi(mk); err == nil && n > 0 {
			maxKeys = n
		}
	}
	if s.maxKeysCap > 0 && maxKeys > s.maxKeysCap {
		maxKeys = s.maxKeysCap
	}

	s.mu.Lock()
	bkt := s.objects[bucket]
	var keys []string
	for k := range bkt {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)

	type entry struct {
		isPrefix bool
		key      string
		obj      fakeS3Object
	}
	seenPrefixes := make(map[string]bool)
	var entries []entry
	for _, k := range keys {
		if delimiter != "" {
			rest := strings.TrimPrefix(k, prefix)
			if idx := strings.Index(rest, delimiter); idx >= 0 {
				cp := prefix + rest[:idx+len(delimiter)]
				if !seenPrefixes[cp] {
					seenPrefixes[cp] = true
					entries = append(entries, entry{isPrefix: true, key: cp})
				}
				continue
			}
		}
		entries = append(entries, entry{key: k, obj: bkt[k]})
	}
	s.mu.Unlock()

	startIdx := 0
	if token != "" {
		if n, err := strconv.Atoi(token); err == nil && n >= 0 && n <= len(entries) {
			startIdx = n
		}
	}
	endIdx := startIdx + maxKeys
	isTruncated := false
	nextToken := ""
	if endIdx < len(entries) {
		isTruncated = true
		nextToken = strconv.Itoa(endIdx)
	} else {
		endIdx = len(entries)
	}

	var res s3ListBucketResult
	res.IsTruncated = isTruncated
	res.NextContinuationToken = nextToken
	for _, e := range entries[startIdx:endIdx] {
		if e.isPrefix {
			res.CommonPrefixes = append(res.CommonPrefixes, s3ListCommonPrefix{Prefix: e.key})
		} else {
			res.Contents = append(res.Contents, s3ListObjectItem{
				Key:          e.key,
				Size:         int64(len(e.obj.data)),
				ETag:         e.obj.etag,
				LastModified: e.obj.modTime.UTC().Format(time.RFC3339),
			})
		}
	}
	out, _ := xml.Marshal(res)
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}

func newTestS3Client(t *testing.T, endpoint, bucket string) *Client {
	t.Helper()
	c := NewClient(bucket, "hibernaut")
	c.Provider = StorageProviderS3
	c.AllowLoopbackEndpointForTest = true
	c.S3 = S3Config{
		Region:            "us-east-1",
		Endpoint:          endpoint,
		ForcePathStyle:    true,
		AllowInsecureHTTP: true,
		AccessKeyID:       "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey:   "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	c.endpointErr = nil
	c.ChunkSize = 64 * 1024
	c.Concurrency = 4
	c.DownloadConcurrency = 4
	c.RequireSignedManifests = true
	c.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
	return c
}

// TestS3SigV4OfficialVector verifies our pure-stdlib AWS SigV4 implementation
// against the official AWS S3 GET Object SigV4 test vector (test.txt in examplebucket).
func TestS3SigV4OfficialVector(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Range", "bytes=0-9")
	now := time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)
	cfg := S3Config{
		Region:          "us-east-1",
		AccessKeyID:     "AKIAIOSFODNN7EXAMPLE",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
	if err := signS3RequestAt(req, cfg, emptyPayloadSHA256, now); err != nil {
		t.Fatalf("signS3RequestAt: %v", err)
	}
	gotAuth := req.Header.Get("Authorization")
	wantSig := "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if !strings.Contains(gotAuth, "Signature="+wantSig) {
		t.Fatalf("SigV4 official AWS vector mismatch:\n got: %s\nwant signature: %s", gotAuth, wantSig)
	}
	if gotDate := req.Header.Get("X-Amz-Date"); gotDate != "20130524T000000Z" {
		t.Fatalf("X-Amz-Date = %q, want 20130524T000000Z", gotDate)
	}
	if gotHash := req.Header.Get("X-Amz-Content-Sha256"); gotHash != emptyPayloadSHA256 {
		t.Fatalf("X-Amz-Content-Sha256 = %q, want %q", gotHash, emptyPayloadSHA256)
	}

	// Verify special characters in URI path (: + @) and SessionToken are signed cleanly.
	reqSpecial, err := http.NewRequest(http.MethodPut, "https://s3.us-west-2.amazonaws.com/my-bkt/ns/a:b+c/obj?list-type=2&prefix=a%2Fb", nil)
	if err != nil {
		t.Fatalf("NewRequest special: %v", err)
	}
	cfgTok := cfg
	cfgTok.Region = "us-west-2"
	cfgTok.SessionToken = "FwoGZXIvYXdzEXAMPLETOKEN"
	if err := signS3RequestAt(reqSpecial, cfgTok, emptyPayloadSHA256, now); err != nil {
		t.Fatalf("signS3RequestAt special: %v", err)
	}
	if reqSpecial.Header.Get("X-Amz-Security-Token") != cfgTok.SessionToken {
		t.Fatalf("missing X-Amz-Security-Token header")
	}
	if !strings.Contains(reqSpecial.Header.Get("Authorization"), "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token") {
		t.Fatalf("unexpected SignedHeaders with session token: %s", reqSpecial.Header.Get("Authorization"))
	}
}

func TestS3ObjectURLPathAndVirtualHostedStyle(t *testing.T) {
	cPath := &Client{
		Provider: StorageProviderS3,
		Bucket:   "my-bucket",
		S3: S3Config{
			Region:            "us-west-2",
			Endpoint:          "http://minio.minio.svc:9000",
			ForcePathStyle:    true,
			AllowInsecureHTTP: true,
		},
	}
	uPath, err := cPath.s3ObjectURL("my-bucket", "hibernaut/ns/default/snap1/chunk:0.zst", nil)
	if err != nil {
		t.Fatalf("path-style s3ObjectURL: %v", err)
	}
	if !strings.HasPrefix(uPath, "http://minio.minio.svc:9000/my-bucket/hibernaut/ns/default/snap1/chunk%3A0.zst") {
		t.Fatalf("unexpected path-style URL: %s", uPath)
	}

	cVHost := &Client{
		Provider: StorageProviderS3,
		Bucket:   "my-bucket",
		S3: S3Config{
			Region:         "us-west-2",
			Endpoint:       "https://s3.us-west-2.amazonaws.com",
			ForcePathStyle: false,
		},
	}
	uVHost, err := cVHost.s3ObjectURL("my-bucket", "hibernaut/workloads/k/state.json", nil)
	if err != nil {
		t.Fatalf("virtual-hosted s3ObjectURL: %v", err)
	}
	if uVHost != "https://my-bucket.s3.us-west-2.amazonaws.com/hibernaut/workloads/k/state.json" {
		t.Fatalf("unexpected virtual-hosted URL: %s", uVHost)
	}
}

func TestS3EndpointSSRFAndCredentialRedaction(t *testing.T) {
	badURLs := []struct {
		url      string
		insecure bool
		loopback bool
	}{
		{"http://169.254.169.254", true, false},
		{"https://169.254.169.254/latest/meta-data", false, false},
		{"https://metadata.google.internal/computeMetadata/v1", false, false},
		{"https://[fe80::1]:9000", false, false},
		{"http://minio.minio.svc:9000", false, false}, // insecure HTTP rejected unless AllowInsecureHTTP=true
		{"http://127.0.0.1:9000", true, false},        // loopback rejected unless AllowLoopbackEndpointForTest=true
		{"ftp://s3.us-east-1.amazonaws.com", true, false},
	}
	for _, tc := range badURLs {
		if err := ValidateStorageEndpointURL(tc.url, tc.insecure, tc.loopback); err == nil {
			t.Errorf("ValidateStorageEndpointURL(%q, insecure=%v, loopback=%v) succeeded, want error", tc.url, tc.insecure, tc.loopback)
		}
	}
	goodURLs := []struct {
		url      string
		insecure bool
		loopback bool
	}{
		{"https://s3.us-west-2.amazonaws.com", false, false},
		{"http://minio.minio.svc:9000", true, false},
		{"http://127.0.0.1:9000", true, true},
	}
	for _, tc := range goodURLs {
		if err := ValidateStorageEndpointURL(tc.url, tc.insecure, tc.loopback); err != nil {
			t.Errorf("ValidateStorageEndpointURL(%q, insecure=%v, loopback=%v) failed: %v", tc.url, tc.insecure, tc.loopback, err)
		}
	}

	c := &Client{
		Provider: StorageProviderS3,
		S3: S3Config{
			AccessKeyID:     "AKIASECRETKEYID",
			SecretAccessKey: "SUPER_SECRET_AWS_KEY_VALUE_12345",
			SessionToken:    "TEMP_SESSION_TOKEN_XYZ",
		},
	}
	raw := "Authorization: AWS4-HMAC-SHA256 Credential=AKIASECRETKEYID/20261125/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=deadbeef0123456789 " +
		"X-Amz-Credential=AKIASECRETKEYID%2F20261125 X-Amz-Signature=abcdef0123456789 " +
		"secret=SUPER_SECRET_AWS_KEY_VALUE_12345 token=TEMP_SESSION_TOKEN_XYZ"
	redacted := c.redactClientError(errors.New(raw)).Error()
	for _, leaked := range []string{"SUPER_SECRET_AWS_KEY_VALUE_12345", "TEMP_SESSION_TOKEN_XYZ", "AKIASECRETKEYID", "deadbeef0123456789", "abcdef0123456789"} {
		if strings.Contains(redacted, leaked) {
			t.Fatalf("redacted text leaked secret %q: %s", leaked, redacted)
		}
	}
}

func TestS3EndToEndPipelinedUploadLiveTailDownloadCASAndPagination(t *testing.T) {
	srv := newFakeS3Server("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	srv.maxKeysCap = 2 // force ListObjectsV2 pagination across multiple pages
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	c := newTestS3Client(t, ts.URL, "s3-test-bucket").WithNamespace("ml-s3")
	ctx := context.Background()

	// Auth readiness without GCE metadata calls.
	if !c.HasValidAccessToken() {
		t.Fatal("expected S3 client with static credentials to report HasValidAccessToken()=true")
	}
	if err := c.RefreshAccessToken(ctx); err != nil {
		t.Fatalf("S3 RefreshAccessToken: %v", err)
	}
	if uri := c.WorkloadStateURI("ml-s3/job-1"); !strings.HasPrefix(uri, "s3://s3-test-bucket/") {
		t.Fatalf("WorkloadStateURI = %q, want s3:// prefix", uri)
	}
	if uri := c.SnapshotPrefixURI("snap-1"); !strings.HasPrefix(uri, "s3://s3-test-bucket/") {
		t.Fatalf("SnapshotPrefixURI = %q, want s3:// prefix", uri)
	}
	if _, err := c.CheckBucketAccess(ctx); err != nil {
		t.Fatalf("S3 CheckBucketAccess: %v", err)
	}

	// 1. Multi-chunk PipelinedUploadSession + LiveTail + HMAC gcs-index.json + DownloadSnapshot.
	srcBase := t.TempDir()
	srcSnapDir := filepath.Join(srcBase, "artifacts", "snap-s3-1", "containers", "trainer")
	if err := os.MkdirAll(srcSnapDir, 0o755); err != nil {
		t.Fatalf("mkdir srcSnapDir: %v", err)
	}
	// Create files exceeding ChunkSize (64 KiB) so multi-chunk upload & ranged download are exercised.
	bigPayload := bytes.Repeat([]byte("hibernaut-s3-checkpoint-tensor-data-0123456789abcdef"), 4000) // ~208 KiB
	if err := os.WriteFile(filepath.Join(srcSnapDir, "pages-1.img"), bigPayload, 0o600); err != nil {
		t.Fatalf("write pages-1.img: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcSnapDir, "pstree.img"), []byte("pstree-header-payload"), 0o600); err != nil {
		t.Fatalf("write pstree.img: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcSnapDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
		t.Fatalf("write manifest.yaml: %v", err)
	}

	sess, err := c.StartPipelinedUpload(ctx, srcBase, "snap-s3-1", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload over S3: %v", err)
	}
	stats, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("PipelinedUploadSession.Finish over S3: %v", err)
	}
	if stats.TotalChunks < 3 {
		t.Fatalf("expected >= 3 chunks uploaded, got %d", stats.TotalChunks)
	}

	// Verify committed HMAC-signed index.
	idx, err := c.VerifySnapshotCommitted(ctx, "snap-s3-1", "trainer")
	if err != nil {
		t.Fatalf("VerifySnapshotCommitted over S3: %v", err)
	}
	if idx.ContentUID != "snap-s3-1" || idx.Namespace != "ml-s3" {
		t.Fatalf("unexpected SnapshotIndex: %+v", idx)
	}

	// Verify If-None-Match: * exclusive create returns ErrPreconditionFailed on duplicate immutable object.
	dupObj := c.SnapshotIndexObjectName("snap-s3-1", "trainer")
	tampered := []byte("tampered")
	tamperedCRC := crc32.Checksum(tampered, crc32.MakeTable(crc32.Castagnoli))
	if _, err := c.uploadBytesOnceWithGeneration(ctx, ctx, dupObj, tampered, "application/json", tamperedCRC, uploadModeExclusiveCreate, "0", nil); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on duplicate If-None-Match:*, got %v", err)
	}

	// DownloadSnapshot back to a clean directory and verify byte-for-byte integrity.
	dstBase := t.TempDir()
	dlStats, err := c.DownloadSnapshot(ctx, dstBase, "snap-s3-1", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot over S3: %v", err)
	}
	if dlStats.TotalChunks != stats.TotalChunks {
		t.Fatalf("downloaded %d chunks, want %d", dlStats.TotalChunks, stats.TotalChunks)
	}
	gotPages, err := os.ReadFile(filepath.Join(dstBase, "artifacts", "snap-s3-1", "containers", "trainer", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, bigPayload) {
		t.Fatalf("restored pages-1.img mismatch (err=%v, len=%d vs %d)", err, len(gotPages), len(bigPayload))
	}

	// Verify LiveTail reader + DownloadSnapshot promotion works over S3 (ListObjectsV2 pagination + chunk download).
	ltBase := t.TempDir()
	c.EnsureLiveTail(ctx, ltBase, "snap-s3-1", "trainer", logr.Discard())
	time.Sleep(150 * time.Millisecond)
	ltStats, err := c.DownloadSnapshot(ctx, ltBase, "snap-s3-1", "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot after EnsureLiveTail over S3: %v", err)
	}
	if ltStats.TotalChunks != stats.TotalChunks {
		t.Fatalf("LiveTail chunk count = %d, want %d", ltStats.TotalChunks, stats.TotalChunks)
	}
	gotLTPages, err := os.ReadFile(filepath.Join(ltBase, "artifacts", "snap-s3-1", "containers", "trainer", "pages-1.img"))
	if err != nil || !bytes.Equal(gotLTPages, bigPayload) {
		t.Fatalf("LiveTail restored pages-1.img mismatch (err=%v)", err)
	}

	// 2. SaveWorkloadState CAS with If-Match conflict retry.
	logicalKey := "ml-s3/train-job"
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:            logicalKey,
		Namespace:             "ml-s3",
		WorkloadKind:          "Job",
		WorkloadName:          "train-job",
		LastSnapshotID:        "snap-s3-1",
		SnapshotBucket:        "s3-test-bucket",
		LastSnapshotCreatedAt: time.Now().UTC().Format(time.RFC3339),
		PreemptionCount:       1,
		UpdatedAt:             time.Now().UTC(),
	}); err != nil {
		t.Fatalf("initial SaveWorkloadState over S3: %v", err)
	}
	srv.conflictOnNextStatePut.Store(true)
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:      logicalKey,
		Namespace:       "ml-s3",
		WorkloadKind:    "Job",
		WorkloadName:    "train-job",
		LastSnapshotID:  "snap-s3-1",
		SnapshotBucket:  "s3-test-bucket",
		PreemptionCount: 2,
		UpdatedAt:       time.Now().UTC().Add(time.Second),
	}); err != nil {
		t.Fatalf("CAS-retry SaveWorkloadState over S3: %v", err)
	}
	loaded, gen, err := c.LoadWorkloadStateWithGeneration(ctx, logicalKey)
	if err != nil || loaded == nil || gen == "" || loaded.PreemptionCount != 2 {
		t.Fatalf("LoadWorkloadStateWithGeneration = (%+v, %q, %v), want PreemptionCount=2", loaded, gen, err)
	}

	// 3. DeleteWorkloadStateIfGenerationMatch: wrong ETag fails 412, 501 fallback HEAD-verifies!
	if err := c.DeleteWorkloadStateIfGenerationMatch(ctx, logicalKey, "\"wrong-etag\""); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on wrong ETag delete, got %v", err)
	}
	srv.forceDeleteIfMatch501.Store(true)
	if err := c.DeleteWorkloadStateIfGenerationMatch(ctx, logicalKey, "\"wrong-etag\""); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on 501 HEAD-verify mismatch, got %v", err)
	}
	if err := c.DeleteWorkloadStateIfGenerationMatch(ctx, logicalKey, gen); err != nil {
		t.Fatalf("expected 501 HEAD-verify match delete to succeed, got %v", err)
	}
	afterDel, err := c.LoadWorkloadState(ctx, logicalKey)
	if err != nil || afterDel != nil {
		t.Fatalf("expected WorkloadState deleted after 501 fallback, got (%+v, %v)", afterDel, err)
	}

	// 4. ListObjectsV2 pagination & DeleteSnapshot.
	delStats, err := c.DeleteSnapshot(ctx, "snap-s3-1", logr.Discard())
	if err != nil {
		t.Fatalf("DeleteSnapshot over S3: %v", err)
	}
	if delStats.DeletedObjects < 4 {
		t.Fatalf("expected >= 4 deleted S3 objects across paginated ListObjectsV2, got %d", delStats.DeletedObjects)
	}
}

func TestS3AndGCSSSRFDialRedirectListAndEncodedRedaction(t *testing.T) {
	// 1. Dial-time resolved-IP SSRF guard blocks metadata, IPv4-mapped IPv6, link-local, unspecified, and multicast IPs.
	for _, blockedIP := range []string{
		"169.254.169.254",
		"::ffff:169.254.169.254",
		"fe80::1",
		"fd00:ec2::254",
		"0.0.0.0",
		"::",
		"224.0.0.1",
	} {
		if blocked, _ := isBlockedDialIP(net.ParseIP(blockedIP)); !blocked {
			t.Errorf("isBlockedDialIP(%q) = false, want true", blockedIP)
		}
	}
	for _, allowedIP := range []string{"127.0.0.1", "::1", "10.0.0.5", "34.120.1.1"} {
		if blocked, reason := isBlockedDialIP(net.ParseIP(allowedIP)); blocked {
			t.Errorf("isBlockedDialIP(%q) = true (%s), want false", allowedIP, reason)
		}
	}

	// 2. listPageWithRetry must enforce ValidateEndpoint() and block GCS_ENDPOINT=http://169.254.169.254.
	t.Setenv("GCS_ENDPOINT", "http://169.254.169.254")
	t.Setenv("GCE_ACCESS_TOKEN", "should-never-be-sent")
	gcsBad := NewClient("bkt", "hibernaut")
	if err := gcsBad.ValidateEndpoint(); err == nil {
		t.Fatal("expected ValidateEndpoint error for GCS_ENDPOINT=http://169.254.169.254")
	}
	if _, err := gcsBad.listPageWithRetry(context.Background(), "http://169.254.169.254/storage/v1/b/bkt/o", "prefix"); err == nil || !strings.Contains(err.Error(), "SSRF") && !strings.Contains(err.Error(), "insecure http") {
		t.Fatalf("expected listPageWithRetry to reject blocked GCS_ENDPOINT, got %v", err)
	}

	// 3. HTTP redirect to metadata IP must be blocked by newHTTPClient CheckRedirect.
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirSrv.Close()
	cRedir := newTestS3Client(t, redirSrv.URL, "redir-bkt")
	cRedir.RetryMaxAttempts = 1
	if _, err := cRedir.GetObjectMetadata(context.Background(), "obj"); err == nil || !strings.Contains(err.Error(), "SSRF") {
		t.Fatalf("expected SSRF redirect block error, got %v", err)
	}

	// 4. URL-encoded SecretAccessKey and SessionToken must be redacted by redactClientError.
	cSec := &Client{
		Provider: StorageProviderS3,
		S3: S3Config{
			SecretAccessKey: "unit-test-secret/part+plus=eq",
			SessionToken:    "tok/with+special=chars",
		},
	}
	encodedErr := errors.New("upstream error sec=" + url.QueryEscape(cSec.S3.SecretAccessKey) + " tok=" + awsURIEncode(cSec.S3.SessionToken, true))
	redacted := cSec.redactClientError(encodedErr).Error()
	for _, leaked := range []string{"unit-test-secret", "plus", "special"} {
		if strings.Contains(redacted, leaked) {
			t.Fatalf("encoded secret leaked %q in redacted error: %s", leaked, redacted)
		}
	}
}

func TestV012ReviewFixesLoopbackSSRFMetadataPoolSplitBucketInjectionBodyRedactionAndRange200(t *testing.T) {
	ctx := context.Background()

	// 1. Storage data-plane HTTP client blocks loopback and metadata IPs in production,
	// while pickTokenHTTPClient() uses the decoupled token pool so GKE metadata (169.254.169.254)
	// and Workload Identity pool auto-detection remain functional!
	loopSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer loopSrv.Close()

	prodClient := NewClient("prod-bkt", "hibernaut")
	if prodClient.AllowLoopbackEndpointForTest {
		t.Fatal("expected AllowLoopbackEndpointForTest=false by default in NewClient")
	}
	if _, err := prodClient.httpClients[0].Get(loopSrv.URL); err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("expected production storage HTTP client to block loopback dial, got %v", err)
	}
	if _, err := prodClient.httpClients[0].Get("http://169.254.169.254/computeMetadata/v1/project/project-id"); err == nil || !strings.Contains(err.Error(), "SSRF") {
		t.Fatalf("expected production storage HTTP client to block 169.254.169.254 metadata IP, got %v", err)
	}
	tokenHC := prodClient.pickTokenHTTPClient()
	if tokenHC == prodClient.httpClients[0] || tokenHC.Transport == prodClient.httpClients[0].Transport {
		t.Fatal("expected pickTokenHTTPClient() to be decoupled from storage data-plane SSRF-restricted httpClients")
	}
	respTok, err := tokenHC.Get(loopSrv.URL)
	if err != nil {
		t.Fatalf("expected decoupled token HTTP client to allow non-storage token server calls, got %v", err)
	}
	_ = respTok.Body.Close()

	// 2. CheckRedirect blocks cross-origin redirects from non-loopback origin to loopback even when
	// loopback is permitted for test endpoints, and blocks loopback redirects in production.
	nonLoopReq, _ := http.NewRequest(http.MethodGet, "https://s3.us-east-1.amazonaws.com/bucket/key", nil)
	loopTargetReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:9000/secret", nil)
	if err := prodClient.httpClients[0].CheckRedirect(loopTargetReq, []*http.Request{nonLoopReq}); err == nil || !strings.Contains(err.Error(), "SSRF") {
		t.Fatalf("expected production CheckRedirect to block redirect to 127.0.0.1, got %v", err)
	}
	testClient := newTestS3Client(t, loopSrv.URL, "s3-redir-bkt")
	if err := testClient.httpClients[0].CheckRedirect(loopTargetReq, []*http.Request{nonLoopReq}); err == nil || !strings.Contains(err.Error(), "SSRF") {
		t.Fatalf("expected CheckRedirect to block non-loopback -> loopback redirect even in test mode, got %v", err)
	}

	// 3. s3ObjectURL validates bucket names strictly against host/URL injection.
	cVHost := &Client{
		Provider: StorageProviderS3,
		S3: S3Config{
			Region:         "us-west-2",
			Endpoint:       "https://s3.us-west-2.amazonaws.com",
			ForcePathStyle: false,
		},
	}
	for _, badBucket := range []string{
		"169.254.169.254#",
		"evil.com@",
		"bad/bucket",
		"bad_underscore_vhost",
		"UPPERCASE-BUCKET",
		strings.Repeat("a", 64),
	} {
		if u, err := cVHost.s3ObjectURL(badBucket, "hibernaut/obj", nil); err == nil {
			t.Errorf("s3ObjectURL(%q) unexpectedly succeeded with %q", badBucket, u)
		}
	}

	// 4. S3 HTTP error response bodies containing verbatim SecretAccessKey / SessionToken must be redacted.
	secretVal := "RAW_UNPREFIXED_SECRET_999_XYZ"
	tokVal := "RAW_UNPREFIXED_SESSION_888_ABC"
	leakSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, "<Error><Message>echoed %s and %s</Message></Error>", secretVal, tokVal)
	}))
	defer leakSrv.Close()
	cLeak := newTestS3Client(t, leakSrv.URL, "leak-bkt")
	cLeak.S3.SecretAccessKey = secretVal
	cLeak.S3.SessionToken = tokVal
	cLeak.RetryMaxAttempts = 1
	_, leakErr := cLeak.GetObjectMetadata(ctx, "hibernaut/test")
	if leakErr == nil {
		t.Fatal("expected HTTP 403 error from leakSrv")
	}
	if strings.Contains(leakErr.Error(), secretVal) || strings.Contains(leakErr.Error(), tokVal) {
		t.Fatalf("S3 error body leaked verbatim credentials: %s", leakErr.Error())
	}

	// 5. DownloadObjectRange must reject HTTP 200 OK full-object responses when Range header was sent
	// (both S3 and GCS JSON paths).
	full200Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0123456789abcdef"))
	}))
	defer full200Srv.Close()

	cS3Range := newTestS3Client(t, full200Srv.URL, "range-bkt")
	cS3Range.RetryMaxAttempts = 1
	if _, err := cS3Range.DownloadObjectRange(ctx, "hibernaut/obj", 0, 4); err == nil {
		t.Fatal("expected S3 DownloadObjectRange to reject HTTP 200 OK full-body response on ranged request")
	}

	cGCSRange := NewClient("range-bkt", "hibernaut")
	cGCSRange.BaseURL = full200Srv.URL
	cGCSRange.AllowLoopbackEndpointForTest = true
	cGCSRange.RetryMaxAttempts = 1
	cGCSRange.tokenPtr.Store(&tokenState{cachedToken: "tok", tokenExpiry: time.Now().Add(time.Hour)})
	if _, err := cGCSRange.DownloadObjectRange(ctx, "hibernaut/obj", 0, 4); err == nil {
		t.Fatal("expected GCS JSON DownloadObjectRange to reject HTTP 200 OK full-body response on ranged request")
	}
}

func TestV012Round3AuditWorkloadStateClockSkewAndRangeHardening(t *testing.T) {
	ctx := context.Background()

	// 1. SaveWorkloadStateExcludingSnapshots must never resurrect an intentionally pruned/expired
	// snapshot under node-to-controller NTP clock skew (existing.UpdatedAt > incoming.UpdatedAt)
	// while still protecting a genuinely newer concurrent preemption with a different snapshot ID.
	fakeS3 := newFakeS3Server("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	srv := httptest.NewServer(fakeS3.handler())
	defer srv.Close()
	c := newTestS3Client(t, srv.URL, "clock-skew-bkt")
	c.ManifestHMACKey = []byte("test-hmac-key-round3-clock-skew")

	baseNow := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
	// Simulate GPU node agent writing Resumed WorkloadState with a clock 5s ahead of controller.
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:            "ml-spot/job-skew",
		Namespace:             "ml-spot",
		WorkloadKind:          "Job",
		WorkloadName:          "job-skew",
		ContainerName:         "trainer",
		LastSnapshotID:        "snap-pruned-1",
		SnapshotBucket:        "clock-skew-bkt",
		LastSnapshotCreatedAt: baseNow.Add(-2 * time.Minute).Format(time.RFC3339),
		Phase:                 "Resumed",
		PreemptionCount:       2,
		ColdRestartCount:      1,
		UpdatedAt:             baseNow.Add(5 * time.Second),
	}); err != nil {
		t.Fatalf("seed WorkloadState: %v", err)
	}
	seedCommittedIndex := func(snapID string) {
		t.Helper()
		idx := SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml-spot",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     baseNow.Add(-2 * time.Minute),
			Files: []FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		}
		sig, sErr := ComputeSnapshotIndexHMAC(idx, c.ManifestHMACKey)
		if sErr != nil {
			t.Fatalf("sign index %s: %v", snapID, sErr)
		}
		idx.HMACKeyID = DeriveHMACKeyID(c.ManifestHMACKey)
		idx.HMACSHA256 = sig
		raw, _ := json.Marshal(idx)
		if _, err := c.uploadBytesWithGenerationMatch(ctx, c.WithNamespace("ml-spot").SnapshotIndexObjectName(snapID, "trainer"), raw, "application/json", "0"); err != nil {
			t.Fatalf("seed index %s: %v", snapID, err)
		}
	}

	// Put a valid committed index object so workloadStateSnapshotMissing reports snap-pruned-1 as still present
	// (matching the real window before async object deletion executes).
	seedCommittedIndex("snap-pruned-1")
	seedCommittedIndex("snap-concurrent-2")

	// Controller prunes snap-pruned-1 at baseNow (5s behind existing.UpdatedAt).
	if err := c.SaveWorkloadStateExcludingSnapshots(ctx, WorkloadState{
		LogicalKey:       "ml-spot/job-skew",
		Namespace:        "ml-spot",
		WorkloadKind:     "Job",
		WorkloadName:     "job-skew",
		ContainerName:    "trainer",
		LastSnapshotID:   "",
		Phase:            "Resumed",
		PreemptionCount:  2,
		ColdRestartCount: 1,
		UpdatedAt:        baseNow,
	}, "snap-pruned-1"); err != nil {
		t.Fatalf("SaveWorkloadStateExcludingSnapshots: %v", err)
	}
	got, err := c.LoadWorkloadState(ctx, "ml-spot/job-skew")
	if err != nil || got == nil {
		t.Fatalf("LoadWorkloadState after prune: ws=%+v err=%v", got, err)
	}
	if got.LastSnapshotID != "" {
		t.Fatalf("clock-skewed pruned snapshot was resurrected in WorkloadState: got LastSnapshotID=%q", got.LastSnapshotID)
	}
	if got.PreemptionCount != 2 || got.ColdRestartCount != 1 {
		t.Fatalf("expected counters preserved (2, 1), got (%d, %d)", got.PreemptionCount, got.ColdRestartCount)
	}
	if !got.UpdatedAt.After(baseNow.Add(5 * time.Second)) {
		t.Fatalf("expected UpdatedAt to advance monotonically past existing.UpdatedAt, got %s", got.UpdatedAt)
	}

	// Now verify a genuinely newer concurrent snapshot (snap-concurrent-2 != snap-pruned-1) IS preserved,
	// while an excluded PreviousSnapshotID (snap-pruned-1) is NOT resurrected alongside it.
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:                "ml-spot/job-skew",
		Namespace:                 "ml-spot",
		WorkloadKind:              "Job",
		WorkloadName:              "job-skew",
		ContainerName:             "trainer",
		LastSnapshotID:            "snap-concurrent-2",
		SnapshotBucket:            "clock-skew-bkt",
		PreviousSnapshotID:        "snap-pruned-1",
		PreviousSnapshotBucket:    "clock-skew-bkt",
		PreviousSnapshotCreatedAt: baseNow.Add(-4 * time.Hour).Format(time.RFC3339),
		Phase:                     "Migrating",
		PreemptionCount:           3,
		ColdRestartCount:          1,
		UpdatedAt:                 baseNow.Add(10 * time.Second),
	}); err != nil {
		t.Fatalf("save concurrent snapshot state: %v", err)
	}
	if err := c.SaveWorkloadStateExcludingSnapshots(ctx, WorkloadState{
		LogicalKey:       "ml-spot/job-skew",
		Namespace:        "ml-spot",
		WorkloadKind:     "Job",
		WorkloadName:     "job-skew",
		ContainerName:    "trainer",
		LastSnapshotID:   "",
		Phase:            "Resumed",
		PreemptionCount:  2,
		ColdRestartCount: 1,
		UpdatedAt:        baseNow,
	}, "snap-pruned-1"); err != nil {
		t.Fatalf("SaveWorkloadStateExcludingSnapshots with concurrent newer snap: %v", err)
	}
	got2, err := c.LoadWorkloadState(ctx, "ml-spot/job-skew")
	if err != nil || got2 == nil {
		t.Fatalf("LoadWorkloadState after concurrent check: ws=%+v err=%v", got2, err)
	}
	if got2.LastSnapshotID != "snap-concurrent-2" || got2.PreemptionCount != 3 || got2.PreviousSnapshotID != "" || got2.PreviousSnapshotCreatedAt != "" {
		t.Fatalf("expected concurrent newer snapshot snap-concurrent-2 (preempt=3) preserved and excluded PreviousSnapshotID cleared, got %+v", got2)
	}

	// 2. canonicalHostForSigV4 lowercases mixed-case hostnames and strips default ports.
	upperReq, err := http.NewRequest(http.MethodGet, "https://S3.US-WEST-2.AmazonAWS.com:443/bkt/obj", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if gotHost := canonicalHostForSigV4(upperReq); gotHost != "s3.us-west-2.amazonaws.com" {
		t.Fatalf("canonicalHostForSigV4 uppercase = %q, want s3.us-west-2.amazonaws.com", gotHost)
	}

	// 3. ValidateStorageEndpointURL rejects *.localhost subdomains in production.
	if err := ValidateStorageEndpointURL("http://minio.localhost:9000", true, false); err == nil {
		t.Fatal("expected *.localhost endpoint to be rejected when allowLoopback=false")
	}

	// 4. DownloadObjectRange validates 206 Content-Range and bounds payload length across S3, GCS JSON, and GCS XML.
	rangeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "oversized"):
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("0123456789abcdef"))
		case strings.Contains(r.URL.Path, "wrong-range"):
			w.Header().Set("Content-Range", "bytes 0-4/100")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("01234"))
		case strings.Contains(r.URL.Path, "clamped-eof"):
			w.Header().Set("Content-Range", "bytes 5-9/10")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("56789"))
		case strings.Contains(r.URL.Path, "no-cr-header"):
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("56789"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer rangeSrv.Close()

	cS3 := newTestS3Client(t, rangeSrv.URL, "range-bkt")
	cS3.RetryMaxAttempts = 1
	cGCSJSON := NewClient("range-bkt", "hibernaut")
	cGCSJSON.BaseURL = rangeSrv.URL
	cGCSJSON.Protocol = GCSProtocolJSON
	cGCSJSON.AllowLoopbackEndpointForTest = true
	cGCSJSON.RetryMaxAttempts = 1
	cGCSJSON.tokenPtr.Store(&tokenState{cachedToken: "tok", tokenExpiry: time.Now().Add(time.Hour)})
	cGCSXML := NewClient("range-bkt", "hibernaut")
	cGCSXML.BaseURL = rangeSrv.URL
	cGCSXML.Protocol = GCSProtocolXML
	cGCSXML.AllowLoopbackEndpointForTest = true
	cGCSXML.RetryMaxAttempts = 1
	cGCSXML.tokenPtr.Store(&tokenState{cachedToken: "tok", tokenExpiry: time.Now().Add(time.Hour)})

	for name, cli := range map[string]*Client{"s3": cS3, "gcs-json": cGCSJSON, "gcs-xml": cGCSXML} {
		if _, err := cli.DownloadObjectRange(ctx, "hibernaut/oversized", 0, 4); err == nil {
			t.Errorf("%s: expected oversized 206 body to be rejected", name)
		}
		if _, err := cli.DownloadObjectRange(ctx, "hibernaut/wrong-range", 5, 9); err == nil {
			t.Errorf("%s: expected mismatched Content-Range to be rejected", name)
		}
		clamped, err := cli.DownloadObjectRange(ctx, "hibernaut/clamped-eof", 5, 99)
		if err != nil || string(clamped) != "56789" {
			t.Errorf("%s: expected clamped EOF 206 bytes 5-9/10 to succeed with 56789, got %q err=%v", name, string(clamped), err)
		}
		noCR, err := cli.DownloadObjectRange(ctx, "hibernaut/no-cr-header", 5, 9)
		if err != nil || string(noCR) != "56789" {
			t.Errorf("%s: expected 206 without Content-Range header within bounds to succeed with 56789, got %q err=%v", name, string(noCR), err)
		}
	}
}

func TestV012Round4LiveTailErrorRedactsS3Secrets(t *testing.T) {
	secretVal := "s3cr3t-livetail-body-token-999"
	sessVal := "s3ss10n-livetail-body-token-888"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = fmt.Fprintf(w, "upstream failure echoing secret=%s token=%s", secretVal, sessVal)
	}))
	defer srv.Close()

	cli := newTestS3Client(t, srv.URL, "lt-redact-bkt")
	cli.S3.SecretAccessKey = secretVal
	cli.S3.SessionToken = sessVal
	cli.RetryMaxAttempts = 1

	tmpFile, err := os.CreateTemp(t.TempDir(), "lt-chunk-*")
	if err != nil {
		t.Fatal(err)
	}
	defer tmpFile.Close()

	sess := &liveTailSession{
		client: cli,
	}
	_, dlErr := sess.downloadTailChunkOnce(context.Background(), tmpFile, tailTask{
		objectName: "hibernaut/snap-1/trainer/chunks/pages-1.img.part0000",
		wireSize:   64,
	}, make([]byte, 4096))
	if dlErr == nil {
		t.Fatal("expected HTTP 500 error from LiveTail S3 download")
	}
	if strings.Contains(dlErr.Error(), secretVal) || strings.Contains(dlErr.Error(), sessVal) {
		t.Fatalf("LiveTail error leaked raw S3 credentials: %v", dlErr)
	}
}

func TestV012Round5ReviewS3SSRFZoneIDAndSliceCRC(t *testing.T) {
	// 1. IPv6 zone-qualified link-local, metadata, and production loopback URLs must be rejected
	// by ValidateStorageEndpointURL and recognized by isLoopbackHost.
	zoneCases := []struct {
		raw               string
		allowInsecureHTTP bool
		allowLoopback     bool
	}{
		{"http://[fe80::1%25eth0]:9000", true, false},
		{"https://[fe80::1%25eth0]", false, false},
		{"http://[fd00:ec2::254%25eth0]:80", true, false},
		{"http://[::1%25lo]:9000", true, false},
	}
	for _, tc := range zoneCases {
		if err := ValidateStorageEndpointURL(tc.raw, tc.allowInsecureHTTP, tc.allowLoopback); err == nil {
			t.Errorf("ValidateStorageEndpointURL(%q, insecure=%v, loopback=%v) unexpectedly succeeded; expected SSRF rejection",
				tc.raw, tc.allowInsecureHTTP, tc.allowLoopback)
		}
	}
	if !isLoopbackHost("::1%lo") {
		t.Errorf("expected isLoopbackHost(\"::1%%lo\") == true")
	}

	// 2. s3ObjectURL must preserve percent-encoding for endpoint base paths with spaces.
	cliBase := NewClient("bkt-path", "hibernaut")
	cliBase.Provider = StorageProviderS3
	cliBase.S3 = S3Config{
		Region:          "us-east-1",
		Endpoint:        "https://proxy.example.com/s3%20gw",
		ForcePathStyle:  true,
		AccessKeyID:     "AKIA",
		SecretAccessKey: "SECRET",
	}
	gotURL, err := cliBase.s3ObjectURL("bkt-path", "hibernaut/obj", nil)
	if err != nil {
		t.Fatalf("s3ObjectURL failed: %v", err)
	}
	if strings.Contains(gotURL, " ") || !strings.Contains(gotURL, "/s3%20gw/bkt-path/hibernaut/obj") {
		t.Fatalf("s3ObjectURL produced unescaped base path URL: %q", gotURL)
	}

	// 3. uploadSliceS3Once must reject a mismatched X-Amz-Checksum-Crc32c response header.
	badCRC := encodeCRC32CBase64(0xdeadbeef)
	crcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"etag-bad-crc"`)
		w.Header().Set("X-Amz-Checksum-Crc32c", badCRC)
		w.WriteHeader(http.StatusOK)
	}))
	defer crcSrv.Close()

	tmpPath := filepath.Join(t.TempDir(), "chunk.bin")
	payload := bytes.Repeat([]byte("hibernaut-s3-slice-crc-check"), 128)
	if err := os.WriteFile(tmpPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	cliCRC := newTestS3Client(t, crcSrv.URL, "crc-slice-bkt")
	cliCRC.RetryMaxAttempts = 1
	_, _, upErr := cliCRC.uploadSliceS3Once(
		context.Background(),
		context.Background(),
		uploadTask{
			localPath:  tmpPath,
			offset:     0,
			length:     int64(len(payload)),
			objectName: "hibernaut/snap-1/trainer/chunks/chunk-0.bin",
		},
		uploadModeExclusiveCreate,
		true,
		nil,
	)
	if upErr == nil || !strings.Contains(upErr.Error(), "CRC32C mismatch") {
		t.Fatalf("expected uploadSliceS3Once to reject mismatched X-Amz-Checksum-Crc32c, got %v", upErr)
	}
}

func TestV012Round6ReviewS3ConflictLiveTailCRCAndIPv6PathStyle(t *testing.T) {
	ctx := context.Background()

	// 1. AWS S3 HTTP 409 ConditionalRequestConflict during concurrent conditional PUTs
	// must be retried in doWithGCSRetry and in SaveWorkloadState CAS loop.
	t.Run("aws_s3_409_conditional_request_conflict_retries", func(t *testing.T) {
		var putCalls atomic.Int32
		var storedBody []byte
		var storedETag string
		var mu sync.Mutex
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodHead:
				if storedBody == nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(storedBody)))
				w.Header().Set("ETag", storedETag)
				w.WriteHeader(http.StatusOK)
			case http.MethodGet:
				if storedBody == nil {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(storedBody)))
				w.Header().Set("ETag", storedETag)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(storedBody)
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				n := putCalls.Add(1)
				if n == 1 {
					w.WriteHeader(http.StatusConflict)
					_, _ = w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code><Message>A conflicting operation occurred. Try again.</Message></Error>`))
					return
				}
				storedBody = body
				storedETag = fmt.Sprintf(`"etag-%d"`, n)
				w.Header().Set("ETag", storedETag)
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		defer srv.Close()

		cli := newTestS3Client(t, srv.URL, "s3-409-bkt")
		cli.RetryBaseDelay = time.Millisecond
		cli.RetryMaxDelay = 5 * time.Millisecond
		cli.RetryMaxAttempts = 3
		cli.RequireSignedManifests = false

		// 1a. Immutable chunk upload retries after 409 ConditionalRequestConflict and succeeds.
		if _, err := cli.uploadBytesWithGenerationMatch(ctx, "hibernaut/chunk-0.bin", []byte("chunk-data"), "application/octet-stream", "0"); err != nil {
			t.Fatalf("expected upload to retry on 409 ConditionalRequestConflict, got %v", err)
		}
		if putCalls.Load() < 2 {
			t.Fatalf("expected at least 2 PUT attempts after 409, got %d", putCalls.Load())
		}

		// 1b. SaveWorkloadState retries outer CAS loop when inner retry returns persistent 409 Conflict.
		putCalls.Store(0)
		mu.Lock()
		storedBody = nil
		storedETag = ""
		mu.Unlock()
		cli.RetryMaxAttempts = 1
		if err := cli.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:     "ml/s3-409-cas",
			Namespace:      "ml",
			LastSnapshotID: "snap-409",
		}); err != nil {
			t.Fatalf("expected SaveWorkloadState to retry CAS on S3 HTTP 409, got %v", err)
		}
		if putCalls.Load() != 2 {
			t.Fatalf("expected 2 SaveWorkloadState CAS PUT attempts on S3 HTTP 409, got %d", putCalls.Load())
		}
	})

	// 2. S3 LiveTail downloadTailChunkOnce must verify X-Amz-Checksum-Crc32c before writing to disk.
	t.Run("s3_livetail_verifies_x_amz_checksum_crc32c", func(t *testing.T) {
		payload := bytes.Repeat([]byte("livetail-s3-crc-data"), 64)
		badCRC := encodeCRC32CBase64(0x12345678)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("X-Amz-Checksum-Crc32c", badCRC)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		defer srv.Close()

		cli := newTestS3Client(t, srv.URL, "lt-crc-bkt")
		tmpFile := filepath.Join(t.TempDir(), "pages-1.img")
		f, err := os.OpenFile(tmpFile, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		sess := &liveTailSession{client: cli}
		buf := make([]byte, 32*1024)
		_, dlErr := sess.downloadTailChunkOnce(ctx, f, tailTask{
			objectName: "hibernaut/snap-1/trainer/chunks/chunk-0.bin",
			offset:     0,
			wireSize:   int64(len(payload)),
			encoding:   ChunkEncodingRaw,
		}, buf)
		if dlErr == nil || !strings.Contains(dlErr.Error(), "CRC32C mismatch") {
			t.Fatalf("expected S3 LiveTail to reject mismatched X-Amz-Checksum-Crc32c, got %v", dlErr)
		}
	})

	// 3. useS3PathStyle must strip IPv6 %zone IDs so private IPv6 zone-qualified endpoints use path-style.
	t.Run("useS3PathStyle_strips_ipv6_zone", func(t *testing.T) {
		cli := NewClient("my-bucket", "hibernaut")
		cli.Provider = StorageProviderS3
		cli.S3 = S3Config{
			Region:          "us-east-1",
			Endpoint:        "https://[fd00::1%25eth0]:9000",
			ForcePathStyle:  false,
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
		}
		u, err := cli.s3ObjectURL("my-bucket", "hibernaut/obj", nil)
		if err != nil {
			t.Fatalf("s3ObjectURL failed: %v", err)
		}
		if strings.Contains(u, "my-bucket.[") || !strings.Contains(u, "/my-bucket/hibernaut/obj") {
			t.Fatalf("expected path-style URL for IPv6 zone-qualified endpoint, got %q", u)
		}
	})

	// 4. RFC 1122 0.0.0.0/8 ("this network") addresses must be blocked by isBlockedDialIP
	// and ValidateStorageEndpointURL (including IPv4-mapped IPv6 forms).
	t.Run("this_network_0_0_0_0_slash_8_blocked", func(t *testing.T) {
		for _, blockedIP := range []string{"0.0.0.0", "0.0.0.1", "0.1.2.3", "0.255.255.254", "::ffff:0.1.2.3"} {
			if blocked, _ := isBlockedDialIP(net.ParseIP(blockedIP)); !blocked {
				t.Errorf("isBlockedDialIP(%q) = false, want true", blockedIP)
			}
		}
		if err := ValidateStorageEndpointURL("https://0.1.2.3:9000", false, true); err == nil || !strings.Contains(err.Error(), "SSRF") {
			t.Fatalf("expected SSRF error for https://0.1.2.3:9000, got %v", err)
		}
	})

	// 5. Permanent client URL and bucket validation errors must short-circuit classifyGCSRetry
	// and doWithGCSRetry on attempt 1 without backoff retries.
	t.Run("permanent_url_and_bucket_validation_errors_not_retried", func(t *testing.T) {
		badClient := NewClient("bad_virtual_host_bucket", "hibernaut")
		badClient.Provider = StorageProviderS3
		badClient.S3 = S3Config{
			Region:          "us-east-1",
			Endpoint:        "https://s3.us-east-1.amazonaws.com",
			AccessKeyID:     "AKIA",
			SecretAccessKey: "SECRET",
		}
		_, vhostErr := badClient.s3ObjectURL("bad_virtual_host_bucket", "obj", nil)
		_, emptyBucketErr := badClient.s3ObjectURL("", "obj", nil)
		_, longBucketErr := badClient.s3ObjectURL(strings.Repeat("a", 64), "obj", nil)

		cases := []struct {
			name string
			err  error
		}{
			{"unsupported_scheme", ValidateStorageEndpointURL("ftp://s3.example.com", true, true)},
			{"embedded_userinfo", ValidateStorageEndpointURL("https://user:pass@s3.example.com", true, true)},
			{"missing_host", ValidateStorageEndpointURL("https:///bucket", true, true)},
			{"bad_url_parse", ValidateStorageEndpointURL("https://bad host\x7f", true, true)},
			{"invalid_gcs_bucket", ValidateBucketName("gs://my-bucket")},
			{"empty_s3_bucket", emptyBucketErr},
			{"oversized_s3_bucket", longBucketErr},
			{"underscored_vhost_bucket", vhostErr},
			{"redacted_permanent_error", badClient.redactClientError(ValidateStorageEndpointURL("https://user:SECRET@s3.example.com", true, true))},
		}
		for _, tc := range cases {
			if tc.err == nil {
				t.Fatalf("case %s: expected non-nil validation error", tc.name)
			}
			if retry, reason, _ := classifyGCSRetry(ctx, tc.err, 100*time.Millisecond); retry {
				t.Errorf("case %s: classifyGCSRetry(%v) = retry=true (%q), want false", tc.name, tc.err, reason)
			}
		}

		badClient.RetryMaxAttempts = 4
		badClient.RetryBaseDelay = 2 * time.Second
		var attempts atomic.Int32
		start := time.Now()
		err := badClient.doWithGCSRetry(ctx, "test_perm_cfg", "obj", func(_ int) error {
			attempts.Add(1)
			_, uErr := badClient.s3ObjectURL("bad_virtual_host_bucket", "obj", nil)
			return uErr
		})
		if err == nil {
			t.Fatal("expected doWithGCSRetry to return permanent validation error")
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt without retry for permanent bucket error, got %d", attempts.Load())
		}
		if time.Since(start) >= time.Second {
			t.Fatalf("expected immediate short-circuit without retry backoff, took %v", time.Since(start))
		}
	})
}

func TestV012Round8S3StatusErrorsNameS3Backend(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`))
		}
	}))
	defer srv.Close()

	cli := newTestS3Client(t, srv.URL, "s3-label-bkt")
	cli.RetryMaxAttempts = 1
	cli.RequireSignedManifests = false

	_, metaErr := cli.GetObjectMetadata(ctx, "hibernaut/obj")
	_, uploadErr := cli.uploadBytesWithGenerationMatch(ctx, "hibernaut/obj", []byte("data"), "application/octet-stream", "")
	_, listErr := cli.listObjectsWithPrefix(ctx, "hibernaut/")
	_, downloadErr := cli.downloadBytesWithRetry(ctx, "hibernaut/obj")
	deleteErr := cli.DeleteObject(ctx, "hibernaut/obj")
	for _, tc := range []struct {
		op  string
		err error
	}{
		{op: "metadata", err: metaErr},
		{op: "upload", err: uploadErr},
		{op: "list", err: listErr},
		{op: "download", err: downloadErr},
		{op: "delete", err: deleteErr},
	} {
		if tc.err == nil {
			t.Errorf("S3 %s against HTTP 403 returned nil error, want an HTTP status error", tc.op)
			continue
		}
		if msg := tc.err.Error(); !strings.Contains(msg, "S3 "+tc.op+" ") || strings.Contains(msg, "GCS "+tc.op+" ") {
			t.Errorf("S3 %s against HTTP 403 returned error %q, want it to name the S3 backend instead of GCS", tc.op, msg)
		}
	}

	gcsErr := &gcsHTTPStatusError{Op: "upload", ObjectName: "hibernaut/obj", StatusCode: http.StatusForbidden}
	if got, want := gcsErr.Error(), "GCS upload hibernaut/obj status 403: "; got != want {
		t.Errorf("gcsHTTPStatusError without Backend Error() = %q, want %q", got, want)
	}

	// A missing object (HTTP 404) surfaced by the shared downloadBytesWithRetry path must also
	// name the S3 backend and still classify as a 404 status error.
	notFoundSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
		}
	}))
	defer notFoundSrv.Close()
	missingCli := newTestS3Client(t, notFoundSrv.URL, "s3-label-bkt")
	missingCli.RetryMaxAttempts = 1
	_, missingErr := missingCli.downloadBytesWithRetry(ctx, "hibernaut/missing")
	var missingStatus *gcsHTTPStatusError
	if !errors.As(missingErr, &missingStatus) || missingStatus.StatusCode != http.StatusNotFound {
		t.Fatalf("S3 download of a missing object returned %v, want an HTTP 404 status error", missingErr)
	}
	if msg := missingErr.Error(); !strings.Contains(msg, "S3 download ") || strings.Contains(msg, "GCS download ") {
		t.Errorf("S3 download of a missing object returned error %q, want it to name the S3 backend instead of GCS", msg)
	}
}

func TestV012Round10MergeKeepsKnownSnapshotCreatedAts(t *testing.T) {
	tA := "2026-11-26T08:00:00Z"
	tB := "2026-11-26T09:00:00Z"
	existing := &WorkloadState{
		LogicalKey:                "ml-spot/job-ts",
		LastSnapshotID:            "snap-b",
		LastSnapshotCreatedAt:     tB,
		PreviousSnapshotID:        "snap-a",
		PreviousSnapshotCreatedAt: tA,
		PreemptionCount:           2,
		UpdatedAt:                 time.Date(2026, 11, 26, 9, 0, 1, 0, time.UTC),
	}
	newer := existing.UpdatedAt.Add(time.Minute)
	for _, tc := range []struct {
		name               string
		incoming           WorkloadState
		wantLast, wantPrev string
	}{
		{
			name:     "same snapshots written without timestamps keep them",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", LastSnapshotID: "snap-b", PreviousSnapshotID: "snap-a", Phase: "Resumed", PreemptionCount: 2, UpdatedAt: newer},
			wantLast: tB,
			wantPrev: tA,
		},
		{
			name:     "rotation carries the old last timestamp into previous",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", LastSnapshotID: "snap-c", LastSnapshotCreatedAt: "2026-11-26T10:00:00Z", PreviousSnapshotID: "snap-b", PreemptionCount: 3, UpdatedAt: newer},
			wantLast: "2026-11-26T10:00:00Z",
			wantPrev: tB,
		},
		{
			name:     "rollback to the previous snapshot keeps its timestamp",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", LastSnapshotID: "snap-a", PreemptionCount: 2, UpdatedAt: newer},
			wantLast: tA,
		},
		{
			name:     "unknown snapshot IDs stay without timestamps",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", LastSnapshotID: "snap-x", PreviousSnapshotID: "snap-y", PreemptionCount: 3, UpdatedAt: newer},
		},
		{
			name:     "explicit incoming timestamps are never overwritten",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", LastSnapshotID: "snap-b", LastSnapshotCreatedAt: "2026-11-26T09:00:00.5Z", PreemptionCount: 2, UpdatedAt: newer},
			wantLast: "2026-11-26T09:00:00.5Z",
		},
		{
			name:     "cleared snapshots stay cleared",
			incoming: WorkloadState{LogicalKey: "ml-spot/job-ts", PreemptionCount: 2, UpdatedAt: newer},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeWorkloadState(existing, tc.incoming)
			if got.LastSnapshotCreatedAt != tc.wantLast || got.PreviousSnapshotCreatedAt != tc.wantPrev {
				t.Fatalf("merge created-at = (last %q, prev %q), want (last %q, prev %q)",
					got.LastSnapshotCreatedAt, got.PreviousSnapshotCreatedAt, tc.wantLast, tc.wantPrev)
			}
		})
	}

	// End to end: a later SaveWorkloadState for the same snapshot from a writer that does not
	// know its commit time (for example a Hibernaut status without lastSnapshotCreatedAt) must
	// keep the timestamp already recorded in state.json.
	ctx := context.Background()
	fakeS3 := newFakeS3Server("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	srv := httptest.NewServer(fakeS3.handler())
	defer srv.Close()
	c := newTestS3Client(t, srv.URL, "created-at-bkt")
	c.ManifestHMACKey = []byte("test-hmac-key-round10-created-at")
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:            "ml-spot/job-ts",
		Namespace:             "ml-spot",
		LastSnapshotID:        "snap-b",
		LastSnapshotCreatedAt: tB,
		Phase:                 "Migrating",
		PreemptionCount:       1,
		UpdatedAt:             existing.UpdatedAt,
	}); err != nil {
		t.Fatalf("seed WorkloadState: %v", err)
	}
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:      "ml-spot/job-ts",
		Namespace:       "ml-spot",
		LastSnapshotID:  "snap-b",
		Phase:           "Resumed",
		PreemptionCount: 1,
		UpdatedAt:       newer,
	}); err != nil {
		t.Fatalf("save Resumed WorkloadState: %v", err)
	}
	got, err := c.LoadWorkloadState(ctx, "ml-spot/job-ts")
	if err != nil || got == nil {
		t.Fatalf("LoadWorkloadState: ws=%+v err=%v", got, err)
	}
	if got.Phase != "Resumed" || got.LastSnapshotCreatedAt != tB {
		t.Fatalf("state.json after timestamp-less save = (phase %q, lastSnapshotCreatedAt %q), want (Resumed, %q)",
			got.Phase, got.LastSnapshotCreatedAt, tB)
	}
}

func TestV012Round12OperationAborted409RetryAndEndpointQueryFragmentReject(t *testing.T) {
	ctx := context.Background()

	// 1. S3 HTTP 409 <Code>OperationAborted</Code> MUST be classified as retryable alongside
	// ConditionalRequestConflict, and an upload encountering transient 409 OperationAborted must succeed on retry.
	opAbortedErr := &gcsHTTPStatusError{
		StatusCode: http.StatusConflict,
		Body:       `<?xml version="1.0" encoding="UTF-8"?><Error><Code>OperationAborted</Code><Message>A conflicting conditional operation is currently in progress against this resource.</Message></Error>`,
	}
	retry, reason, _ := classifyGCSRetry(ctx, opAbortedErr, 10*time.Millisecond)
	if !retry || reason != "s3_conditional_conflict" {
		t.Fatalf("classifyGCSRetry(409 OperationAborted) = (retry=%v, reason=%q), want (true, s3_conditional_conflict)", retry, reason)
	}

	var attempts atomic.Int32
	fakeS3 := newFakeS3Server("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	baseHandler := fakeS3.handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && attempts.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`<Error><Code>OperationAborted</Code><Message>Try again</Message></Error>`))
			return
		}
		baseHandler.ServeHTTP(w, r)
	}))
	defer srv.Close()

	c := newTestS3Client(t, srv.URL, "op-aborted-bkt")
	c.ManifestHMACKey = []byte("test-hmac-key-round12-op-aborted")
	if err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey: "ml/op-aborted-job",
		Namespace:  "ml",
		Phase:      "Migrating",
		UpdatedAt:  time.Date(2026, 11, 27, 7, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("SaveWorkloadState failed on transient 409 OperationAborted: %v", err)
	}
	if got := attempts.Load(); got < 2 {
		t.Fatalf("expected PUT retry after 409 OperationAborted, got %d attempts", got)
	}

	// 2. ValidateStorageEndpointURL MUST reject endpoint URLs carrying query parameters or fragments.
	for _, badURL := range []string{
		"https://s3.us-east-1.amazonaws.com?foo=bar",
		"https://s3.us-east-1.amazonaws.com?",
		"https://s3.us-east-1.amazonaws.com#frag",
		"http://minio.minio.svc:9000/path?x=1",
		"http://minio.minio.svc:9000/path#",
	} {
		err := ValidateStorageEndpointURL(badURL, true, false)
		if err == nil || !strings.Contains(err.Error(), "query parameters or fragments") {
			t.Fatalf("ValidateStorageEndpointURL(%q) = %v, want permanent query/fragment error", badURL, err)
		}
		if r, _, _ := classifyGCSRetry(ctx, err, 10*time.Millisecond); r {
			t.Fatalf("ValidateStorageEndpointURL(%q) error must be permanent (non-retryable): %v", badURL, err)
		}
	}
}
