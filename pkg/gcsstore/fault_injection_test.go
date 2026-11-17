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
	"golang.org/x/sys/unix"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

type faultKind string

const (
	faultHTTPStatus         faultKind = "http_status"
	faultTruncateBody       faultKind = "truncate_body"
	faultStallBody          faultKind = "stall_body"
	faultMidStreamStall     faultKind = "mid_stream_stall"
	faultSlowReadUpload     faultKind = "slow_read_upload"
	faultCorruptDownloadCRC faultKind = "corrupt_download_crc"
	faultBadUploadMetaCRC   faultKind = "bad_upload_meta_crc"
	faultRawUploadRespBody  faultKind = "raw_upload_resp_body"
)

type gcsFaultRule struct {
	Op             string // "upload", "download", "metadata", "list", "delete", or "" for any
	PathContains   string
	Kind           faultKind
	StatusCode     int
	RetryAfter     string
	RawBody        string
	StallDuration  time.Duration
	RemainingCount int
}

type listQueryRecord struct {
	Bucket    string
	Prefix    string
	Delimiter string
}

type faultStoredObject struct {
	data       []byte
	crc32c     string
	generation int64
	created    time.Time
}

type uploadQueryRecord struct {
	Name              string
	Fields            string
	IfGenerationMatch string
}

type faultGCSServer struct {
	srv *httptest.Server

	mu                  sync.Mutex
	buckets             map[string]map[string]faultStoredObject
	nextGeneration      int64
	padMetadataBytes    int
	maxListPageItems    int
	requiredBearerToken string
	downloadChunkDelay  time.Duration
	activeDownloads     int
	peakActiveDownloads int
	rules               []*gcsFaultRule
	listQueries         []listQueryRecord
	uploadQueries       []uploadQueryRecord
	deleteGenMatches    []string
	requestCounts       map[string]int
}

func newFaultInjectingGCSServer(t *testing.T) *faultGCSServer {
	t.Helper()
	f := &faultGCSServer{
		buckets:       make(map[string]map[string]faultStoredObject),
		requestCounts: make(map[string]int),
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serveHTTP))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *faultGCSServer) setRequiredBearerToken(tok string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requiredBearerToken = tok
}

func (f *faultGCSServer) setDownloadChunkDelay(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.downloadChunkDelay = d
}

func (f *faultGCSServer) resetPeakActiveDownloads() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.peakActiveDownloads = f.activeDownloads
}

func (f *faultGCSServer) getPeakActiveDownloads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.peakActiveDownloads
}

func (f *faultGCSServer) snapshotUploadQueries() []uploadQueryRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]uploadQueryRecord, len(f.uploadQueries))
	copy(out, f.uploadQueries)
	return out
}

func (f *faultGCSServer) seedObject(bucket, name string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.buckets[bucket] == nil {
		f.buckets[bucket] = make(map[string]faultStoredObject)
	}
	f.nextGeneration++
	cp := append([]byte(nil), data...)
	f.buckets[bucket][name] = faultStoredObject{
		data:       cp,
		crc32c:     encodeCRC32CBase64(crc32.Checksum(cp, castagnoliTable)),
		generation: f.nextGeneration,
		created:    time.Now().UTC(),
	}
}

func (f *faultGCSServer) hasObject(bucket, name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.buckets[bucket][name]
	return ok
}

func (f *faultGCSServer) countPrefixObjects(bucket, prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k := range f.buckets[bucket] {
		if strings.HasPrefix(k, prefix) {
			n++
		}
	}
	return n
}

func (f *faultGCSServer) addRule(r gcsFaultRule) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := r
	f.rules = append(f.rules, &cp)
}

func (f *faultGCSServer) setPadMetadataBytes(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.padMetadataBytes = n
}

func (f *faultGCSServer) setMaxListPageItems(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.maxListPageItems = n
}

func (f *faultGCSServer) snapshotListQueries() []listQueryRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]listQueryRecord, len(f.listQueries))
	copy(out, f.listQueries)
	return out
}

func (f *faultGCSServer) clearListQueries() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listQueries = nil
}

func (f *faultGCSServer) opCount(op string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requestCounts[op]
}

func (f *faultGCSServer) matchRuleLocked(op, target string) *gcsFaultRule {
	for _, r := range f.rules {
		if r.RemainingCount <= 0 {
			continue
		}
		if r.Op != "" && r.Op != op {
			continue
		}
		if r.PathContains != "" && !strings.Contains(target, r.PathContains) {
			continue
		}
		r.RemainingCount--
		return r
	}
	return nil
}

func (f *faultGCSServer) buildMetadataJSONLocked(bucket, name string, obj faultStoredObject, overrideCRC string) []byte {
	crcVal := obj.crc32c
	if overrideCRC != "" {
		crcVal = overrideCRC
	}
	payload := map[string]any{
		"kind":        "storage#object",
		"name":        name,
		"bucket":      bucket,
		"size":        strconv.Itoa(len(obj.data)),
		"crc32c":      crcVal,
		"generation":  strconv.FormatInt(obj.generation, 10),
		"timeCreated": obj.created.Format(time.RFC3339Nano),
	}
	if f.padMetadataBytes > 0 {
		payload["metadata"] = map[string]string{
			"padding": strings.Repeat("x", f.padMetadataBytes),
		}
	}
	raw, _ := json.Marshal(payload)
	return raw
}

func (f *faultGCSServer) applyCommonFault(w http.ResponseWriter, r *http.Request, rule *gcsFaultRule) bool {
	if rule == nil {
		return false
	}
	switch rule.Kind {
	case faultHTTPStatus:
		if rule.RetryAfter != "" {
			w.Header().Set("Retry-After", rule.RetryAfter)
		}
		http.Error(w, fmt.Sprintf("injected HTTP %d", rule.StatusCode), rule.StatusCode)
		return true
	case faultStallBody:
		select {
		case <-time.After(rule.StallDuration):
		case <-r.Context().Done():
		}
		http.Error(w, "stalled request finished", http.StatusGatewayTimeout)
		return true
	default:
		return false
	}
}

func (f *faultGCSServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	if path == "" {
		path = r.URL.Path
	}

	// Media upload: POST /upload/storage/v1/b/{bucket}/o?uploadType=media&name={name}
	if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
		rest := strings.TrimPrefix(path, "/upload/storage/v1/b/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 || parts[1] != "o" || r.URL.Query().Get("uploadType") != "media" {
			http.Error(w, "bad upload request", http.StatusBadRequest)
			return
		}
		bucket, _ := url.PathUnescape(parts[0])
		name := r.URL.Query().Get("name")

		f.mu.Lock()
		f.requestCounts["upload"]++
		f.uploadQueries = append(f.uploadQueries, uploadQueryRecord{
			Name:              name,
			Fields:            r.URL.Query().Get("fields"),
			IfGenerationMatch: r.URL.Query().Get("ifGenerationMatch"),
		})
		reqTok := f.requiredBearerToken
		if reqTok != "" && r.Header.Get("Authorization") != "Bearer "+reqTok {
			f.mu.Unlock()
			http.Error(w, "unauthorized bearer token", http.StatusUnauthorized)
			return
		}
		rule := f.matchRuleLocked("upload", name)
		f.mu.Unlock()

		if f.applyCommonFault(w, r, rule) {
			return
		}
		if rule != nil && rule.Kind == faultTruncateBody {
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, hErr := hj.Hijack(); hErr == nil {
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "connection reset", http.StatusBadGateway)
			return
		}
		if rule != nil && rule.Kind == faultMidStreamStall {
			var scratch [4096]byte
			_, _ = r.Body.Read(scratch[:])
			select {
			case <-time.After(rule.StallDuration):
			case <-r.Context().Done():
			}
			return
		}
		if rule != nil && rule.Kind == faultSlowReadUpload {
			var scratch [4096]byte
			deadline := time.Now().Add(rule.StallDuration)
			for time.Now().Before(deadline) {
				_, rErr := r.Body.Read(scratch[:])
				if rErr != nil {
					return
				}
				select {
				case <-time.After(25 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
			return
		}
		if rule != nil && rule.Kind == faultRawUploadRespBody {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			code := rule.StatusCode
			if code == 0 {
				code = http.StatusOK
			}
			w.WriteHeader(code)
			_, _ = w.Write([]byte(rule.RawBody))
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		actualCRC := crc32.Checksum(body, castagnoliTable)
		crcB64 := encodeCRC32CBase64(actualCRC)

		f.mu.Lock()
		if f.buckets[bucket] == nil {
			f.buckets[bucket] = make(map[string]faultStoredObject)
		}
		if wantGen := r.URL.Query().Get("ifGenerationMatch"); wantGen != "" {
			curObj, exists := f.buckets[bucket][name]
			if wantGen == "0" {
				if exists {
					f.mu.Unlock()
					http.Error(w, "Precondition Failed: object already exists", http.StatusPreconditionFailed)
					return
				}
			} else if !exists || strconv.FormatInt(curObj.generation, 10) != wantGen {
				f.mu.Unlock()
				http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
				return
			}
		}
		f.nextGeneration++
		stored := faultStoredObject{
			data:       body,
			crc32c:     crcB64,
			generation: f.nextGeneration,
			created:    time.Now().UTC(),
		}
		f.buckets[bucket][name] = stored
		overrideCRC := ""
		if rule != nil && rule.Kind == faultBadUploadMetaCRC {
			overrideCRC = encodeCRC32CBase64(actualCRC ^ 0xFFFFFFFF)
		}
		respJSON := f.buildMetadataJSONLocked(bucket, name, stored, overrideCRC)
		f.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(respJSON)
		return
	}

	// JSON Storage API: /storage/v1/b/{bucket}/o or /storage/v1/b/{bucket}/o/{object}
	if strings.HasPrefix(path, "/storage/v1/b/") {
		rest := strings.TrimPrefix(path, "/storage/v1/b/")
		parts := strings.SplitN(rest, "/o", 2)
		if len(parts) != 2 {
			http.Error(w, "bad storage path", http.StatusBadRequest)
			return
		}
		bucket, _ := url.PathUnescape(parts[0])
		suffix := parts[1]

		// Object LIST: GET /storage/v1/b/{bucket}/o
		if r.Method == http.MethodGet && (suffix == "" || suffix == "/") {
			prefix := r.URL.Query().Get("prefix")
			delimiter := r.URL.Query().Get("delimiter")
			pageToken := r.URL.Query().Get("pageToken")
			maxResults := 1000
			if mr := r.URL.Query().Get("maxResults"); mr != "" {
				if parsed, pErr := strconv.Atoi(mr); pErr == nil && parsed > 0 {
					maxResults = parsed
				}
			}

			f.mu.Lock()
			f.requestCounts["list"]++
			f.listQueries = append(f.listQueries, listQueryRecord{
				Bucket:    bucket,
				Prefix:    prefix,
				Delimiter: delimiter,
			})
			if f.requiredBearerToken != "" && r.Header.Get("Authorization") != "Bearer "+f.requiredBearerToken {
				f.mu.Unlock()
				http.Error(w, "unauthorized bearer token", http.StatusUnauthorized)
				return
			}
			if f.maxListPageItems > 0 && f.maxListPageItems < maxResults {
				maxResults = f.maxListPageItems
			}
			rule := f.matchRuleLocked("list", prefix)
			objs := f.buckets[bucket]
			var keys []string
			for k := range objs {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)

			var allItems []gcsListItem
			prefixSet := make(map[string]bool)
			for _, k := range keys {
				obj := objs[k]
				if delimiter != "" {
					rel := strings.TrimPrefix(k, prefix)
					if idx := strings.Index(rel, delimiter); idx >= 0 {
						prefixSet[prefix+rel[:idx+len(delimiter)]] = true
						continue
					}
				}
				allItems = append(allItems, gcsListItem{
					Name:        k,
					Size:        strconv.Itoa(len(obj.data)),
					CRC32C:      obj.crc32c,
					TimeCreated: obj.created.Format(time.RFC3339Nano),
				})
			}
			f.mu.Unlock()

			if f.applyCommonFault(w, r, rule) {
				return
			}

			var allPrefixes []string
			for p := range prefixSet {
				allPrefixes = append(allPrefixes, p)
			}
			sort.Strings(allPrefixes)

			startIdx := 0
			if pageToken != "" {
				if idx, pErr := strconv.Atoi(pageToken); pErr == nil && idx >= 0 {
					startIdx = idx
				}
			}
			var resp gcsListResponse
			if delimiter != "" && len(allItems) == 0 {
				if startIdx < len(allPrefixes) {
					end := min(len(allPrefixes), startIdx+maxResults)
					resp.Prefixes = allPrefixes[startIdx:end]
					if end < len(allPrefixes) {
						resp.NextPageToken = strconv.Itoa(end)
					}
				}
			} else {
				if startIdx == 0 {
					resp.Prefixes = allPrefixes
				}
				if startIdx < len(allItems) {
					end := min(len(allItems), startIdx+maxResults)
					resp.Items = allItems[startIdx:end]
					if end < len(allItems) {
						resp.NextPageToken = strconv.Itoa(end)
					}
				}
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
				isMedia := r.URL.Query().Get("alt") == "media"
				op := "metadata"
				if isMedia {
					op = "download"
				}
				f.mu.Lock()
				f.requestCounts[op]++
				if f.requiredBearerToken != "" && r.Header.Get("Authorization") != "Bearer "+f.requiredBearerToken {
					f.mu.Unlock()
					http.Error(w, "unauthorized bearer token", http.StatusUnauthorized)
					return
				}
				var dlDelay time.Duration
				if isMedia {
					f.activeDownloads++
					if f.activeDownloads > f.peakActiveDownloads {
						f.peakActiveDownloads = f.activeDownloads
					}
					dlDelay = f.downloadChunkDelay
				}
				rule := f.matchRuleLocked(op, objName)
				obj, ok := f.buckets[bucket][objName]
				var metaJSON []byte
				if ok && !isMedia {
					metaJSON = f.buildMetadataJSONLocked(bucket, objName, obj, "")
				}
				f.mu.Unlock()
				if isMedia {
					defer func() {
						f.mu.Lock()
						f.activeDownloads--
						f.mu.Unlock()
					}()
				}

				if f.applyCommonFault(w, r, rule) {
					return
				}
				if !ok {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				if !isMedia {
					if rule != nil && rule.Kind == faultTruncateBody {
						if hj, hjOK := w.(http.Hijacker); hjOK {
							if conn, bufrw, hErr := hj.Hijack(); hErr == nil {
								half := max(1, len(metaJSON)/2)
								_, _ = fmt.Fprintf(bufrw, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n", len(metaJSON))
								_, _ = bufrw.Write(metaJSON[:half])
								_ = bufrw.Flush()
								_ = conn.Close()
								return
							}
						}
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(metaJSON)
					return
				}

				if dlDelay > 0 {
					select {
					case <-time.After(dlDelay):
					case <-r.Context().Done():
						return
					}
				}

				payload := obj.data
				crcHeader := obj.crc32c
				if rule != nil {
					switch rule.Kind {
					case faultCorruptDownloadCRC:
						corrupted := append([]byte(nil), payload...)
						if len(corrupted) > 0 {
							corrupted[len(corrupted)/2] ^= 0xFF
						} else {
							crcHeader = encodeCRC32CBase64(0xDEADBEEF)
						}
						payload = corrupted
					case faultMidStreamStall:
						half := max(1, len(payload)/2)
						w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
						w.Header().Set("X-Goog-Hash", "crc32c="+crcHeader)
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write(payload[:half])
						if flusher, fOK := w.(http.Flusher); fOK {
							flusher.Flush()
						}
						select {
						case <-time.After(rule.StallDuration):
						case <-r.Context().Done():
						}
						return
					case faultTruncateBody:
						if hj, hjOK := w.(http.Hijacker); hjOK {
							if conn, bufrw, hErr := hj.Hijack(); hErr == nil {
								half := len(payload) / 2
								_, _ = fmt.Fprintf(bufrw, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\nX-Goog-Hash: crc32c=%s\r\n\r\n", len(payload), crcHeader)
								if half > 0 {
									_, _ = bufrw.Write(payload[:half])
								}
								_ = bufrw.Flush()
								_ = conn.Close()
								return
							}
						}
					}
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				w.Header().Set("X-Goog-Hash", "crc32c="+crcHeader)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return

			case http.MethodDelete:
				f.mu.Lock()
				f.requestCounts["delete"]++
				rule := f.matchRuleLocked("delete", objName)
				f.mu.Unlock()

				if f.applyCommonFault(w, r, rule) {
					return
				}

				f.mu.Lock()
				wantGen := r.URL.Query().Get("ifGenerationMatch")
				f.deleteGenMatches = append(f.deleteGenMatches, wantGen)
				existed := false
				if f.buckets[bucket] != nil {
					var cur faultStoredObject
					cur, existed = f.buckets[bucket][objName]
					if existed && wantGen != "" && strconv.FormatInt(cur.generation, 10) != wantGen {
						f.mu.Unlock()
						http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
						return
					}
					delete(f.buckets[bucket], objName)
				}
				f.mu.Unlock()
				if !existed {
					http.Error(w, "not found", http.StatusNotFound)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
	}

	http.Error(w, "unhandled route: "+r.Method+" "+path, http.StatusNotFound)
}

func seedTestSnapshotDir(t *testing.T, baseDir, uid, containerName string, payloadSize int) []byte {
	t.Helper()
	dir, err := nsmount.ResolveArtifactPath(baseDir, uid, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	pages := make([]byte, payloadSize)
	for i := range pages {
		pages[i] = byte((i*37 + 11) & 0xFF)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), pages, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree-fault-test"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return pages
}

func TestFaultInjectionTransient429And5xxRecoveryAndMetrics(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false

	// Inject transient 429 (with Retry-After) and 500/503 across every GCS operation class.
	fake.addRule(gcsFaultRule{Op: "upload", PathContains: "part.0000", Kind: faultHTTPStatus, StatusCode: http.StatusTooManyRequests, RetryAfter: "0.02", RemainingCount: 2})
	fake.addRule(gcsFaultRule{Op: "upload", PathContains: "pstree.img", Kind: faultHTTPStatus, StatusCode: http.StatusServiceUnavailable, RemainingCount: 1})
	fake.addRule(gcsFaultRule{Op: "download", PathContains: "part.0000", Kind: faultHTTPStatus, StatusCode: http.StatusTooManyRequests, RetryAfter: "0.02", RemainingCount: 1})
	fake.addRule(gcsFaultRule{Op: "download", PathContains: "pstree.img", Kind: faultHTTPStatus, StatusCode: http.StatusInternalServerError, RemainingCount: 1})
	fake.addRule(gcsFaultRule{Op: "metadata", Kind: faultHTTPStatus, StatusCode: http.StatusServiceUnavailable, RemainingCount: 1})
	fake.addRule(gcsFaultRule{Op: "list", Kind: faultHTTPStatus, StatusCode: http.StatusTooManyRequests, RetryAfter: "0.01", RemainingCount: 1})
	fake.addRule(gcsFaultRule{Op: "delete", Kind: faultHTTPStatus, StatusCode: http.StatusServiceUnavailable, RemainingCount: 1})

	srcBase := t.TempDir()
	uid := "snap-fault-transient-1000"
	wantPages := seedTestSnapshotDir(t, srcBase, uid, "trainer", 3*int(chunkSize)+4096)

	if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
		t.Fatalf("expected upload to recover from transient 429/503 faults, got %v", err)
	}

	idxObj := "hibernaut/" + uid + "/trainer/" + indexFileName
	meta, err := client.GetObjectMetadata(ctx, idxObj)
	if err != nil {
		t.Fatalf("expected GetObjectMetadata to recover from transient 503, got %v", err)
	}
	if meta.Size <= 0 || !meta.HasCRC32C {
		t.Fatalf("unexpected ObjectMetadata: %+v", meta)
	}

	dstBase := t.TempDir()
	dlStats, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("expected DownloadSnapshot to recover from transient 429/500, got %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, wantPages) {
		t.Fatalf("downloaded pages mismatch after transient fault recovery (err=%v)", err)
	}
	if dlStats.ThroughputMBps <= 0 {
		t.Fatalf("expected positive download throughput, got %+v", dlStats)
	}

	delStats, err := client.DeleteSnapshot(ctx, uid, logr.Discard())
	if err != nil || delStats.DeletedObjects == 0 {
		t.Fatalf("expected DeleteSnapshot to recover from transient 429/503, got stats=%+v err=%v", delStats, err)
	}

	rendered := metrics.Default().RenderText()
	for _, wantMetric := range []string{
		`hibernaut_gcs_requests_total{op="upload",status_class="429"}`,
		`hibernaut_gcs_requests_total{op="upload",status_class="5xx"}`,
		`hibernaut_gcs_requests_total{op="upload",status_class="2xx"}`,
		`hibernaut_gcs_requests_total{op="download",status_class="429"}`,
		`hibernaut_gcs_requests_total{op="download",status_class="5xx"}`,
		`hibernaut_gcs_requests_total{op="metadata",status_class="5xx"}`,
		`hibernaut_gcs_requests_total{op="list",status_class="429"}`,
		`hibernaut_gcs_requests_total{op="delete",status_class="5xx"}`,
		`hibernaut_gcs_retries_total{op="upload",reason="rate_limited"}`,
		`hibernaut_gcs_retries_total{op="upload",reason="http_5xx"}`,
		`hibernaut_gcs_retries_total{op="download",reason="rate_limited"}`,
		`hibernaut_gcs_retries_total{op="download",reason="http_5xx"}`,
		`hibernaut_restore_bytes_count`,
		`hibernaut_restore_throughput_mbps_count`,
	} {
		if !strings.Contains(rendered, wantMetric) {
			t.Fatalf("expected rendered Prometheus metrics to contain %s\nfull output:\n%s", wantMetric, rendered)
		}
	}
}

func TestFaultInjectionAuth401RefreshAndIfGenerationMatch412(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", 128*1024)

	// 1. UploadBytesIfNotExists (exclusive lock mode) succeeds on first write and fails fast with 412 (1 request, 0 retries) on second write.
	payload := []byte(`{"lock":"owner-1"}`)
	if _, err := client.UploadBytesIfNotExists(ctx, "hibernaut/locks/leader.json", payload, "application/json"); err != nil {
		t.Fatalf("first UploadBytesIfNotExists failed: %v", err)
	}
	beforeCount := fake.opCount("upload")
	_, dupErr := client.UploadBytesIfNotExists(ctx, "hibernaut/locks/leader.json", payload, "application/json")
	if !errors.Is(dupErr, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed (412) on duplicate UploadBytesIfNotExists, got %v", dupErr)
	}
	if delta := fake.opCount("upload") - beforeCount; delta != 1 {
		t.Fatalf("expected UploadBytesIfNotExists 412 not to retry (1 upload request), got %d requests", delta)
	}

	// 2. Permanent 403 Forbidden fails fast on first attempt without retrying.
	fake.addRule(gcsFaultRule{
		Op:             "metadata",
		PathContains:   "leader.json",
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusForbidden,
		RemainingCount: 1,
	})
	beforeForbidden := fake.opCount("metadata")
	if _, err := client.GetObjectMetadata(ctx, "hibernaut/locks/leader.json"); err == nil {
		t.Fatalf("expected 403 Forbidden GetObjectMetadata to fail")
	}
	if delta := fake.opCount("metadata") - beforeForbidden; delta != 1 {
		t.Fatalf("expected 403 Forbidden not to retry (1 metadata request), got %d requests", delta)
	}

	// 3. 401 Unauthorized invalidates cached token, mints fresh token from metadata server, and succeeds on retry!
	var tokenMints atomic.Int32
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := tokenMints.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"fresh-token-%d","expires_in":3600}`, n)
	}))
	t.Cleanup(metaSrv.Close)

	client.SetWorkloadIdentityConfigForTest(&WorkloadIdentityConfig{
		MetadataBaseURL: metaSrv.URL,
	})
	// Prime cache with fresh-token-1, then rotate server requirement to fresh-token-2 so first call gets 401.
	tok1, err := client.GetAccessToken(ctx)
	if err != nil || tok1 != "fresh-token-1" {
		t.Fatalf("expected initial token fresh-token-1, got %q err=%v", tok1, err)
	}
	fake.setRequiredBearerToken("fresh-token-2")

	beforeAuthRefresh := fake.opCount("metadata")
	meta, err := client.GetObjectMetadata(ctx, "hibernaut/locks/leader.json")
	if err != nil {
		t.Fatalf("expected 401 to invalidate cached token and succeed with refreshed token, got %v", err)
	}
	if meta.Size != int64(len(payload)) {
		t.Fatalf("unexpected metadata size after 401 refresh: %+v", meta)
	}
	if delta := fake.opCount("metadata") - beforeAuthRefresh; delta != 2 {
		t.Fatalf("expected 2 metadata requests (1x 401 + 1x refreshed 200), got %d", delta)
	}

	// 4. Permanently rejected credentials fail cleanly after bounded DefaultMaxAuthRefreshRetries (1 + 2 = 3 requests).
	fake.setRequiredBearerToken("never-issued-token")
	beforeBrokenAuth := fake.opCount("metadata")
	if _, err := client.GetObjectMetadata(ctx, "hibernaut/locks/leader.json"); err == nil {
		t.Fatalf("expected permanently broken 401 credentials to fail")
	}
	if delta := fake.opCount("metadata") - beforeBrokenAuth; delta != 1+DefaultMaxAuthRefreshRetries {
		t.Fatalf("expected %d bounded metadata requests on permanent 401, got %d", 1+DefaultMaxAuthRefreshRetries, delta)
	}
	fake.setRequiredBearerToken("")
}

func TestFaultInjectionTruncatedStalledCorruptCRCAndPaddedMetadataJSON(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	// Pad all GCS metadata JSON responses by >8 KiB (>4 KiB historical LimitReader threshold).
	fake.setPadMetadataBytes(8192)

	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false

	srcBase := t.TempDir()
	uid := "snap-fault-integrity-1001"
	wantPages := seedTestSnapshotDir(t, srcBase, uid, "trainer", 2*int(chunkSize)+2048)

	// Inject 1 bad upload metadata CRC inside an >8 KiB JSON response: client must parse the >8 KiB JSON,
	// detect the CRC32C mismatch, retry, and succeed!
	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   "pages-1.img.part.0000",
		Kind:           faultBadUploadMetaCRC,
		RemainingCount: 1,
	})
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
		t.Fatalf("upload with >8 KiB padded metadata JSON and 1 transient bad upload CRC failed: %v", err)
	}

	// Verify GetObjectMetadata parses >8 KiB padded JSON cleanly.
	meta, err := client.GetObjectMetadata(ctx, "hibernaut/"+uid+"/trainer/chunks/checkpoint/pages-1.img.part.0000")
	if err != nil || meta.Size != chunkSize || !meta.HasCRC32C {
		t.Fatalf("expected GetObjectMetadata to parse >8 KiB metadata JSON, got meta=%+v err=%v", meta, err)
	}

	// Inject 1 truncated body + 1 corrupted download CRC -> retry recovers and verifies exact bytes!
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "pages-1.img.part.0000",
		Kind:           faultTruncateBody,
		RemainingCount: 1,
	})
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "pages-1.img.part.0001",
		Kind:           faultCorruptDownloadCRC,
		RemainingCount: 1,
	})
	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
		t.Fatalf("expected DownloadSnapshot to recover from single truncated + corrupted chunk, got %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, wantPages) {
		t.Fatalf("restored bytes mismatch after truncated/corrupt retry recovery")
	}

	// Persistent corrupted download CRC (all attempts) must fail closed!
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "pages-1.img.part.0000",
		Kind:           faultCorruptDownloadCRC,
		RemainingCount: 20,
	})
	if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, "trainer", logr.Discard()); err == nil || !strings.Contains(err.Error(), "CRC32C mismatch") {
		t.Fatalf("expected persistent download CRC corruption to fail closed, got %v", err)
	}

	// Persistent truncated download body (all attempts) must fail closed!
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "pages-1.img.part.0001",
		Kind:           faultTruncateBody,
		RemainingCount: 20,
	})
	if _, err := client.DownloadSnapshot(ctx, t.TempDir(), uid, "trainer", logr.Discard()); err == nil {
		t.Fatalf("expected persistent truncated download body to fail closed")
	}

	// Stalled response body exceeding context deadline must abort promptly without hanging!
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   indexFileName,
		Kind:           faultStallBody,
		StallDuration:  2 * time.Second,
		RemainingCount: 1,
	})
	shortCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	if _, err := client.DownloadSnapshot(shortCtx, t.TempDir(), uid, "trainer", logr.Discard()); err == nil {
		t.Fatalf("expected stalled download body to fail on context timeout")
	}
}

func TestNamespaceScopedListSnapshotRefsAndOrphanDeleteNoFullBucketScan(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	// Force small pagination (2 items/prefixes per page) to exercise multi-page delimited listing.
	fake.setMaxListPageItems(2)

	chunkSize := int64(64 * 1024)
	baseClient := newTestGCSClient(fake.srv, "iso-bkt", "hibernaut", chunkSize)
	baseClient.NamespaceIsolation = true
	baseClient.ChunkCompressionEnabled = false

	type seeded struct {
		ns  string
		uid string
	}
	seeds := []seeded{
		{ns: "team-a", uid: "snap-orphan-a-100"},
		{ns: "team-b", uid: "snap-active-b-200"},
		{ns: "team-c", uid: "snap-orphan-c-300"},
	}
	for _, s := range seeds {
		src := t.TempDir()
		seedTestSnapshotDir(t, src, s.uid, "trainer", 3*int(chunkSize))
		if _, err := uploadDirHelper(ctx, baseClient.WithNamespace(s.ns), src, s.uid, "trainer"); err != nil {
			t.Fatalf("seed upload %s/%s failed: %v", s.ns, s.uid, err)
		}
	}

	fake.clearListQueries()

	refs, err := baseClient.ListSnapshotRefs(ctx)
	if err != nil {
		t.Fatalf("ListSnapshotRefs failed: %v", err)
	}
	wantRefs := []SnapshotRef{
		{Namespace: "team-a", SnapshotID: "snap-orphan-a-100"},
		{Namespace: "team-b", SnapshotID: "snap-active-b-200"},
		{Namespace: "team-c", SnapshotID: "snap-orphan-c-300"},
	}
	if len(refs) != len(wantRefs) {
		t.Fatalf("unexpected ListSnapshotRefs count: got %+v, want %+v", refs, wantRefs)
	}
	for i := range wantRefs {
		if refs[i] != wantRefs[i] {
			t.Fatalf("ListSnapshotRefs[%d] = %+v, want %+v", i, refs[i], wantRefs[i])
		}
	}

	// Delete team-a orphan via controller's namespace-scoped path (WithNamespace(ref.Namespace))
	// AND delete team-c orphan via unscoped baseClient fallback; both must issue ZERO non-delimited ns/ scans!
	delA, err := baseClient.WithNamespace("team-a").DeleteSnapshot(ctx, "snap-orphan-a-100", logr.Discard())
	if err != nil || delA.DeletedObjects == 0 {
		t.Fatalf("namespace-scoped DeleteSnapshot failed: stats=%+v err=%v", delA, err)
	}
	delC, err := baseClient.DeleteSnapshot(ctx, "snap-orphan-c-300", logr.Discard())
	if err != nil || delC.DeletedObjects == 0 {
		t.Fatalf("unscoped fallback DeleteSnapshot failed: stats=%+v err=%v", delC, err)
	}

	for _, q := range fake.snapshotListQueries() {
		if q.Delimiter == "" && (q.Prefix == "hibernaut/ns/" || q.Prefix == "hibernaut/" || q.Prefix == "") {
			t.Fatalf("forbidden full-bucket or full-ns non-delimited scan detected: %+v", q)
		}
	}

	remaining, err := baseClient.ListSnapshotRefs(ctx)
	if err != nil {
		t.Fatalf("ListSnapshotRefs after GC failed: %v", err)
	}
	if len(remaining) != 1 || remaining[0] != (SnapshotRef{Namespace: "team-b", SnapshotID: "snap-active-b-200"}) {
		t.Fatalf("expected only team-b active snapshot to remain, got %+v", remaining)
	}
}

func TestCollectHostTransferTelemetryMeminfoParsing(t *testing.T) {
	memFile := filepath.Join(t.TempDir(), "meminfo")
	sample := strings.Join([]string{
		"MemTotal:       1056780288 kB",
		"MemAvailable:    812345600 kB",
		"Shmem:           134217728 kB",
		"ShmemHugePages:  104857600 kB",
		"ShmemPmdMapped:   98566144 kB",
		"",
	}, "\n")
	if err := os.WriteFile(memFile, []byte(sample), 0o644); err != nil {
		t.Fatal(err)
	}
	tel := collectHostTransferTelemetry(memFile)
	if !tel.HasMeminfoCounters ||
		tel.MemAvailableKiB != 812345600 ||
		tel.ShmemKiB != 134217728 ||
		tel.ShmemHugePagesKiB != 104857600 ||
		tel.ShmemPmdMappedKiB != 98566144 {
		t.Fatalf("unexpected parsed host transfer telemetry: %+v", tel)
	}
}

func TestMilestone2FailClosedUploadResponseAndQueryFlags(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	fake.setPadMetadataBytes(9000)

	chunkSize := int64(64 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.RetryMaxAttempts = 2

	payload := []byte("immutable-payload-for-fail-closed-verification")
	crcB64 := encodeCRC32CBase64(crc32.Checksum(payload, castagnoliTable))

	for _, tc := range []struct {
		name    string
		rawBody string
	}{
		{name: "empty_body", rawBody: ""},
		{name: "empty_json_object", rawBody: `{}`},
		{name: "malformed_json", rawBody: `{"size":"46","crc32c":`},
		{name: "missing_crc32c", rawBody: fmt.Sprintf(`{"size":"%d"}`, len(payload))},
		{name: "missing_size", rawBody: fmt.Sprintf(`{"crc32c":%q}`, crcB64)},
		{name: "wrong_size", rawBody: fmt.Sprintf(`{"size":"%d","crc32c":%q}`, len(payload)+1, crcB64)},
		{name: "wrong_crc32c", rawBody: fmt.Sprintf(`{"size":"%d","crc32c":%q}`, len(payload), encodeCRC32CBase64(0x12345678))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objName := "hibernaut/test-fail-closed/" + tc.name
			fake.addRule(gcsFaultRule{
				Op:             "upload",
				PathContains:   tc.name,
				Kind:           faultRawUploadRespBody,
				StatusCode:     http.StatusOK,
				RawBody:        tc.rawBody,
				RemainingCount: 5,
			})
			if err := client.uploadBytesWithRetry(ctx, objName, payload, "application/octet-stream"); err == nil {
				t.Fatalf("expected fail-closed uploadBytesWithRetry error for %s, got nil", tc.name)
			}
		})
	}

	// Verify upload query flags: immutable chunks/files carry fields=size,crc32c AND ifGenerationMatch=0,
	// whereas mutable state.json and gcs-index.json carry fields=size,crc32c WITHOUT ifGenerationMatch=0.
	client.RetryMaxAttempts = DefaultRetryMaxAttempts
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("query-flags-job", time.Now())
	seedTestSnapshotDir(t, srcBase, uid, "trainer", int(chunkSize)+1024)
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
		t.Fatalf("snapshot upload failed: %v", err)
	}
	if err := client.SaveWorkloadState(ctx, WorkloadState{LogicalKey: "ns/job-1", LastSnapshotID: uid}); err != nil {
		t.Fatalf("SaveWorkloadState failed: %v", err)
	}

	sawChunkIfGenZero := false
	sawFileIfGenZero := false
	sawMutableStateNoIfGen := false
	sawCommitIndexNoIfGen := false
	for _, uq := range fake.snapshotUploadQueries() {
		if strings.Contains(uq.Name, "test-fail-closed/") {
			continue
		}
		if uq.Fields != "size,crc32c" {
			t.Fatalf("expected upload query fields=size,crc32c on %s, got %q", uq.Name, uq.Fields)
		}
		switch {
		case strings.Contains(uq.Name, "/chunks/"):
			if uq.IfGenerationMatch != "0" {
				t.Fatalf("expected ifGenerationMatch=0 on chunk %s, got %q", uq.Name, uq.IfGenerationMatch)
			}
			sawChunkIfGenZero = true
		case strings.Contains(uq.Name, "/files/"):
			if uq.IfGenerationMatch != "0" {
				t.Fatalf("expected ifGenerationMatch=0 on immutable file %s, got %q", uq.Name, uq.IfGenerationMatch)
			}
			sawFileIfGenZero = true
		case strings.HasSuffix(uq.Name, "/state.json"):
			if uq.IfGenerationMatch == "" {
				t.Fatalf("CAS state.json must set ifGenerationMatch, got empty")
			}
			sawMutableStateNoIfGen = true
		case strings.HasSuffix(uq.Name, "/"+indexFileName):
			if uq.IfGenerationMatch != "" {
				t.Fatalf("commit marker gcs-index.json must NOT set ifGenerationMatch=0, got %q", uq.IfGenerationMatch)
			}
			sawCommitIndexNoIfGen = true
		}
	}
	if !sawChunkIfGenZero || !sawFileIfGenZero || !sawMutableStateNoIfGen || !sawCommitIndexNoIfGen {
		t.Fatalf("missing expected upload query classes: chunk=%v file=%v state=%v index=%v",
			sawChunkIfGenZero, sawFileIfGenZero, sawMutableStateNoIfGen, sawCommitIndexNoIfGen)
	}
}

func TestMilestone2RetryAfterHonoredAndResilientFinishCommit(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	chunkSize := int64(64 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)

	// 1. Verify Retry-After: 1 on HTTP 429 waits >= 900ms before retrying, and HTTP-date Retry-After parses cleanly.
	httpDate := time.Now().UTC().Add(2 * time.Second).Format(http.TimeFormat)
	if parsed, ok := parseRetryAfterHeader(httpDate); !ok || parsed <= 0 || parsed > 3*time.Second {
		t.Fatalf("expected HTTP-date Retry-After %q to parse cleanly, got ok=%v dur=%v", httpDate, ok, parsed)
	}

	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   "retry-after-probe",
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusTooManyRequests,
		RetryAfter:     "1",
		RemainingCount: 1,
	})
	t0 := time.Now()
	if err := client.uploadBytesWithRetry(ctx, "hibernaut/retry-after-probe.bin", []byte("ok"), "application/octet-stream"); err != nil {
		t.Fatalf("uploadBytesWithRetry with 429 Retry-After: 1 failed: %v", err)
	}
	if elapsed := time.Since(t0); elapsed < 900*time.Millisecond {
		t.Fatalf("expected Retry-After: 1 to wait >= 900ms, took %v", elapsed)
	}

	// 2. Verify >3 consecutive 503 errors on gcs-index.json commit and VerifySnapshotCommitted recover cleanly,
	// and in-progress.json is best-effort deleted after commit.
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("resilient-commit", time.Now())
	seedTestSnapshotDir(t, srcBase, uid, "trainer", 2*int(chunkSize)+512)

	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   uid + "/trainer/" + indexFileName,
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusServiceUnavailable,
		RemainingCount: 4, // Exceeds legacy 3-attempt cap!
	})
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   uid + "/trainer/" + indexFileName,
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusServiceUnavailable,
		RemainingCount: 4,
	})

	if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
		t.Fatalf("expected Finish commit to survive 4x 503 burst, got %v", err)
	}
	if fake.hasObject("fault-bkt", "hibernaut/"+uid+"/trainer/"+inProgressFileName) {
		t.Fatalf("expected Finish to delete %s after committing %s", inProgressFileName, indexFileName)
	}
	if _, err := client.VerifySnapshotCommitted(ctx, uid, "trainer"); err != nil {
		t.Fatalf("expected VerifySnapshotCommitted to survive 4x 503 burst, got %v", err)
	}

	// 3. (#642 Principle): If Finish fails to commit gcs-index.json (e.g., deadline exceeded),
	// already-uploaded chunk objects MUST NOT be deleted from GCS.
	srcBaseFail := t.TempDir()
	uidFail := newTestShardedSnapshotID("uncommitted-preserve", time.Now())
	seedTestSnapshotDir(t, srcBaseFail, uidFail, "trainer", 2*int(chunkSize)+512)

	sess, err := client.StartPipelinedUpload(ctx, srcBaseFail, uidFail, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}
	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   uidFail + "/trainer/" + indexFileName,
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusServiceUnavailable,
		RetryAfter:     "2",
		RemainingCount: 10,
	})
	commitCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	if _, err := sess.Finish(commitCtx); err == nil {
		t.Fatalf("expected Finish with expired commitCtx to fail when gcs-index.json stays 503")
	}
	chunkPrefix := "hibernaut/" + uidFail + "/trainer/chunks/"
	if gotChunks := fake.countPrefixObjects("fault-bkt", chunkPrefix); gotChunks < 3 {
		t.Fatalf("expected Finish failure to preserve all uploaded chunks under %s, found %d", chunkPrefix, gotChunks)
	}
	if fake.hasObject("fault-bkt", "hibernaut/"+uidFail+"/trainer/"+indexFileName) {
		t.Fatalf("expected failed Finish not to leave committed %s", indexFileName)
	}
}

func TestMilestone2Immutable412IdempotencyVerification(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", 64*1024)

	// 1. Pre-seed identical immutable chunk in GCS: upload with ifGenerationMatch=0 gets 412,
	// verifies matching size + CRC32C via GetObjectMetadata, and succeeds idempotently in 1 upload + 1 metadata GET!
	chunkData := bytes.Repeat([]byte("idempotent-chunk-bytes-"), 512)
	chunkObj := "hibernaut/snap-idem-1/trainer/chunks/pages-1.img.part.0000"
	fake.seedObject("fault-bkt", chunkObj, chunkData)

	beforeUp := fake.opCount("upload")
	beforeMeta := fake.opCount("metadata")
	if _, err := client.uploadBytesWithMode(ctx, nil, chunkObj, chunkData, "application/octet-stream", uploadModeImmutable, true); err != nil {
		t.Fatalf("expected immutable 412 with matching size+CRC32C to succeed idempotently, got %v", err)
	}
	if upDelta := fake.opCount("upload") - beforeUp; upDelta != 1 {
		t.Fatalf("expected 1 upload request on idempotent 412 match, got %d", upDelta)
	}
	if metaDelta := fake.opCount("metadata") - beforeMeta; metaDelta != 1 {
		t.Fatalf("expected 1 metadata verification GET on 412, got %d", metaDelta)
	}

	// 2. Pre-seed conflicting immutable chunk (different CRC32C, same length) -> MUST fail closed immediately without retry!
	conflictObj := "hibernaut/snap-idem-1/trainer/chunks/pages-1.img.part.0001"
	tampered := append([]byte(nil), chunkData...)
	tampered[0] ^= 0xFF
	fake.seedObject("fault-bkt", conflictObj, tampered)

	beforeConflictUp := fake.opCount("upload")
	_, conflictErr := client.uploadBytesWithMode(ctx, nil, conflictObj, chunkData, "application/octet-stream", uploadModeImmutable, true)
	if !errors.Is(conflictErr, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on 412 CRC32C mismatch, got %v", conflictErr)
	}
	if upDelta := fake.opCount("upload") - beforeConflictUp; upDelta != 1 {
		t.Fatalf("expected conflicting immutable 412 to fail closed without retry (1 upload), got %d", upDelta)
	}
}

func TestMilestone2ProgressStallWatchdogAbortsAndRetries(t *testing.T) {
	// Generous 10s caller context, 300ms progress stall watchdog vs 2.5s server stall
	// (avoids false timeouts on 4 MiB -race io.ReadAll under CPU contention while still aborting 8x faster than server stall).
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	fake := newFaultInjectingGCSServer(t)
	chunkSize := int64(256 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false
	client.UploadStallTimeout = 300 * time.Millisecond
	client.DownloadStallTimeout = 300 * time.Millisecond

	// Use a 4 MiB payload on upload so TCP loopback buffers block mid-stream when the server stalls reading.
	largePayload := bytes.Repeat([]byte("stall-watchdog-upload-test-block"), 128*1024) // 4 MiB
	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   "stall-upload-obj",
		Kind:           faultMidStreamStall,
		StallDuration:  2500 * time.Millisecond,
		RemainingCount: 1,
	})
	upStart := time.Now()
	if err := client.uploadBytesWithRetry(ctx, "hibernaut/stall-upload-obj.bin", largePayload, "application/octet-stream"); err != nil {
		t.Fatalf("expected upload stall watchdog to abort hung socket and succeed on retry, got %v", err)
	}
	if upDur := time.Since(upStart); upDur >= 2000*time.Millisecond {
		t.Fatalf("expected upload stall watchdog to abort well before 2.5s server stall, took %v", upDur)
	}

	// Snapshot download with mid-stream response body stall after half the chunk bytes arrive.
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("stall-dl", time.Now())
	wantPages := seedTestSnapshotDir(t, srcBase, uid, "trainer", 2*int(chunkSize)+4096)
	if _, err := uploadDirHelper(ctx, client, srcBase, uid, "trainer"); err != nil {
		t.Fatalf("seed upload failed: %v", err)
	}

	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   "pages-1.img.part.0000",
		Kind:           faultMidStreamStall,
		StallDuration:  2500 * time.Millisecond,
		RemainingCount: 1,
	})
	dlStart := time.Now()
	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
		t.Fatalf("expected download stall watchdog to abort mid-body stall and succeed on retry, got %v", err)
	}
	if dlDur := time.Since(dlStart); dlDur >= 2000*time.Millisecond {
		t.Fatalf("expected download stall watchdog to abort well before 2.5s server stall, took %v", dlDur)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	gotPages, err := os.ReadFile(filepath.Join(dstDir, "checkpoint", "pages-1.img"))
	if err != nil || !bytes.Equal(gotPages, wantPages) {
		t.Fatalf("restored bytes mismatch after download stall watchdog recovery")
	}

	rendered := metrics.Default().RenderText()
	if !strings.Contains(rendered, `hibernaut_gcs_retries_total{op="download",reason="stall_timeout"}`) {
		t.Fatalf("expected download stall_timeout retry metric in:\n%s", rendered)
	}
}

func TestMilestone2StragglerTailHedgingFenceRaceSafe(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)

	// Use 2 MiB chunks so slow server reads keep primary persistConn.writeLoop actively reading memBuf / sidecar file
	// when the hedge launches, wins, cancels primary, and fences CloseAndFence() + attemptWG.Wait().
	chunkSize := int64(2 * 1024 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false
	client.SidecarHolePunchEnabled = true
	client.TailHedgeDelay = 45 * time.Millisecond
	client.UploadStallTimeout = 2 * time.Second

	// Part A: Page-server in-memory bufPool chunks + sidecar carrier hole-punched chunks in the same session!
	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("tail-hedge-race", time.Now())
	sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}

	// Slow down primary upload on both rank-0 page-server chunk and sidecar carrier chunk so hedges win both!
	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   "pages-65537.img.part.0000",
		Kind:           faultSlowReadUpload,
		StallDuration:  450 * time.Millisecond,
		RemainingCount: 1,
	})
	fake.addRule(gcsFaultRule{
		Op:             "upload",
		PathContains:   "cuinterpose-carrier-901.bin.part.0000",
		Kind:           faultSlowReadUpload,
		StallDuration:  450 * time.Millisecond,
		RemainingCount: 1,
	})

	// Stream 1 full 2 MiB chunk + 1 tail chunk via CRIU page-server protocol (exercises bufPool recycle fence under -race).
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", sess.PageServerPort()))
	if err != nil {
		t.Fatalf("Dial page-server: %v", err)
	}
	dstID := (uint64(100) << 8) | psTypePID
	if err := writePSHeader(conn, psCmdOpen2, 0, 0, dstID); err != nil {
		t.Fatal(err)
	}
	var ack [1]byte
	if _, err := io.ReadFull(conn, ack[:]); err != nil {
		t.Fatal(err)
	}
	nrPages := uint64(chunkSize/criuPageSize) + 16
	psPayload := make([]byte, nrPages*criuPageSize)
	for i := range psPayload {
		psPayload[i] = byte((i*19 + 7) & 0xFF)
	}
	addCmd := uint32(psCmdAddF) | (uint32(pePresent) << 16)
	if err := writePSHeader(conn, addCmd, nrPages, 0x7f0000000000, dstID); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(psPayload); err != nil {
		t.Fatal(err)
	}
	if err := writePSHeader(conn, psCmdClose, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	var closeStatus [4]byte
	if _, err := io.ReadFull(conn, closeStatus[:]); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()

	// Write sidecar carrier + .wm under carriers/ + cuinterpose.state + manifest + pstree in finalDir.
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
		t.Fatal(err)
	}
	carrierPayload := make([]byte, chunkSize+8192)
	for i := range carrierPayload {
		carrierPayload[i] = byte((i*29 + 3) & 0xFF)
	}
	carrierPath := filepath.Join(finalDir, "carriers", "cuinterpose-carrier-901.bin")
	if err := os.WriteFile(carrierPath, carrierPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	var wmBuf [8]byte
	binary.LittleEndian.PutUint64(wmBuf[:], uint64(len(carrierPayload)))
	if err := os.WriteFile(carrierPath+".wm", wmBuf[:], 0o600); err != nil {
		t.Fatal(err)
	}
	sess.StartSidecarStreaming(finalDir)
	if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte("done\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-hedge\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	upStats, err := sess.Finish(ctx)
	if err != nil {
		t.Fatalf("Finish with straggler tail hedging failed: %v", err)
	}
	if upStats.TailHedgedChunks < 1 {
		t.Fatalf("expected TailHedgedChunks >= 1, got %d", upStats.TailHedgedChunks)
	}

	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot after hedged upload failed: %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	gotPS, err := os.ReadFile(filepath.Join(dstDir, "pages-65537.img"))
	if err != nil || !bytes.Equal(gotPS, psPayload) {
		t.Fatalf("restored page-server payload mismatch after tail hedge")
	}
	gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-901.bin"))
	if err != nil || !bytes.Equal(gotCarrier, carrierPayload) {
		t.Fatalf("restored sidecar carrier payload mismatch after tail hedge")
	}
}

func TestMilestone2SidecarWatermarkFileAuthoritativeOverTHPBlocks(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	chunkSize := int64(128 * 1024)
	client := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	client.ChunkCompressionEnabled = false

	srcBase := t.TempDir()
	uid := newTestShardedSnapshotID("wm-thp-gate", time.Now())
	finalDir, err := nsmount.ResolveArtifactPath(srcBase, uid, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(finalDir, "carriers"), 0o755); err != nil {
		t.Fatal(err)
	}

	carrierPath := filepath.Join(finalDir, "carriers", "cuinterpose-carrier-4242.bin")
	wmPath := carrierPath + ".wm"

	// Create .wm with committed offset 0 FIRST, and pre-fill carrier file with placeholder bytes across 2 full chunks
	// so BOTH st.Size AND st.Blocks*512 are >= 2*chunkSize (simulating TMPFS_HUGE_MODE=always 2 MiB THP over-accounting!).
	wmFile, err := os.OpenFile(wmPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer wmFile.Close()
	writeWM := func(val uint64) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], val)
		if _, wErr := unix.Pwrite(int(wmFile.Fd()), b[:], 0); wErr != nil {
			t.Fatalf("pwrite .wm: %v", wErr)
		}
	}
	writeWM(0)

	carrierFile, err := os.OpenFile(carrierPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer carrierFile.Close()

	part0 := make([]byte, chunkSize)
	stalePart1 := bytes.Repeat([]byte{0xAA}, int(chunkSize))
	for i := range part0 {
		part0[i] = byte((i*13 + 5) & 0xFF)
	}
	if _, err := carrierFile.WriteAt(part0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := carrierFile.WriteAt(stalePart1, chunkSize); err != nil {
		t.Fatal(err)
	}

	sess, err := client.StartPipelinedUpload(ctx, srcBase, uid, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload failed: %v", err)
	}
	sess.StartSidecarStreaming(finalDir)
	defer func() {
		if !fake.hasObject("fault-bkt", "hibernaut/"+uid+"/trainer/"+indexFileName) {
			sess.Abort()
		}
	}()

	part0Obj := "hibernaut/" + uid + "/trainer/chunks/carriers/cuinterpose-carrier-4242.bin.part.0000"
	part1Obj := "hibernaut/" + uid + "/trainer/chunks/carriers/cuinterpose-carrier-4242.bin.part.0001"

	// Wait >2 sidecar poll intervals with .wm == 0: ZERO chunks may be uploaded despite st.Blocks >= 2*chunkSize!
	time.Sleep(250 * time.Millisecond)
	if fake.hasObject("fault-bkt", part0Obj) || fake.hasObject("fault-bkt", part1Obj) {
		t.Fatalf("expected .wm=0 to block sidecar streaming despite allocated st.Blocks")
	}

	// Advance .wm to chunkSize: part.0000 must stream, while part.0001 MUST remain gated!
	writeWM(uint64(chunkSize))
	deadline := time.Now().Add(2 * time.Second)
	for !fake.hasObject("fault-bkt", part0Obj) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if !fake.hasObject("fault-bkt", part0Obj) {
		t.Fatalf("expected part.0000 to stream once .wm reached chunkSize")
	}
	time.Sleep(150 * time.Millisecond)
	if fake.hasObject("fault-bkt", part1Obj) {
		t.Fatalf("expected part.0001 to stay gated while .wm == chunkSize")
	}

	// Overwrite part.0001 with real final CUDA carrier bytes BEFORE advancing .wm to 2*chunkSize!
	finalPart1 := make([]byte, chunkSize)
	for i := range finalPart1 {
		finalPart1[i] = byte((i*41 + 9) & 0xFF)
	}
	if _, err := carrierFile.WriteAt(finalPart1, chunkSize); err != nil {
		t.Fatal(err)
	}
	writeWM(uint64(2 * chunkSize))

	deadline = time.Now().Add(2 * time.Second)
	for !fake.hasObject("fault-bkt", part1Obj) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if !fake.hasObject("fault-bkt", part1Obj) {
		t.Fatalf("expected part.0001 to stream once .wm reached 2*chunkSize")
	}

	// Write cuinterpose.state + manifest + pstree and Finish!
	if err := os.WriteFile(filepath.Join(finalDir, "cuinterpose.state"), []byte("carrier-complete\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "manifest.yaml"), []byte("version: v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "pstree.img"), []byte("pstree-wm\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}

	// Companion .wm file must NEVER be uploaded to GCS!
	if fake.countPrefixObjects("fault-bkt", "hibernaut/"+uid+"/trainer/files/carriers/cuinterpose-carrier-4242.bin.wm") != 0 ||
		fake.countPrefixObjects("fault-bkt", "hibernaut/"+uid+"/trainer/chunks/carriers/cuinterpose-carrier-4242.bin.wm") != 0 {
		t.Fatalf("companion .wm watermark file must never be uploaded to GCS")
	}

	dstBase := t.TempDir()
	if _, err := client.DownloadSnapshot(ctx, dstBase, uid, "trainer", logr.Discard()); err != nil {
		t.Fatalf("DownloadSnapshot failed: %v", err)
	}
	dstDir, _ := nsmount.ResolveArtifactPath(dstBase, uid, "trainer")
	if _, err := os.Stat(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-4242.bin.wm")); !os.IsNotExist(err) {
		t.Fatalf("expected .wm file not to exist in restored snapshot dir")
	}
	gotCarrier, err := os.ReadFile(filepath.Join(dstDir, "carriers", "cuinterpose-carrier-4242.bin"))
	if err != nil {
		t.Fatal(err)
	}
	wantCarrier := append(append([]byte(nil), part0...), finalPart1...)
	if !bytes.Equal(gotCarrier, wantCarrier) {
		t.Fatalf("restored carrier bytes did not match post-watermark finalPart1 (stale bytes leaked before .wm advanced!)")
	}
}

func TestMilestone2ShardedSnapshotIDsNamespaceIsolationAndLiveTailYield(t *testing.T) {
	ctx := context.Background()
	defer SetLiveTailYield(false)

	// 1. Validate newTestShardedSnapshotID shard distribution and IsValidSnapshotID acceptance/rejection.
	shards := make(map[string]bool)
	now := time.Unix(1760000000, 123456789)
	for i := 0; i < 128; i++ {
		id := newTestShardedSnapshotID("train-job/worker..0", now.Add(time.Duration(i)*time.Second))
		if !IsValidSnapshotID(id) {
			t.Fatalf("newTestShardedSnapshotID produced invalid ID %q", id)
		}
		shards[id[:4]] = true
	}
	if len(shards) < 32 {
		t.Fatalf("expected uniform 4-hex shard spread across 128 IDs, got only %d distinct prefixes", len(shards))
	}
	for _, valid := range []string{"snap-legacy-123", "00af-snap-worker-1", "ffff-snap-job-99"} {
		if !IsValidSnapshotID(valid) {
			t.Fatalf("expected IsValidSnapshotID(%q) == true", valid)
		}
	}
	for _, invalid := range []string{"", "snap-", "GGGG-snap-job", "a3f-snap-job", "../00af-snap-x", "00af-snap-a/b", "ns", "workloads", "locks"} {
		if IsValidSnapshotID(invalid) {
			t.Fatalf("expected IsValidSnapshotID(%q) == false", invalid)
		}
	}

	// 2. Verify sharded + legacy snapshot IDs across NamespaceIsolation in ListSnapshotRefs & DeleteSnapshot.
	fake := newFaultInjectingGCSServer(t)
	chunkSize := int64(64 * 1024)
	baseClient := newTestGCSClient(fake.srv, "fault-bkt", "hibernaut", chunkSize)
	baseClient.NamespaceIsolation = true
	baseClient.ChunkCompressionEnabled = false

	idA := newTestShardedSnapshotID("llama-rank0", now)
	idB := "snap-legacy-team-b-200"
	srcA := t.TempDir()
	seedTestSnapshotDir(t, srcA, idA, "trainer", 10*int(chunkSize)+2048)
	if _, err := uploadDirHelper(ctx, baseClient.WithNamespace("team-a"), srcA, idA, "trainer"); err != nil {
		t.Fatalf("upload sharded snapshot in team-a failed: %v", err)
	}
	srcB := t.TempDir()
	seedTestSnapshotDir(t, srcB, idB, "trainer", 2*int(chunkSize)+1024)
	if _, err := uploadDirHelper(ctx, baseClient.WithNamespace("team-b"), srcB, idB, "trainer"); err != nil {
		t.Fatalf("upload legacy snapshot in team-b failed: %v", err)
	}

	fake.clearListQueries()
	refs, err := baseClient.ListSnapshotRefs(ctx)
	if err != nil {
		t.Fatalf("ListSnapshotRefs failed: %v", err)
	}
	wantRefs := []SnapshotRef{
		{Namespace: "team-a", SnapshotID: idA},
		{Namespace: "team-b", SnapshotID: idB},
	}
	if len(refs) != 2 || refs[0] != wantRefs[0] || refs[1] != wantRefs[1] {
		t.Fatalf("unexpected ListSnapshotRefs for mixed sharded+legacy: got %+v, want %+v", refs, wantRefs)
	}
	for _, q := range fake.snapshotListQueries() {
		if q.Delimiter == "" && (q.Prefix == "hibernaut/ns/" || q.Prefix == "hibernaut/" || q.Prefix == "") {
			t.Fatalf("forbidden non-delimited scan detected: %+v", q)
		}
	}

	// 3. Verify LiveTail on an in-progress sharded snapshot honors SetLiveTailYield(true) (<= 4 active downloads).
	idTail := newTestShardedSnapshotID("livetail-yield-test", now.Add(time.Second))
	nsClient := baseClient.WithNamespace("team-a")
	nsClient.LiveTailEnabled = true
	nsClient.LiveTailActiveWorkers = 12
	nsClient.LiveTailMinLagChunks = 0
	nsClient.DownloadConcurrency = 32

	inProgBytes, _ := json.Marshal(InProgressSnapshot{
		ContentUID:    idTail,
		ContainerName: "trainer",
		Bucket:        "fault-bkt",
		ChunkSize:     chunkSize,
		StartedAt:     time.Now().UTC(),
	})
	basePfx := nsClient.objectPrefix(idTail, "trainer")
	fake.seedObject("fault-bkt", basePfx+"/"+inProgressFileName, inProgBytes)
	var fullTailExpected []byte
	for part := 0; part < 10; part++ {
		blk := bytes.Repeat([]byte{byte(0x20 + part)}, int(chunkSize))
		fullTailExpected = append(fullTailExpected, blk...)
		fake.seedObject("fault-bkt", fmt.Sprintf("%s/chunks/checkpoint/pages-1.img.part.%04d", basePfx, part), blk)
	}
	fake.seedObject("fault-bkt", basePfx+"/files/pstree.img", []byte("pstree-tail"))
	fake.seedObject("fault-bkt", basePfx+"/files/manifest.yaml", []byte("version: v1\n"))

	fake.setDownloadChunkDelay(45 * time.Millisecond)
	fake.resetPeakActiveDownloads()
	SetLiveTailYield(true)
	if !LiveTailYielded() || !nsClient.LiveTailYielded() {
		t.Fatalf("expected LiveTailYielded() == true")
	}

	dstTailBase := t.TempDir()
	nsClient.EnsureLiveTail(ctx, dstTailBase, idTail, "trainer", logr.Discard())

	// Wait until LiveTail completes downloading the 10 seeded chunks under yield throttling.
	reg := nsClient.liveTailRegistry()
	tailKey := liveTailKey(idTail, "trainer")
	waitDeadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(waitDeadline) {
		reg.mu.Lock()
		sess := reg.sessions[tailKey]
		reg.mu.Unlock()
		if sess == nil {
			break
		}
		sess.mu.Lock()
		doneCount := len(sess.completed)
		sess.mu.Unlock()
		if doneCount >= 10 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	peakWhileYielded := fake.getPeakActiveDownloads()
	if peakWhileYielded > DefaultLiveTailYieldWorkers {
		t.Fatalf("expected SetLiveTailYield(true) to cap concurrent LiveTail downloads to <= %d, got peak %d",
			DefaultLiveTailYieldWorkers, peakWhileYielded)
	}
	if peakWhileYielded < 1 {
		t.Fatalf("expected LiveTail to download at least 1 chunk while yielded, got peak %d", peakWhileYielded)
	}

	SetLiveTailYield(false)
	fake.setDownloadChunkDelay(0)

	// Commit gcs-index.json for idTail and verify DownloadSnapshot reuses the live-tailed chunks!
	chunkCRCs := make([]uint32, 10)
	chunkEncs := make([]string, 10)
	chunkSizes := make([]int64, 10)
	for part := 0; part < 10; part++ {
		blk := fullTailExpected[part*int(chunkSize) : (part+1)*int(chunkSize)]
		chunkCRCs[part] = crc32.Checksum(blk, castagnoliTable)
		chunkEncs[part] = ChunkEncodingRaw
		chunkSizes[part] = chunkSize
	}
	idx := SnapshotIndex{
		ContentUID:    idTail,
		ContainerName: "trainer",
		Namespace:     "team-a",
		ChunkSize:     chunkSize,
		TotalBytes:    int64(len(fullTailExpected)) + int64(len("pstree-tail")) + int64(len("version: v1\n")),
		TotalChunks:   12,
		CreatedAt:     time.Now().UTC(),
		Files: []FileEntry{
			{
				RelPath:          "checkpoint/pages-1.img",
				Size:             int64(len(fullTailExpected)),
				Mode:             0o644,
				Chunks:           10,
				Chunked:          true,
				ChunkCRC32Cs:     chunkCRCs,
				ChunkEncodings:   chunkEncs,
				ChunkStoredSizes: chunkSizes,
			},
			{
				RelPath:      "pstree.img",
				Size:         int64(len("pstree-tail")),
				Mode:         0o644,
				Chunks:       1,
				ChunkCRC32Cs: []uint32{crc32.Checksum([]byte("pstree-tail"), castagnoliTable)},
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
	fake.seedObject("fault-bkt", basePfx+"/"+indexFileName, idxBytes)

	dlStats, err := nsClient.DownloadSnapshot(ctx, dstTailBase, idTail, "trainer", logr.Discard())
	if err != nil {
		t.Fatalf("DownloadSnapshot after LiveTail on sharded ID failed: %v", err)
	}
	if dlStats.TailedChunksReused != 10 {
		t.Fatalf("expected 10 live-tailed chunks reused on sharded snapshot, got %d", dlStats.TailedChunksReused)
	}

	// Verify DeleteSnapshot cleans up sharded snapshot ID cleanly.
	delStats, err := nsClient.DeleteSnapshot(ctx, idTail, logr.Discard())
	if err != nil || delStats.DeletedObjects == 0 {
		t.Fatalf("DeleteSnapshot on sharded ID failed: stats=%+v err=%v", delStats, err)
	}
}
