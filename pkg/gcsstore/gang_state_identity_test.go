// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGangStateIdentityMismatchAndEmptyGenerationCAS(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	key := []byte("0123456789abcdef0123456789abcdef")

	type objState struct {
		data    []byte
		gen     string
		updated string
	}
	var (
		mu          sync.Mutex
		objects     = make(map[string]objState)
		omitGen     bool
		writeCount  atomic.Int32
		sendMediaGn bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			writeCount.Add(1)
		}
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			name := r.URL.Query().Get("name")
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			cur, exists := objects[name]
			if ifGen == "0" && exists {
				http.Error(w, "precondition", http.StatusPreconditionFailed)
				return
			}
			if ifGen != "" && ifGen != "0" && (!exists || cur.gen != ifGen) {
				http.Error(w, "precondition", http.StatusPreconditionFailed)
				return
			}
			body, _ := io.ReadAll(r.Body)
			nextNum, _ := strconv.ParseInt(cur.gen, 10, 64)
			nextGen := strconv.FormatInt(nextNum+1, 10)
			objects[name] = objState{data: body, gen: nextGen, updated: now.UTC().Format(time.RFC3339)}
			sum := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"generation": nextGen,
				"size":       strconv.Itoa(len(body)),
				"crc32c":     base64.StdEncoding.EncodeToString(sumBuf[:]),
			})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o/") {
			name := r.URL.Path[strings.Index(r.URL.Path, "/o/")+3:]
			obj, exists := objects[name]
			if !exists {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				if sendMediaGn && !omitGen && obj.gen != "" {
					w.Header().Set("X-Goog-Generation", obj.gen)
				}
				_, _ = w.Write(obj.data)
				return
			}
			resp := map[string]any{"name": name, "size": strconv.Itoa(len(obj.data))}
			if !omitGen && obj.gen != "" {
				resp["generation"] = obj.gen
			}
			if obj.updated != "" {
				resp["updated"] = obj.updated
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cli := NewClient("bkt", "hibernaut")
	cli.BaseURL = srv.URL
	cli.ManifestHMACKey = key
	cli.RequireSignedManifests = true

	// 1. Same-path distinct key collision: ml/team/run vs ml/team__run.
	if cli.GangStateObjectName("ml/team/run") != cli.GangStateObjectName("ml/team__run") {
		t.Fatal("expected ml/team/run and ml/team__run to share a sanitized object path")
	}
	orig := GangState{
		WKey:          "ml/team/run",
		Namespace:     "ml",
		RootKind:      "Job",
		RootName:      "run",
		Gen:           99,
		Size:          2,
		Tombstone:     true,
		UpdatedAtUnix: now.Add(-48 * time.Hour).Unix(),
	}
	if err := cli.SaveGangStateCAS(ctx, orig, "0"); err != nil {
		t.Fatalf("SaveGangStateCAS: %v", err)
	}
	// Backdate server timestamp 48h and also relocate a copy to ns-b/job-b.
	mu.Lock()
	saved := objects[cli.GangStateObjectName("ml/team/run")]
	saved.updated = now.Add(-48 * time.Hour).UTC().Format(time.RFC3339)
	objects[cli.GangStateObjectName("ml/team/run")] = saved
	objects[cli.GangStateObjectName("ns-b/job-b")] = saved
	mu.Unlock()

	for _, badKey := range []string{"ml/team__run", "ns-b/job-b"} {
		st, _, found, err := cli.LoadGangState(ctx, badKey)
		var idErr *GangManifestIdentityMismatchError
		var unverErr *GangManifestUnverifiableError
		if found || st != nil || !errors.As(err, &idErr) || errors.As(err, &unverErr) {
			t.Fatalf("key %q: expected non-unverifiable GangManifestIdentityMismatchError, got st=%v found=%v err=%T (%v)",
				badKey, st, found, err, err)
		}
		if idErr.ExpectedWKey != badKey || idErr.ActualWKey != "ml/team/run" {
			t.Fatalf("key %q: unexpected mismatch fields %+v", badKey, idErr)
		}
		before := writeCount.Load()
		_, wrote, mErr := cli.MutateGangStateCASWithOptions(ctx, badKey, GangStateCASOptions{
			OverwriteExpiredUnverifiable: true,
			Now:                          now,
			MaxUnclaimedAge:              24 * time.Hour,
		}, func(*GangState) (*GangState, bool, error) {
			return &GangState{WKey: badKey, Namespace: "ns-b", Gen: 1, Size: 2}, true, nil
		})
		if wrote || !errors.As(mErr, &idErr) || writeCount.Load() != before {
			t.Fatalf("key %q: expected 48h-old identity mismatch to refuse overwrite with 0 writes, got wrote=%v err=%v writes=%d",
				badKey, wrote, mErr, writeCount.Load()-before)
		}
	}

	// Exact key (including whitespace trimming) still loads cleanly.
	if st, _, found, err := cli.LoadGangState(ctx, "ml/team/run"); err != nil || !found || st.Gen != 99 {
		t.Fatalf("expected exact key load to succeed, got st=%v found=%v err=%v", st, found, err)
	}

	// 2. Empty/whitespace ifGenerationMatch rejected with zero POST/PUT.
	before := writeCount.Load()
	for _, blank := range []string{"", "   ", "\t"} {
		if err := cli.SaveGangStateCAS(ctx, orig, blank); err == nil {
			t.Fatalf("expected SaveGangStateCAS(%q) to fail", blank)
		}
	}
	if got := writeCount.Load() - before; got != 0 {
		t.Fatalf("expected 0 POST/PUT for empty ifGenerationMatch, got %d", got)
	}

	// 3. MutateGangStateCASWithOptions fails closed with zero POST/PUT when generation/ETag is omitted.
	mu.Lock()
	omitGen = true
	mu.Unlock()
	before = writeCount.Load()
	// Normal no-op callback remains allowed with zero writes.
	if cur, wrote, err := cli.MutateGangStateCAS(ctx, "ml/team/run", func(*GangState) (*GangState, bool, error) {
		return nil, false, nil
	}); err != nil || wrote || cur == nil || cur.Gen != 99 {
		t.Fatalf("expected no-op callback to succeed, got cur=%v wrote=%v err=%v", cur, wrote, err)
	}
	if _, wrote, err := cli.MutateGangStateCAS(ctx, "ml/team/run", func(cur *GangState) (*GangState, bool, error) {
		next := *cur
		next.Gen++
		return &next, true, nil
	}); err == nil || wrote {
		t.Fatalf("expected MutateGangStateCAS to fail closed on missing generation, got wrote=%v err=%v", wrote, err)
	}
	if got := writeCount.Load() - before; got != 0 {
		t.Fatalf("expected 0 POST/PUT when generation is omitted, got %d", got)
	}

	// 4. S3 backend with omitted ETag also issues zero POST/PUT.
	var s3Writes atomic.Int32
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			s3Writes.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(saved.data)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write(saved.data)
			return
		}
		http.NotFound(w, r)
	}))
	defer s3Srv.Close()
	s3Cli := &Client{
		Provider: StorageProviderS3,
		Bucket:   "s3-bkt",
		Prefix:   "hibernaut",
		S3: S3Config{
			Region:            "us-east-1",
			Endpoint:          s3Srv.URL,
			ForcePathStyle:    true,
			AllowInsecureHTTP: true,
			AccessKeyID:       "AKIAEXAMPLE",
			SecretAccessKey:   "SECRETEXAMPLE",
		},
		AllowLoopbackEndpointForTest: true,
		httpClient:                   s3Srv.Client(),
		ManifestHMACKey:              key,
		RequireSignedManifests:       true,
	}
	if _, wrote, err := s3Cli.MutateGangStateCAS(ctx, "ml/team/run", func(cur *GangState) (*GangState, bool, error) {
		next := *cur
		next.Gen++
		return &next, true, nil
	}); err == nil || wrote || s3Writes.Load() != 0 {
		t.Fatalf("expected S3 MutateGangStateCAS to fail closed with 0 writes on missing ETag, got wrote=%v err=%v writes=%d",
			wrote, err, s3Writes.Load())
	}
}

func TestReferencedGangSnapshotRefsRechecksMetadataWhenListGenEmpty(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	oldTS := now.Add(-30 * time.Hour).UTC().Format(time.RFC3339)
	freshTS := now.Add(-1 * time.Hour).UTC().Format(time.RFC3339)
	objName := "hibernaut/gangs/ml__corrupt/state.json"

	cases := []struct {
		name       string
		dlGen      string
		metaStatus int
		metaGen    string
		metaTS     string
		wantErr    bool
		wantSkips  int
	}{
		{name: "old_matching_meta_skipped", dlGen: "5", metaStatus: http.StatusOK, metaGen: "5", metaTS: oldTS, wantSkips: 1},
		{name: "old_meta_no_dlgen_skipped", dlGen: "", metaStatus: http.StatusOK, metaGen: "5", metaTS: oldTS, wantSkips: 1},
		{name: "meta_not_found_ignored", dlGen: "", metaStatus: http.StatusNotFound, wantSkips: 0},
		{name: "fresh_meta_fails_closed", dlGen: "5", metaStatus: http.StatusOK, metaGen: "5", metaTS: freshTS, wantErr: true},
		{name: "missing_meta_age_fails_closed", dlGen: "5", metaStatus: http.StatusOK, metaGen: "5", metaTS: "", wantErr: true},
		{name: "missing_meta_gen_fails_closed", dlGen: "", metaStatus: http.StatusOK, metaGen: "", metaTS: oldTS, wantErr: true},
		{name: "gen_disagreement_fails_closed", dlGen: "5", metaStatus: http.StatusOK, metaGen: "6", metaTS: oldTS, wantErr: true},
		{name: "meta_read_error_fails_closed", dlGen: "5", metaStatus: http.StatusInternalServerError, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var metaCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{
						"items": []map[string]any{{
							"name":    objName,
							"size":    "12",
							"updated": oldTS,
							// Intentionally omit generation (listGen == "").
						}},
					})
					return
				}
				if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o/") {
					if r.URL.Query().Get("alt") == "media" {
						if tc.dlGen != "" {
							w.Header().Set("X-Goog-Generation", tc.dlGen)
						}
						_, _ = w.Write([]byte("{not-json"))
						return
					}
					metaCalls.Add(1)
					if tc.metaStatus != http.StatusOK {
						http.Error(w, "meta error", tc.metaStatus)
						return
					}
					resp := map[string]any{"name": objName, "size": "12"}
					if tc.metaGen != "" {
						resp["generation"] = tc.metaGen
					}
					if tc.metaTS != "" {
						resp["updated"] = tc.metaTS
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(resp)
					return
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()

			cli := NewClient("bkt", "hibernaut")
			cli.BaseURL = srv.URL
			cli.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
			cli.RequireSignedManifests = true

			refs, err := cli.ReferencedGangSnapshotRefs(ctx, now, 24*time.Hour)
			if metaCalls.Load() == 0 {
				t.Fatal("expected authoritative metadata re-check when listGen is empty")
			}
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got refs=%+v", refs)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(refs.Skips) != tc.wantSkips {
				t.Fatalf("expected %d skips, got %d (%+v)", tc.wantSkips, len(refs.Skips), refs.Skips)
			}
		})
	}
}
