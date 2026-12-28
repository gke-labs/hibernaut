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
	"testing"
	"time"
)

func TestGangStateUnverifiableGraceGenCheckAndCASOverwrite(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	key := []byte("0123456789abcdef0123456789abcdef")

	type objState struct {
		data    []byte
		gen     string
		updated string
	}
	var (
		mu              sync.Mutex
		objects         = make(map[string]objState)
		sendMediaGenHdr bool
		mutateOnMedia   func(name string)
		lastUploadIfGen string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			name := r.URL.Query().Get("name")
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			lastUploadIfGen = ifGen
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
			if r.URL.Query().Get("alt") == "media" && mutateOnMedia != nil {
				mutateOnMedia(name)
			}
			obj, exists := objects[name]
			if !exists {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				if sendMediaGenHdr && obj.gen != "" {
					w.Header().Set("X-Goog-Generation", obj.gen)
				}
				_, _ = w.Write(obj.data)
				return
			}
			resp := map[string]any{
				"name": name,
				"size": strconv.Itoa(len(obj.data)),
			}
			if obj.gen != "" {
				resp["generation"] = obj.gen
			}
			if obj.updated != "" {
				resp["updated"] = obj.updated
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(resp)
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
			prefix := r.URL.Query().Get("prefix")
			var items []map[string]any
			for k, v := range objects {
				if strings.HasPrefix(k, prefix) {
					item := map[string]any{"name": k, "size": strconv.Itoa(len(v.data))}
					if v.gen != "" {
						item["generation"] = v.gen
					}
					if v.updated != "" {
						item["updated"] = v.updated
					}
					items = append(items, item)
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cli := NewClient("bkt", "hibernaut")
	cli.BaseURL = srv.URL
	cli.ManifestHMACKey = key
	cli.RequireSignedManifests = true

	wkey := "ml/job-corrupt"
	objName := cli.GangStateObjectName(wkey)
	ts30h := now.Add(-30 * time.Hour).UTC().Format(time.RFC3339)

	// 1. 30h-old unverifiable manifest is skipped under 24h floor, fails closed under 72h maxUnclaimedAge.
	mu.Lock()
	objects[objName] = objState{data: []byte(`{"wkey":"ml/job-corrupt","gen":1}`), gen: "7", updated: ts30h}
	sendMediaGenHdr = true
	mutateOnMedia = nil
	mu.Unlock()

	refs, err := cli.ReferencedGangSnapshotRefs(ctx, now, time.Hour)
	if err != nil || len(refs.Skips) != 1 || refs.Skips[0].ObjectName != objName {
		t.Fatalf("expected 30h-old manifest skipped under 24h grace, got skips=%+v err=%v", refs.Skips, err)
	}
	_, err = cli.ReferencedGangSnapshotRefs(ctx, now, 72*time.Hour)
	var unverErr *GangManifestUnverifiableError
	if !errors.As(err, &unverErr) || unverErr.Generation != "7" || unverErr.ObjectName != objName {
		t.Fatalf("expected GangManifestUnverifiableError under 72h grace, got %T: %v", err, err)
	}

	// 2. LoadGangState returns typed GangManifestUnverifiableError with metadata and expiry helper.
	_, gen, found, err := cli.LoadGangState(ctx, wkey)
	if found || gen != "7" || !errors.As(err, &unverErr) {
		t.Fatalf("LoadGangState = (gen=%q found=%v err=%v), want typed unverifiable gen=7", gen, found, err)
	}
	if !unverErr.HasUpdated || !unverErr.IsExpired(now, time.Hour) || unverErr.IsExpired(now, 72*time.Hour) {
		t.Fatalf("unexpected expiry for 30h-old manifest: %+v", unverErr)
	}

	// 3. Generation change between LIST/meta and GET fails closed both with and without X-Goog-Generation header.
	for _, withHdr := range []bool{true, false} {
		mu.Lock()
		objects[objName] = objState{data: []byte("{old-bad"), gen: "10", updated: now.Add(-100 * time.Hour).UTC().Format(time.RFC3339)}
		sendMediaGenHdr = withHdr
		mutateOnMedia = func(name string) {
			objects[name] = objState{data: []byte("{new-bad"), gen: "11", updated: now.UTC().Format(time.RFC3339)}
			mutateOnMedia = nil
		}
		mu.Unlock()
		if _, rErr := cli.ReferencedGangSnapshotRefs(ctx, now, 72*time.Hour); rErr == nil || !strings.Contains(rErr.Error(), "generation changed") {
			t.Fatalf("withHdr=%v: expected generation-change error from ReferencedGangSnapshotRefs, got %v", withHdr, rErr)
		}

		mu.Lock()
		objects[objName] = objState{data: []byte("{old-bad"), gen: "12", updated: now.Add(-100 * time.Hour).UTC().Format(time.RFC3339)}
		sendMediaGenHdr = withHdr
		mutateOnMedia = func(name string) {
			objects[name] = objState{data: []byte("{new-bad"), gen: "13", updated: now.UTC().Format(time.RFC3339)}
			mutateOnMedia = nil
		}
		mu.Unlock()
		if _, _, _, lErr := cli.LoadGangState(ctx, wkey); !errors.Is(lErr, ErrPreconditionFailed) {
			t.Fatalf("withHdr=%v: expected ErrPreconditionFailed from LoadGangState on gen change, got %v", withHdr, lErr)
		}
	}

	// 4. MutateGangStateCAS default refuses overwrite; WithOptions refuses within grace and empty gen,
	// and overwrites strictly with ifGenerationMatch once expired.
	writeFn := func(cur *GangState) (*GangState, bool, error) {
		if cur != nil {
			t.Errorf("expected cur=nil when overwriting expired unverifiable manifest, got %+v", cur)
		}
		return &GangState{
			Namespace:     "ml",
			RootKind:      "Job",
			RootName:      "job-corrupt",
			Gen:           1,
			Size:          2,
			VIPCIDR:       "198.18.0.0/24",
			UpdatedAtUnix: now.Unix(),
		}, true, nil
	}

	mu.Lock()
	objects[objName] = objState{data: []byte("{corrupt"), gen: "21", updated: ts30h}
	sendMediaGenHdr = true
	mutateOnMedia = nil
	lastUploadIfGen = ""
	mu.Unlock()

	if _, wrote, cErr := cli.MutateGangStateCAS(ctx, wkey, writeFn); wrote || !errors.As(cErr, &unverErr) {
		t.Fatalf("expected default MutateGangStateCAS to refuse overwrite, got wrote=%v err=%v", wrote, cErr)
	}
	if _, wrote, cErr := cli.MutateGangStateCASWithOptions(ctx, wkey, GangStateCASOptions{
		OverwriteExpiredUnverifiable: true,
		Now:                          now,
		MaxUnclaimedAge:              72 * time.Hour,
	}, writeFn); wrote || !errors.As(cErr, &unverErr) {
		t.Fatalf("expected MutateGangStateCASWithOptions to refuse 30h-old manifest under 72h grace, got wrote=%v err=%v", wrote, cErr)
	}

	mu.Lock()
	objects[objName] = objState{data: []byte("{corrupt"), gen: "", updated: ts30h}
	mu.Unlock()
	if _, wrote, cErr := cli.MutateGangStateCASWithOptions(ctx, wkey, GangStateCASOptions{
		OverwriteExpiredUnverifiable: true,
		Now:                          now,
		MaxUnclaimedAge:              time.Hour,
	}, writeFn); wrote || !errors.As(cErr, &unverErr) {
		t.Fatalf("expected MutateGangStateCASWithOptions to refuse overwrite without generation, got wrote=%v err=%v", wrote, cErr)
	}

	mu.Lock()
	objects[objName] = objState{data: []byte("{corrupt"), gen: "21", updated: ts30h}
	mu.Unlock()
	if _, wrote, cErr := cli.MutateGangStateCASWithOptions(ctx, wkey, GangStateCASOptions{
		OverwriteExpiredUnverifiable: true,
		Now:                          now,
		MaxUnclaimedAge:              time.Hour,
	}, writeFn); !wrote || cErr != nil {
		t.Fatalf("expected expired unverifiable overwrite to succeed, got wrote=%v err=%v", wrote, cErr)
	}
	mu.Lock()
	gotIfGen := lastUploadIfGen
	mu.Unlock()
	if gotIfGen != "21" {
		t.Fatalf("expected ifGenerationMatch=21, got %q", gotIfGen)
	}
	loaded, newGen, ok, lErr := cli.LoadGangState(ctx, wkey)
	if lErr != nil || !ok || loaded == nil || newGen != "22" {
		t.Fatalf("expected overwritten manifest readable at gen 22, got ok=%v gen=%q err=%v", ok, newGen, lErr)
	}
}

func TestGangStateS3ETagGenerationNormalization(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	key := []byte("0123456789abcdef0123456789abcdef")

	var (
		mu        sync.Mutex
		body      []byte
		headETags []string
		headIdx   int
		getETag   string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodHead:
			etag := headETags[min(headIdx, len(headETags)-1)]
			headIdx++
			if etag != "" {
				w.Header().Set("ETag", etag)
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.Header().Set("Last-Modified", now.Add(-30*time.Hour).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			if getETag != "" {
				w.Header().Set("ETag", getETag)
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	s3Cli := &Client{
		Provider: StorageProviderS3,
		Bucket:   "s3-bkt",
		Prefix:   "hibernaut",
		S3: S3Config{
			Region:            "us-east-1",
			Endpoint:          srv.URL,
			ForcePathStyle:    true,
			AllowInsecureHTTP: true,
			AccessKeyID:       "AKIAEXAMPLE",
			SecretAccessKey:   "SECRETEXAMPLE",
		},
		AllowLoopbackEndpointForTest: true,
		httpClient:                   srv.Client(),
		ManifestHMACKey:              key,
		RequireSignedManifests:       true,
	}
	gcsCli := NewClient("gcs-bkt", "hibernaut")
	if !s3Cli.gangGenerationsEqual(`"abc123"`, "abc123") || s3Cli.gangGenerationsEqual(`"abc123"`, "def456") {
		t.Fatal("unexpected S3 gangGenerationsEqual result")
	}
	if gcsCli.gangGenerationsEqual(`"7"`, "7") || !gcsCli.gangGenerationsEqual(" 7 ", "7") {
		t.Fatal("unexpected GCS gangGenerationsEqual result")
	}

	st := GangState{
		SchemaVersion: GangStateSchemaVersion,
		WKey:          "ml/s3-job",
		Namespace:     "ml",
		RootKind:      "Job",
		RootName:      "s3-job",
		Gen:           1,
		Size:          2,
		VIPCIDR:       "198.18.0.0/24",
		UpdatedAtUnix: now.Unix(),
	}
	if err := s3Cli.signGangState(&st); err != nil {
		t.Fatalf("signGangState: %v", err)
	}
	signed, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	// Quoted HEAD ETag matches unquoted GET ETag.
	mu.Lock()
	body = signed
	headETags = []string{`"abc123"`}
	headIdx = 0
	getETag = "abc123"
	mu.Unlock()
	loaded, gen, found, err := s3Cli.LoadGangState(ctx, st.WKey)
	if err != nil || !found || loaded == nil || gen != `"abc123"` {
		t.Fatalf("expected quoted/unquoted S3 ETag match, got found=%v gen=%q err=%v", found, gen, err)
	}

	// Distinct GET ETag still fails closed with ErrPreconditionFailed.
	mu.Lock()
	headETags = []string{`"abc123"`}
	headIdx = 0
	getETag = "def456"
	mu.Unlock()
	if _, _, _, err := s3Cli.LoadGangState(ctx, st.WKey); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on changed S3 ETag, got %v", err)
	}

	// Unverifiable manifest with missing GET ETag matches quoted vs unquoted HEAD re-check.
	mu.Lock()
	body = []byte("{corrupt")
	headETags = []string{`"abc123"`, "abc123"}
	headIdx = 0
	getETag = ""
	mu.Unlock()
	_, _, found, err = s3Cli.LoadGangState(ctx, st.WKey)
	var unverErr *GangManifestUnverifiableError
	if found || !errors.As(err, &unverErr) {
		t.Fatalf("expected GangManifestUnverifiableError on matching re-check ETag, got found=%v err=%v", found, err)
	}
}

func TestParseListObjectsV2XMLGenerationAndETag(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	oldTS := now.Add(-30 * time.Hour).UTC().Format(time.RFC3339)
	xmlBody := []byte(`<ListBucketResult>
		<IsTruncated>false</IsTruncated>
		<Contents>
			<Key>hibernaut/gangs/ml-job/state.json</Key>
			<Generation> 1700000000123 </Generation>
			<ETag> "etag-old" </ETag>
			<LastModified>` + oldTS + `</LastModified>
			<Size>8</Size>
		</Contents>
	</ListBucketResult>`)

	s3Resp, err := parseListObjectsV2XML(xmlBody, true)
	if err != nil || len(s3Resp.Items) != 1 || s3Resp.Items[0].Generation != `"etag-old"` {
		t.Fatalf("expected S3 XML to populate ETag as Generation, got resp=%+v err=%v", s3Resp, err)
	}
	gcsResp, err := parseListObjectsV2XML(xmlBody, false)
	if err != nil || len(gcsResp.Items) != 1 || gcsResp.Items[0].Generation != "1700000000123" {
		t.Fatalf("expected GCS XML to populate Generation separately from ETag, got resp=%+v err=%v", gcsResp, err)
	}

	// Verify ReferencedGangSnapshotRefs detects an S3 ETag swap between LIST and GET on an old corrupt object.
	var (
		mu      sync.Mutex
		getETag = "etag-old"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write(xmlBody)
			return
		}
		mu.Lock()
		et := getETag
		mu.Unlock()
		w.Header().Set("ETag", et)
		_, _ = w.Write([]byte("{corrupt"))
	}))
	defer srv.Close()

	s3Cli := &Client{
		Provider: StorageProviderS3,
		Bucket:   "s3-bkt",
		Prefix:   "hibernaut",
		S3: S3Config{
			Region:            "us-east-1",
			Endpoint:          srv.URL,
			ForcePathStyle:    true,
			AllowInsecureHTTP: true,
			AccessKeyID:       "AKIAEXAMPLE",
			SecretAccessKey:   "SECRETEXAMPLE",
		},
		AllowLoopbackEndpointForTest: true,
		httpClient:                   srv.Client(),
		ManifestHMACKey:              []byte("0123456789abcdef0123456789abcdef"),
		RequireSignedManifests:       true,
	}
	refs, err := s3Cli.ReferencedGangSnapshotRefs(context.Background(), now, 24*time.Hour)
	if err != nil || len(refs.Skips) != 1 {
		t.Fatalf("expected matching S3 ETag to skip expired corrupt manifest, got refs=%+v err=%v", refs, err)
	}
	mu.Lock()
	getETag = `"etag-new"`
	mu.Unlock()
	if _, err := s3Cli.ReferencedGangSnapshotRefs(context.Background(), now, 24*time.Hour); err == nil {
		t.Fatal("expected S3 ETag mismatch between LIST and GET to fail closed")
	}
}

func TestGangStateSelectionDigestAndClaimHMAC(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	base := GangState{
		SchemaVersion:   GangStateSchemaVersion,
		WKey:            "ml/job",
		Namespace:       "ml",
		RootKind:        "Job",
		RootName:        "job",
		Gen:             2,
		Target:          42,
		Size:            2,
		VIPCIDR:         "198.18.0.0/24",
		SpecFingerprint: "fp-1",
		Members: []GangStateMember{
			{Index: 0, LogicalKey: "k0", SnapshotID: "s0", Bucket: "b0"},
			{Index: 1, LogicalKey: "k1", SnapshotID: "s1", Bucket: "b1"},
		},
		Complete:      true,
		UpdatedAtUnix: 1700000000,
	}
	d0 := ComputeGangStateSelectionDigest(base)
	reordered := base
	reordered.Members = []GangStateMember{base.Members[1], base.Members[0]}
	reordered.UpdatedAtUnix = 1700000999
	if ComputeGangStateSelectionDigest(reordered) != d0 {
		t.Fatal("expected selection digest invariant to member order and UpdatedAtUnix")
	}
	for name, mutate := range map[string]func(*GangState){
		"gen":    func(s *GangState) { s.Gen = 3 },
		"size":   func(s *GangState) { s.Size = 3 },
		"fp":     func(s *GangState) { s.SpecFingerprint = "fp-2" },
		"cidr":   func(s *GangState) { s.VIPCIDR = "198.18.0.0/20" },
		"target": func(s *GangState) { s.Target = 43 },
		"snap":   func(s *GangState) { s.Members[1].SnapshotID = "s1-alt" },
		"bucket": func(s *GangState) { s.Members[1].Bucket = "b1-alt" },
		"lkey":   func(s *GangState) { s.Members[0].LogicalKey = "k0-alt" },
	} {
		cp := base
		cp.Members = append([]GangStateMember(nil), base.Members...)
		mutate(&cp)
		if ComputeGangStateSelectionDigest(cp) == d0 {
			t.Fatalf("expected selection digest to change for %s", name)
		}
	}

	h0, err := ComputeGangStateHMAC(base, key)
	if err != nil {
		t.Fatal(err)
	}
	withEpoch := base
	withEpoch.LastClaimEpoch = 5
	h1, err := ComputeGangStateHMAC(withEpoch, key)
	if err != nil || h1 == h0 {
		t.Fatalf("expected LastClaimEpoch covered by HMAC: h0=%s h1=%s err=%v", h0, h1, err)
	}
	withClaim := withEpoch
	withClaim.Claim = &GangStateClaim{
		ClusterID:        "c1",
		RootUID:          "r1",
		Epoch:            5,
		Gen:              2,
		State:            GangClaimStateOpening,
		SelectionDigest:  d0,
		ClaimExpiresUnix: 1700001800,
	}
	h2, err := ComputeGangStateHMAC(withClaim, key)
	if err != nil || h2 == h1 {
		t.Fatalf("expected claim fields covered by HMAC: h1=%s h2=%s err=%v", h1, h2, err)
	}
	withCreator := withClaim
	withCreator.CreatorClusterID = "c-src"
	withCreator.CreatorRootUID = "r-src"
	h3, err := ComputeGangStateHMAC(withCreator, key)
	if err != nil || h3 == h2 {
		t.Fatalf("expected creator fields covered by HMAC: h2=%s h3=%s err=%v", h2, h3, err)
	}
	for attempt := 1; attempt < gangStateCASMaxAttempts; attempt++ {
		d := gangStateCASRetryDelay(attempt)
		if d < gangStateCASBaseBackoff/2 || d > gangStateCASMaxBackoff {
			t.Fatalf("attempt %d: CAS retry delay %s out of [%s, %s]", attempt, d, gangStateCASBaseBackoff/2, gangStateCASMaxBackoff)
		}
	}
}
