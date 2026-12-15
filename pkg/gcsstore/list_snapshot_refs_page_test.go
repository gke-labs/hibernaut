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
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestListSnapshotRefsPageGCSJSONPaginationAndNamespaceIsolation(t *testing.T) {
	prefixMap := map[string][]string{
		"checkpoints/": {
			"checkpoints/a1b2-snap-legacy-1/",
			"checkpoints/c3d4-snap-legacy-2/",
			"checkpoints/not-a-snapshot/",
			"checkpoints/ns/",
			"checkpoints/workloads/",
		},
		"checkpoints/ns/": {
			"checkpoints/ns/ns-a/",
			"checkpoints/ns/ns-empty/",
			"checkpoints/ns/ns-b/",
		},
		"checkpoints/ns/ns-a/": {
			"checkpoints/ns/ns-a/1111-snap-a1/",
			"checkpoints/ns/ns-a/2222-snap-a2/",
			"checkpoints/ns/ns-a/3333-snap-a3/",
		},
		"checkpoints/ns/ns-empty/": {},
		"checkpoints/ns/ns-b/": {
			"checkpoints/ns/ns-b/4444-snap-b1/",
		},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		prefix := q.Get("prefix")
		maxResults, _ := strconv.Atoi(q.Get("maxResults"))
		if maxResults <= 0 {
			maxResults = 1000
		}
		offset := 0
		if tok := q.Get("pageToken"); tok != "" {
			offset, _ = strconv.Atoi(tok)
		}
		all := prefixMap[prefix]
		end := min(offset+maxResults, len(all))
		var page []string
		if offset < len(all) {
			page = all[offset:end]
		}
		nextTok := ""
		if end < len(all) {
			nextTok = strconv.Itoa(end)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(gcsListResponse{
			Prefixes:      page,
			NextPageToken: nextTok,
		})
	}))
	defer srv.Close()

	// 1. Flat mode (NamespaceIsolation=false), pageSize=2 across 5 root entries.
	flatClient := newTestGCSClient(srv, "test-bkt", "checkpoints", 64*1024)
	flatClient.NamespaceIsolation = false
	var gotFlat []SnapshotRef
	token := ""
	pages := 0
	for {
		refs, next, err := flatClient.ListSnapshotRefsPage(context.Background(), token, 2)
		if err != nil {
			t.Fatalf("ListSnapshotRefsPage flat page %d failed: %v", pages, err)
		}
		pages++
		gotFlat = append(gotFlat, refs...)
		if next == "" {
			break
		}
		token = next
		if pages > 20 {
			t.Fatalf("too many flat pages: %d", pages)
		}
	}
	if pages < 2 {
		t.Fatalf("expected multi-page traversal for pageSize=2, got %d page(s)", pages)
	}
	wantFlat, err := flatClient.ListSnapshotRefs(context.Background())
	if err != nil {
		t.Fatalf("ListSnapshotRefs flat failed: %v", err)
	}
	assertSnapshotRefSetsEqual(t, gotFlat, wantFlat)

	// 2. NamespaceIsolation=true, unscoped (scans legacy root + all ns/* with pageSize=2).
	isoClient := newTestGCSClient(srv, "test-bkt", "checkpoints", 64*1024)
	isoClient.NamespaceIsolation = true
	var gotIso []SnapshotRef
	token = ""
	pages = 0
	for {
		refs, next, err := isoClient.ListSnapshotRefsPage(context.Background(), token, 2)
		if err != nil {
			t.Fatalf("ListSnapshotRefsPage isolated page %d failed: %v", pages, err)
		}
		pages++
		gotIso = append(gotIso, refs...)
		if next == "" {
			break
		}
		token = next
		if pages > 25 {
			t.Fatalf("too many isolated pages: %d", pages)
		}
	}
	wantIso, err := isoClient.ListSnapshotRefs(context.Background())
	if err != nil {
		t.Fatalf("ListSnapshotRefs isolated failed: %v", err)
	}
	if len(wantIso) != 6 {
		t.Fatalf("expected 6 snapshots across legacy root + ns-a + ns-b, got %d (%v)", len(wantIso), wantIso)
	}
	assertSnapshotRefSetsEqual(t, gotIso, wantIso)

	// 3. Invalid cursor rejected cleanly.
	if _, _, err := isoClient.ListSnapshotRefsPage(context.Background(), "not-a-valid-cursor", 2); err == nil {
		t.Fatalf("expected invalid pageToken error")
	}
}

func TestListSnapshotRefsPageGCSXMLAndS3(t *testing.T) {
	allPrefixes := []string{
		"checkpoints/aaaa-snap-1/",
		"checkpoints/bbbb-snap-2/",
		"checkpoints/cccc-snap-3/",
		"checkpoints/dddd-snap-4/",
		"checkpoints/eeee-snap-5/",
	}

	type xmlCommonPrefix struct {
		Prefix string `xml:"Prefix"`
	}
	type xmlListResult struct {
		XMLName               xml.Name          `xml:"ListBucketResult"`
		IsTruncated           bool              `xml:"IsTruncated"`
		NextContinuationToken string            `xml:"NextContinuationToken,omitempty"`
		CommonPrefixes        []xmlCommonPrefix `xml:"CommonPrefixes"`
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("prefix") != "checkpoints/" {
			w.Header().Set("Content-Type", "application/xml")
			_ = xml.NewEncoder(w).Encode(xmlListResult{})
			return
		}
		maxKeys, _ := strconv.Atoi(q.Get("max-keys"))
		if maxKeys <= 0 {
			maxKeys = 1000
		}
		offset := 0
		if tok := q.Get("continuation-token"); tok != "" {
			offset, _ = strconv.Atoi(tok)
		}
		end := min(offset+maxKeys, len(allPrefixes))
		res := xmlListResult{}
		for _, p := range allPrefixes[offset:end] {
			res.CommonPrefixes = append(res.CommonPrefixes, xmlCommonPrefix{Prefix: p})
		}
		if end < len(allPrefixes) {
			res.IsTruncated = true
			res.NextContinuationToken = strconv.Itoa(end)
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(res)
	}))
	defer srv.Close()

	// GCS XML API mode (flat)
	xmlClient := newTestGCSClient(srv, "zonal-bkt", "checkpoints", 64*1024)
	xmlClient.NamespaceIsolation = false
	xmlClient.Protocol = GCSProtocolXML
	var gotXML []SnapshotRef
	token := ""
	xmlPages := 0
	for {
		refs, next, err := xmlClient.ListSnapshotRefsPage(context.Background(), token, 2)
		if err != nil {
			t.Fatalf("GCS XML ListSnapshotRefsPage failed: %v", err)
		}
		xmlPages++
		gotXML = append(gotXML, refs...)
		if next == "" {
			break
		}
		token = next
	}
	if xmlPages != 3 {
		t.Fatalf("expected 3 XML pages for 5 prefixes with pageSize=2, got %d", xmlPages)
	}
	if len(gotXML) != 5 {
		t.Fatalf("expected 5 XML snapshot refs, got %d", len(gotXML))
	}

	// S3 mode
	s3Client := &Client{
		Provider: StorageProviderS3,
		Bucket:   "s3-bkt",
		Prefix:   "checkpoints",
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
	}
	var gotS3 []SnapshotRef
	token = ""
	s3Pages := 0
	for {
		refs, next, err := s3Client.ListSnapshotRefsPage(context.Background(), token, 2)
		if err != nil {
			t.Fatalf("S3 ListSnapshotRefsPage failed: %v", err)
		}
		s3Pages++
		gotS3 = append(gotS3, refs...)
		if next == "" {
			break
		}
		token = next
	}
	if s3Pages != 3 || len(gotS3) != 5 {
		t.Fatalf("expected 3 S3 pages / 5 refs, got pages=%d refs=%d", s3Pages, len(gotS3))
	}
}

func TestReferencedWorkloadSnapshotsWithBucketsAt(t *testing.T) {
	now := time.Now().UTC()
	stActive := WorkloadState{
		LogicalKey:             "default/job-a",
		LastSnapshotID:         "aaaa-snap-1",
		SnapshotBucket:         "retired-bkt-a",
		PreviousSnapshotID:     "bbbb-snap-0",
		PreviousSnapshotBucket: "zonal-bkt-b",
		Phase:                  "Running",
		UpdatedAt:              now,
	}
	// Stale bucket fields with empty paired snapshot IDs MUST NOT pin buckets in refBuckets.
	stEmptyIDs := WorkloadState{
		LogicalKey:             "default/job-empty-ids",
		LastSnapshotID:         "",
		SnapshotBucket:         "stale-retired-bkt-1",
		PreviousSnapshotID:     "",
		PreviousSnapshotBucket: "stale-retired-bkt-2",
		Phase:                  "Running",
		UpdatedAt:              now,
	}
	rawByObj := map[string][]byte{}
	rawActive, _ := json.Marshal(stActive)
	rawEmpty, _ := json.Marshal(stEmptyIDs)
	rawByObj["checkpoints/workloads/default__job-a/state.json"] = rawActive
	rawByObj["checkpoints/workloads/default__job-empty-ids/state.json"] = rawEmpty
	items := []gcsListItem{
		{Name: "checkpoints/workloads/default__job-a/state.json", Updated: now.Format(time.RFC3339Nano)},
		{Name: "checkpoints/workloads/default__job-empty-ids/state.json", Updated: now.Format(time.RFC3339Nano)},
	}
	for i := 0; i < 40; i++ {
		key := fmt.Sprintf("default/parallel-job-%02d", i)
		obj := fmt.Sprintf("checkpoints/workloads/default__parallel-job-%02d/state.json", i)
		st := WorkloadState{
			LogicalKey:     key,
			LastSnapshotID: fmt.Sprintf("11%02x-snap-par-%02d", i, i),
			SnapshotBucket: "zonal-bkt-b",
			Phase:          "Running",
			UpdatedAt:      now,
		}
		raw, _ := json.Marshal(st)
		rawByObj[obj] = raw
		items = append(items, gcsListItem{Name: obj, Updated: now.Format(time.RFC3339Nano)})
	}

	failObj := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/o") {
			_ = json.NewEncoder(w).Encode(gcsListResponse{Items: items})
			return
		}
		idx := strings.Index(r.URL.Path, "/o/")
		if idx < 0 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		objName := r.URL.Path[idx+3:]
		if failObj != "" && objName == failObj {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		raw, ok := rawByObj[objName]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(raw)
	}))
	defer srv.Close()

	c := newTestGCSClient(srv, "primary-bkt", "checkpoints", 64*1024)
	refs, buckets, err := c.ReferencedWorkloadSnapshotsWithBucketsAt(context.Background(), now, 24*time.Hour)
	if err != nil {
		t.Fatalf("ReferencedWorkloadSnapshotsWithBucketsAt failed: %v", err)
	}
	if !refs["aaaa-snap-1"] || !refs["bbbb-snap-0"] || len(refs) != 42 {
		t.Fatalf("unexpected snapshot refs count=%d: %v", len(refs), refs)
	}
	if !buckets["retired-bkt-a"] || !buckets["zonal-bkt-b"] {
		t.Fatalf("missing expected referenced buckets: %v", buckets)
	}
	if buckets["stale-retired-bkt-1"] || buckets["stale-retired-bkt-2"] {
		t.Fatalf("expected bucket fields with empty paired snapshot IDs to be excluded from refBuckets, got %v", buckets)
	}

	// Parallel download MUST fail closed if any single WorkloadState read fails.
	failObj = "checkpoints/workloads/default__parallel-job-25/state.json"
	if _, _, err := c.ReferencedWorkloadSnapshotsWithBucketsAt(context.Background(), now, 24*time.Hour); err == nil {
		t.Fatal("expected fail-closed error when one parallel WorkloadState download fails")
	}
}

func TestBucketRoutingParsingAndValidation(t *testing.T) {
	// Valid JSON and key=value formats (including GCE AI zone format us-central1-ai1a).
	byZoneJSON, err := ParseBucketsByZone(`{"us-central1-a":"zonal-bkt-a","us-central1-ai1a":"zonal-bkt-ai"}`)
	if err != nil {
		t.Fatalf("ParseBucketsByZone JSON failed: %v", err)
	}
	if byZoneJSON["us-central1-a"] != "zonal-bkt-a" || byZoneJSON["us-central1-ai1a"] != "zonal-bkt-ai" {
		t.Fatalf("unexpected parsed map: %v", byZoneJSON)
	}
	if got := ZoneRegion("us-central1-ai1a"); got != "us-central1" {
		t.Fatalf("ZoneRegion(us-central1-ai1a) = %q, want us-central1", got)
	}
	if got := ZoneRegion("europe-west4-b"); got != "europe-west4" {
		t.Fatalf("ZoneRegion(europe-west4-b) = %q, want europe-west4", got)
	}
	byZoneKV, err := ParseBucketsByZone("us-central1-a=zonal-bkt-a, us-central1-b=zonal-bkt-b")
	if err != nil {
		t.Fatalf("ParseBucketsByZone kv failed: %v", err)
	}
	if byZoneKV["us-central1-a"] != "zonal-bkt-a" || byZoneKV["us-central1-b"] != "zonal-bkt-b" {
		t.Fatalf("unexpected parsed kv map: %v", byZoneKV)
	}

	// Invalid zone keys rejected.
	for _, bad := range []string{
		`{"us-central1":"bkt-a"}`,
		`{"US-CENTRAL1-A":"bkt-a"}`,
		`{"us-central1-aa":"bkt-a"}`,
		`{"us-central1-ai":"bkt-a"}`,
		`{"invalid":"bkt-a"}`,
		"us-central1-a=gs://bad",
		"us-central1-a=bkt-a,us-central1-a=bkt-b",
	} {
		if _, err := ParseBucketsByZone(bad); err == nil {
			t.Fatalf("expected ParseBucketsByZone(%q) to fail", bad)
		}
	}

	// Retired buckets list.
	retired, err := ParseBucketList("old-bkt-1, old-bkt-2, old-bkt-1")
	if err != nil {
		t.Fatalf("ParseBucketList failed: %v", err)
	}
	if len(retired) != 2 || retired[0] != "old-bkt-1" || retired[1] != "old-bkt-2" {
		t.Fatalf("unexpected retired list: %v", retired)
	}

	// Valid single-region algebra W <= O <= A (including GCE AI zone).
	if err := ValidateBucketRoutingConfig("gcs", "primary-bkt", "local-bkt", byZoneJSON, retired, []string{"peer-bkt"}); err != nil {
		t.Fatalf("expected valid bucket algebra, got %v", err)
	}

	// Reject multi-region bucketsByZone (must only list this cluster's region).
	multiRegion := map[string]string{
		"us-central1-a":  "zonal-bkt-a",
		"europe-west4-b": "zonal-bkt-eu",
	}
	if err := ValidateBucketRoutingConfig("gcs", "primary-bkt", "", multiRegion, nil, nil); err == nil {
		t.Fatalf("expected multi-region bucketsByZone to fail")
	}

	// Reject S3 with bucketsByZone or retiredBuckets.
	if err := ValidateBucketRoutingConfig("s3", "primary-bkt", "", byZoneJSON, nil, nil); err == nil {
		t.Fatalf("expected S3 + bucketsByZone to fail")
	}
	if err := ValidateBucketRoutingConfig("s3", "primary-bkt", "", nil, retired, nil); err == nil {
		t.Fatalf("expected S3 + retiredBuckets to fail")
	}

	// Reject values(bucketsByZone) overlapping allowedBuckets.
	if err := ValidateBucketRoutingConfig("gcs", "primary-bkt", "", byZoneJSON, nil, []string{"zonal-bkt-a"}); err == nil {
		t.Fatalf("expected bucketsByZone overlapping allowedBuckets to fail")
	}

	// Reject retiredBuckets overlapping allowedBuckets.
	if err := ValidateBucketRoutingConfig("gcs", "primary-bkt", "", byZoneJSON, []string{"peer-bkt"}, []string{"peer-bkt"}); err == nil {
		t.Fatalf("expected retiredBuckets overlapping allowedBuckets to fail")
	}

	// Reject retiredBuckets overlapping W (primary, local, or bucketsByZone).
	for _, badRetired := range [][]string{{"primary-bkt"}, {"local-bkt"}, {"zonal-bkt-ai"}} {
		if err := ValidateBucketRoutingConfig("gcs", "primary-bkt", "local-bkt", byZoneJSON, badRetired, []string{"peer-bkt"}); err == nil {
			t.Fatalf("expected retired=%v overlapping W to fail", badRetired)
		}
	}
}

func assertSnapshotRefSetsEqual(t *testing.T, got, want []SnapshotRef) {
	t.Helper()
	sortRefs := func(in []SnapshotRef) []string {
		out := make([]string, len(in))
		for i, r := range in {
			out[i] = fmt.Sprintf("%s/%s", r.Namespace, r.SnapshotID)
		}
		sort.Strings(out)
		return out
	}
	gs := sortRefs(got)
	ws := sortRefs(want)
	if len(gs) != len(ws) {
		t.Fatalf("ref count mismatch: got %d (%v), want %d (%v)", len(gs), gs, len(ws), ws)
	}
	for i := range gs {
		if gs[i] != ws[i] {
			t.Fatalf("ref mismatch at %d: got %q, want %q (all got=%v want=%v)", i, gs[i], ws[i], gs, ws)
		}
	}
}
