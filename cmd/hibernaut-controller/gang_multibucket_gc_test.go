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

package main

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
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type multiBucketGCSObj struct {
	data    []byte
	gen     int64
	updated string
}

type multiBucketFakeGCS struct {
	mu            sync.Mutex
	buckets       map[string]map[string]multiBucketGCSObj
	failList      map[string]int
	failUpload    map[string]int
	nonGetByBkt   map[string][]string
	deletesByBkt  map[string][]string
	gangListDelay time.Duration

	totalReqs     atomic.Int64
	gangListReqs  atomic.Int64
	inFlightLists atomic.Int64
	peakLists     atomic.Int64
}

func newMultiBucketFakeGCS() *multiBucketFakeGCS {
	return &multiBucketFakeGCS{
		buckets:      make(map[string]map[string]multiBucketGCSObj),
		failList:     make(map[string]int),
		failUpload:   make(map[string]int),
		nonGetByBkt:  make(map[string][]string),
		deletesByBkt: make(map[string][]string),
	}
}

func (s *multiBucketFakeGCS) putRaw(bucket, name string, data []byte, updated time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bm := s.buckets[bucket]
	if bm == nil {
		bm = make(map[string]multiBucketGCSObj)
		s.buckets[bucket] = bm
	}
	cur := bm[name]
	upd := ""
	if !updated.IsZero() {
		upd = updated.UTC().Format(time.RFC3339)
	}
	bm[name] = multiBucketGCSObj{data: append([]byte(nil), data...), gen: cur.gen + 1, updated: upd}
}

func (s *multiBucketFakeGCS) putSignedManifest(t *testing.T, cli *gcsstore.Client, bucket string, st gcsstore.GangState, key []byte, updated time.Time) {
	t.Helper()
	if st.SchemaVersion == 0 {
		st.SchemaVersion = gcsstore.GangStateSchemaVersion
	}
	if len(key) > 0 {
		sig, err := gcsstore.ComputeGangStateHMAC(st, key)
		if err != nil {
			t.Fatalf("ComputeGangStateHMAC: %v", err)
		}
		st.HMACSHA256 = sig
	}
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal GangState: %v", err)
	}
	s.putRaw(bucket, cli.GangStateObjectName(st.WKey), raw, updated)
}

func (s *multiBucketFakeGCS) deleteRaw(bucket, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.buckets[bucket], name)
}

func (s *multiBucketFakeGCS) has(bucket, name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.buckets[bucket][name]
	return ok
}

func (s *multiBucketFakeGCS) setFailList(bucket string, code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if code == 0 {
		delete(s.failList, bucket)
	} else {
		s.failList[bucket] = code
	}
}

func (s *multiBucketFakeGCS) setFailUpload(bucket string, code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if code == 0 {
		delete(s.failUpload, bucket)
	} else {
		s.failUpload[bucket] = code
	}
}

func (s *multiBucketFakeGCS) nonGets(bucket string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.nonGetByBkt[bucket]...)
}

func (s *multiBucketFakeGCS) deletes(bucket string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.deletesByBkt[bucket]...)
}

func parseFakeGCSBucket(path string) (bucket, rest string, ok bool) {
	for _, pfx := range []string{"/upload/storage/v1/b/", "/storage/v1/b/"} {
		if strings.HasPrefix(path, pfx) {
			tail := strings.TrimPrefix(path, pfx)
			b, r, found := strings.Cut(tail, "/")
			if !found || b == "" {
				return "", "", false
			}
			return b, "/" + r, true
		}
	}
	return "", "", false
}

func (s *multiBucketFakeGCS) startServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.totalReqs.Add(1)
		bucket, rest, ok := parseFakeGCSBucket(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			s.mu.Lock()
			s.nonGetByBkt[bucket] = append(s.nonGetByBkt[bucket], r.Method+" "+r.URL.Path)
			s.mu.Unlock()
		}

		if r.Method == http.MethodGet && rest == "/o" {
			prefix := r.URL.Query().Get("prefix")
			isGangList := strings.Contains(prefix, "/gangs/")
			s.mu.Lock()
			delay := s.gangListDelay
			failCode := s.failList[bucket]
			s.mu.Unlock()
			if isGangList {
				s.gangListReqs.Add(1)
				cur := s.inFlightLists.Add(1)
				for {
					prev := s.peakLists.Load()
					if cur <= prev || s.peakLists.CompareAndSwap(prev, cur) {
						break
					}
				}
				if delay > 0 {
					time.Sleep(delay)
				}
				s.inFlightLists.Add(-1)
			}
			if failCode != 0 {
				http.Error(w, "injected list failure", failCode)
				return
			}
			s.mu.Lock()
			bm := s.buckets[bucket]
			keys := make([]string, 0, len(bm))
			for k := range bm {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			items := make([]map[string]any, 0, len(keys))
			for _, k := range keys {
				v := bm[k]
				item := map[string]any{
					"name":       k,
					"generation": strconv.FormatInt(v.gen, 10),
					"size":       strconv.Itoa(len(v.data)),
				}
				if v.updated != "" {
					item["updated"] = v.updated
				}
				items = append(items, item)
			}
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		bm := s.buckets[bucket]
		if bm == nil {
			bm = make(map[string]multiBucketGCSObj)
			s.buckets[bucket] = bm
		}
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			if code := s.failUpload[bucket]; code != 0 {
				http.Error(w, "injected upload failure", code)
				return
			}
			name := r.URL.Query().Get("name")
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			cur, exists := bm[name]
			if ifGen == "0" && exists {
				http.Error(w, "precondition", http.StatusPreconditionFailed)
				return
			}
			if ifGen != "" && ifGen != "0" && (!exists || strconv.FormatInt(cur.gen, 10) != ifGen) {
				http.Error(w, "precondition", http.StatusPreconditionFailed)
				return
			}
			body, _ := io.ReadAll(r.Body)
			nextGen := cur.gen + 1
			bm[name] = multiBucketGCSObj{data: body, gen: nextGen, updated: cur.updated}
			sum := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"generation": strconv.FormatInt(nextGen, 10),
				"size":       strconv.Itoa(len(body)),
				"crc32c":     base64.StdEncoding.EncodeToString(sumBuf[:]),
			})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(rest, "/o/") {
			name := strings.TrimPrefix(rest, "/o/")
			obj, exists := bm[name]
			if !exists {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("X-Goog-Generation", strconv.FormatInt(obj.gen, 10))
				_, _ = w.Write(obj.data)
				return
			}
			metaResp := map[string]any{
				"name":       name,
				"generation": strconv.FormatInt(obj.gen, 10),
				"size":       strconv.Itoa(len(obj.data)),
			}
			if obj.updated != "" {
				metaResp["updated"] = obj.updated
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(metaResp)
			return
		}
		if r.Method == http.MethodDelete && strings.HasPrefix(rest, "/o/") {
			name := strings.TrimPrefix(rest, "/o/")
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			if ifGen != "" {
				cur, exists := bm[name]
				if !exists || strconv.FormatInt(cur.gen, 10) != ifGen {
					http.Error(w, "precondition", http.StatusPreconditionFailed)
					return
				}
			}
			delete(bm, name)
			s.deletesByBkt[bucket] = append(s.deletesByBkt[bucket], name)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func clearBucketEnvForTest(t *testing.T) {
	t.Helper()
	t.Setenv("GCS_ALLOWED_BUCKETS", "")
	t.Setenv("S3_ALLOWED_BUCKETS", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
}

func TestGangPinDisabledZeroOverhead(t *testing.T) {
	clearBucketEnvForTest(t)
	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, false)

	pinned, err := c.isSnapshotPinnedByGang(context.Background(), "primary-bkt", "default", "snap-1")
	if err != nil || pinned {
		t.Fatalf("expected (false, nil) when multi-node disabled, got (%v, %v)", pinned, err)
	}
	if got := store.totalReqs.Load(); got != 0 {
		t.Fatalf("expected 0 GCS requests when multi-node disabled, got %d", got)
	}
	for _, act := range kube.Actions() {
		if act.GetResource().Resource == "configmaps" {
			t.Fatalf("expected 0 ConfigMap actions when multi-node disabled, got %v", act)
		}
	}
}

func TestGangPinLocalRecordsAndSchemaV1(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, true)

	formingSpec := &gang.Spec{ID: "g-forming", Namespace: "default", RootKind: "Job", RootName: "jf", Size: 2}
	if _, _, err := c.mutateGangRecord(ctx, formingSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		rec := gang.NewRecord(formingSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
		rec.Phase = gang.PhaseForming
		rec.Members[0].SnapshotID = "snap-forming"
		rec.Members[0].PriorSnapshotID = "snap-forming-prior"
		return rec, true, nil
	}); err != nil {
		t.Fatalf("mutateGangRecord forming: %v", err)
	}

	activeSpec := &gang.Spec{ID: "g-active", Namespace: "default", RootKind: "Job", RootName: "ja", Size: 2}
	if _, _, err := c.mutateGangRecord(ctx, activeSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		rec := gang.NewRecord(activeSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
		rec.Phase = gang.PhaseSuspended
		rec.Members[0].SnapshotID = "snap-active"
		rec.Members[0].SnapshotBucket = "primary-bkt"
		rec.Members[1].PriorSnapshotID = "snap-prior"
		return rec, true, nil
	}); err != nil {
		t.Fatalf("mutateGangRecord active: %v", err)
	}

	cm, err := kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, gang.ShardName(activeSpec.ID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get shard ConfigMap: %v", err)
	}
	var rawRec struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if err := json.Unmarshal([]byte(cm.Data[string(activeSpec.ID)]), &rawRec); err != nil {
		t.Fatalf("unmarshal persisted record: %v", err)
	}
	if rawRec.SchemaVersion != gang.RecordSchemaVersion {
		t.Fatalf("expected persisted schemaVersion=%d, got %d", gang.RecordSchemaVersion, rawRec.SchemaVersion)
	}

	for _, id := range []string{"snap-active", "snap-prior"} {
		pinned, pErr := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", id)
		if pErr != nil || !pinned {
			t.Fatalf("expected local active %s pinned, got (%v, %v)", id, pinned, pErr)
		}
	}
	if got := store.totalReqs.Load(); got != 0 {
		t.Fatalf("expected local pin hit to skip GCS scan, got %d requests", got)
	}
	for _, id := range []string{"snap-forming", "snap-forming-prior"} {
		pinned, pErr := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", id)
		if pErr != nil || pinned {
			t.Fatalf("expected Forming %s not pinned, got (%v, %v)", id, pinned, pErr)
		}
	}

	// Corrupt JSON and unsupported schemaVersion must fail closed.
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "corrupt_json", body: "{not-json"},
		{name: "unsupported_schema_v2", body: `{"schemaVersion":2,"id":"g-bad","phase":"Suspended"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upd := cm.DeepCopy()
			upd.Data["g-bad"] = tc.body
			if _, uErr := kube.CoreV1().ConfigMaps("hibernaut-system").Update(ctx, upd, metav1.UpdateOptions{}); uErr != nil {
				t.Fatalf("update shard: %v", uErr)
			}
			pinned, pErr := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-unrelated")
			if pErr == nil || !pinned {
				t.Fatalf("expected fail-closed (true, err) for %s, got (%v, %v)", tc.name, pinned, pErr)
			}
		})
	}
}

func TestGangPinMultiBucketConcurrencyAndSingleflight(t *testing.T) {
	clearBucketEnvForTest(t)
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-1,peer-2")
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	key := []byte("0123456789abcdef0123456789abcdef")

	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key

	allBuckets := []string{"primary-bkt", "zone-a", "zone-b", "queue-a", "queue-b", "retired-1", "peer-1", "peer-2"}
	for i, bkt := range allBuckets {
		store.putSignedManifest(t, gcs, bkt, gcsstore.GangState{
			WKey:          "default/w-" + bkt,
			Namespace:     "default",
			Gen:           1,
			Size:          1,
			VIPCIDR:       gang.DefaultVIPCIDR,
			Complete:      true,
			UpdatedAtUnix: now.Unix(),
			Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-" + strconv.Itoa(i), Bucket: bkt}},
		}, key, now)
	}

	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.bucketsByZone = map[string]string{"us-central1-a": "zone-a", "us-central1-b": "zone-b"}
	c.bucketsByQueue = map[string]string{"qa": "queue-a", "qb": "queue-b"}
	c.retiredBuckets = []string{"retired-1"}

	store.mu.Lock()
	store.gangListDelay = 40 * time.Millisecond
	store.mu.Unlock()

	const callers = 10
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wantID := "snap-" + strconv.Itoa(i%len(allBuckets))
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", id)
			if err != nil || !pinned {
				errs <- errors.New("expected pinned for " + id)
			}
		}(wantID)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	if peak := store.peakLists.Load(); peak > gangPinScanConcurrency {
		t.Fatalf("expected peak in-flight gang list concurrency <= %d, got %d", gangPinScanConcurrency, peak)
	}
	if lists := store.gangListReqs.Load(); lists != int64(len(allBuckets)) {
		t.Fatalf("expected singleflight to issue %d gang list calls across %d callers, got %d", len(allBuckets), callers, lists)
	}
}

func TestGangPinFailClosedAndCacheTTLs(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()
	var nowMu sync.Mutex
	now := time.Unix(1700000000, 0)
	setNow := func(ts time.Time) {
		nowMu.Lock()
		now = ts
		nowMu.Unlock()
	}
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	key := []byte("0123456789abcdef0123456789abcdef")

	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key
	g1State := gcsstore.GangState{
		WKey:           "default/g1",
		Namespace:      "default",
		CreatorRootUID: "uid-g1",
		Gen:            2,
		Size:           1,
		VIPCIDR:        gang.DefaultVIPCIDR,
		Complete:       true,
		UpdatedAtUnix:  now.Unix(),
		Members:        []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-pos", Bucket: "primary-bkt"}},
	}
	store.putSignedManifest(t, gcs, "primary-bkt", g1State, key, now)
	store.putRaw("primary-bkt", "hibernaut/ns/default/snap-neg/chunk-0", []byte("data"), now)

	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.nowFn = getNow
	c.gang.pinCachePosTTL = gangPinCachePositiveDefaultTTL
	c.gang.pinCacheTTL = 10 * time.Second // must clamp to <= 2s

	// Initial scan populates cache.
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-pos"); err != nil || !pinned {
		t.Fatalf("expected snap-pos pinned, got (%v, %v)", pinned, err)
	}
	if got := store.gangListReqs.Load(); got != 1 {
		t.Fatalf("expected 1 list, got %d", got)
	}

	// Negative hit at +1s uses cache; positive hit at +29s uses cache.
	setNow(time.Unix(1700000001, 0))
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-neg"); err != nil || pinned {
		t.Fatalf("expected cached negative at +1s, got (%v, %v)", pinned, err)
	}
	setNow(time.Unix(1700000029, 0))
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-pos"); err != nil || !pinned {
		t.Fatalf("expected cached positive at +29s, got (%v, %v)", pinned, err)
	}
	if got := store.gangListReqs.Load(); got != 1 {
		t.Fatalf("expected cache hits with still 1 list, got %d", got)
	}

	// Positive expires at +30s.
	setNow(time.Unix(1700000030, 0))
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-pos"); err != nil || !pinned {
		t.Fatalf("expected snap-pos pinned after +30s refresh, got (%v, %v)", pinned, err)
	}
	if got := store.gangListReqs.Load(); got != 2 {
		t.Fatalf("expected 2 lists after +30s expiry, got %d", got)
	}

	// Negative TTL is clamped to 2s even though pinCacheTTL=10s; stale negative + list error must fail closed.
	setNow(time.Unix(1700000032, 0))
	store.setFailList("primary-bkt", http.StatusInternalServerError)
	if _, pinned, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, "primary-bkt", "default", "snap-neg"); err == nil || !pinned {
		t.Fatalf("expected stale negative + list 500 to fail closed, got pinned=%v err=%v", pinned, err)
	}
	if dels := store.deletes("primary-bkt"); len(dels) != 0 {
		t.Fatalf("expected 0 deletes on stale negative + list error, got %v", dels)
	}
	store.setFailList("primary-bkt", 0)

	// New manifest added and picked up once the 30s scan-error cache expires (while still
	// failing closed during the error-cache window without re-listing).
	listsAfterErr := store.gangListReqs.Load()
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-neg"); err == nil || !pinned {
		t.Fatalf("expected cached scan error to stay fail-closed within 30s, got (%v, %v)", pinned, err)
	}
	if got := store.gangListReqs.Load(); got != listsAfterErr {
		t.Fatalf("expected 0 extra lists during 30s error cache window, got %d (was %d)", got, listsAfterErr)
	}
	setNow(time.Unix(1700000062, 0))
	store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
		WKey:          "default/g2",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		UpdatedAtUnix: getNow().Unix(),
		Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-neg", Bucket: "primary-bkt"}},
	}, key, getNow())
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-neg"); err != nil || !pinned {
		t.Fatalf("expected newly pinned snap-neg after error cache expiry, got (%v, %v)", pinned, err)
	}

	// Tombstoning invalidates the 30s positive pin cache immediately.
	setNow(time.Unix(1700000063, 0))
	rec := &gang.Record{
		ID: "uid-g1", WKey: "default/g1", Namespace: "default", Gen: 2, ManifestGen: 2,
		ManifestSelectionDigest: gcsstore.ComputeGangStateSelectionDigest(g1State),
	}
	if err := c.tombstoneGangManifest(ctx, gcs, rec, getNow()); err != nil {
		t.Fatalf("tombstoneGangManifest: %v", err)
	}
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-pos"); err != nil || pinned {
		t.Fatalf("expected tombstone to invalidate positive cache for snap-pos, got (%v, %v)", pinned, err)
	}

	// Cancelled context fails closed.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if pinned, err := c.isSnapshotPinnedByGang(cancelCtx, "primary-bkt", "default", "snap-pos"); err == nil || !pinned {
		t.Fatalf("expected cancelled context to fail closed, got (%v, %v)", pinned, err)
	}

	// Decode error, bad HMAC, and unsupported schemaVersion all fail closed.
	badObj := gcs.GangStateObjectName("default/bad")
	badSig, _ := json.Marshal(gcsstore.GangState{
		SchemaVersion: gcsstore.GangStateSchemaVersion,
		WKey:          "default/bad",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		UpdatedAtUnix: getNow().Unix(),
		HMACSHA256:    "deadbeef",
	})
	badVer, _ := json.Marshal(gcsstore.GangState{
		SchemaVersion: 2,
		WKey:          "default/bad",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		UpdatedAtUnix: getNow().Unix(),
	})
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "decode_error", raw: []byte("{broken")},
		{name: "bad_hmac", raw: badSig},
		{name: "schema_v2", raw: badVer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c.invalidateGangPinCache()
			store.putRaw("primary-bkt", badObj, tc.raw, getNow())
			pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-free")
			if err == nil || !pinned {
				t.Fatalf("expected fail-closed for %s, got (%v, %v)", tc.name, pinned, err)
			}
		})
	}
}

func TestGangPinReadOnlyPeerAndTombstonePruning(t *testing.T) {
	clearBucketEnvForTest(t)
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	expiredAt := now.Add(-25 * time.Hour)
	key := []byte("0123456789abcdef0123456789abcdef")

	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key

	tombObj := gcs.GangStateObjectName("default/old-tomb")
	for _, bkt := range []string{"primary-bkt", "retired-bkt", "peer-bkt"} {
		store.putSignedManifest(t, gcs, bkt, gcsstore.GangState{
			WKey:          "default/old-tomb",
			Namespace:     "default",
			Gen:           1,
			Size:          2,
			VIPCIDR:       gang.DefaultVIPCIDR,
			Tombstone:     true,
			UpdatedAtUnix: expiredAt.Unix(),
		}, key, expiredAt)
	}
	store.putSignedManifest(t, gcs, "peer-bkt", gcsstore.GangState{
		WKey:          "default/active-peer",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		UpdatedAtUnix: now.Unix(),
		Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-peer-pin", Bucket: "primary-bkt"}},
	}, key, now)
	store.putRaw("peer-bkt", "hibernaut/ns/default/snap-peer-only/chunk-0", []byte("x"), expiredAt)
	store.putRaw("primary-bkt", "hibernaut/ns/default/snap-peer-pin/chunk-0", []byte("x"), expiredAt)

	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.retiredBuckets = []string{"retired-bkt"}
	c.leaderElectionEnabled.Store(true)
	c.isLeader.Store(false)

	// Read-only pin check must not prune any tombstone.
	if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-peer-pin"); err != nil || !pinned {
		t.Fatalf("expected snap-peer-pin pinned via peer bucket, got (%v, %v)", pinned, err)
	}
	// Guarded delete refuses peer bucket and refuses peer-pinned snapshot in primary bucket.
	if _, _, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, "peer-bkt", "default", "snap-peer-only"); err != nil {
		t.Fatalf("unexpected error refusing peer delete: %v", err)
	}
	if _, pinned, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, "primary-bkt", "default", "snap-peer-pin"); err != nil || !pinned {
		t.Fatalf("expected guarded delete to skip peer-pinned snapshot, got pinned=%v err=%v", pinned, err)
	}
	// Standby must prune 0 tombstones.
	c.pruneExpiredGangTombstones(ctx, gcs, []string{"primary-bkt", "retired-bkt", "peer-bkt"}, now, 0, false)
	for _, bkt := range []string{"primary-bkt", "retired-bkt", "peer-bkt"} {
		if !store.has(bkt, tombObj) {
			t.Fatalf("expected tombstone retained in %s while standby", bkt)
		}
		if dels := store.deletes(bkt); len(dels) != 0 {
			t.Fatalf("expected 0 deletes in %s while standby, got %v", bkt, dels)
		}
	}

	// Leader sweep prunes owned expired tombstones only and never mutates peer-bkt.
	c.isLeader.Store(true)
	c.leaderTerm.Store(7)
	c.sweepOrphanSnapshotsWithState(ctx, nil, nil, 7, true)
	c.pruneExpiredGangTombstones(ctx, gcs, []string{"primary-bkt", "peer-bkt"}, now, 7, true)

	for _, bkt := range []string{"primary-bkt", "retired-bkt"} {
		if store.has(bkt, tombObj) {
			t.Fatalf("expected expired tombstone pruned from owned bucket %s", bkt)
		}
	}
	if !store.has("peer-bkt", tombObj) {
		t.Fatal("expected expired tombstone preserved in read-only peer bucket")
	}
	if !store.has("peer-bkt", "hibernaut/ns/default/snap-peer-only/chunk-0") {
		t.Fatal("expected peer snapshot preserved")
	}
	if muts := store.nonGets("peer-bkt"); len(muts) != 0 {
		t.Fatalf("expected 0 non-GET requests on peer-bkt, got %v", muts)
	}
}

func TestOrphanSweeperRetiredBucketDrainedRespectsGangRefs(t *testing.T) {
	clearBucketEnvForTest(t)
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	key := []byte("0123456789abcdef0123456789abcdef")

	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, true)
	c.retiredBuckets = []string{"retired-bkt"}

	assertNotDrained := func(stage string) {
		t.Helper()
		c.sweepOrphanSnapshotsWithState(ctx, nil, nil, 0, false)
		c.sweepOrphanSnapshotsWithState(ctx, nil, nil, 0, false)
		c.orphanSweepMu.Lock()
		emitted := c.retiredDrainedEmitted["retired-bkt"]
		passes := c.retiredCleanPasses["retired-bkt"]
		c.orphanSweepMu.Unlock()
		if emitted || passes != 0 {
			t.Fatalf("%s: expected retired-bkt not drained (passes=0), got emitted=%v passes=%d", stage, emitted, passes)
		}
	}

	// 1. Peer manifest member explicitly references retired-bkt.
	store.putSignedManifest(t, gcs, "peer-bkt", gcsstore.GangState{
		WKey:          "default/peer-ret",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		UpdatedAtUnix: now.Unix(),
		Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-r1", Bucket: "retired-bkt"}},
	}, key, now)
	assertNotDrained("peer_manifest_explicit_bucket")

	// 2. Replace with tombstone on peer and legacy unbucketed member on primary.
	store.putSignedManifest(t, gcs, "peer-bkt", gcsstore.GangState{
		WKey:          "default/peer-ret",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Tombstone:     true,
		UpdatedAtUnix: now.Unix(),
	}, key, now)
	store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
		WKey:          "default/legacy",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		UpdatedAtUnix: now.Unix(),
		Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: "k0", SnapshotID: "snap-r2", Bucket: ""}},
	}, key, now)
	assertNotDrained("primary_manifest_missing_bucket")

	// 3. Tombstone primary manifest; hold local active record referencing retired-bkt.
	store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
		WKey:          "default/legacy",
		Namespace:     "default",
		Gen:           1,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Tombstone:     true,
		UpdatedAtUnix: now.Unix(),
	}, key, now)
	spec := &gang.Spec{ID: "g-local-ret", Namespace: "default", RootKind: "Job", RootName: "jr", Size: 2}
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
		rec.Phase = gang.PhaseSuspended
		rec.Members[0].SnapshotID = "snap-r3"
		rec.Members[0].SnapshotBucket = "retired-bkt"
		return rec, true, nil
	}); err != nil {
		t.Fatalf("mutateGangRecord: %v", err)
	}
	assertNotDrained("local_record_retired_bucket")

	// 4. Clear local record; RetiredBucketDrained fires after 2 clean passes.
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		return nil, true, nil
	}); err != nil {
		t.Fatalf("delete local record: %v", err)
	}
	c.sweepOrphanSnapshotsWithState(ctx, nil, nil, 0, false)
	c.orphanSweepMu.Lock()
	if c.retiredDrainedEmitted["retired-bkt"] || c.retiredCleanPasses["retired-bkt"] != 1 {
		c.orphanSweepMu.Unlock()
		t.Fatalf("expected 1 clean pass without drain, got emitted=%v passes=%d", c.retiredDrainedEmitted["retired-bkt"], c.retiredCleanPasses["retired-bkt"])
	}
	c.orphanSweepMu.Unlock()

	c.sweepOrphanSnapshotsWithState(ctx, nil, nil, 0, false)
	c.orphanSweepMu.Lock()
	drained := c.retiredDrainedEmitted["retired-bkt"]
	c.orphanSweepMu.Unlock()
	if !drained {
		t.Fatal("expected retired-bkt marked drained after 2 clean passes")
	}
	evList, err := kube.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	foundEv := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonRetiredBucketDrained && strings.Contains(ev.Message, "retired-bkt") {
			foundEv = true
		}
	}
	if !foundEv {
		t.Fatalf("expected %s event for retired-bkt", events.ReasonRetiredBucketDrained)
	}
}

func TestTrainJobInitializerExcludedOnRootOptIn(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		multiNode bool
		nodePods  int64
	}{
		{name: "multi_node_root_opt_in", multiNode: true, nodePods: 2},
		{name: "single_node_root_opt_in", multiNode: false, nodePods: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tjAnns := map[string]any{}
			if tc.multiNode {
				tjAnns[gang.AnnMultiNode] = "true"
			}
			tj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind":       workload.KindTrainJob,
				"metadata": map[string]any{
					"name":        "tj-init",
					"namespace":   "ml",
					"uid":         "tj-uid",
					"labels":      map[string]any{labelEnabled: "true"},
					"annotations": tjAnns,
				},
			}}
			js := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       workload.KindJobSet,
				"metadata": map[string]any{
					"name":      "tj-init",
					"namespace": "ml",
					"uid":       "js-uid",
					"ownerReferences": []any{map[string]any{
						"apiVersion": "trainer.kubeflow.org/v1alpha1",
						"kind":       workload.KindTrainJob,
						"name":       "tj-init",
						"uid":        "tj-uid",
						"controller": true,
					}},
				},
				"spec": map[string]any{
					"replicatedJobs": []any{
						map[string]any{
							"name":     "dataset-initializer",
							"replicas": int64(1),
							"template": map[string]any{
								"spec": map[string]any{
									"parallelism": int64(1),
									"completions": int64(1),
									"template": map[string]any{
										"spec": map[string]any{
											"containers": []any{map[string]any{"name": "init", "image": "example.invalid/init:1"}},
										},
									},
								},
							},
						},
						map[string]any{
							"name":     "node",
							"replicas": int64(1),
							"dependsOn": []any{map[string]any{
								"name":   "dataset-initializer",
								"status": "Complete",
							}},
							"template": map[string]any{
								"spec": map[string]any{
									"parallelism":    tc.nodePods,
									"completions":    tc.nodePods,
									"completionMode": "Indexed",
									"template": map[string]any{
										"spec": map[string]any{
											"containers": []any{map[string]any{
												"name":      "trainer",
												"image":     "example.invalid/t:1",
												"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
											}},
										},
									},
								},
							},
						},
					},
				},
			}}
			initChildJob := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "tj-init-dataset-initializer-0",
					Namespace: "ml",
					UID:       "job-init-0",
					Labels: map[string]string{
						workload.LabelJobSetName:        "tj-init",
						workload.LabelReplicatedJobName: "dataset-initializer",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "jobset.x-k8s.io/v1alpha2",
						Kind:       workload.KindJobSet,
						Name:       "tj-init",
						UID:        "js-uid",
						Controller: ptr.To(true),
					}},
				},
				Spec: batchv1.JobSpec{
					Parallelism: ptr.To(int32(1)),
					Completions: ptr.To(int32(1)),
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{
								labelEnabled:                    "true",
								workload.LabelJobSetName:        "tj-init",
								workload.LabelReplicatedJobName: "dataset-initializer",
							},
						},
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "init", Image: "example.invalid/init:1"}}},
					},
				},
			}
			if !tc.multiNode {
				delete(initChildJob.Spec.Template.Labels, labelEnabled)
			}
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
				jobSetGVR:               "JobSetList",
				pyTorchJobGVR:           "PyTorchJobList",
				trainJobGVR:             "TrainJobList",
				lwsGVR:                  "LeaderWorkerSetList",
				kueueWorkloadV1Beta2GVR: "WorkloadList",
				kueueWorkloadV1Beta1GVR: "WorkloadList",
				hibernautGVR:            "HibernautList",
			}, tj, js)
			c := newTestGangController(t, k8sfake.NewSimpleClientset(initChildJob), dyn, nil, true)
			desired, _, err := c.collectDesiredMigrations(ctx)
			if err != nil {
				t.Fatalf("collectDesiredMigrations: %v", err)
			}
			for k := range desired {
				if strings.Contains(k, "dataset-initializer") {
					t.Fatalf("unexpected initializer CR %q in desired=%v", k, desired)
				}
			}
			if tc.multiNode {
				for idx := 0; idx < 2; idx++ {
					want := "ml/" + workload.ReplicaMigrationName(workload.KindJobSet, "tj-init", "node", 0, idx)
					if _, ok := desired[want]; !ok {
						t.Fatalf("expected %s in desired=%v", want, desired)
					}
				}
			}
		})
	}
}

func TestGangMemberTemplatesRuntimeClassRefusal(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
		trainJobGVR:   "TrainJobList",
		lwsGVR:        "LeaderWorkerSetList",
	}

	t.Run("jobset_sibling_gvisor", func(t *testing.T) {
		js := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       workload.KindJobSet,
			"metadata": map[string]any{
				"name":        "js-rc",
				"namespace":   "ml",
				"uid":         "js-rc-uid",
				"annotations": map[string]any{gang.AnnMultiNode: "true"},
			},
			"spec": map[string]any{
				"replicatedJobs": []any{
					map[string]any{
						"name":     "alpha",
						"replicas": int64(1),
						"template": map[string]any{"spec": map[string]any{
							"parallelism": int64(1), "completions": int64(1), "completionMode": "Indexed",
							"template": map[string]any{"spec": map[string]any{
								"containers": []any{map[string]any{"name": "c", "image": "example.invalid/c:1"}},
							}},
						}},
					},
					map[string]any{
						"name":     "beta",
						"replicas": int64(1),
						"template": map[string]any{"spec": map[string]any{
							"parallelism": int64(1), "completions": int64(1), "completionMode": "Indexed",
							"template": map[string]any{"spec": map[string]any{
								"runtimeClassName": "gvisor",
								"containers":       []any{map[string]any{"name": "c", "image": "example.invalid/c:1"}},
							}},
						}},
					},
				},
			},
		}}
		childJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "js-rc-alpha-0",
				Namespace: "ml",
				UID:       "job-a0",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: "js-rc", UID: "js-rc-uid", Controller: ptr.To(true),
				}},
			},
			Spec: batchv1.JobSpec{Parallelism: ptr.To(int32(1)), Completions: ptr.To(int32(1)), CompletionMode: ptr.To(batchv1.IndexedCompletion)},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "js-rc-alpha-0-0",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled:                    "true",
					workload.LabelJobSetName:        "js-rc",
					workload.LabelReplicatedJobName: "alpha",
					workload.LabelJobIndex:          "0",
					workload.LabelCompletionIndex:   "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "js-rc-alpha-0", UID: "job-a0", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.invalid/c:1"}}},
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, js)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(childJob), dyn, nil, true)
		gctx, dec, _, err := c.gangValidateOptInDetailed(ctx, pod, gangRawPodShape{}, true)
		if err != nil || gctx != nil || dec == nil || dec.Reason != workload.EventReasonRuntimeClassUnsupported {
			t.Fatalf("expected runtimeClass decline, got gctx=%v dec=%+v err=%v", gctx, dec, err)
		}
	})

	t.Run("pytorchjob_worker_gvisor", func(t *testing.T) {
		ptj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kubeflow.org/v1",
			"kind":       workload.KindPyTorchJob,
			"metadata": map[string]any{
				"name":        "pt-rc",
				"namespace":   "ml",
				"uid":         "pt-rc-uid",
				"annotations": map[string]any{gang.AnnMultiNode: "true"},
			},
			"spec": map[string]any{
				"pytorchReplicaSpecs": map[string]any{
					"Master": map[string]any{
						"replicas": int64(1),
						"template": map[string]any{"spec": map[string]any{
							"containers": []any{map[string]any{"name": "pytorch", "image": "example.invalid/c:1"}},
						}},
					},
					"Worker": map[string]any{
						"replicas": int64(1),
						"template": map[string]any{"spec": map[string]any{
							"runtimeClassName": "gvisor",
							"containers":       []any{map[string]any{"name": "pytorch", "image": "example.invalid/c:1"}},
						}},
					},
				},
			},
		}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pt-rc-master-0",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled:                      "true",
					workload.LabelPyTorchJobName:      "pt-rc",
					workload.LabelPyTorchReplicaType:  "master",
					workload.LabelPyTorchReplicaIndex: "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Name: "pt-rc", UID: "pt-rc-uid", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "pytorch", Image: "example.invalid/c:1"}}},
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, ptj)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		gctx, dec, _, err := c.gangValidateOptInDetailed(ctx, pod, gangRawPodShape{}, true)
		if err != nil || gctx != nil || dec == nil || dec.Reason != workload.EventReasonRuntimeClassUnsupported {
			t.Fatalf("expected runtimeClass decline, got gctx=%v dec=%+v err=%v", gctx, dec, err)
		}
	})

	t.Run("lws_worker_gvisor", func(t *testing.T) {
		lws := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata": map[string]any{
				"name":        "lws-rc",
				"namespace":   "ml",
				"uid":         "lws-rc-uid",
				"annotations": map[string]any{gang.AnnMultiNode: "true"},
			},
			"spec": map[string]any{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]any{
					"size":          int64(2),
					"restartPolicy": "None",
					"leaderTemplate": map[string]any{"spec": map[string]any{
						"containers": []any{map[string]any{"name": "c", "image": "example.invalid/c:1"}},
					}},
					"workerTemplate": map[string]any{"spec": map[string]any{
						"runtimeClassName": "gvisor",
						"containers":       []any{map[string]any{"name": "c", "image": "example.invalid/c:1"}},
					}},
				},
			},
		}}
		leaderSTS := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lws-rc",
				Namespace: "ml",
				UID:       "sts-rc",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "lws-rc", UID: "lws-rc-uid", Controller: ptr.To(true),
				}},
			},
			Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(int32(1))},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lws-rc-0",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled:                 "true",
					workload.LabelLWSName:        "lws-rc",
					workload.LabelLWSGroupIndex:  "0",
					workload.LabelLWSWorkerIndex: "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "lws-rc", UID: "sts-rc", Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "example.invalid/c:1"}}},
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, lws)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(leaderSTS), dyn, nil, true)
		gctx, dec, _, err := c.gangValidateOptInDetailed(ctx, pod, gangRawPodShape{}, true)
		if err != nil || gctx != nil || dec == nil || dec.Reason != workload.EventReasonRuntimeClassUnsupported {
			t.Fatalf("expected runtimeClass decline, got gctx=%v dec=%+v err=%v", gctx, dec, err)
		}
	})
}

func TestMultiNodeMultiGroupLWSEvictionIsolation(t *testing.T) {
	ctx := context.Background()
	lws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"metadata": map[string]any{
			"name":        "run",
			"namespace":   "ml",
			"uid":         "lws-uid",
			"labels":      map[string]any{labelEnabled: "true"},
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"replicas": int64(2),
			"leaderWorkerTemplate": map[string]any{
				"size":          int64(2),
				"restartPolicy": "None",
				"workerTemplate": map[string]any{"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":      "c",
						"image":     "example.invalid/c:1",
						"resources": map[string]any{"limits": map[string]any{"nvidia.com/gpu": "1"}},
					}},
				}},
			},
		},
	}}
	gpuPodSpec := corev1.PodSpec{Containers: []corev1.Container{{
		Name:      "c",
		Image:     "example.invalid/c:1",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
	}}}
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run",
			Namespace: "ml",
			UID:       "sts-leader",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "run", UID: "lws-uid", Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true", workload.LabelLWSName: "run"}},
				Spec:       gpuPodSpec,
			},
		},
	}
	makeLeaderPod := func(idx, wl string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-" + idx,
				Namespace: "ml",
				UID:       types.UID("pod-run-" + idx),
				Labels: map[string]string{
					labelEnabled:                        "true",
					workload.LabelLWSName:               "run",
					workload.LabelLWSGroupIndex:         idx,
					workload.LabelLWSWorkerIndex:        "0",
					workload.LabelKueuePrebuiltWorkload: wl,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run", UID: "sts-leader", Controller: ptr.To(true),
				}},
			},
		}
	}
	makeWorkerSTS := func(idx string) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-" + idx,
				Namespace: "ml",
				UID:       types.UID("sts-run-" + idx),
				Labels:    map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: idx},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "v1", Kind: "Pod", Name: "run-" + idx, UID: types.UID("pod-run-" + idx), Controller: ptr.To(true),
				}},
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To(int32(1)),
				Ordinals: &appsv1.StatefulSetOrdinals{Start: 1},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
						labelEnabled:                "true",
						workload.LabelLWSName:       "run",
						workload.LabelLWSGroupIndex: idx,
					}},
					Spec: gpuPodSpec,
				},
			},
		}
	}
	evictedWL := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]any{
			"name":      "wl-g1",
			"namespace": "ml",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1",
				"kind":       workload.KindLWS,
				"name":       "run",
				"uid":        "lws-uid",
			}},
		},
		"status": map[string]any{
			"conditions": []any{map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"}},
		},
	}}
	kube := k8sfake.NewSimpleClientset(leaderSTS, makeLeaderPod("0", "wl-g0"), makeLeaderPod("1", "wl-g1"), makeWorkerSTS("0"), makeWorkerSTS("1"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		trainJobGVR:             "TrainJobList",
		lwsGVR:                  "LeaderWorkerSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		hibernautGVR:            "HibernautList",
	}, lws, evictedWL)
	c := newTestGangController(t, kube, dyn, nil, true)

	desired, _, err := c.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	for _, tc := range []struct {
		key  string
		want bool
	}{
		{key: "ml/sts-run-0", want: false},
		{key: "ml/sts-run-0-1", want: false},
		{key: "ml/sts-run-1", want: true},
		{key: "ml/sts-run-1-1", want: true},
	} {
		dm, ok := desired[tc.key]
		if !ok {
			t.Fatalf("missing desired migration %s", tc.key)
		}
		if dm.KueueEvicted != tc.want {
			t.Fatalf("%s: expected KueueEvicted=%v, got %v", tc.key, tc.want, dm.KueueEvicted)
		}
	}
}

func TestHandleGangAgentActionTypedDenyReasons(t *testing.T) {
	ctx := context.Background()
	job, pod := makeIndexedGangJobAndPod("default", "j", "job-uid", 2, 0, "pod-0-uid", "j-0", "node-a", "10.0.0.2", false)
	pod.Annotations["hibernaut.gke.io/injected"] = "true"
	pod.Annotations[gang.AnnGangID] = "job-uid"
	pod.Annotations[gang.AnnGangIndex] = "0"
	pod.Annotations[gang.AnnGangSize] = "2"
	pod.Annotations[gang.AnnGangVIP] = "198.18.0.1"
	pod.Annotations[gang.AnnGangGen] = "1"
	disownedPod := pod.DeepCopy()
	disownedPod.Name = "j-1"
	disownedPod.UID = "pod-1-uid"
	disownedPod.Annotations[gang.AnnGangIndex] = "1"
	disownedPod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"

	smName := workload.ReplicaMigrationName(workload.KindJob, "j", "", 0, 0)
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": smName, "namespace": "default"},
		"status":     map[string]any{"lastSnapshotID": "snap-real", "snapshotBucket": "primary-bkt"},
	}}
	kube := k8sfake.NewSimpleClientset(job, pod, disownedPod)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	cOn := newTestGangController(t, kube, dyn, nil, true)
	cOff := newTestGangController(t, kube, dyn, nil, false)

	call := func(c *Controller, action, node string, payload any) (int, string) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		var gotCode int
		var gotErr error
		c.handleGangAgentActionTyped(ctx, action, node, raw, func(code int, _ any, denyErr error, _ string, _ bool) {
			gotCode = code
			gotErr = denyErr
		})
		var denial *agentActionDenial
		if !errors.As(gotErr, &denial) {
			t.Fatalf("expected *agentActionDenial for code=%d, got %T (%v)", gotCode, gotErr, gotErr)
		}
		return gotCode, denial.Reason
	}

	cases := []struct {
		name       string
		ctrl       *Controller
		action     string
		node       string
		payload    any
		wantReason string
	}{
		{
			name:       "policy_disabled",
			ctrl:       cOff,
			action:     internalauth.ActionGangCutRequest,
			node:       "node-a",
			payload:    gang.CutRequest{},
			wantReason: agentActionDenyPolicy,
		},
		{
			name:       "invalid_request_incomplete",
			ctrl:       cOn,
			action:     internalauth.ActionGangCutRequest,
			node:       "node-a",
			payload:    gang.CutRequest{PodNamespace: "default"},
			wantReason: agentActionDenyInvalidReq,
		},
		{
			name:   "node_scope_wrong_node",
			ctrl:   cOn,
			action: internalauth.ActionGangCutRequest,
			node:   "node-b",
			payload: gang.CutRequest{
				PodNamespace:   "default",
				PodName:        "j-0",
				ExpectedPodUID: "pod-0-uid",
				Gang:           gang.ActionRef{ID: "job-uid", Index: 0},
			},
			wantReason: agentActionDenyNodeScope,
		},
		{
			name:   "fenced_disowned_cut",
			ctrl:   cOn,
			action: internalauth.ActionGangCutRequest,
			node:   "node-a",
			payload: gang.CutRequest{
				PodNamespace:   "default",
				PodName:        "j-1",
				ExpectedPodUID: "pod-1-uid",
				Gang:           gang.ActionRef{ID: "job-uid", Index: 1},
			},
			wantReason: agentActionDenyFenced,
		},
		{
			name:   "snapshot_scope_mismatch",
			ctrl:   cOn,
			action: internalauth.ActionGangReport,
			node:   "node-a",
			payload: gang.ReportRequest{
				PodNamespace:   "default",
				PodName:        "j-0",
				ExpectedPodUID: "pod-0-uid",
				Gang:           gang.ActionRef{ID: "job-uid", Index: 0},
				State:          gang.MemberCommitted,
				SnapshotID:     "snap-spoofed",
			},
			wantReason: agentActionDenySnapshotScope,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, reason := call(tc.ctrl, tc.action, tc.node, tc.payload)
			if code != http.StatusForbidden || reason != tc.wantReason {
				t.Fatalf("expected (403, %q), got (%d, %q)", tc.wantReason, code, reason)
			}
		})
	}
}

func readTestGangRecordFromShard(t *testing.T, kube *k8sfake.Clientset, id types.UID) *gang.Record {
	t.Helper()
	cm, err := kube.CoreV1().ConfigMaps("hibernaut-system").Get(context.Background(), gang.ShardName(id), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get shard ConfigMap %s: %v", gang.ShardName(id), err)
	}
	raw, ok := cm.Data[string(id)]
	if !ok || strings.TrimSpace(raw) == "" {
		return nil
	}
	rec, err := decodeGangRecord(raw, string(id))
	if err != nil {
		t.Fatalf("decode gang record %s: %v", id, err)
	}
	return rec
}

func TestLocalGangPhasePinsSnapshotsAndGenerationScoping(t *testing.T) {
	if localGangPhasePinsSnapshots(nil) {
		t.Fatal("expected localGangPhasePinsSnapshots(nil) == false")
	}

	phases := []struct {
		phase     gang.Phase
		wantClean bool
	}{
		{phase: gang.PhaseForming, wantClean: false},
		{phase: gang.PhaseRunning, wantClean: false},
		{phase: gang.PhaseQuiescing, wantClean: false},
		{phase: gang.PhaseCutting, wantClean: true},
		{phase: gang.PhaseHoldM1, wantClean: true},
		{phase: gang.PhaseEscalating, wantClean: true},
		{phase: gang.PhaseSuspended, wantClean: true},
		{phase: gang.PhaseResuming, wantClean: true},
		{phase: gang.PhaseAborting, wantClean: false},
		{phase: "", wantClean: true},
		{phase: gang.Phase("FutureUnknown"), wantClean: true},
	}
	for _, tc := range phases {
		for _, dirty := range []bool{false, true} {
			for _, tomb := range []bool{false, true} {
				rec := &gang.Record{
					Phase:             tc.phase,
					ManifestDirty:     dirty,
					ManifestTombstone: tomb,
				}
				want := tc.wantClean || dirty || tomb
				if got := localGangPhasePinsSnapshots(rec); got != want {
					t.Fatalf("phase=%s dirty=%v tombstone=%v: got %v, want %v", tc.phase, dirty, tomb, got, want)
				}
			}
		}
	}

	clearBucketEnvForTest(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, nil, true)

	cutSpec := &gang.Spec{ID: "g-gen-cut", Namespace: "default", RootKind: workload.KindJob, RootName: "jcut", Size: 4}
	if _, _, err := c.mutateGangRecord(ctx, cutSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		rec := gang.NewRecord(cutSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
		rec.Phase = gang.PhaseCutting
		rec.Gen = 3
		rec.Members[0].SnapshotID = "snap-old-gen2"
		rec.Members[0].SnapshotGen = 2
		rec.Members[0].SnapshotBucket = "old-bkt"
		rec.Members[1].SnapshotID = "snap-cur-gen3"
		rec.Members[1].SnapshotGen = 3
		rec.Members[1].SnapshotBucket = "cur-bkt"
		rec.Members[2].SnapshotID = "snap-legacy-gen0"
		rec.Members[2].SnapshotGen = 0
		rec.Members[2].SnapshotBucket = "legacy-bkt"
		rec.Members[3].SnapshotID = "snap-old-with-prior"
		rec.Members[3].SnapshotGen = 2
		rec.Members[3].SnapshotBucket = "stale-bkt"
		rec.Members[3].PriorSnapshotID = "snap-prior-gen2"
		return rec, true, nil
	}); err != nil {
		t.Fatalf("seed cutting record: %v", err)
	}

	for _, inactive := range []gang.Phase{gang.PhaseForming, gang.PhaseRunning, gang.PhaseQuiescing, gang.PhaseAborting} {
		id := types.UID("g-inactive-" + string(inactive))
		sp := &gang.Spec{ID: id, Namespace: "default", RootKind: workload.KindJob, RootName: string(id), Size: 2}
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(sp, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
			rec.Phase = inactive
			rec.Gen = 3
			rec.Members[0].SnapshotID = "snap-inactive-" + string(inactive)
			rec.Members[0].SnapshotGen = 3
			rec.Members[0].SnapshotBucket = "inactive-bkt-" + string(inactive)
			rec.Members[0].PriorSnapshotID = "snap-inactive-prior-" + string(inactive)
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed %s record: %v", inactive, err)
		}
	}

	refs, err := c.collectLocalGangSnapshotRefs(ctx)
	if err != nil {
		t.Fatalf("collectLocalGangSnapshotRefs: %v", err)
	}
	for _, wantID := range []string{"snap-cur-gen3", "snap-legacy-gen0", "snap-prior-gen2"} {
		if !refs.ids[wantID] {
			t.Fatalf("expected %s pinned, got ids=%v", wantID, refs.ids)
		}
	}
	for _, skipID := range []string{
		"snap-old-gen2",
		"snap-old-with-prior",
		"snap-inactive-Forming",
		"snap-inactive-prior-Forming",
		"snap-inactive-Running",
		"snap-inactive-prior-Running",
		"snap-inactive-Quiescing",
		"snap-inactive-prior-Quiescing",
		"snap-inactive-Aborting",
		"snap-inactive-prior-Aborting",
	} {
		if refs.ids[skipID] {
			t.Fatalf("expected %s not pinned, got ids=%v", skipID, refs.ids)
		}
	}
	for _, wantBkt := range []string{"cur-bkt", "legacy-bkt"} {
		if !refs.buckets[wantBkt] {
			t.Fatalf("expected bucket %s referenced, got %v", wantBkt, refs.buckets)
		}
	}
	for _, skipBkt := range []string{"old-bkt", "stale-bkt", "inactive-bkt-Forming", "inactive-bkt-Running", "inactive-bkt-Quiescing", "inactive-bkt-Aborting"} {
		if refs.buckets[skipBkt] {
			t.Fatalf("expected bucket %s not referenced, got %v", skipBkt, refs.buckets)
		}
	}
	if !refs.unbucketed {
		t.Fatal("expected unbucketed=true while PriorSnapshotID is pinned")
	}

	// Clearing PriorSnapshotID and leaving a skipped old-gen SnapshotID with an empty
	// SnapshotBucket must keep unbucketed=false.
	if _, _, err := c.mutateGangRecord(ctx, cutSpec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Members[0].SnapshotBucket = ""
		cur.Members[3].PriorSnapshotID = ""
		cur.Members[3].SnapshotBucket = ""
		return cur, true, nil
	}); err != nil {
		t.Fatalf("update cutting record: %v", err)
	}
	refs, err = c.collectLocalGangSnapshotRefs(ctx)
	if err != nil {
		t.Fatalf("collectLocalGangSnapshotRefs (no prior): %v", err)
	}
	if refs.unbucketed {
		t.Fatalf("expected unbucketed=false when only skipped old-gen snapshots lack a bucket, got %+v", refs)
	}
	if refs.ids["snap-old-gen2"] || refs.ids["snap-old-with-prior"] {
		t.Fatalf("expected old-gen snapshots still skipped, got ids=%v", refs.ids)
	}
}

func TestGangResumingToRunningUnpinning(t *testing.T) {
	seedResuming := func(t *testing.T, c *Controller, spec *gang.Spec, crossCluster bool, now time.Time) {
		t.Helper()
		if _, _, err := c.mutateGangRecord(context.Background(), spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", crossCluster, now)
			rec.Phase = gang.PhaseResuming
			rec.Gen = 2
			rec.Rev = 10
			rec.ResumeMapRev = 9
			rec.ResumeOpenRev = 10
			if crossCluster {
				rec.ManifestWritten = true
				rec.ManifestGen = 2
			}
			for i := 0; i < 2; i++ {
				m := rec.Members[i]
				m.PodUID = "u" + strconv.Itoa(i)
				m.PodName = spec.RootName + "-" + strconv.Itoa(i)
				m.NodeName = "n" + strconv.Itoa(i)
				m.PodIP = "10.0.0." + strconv.Itoa(i+1)
				if i == 0 {
					m.LogicalKey = spec.Namespace + "/" + spec.RootName
				} else {
					m.LogicalKey = spec.Namespace + "/" + spec.RootName + "-" + strconv.Itoa(i)
				}
				m.State = gang.MemberMapped
				m.MappedRev = 9
				m.SnapshotID = "s2-" + strconv.Itoa(i)
				m.SnapshotBucket = "zone-bkt"
				m.SnapshotGen = 2
				m.PriorSnapshotID = "s1-" + strconv.Itoa(i)
			}
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed resuming record: %v", err)
		}
	}
	reportOpen := func(t *testing.T, c *Controller, id types.UID, idx int, now time.Time) *gang.Record {
		t.Helper()
		rec, changed, err := c.mutateGangRecord(context.Background(), id, func(cur *gang.Record) (*gang.Record, bool, error) {
			ok, _ := gang.Advance(cur, gang.Event{
				Kind:  gang.EventReport,
				Index: idx,
				Gen:   2,
				Rev:   10,
				State: gang.MemberOpen,
			}, now)
			return cur, ok, nil
		})
		if err != nil || !changed || rec == nil {
			t.Fatalf("reportOpen(%d): changed=%v rec=%v err=%v", idx, changed, rec, err)
		}
		return rec
	}

	t.Run("single_cluster_immediate", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, nil, gcs, true)
		c.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}

		spec := &gang.Spec{ID: "g-sc", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 2}
		seedResuming(t, c, spec, false, now)

		for _, id := range []string{"s2-0", "s2-1", "s1-0", "s1-1"} {
			if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", id); err != nil || !pinned {
				t.Fatalf("expected %s pinned in Resuming, got (%v, %v)", id, pinned, err)
			}
		}
		rec := reportOpen(t, c, spec.ID, 0, now)
		if rec.Phase != gang.PhaseResuming {
			t.Fatalf("expected Resuming after 1/2 open, got %s", rec.Phase)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", "s2-0"); err != nil || !pinned {
			t.Fatalf("expected s2-0 still pinned after 1/2 open, got (%v, %v)", pinned, err)
		}
		if got := store.totalReqs.Load(); got != 0 {
			t.Fatalf("expected 0 GCS requests on local pin hits, got %d", got)
		}

		rec = reportOpen(t, c, spec.ID, 1, now)
		if rec.Phase != gang.PhaseRunning || rec.ManifestTombstone || rec.ManifestDirty {
			t.Fatalf("expected Running without manifest flags, got phase=%s tomb=%v dirty=%v", rec.Phase, rec.ManifestTombstone, rec.ManifestDirty)
		}
		if rec.Members[0].SnapshotID != "s2-0" || rec.Members[1].SnapshotID != "s2-1" {
			t.Fatalf("expected SnapshotID preserved for next-cut PriorSnapshotID seeding, got %q/%q", rec.Members[0].SnapshotID, rec.Members[1].SnapshotID)
		}
		if rec.Members[0].PriorSnapshotID != "" || rec.Members[1].PriorSnapshotID != "" {
			t.Fatalf("expected PriorSnapshotID cleared on Running, got %q/%q", rec.Members[0].PriorSnapshotID, rec.Members[1].PriorSnapshotID)
		}
		for _, id := range []string{"s2-0", "s2-1", "s1-0", "s1-1"} {
			if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", id); err != nil || pinned {
				t.Fatalf("expected %s immediately unpinned in single-cluster Running, got (%v, %v)", id, pinned, err)
			}
		}
	})

	t.Run("cross_cluster_waits_for_tombstone", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		key := []byte("0123456789abcdef0123456789abcdef")
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = key
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, nil, gcs, true)
		c.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}
		c.gang.pinCachePosTTL = gangPinCachePositiveDefaultTTL

		spec := &gang.Spec{ID: "g-cc", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-train", Size: 2, WKey: "default/mk-train"}
		store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
			WKey:          spec.WKey,
			Namespace:     spec.Namespace,
			RootKind:      spec.RootKind,
			RootName:      spec.RootName,
			Gen:           2,
			Size:          2,
			VIPCIDR:       gang.DefaultVIPCIDR,
			Complete:      true,
			UpdatedAtUnix: now.Unix(),
			Members: []gcsstore.GangStateMember{
				{Index: 0, LogicalKey: "default/mk-train", SnapshotID: "s2-0", Bucket: "zone-bkt"},
				{Index: 1, LogicalKey: "default/mk-train-1", SnapshotID: "s2-1", Bucket: "zone-bkt"},
			},
		}, key, now)
		seedResuming(t, c, spec, true, now)

		_ = reportOpen(t, c, spec.ID, 0, now)
		rec := reportOpen(t, c, spec.ID, 1, now)
		if rec.Phase != gang.PhaseRunning || !rec.ManifestTombstone || rec.ManifestDirty {
			t.Fatalf("expected Running with ManifestTombstone=true, got phase=%s tomb=%v dirty=%v", rec.Phase, rec.ManifestTombstone, rec.ManifestDirty)
		}

		// Local pin remains active (0 GCS calls) until ManifestTombstone flushes.
		for _, id := range []string{"s2-0", "s2-1"} {
			if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", id); err != nil || !pinned {
				t.Fatalf("expected %s pinned while ManifestTombstone=true, got (%v, %v)", id, pinned, err)
			}
		}
		if got := store.totalReqs.Load(); got != 0 {
			t.Fatalf("expected local ManifestTombstone pin hit without GCS scan, got %d requests", got)
		}
		// Warm the positive manifest cache so we also verify syncGangManifest invalidates it.
		if pinned, err := c.isSnapshotPinnedByGangManifest(ctx, "s2-0"); err != nil || !pinned {
			t.Fatalf("expected remote manifest to pin s2-0 before tombstone, got (%v, %v)", pinned, err)
		}

		if err := c.syncGangManifest(ctx, rec); err != nil {
			t.Fatalf("syncGangManifest: %v", err)
		}
		st, _, found, err := gcs.LoadGangState(ctx, spec.WKey)
		if err != nil || !found || st == nil || !st.Tombstone {
			t.Fatalf("expected tombstoned remote manifest, got found=%v st=%+v err=%v", found, st, err)
		}
		stored := readTestGangRecordFromShard(t, kube, spec.ID)
		if stored == nil || stored.ManifestTombstone || stored.ManifestWritten {
			t.Fatalf("expected ManifestTombstone and ManifestWritten cleared, got %+v", stored)
		}
		for _, id := range []string{"s2-0", "s2-1"} {
			if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", id); err != nil || pinned {
				t.Fatalf("expected %s unpinned after syncGangManifest tombstone, got (%v, %v)", id, pinned, err)
			}
		}
	})
}

func TestPruneFallbackSnapshotIfZeroOnResumeRespectsGangPin(t *testing.T) {
	makeFixture := func(t *testing.T, multiNode bool) (*Controller, *k8sfake.Clientset, *fake.FakeDynamicClient, *multiBucketFakeGCS, *unstructured.Unstructured, desiredMigration) {
		t.Helper()
		clearBucketEnvForTest(t)
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		store.putRaw("zone-bkt", "hibernaut/ns/default/snap-g2-0/trainer/chunk-0", []byte("g2"), now)
		store.putRaw("zone-bkt", "hibernaut/ns/default/snap-g1-0/trainer/chunk-0", []byte("g1"), now)
		store.putRaw("peer-bkt", "hibernaut/ns/default/snap-peer-sentinel/gcs-index.json", []byte("peer"), now)

		node := makeTestNode("n0", "10.116.0.0/24")
		job, pod := makeIndexedGangJobAndPod("default", "w1-gc", "uid-w1-gc", 2, 0, "uid-p0", "w1-gc-0", "n0", "10.116.0.5", false)
		pod.Annotations[annRestoreFrom] = "snap-g2-0"
		pod.Annotations["hibernaut.gke.io/restored"] = "true"
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", Ready: true}}

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":      "w1-gc",
				"namespace": "default",
				"uid":       "uid-sm-0",
				"annotations": map[string]any{
					workload.AnnotationMaxFallbackSnapshots: "0",
				},
			},
			"spec": map[string]any{
				"workloadKind":  workload.KindJob,
				"workloadName":  "w1-gc",
				"logicalKey":    "default/w1-gc",
				"containerName": "trainer",
			},
			"status": map[string]any{
				"phase":                  "Resumed",
				"lastSnapshotID":         "snap-g2-0",
				"snapshotBucket":         "zone-bkt",
				"previousSnapshotID":     "snap-g1-0",
				"previousSnapshotBucket": "zone-bkt",
				"activePod":              "w1-gc-0",
				"activePodUID":           "uid-p0",
			},
		}}
		kube := k8sfake.NewSimpleClientset(node, job, pod)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
		c := newTestGangController(t, kube, dyn, gcs, multiNode)
		c.localBucket = "primary-bkt"
		c.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}
		c.bucketsByQueue = map[string]string{"lq-gc": "zone-bkt"}
		c.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		c.asyncDeletePending = make(map[string]bool)
		dm := desiredMigration{
			Namespace:    "default",
			Name:         "w1-gc",
			WorkloadKind: workload.KindJob,
			WorkloadName: "w1-gc",
			LogicalKey:   "default/w1-gc",
		}
		return c, kube, dyn, store, sm, dm
	}

	t.Run("defers_while_pinned_then_prunes_on_running", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		now := time.Unix(1700000000, 0)
		c, _, dyn, store, sm, dm := makeFixture(t, true)
		c.asyncDeleteCtx = ctx
		logger, logMu, logEntries := newCapturingLogger()
		c.log = logger

		spec := &gang.Spec{ID: "uid-w1-gc", Namespace: "default", RootKind: workload.KindJob, RootName: "w1-gc", Size: 2}
		setGang := func(phase gang.Phase, snapID, priorID string) {
			t.Helper()
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
				rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
				rec.Phase = phase
				rec.Gen = 2
				rec.Members[0].SnapshotID = snapID
				rec.Members[0].SnapshotGen = 2
				rec.Members[0].SnapshotBucket = "zone-bkt"
				rec.Members[0].PriorSnapshotID = priorID
				return rec, true, nil
			}); err != nil {
				t.Fatalf("setGang(%s): %v", phase, err)
			}
		}
		assertIntact := func(stage string) {
			t.Helper()
			got, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "w1-gc", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("%s: get CR: %v", stage, err)
			}
			last, _, _ := unstructured.NestedString(got.Object, "status", "lastSnapshotID")
			lastBkt, _, _ := unstructured.NestedString(got.Object, "status", "snapshotBucket")
			prev, _, _ := unstructured.NestedString(got.Object, "status", "previousSnapshotID")
			prevBkt, _, _ := unstructured.NestedString(got.Object, "status", "previousSnapshotBucket")
			if last != "snap-g2-0" || lastBkt != "zone-bkt" || prev != "snap-g1-0" || prevBkt != "zone-bkt" {
				t.Fatalf("%s: expected snapshot status intact, got last=%q/%q prev=%q/%q", stage, last, lastBkt, prev, prevBkt)
			}
			if got.GetAnnotations()[annAuthorizedGC] != "" {
				t.Fatalf("%s: expected no %s annotation, got %q", stage, annAuthorizedGC, got.GetAnnotations()[annAuthorizedGC])
			}
			if q := len(c.asyncDeleteCh); q != 0 {
				t.Fatalf("%s: expected 0 deletes enqueued, got %d", stage, q)
			}
			if dels := store.deletes("zone-bkt"); len(dels) != 0 {
				t.Fatalf("%s: expected 0 GCS deletes, got %v", stage, dels)
			}
			if muts := store.nonGets("primary-bkt"); len(muts) != 0 {
				t.Fatalf("%s: expected 0 non-GET requests (no WorkloadState sync) on primary-bkt, got %v", stage, muts)
			}
		}

		// PhaseSuspended and PhaseResuming keep status intact with 0 enqueued deletes.
		for _, phase := range []gang.Phase{gang.PhaseSuspended, gang.PhaseResuming} {
			setGang(phase, "snap-g2-0", "")
			out := c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
			if last, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID"); last != "snap-g2-0" {
				t.Fatalf("%s: returned CR wiped lastSnapshotID=%q", phase, last)
			}
			assertIntact(string(phase))
		}

		// Pinned previousSnapshotID alone also defers the status wipe.
		setGang(gang.PhaseResuming, "snap-other", "snap-g1-0")
		_ = c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
		assertIntact("resuming_prev_pinned")

		// Fail-closed pin scan error in PhaseRunning also defers the status wipe.
		setGang(gang.PhaseRunning, "snap-g2-0", "")
		c.invalidateGangPinCache()
		store.setFailList("peer-bkt", http.StatusInternalServerError)
		_ = c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
		assertIntact("running_pin_error")

		var sawPinLog, sawPinErrLog bool
		logMu.Lock()
		for _, e := range *logEntries {
			if strings.Contains(e.msg, "pinned by active gang state") {
				sawPinLog = true
			}
			if strings.Contains(e.msg, "gang pin verification failed") {
				sawPinErrLog = true
			}
		}
		logMu.Unlock()
		if !sawPinLog || !sawPinErrLog {
			t.Fatalf("expected both active-pin and pin-error deferral logs, got sawPin=%v sawErr=%v", sawPinLog, sawPinErrLog)
		}

		// Once PhaseRunning and pin scan succeeds, status clears and deletes finish with 0 retries.
		store.setFailList("peer-bkt", 0)
		c.invalidateGangPinCache()
		out := c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
		for _, field := range []string{"lastSnapshotID", "snapshotBucket", "previousSnapshotID", "previousSnapshotBucket"} {
			if v, _, _ := unstructured.NestedString(out.Object, "status", field); v != "" {
				t.Fatalf("expected status.%s cleared in PhaseRunning, got %q", field, v)
			}
		}
		if q := len(c.asyncDeleteCh); q != 2 {
			t.Fatalf("expected 2 async delete tasks enqueued, got %d", q)
		}
		for i := 0; i < 2; i++ {
			task := <-c.asyncDeleteCh
			c.runAsyncDeleteTask(ctx, task)
		}
		c.asyncDeleteMu.Lock()
		retryTimers := len(c.asyncDeleteRetryTimers)
		pending := len(c.asyncDeletePending)
		queued := len(c.asyncDeleteCh)
		c.asyncDeleteMu.Unlock()
		if retryTimers != 0 || pending != 0 || queued != 0 {
			t.Fatalf("expected 0 pin-requeue retries, got retryTimers=%d pending=%d queued=%d", retryTimers, pending, queued)
		}
		for _, obj := range []string{
			"hibernaut/ns/default/snap-g2-0/trainer/chunk-0",
			"hibernaut/ns/default/snap-g1-0/trainer/chunk-0",
		} {
			if store.has("zone-bkt", obj) {
				t.Fatalf("expected %s deleted from zone-bkt", obj)
			}
		}
		if !store.has("peer-bkt", "hibernaut/ns/default/snap-peer-sentinel/gcs-index.json") {
			t.Fatal("expected peer sentinel intact")
		}
		if muts := store.nonGets("peer-bkt"); len(muts) != 0 {
			t.Fatalf("expected 0 non-GET requests on peer-bkt, got %v", muts)
		}
	})

	t.Run("single_node_zero_overhead", func(t *testing.T) {
		ctx := context.Background()
		c, kube, _, store, sm, dm := makeFixture(t, false)
		out := c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
		if last, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID"); last != "" {
			t.Fatalf("expected single-node lastSnapshotID cleared, got %q", last)
		}
		if got := store.gangListReqs.Load(); got != 0 {
			t.Fatalf("expected 0 gang manifest list requests on single-node, got %d", got)
		}
		for _, act := range kube.Actions() {
			if act.GetResource().Resource == "configmaps" {
				t.Fatalf("expected 0 ConfigMap actions on single-node, got %v", act)
			}
		}
	})
}

func TestRunGangTickOnceCleansCompletedJob(t *testing.T) {
	makeCompletedJob := func(name string, uid types.UID) *batchv1.Job {
		job, _ := makeIndexedGangJobAndPod("default", name, uid, 2, 0, "u0", name+"-0", "n0", "10.0.0.1", false)
		job.Status.Succeeded = 2
		job.Status.Conditions = []batchv1.JobCondition{{
			Type:   batchv1.JobComplete,
			Status: corev1.ConditionTrue,
		}}
		return job
	}

	t.Run("single_cluster", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		store.putRaw("zone-bkt", "hibernaut/ns/default/snap-done-0/trainer/chunk-0", []byte("x"), now)

		job := makeCompletedJob("done-job", "uid-done-sc")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, nil, gcs, true)
		c.localBucket = "primary-bkt"
		c.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}
		c.leaderElectionEnabled.Store(true)
		c.isLeader.Store(false)

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2}
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
			rec.Phase = gang.PhaseResuming
			rec.Gen = 2
			rec.Members[0].SnapshotID = "snap-done-0"
			rec.Members[0].SnapshotGen = 2
			rec.Members[0].SnapshotBucket = "zone-bkt"
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", "snap-done-0"); err != nil || !pinned {
			t.Fatalf("expected snap-done-0 pinned in PhaseResuming before cleanup, got (%v, %v)", pinned, err)
		}

		// Standby must not delete the local gang record.
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil {
			t.Fatal("expected standby to retain completed local gang record")
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "zone-bkt", "default", "snap-done-0"); err != nil || !pinned {
			t.Fatalf("expected snap-done-0 still pinned after standby tick, got (%v, %v)", pinned, err)
		}

		// Leader deletes the local gang record while the completed Job still exists.
		c.isLeader.Store(true)
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected completed Job local gang record deleted, got %+v", got)
		}
		if _, err := kube.BatchV1().Jobs("default").Get(ctx, job.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected completed Job object to remain, got %v", err)
		}
		if _, err := c.deleteSnapshotAcrossBucketsWithNS(ctx, "default", "snap-done-0", "zone-bkt"); err != nil {
			t.Fatalf("deleteSnapshotAcrossBucketsWithNS: %v", err)
		}
		if store.has("zone-bkt", "hibernaut/ns/default/snap-done-0/trainer/chunk-0") {
			t.Fatal("expected snapshot deleted from zone-bkt after completion")
		}
	})

	t.Run("cross_cluster_tombstones_before_delete", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		key := []byte("0123456789abcdef0123456789abcdef")
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = key

		job := makeCompletedJob("mk-done", "uid-done-cc")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, nil, gcs, true)
		c.leaderElectionEnabled.Store(true)
		c.isLeader.Store(false)

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: "default/mk-done"}
		store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
			WKey:          spec.WKey,
			Namespace:     spec.Namespace,
			RootKind:      spec.RootKind,
			RootName:      spec.RootName,
			Gen:           2,
			Size:          2,
			VIPCIDR:       gang.DefaultVIPCIDR,
			Complete:      true,
			UpdatedAtUnix: now.Unix(),
			Members: []gcsstore.GangStateMember{
				{Index: 0, LogicalKey: "default/mk-done", SnapshotID: "snap-mk-0", Bucket: "primary-bkt"},
				{Index: 1, LogicalKey: "default/mk-done-1", SnapshotID: "snap-mk-1", Bucket: "primary-bkt"},
			},
		}, key, now)
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now.Add(-48*time.Hour))
			rec.Phase = gang.PhaseResuming
			rec.Gen = 2
			rec.ManifestWritten = true
			rec.ManifestGen = 2
			rec.ManifestDirty = true
			rec.Members[0].LogicalKey = "default/mk-done"
			rec.Members[0].SnapshotID = "snap-mk-0"
			rec.Members[0].SnapshotGen = 2
			rec.Members[0].SnapshotBucket = "primary-bkt"
			rec.Members[1].LogicalKey = "default/mk-done-1"
			rec.Members[1].SnapshotID = "snap-mk-1"
			rec.Members[1].SnapshotGen = 2
			rec.Members[1].SnapshotBucket = "primary-bkt"
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}

		// Standby waits for leader to mark ManifestTombstone without writing a dirty manifest.
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil || got.ManifestTombstone || !got.ManifestWritten {
			t.Fatalf("expected standby to leave record unchanged, got %+v", got)
		}
		if muts := store.nonGets("primary-bkt"); len(muts) != 0 {
			t.Fatalf("expected standby not to write manifest before tombstone flag, got %v", muts)
		}

		// Leader marks ManifestTombstone=true, ManifestDirty=false; if GCS upload fails,
		// the local record stays present and pinned.
		c.isLeader.Store(true)
		store.setFailUpload("primary-bkt", http.StatusInternalServerError)
		c.runGangTickOnce(ctx)
		got := readTestGangRecordFromShard(t, kube, spec.ID)
		if got == nil || !got.ManifestTombstone || got.ManifestDirty || !got.ManifestWritten || got.UpdatedAtUnix != now.Unix() {
			t.Fatalf("expected local record retained with ManifestTombstone=true on sync error, got %+v", got)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-mk-0"); err != nil || !pinned {
			t.Fatalf("expected snap-mk-0 pinned while tombstone deferred, got (%v, %v)", pinned, err)
		}
		st, _, found, err := gcs.LoadGangState(ctx, spec.WKey)
		if err != nil || !found || st.Tombstone {
			t.Fatalf("expected remote manifest not yet tombstoned after upload 500, got found=%v st=%+v err=%v", found, st, err)
		}

		// Once GCS recovers, standby still must not flush syncGangManifest on rootCompleted.
		store.setFailUpload("primary-bkt", 0)
		c.isLeader.Store(false)
		mutsBeforeStandby := len(store.nonGets("primary-bkt"))
		c.runGangTickOnce(ctx)
		if gotMuts := len(store.nonGets("primary-bkt")); gotMuts != mutsBeforeStandby {
			t.Fatalf("expected standby not to flush ManifestTombstone, nonGets %d -> %d", mutsBeforeStandby, gotMuts)
		}
		if got = readTestGangRecordFromShard(t, kube, spec.ID); got == nil || !got.ManifestTombstone {
			t.Fatalf("expected standby to keep ManifestTombstone=true, got %+v", got)
		}

		// Leader flush tick tombstones the remote manifest BEFORE deleting the local record.
		c.isLeader.Store(true)
		c.runGangTickOnce(ctx)
		st, _, found, err = gcs.LoadGangState(ctx, spec.WKey)
		if err != nil || !found || !st.Tombstone {
			t.Fatalf("expected remote manifest tombstoned on flush tick, got found=%v st=%+v err=%v", found, st, err)
		}
		got = readTestGangRecordFromShard(t, kube, spec.ID)
		if got == nil || got.ManifestTombstone || got.ManifestDirty || got.ManifestWritten {
			t.Fatalf("expected local record still present with cleared manifest flags after flush tick, got %+v", got)
		}

		// Next tick deletes the local gang record while the completed Job and tombstone remain.
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected local record deleted after tombstone flushed, got %+v", got)
		}
		if _, err := kube.BatchV1().Jobs("default").Get(ctx, job.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected completed Job object to remain, got %v", err)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-mk-0"); err != nil || pinned {
			t.Fatalf("expected snap-mk-0 unpinned after tombstone and cleanup, got (%v, %v)", pinned, err)
		}
	})

	t.Run("cross_cluster_tombstone_retention_bound", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		curNow := time.Unix(1700000000, 0)
		key := []byte("0123456789abcdef0123456789abcdef")
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = key

		job := makeCompletedJob("mk-exp", "uid-done-exp")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, nil, gcs, true)
		c.nowFn = func() time.Time { return curNow }
		logger, logMu, logEntries := newCapturingLogger()
		c.log = logger
		retention := c.effectiveGangUnclaimedTTL()

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: "default/mk-exp"}
		expState := gcsstore.GangState{
			WKey:           spec.WKey,
			Namespace:      spec.Namespace,
			RootKind:       spec.RootKind,
			RootName:       spec.RootName,
			CreatorRootUID: string(spec.ID),
			Gen:            2,
			Size:           2,
			VIPCIDR:        gang.DefaultVIPCIDR,
			Complete:       true,
			UpdatedAtUnix:  curNow.Unix(),
			Members:        []gcsstore.GangStateMember{{Index: 0, LogicalKey: "default/mk-exp", SnapshotID: "snap-exp-0", Bucket: "primary-bkt"}},
		}
		store.putSignedManifest(t, gcs, "primary-bkt", expState, key, curNow)
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, curNow)
			rec.Phase = gang.PhaseRunning
			rec.Gen = 2
			rec.ManifestWritten = true
			rec.ManifestGen = 2
			rec.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(expState)
			rec.ManifestTombstone = true
			rec.UpdatedAtUnix = curNow.Unix()
			rec.Members[0].SnapshotID = "snap-exp-0"
			rec.Members[0].SnapshotGen = 2
			rec.Members[0].SnapshotBucket = "primary-bkt"
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}

		store.setFailUpload("primary-bkt", http.StatusForbidden)
		// Just before retention expires, leader retries sync and retains the record.
		curNow = time.Unix(1700000000, 0).Add(retention - time.Second)
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil || !got.ManifestTombstone {
			t.Fatalf("expected record retained before retention expiry, got %+v", got)
		}
		mutsBeforeExpiry := len(store.nonGets("primary-bkt"))
		if mutsBeforeExpiry == 0 {
			t.Fatal("expected syncGangManifest retry before retention expiry")
		}

		// At expiry, a concurrent refresh of UpdatedAtUnix observed inside the delete CAS
		// must prevent deletion.
		curNow = time.Unix(1700000000, 0).Add(retention)
		var getCount atomic.Int32
		cmGVR := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		kube.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga, ok := action.(k8stesting.GetAction)
			// Skip the initial bare-test shard scan Get (1) and inject on the delete CAS Get (2).
			if !ok || ga.GetName() != gang.ShardName(spec.ID) || getCount.Add(1) != 2 {
				return false, nil, nil
			}
			obj, err := kube.Tracker().Get(cmGVR, ga.GetNamespace(), ga.GetName())
			if err != nil {
				return true, nil, err
			}
			cm := obj.(*corev1.ConfigMap).DeepCopy()
			rec, err := decodeGangRecord(cm.Data[string(spec.ID)], string(spec.ID))
			if err != nil {
				return true, nil, err
			}
			rec.UpdatedAtUnix = curNow.Unix()
			raw, err := marshalGangRecord(rec, string(spec.ID))
			if err != nil {
				return true, nil, err
			}
			cm.Data[string(spec.ID)] = string(raw)
			return true, cm, nil
		})
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil {
			t.Fatal("expected delete CAS to preserve record when UpdatedAtUnix refreshed concurrently")
		}

		// Without refresh, leader deletes the expired record without retrying upload,
		// logs a warning, and invalidates the pin cache.
		c.gang.pinCacheMu.Lock()
		genBefore := c.gang.pinCacheGen
		c.gang.pinCacheMu.Unlock()
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected expired completed gang record deleted, got %+v", got)
		}
		if gotMuts := len(store.nonGets("primary-bkt")); gotMuts != mutsBeforeExpiry {
			t.Fatalf("expected no upload retry after retention expiry, nonGets %d -> %d", mutsBeforeExpiry, gotMuts)
		}
		c.gang.pinCacheMu.Lock()
		genAfter := c.gang.pinCacheGen
		c.gang.pinCacheMu.Unlock()
		if genAfter <= genBefore {
			t.Fatalf("expected pin cache invalidated on cross-cluster delete, gen %d -> %d", genBefore, genAfter)
		}
		sawWarn := false
		logMu.Lock()
		for _, e := range *logEntries {
			if strings.Contains(e.msg, "WARNING: Deleting completed gang record after manifest tombstone retry exceeded retention") {
				sawWarn = true
			}
		}
		logMu.Unlock()
		if !sawWarn {
			t.Fatal("expected warning log when deleting expired unflushed tombstone record")
		}
		localRefs, err := c.collectLocalGangSnapshotRefs(ctx)
		if err != nil || localRefs.ids["snap-exp-0"] {
			t.Fatalf("expected local pin dropped after expiry delete, got refs=%+v err=%v", localRefs, err)
		}
	})

	t.Run("cross_cluster_empty_wkey_deletes_without_flush", func(t *testing.T) {
		for _, wkey := range []string{"", "   "} {
			clearBucketEnvForTest(t)
			ctx := context.Background()
			now := time.Unix(1700000000, 0)
			store := newMultiBucketFakeGCS()
			srv := store.startServer(t)
			gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
			job := makeCompletedJob("mk-nowkey", "uid-done-nowkey")
			kube := k8sfake.NewSimpleClientset(job)
			c := newTestGangController(t, kube, nil, gcs, true)
			c.leaderElectionEnabled.Store(true)
			c.isLeader.Store(false)

			spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: wkey}
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
				rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
				rec.Phase = gang.PhaseRunning
				rec.Gen = 2
				rec.WKey = wkey
				rec.ManifestWritten = true
				rec.ManifestGen = 2
				rec.ManifestDirty = true
				rec.ManifestTombstone = true
				return rec, true, nil
			}); err != nil {
				t.Fatalf("seed record (wkey=%q): %v", wkey, err)
			}

			c.runGangTickOnce(ctx)
			if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil {
				t.Fatalf("wkey=%q: expected standby to retain record", wkey)
			}
			c.isLeader.Store(true)
			c.runGangTickOnce(ctx)
			if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
				t.Fatalf("wkey=%q: expected leader to delete record without manifest flush, got %+v", wkey, got)
			}
			if muts := store.nonGets("primary-bkt"); len(muts) != 0 {
				t.Fatalf("wkey=%q: expected 0 GCS writes, got %v", wkey, muts)
			}
		}
	})

	t.Run("cross_cluster_dirty_without_written_never_uploads_live_manifest", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
		job := makeCompletedJob("mk-dirty", "uid-done-dirty")
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, nil, gcs, true)

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: "default/mk-dirty"}
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
			rec.Phase = gang.PhaseSuspended
			rec.Gen = 2
			rec.ManifestWritten = false
			rec.ManifestDirty = true
			rec.ManifestTombstone = false
			return rec, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}

		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected record deleted after clearing ManifestDirty, got %+v", got)
		}
		if muts := store.nonGets("primary-bkt"); len(muts) != 0 {
			t.Fatalf("expected 0 GCS writes (no live manifest upload), got %v", muts)
		}
		if _, _, found, err := gcs.LoadGangState(ctx, spec.WKey); err != nil || found {
			t.Fatalf("expected no remote manifest uploaded, got found=%v err=%v", found, err)
		}
	})
}

func TestShouldRetainDeletedCrossClusterGangManifestTombstone(t *testing.T) {
	now := time.Unix(1700000000, 0)
	retention := time.Hour
	rec := &gang.Record{
		CrossCluster:      true,
		Phase:             gang.PhaseRunning,
		ManifestWritten:   true,
		ManifestTombstone: true,
		UpdatedAtUnix:     now.Unix(),
	}
	if !shouldRetainDeletedCrossClusterGang(rec, now, retention) {
		t.Fatal("expected deleted cross-cluster Running record retained while ManifestTombstone=true")
	}
	if !shouldRetainDeletedCrossClusterGang(rec, now.Add(retention-time.Second), retention) {
		t.Fatal("expected record retained just before suspendedRetention expires")
	}
	if shouldRetainDeletedCrossClusterGang(rec, now.Add(retention), retention) {
		t.Fatal("expected record dropped once suspendedRetention expires")
	}
	if shouldRetainDeletedCrossClusterGang(rec, now.Add(2*retention), retention) {
		t.Fatal("expected record dropped past suspendedRetention")
	}

	// Zero retention falls back to DefaultSuspendedRetention.
	if !shouldRetainDeletedCrossClusterGang(rec, now.Add(gang.DefaultSuspendedRetention-time.Second), 0) {
		t.Fatal("expected default suspendedRetention to retain before 24h")
	}
	if shouldRetainDeletedCrossClusterGang(rec, now.Add(gang.DefaultSuspendedRetention), 0) {
		t.Fatal("expected default suspendedRetention to drop at 24h")
	}

	// Unset UpdatedAtUnix retains, matching PhaseSuspended convention.
	noTS := rec.Clone()
	noTS.UpdatedAtUnix = 0
	if !shouldRetainDeletedCrossClusterGang(noTS, now.Add(2*retention), retention) {
		t.Fatal("expected record with unset UpdatedAtUnix retained while ManifestTombstone=true")
	}

	// Clearing ManifestTombstone or CrossCluster drops the record immediately.
	cleared := rec.Clone()
	cleared.ManifestTombstone = false
	if shouldRetainDeletedCrossClusterGang(cleared, now, retention) {
		t.Fatal("expected record dropped once ManifestTombstone clears")
	}
	local := rec.Clone()
	local.CrossCluster = false
	if shouldRetainDeletedCrossClusterGang(local, now, retention) {
		t.Fatal("expected single-cluster record not retained")
	}

	// End-to-end: deleted cross-cluster root in PhaseRunning with ManifestTombstone=true
	// flushes its tombstone on tick 1 and is deleted on tick 2.
	clearBucketEnvForTest(t)
	ctx := context.Background()
	key := []byte("0123456789abcdef0123456789abcdef")
	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, true)

	spec := &gang.Spec{ID: "uid-del-cc", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-del", Size: 2, WKey: "default/mk-del"}
	delState := gcsstore.GangState{
		WKey:           spec.WKey,
		Namespace:      spec.Namespace,
		RootKind:       spec.RootKind,
		RootName:       spec.RootName,
		CreatorRootUID: string(spec.ID),
		Gen:            2,
		Size:           2,
		VIPCIDR:        gang.DefaultVIPCIDR,
		Complete:       true,
		UpdatedAtUnix:  now.Unix(),
		Members: []gcsstore.GangStateMember{
			{Index: 0, LogicalKey: "default/mk-del", SnapshotID: "snap-del-0", Bucket: "primary-bkt"},
			{Index: 1, LogicalKey: "default/mk-del-1", SnapshotID: "snap-del-1", Bucket: "primary-bkt"},
		},
	}
	store.putSignedManifest(t, gcs, "primary-bkt", delState, key, now)
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
		r.Phase = gang.PhaseRunning
		r.Gen = 2
		r.ManifestWritten = true
		r.ManifestGen = 2
		r.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(delState)
		r.ManifestTombstone = true
		return r, true, nil
	}); err != nil {
		t.Fatalf("seed deleted-root record: %v", err)
	}

	c.runGangTickOnce(ctx)
	st, _, found, err := gcs.LoadGangState(ctx, spec.WKey)
	if err != nil || !found || !st.Tombstone {
		t.Fatalf("expected tombstone flushed on tick 1 for deleted root, got found=%v st=%+v err=%v", found, st, err)
	}
	if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil || got.ManifestTombstone {
		t.Fatalf("expected local record retained with ManifestTombstone cleared after tick 1, got %+v", got)
	}

	c.runGangTickOnce(ctx)
	if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
		t.Fatalf("expected local record deleted on tick 2 after tombstone cleared, got %+v", got)
	}

	t.Run("aborting_past_grace_with_upload_500", func(t *testing.T) {
		clearBucketEnvForTest(t)
		curNow := time.Unix(1700000000, 0)
		abStore := newMultiBucketFakeGCS()
		abSrv := abStore.startServer(t)
		abGCS := newTestGCSClientForController(t, abSrv.URL, "primary-bkt")
		abGCS.ManifestHMACKey = key
		abKube := k8sfake.NewSimpleClientset()
		abCtrl := newTestGangController(t, abKube, nil, abGCS, true)
		abCtrl.nowFn = func() time.Time { return curNow }

		abSpec := &gang.Spec{ID: "uid-del-abort", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-abort", Size: 2, WKey: "default/mk-abort"}
		abState := gcsstore.GangState{
			WKey:           abSpec.WKey,
			Namespace:      abSpec.Namespace,
			RootKind:       abSpec.RootKind,
			RootName:       abSpec.RootName,
			CreatorRootUID: string(abSpec.ID),
			Gen:            2,
			Size:           2,
			VIPCIDR:        gang.DefaultVIPCIDR,
			Complete:       true,
			UpdatedAtUnix:  curNow.Unix(),
			Members:        []gcsstore.GangStateMember{{Index: 0, LogicalKey: "default/mk-abort", SnapshotID: "snap-ab-0", Bucket: "primary-bkt"}},
		}
		abStore.putSignedManifest(t, abGCS, "primary-bkt", abState, key, curNow)
		if _, _, err := abCtrl.mutateGangRecord(ctx, abSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(abSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, curNow)
			r.Phase = gang.PhaseAborting
			r.Gen = 2
			r.AbortDeadlineUnix = curNow.Add(gang.DefaultAbortGrace).Unix()
			r.ManifestWritten = true
			r.ManifestGen = 2
			r.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(abState)
			r.ManifestTombstone = true
			return r, true, nil
		}); err != nil {
			t.Fatalf("seed aborting record: %v", err)
		}

		// GCS fails past DefaultAbortGrace: resetToForming runs, yet pending gen-2 tombstone survives.
		abStore.setFailUpload("primary-bkt", http.StatusInternalServerError)
		curNow = curNow.Add(gang.DefaultAbortGrace + 5*time.Second)
		abCtrl.runGangTickOnce(ctx)
		got := readTestGangRecordFromShard(t, abKube, abSpec.ID)
		if got == nil || got.Phase != gang.PhaseForming || got.Gen != 3 || !got.ManifestTombstone || !got.ManifestWritten || got.ManifestGen != 2 || got.ManifestDirty {
			t.Fatalf("expected Forming gen=3 with preserved gen-2 tombstone, got %+v", got)
		}

		// Another tick while GCS is still down keeps retaining the deleted-root record.
		curNow = curNow.Add(time.Second)
		abCtrl.runGangTickOnce(ctx)
		if got = readTestGangRecordFromShard(t, abKube, abSpec.ID); got == nil || !got.ManifestTombstone || got.ManifestGen != 2 {
			t.Fatalf("expected record retained on subsequent failed tick, got %+v", got)
		}

		// Once GCS recovers, gen-2 manifest is tombstoned and local record deletes on next tick.
		abStore.setFailUpload("primary-bkt", 0)
		abCtrl.runGangTickOnce(ctx)
		abSt, _, abFound, err := abGCS.LoadGangState(ctx, abSpec.WKey)
		if err != nil || !abFound || !abSt.Tombstone || abSt.Gen != 2 {
			t.Fatalf("expected gen-2 manifest tombstoned after recovery, got found=%v st=%+v err=%v", abFound, abSt, err)
		}
		if got = readTestGangRecordFromShard(t, abKube, abSpec.ID); got == nil || got.ManifestTombstone || got.ManifestWritten || got.ManifestDirty {
			t.Fatalf("expected manifest flags cleared after flush, got %+v", got)
		}
		abCtrl.runGangTickOnce(ctx)
		if got = readTestGangRecordFromShard(t, abKube, abSpec.ID); got != nil {
			t.Fatalf("expected deleted-root record removed after flush, got %+v", got)
		}
	})

	t.Run("running_to_quiescing_rollback_preserves_tombstone", func(t *testing.T) {
		clearBucketEnvForTest(t)
		curNow := time.Unix(1700000000, 0)
		rqStore := newMultiBucketFakeGCS()
		rqSrv := rqStore.startServer(t)
		rqGCS := newTestGCSClientForController(t, rqSrv.URL, "primary-bkt")
		rqGCS.ManifestHMACKey = key
		job, _ := makeIndexedGangJobAndPod("default", "mk-rq", "uid-mk-rq", 2, 0, "u0", "mk-rq-0", "n0", "10.0.0.1", false)
		rqKube := k8sfake.NewSimpleClientset(job)
		rqCtrl := newTestGangController(t, rqKube, nil, rqGCS, true)
		rqCtrl.nowFn = func() time.Time { return curNow }

		rqSpec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: "default/mk-rq", SurvivorHold: true}
		rqState := gcsstore.GangState{
			WKey:           rqSpec.WKey,
			Namespace:      rqSpec.Namespace,
			RootKind:       rqSpec.RootKind,
			RootName:       rqSpec.RootName,
			CreatorRootUID: string(rqSpec.ID),
			Gen:            2,
			Size:           2,
			VIPCIDR:        gang.DefaultVIPCIDR,
			Complete:       true,
			UpdatedAtUnix:  curNow.Unix(),
			Members:        []gcsstore.GangStateMember{{Index: 0, LogicalKey: "default/mk-rq", SnapshotID: "s2-0", Bucket: "primary-bkt"}},
		}
		rqStore.putSignedManifest(t, rqGCS, "primary-bkt", rqState, key, curNow)
		seeded, _, err := rqCtrl.mutateGangRecord(ctx, rqSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(rqSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, curNow)
			r.Phase = gang.PhaseRunning
			r.Gen = 2
			r.ManifestWritten = true
			r.ManifestGen = 2
			r.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(rqState)
			r.ManifestTombstone = true
			for i := 0; i < 2; i++ {
				r.Members[i].PodUID = "u" + strconv.Itoa(i)
				r.Members[i].PodIP = "10.0.0." + strconv.Itoa(i+1)
				r.Members[i].State = gang.MemberReady
				r.Members[i].SnapshotID = "s2-" + strconv.Itoa(i)
				r.Members[i].SnapshotGen = 2
				r.Members[i].SnapshotBucket = "primary-bkt"
			}
			ok, _ := gang.Advance(r, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 2, Reason: "preempt"}, curNow)
			if !ok {
				return nil, false, errors.New("cut request rejected")
			}
			return r, true, nil
		})
		if err != nil || seeded.Phase != gang.PhaseQuiescing || seeded.Gen != 3 {
			t.Fatalf("seed quiescing record: rec=%+v err=%v", seeded, err)
		}

		rqStore.setFailUpload("primary-bkt", http.StatusInternalServerError)
		curNow = time.Unix(seeded.AlignDeadlineUnix, 0)
		rqCtrl.runGangTickOnce(ctx)
		got := readTestGangRecordFromShard(t, rqKube, rqSpec.ID)
		if got == nil || got.Phase != gang.PhaseRunning || got.Gen != 3 || !got.ManifestTombstone || !got.ManifestWritten || got.ManifestGen != 2 {
			t.Fatalf("expected rollback to Running preserving gen-2 tombstone, got %+v", got)
		}
		localRefs, err := rqCtrl.collectLocalGangSnapshotRefs(ctx)
		if err != nil || !localRefs.ids["s2-0"] {
			t.Fatalf("expected s2-0 locally pinned while gen-2 tombstone pending, got refs=%+v err=%v", localRefs, err)
		}

		rqStore.setFailUpload("primary-bkt", 0)
		rqCtrl.runGangTickOnce(ctx)
		rqSt, _, rqFound, err := rqGCS.LoadGangState(ctx, rqSpec.WKey)
		if err != nil || !rqFound || !rqSt.Tombstone || rqSt.Gen != 2 {
			t.Fatalf("expected gen-2 manifest tombstoned after rollback recovery, got found=%v st=%+v err=%v", rqFound, rqSt, err)
		}
		if got = readTestGangRecordFromShard(t, rqKube, rqSpec.ID); got == nil || got.ManifestTombstone || got.ManifestWritten || got.ManifestDirty {
			t.Fatalf("expected manifest flags cleared, got %+v", got)
		}
	})

	t.Run("deleted_tombstoning_skips_commit_adoption", func(t *testing.T) {
		clearBucketEnvForTest(t)
		curNow := time.Unix(1700000000, 0)
		caStore := newMultiBucketFakeGCS()
		caSrv := caStore.startServer(t)
		caGCS := newTestGCSClientForController(t, caSrv.URL, "primary-bkt")
		caGCS.ManifestHMACKey = key
		caKube := k8sfake.NewSimpleClientset()
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "mk-ca", "namespace": "default", "uid": "uid-sm-ca"},
			"status": map[string]any{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-late-0",
				"snapshotBucket":        "primary-bkt",
				"lastSnapshotCreatedAt": curNow.UTC().Format(time.RFC3339),
				"activePodUID":          "u0",
			},
		}}
		caDyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
		caCtrl := newTestGangController(t, caKube, caDyn, caGCS, true)
		caCtrl.nowFn = func() time.Time { return curNow }

		caSpec := &gang.Spec{ID: "uid-del-ca", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-ca", Size: 2, WKey: "default/mk-ca"}
		caStore.putSignedManifest(t, caGCS, "primary-bkt", gcsstore.GangState{
			WKey: caSpec.WKey, Namespace: "default", RootKind: workload.KindJob, RootName: "mk-ca",
			CreatorRootUID: string(caSpec.ID),
			Gen:            2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, UpdatedAtUnix: curNow.Unix(),
		}, key, curNow)
		if _, _, err := caCtrl.mutateGangRecord(ctx, caSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(caSpec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "", true, curNow)
			r.Phase = gang.PhaseCutting
			r.CutMode = gang.ModeFullGang
			r.Gen = 2
			r.CutStartedAtUnix = curNow.Unix()
			r.CutDeadlineUnix = curNow.Add(5 * time.Minute).Unix()
			r.ManifestWritten = true
			r.ManifestGen = 2
			r.ManifestTombstone = true
			r.Members[0].Victim = true
			r.Members[0].PodUID = "u0"
			r.Members[0].HibernautName = "mk-ca"
			r.Members[0].State = gang.MemberPlugged
			return r, true, nil
		}); err != nil {
			t.Fatalf("seed cutting tombstoning record: %v", err)
		}

		caStore.setFailUpload("primary-bkt", http.StatusInternalServerError)
		caDyn.ClearActions()
		caCtrl.runGangTickOnce(ctx)
		for _, act := range caDyn.Actions() {
			if act.GetResource().Resource == "hibernauts" {
				t.Fatalf("expected reconcileCommittedSnapshots skipped (0 hibernauts actions), got %v", act)
			}
		}
		got := readTestGangRecordFromShard(t, caKube, caSpec.ID)
		if got == nil || got.Members[0].State != gang.MemberPlugged || got.Members[0].SnapshotID != "" || !got.ManifestTombstone || got.ManifestDirty {
			t.Fatalf("expected no commit adopted and tombstone intact, got %+v", got)
		}
	})

	t.Run("root_missing_delete_cas_rechecks_retention", func(t *testing.T) {
		clearBucketEnvForTest(t)
		curNow := time.Unix(1700000000, 0)
		rmKube := k8sfake.NewSimpleClientset()
		rmCtrl := newTestGangController(t, rmKube, nil, nil, true)
		rmCtrl.nowFn = func() time.Time { return curNow }

		rmSpec := &gang.Spec{ID: "uid-rm-cas", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-rm", Size: 2, WKey: "default/mk-rm"}
		if _, _, err := rmCtrl.mutateGangRecord(ctx, rmSpec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(rmSpec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, curNow)
			r.Phase = gang.PhaseResuming
			r.Gen = 2
			r.ManifestWritten = true
			r.ManifestGen = 2
			return r, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}

		var rmGetCount atomic.Int32
		cmGVR := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
		rmKube.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga, ok := action.(k8stesting.GetAction)
			// Skip the initial bare-test shard scan Get (1) and inject on the delete CAS Get (2).
			if !ok || ga.GetName() != gang.ShardName(rmSpec.ID) || rmGetCount.Add(1) != 2 {
				return false, nil, nil
			}
			obj, err := rmKube.Tracker().Get(cmGVR, ga.GetNamespace(), ga.GetName())
			if err != nil {
				return true, nil, err
			}
			cm := obj.(*corev1.ConfigMap).DeepCopy()
			r, err := decodeGangRecord(cm.Data[string(rmSpec.ID)], string(rmSpec.ID))
			if err != nil {
				return true, nil, err
			}
			r.Phase = gang.PhaseRunning
			r.ManifestTombstone = true
			r.UpdatedAtUnix = curNow.Unix()
			raw, err := marshalGangRecord(r, string(rmSpec.ID))
			if err != nil {
				return true, nil, err
			}
			cm.Data[string(rmSpec.ID)] = string(raw)
			if err := rmKube.Tracker().Update(cmGVR, cm, ga.GetNamespace()); err != nil {
				return true, nil, err
			}
			return true, cm, nil
		})

		rmCtrl.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, rmKube, rmSpec.ID); got == nil || !got.ManifestTombstone {
			t.Fatalf("expected rootMissing delete CAS to keep concurrently tombstoned record, got %+v", got)
		}
	})
}

func TestSyncGangManifestTombstoneCASGenGuard(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	key := []byte("0123456789abcdef0123456789abcdef")
	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, true)

	spec := &gang.Spec{ID: "uid-cas-gen", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-cas", Size: 2, WKey: "default/mk-cas"}
	store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
		WKey: spec.WKey, Namespace: "default", RootKind: workload.KindJob, RootName: "mk-cas",
		Gen: 2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: true, UpdatedAtUnix: now.Unix(),
	}, key, now)

	// Stale gen-2 syncGangManifest must not clear a newer gen-3 tombstone in the shard.
	if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
		r.Phase = gang.PhaseRunning
		r.Gen = 3
		r.ManifestWritten = true
		r.ManifestGen = 3
		r.ManifestDirty = true
		r.ManifestTombstone = true
		return r, true, nil
	}); err != nil {
		t.Fatalf("seed gen-3 record: %v", err)
	}
	stale := readTestGangRecordFromShard(t, kube, spec.ID).Clone()
	stale.Gen = 2
	stale.ManifestGen = 2
	if err := c.syncGangManifest(ctx, stale); err != nil {
		t.Fatalf("syncGangManifest(stale): %v", err)
	}
	got := readTestGangRecordFromShard(t, kube, spec.ID)
	if got == nil || !got.ManifestTombstone || !got.ManifestWritten || !got.ManifestDirty || got.ManifestGen != 3 {
		t.Fatalf("expected stale gen-2 flush to leave gen-3 flags intact, got %+v", got)
	}

	// Matching gen-3 flush clears ManifestTombstone, ManifestWritten, AND ManifestDirty.
	store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
		WKey: spec.WKey, Namespace: "default", RootKind: workload.KindJob, RootName: "mk-cas",
		Gen: 3, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: true, UpdatedAtUnix: now.Unix(),
	}, key, now)
	if err := c.syncGangManifest(ctx, got); err != nil {
		t.Fatalf("syncGangManifest(gen-3): %v", err)
	}
	got = readTestGangRecordFromShard(t, kube, spec.ID)
	if got == nil || got.ManifestTombstone || got.ManifestWritten || got.ManifestDirty {
		t.Fatalf("expected matching gen-3 flush to clear tombstone, written, and dirty, got %+v", got)
	}
}

func TestStorageGCPositiveGangPinHandling(t *testing.T) {
	t.Run("direct_garbageCollectHibernautStorage_enqueues_retry", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			phase      gang.Phase
			tombstone  bool
			wantPinned bool
		}{
			{name: "running_clean", phase: gang.PhaseRunning, wantPinned: false},
			{name: "resuming", phase: gang.PhaseResuming, wantPinned: true},
			{name: "running_tombstone_pending", phase: gang.PhaseRunning, tombstone: true, wantPinned: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				clearBucketEnvForTest(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				now := time.Unix(1700000000, 0)
				store := newMultiBucketFakeGCS()
				srv := store.startServer(t)
				gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
				objKey := "hibernaut/ns/default/snap-gc-0/trainer/chunk-0"
				store.putRaw("primary-bkt", objKey, []byte("data"), now)

				kube := k8sfake.NewSimpleClientset()
				c := newTestGangController(t, kube, nil, gcs, true)
				c.localBucket = "primary-bkt"
				c.asyncDeleteCtx = ctx
				c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
				c.asyncDeletePending = make(map[string]bool)

				spec := &gang.Spec{ID: "uid-gc", Namespace: "default", RootKind: workload.KindJob, RootName: "gc-job", Size: 2}
				if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
					r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", tc.tombstone, now)
					r.Phase = tc.phase
					r.Gen = 2
					r.ManifestWritten = tc.tombstone
					r.ManifestTombstone = tc.tombstone
					r.Members[0].SnapshotID = "snap-gc-0"
					r.Members[0].SnapshotGen = 2
					r.Members[0].SnapshotBucket = "primary-bkt"
					return r, true, nil
				}); err != nil {
					t.Fatalf("seed record: %v", err)
				}

				if tc.wantPinned {
					st, pinnedSkipped, err := c.deleteSnapshotInOwnedBucketsWithPinStatus(ctx, "default", "snap-gc-0", []string{"primary-bkt"})
					if err != nil || !pinnedSkipped || st.DeletedObjects != 0 {
						t.Fatalf("expected pinnedSkipped=true err=nil, got stats=%+v pinned=%v err=%v", st, pinnedSkipped, err)
					}
				}

				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]any{"name": "gc-job", "namespace": "default", "uid": "uid-sm"},
					"status":     map[string]any{"lastSnapshotID": "snap-gc-0", "snapshotBucket": "primary-bkt"},
				}}
				deleted, _, err := c.garbageCollectHibernautStorage(ctx, gcs, sm, "default/gc-job", true)
				if err != nil {
					t.Fatalf("garbageCollectHibernautStorage err=%v", err)
				}
				if !tc.wantPinned {
					if deleted != 1 || len(c.asyncDeleteCh) != 0 || store.has("primary-bkt", objKey) {
						t.Fatalf("expected immediate delete, got deleted=%d queued=%d present=%v", deleted, len(c.asyncDeleteCh), store.has("primary-bkt", objKey))
					}
					return
				}
				if deleted != 0 || len(c.asyncDeleteCh) != 1 || !store.has("primary-bkt", objKey) {
					t.Fatalf("expected 1 deferred task and intact object, got deleted=%d queued=%d present=%v", deleted, len(c.asyncDeleteCh), store.has("primary-bkt", objKey))
				}

				// Clear the pin, then run the queued async delete task.
				if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
					return nil, true, nil
				}); err != nil {
					t.Fatalf("delete gang record: %v", err)
				}
				task := <-c.asyncDeleteCh
				c.runAsyncDeleteTask(ctx, task)
				if store.has("primary-bkt", objKey) {
					t.Fatal("expected snapshot deleted once pin cleared")
				}
				c.asyncDeleteMu.Lock()
				timers := len(c.asyncDeleteRetryTimers)
				c.asyncDeleteMu.Unlock()
				if timers != 0 {
					t.Fatalf("expected 0 retry timers after deletion, got %d", timers)
				}
			})
		}
	})

	t.Run("finalizer_gc_unblocks_and_enqueues_retry", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		now := time.Unix(1700000000, 0)
		key := []byte("0123456789abcdef0123456789abcdef")
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = key
		objKey := "hibernaut/ns/default/snap-fin-0/trainer/chunk-0"
		store.putRaw("primary-bkt", objKey, []byte("fin"), now)
		store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
			WKey: "default/fin-job", Namespace: "default", RootKind: workload.KindJob, RootName: "fin-job",
			Gen: 2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: true, UpdatedAtUnix: now.Unix(),
			Claim:   &gcsstore.GangStateClaim{ClusterID: "peer-cluster", ClaimExpiresUnix: now.Add(time.Hour).Unix()},
			Members: []gcsstore.GangStateMember{{Index: 0, LogicalKey: "default/fin-job", SnapshotID: "snap-fin-0", Bucket: "primary-bkt"}},
		}, key, now)

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":              "fin-job",
				"namespace":         "default",
				"uid":               "uid-fin-sm",
				"deletionTimestamp": now.UTC().Format(time.RFC3339),
				"finalizers":        []any{gcFinalizer},
			},
			"spec": map[string]any{
				"workloadKind":  workload.KindJob,
				"workloadName":  "fin-job",
				"logicalKey":    "default/fin-job",
				"containerName": "trainer",
			},
			"status": map[string]any{
				"phase":          "Completed",
				"lastSnapshotID": "snap-fin-0",
				"snapshotBucket": "primary-bkt",
			},
		}}
		kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.localBucket = "primary-bkt"
		c.missingDesiredPasses = make(map[string]int)
		c.missingDesiredSince = make(map[string]time.Time)
		c.lastStateHeartbeat = make(map[string]time.Time)
		c.failedSnapshotProtectedTill = make(map[string]time.Time)
		c.isLeader.Store(true)
		c.asyncDeleteCtx = ctx
		c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
		c.asyncDeletePending = make(map[string]bool)
		t.Cleanup(func() {
			c.asyncDeleteMu.Lock()
			c.stopAsyncDeleteRetryTimersLocked()
			c.asyncDeleteMu.Unlock()
		})

		c.reconcileWorkloads(ctx)

		gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "fin-job", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get fin-job: %v", err)
		}
		if slices.Contains(gotSM.GetFinalizers(), gcFinalizer) {
			t.Fatalf("expected finalizer removed without deadlocking on positive pin, got %v", gotSM.GetFinalizers())
		}
		if !store.has("primary-bkt", objKey) {
			t.Fatal("expected peer-claimed snapshot retained")
		}
		if q := len(c.asyncDeleteCh); q != 1 {
			t.Fatalf("expected 1 deferred async delete task, got %d", q)
		}

		// Running the task while still pinned backs off via retry timer.
		task := <-c.asyncDeleteCh
		c.runAsyncDeleteTask(ctx, task)
		if !store.has("primary-bkt", objKey) {
			t.Fatal("expected snapshot still retained while peer-claimed")
		}
		c.asyncDeleteMu.Lock()
		timers := len(c.asyncDeleteRetryTimers)
		c.stopAsyncDeleteRetryTimersLocked()
		c.asyncDeleteMu.Unlock()
		if timers != 1 {
			t.Fatalf("expected 1 backoff retry timer while pinned, got %d", timers)
		}

		// Once the manifest is tombstoned, the retry deletes the snapshot.
		store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
			WKey: "default/fin-job", Namespace: "default", RootKind: workload.KindJob, RootName: "fin-job",
			Gen: 2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: true, Tombstone: true, UpdatedAtUnix: now.Unix(),
		}, key, now)
		c.invalidateGangPinCache()
		if !c.enqueueDeferredPinnedSnapshotDelete("default", "snap-fin-0", []string{"primary-bkt"}) {
			t.Fatal("expected re-enqueue to succeed")
		}
		c.runAsyncDeleteTask(ctx, <-c.asyncDeleteCh)
		if store.has("primary-bkt", objKey) {
			t.Fatal("expected snapshot deleted after pin cleared")
		}
	})

	t.Run("completed_workload_defers_then_cleans_after_tombstone_and_stale_ha_cache", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		now := time.Unix(1700000000, 0)
		key := []byte("0123456789abcdef0123456789abcdef")
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		gcs.ManifestHMACKey = key

		snapObjs := []string{
			"hibernaut/ns/default/snap-last-0/trainer/chunk-0",
			"hibernaut/ns/default/snap-prev-0/trainer/chunk-0",
			"hibernaut/ns/default/snap-inprog-0/trainer/chunk-0",
		}
		for _, k := range snapObjs {
			store.putRaw("zone-bkt", k, []byte("payload"), now)
		}

		job, _ := makeIndexedGangJobAndPod("default", "mk-comp", "uid-mk-comp", 2, 0, "u0", "mk-comp-0", "n0", "10.0.0.1", true)
		job.Status.Succeeded = 2
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		smName := workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, 0)
		logicalKey := workload.BuildLogicalKey("default", smName, "", "")

		if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:         logicalKey,
			Namespace:          "default",
			WorkloadKind:       workload.KindJob,
			WorkloadName:       job.Name,
			HibernautUID:       "uid-sm-comp-0",
			OwnerUID:           string(job.UID),
			ContainerName:      "trainer",
			LastSnapshotID:     "snap-last-0",
			SnapshotBucket:     "zone-bkt",
			PreviousSnapshotID: "snap-prev-0",
			Phase:              "Resumed",
		}); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2, WKey: "default/mk-comp"}
		compState := gcsstore.GangState{
			WKey: spec.WKey, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name,
			CreatorRootUID: string(spec.ID),
			Gen:            2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: true, UpdatedAtUnix: now.Unix(),
			Members: []gcsstore.GangStateMember{{Index: 0, LogicalKey: logicalKey, SnapshotID: "snap-last-0", Bucket: "zone-bkt"}},
		}
		store.putSignedManifest(t, gcs, "primary-bkt", compState, key, now)

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":       smName,
				"namespace":  "default",
				"uid":        "uid-sm-comp-0",
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1",
					"kind":       "Job",
					"name":       job.Name,
					"uid":        string(job.UID),
					"controller": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind":  workload.KindJob,
				"workloadName":  job.Name,
				"logicalKey":    logicalKey,
				"containerName": "trainer",
			},
			"status": map[string]any{
				"phase":                    "Resumed",
				"lastSnapshotID":           "snap-last-0",
				"snapshotBucket":           "zone-bkt",
				"previousSnapshotID":       "snap-prev-0",
				"previousSnapshotBucket":   "zone-bkt",
				"inProgressSnapshotID":     "snap-inprog-0",
				"inProgressSnapshotBucket": "zone-bkt",
			},
		}}

		kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), job)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
		leader := newTestGangController(t, kube, dyn, gcs, true)
		leader.localBucket = "primary-bkt"
		leader.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}
		leader.missingDesiredPasses = make(map[string]int)
		leader.missingDesiredSince = make(map[string]time.Time)
		leader.lastStateHeartbeat = make(map[string]time.Time)
		leader.failedSnapshotProtectedTill = make(map[string]time.Time)
		leader.leaderElectionEnabled.Store(true)
		leader.isLeader.Store(true)
		leader.gang.pinCachePosTTL = gangPinCachePositiveDefaultTTL
		leader.asyncDeleteCtx = ctx
		leader.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		leader.asyncDeletePending = make(map[string]bool)

		seeded, _, err := leader.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
			r.Phase = gang.PhaseRunning
			r.Gen = 2
			r.ManifestWritten = true
			r.ManifestGen = 2
			r.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(compState)
			r.ManifestTombstone = true
			r.Members[0].SnapshotID = "snap-last-0"
			r.Members[0].SnapshotGen = 2
			r.Members[0].SnapshotBucket = "zone-bkt"
			return r, true, nil
		})
		if err != nil {
			t.Fatalf("seed record: %v", err)
		}

		// Warm leader's 30s positive manifest pin cache before standby flushes.
		if pinned, err := leader.isSnapshotPinnedByGangManifest(ctx, "snap-last-0"); err != nil || !pinned {
			t.Fatalf("expected leader positive pin cache warmed, got (%v, %v)", pinned, err)
		}

		assertDeferred := func(stage string) {
			t.Helper()
			got, gErr := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, smName, metav1.GetOptions{})
			if gErr != nil {
				t.Fatalf("%s: get CR: %v", stage, gErr)
			}
			cleaned, _, _ := unstructured.NestedBool(got.Object, "status", "gcCleanedUp")
			if cleaned {
				t.Fatalf("%s: expected gcCleanedUp=false while pinned", stage)
			}
			for field, want := range map[string]string{
				"lastSnapshotID":           "snap-last-0",
				"snapshotBucket":           "zone-bkt",
				"previousSnapshotID":       "snap-prev-0",
				"previousSnapshotBucket":   "zone-bkt",
				"inProgressSnapshotID":     "snap-inprog-0",
				"inProgressSnapshotBucket": "zone-bkt",
				"gcFirstFailedAt":          "",
			} {
				if v, _, _ := unstructured.NestedString(got.Object, "status", field); v != want {
					t.Fatalf("%s: status.%s = %q, want %q", stage, field, v, want)
				}
			}
			if leader.shouldBackoffGCRetry(gcRetryKey(got), now) {
				t.Fatalf("%s: expected no GC error backoff on active-pin deferral", stage)
			}
			if q := len(leader.asyncDeleteCh); q != 0 {
				t.Fatalf("%s: expected 0 async deletes enqueued, got %d", stage, q)
			}
			ws, _, wsErr := gcs.LoadWorkloadStateWithGeneration(ctx, logicalKey)
			if wsErr != nil || ws == nil || ws.LastSnapshotID != "snap-last-0" {
				t.Fatalf("%s: expected WorkloadState preserved, got ws=%+v err=%v", stage, ws, wsErr)
			}
			for _, k := range snapObjs {
				if !store.has("zone-bkt", k) {
					t.Fatalf("%s: expected snapshot object %s preserved", stage, k)
				}
			}
		}

		// 1. Reconcile while ManifestTombstone=true defers without deleting WorkloadState or wiping status.
		leader.reconcileWorkloads(ctx)
		assertDeferred("tombstone_pending")

		// 2. A standby replica flushes the tombstone (e.g. via gang RPC), invalidating only its own cache.
		standby := newTestGangController(t, kube, dyn, gcs, true)
		standby.leaderElectionEnabled.Store(true)
		standby.isLeader.Store(false)
		if err := standby.syncGangManifest(ctx, seeded); err != nil {
			t.Fatalf("standby syncGangManifest: %v", err)
		}

		// 3. Before leader's gang tick deletes the record, leader's stale 30s pinCachePosTTL still defers safely.
		leader.reconcileWorkloads(ctx)
		assertDeferred("stale_leader_pin_cache")

		// 4. Leader gang tick deletes the cross-cluster record and invalidates its stale pinCache (same timestamp).
		leader.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected leader to delete completed cross-cluster record, got %+v", got)
		}

		// 5. Next reconcile pass (still within the 30s window) cleans WorkloadState, all snapshots, and CR status.
		leader.reconcileWorkloads(ctx)
		got, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, smName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get CR after cleanup: %v", err)
		}
		phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		cleaned, _, _ := unstructured.NestedBool(got.Object, "status", "gcCleanedUp")
		if phase != "Completed" || !cleaned {
			t.Fatalf("expected Completed + gcCleanedUp=true, got phase=%q cleaned=%v", phase, cleaned)
		}
		for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
			if v, _, _ := unstructured.NestedString(got.Object, "status", field); v != "" {
				t.Fatalf("expected status.%s cleared, got %q", field, v)
			}
		}
		if ws, _, wsErr := gcs.LoadWorkloadStateWithGeneration(ctx, logicalKey); wsErr != nil || ws != nil {
			t.Fatalf("expected WorkloadState deleted, got ws=%+v err=%v", ws, wsErr)
		}
		for _, k := range snapObjs {
			if store.has("zone-bkt", k) {
				t.Fatalf("expected snapshot object %s deleted", k)
			}
		}
	})

	t.Run("completed_workload_pin_error_stays_nonblocking_and_toctou_defers", func(t *testing.T) {
		clearBucketEnvForTest(t)
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		store.setFailList("peer-bkt", http.StatusForbidden)
		store.putRaw("primary-bkt", "hibernaut/ns/default/snap-err-0/trainer/chunk-0", []byte("x"), now)
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, nil, gcs, true)
		c.localBucket = "primary-bkt"
		c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
		c.asyncDeletePending = make(map[string]bool)

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "err-job", "namespace": "default", "uid": "uid-err"},
			"status":     map[string]any{"lastSnapshotID": "snap-err-0", "snapshotBucket": "primary-bkt"},
		}}
		if _, _, err := c.garbageCollectCompletedHibernautStorage(ctx, gcs, sm, "default/err-job", true); err != nil {
			t.Fatalf("expected pin-check error to stay non-blocking, got %v", err)
		}
		if len(c.asyncDeleteCh) != 1 || !store.has("primary-bkt", "hibernaut/ns/default/snap-err-0/trainer/chunk-0") {
			t.Fatalf("expected deferred enqueue and retained snapshot, queued=%d", len(c.asyncDeleteCh))
		}

		// TOCTOU: pin appears between pre-check and deleteSnapshotInOwnedBucketsWithPinStatus.
		var calls atomic.Int32
		c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
		c.asyncDeletePending = make(map[string]bool)
		c.gangPinCheckFn = func(context.Context, string, string, string) (bool, error) {
			return calls.Add(1) >= 2, nil
		}
		_, _, err := c.garbageCollectCompletedHibernautStorage(ctx, gcs, sm, "default/err-job", true)
		var pinActive *gangPinActiveDeleteError
		if !errors.As(err, &pinActive) || len(c.asyncDeleteCh) != 0 {
			t.Fatalf("expected *gangPinActiveDeleteError and 0 queued on TOCTOU pin, got err=%v queued=%d", err, len(c.asyncDeleteCh))
		}
	})
}

func TestRunGangTickOnceFailedVsSucceededRoots(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	condTrue := func(typ string) []any {
		return []any{map[string]any{"type": typ, "status": "True"}}
	}
	kinds := []struct {
		kind          string
		apiVersion    string
		failedStatus  map[string]any
		succeedStatus map[string]any
	}{
		{
			kind:          workload.KindJobSet,
			apiVersion:    "jobset.x-k8s.io/v1alpha2",
			failedStatus:  map[string]any{"terminalState": "Failed", "conditions": condTrue("Failed")},
			succeedStatus: map[string]any{"terminalState": "Completed", "conditions": condTrue("Completed")},
		},
		{
			kind:          workload.KindPyTorchJob,
			apiVersion:    "kubeflow.org/v1",
			failedStatus:  map[string]any{"conditions": condTrue("Failed")},
			succeedStatus: map[string]any{"conditions": condTrue("Succeeded")},
		},
		{
			kind:          workload.KindTrainJob,
			apiVersion:    "trainer.kubeflow.org/v1alpha1",
			failedStatus:  map[string]any{"conditions": condTrue("Failed")},
			succeedStatus: map[string]any{"conditions": condTrue("Complete")},
		},
	}

	for _, kc := range kinds {
		t.Run(kc.kind, func(t *testing.T) {
			setup := func(t *testing.T, status map[string]any, phase gang.Phase, dirty bool) (*Controller, *k8sfake.Clientset, *gcsstore.Client, *gang.Spec, time.Time) {
				t.Helper()
				clearBucketEnvForTest(t)
				now := time.Unix(1700000000, 0)
				store := newMultiBucketFakeGCS()
				srv := store.startServer(t)
				gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
				gcs.ManifestHMACKey = key
				root := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": kc.apiVersion,
					"kind":       kc.kind,
					"metadata":   map[string]any{"name": "run", "namespace": "default", "uid": "uid-root"},
					"spec":       map[string]any{},
					"status":     status,
				}}
				kube := k8sfake.NewSimpleClientset()
				seedShard0WithUID(t, kube, "cluster-a")
				dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), root)
				c := newTestGangController(t, kube, dyn, gcs, true)
				c.leaderElectionEnabled.Store(true)
				c.isLeader.Store(true)
				spec := &gang.Spec{ID: "uid-root", Namespace: "default", RootKind: kc.kind, RootName: "run", Size: 2, WKey: "default/run"}
				store.putSignedManifest(t, gcs, "primary-bkt", gcsstore.GangState{
					WKey: spec.WKey, Namespace: "default", RootKind: kc.kind, RootName: "run",
					CreatorRootUID: string(spec.ID),
					Gen:            2, Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Complete: !dirty, UpdatedAtUnix: now.Unix(),
					Members: []gcsstore.GangStateMember{
						{Index: 0, LogicalKey: "default/run-0", SnapshotID: "snap-0", Bucket: "primary-bkt"},
						{Index: 1, LogicalKey: "default/run-1", SnapshotID: "snap-1", Bucket: "primary-bkt"},
					},
				}, key, now)
				if _, _, err := c.mutateGangRecord(context.Background(), spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
					r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "", true, now)
					r.Phase = phase
					r.CutMode = gang.ModeFullGang
					r.Gen = 2
					r.ManifestWritten = true
					r.ManifestGen = 2
					r.ManifestDirty = dirty
					if phase == gang.PhaseCutting {
						r.CutDeadlineUnix = now.Add(5 * time.Minute).Unix()
					}
					for i := 0; i < 2; i++ {
						r.Members[i].LogicalKey = "default/run-" + strconv.Itoa(i)
						r.Members[i].SnapshotID = "snap-" + strconv.Itoa(i)
						r.Members[i].SnapshotGen = 2
						r.Members[i].SnapshotBucket = "primary-bkt"
					}
					return r, true, nil
				}); err != nil {
					t.Fatalf("seed record: %v", err)
				}
				return c, kube, gcs, spec, now
			}

			ctx := context.Background()
			// Failed + PhaseSuspended + ManifestDirty: flushes live manifest, never tombstones, then leader-deletes local record.
			c, kube, gcs, spec, _ := setup(t, kc.failedStatus, gang.PhaseSuspended, true)
			c.runGangTickOnce(ctx)
			got := readTestGangRecordFromShard(t, kube, spec.ID)
			if got == nil || got.ManifestTombstone || got.ManifestDirty || !got.ManifestWritten {
				t.Fatalf("failed tick 1: expected ManifestDirty flushed without tombstone, got %+v", got)
			}
			st, _, found, err := gcs.LoadGangState(ctx, spec.WKey)
			if err != nil || !found || !st.Complete || st.Tombstone {
				t.Fatalf("failed tick 1: expected Complete=true Tombstone=false manifest, got found=%v st=%+v err=%v", found, st, err)
			}
			c.isLeader.Store(false)
			c.runGangTickOnce(ctx)
			if got = readTestGangRecordFromShard(t, kube, spec.ID); got == nil {
				t.Fatal("failed tick 2: expected standby to retain local record")
			}
			c.isLeader.Store(true)
			c.runGangTickOnce(ctx)
			if got = readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
				t.Fatalf("failed tick 2: expected leader to delete local record, got %+v", got)
			}
			st, _, found, err = gcs.LoadGangState(ctx, spec.WKey)
			if err != nil || !found || !st.Complete || st.Tombstone {
				t.Fatalf("failed tick 2: expected unclaimed manifest preserved, got found=%v st=%+v err=%v", found, st, err)
			}
			if pinned, pErr := c.isSnapshotPinnedByGangManifest(ctx, "snap-0"); pErr != nil || !pinned {
				t.Fatalf("expected preserved remote manifest to keep pinning snap-0, got (%v, %v)", pinned, pErr)
			}

			// Failed + mid-cut PhaseCutting: retained and not tombstoned.
			cCut, kubeCut, gcsCut, specCut, _ := setup(t, kc.failedStatus, gang.PhaseCutting, false)
			cCut.runGangTickOnce(ctx)
			if got = readTestGangRecordFromShard(t, kubeCut, specCut.ID); got == nil || got.Phase != gang.PhaseCutting || got.ManifestTombstone {
				t.Fatalf("failed mid-cut: expected record retained without tombstone, got %+v", got)
			}
			if st, _, found, err = gcsCut.LoadGangState(ctx, specCut.WKey); err != nil || !found || st.Tombstone {
				t.Fatalf("failed mid-cut: expected manifest not tombstoned, got found=%v st=%+v err=%v", found, st, err)
			}

			// Succeeded + PhaseSuspended + ManifestDirty: tombstones on tick 1, deletes local record on tick 2.
			cOK, kubeOK, gcsOK, specOK, _ := setup(t, kc.succeedStatus, gang.PhaseSuspended, true)
			cOK.runGangTickOnce(ctx)
			if st, _, found, err = gcsOK.LoadGangState(ctx, specOK.WKey); err != nil || !found || !st.Tombstone {
				t.Fatalf("succeeded tick 1: expected manifest tombstoned, got found=%v st=%+v err=%v", found, st, err)
			}
			cOK.runGangTickOnce(ctx)
			if got = readTestGangRecordFromShard(t, kubeOK, specOK.ID); got != nil {
				t.Fatalf("succeeded tick 2: expected local record deleted, got %+v", got)
			}
		})
	}

	t.Run("failed_indexedjob_suspended_unpins", func(t *testing.T) {
		clearBucketEnvForTest(t)
		ctx := context.Background()
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		job, _ := makeIndexedGangJobAndPod("default", "fail-ij", "uid-fail-ij", 2, 0, "u0", "fail-ij-0", "n0", "10.0.0.1", false)
		job.Status.Failed = 2
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, nil, gcs, true)
		c.leaderElectionEnabled.Store(true)
		c.isLeader.Store(false)

		spec := &gang.Spec{ID: job.UID, Namespace: "default", RootKind: workload.KindJob, RootName: job.Name, Size: 2}
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
			r.Phase = gang.PhaseSuspended
			r.Gen = 2
			r.Members[0].SnapshotID = "snap-fail-0"
			r.Members[0].SnapshotGen = 2
			r.Members[0].SnapshotBucket = "primary-bkt"
			return r, true, nil
		}); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-fail-0"); err != nil || !pinned {
			t.Fatalf("expected snap-fail-0 pinned before cleanup, got (%v, %v)", pinned, err)
		}
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got == nil {
			t.Fatal("expected standby to retain failed IndexedJob record")
		}
		c.isLeader.Store(true)
		c.runGangTickOnce(ctx)
		if got := readTestGangRecordFromShard(t, kube, spec.ID); got != nil {
			t.Fatalf("expected leader to delete failed IndexedJob record, got %+v", got)
		}
		if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-fail-0"); err != nil || pinned {
			t.Fatalf("expected snap-fail-0 unpinned after failed IndexedJob cleanup, got (%v, %v)", pinned, err)
		}
	})
}

func TestReconcileInterruptedOrSupersededSnapshotsStep1RespectsGangPin(t *testing.T) {
	makeFixture := func(t *testing.T, maxFallback string, multiNode bool) (*Controller, *k8sfake.Clientset, *fake.FakeDynamicClient, *multiBucketFakeGCS, *unstructured.Unstructured, desiredMigration) {
		t.Helper()
		clearBucketEnvForTest(t)
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
		now := time.Unix(1700000000, 0)
		store := newMultiBucketFakeGCS()
		srv := store.startServer(t)
		gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
		idx := gcsstore.SnapshotIndex{
			ContentUID:    "snap-g2-0",
			ContainerName: "trainer",
			Namespace:     "default",
			TotalBytes:    20,
			TotalChunks:   2,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 10},
				{RelPath: "pstree.img", Size: 10},
			},
		}
		idxRaw, err := json.Marshal(idx)
		if err != nil {
			t.Fatalf("marshal SnapshotIndex: %v", err)
		}
		store.putRaw("zone-bkt", gcs.WithNamespace("default").SnapshotIndexObjectName("snap-g2-0", "trainer"), idxRaw, now)
		store.putRaw("zone-bkt", "hibernaut/ns/default/snap-g1-0/trainer/chunk-0", []byte("g1"), now)

		node := makeTestNode("n0", "10.116.0.0/24")
		job, pod := makeIndexedGangJobAndPod("default", "w1-n1", "uid-w1-n1", 2, 0, "uid-p0", "w1-n1-0", "n0", "10.116.0.5", false)
		pod.Annotations[annRestoreFrom] = "snap-g2-0"
		pod.Annotations["hibernaut.gke.io/restored"] = "true"
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", Ready: true}}

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":      "w1-n1",
				"namespace": "default",
				"uid":       "uid-sm-n1",
				"annotations": map[string]any{
					workload.AnnotationMaxFallbackSnapshots: maxFallback,
				},
			},
			"spec": map[string]any{
				"workloadKind":  workload.KindJob,
				"workloadName":  "w1-n1",
				"logicalKey":    "default/w1-n1",
				"containerName": "trainer",
			},
			"status": map[string]any{
				"phase":                  "Resumed",
				"containerName":          "trainer",
				"lastSnapshotID":         "snap-g2-0",
				"snapshotBucket":         "zone-bkt",
				"previousSnapshotID":     "snap-g1-0",
				"previousSnapshotBucket": "zone-bkt",
				"activePod":              "w1-n1-0",
				"activePodUID":           "uid-p0",
			},
		}}
		kube := k8sfake.NewSimpleClientset(node, job, pod)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
		c := newTestGangController(t, kube, dyn, gcs, multiNode)
		c.localBucket = "primary-bkt"
		c.bucketsByZone = map[string]string{"us-central1-a": "zone-bkt"}
		c.failedSnapshotProtectedTill = make(map[string]time.Time)
		c.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		c.asyncDeletePending = make(map[string]bool)
		dm := desiredMigration{
			Namespace:    "default",
			Name:         "w1-n1",
			WorkloadKind: workload.KindJob,
			WorkloadName: "w1-n1",
			LogicalKey:   "default/w1-n1",
		}
		return c, kube, dyn, store, sm, dm
	}

	for _, maxFallback := range []string{"0", "1"} {
		t.Run("maxFallback_"+maxFallback, func(t *testing.T) {
			ctx := context.Background()
			now := time.Unix(1700000000, 0)
			c, _, dyn, store, sm, dm := makeFixture(t, maxFallback, true)

			if _, bkt, ok := c.resolveCommittedSnapshotContainerAndBucket(ctx, sm, "snap-g2-0", "trainer", "zone-bkt"); !ok || bkt != "zone-bkt" {
				t.Fatalf("expected snap-g2-0 verified committed in zone-bkt, got bkt=%q ok=%v", bkt, ok)
			}

			spec := &gang.Spec{ID: "uid-w1-n1", Namespace: "default", RootKind: workload.KindJob, RootName: "w1-n1", Size: 2}
			setGang := func(phase gang.Phase, priorID string) {
				t.Helper()
				if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
					r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
					r.Phase = phase
					r.Gen = 2
					r.Members[0].SnapshotID = "snap-other"
					r.Members[0].SnapshotGen = 2
					r.Members[0].SnapshotBucket = "zone-bkt"
					r.Members[0].PriorSnapshotID = priorID
					return r, true, nil
				}); err != nil {
					t.Fatalf("setGang(%s): %v", phase, err)
				}
			}
			assertIntact := func(stage string) {
				t.Helper()
				got, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "w1-n1", metav1.GetOptions{})
				if err != nil {
					t.Fatalf("%s: get CR: %v", stage, err)
				}
				last, _, _ := unstructured.NestedString(got.Object, "status", "lastSnapshotID")
				prev, _, _ := unstructured.NestedString(got.Object, "status", "previousSnapshotID")
				prevBkt, _, _ := unstructured.NestedString(got.Object, "status", "previousSnapshotBucket")
				gcDel, _, _ := unstructured.NestedInt64(got.Object, "status", "gcDeletedSnapshots")
				if last != "snap-g2-0" || prev != "snap-g1-0" || prevBkt != "zone-bkt" || gcDel != 0 {
					t.Fatalf("%s: expected status intact, got last=%q prev=%q/%q gcDeleted=%d", stage, last, prev, prevBkt, gcDel)
				}
				if got.GetAnnotations()[annAuthorizedGC] != "" {
					t.Fatalf("%s: expected no %s annotation, got %q", stage, annAuthorizedGC, got.GetAnnotations()[annAuthorizedGC])
				}
				if q := len(c.asyncDeleteCh); q != 0 {
					t.Fatalf("%s: expected 0 async deletes enqueued, got %d", stage, q)
				}
				if muts := store.nonGets("primary-bkt"); len(muts) != 0 {
					t.Fatalf("%s: expected 0 WorkloadState writes on primary-bkt, got %v", stage, muts)
				}
			}

			// Only previousSnapshotID is pinned via PriorSnapshotID in PhaseResuming.
			setGang(gang.PhaseResuming, "snap-g1-0")
			_ = c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
			assertIntact("resuming_prev_pinned")

			// Pin scan error in PhaseRunning also defers Step 1.
			setGang(gang.PhaseRunning, "")
			c.invalidateGangPinCache()
			store.setFailList("peer-bkt", http.StatusInternalServerError)
			_ = c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
			assertIntact("running_pin_error")

			// Once unpinned and scan succeeds, Step 1 (and Step 1b for maxFallback=0) proceed.
			store.setFailList("peer-bkt", 0)
			c.invalidateGangPinCache()
			out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
			last, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
			prev, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotID")
			if prev != "" {
				t.Fatalf("expected previousSnapshotID cleared, got %q", prev)
			}
			wantLast := "snap-g2-0"
			wantQueued := 1
			if maxFallback == "0" {
				wantLast = ""
				wantQueued = 2
			}
			if last != wantLast || len(c.asyncDeleteCh) != wantQueued {
				t.Fatalf("got last=%q queued=%d, want last=%q queued=%d", last, len(c.asyncDeleteCh), wantLast, wantQueued)
			}
		})
	}

	t.Run("single_node_zero_overhead", func(t *testing.T) {
		ctx := context.Background()
		c, kube, _, store, sm, dm := makeFixture(t, "1", false)
		out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		if prev, _, _ := unstructured.NestedString(out.Object, "status", "previousSnapshotID"); prev != "" {
			t.Fatalf("expected previousSnapshotID cleared on single-node, got %q", prev)
		}
		if got := store.gangListReqs.Load(); got != 0 {
			t.Fatalf("expected 0 gang manifest list requests on single-node, got %d", got)
		}
		for _, act := range kube.Actions() {
			if act.GetResource().Resource == "configmaps" {
				t.Fatalf("expected 0 ConfigMap actions on single-node, got %v", act)
			}
		}
	})
}
