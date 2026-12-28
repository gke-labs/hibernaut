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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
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

type fakeGangGCS struct {
	mu              sync.Mutex
	objects         map[string]fakeGCSObj
	failAll         bool
	lastDeleteIfGen string
}

type fakeGCSObj struct {
	data    []byte
	gen     int64
	updated string
}

func newFakeGangGCSServer(t *testing.T, store *fakeGangGCS) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		defer store.mu.Unlock()
		if store.failAll {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/") {
			name := r.URL.Query().Get("name")
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			cur, exists := store.objects[name]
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
			store.objects[name] = fakeGCSObj{data: body, gen: nextGen}
			sum := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": strconv.FormatInt(nextGen, 10), "size": strconv.Itoa(len(body)), "crc32c": base64.StdEncoding.EncodeToString(sumBuf[:])})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o/") {
			idx := strings.Index(r.URL.Path, "/o/")
			name := r.URL.Path[idx+3:]
			obj, exists := store.objects[name]
			if !exists {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				_, _ = w.Write(obj.data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": strconv.FormatInt(obj.gen, 10), "size": strconv.Itoa(len(obj.data))})
			return
		}
		if r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/o/") {
			idx := strings.Index(r.URL.Path, "/o/")
			name := r.URL.Path[idx+3:]
			ifGen := r.URL.Query().Get("ifGenerationMatch")
			store.lastDeleteIfGen = ifGen
			if ifGen != "" {
				cur, exists := store.objects[name]
				if !exists || strconv.FormatInt(cur.gen, 10) != ifGen {
					http.Error(w, "precondition", http.StatusPreconditionFailed)
					return
				}
			}
			delete(store.objects, name)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
			prefix := r.URL.Query().Get("prefix")
			var items []map[string]any
			for k, v := range store.objects {
				if strings.HasPrefix(k, prefix) {
					item := map[string]any{"name": k, "generation": strconv.FormatInt(v.gen, 10), "size": strconv.Itoa(len(v.data))}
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
	t.Cleanup(srv.Close)
	return srv
}

func TestGangStateHMACRotationCASAndPinning(t *testing.T) {
	store := &fakeGangGCS{objects: make(map[string]fakeGCSObj)}
	srv := newFakeGangGCSServer(t, store)
	key1 := []byte("0123456789abcdef0123456789abcdef")
	key2 := []byte("fedcba9876543210fedcba9876543210")
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	cli := NewClient("bkt", "hibernaut")
	cli.BaseURL = srv.URL
	cli.Protocol = GCSProtocolJSON
	cli.AllowLoopbackEndpointForTest = true
	cli.RetryMaxAttempts = 1
	cli.RetryBaseDelay = time.Millisecond
	cli.ManifestHMACKey = key1
	cli.RequireSignedManifests = true
	now := time.Unix(1700000000, 0)
	ctx := context.Background()

	st := GangState{
		WKey:     "default/job-a",
		Gen:      2,
		Size:     2,
		VIPCIDR:  "198.18.0.0/24",
		Complete: true,
		Members: []GangStateMember{
			{Index: 0, LogicalKey: "k0", SnapshotID: "snap-0", Bucket: "bkt"},
			{Index: 1, LogicalKey: "k1", SnapshotID: "snap-1", Bucket: "bkt"},
		},
		UpdatedAtUnix: now.Unix(),
	}
	if err := cli.SaveGangStateCAS(ctx, st, "0"); err != nil {
		t.Fatalf("SaveGangStateCAS create: %v", err)
	}
	if err := cli.SaveGangStateCAS(ctx, st, "0"); err == nil {
		t.Fatalf("expected precondition failure on duplicate create")
	}

	// Rotation: key2 primary + key1 previous verifies cleanly.
	cliRot := NewClient("bkt", "hibernaut")
	cliRot.BaseURL = srv.URL
	cliRot.Protocol = GCSProtocolJSON
	cliRot.AllowLoopbackEndpointForTest = true
	cliRot.RetryMaxAttempts = 1
	cliRot.RetryBaseDelay = time.Millisecond
	cliRot.ManifestHMACKey = key2
	cliRot.PreviousManifestHMACKey = key1
	cliRot.RequireSignedManifests = true
	loaded, _, found, err := cliRot.LoadGangState(ctx, "default/job-a")
	if err != nil || !found || loaded.Gen != 2 || loaded.SchemaVersion != GangStateSchemaVersion {
		t.Fatalf("rotated load failed: loaded=%+v found=%v err=%v", loaded, found, err)
	}

	// Claim lease via CAS.
	_, wrote, err := cliRot.MutateGangStateCAS(ctx, "default/job-a", func(cur *GangState) (*GangState, bool, error) {
		cp := *cur
		cp.Claim = &GangStateClaim{ClusterID: "cluster-b", ClaimExpiresUnix: now.Add(30 * time.Minute).Unix()}
		return &cp, true, nil
	})
	if err != nil || !wrote {
		t.Fatalf("claim CAS failed: wrote=%v err=%v", wrote, err)
	}

	// ReferencedGangSnapshots pins active snapshots and ignores expired unclaimed / tombstoned.
	pinned, err := cliRot.ReferencedGangSnapshots(ctx, now.Add(5*time.Minute), time.Hour)
	if err != nil || !pinned["snap-0"] || !pinned["snap-1"] {
		t.Fatalf("expected snap-0 and snap-1 pinned, got %v err=%v", pinned, err)
	}

	// Tombstone removes pin.
	_, _, err = cliRot.MutateGangStateCAS(ctx, "default/job-a", func(cur *GangState) (*GangState, bool, error) {
		cp := *cur
		cp.Tombstone = true
		return &cp, true, nil
	})
	if err != nil {
		t.Fatalf("tombstone CAS: %v", err)
	}
	pinned, err = cliRot.ReferencedGangSnapshots(ctx, now.Add(5*time.Minute), time.Hour)
	if err != nil || len(pinned) != 0 {
		t.Fatalf("expected empty pin set after tombstone, got %v err=%v", pinned, err)
	}

	// Tampering rejected.
	objName := cli.GangStateObjectName("default/job-a")
	store.mu.Lock()
	raw := string(store.objects[objName].data)
	store.objects[objName] = fakeGCSObj{data: []byte(strings.Replace(raw, "snap-0", "snap-X", 1)), gen: 9}
	store.mu.Unlock()
	if _, _, _, err := cliRot.LoadGangState(ctx, "default/job-a"); err == nil {
		t.Fatalf("expected HMAC failure on tampered manifest")
	}

	// Storage error returns error (fail closed).
	store.mu.Lock()
	store.failAll = true
	store.mu.Unlock()
	if _, err := cliRot.ReferencedGangSnapshots(ctx, now, time.Hour); err == nil {
		t.Fatalf("expected error on GCS 500")
	}

	// Unverifiable manifests <= 24h (or missing timestamp) fail closed; > 24h skip cleanly with metadata.
	store.mu.Lock()
	store.failAll = false
	store.objects = make(map[string]fakeGCSObj)
	store.mu.Unlock()
	if err := cliRot.SaveGangStateCAS(ctx, st, "0"); err != nil {
		t.Fatal(err)
	}
	corruptName := cliRot.GangStateObjectName("default/corrupt")
	store.mu.Lock()
	store.objects[corruptName] = fakeGCSObj{data: []byte("{bad-json"), gen: 1, updated: now.Add(-2 * time.Hour).UTC().Format(time.RFC3339)}
	store.mu.Unlock()
	if _, _, err := cliRot.ReferencedGangSnapshotsWithSkips(ctx, now, time.Hour); err == nil {
		t.Fatalf("expected fail-closed error for corrupt manifest <= 24h")
	}
	store.mu.Lock()
	store.objects[corruptName] = fakeGCSObj{data: []byte("{bad-json"), gen: 1, updated: now.Add(-25 * time.Hour).UTC().Format(time.RFC3339)}
	store.mu.Unlock()
	pinned, skips, err := cliRot.ReferencedGangSnapshotsWithSkips(ctx, now, time.Hour)
	if err != nil || len(skips) != 1 || skips[0].ObjectName != corruptName || !pinned["snap-0"] {
		t.Fatalf("expected old corrupt manifest skipped while preserving valid pins, got pinned=%v skips=%+v err=%v", pinned, skips, err)
	}

	// Bad-HMAC manifest <= 24h fails closed; > 24h skipped.
	badSigName := cliRot.GangStateObjectName("default/badsig")
	badSigBytes, _ := json.Marshal(GangState{SchemaVersion: GangStateSchemaVersion, WKey: "default/badsig", Gen: 1, Size: 2, HMACSHA256: "deadbeef"})
	store.mu.Lock()
	store.objects[badSigName] = fakeGCSObj{data: badSigBytes, gen: 1, updated: now.Add(-time.Hour).UTC().Format(time.RFC3339)}
	store.mu.Unlock()
	if _, _, err := cliRot.ReferencedGangSnapshotsWithSkips(ctx, now, time.Hour); err == nil {
		t.Fatalf("expected fail-closed error for bad-HMAC manifest <= 24h")
	}
	store.mu.Lock()
	store.objects[badSigName] = fakeGCSObj{data: badSigBytes, gen: 1, updated: now.Add(-26 * time.Hour).UTC().Format(time.RFC3339)}
	store.mu.Unlock()
	_, skips, err = cliRot.ReferencedGangSnapshotsWithSkips(ctx, now, time.Hour)
	if err != nil || len(skips) != 2 {
		t.Fatalf("expected 2 skipped expired unverifiable manifests, got skips=%+v err=%v", skips, err)
	}

	// Tombstoned manifest > 24h is deleted best-effort; <= 24h is kept.
	oldTomb := st
	oldTomb.WKey = "default/tomb-old"
	oldTomb.Tombstone = true
	newTomb := st
	newTomb.WKey = "default/tomb-new"
	newTomb.Tombstone = true
	if err := cliRot.SaveGangStateCAS(ctx, oldTomb, "0"); err != nil {
		t.Fatal(err)
	}
	if err := cliRot.SaveGangStateCAS(ctx, newTomb, "0"); err != nil {
		t.Fatal(err)
	}
	oldTombName := cliRot.GangStateObjectName("default/tomb-old")
	newTombName := cliRot.GangStateObjectName("default/tomb-new")
	store.mu.Lock()
	o := store.objects[oldTombName]
	o.updated = now.Add(-25 * time.Hour).UTC().Format(time.RFC3339)
	store.objects[oldTombName] = o
	n := store.objects[newTombName]
	n.updated = now.Add(-2 * time.Hour).UTC().Format(time.RFC3339)
	store.objects[newTombName] = n
	store.mu.Unlock()
	// ReferencedGangSnapshotsWithSkips is strictly read-only and never deletes expired tombstones;
	// PruneExpiredGangTombstones deletes verified tombstones > 24h and retains <= 24h.
	if _, _, err := cliRot.ReferencedGangSnapshotsWithSkips(ctx, now, time.Hour); err != nil {
		t.Fatalf("unexpected error scanning tombstones: %v", err)
	}
	store.mu.Lock()
	_, oldExistsAfterRead := store.objects[oldTombName]
	_, newExistsAfterRead := store.objects[newTombName]
	gotDelGenAfterRead := store.lastDeleteIfGen
	store.mu.Unlock()
	if !oldExistsAfterRead || !newExistsAfterRead || gotDelGenAfterRead != "" {
		t.Fatalf("expected read-only ReferencedGangSnapshotsWithSkips to retain tombstones, oldExists=%v newExists=%v ifGen=%q",
			oldExistsAfterRead, newExistsAfterRead, gotDelGenAfterRead)
	}
	pruned, pErr := cliRot.PruneExpiredGangTombstones(ctx, now)
	if pErr != nil || pruned != 1 {
		t.Fatalf("expected PruneExpiredGangTombstones to delete 1 expired tombstone, pruned=%d err=%v", pruned, pErr)
	}
	store.mu.Lock()
	_, oldExists := store.objects[oldTombName]
	_, newExists := store.objects[newTombName]
	gotDelGen := store.lastDeleteIfGen
	store.mu.Unlock()
	if oldExists || !newExists || gotDelGen != "1" {
		t.Fatalf("expected oldTomb deleted with ifGenerationMatch=1 and newTomb retained, oldExists=%v newExists=%v ifGen=%q", oldExists, newExists, gotDelGen)
	}

	// ReferencedGangSnapshots uses max(maxUnclaimedAge, GangManifestUnclaimedTTL).
	longSt := GangState{
		WKey:          "default/job-long",
		Namespace:     "default",
		RootKind:      "Job",
		RootName:      "job-long",
		Gen:           1,
		Size:          1,
		Complete:      true,
		Members:       []GangStateMember{{Index: 0, SnapshotID: "snap-long"}},
		UpdatedAtUnix: now.Add(-36 * time.Hour).Unix(),
	}
	if err := cliRot.SaveGangStateCAS(ctx, longSt, "0"); err != nil {
		t.Fatalf("save longSt: %v", err)
	}
	// Unverifiable manifests at 25h/26h still fail closed under 72h maxUnclaimedAge;
	// once aged past max(24h, 72h), the 36h valid manifest is returned as pinned.
	if _, err := cliRot.ReferencedGangSnapshots(ctx, now, 72*time.Hour); err == nil {
		t.Fatalf("expected 25h/26h unverifiable manifests to fail closed under 72h maxUnclaimedAge")
	}
	store.mu.Lock()
	store.objects[corruptName] = fakeGCSObj{data: []byte("{bad-json"), gen: 1, updated: now.Add(-73 * time.Hour).UTC().Format(time.RFC3339)}
	store.objects[badSigName] = fakeGCSObj{data: badSigBytes, gen: 1, updated: now.Add(-73 * time.Hour).UTC().Format(time.RFC3339)}
	store.mu.Unlock()
	pinned72, err := cliRot.ReferencedGangSnapshots(ctx, now, 72*time.Hour)
	if err != nil || !pinned72["snap-long"] {
		t.Fatalf("expected 36h manifest pinned under 72h maxUnclaimedAge, got %v err=%v", pinned72, err)
	}
	pinned24, err := cliRot.ReferencedGangSnapshots(ctx, now, time.Hour)
	if err != nil || pinned24["snap-long"] {
		t.Fatalf("expected 36h manifest unpinned under 1h (floored to 24h), got %v err=%v", pinned24, err)
	}
	midSt := longSt
	midSt.WKey = "default/job-mid"
	midSt.Members = []GangStateMember{{Index: 0, SnapshotID: "snap-mid"}}
	midSt.UpdatedAtUnix = now.Add(-12 * time.Hour).Unix()
	if err := cliRot.SaveGangStateCAS(ctx, midSt, "0"); err != nil {
		t.Fatalf("save midSt: %v", err)
	}
	pinnedFloor, err := cliRot.ReferencedGangSnapshots(ctx, now, time.Hour)
	if err != nil || !pinnedFloor["snap-mid"] {
		t.Fatalf("expected 12h manifest pinned by 24h floor, got %v err=%v", pinnedFloor, err)
	}
}

func TestGangStateHMACCoversRayHeadServices(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	base := GangState{
		WKey:      "ml/rayjob/demo",
		Namespace: "ml",
		RootKind:  "RayJob",
		RootName:  "demo",
		Gen:       1,
		Size:      2,
		VIPCIDR:   "198.18.0.0/15",
		Members:   []GangStateMember{{Index: 0, SnapshotID: "s0"}},
	}
	sigBase, err := ComputeGangStateHMAC(base, key)
	if err != nil {
		t.Fatal(err)
	}
	emptySlice := base
	emptySlice.PreviousHeadServiceNames = []string{}
	sigEmpty, err := ComputeGangStateHMAC(emptySlice, key)
	if err != nil || sigEmpty != sigBase {
		t.Fatalf("empty vs nil PreviousHeadServiceNames changed HMAC: %q vs %q err=%v", sigEmpty, sigBase, err)
	}
	withHead := base
	withHead.HeadServiceName = "rc-a-head-svc"
	sigHead, err := ComputeGangStateHMAC(withHead, key)
	if err != nil || sigHead == sigBase {
		t.Fatalf("HeadServiceName must be authenticated by HMAC")
	}
	withPrev := withHead
	withPrev.PreviousHeadServiceNames = []string{"rc-old-head-svc"}
	sigPrev, err := ComputeGangStateHMAC(withPrev, key)
	if err != nil || sigPrev == sigHead {
		t.Fatalf("PreviousHeadServiceNames must be authenticated by HMAC")
	}
}

func TestGangStateSchemaV1DomainSeparationAndBucketRefs(t *testing.T) {
	store := &fakeGangGCS{objects: make(map[string]fakeGCSObj)}
	srv := newFakeGangGCSServer(t, store)
	key := []byte("0123456789abcdef0123456789abcdef")
	t.Setenv("GCE_ACCESS_TOKEN", "test-token")
	cli := NewClient("primary-bkt", "hibernaut")
	cli.BaseURL = srv.URL
	cli.Protocol = GCSProtocolJSON
	cli.AllowLoopbackEndpointForTest = true
	cli.RetryMaxAttempts = 1
	cli.RetryBaseDelay = time.Millisecond
	cli.ManifestHMACKey = key
	cli.RequireSignedManifests = true
	now := time.Unix(1700000000, 0)
	ctx := context.Background()

	st := GangState{
		SchemaVersion: GangStateSchemaVersion,
		WKey:          "ml/job-v1",
		Namespace:     "ml",
		RootKind:      "Job",
		RootName:      "job-v1",
		Gen:           1,
		Size:          2,
		VIPCIDR:       "198.18.0.0/24",
		Complete:      true,
		Members: []GangStateMember{
			{Index: 0, LogicalKey: "ml/k0", SnapshotID: "snap-0", Bucket: "retired-bkt"},
			{Index: 1, LogicalKey: "ml/k1", SnapshotID: "snap-1", Bucket: "zone-bkt"},
		},
		UpdatedAtUnix: now.Unix(),
	}
	sig, err := ComputeGangStateHMAC(st, key)
	if err != nil {
		t.Fatalf("ComputeGangStateHMAC: %v", err)
	}
	canonBytes, err := json.Marshal(canonicalGangState{
		SchemaVersion: 1,
		WKey:          st.WKey,
		Namespace:     st.Namespace,
		RootKind:      st.RootKind,
		RootName:      st.RootName,
		Gen:           st.Gen,
		Size:          st.Size,
		VIPCIDR:       st.VIPCIDR,
		Members:       st.Members,
		Complete:      st.Complete,
		UpdatedAtUnix: st.UpdatedAtUnix,
	})
	if err != nil {
		t.Fatal(err)
	}
	rawMAC := hmac.New(sha256.New, key)
	_, _ = rawMAC.Write(canonBytes)
	if sig == hex.EncodeToString(rawMAC.Sum(nil)) {
		t.Fatal("expected domain-separated HMAC to differ from unprefixed canonical JSON HMAC")
	}
	wantMAC := hmac.New(sha256.New, key)
	_, _ = wantMAC.Write([]byte("hibernaut/gang-state/v1\n"))
	_, _ = wantMAC.Write(canonBytes)
	if sig != hex.EncodeToString(wantMAC.Sum(nil)) {
		t.Fatalf("unexpected HMAC %q, want %q", sig, hex.EncodeToString(wantMAC.Sum(nil)))
	}

	// Unsupported schemaVersion rejected on compute, save, and load.
	badVer := st
	badVer.SchemaVersion = 2
	if _, err := ComputeGangStateHMAC(badVer, key); err == nil {
		t.Fatal("expected ComputeGangStateHMAC to reject schemaVersion 2")
	}
	if err := cli.SaveGangStateCAS(ctx, badVer, "0"); err == nil {
		t.Fatal("expected SaveGangStateCAS to reject schemaVersion 2")
	}

	if err := cli.SaveGangStateCAS(ctx, st, "0"); err != nil {
		t.Fatalf("SaveGangStateCAS: %v", err)
	}
	refs, err := cli.ReferencedGangSnapshotRefs(ctx, now, time.Hour)
	if err != nil {
		t.Fatalf("ReferencedGangSnapshotRefs: %v", err)
	}
	if !refs.SnapshotIDs["snap-0"] || !refs.SnapshotIDs["snap-1"] ||
		!refs.ReferencedBuckets["retired-bkt"] || !refs.ReferencedBuckets["zone-bkt"] ||
		refs.HasUnbucketedRef {
		t.Fatalf("unexpected bucketed refs: %+v", refs)
	}

	// Missing member bucket sets HasUnbucketedRef and includes the manifest bucket.
	unbkt := st
	unbkt.WKey = "ml/job-legacy-bkt"
	unbkt.Members = []GangStateMember{{Index: 0, LogicalKey: "ml/k2", SnapshotID: "snap-legacy"}}
	if err := cli.SaveGangStateCAS(ctx, unbkt, "0"); err != nil {
		t.Fatalf("SaveGangStateCAS unbucketed: %v", err)
	}
	refs, err = cli.ReferencedGangSnapshotRefs(ctx, now, time.Hour)
	if err != nil || !refs.HasUnbucketedRef || !refs.ReferencedBuckets["primary-bkt"] || !refs.SnapshotIDs["snap-legacy"] {
		t.Fatalf("expected unbucketed ref flagged, got %+v err=%v", refs, err)
	}

	// Missing schemaVersion (0) or future schemaVersion (2) fails LoadGangState and fresh GC scan.
	for _, sv := range []int{0, 2} {
		raw, _ := json.Marshal(GangState{
			SchemaVersion: sv,
			WKey:          "ml/job-badver",
			Gen:           1,
			Size:          1,
			HMACSHA256:    sig,
			UpdatedAtUnix: now.Unix(),
		})
		store.mu.Lock()
		store.objects[cli.GangStateObjectName("ml/job-badver")] = fakeGCSObj{
			data:    raw,
			gen:     1,
			updated: now.Add(-time.Hour).UTC().Format(time.RFC3339),
		}
		store.mu.Unlock()
		if _, _, _, err := cli.LoadGangState(ctx, "ml/job-badver"); err == nil {
			t.Fatalf("expected LoadGangState to reject schemaVersion=%d", sv)
		}
		if _, err := cli.ReferencedGangSnapshotRefs(ctx, now, time.Hour); err == nil {
			t.Fatalf("expected ReferencedGangSnapshotRefs to fail closed on fresh schemaVersion=%d", sv)
		}
	}
}
