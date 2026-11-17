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
	"hash/crc32"
	"strings"
	"testing"
	"time"
)

func TestRC14RequireSignedManifestsDefaultAndWorkloadStateUIDHMAC(t *testing.T) {
	ctx := context.Background()

	t.Run("NewClient defaults RequireSignedManifests to true when unset", func(t *testing.T) {
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "")
		c := NewClient("sec-default-bkt", "hibernaut")
		if !c.RequireSignedManifests {
			t.Fatal("expected NewClient to default RequireSignedManifests=true when GCS_REQUIRE_SIGNED_MANIFESTS is unset")
		}

		srv, _ := newFakeGCSServer(t)
		c.BaseURL = srv.URL
		t.Setenv("GCE_ACCESS_TOKEN", "fake-token")

		// Seed an unsigned state.json via an explicit unsigned client and verify default client rejects it.
		unsignedWriter := NewClient("sec-default-bkt", "hibernaut")
		unsignedWriter.BaseURL = srv.URL
		unsignedWriter.RequireSignedManifests = false
		if err := unsignedWriter.SaveWorkloadState(ctx, WorkloadState{
			LogicalKey:     "default/unsigned-job",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "unsigned-job",
			LastSnapshotID: "1234-snap-1790000000",
			Phase:          "Migrating",
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatalf("unsigned SaveWorkloadState failed: %v", err)
		}

		_, err := c.LoadWorkloadState(ctx, "default/unsigned-job")
		if err == nil || !strings.Contains(err.Error(), "missing required HMAC-SHA256 signature") {
			t.Fatalf("expected fail-secure rejection of unsigned state.json, got err=%v", err)
		}
	})

	t.Run("WorkloadState HibernautUID and OwnerUID round-trip and HMAC tamper detection", func(t *testing.T) {
		srv, backend := newFakeGCSServer(t)
		t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
		key := []byte("rc14-hmac-key-0123456789abcdef01")

		c := NewClient("uid-bkt", "hibernaut")
		c.BaseURL = srv.URL
		c.SetManifestHMACKeys(key, nil, true)

		now := time.Now().UTC().Truncate(time.Second)
		orig := WorkloadState{
			LogicalKey:     "ml/train-run",
			Namespace:      "ml",
			WorkloadKind:   "Job",
			WorkloadName:   "train-run",
			HibernautUID:   "uid-hib-v1",
			OwnerUID:       "uid-job-v1",
			ContainerName:  "trainer",
			LastSnapshotID: "abcd-snap-1790000001",
			SnapshotBucket: "uid-bkt",
			Phase:          "Migrating",
			UpdatedAt:      now,
		}
		if err := c.SaveWorkloadState(ctx, orig); err != nil {
			t.Fatalf("SaveWorkloadState failed: %v", err)
		}

		loaded, gen, err := c.LoadWorkloadStateWithGeneration(ctx, "ml/train-run")
		if err != nil || loaded == nil {
			t.Fatalf("LoadWorkloadStateWithGeneration failed: ws=%+v err=%v", loaded, err)
		}
		if loaded.HibernautUID != "uid-hib-v1" || loaded.OwnerUID != "uid-job-v1" {
			t.Fatalf("unexpected loaded UIDs: hibUID=%q ownerUID=%q gen=%q", loaded.HibernautUID, loaded.OwnerUID, gen)
		}

		// Tamper with HibernautUID without re-signing -> ComputeWorkloadStateHMAC must catch it.
		tampered := *loaded
		tampered.HibernautUID = "uid-hib-forged"
		rawTampered, _ := json.Marshal(tampered)
		crcB64 := encodeCRC32CBase64(crc32.Checksum(rawTampered, castagnoliTable))
		objName := c.workloadStateObjectName("ml/train-run")
		backend.mu.Lock()
		backend.buckets["uid-bkt"][objName] = fakeGCSObject{
			data:    rawTampered,
			crc32c:  crcB64,
			created: now,
		}
		backend.mu.Unlock()

		if _, tErr := c.LoadWorkloadState(ctx, "ml/train-run"); tErr == nil || !strings.Contains(tErr.Error(), "HMAC-SHA256 verification failed") {
			t.Fatalf("expected HMAC tamper rejection when HibernautUID is mutated, got err=%v", tErr)
		}
	})
}
