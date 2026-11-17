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
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAlpha11ReferencedWorkloadSnapshotsSkipsExpiredObjectBeforeDownload(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	client := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	client.RetryMaxAttempts = 1
	hmacKey := []byte("alpha11-state-hmac-0123456789abc")
	client.SetManifestHMACKey(hmacKey, true)

	now := time.Now().UTC()

	seedStateWithObjectMetaTime := func(logicalKey string, raw []byte, objMetaTime time.Time) string {
		objName := client.workloadStateObjectName(logicalKey)
		fake.mu.Lock()
		if fake.buckets["state-bkt"] == nil {
			fake.buckets["state-bkt"] = make(map[string]faultStoredObject)
		}
		fake.nextGeneration++
		cp := append([]byte(nil), raw...)
		fake.buckets["state-bkt"][objName] = faultStoredObject{
			data:       cp,
			crc32c:     encodeCRC32CBase64(crc32.Checksum(cp, castagnoliTable)),
			generation: fake.nextGeneration,
			created:    objMetaTime,
		}
		fake.mu.Unlock()
		return objName
	}

	// 1. Seed a 5-day-old Suspended state and a 6-day-old Migrating state (< 7d MultiKueue TTL).
	// Even when caller passes maxAge=24h, maxObjectAge is clamped to >=7d so neither may be skipped early!
	require.NoError(t, client.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:     "default/suspended-5d",
		Namespace:      "default",
		LastSnapshotID: "snap-suspended-5d",
		Phase:          "Suspended",
		UpdatedAt:      now.Add(-5 * 24 * time.Hour),
	}))
	suspObj := client.workloadStateObjectName("default/suspended-5d")
	fake.mu.Lock()
	sEntry := fake.buckets["state-bkt"][suspObj]
	sEntry.created = now.Add(-5 * 24 * time.Hour)
	fake.buckets["state-bkt"][suspObj] = sEntry
	fake.mu.Unlock()

	require.NoError(t, client.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey:     "default/migrating-6d",
		Namespace:      "default",
		LastSnapshotID: "snap-migrating-6d",
		Phase:          "Migrating",
		UpdatedAt:      now.Add(-6 * 24 * time.Hour),
	}))
	migObj := client.workloadStateObjectName("default/migrating-6d")
	fake.mu.Lock()
	mEntry := fake.buckets["state-bkt"][migObj]
	mEntry.created = now.Add(-6 * 24 * time.Hour)
	fake.buckets["state-bkt"][migObj] = mEntry
	fake.mu.Unlock()

	// 2. Seed an 8-day-old (> 7d) expired state.json with corrupt JSON AND arm an HTTP 500 download fault on it.
	// Because its GCS metadata timestamp exceeds max(24h, 7d), ReferencedWorkloadSnapshots MUST skip it
	// before calling downloadOptionalBytesWithRetry!
	expiredObj := seedStateWithObjectMetaTime("default/ancient-expired-8d", []byte(`{"corrupt":`), now.Add(-8*24*time.Hour))
	fake.addRule(gcsFaultRule{
		Op:             "download",
		PathContains:   expiredObj,
		Kind:           faultHTTPStatus,
		StatusCode:     http.StatusInternalServerError,
		RemainingCount: 5,
	})

	downloadsBefore := fake.opCount("download")
	refs, err := client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	require.NoError(t, err)
	downloadsAfter := fake.opCount("download")

	require.True(t, refs["snap-suspended-5d"], "5d-old Suspended WorkloadState must be downloaded and retained (<7d)")
	require.True(t, refs["snap-migrating-6d"], "6d-old Migrating WorkloadState must be downloaded and retained (<7d)")
	require.Equal(t, 2, downloadsAfter-downloadsBefore, "expected exactly 2 state.json downloads (skipping 8d-expired object before GET)")

	// 3. Verify that an active (<7d) tampered state.json is STILL downloaded and fails closed.
	activeTamperedBytes, _ := json.Marshal(WorkloadState{
		LogicalKey:     "default/active-tampered",
		Namespace:      "default",
		LastSnapshotID: "snap-attacker",
		Phase:          "Migrating",
		UpdatedAt:      now.Add(-1 * time.Hour),
		HMACSHA256:     "0000000000000000000000000000000000000000000000000000000000000000",
	})
	seedStateWithObjectMetaTime("default/active-tampered", activeTamperedBytes, now.Add(-1*time.Hour))
	_, err = client.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
	require.Error(t, err)
	require.Contains(t, err.Error(), "verify workload state")
}
