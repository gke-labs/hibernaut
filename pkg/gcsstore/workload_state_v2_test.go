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
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/stretchr/testify/require"
)

func TestWorkloadStateV2CodecAndStrictVerification(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key1 := []byte("workload-state-key-one-012345678")
	key2 := []byte("workload-state-key-two-012345678")
	now := time.Date(2026, 12, 24, 10, 0, 0, 123456789, time.UTC)

	c1 := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	c1.RetryMaxAttempts = 1
	c1.SetManifestHMACKey(key1, true)

	// 1. Pure v1 state stays byte-identical (no ext, no hmacV2) and verifies as V1Verified && !V2Verified.
	base := WorkloadState{
		LogicalKey:     "default/job-v1",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "job-v1",
		LastSnapshotID: "snap-1",
		SnapshotBucket: "state-bkt",
		Phase:          "Migrating",
		UpdatedAt:      now,
	}
	wantV1Sig, err := ComputeWorkloadStateHMAC(base, key1)
	require.NoError(t, err)
	require.NoError(t, c1.SaveWorkloadState(ctx, base))
	gotV1, err := c1.LoadWorkloadState(ctx, base.LogicalKey)
	require.NoError(t, err)
	require.True(t, gotV1.V1Verified)
	require.False(t, gotV1.V2Verified)
	require.Nil(t, gotV1.Ext)
	require.Empty(t, gotV1.HMACV2)
	require.Equal(t, wantV1Sig, gotV1.HMACSHA256)

	// 2. v2 state keeps hmacSha256 identical to v1 and verifies with rotated previous key.
	stV2 := base
	stV2.LogicalKey = "default/job-v2"
	wantV2V1Sig, err := ComputeWorkloadStateHMAC(stV2, key1)
	require.NoError(t, err)
	stV2.Ext = &WorkloadStateExt{
		V:              WorkloadStateExtVersion,
		TemplateHashV2: "th2-0123456789abcdef0123456789abcdef01234567",
		ResetEpoch:     3,
		Slots: []WorkloadStateSlot{{
			SnapshotID:            "snap-1",
			Bucket:                "state-bkt",
			Attempts:              2,
			Interruptions:         1,
			PostRestoreCrashCount: 1,
			Reason:                "restore-failed",
		}},
	}
	saved, err := c1.SaveWorkloadStateWithOptions(ctx, stV2, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Equal(t, wantV2V1Sig, saved.HMACSHA256)
	require.NotEmpty(t, saved.HMACV2)

	cRot := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	cRot.RetryMaxAttempts = 1
	cRot.SetManifestHMACKeys(key2, key1, true)
	gotV2, err := cRot.LoadWorkloadState(ctx, stV2.LogicalKey)
	require.NoError(t, err)
	require.True(t, gotV2.V1Verified)
	require.True(t, gotV2.V2Verified)
	require.Equal(t, uint64(3), gotV2.Ext.ResetEpoch)
	require.Len(t, gotV2.Ext.Slots, 1)
	require.Equal(t, int64(2), gotV2.Ext.Slots[0].Attempts)

	// 3. Partial presence, bad hmacV2, wrong key, updatedAt tamper, ext.v != 2, and unknown ext field all fail
	// with the exact same tampered error as a bad v1 signature.
	wantTampered := workloadStateTamperedError(stV2.LogicalKey).Error()
	rawSaved, err := json.Marshal(saved)
	require.NoError(t, err)
	wrongKeyV2, err := ComputeWorkloadStateHMACV2(*saved, key2)
	require.NoError(t, err)

	mutateAndCheck := func(name string, mutate func(m map[string]any), wantOK bool) {
		t.Helper()
		var m map[string]any
		require.NoError(t, json.Unmarshal(rawSaved, &m))
		mutate(m)
		b, err := json.Marshal(m)
		require.NoError(t, err)
		fake.seedObject("state-bkt", c1.workloadStateObjectName(stV2.LogicalKey), b)
		_, err = cRot.LoadWorkloadState(ctx, stV2.LogicalKey)
		if wantOK {
			require.NoError(t, err, name)
		} else {
			require.EqualError(t, err, wantTampered, name)
		}
	}
	mutateAndCheck("ext_without_hmacV2", func(m map[string]any) { delete(m, "hmacV2") }, false)
	mutateAndCheck("hmacV2_without_ext", func(m map[string]any) { delete(m, "ext") }, false)
	mutateAndCheck("ext_null_only", func(m map[string]any) { m["ext"] = nil; delete(m, "hmacV2") }, false)
	mutateAndCheck("hmacV2_empty_only", func(m map[string]any) { delete(m, "ext"); m["hmacV2"] = "" }, false)
	mutateAndCheck("bad_hmacV2", func(m map[string]any) { m["hmacV2"] = strings.Repeat("0", 64) }, false)
	mutateAndCheck("hmacV2_different_key", func(m map[string]any) { m["hmacV2"] = wrongKeyV2 }, false)
	mutateAndCheck("ext_v3", func(m map[string]any) { m["ext"].(map[string]any)["v"] = 3 }, false)
	mutateAndCheck("ext_unknown_field", func(m map[string]any) { m["ext"].(map[string]any)["extra"] = 1 }, false)
	mutateAndCheck("updatedAt_tampered", func(m map[string]any) { m["updatedAt"] = now.Add(time.Second).Format(time.RFC3339Nano) }, false)
	mutateAndCheck("sibling_extV3_forward_compat", func(m map[string]any) { m["extV3"] = map[string]any{"v": 3}; m["hmacV3"] = "abc" }, true)
}

func TestWorkloadStateV2MergeResetEpochAndCorruptPrior(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-merge-key-0123456")
	c := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	c.RetryMaxAttempts = 1
	c.SetManifestHMACKey(key, true)
	now := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)

	var warnCount atomic.Int64
	SetWorkloadStateWarnLogger(func(_, _, _ string, _ error) { warnCount.Add(1) })
	defer SetWorkloadStateWarnLogger(nil)

	// Corrupt prior fails same-snapshot merge under RequireSignedManifests, logs + increments metric.
	corruptKey := "default/corrupt-job"
	fake.seedObject("state-bkt", c.workloadStateObjectName(corruptKey), []byte(`{"lastSnapshotID":`))
	err := c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", UpdatedAt: now,
	})
	require.Error(t, err)
	require.GreaterOrEqual(t, warnCount.Load(), int64(1))
	rr := httptest.NewRecorder()
	metrics.Default().Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	require.Contains(t, rr.Body.String(), `hibernaut_workload_state_malformed_prior_total{reason="unmarshal"}`)

	// Fresh NewSnapshotCommit may replace corrupt prior and bumps ResetEpoch to 1.
	saved, err := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating",
		PreemptionCount: 1, UpdatedAt: now,
		Ext: &WorkloadStateExt{V: 2, TemplateHashV2: "th2-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
	}, WorkloadStateSaveOptions{NewSnapshotCommit: true})
	require.NoError(t, err)
	require.Equal(t, uint64(1), saved.Ext.ResetEpoch)

	// Same-epoch merge with InheritResetEpoch takes max per slot and keeps exhausted sticky.
	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating",
		PreemptionCount: 1, UpdatedAt: now.Add(time.Second),
		Ext: &WorkloadStateExt{V: 2, Slots: []WorkloadStateSlot{{
			SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 3, Interruptions: 2, Exhausted: true, Reason: "SecurityFingerprintMismatch",
		}}},
	}, WorkloadStateSaveOptions{InheritResetEpoch: true})
	require.NoError(t, err)
	require.Equal(t, uint64(1), saved.Ext.ResetEpoch)
	require.Equal(t, "th2-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", saved.Ext.TemplateHashV2)

	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating",
		PreemptionCount: 1, UpdatedAt: now.Add(2 * time.Second),
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []WorkloadStateSlot{{
			SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 1, Interruptions: 4, Exhausted: false,
		}}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	slot, ok := saved.Ext.FindSlot("snap-1", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(3), slot.Attempts)
	require.Equal(t, int64(4), slot.Interruptions)
	require.True(t, slot.Exhausted)
	require.Equal(t, "SecurityFingerprintMismatch", slot.Reason)

	// v1-style save (Ext == nil) preserves existing Ext and does NOT bump ResetEpoch on Resumed.
	require.NoError(t, c.SaveWorkloadState(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
		PreemptionCount: 1, UpdatedAt: now.Add(3 * time.Second),
	}))
	afterResumed, err := c.LoadWorkloadState(ctx, corruptKey)
	require.NoError(t, err)
	require.Equal(t, uint64(1), afterResumed.Ext.ResetEpoch)
	slot, ok = afterResumed.Ext.FindSlot("snap-1", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(3), slot.Attempts)

	// Healthy-window BumpResetEpoch increments epoch to 2 and clears snap-1 slot; stale epoch 1 write is ignored.
	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
		PreemptionCount: 1, UpdatedAt: now.Add(65 * time.Second),
	}, WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true})
	require.NoError(t, err)
	require.Equal(t, uint64(2), saved.Ext.ResetEpoch)
	require.Empty(t, saved.Ext.Slots)

	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating",
		PreemptionCount: 1, UpdatedAt: now.Add(66 * time.Second),
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []WorkloadStateSlot{{
			SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 5, Exhausted: true,
		}}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), saved.Ext.ResetEpoch)
	require.Empty(t, saved.Ext.Slots)

	// OnlyIfExists does not resurrect a missing state.json.
	missing, err := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/deleted-job", LastSnapshotID: "snap-x", SnapshotBucket: "state-bkt", Phase: "Resumed", UpdatedAt: now,
	}, WorkloadStateSaveOptions{BumpResetEpoch: true, OnlyIfExists: true})
	require.NoError(t, err)
	require.Nil(t, missing)

	// Stale epoch 1 SecurityFingerprintMismatch for mergedLastID is NOT dropped when exEpoch > inEpoch.
	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: corruptKey, LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Failed",
		PreemptionCount: 1, UpdatedAt: now.Add(67 * time.Second),
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []WorkloadStateSlot{{
			SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 1, Exhausted: true,
			Reason: WorkloadStateReasonSecurityFingerprintMismatch,
		}}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), saved.Ext.ResetEpoch)
	secSlot, ok := saved.Ext.FindSlot("snap-1", "state-bkt")
	require.True(t, ok)
	require.True(t, secSlot.Exhausted)
	require.Equal(t, WorkloadStateReasonSecurityFingerprintMismatch, secSlot.Reason)

	// Non-bump inEpoch > exEpoch must NOT advance ResetEpoch or wipe existing durable slots.
	highKey := "default/high-epoch-job"
	_, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: highKey, LastSnapshotID: "snap-2", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-1", PreviousSnapshotBucket: "state-bkt",
		Phase: "Migrating", PreemptionCount: 1, UpdatedAt: now,
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []WorkloadStateSlot{
			{SnapshotID: "snap-2", Bucket: "state-bkt", Attempts: 3},
			{SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 4},
		}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: highKey, LastSnapshotID: "snap-2", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-1", PreviousSnapshotBucket: "state-bkt",
		Phase: "Migrating", PreemptionCount: 1, UpdatedAt: now.Add(time.Second),
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 5, Slots: []WorkloadStateSlot{
			{SnapshotID: "snap-2", Bucket: "state-bkt", Attempts: 1, Interruptions: 6},
		}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), saved.Ext.ResetEpoch)
	s2, ok := saved.Ext.FindSlot("snap-2", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(3), s2.Attempts)
	require.Equal(t, int64(6), s2.Interruptions)
	require.False(t, s2.Exhausted, "6 interruptions are exempt and must not auto-exhaust")
	s1, ok := saved.Ext.FindSlot("snap-1", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(4), s1.Attempts)
}

func TestWorkloadStateV2NoKeyModeAndVerificationFlags(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-nokey-01234567890")
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	noKey := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	noKey.RetryMaxAttempts = 1

	// No-key writer omits both ext and hmacV2 (legacy-only v1), and round-trips through a
	// key-enabled reader configured to allow unsigned legacy v1.
	saved, err := noKey.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/nokey-job", Namespace: "default", WorkloadKind: "Job", WorkloadName: "nokey-job",
		LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 1,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2}},
		},
	}, WorkloadStateSaveOptions{NewSnapshotCommit: true})
	require.NoError(t, err)
	require.Nil(t, saved.Ext)
	require.Empty(t, saved.HMACV2)
	require.Empty(t, saved.HMACSHA256)

	keyedLegacyOK := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	keyedLegacyOK.RetryMaxAttempts = 1
	keyedLegacyOK.SetManifestHMACKey(key, false)
	got, err := keyedLegacyOK.LoadWorkloadState(ctx, "default/nokey-job")
	require.NoError(t, err)
	require.Nil(t, got.Ext)
	require.Empty(t, got.HMACV2)
	require.False(t, got.V1Verified)
	require.False(t, got.V2Verified)

	// No-key reader rejects partial v2 pairs consistently.
	partialKey := "default/partial-job"
	wantTampered := workloadStateTamperedError(partialKey).Error()
	for name, body := range map[string]string{
		"unsigned_ext_only":    `{"logicalKey":"default/partial-job","lastSnapshotID":"s1","ext":{"v":2}}`,
		"unsigned_hmacv2_only": `{"logicalKey":"default/partial-job","lastSnapshotID":"s1","hmacV2":"deadbeef"}`,
		"signed_ext_no_hmacv2": `{"logicalKey":"default/partial-job","lastSnapshotID":"s1","hmacSha256":"abcd","ext":{"v":2}}`,
		"signed_hmacv2_no_ext": `{"logicalKey":"default/partial-job","lastSnapshotID":"s1","hmacSha256":"abcd","hmacV2":"deadbeef"}`,
	} {
		fake.seedObject("state-bkt", noKey.workloadStateObjectName(partialKey), []byte(body))
		_, err := noKey.LoadWorkloadState(ctx, partialKey)
		require.EqualError(t, err, wantTampered, name)
	}

	// No-key writer refuses to silently overwrite an existing signed v2 record as unsigned.
	keyedStrict := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	keyedStrict.RetryMaxAttempts = 1
	keyedStrict.SetManifestHMACKey(key, true)
	signed, err := keyedStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/signed-v2", Namespace: "default", WorkloadKind: "Job", WorkloadName: "signed-v2",
		LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", UpdatedAt: now,
		Ext: &WorkloadStateExt{V: 2, ResetEpoch: 2, Slots: []WorkloadStateSlot{{SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 3}}},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	_, err = noKey.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/signed-v2", Namespace: "default", WorkloadKind: "Job", WorkloadName: "signed-v2",
		LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed", UpdatedAt: now.Add(time.Second),
	}, WorkloadStateSaveOptions{})
	require.ErrorContains(t, err, "refusing to overwrite signed WorkloadState v2")
	stillSigned, err := keyedStrict.LoadWorkloadState(ctx, "default/signed-v2")
	require.NoError(t, err)
	require.True(t, stillSigned.V2Verified)
	require.Equal(t, uint64(2), stillSigned.Ext.ResetEpoch)

	// Failed hmacV2 verification clears V1Verified as well as V2Verified.
	badV2 := *signed
	badV2.HMACV2 = strings.Repeat("0", 64)
	err = keyedStrict.verifyWorkloadStateSignatureWithResult(&badV2, false)
	require.EqualError(t, err, workloadStateTamperedError(badV2.LogicalKey).Error())
	require.True(t, IsWorkloadStateIntegrityError(err))
	require.False(t, IsWorkloadStateIntegrityError(context.DeadlineExceeded))
	require.False(t, badV2.V1Verified)
	require.False(t, badV2.V2Verified)

	// No-key client with RequireSignedManifests must also refuse to downgrade a
	// signed v2 record to unsigned v1 even on NewSnapshotCommit.
	noKeyStrict := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	noKeyStrict.RetryMaxAttempts = 1
	noKeyStrict.RequireSignedManifests = true
	_, err = noKeyStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/signed-v2", Namespace: "default", WorkloadKind: "Job", WorkloadName: "signed-v2",
		LastSnapshotID: "snap-2", SnapshotBucket: "state-bkt", Phase: "Migrating", UpdatedAt: now.Add(2 * time.Second),
	}, WorkloadStateSaveOptions{NewSnapshotCommit: true})
	require.ErrorContains(t, err, "refusing to overwrite signed WorkloadState v2")
	stillSigned, err = keyedStrict.LoadWorkloadState(ctx, "default/signed-v2")
	require.NoError(t, err)
	require.True(t, stillSigned.V2Verified)
	require.Equal(t, "snap-1", stillSigned.LastSnapshotID)
	require.Equal(t, uint64(2), stillSigned.Ext.ResetEpoch)

	// SecurityFingerprintMismatch exhaustion reason takes precedence over generic
	// exhaustion reasons regardless of merge order.
	secSlot := WorkloadStateSlot{
		SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2,
		Exhausted: true, Reason: WorkloadStateReasonSecurityFingerprintMismatch,
	}
	genSlot := WorkloadStateSlot{
		SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 6,
		Exhausted: true, Reason: "RestoreAttemptsExhausted",
	}
	mergedAB := mergeWorkloadStateSlot(secSlot, genSlot)
	require.Equal(t, int64(6), mergedAB.Attempts)
	require.True(t, mergedAB.Exhausted)
	require.Equal(t, WorkloadStateReasonSecurityFingerprintMismatch, mergedAB.Reason)
	mergedBA := mergeWorkloadStateSlot(genSlot, secSlot)
	require.Equal(t, WorkloadStateReasonSecurityFingerprintMismatch, mergedBA.Reason)

	// Signed empty Failed records retain TemplateHashV2 (from incoming or existing),
	// while non-Failed empty records blank it.
	const th1 = "th2-1111111111111111111111111111111111111111"
	const th2 = "th2-2222222222222222222222222222222222222222"
	_, err = keyedStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/dep-empty", Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep-empty",
		LastSnapshotID: "snap-d1", SnapshotBucket: "state-bkt", Phase: "Suspended", UpdatedAt: now,
		Ext: &WorkloadStateExt{V: 2, TemplateHashV2: th1, ResetEpoch: 1},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	emptyFailed, err := keyedStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/dep-empty", Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep-empty",
		LastSnapshotID: "", Phase: "Failed", FallbackPolicy: "Fail", UpdatedAt: now.Add(time.Second),
	}, WorkloadStateSaveOptions{ExcludedSnapshotIDs: []string{"snap-d1"}})
	require.NoError(t, err)
	require.NotNil(t, emptyFailed.Ext)
	require.Equal(t, th1, emptyFailed.Ext.TemplateHashV2)

	emptyFailedNew, err := keyedStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/dep-empty", Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep-empty",
		LastSnapshotID: "", Phase: "Failed", FallbackPolicy: "Fail", UpdatedAt: now.Add(2 * time.Second),
		Ext: &WorkloadStateExt{V: 2, TemplateHashV2: th2},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Equal(t, th2, emptyFailedNew.Ext.TemplateHashV2)

	emptyPending, err := keyedStrict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: "default/dep-empty", Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep-empty",
		LastSnapshotID: "", Phase: "Pending", UpdatedAt: now.Add(3 * time.Second),
		Ext: &WorkloadStateExt{V: 2, TemplateHashV2: th2},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Empty(t, emptyPending.Ext.TemplateHashV2)
}

func TestWorkloadStateV2SecuritySlotOnlyAndPreserveSelection(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-sec-key-012345678")
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	const th1 = "th2-1111111111111111111111111111111111111111"
	const th2 = "th2-2222222222222222222222222222222222222222"

	strict := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	strict.RetryMaxAttempts = 1
	strict.SetManifestHMACKey(key, true)

	lenient := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	lenient.RetryMaxAttempts = 1
	lenient.SetManifestHMACKey(key, false)

	// 1. SecuritySlotOnly implies OnlyIfExists and skips missing or unverified priors.
	secIn := WorkloadState{
		LogicalKey: "default/sec-missing", Namespace: "default", WorkloadKind: "Job", WorkloadName: "sec",
		HibernautUID: "A", OwnerUID: "owner-A", LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		Phase: "Migrating", UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{{
				SnapshotID: "snap-n", Bucket: "state-bkt", Attempts: 1,
				Exhausted: true, Reason: WorkloadStateReasonSecurityFingerprintMismatch,
			}},
		},
	}
	res, err := strict.SaveWorkloadStateWithOptions(ctx, secIn, WorkloadStateSaveOptions{SecuritySlotOnly: true})
	require.NoError(t, err)
	require.Nil(t, res)

	badKey := "default/sec-unverified"
	badObj := lenient.workloadStateObjectName(badKey)
	fake.seedObject("state-bkt", badObj, []byte(`{"logicalKey":"default/sec-unverified","hmacSha256":"bad"}`))
	secBad := secIn
	secBad.LogicalKey = badKey
	res, err = lenient.SaveWorkloadStateWithOptions(ctx, secBad, WorkloadStateSaveOptions{SecuritySlotOnly: true})
	require.NoError(t, err)
	require.Nil(t, res)
	_, loadErr := lenient.LoadWorkloadState(ctx, badKey)
	require.Error(t, loadErr)

	// 2. SecuritySlotOnly with excluded Previous (and non-excluded Last, 0 kept slots)
	// starts from CAS-current existing, clears excluded Previous, and preserves metadata/TemplateHashV2.
	const exclKey = "default/sec-excl"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: exclKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "sec-excl",
		HibernautUID: "C", OwnerUID: "owner-C", Phase: "Resumed",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-old", PreviousSnapshotBucket: "state-bkt", PreviousSnapshotCreatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		UpdatedAt: now.Add(-10 * time.Second),
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3, TemplateHashV2: th1,
			Slots: []WorkloadStateSlot{
				{SnapshotID: "snap-n", Bucket: "state-bkt", Attempts: 1},
				{SnapshotID: "snap-old", Bucket: "state-bkt", Attempts: 2},
			},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err := strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: exclKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "sec-excl",
		HibernautUID: "B", OwnerUID: "owner-B", Phase: "Migrating",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-stale-b", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now,
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3, TemplateHashV2: th2},
	}, WorkloadStateSaveOptions{SecuritySlotOnly: true, ExcludedSnapshotIDs: []string{"snap-old"}})
	require.NoError(t, err)
	require.Equal(t, "C", saved.HibernautUID)
	require.Equal(t, "owner-C", saved.OwnerUID)
	require.Equal(t, "Resumed", saved.Phase)
	require.Equal(t, now.Add(-10*time.Second).Add(time.Millisecond).UTC(), saved.UpdatedAt)
	require.Equal(t, "snap-n", saved.LastSnapshotID)
	require.Empty(t, saved.PreviousSnapshotID)
	require.Empty(t, saved.PreviousSnapshotBucket)
	require.Empty(t, saved.PreviousSnapshotCreatedAt)
	require.Equal(t, th1, saved.Ext.TemplateHashV2)
	require.Equal(t, uint64(3), saved.Ext.ResetEpoch)
	require.Len(t, saved.Ext.Slots, 1)
	require.Equal(t, "snap-n", saved.Ext.Slots[0].SnapshotID)

	// 3. SecuritySlotOnly at exEpoch <= inEpoch matches Previous and merges only
	// Exhausted SecurityFingerprintMismatch; at exEpoch > inEpoch it skips Previous.
	const prevSecKey = "default/sec-prev"
	cUpdated := now.Add(-5 * time.Second)
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: prevSecKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "sec-prev",
		HibernautUID: "C", OwnerUID: "owner-C", Phase: "Resumed",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: cUpdated,
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	prevSecIn := WorkloadState{
		LogicalKey: prevSecKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "sec-prev",
		HibernautUID: "A", OwnerUID: "owner-A", Phase: "Migrating",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 2,
			Slots: []WorkloadStateSlot{
				{SnapshotID: "snap-n", Bucket: "state-bkt", Attempts: 4, Reason: "restore-failed"},
				{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 2, Exhausted: true, Reason: WorkloadStateReasonSecurityFingerprintMismatch},
			},
		},
	}
	// Older epoch (2 < 3): Previous-only security slot is skipped.
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, prevSecIn, WorkloadStateSaveOptions{SecuritySlotOnly: true})
	require.NoError(t, err)
	require.Empty(t, saved.Ext.Slots)
	// Equal epoch (3 == 3): Previous security slot merges, non-security Last slot is dropped.
	prevSecIn.Ext.ResetEpoch = 3
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, prevSecIn, WorkloadStateSaveOptions{SecuritySlotOnly: true})
	require.NoError(t, err)
	require.Equal(t, "C", saved.HibernautUID)
	require.True(t, saved.UpdatedAt.Equal(cUpdated))
	require.Len(t, saved.Ext.Slots, 1)
	require.Equal(t, "snap-p", saved.Ext.Slots[0].SnapshotID)
	require.True(t, saved.Ext.Slots[0].Exhausted)
	require.Equal(t, WorkloadStateReasonSecurityFingerprintMismatch, saved.Ext.Slots[0].Reason)

	// 4. PreserveExistingSelection handles empty-Last Failed halt, empty-Last with matching
	// Previous (verify error/missing/ok), and mid-CAS flip to empty re-verifying P.
	makePrevIn := func(lk string) WorkloadState {
		return WorkloadState{
			LogicalKey: lk, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep",
			HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "trainer", Phase: "Migrating",
			PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
			PreviousSnapshotCreatedAt: now.Add(-20 * time.Minute).Format(time.RFC3339),
			UpdatedAt:                 now,
			Ext: &WorkloadStateExt{
				V: 2, ResetEpoch: 3, TemplateHashV2: th2,
				Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 2}},
			},
		}
	}
	const failedKey = "default/pres-failed"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: failedKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep",
		HibernautUID: "B", Phase: "Failed", LastSnapshotID: "",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3, TemplateHashV2: th1},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, makePrevIn(failedKey), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			t.Fatal("should not verify or overwrite terminal Failed empty-Last state")
			return "", "", false, nil
		},
	})
	require.NoError(t, err)
	require.Empty(t, saved.LastSnapshotID)
	require.Equal(t, "Failed", saved.Phase)

	const emptyPrevKey = "default/pres-empty-prev"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: emptyPrevKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep",
		HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	_, err = strict.SaveWorkloadStateWithOptions(ctx, makePrevIn(emptyPrevKey), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "", "", false, context.DeadlineExceeded
		},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, makePrevIn(emptyPrevKey), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "", "", false, nil
		},
	})
	require.NoError(t, err)
	require.Empty(t, saved.LastSnapshotID)
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, makePrevIn(emptyPrevKey), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		NewSnapshotCommit:         true, // must be ignored under PreserveExistingSelection
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "trainer", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, "snap-p", saved.LastSnapshotID)
	require.Empty(t, saved.PreviousSnapshotID)
	require.Equal(t, uint64(3), saved.Ext.ResetEpoch)
	require.Equal(t, th2, saved.Ext.TemplateHashV2)
	slot, ok := saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(2), slot.Attempts)

	// Mid-CAS flip from Last=snap-n to empty-Last (Previous=snap-p) re-verifies P on retry.
	const flipKey = "default/pres-flip"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: flipKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep",
		HibernautUID: "A", Phase: "Migrating",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3, TemplateHashV2: th1},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	var flipped atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "pres-flip") && flipped.CompareAndSwap(false, true) {
			_, sErr := strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
				LogicalKey: flipKey, Namespace: "default", WorkloadKind: "Deployment", WorkloadName: "dep",
				HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "",
				PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
				UpdatedAt: now.Add(-time.Second),
				Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3},
			}, WorkloadStateSaveOptions{ExcludedSnapshotIDs: []string{"snap-n"}})
			if sErr != nil {
				t.Errorf("flip save: %v", sErr)
			}
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		fake.serveHTTP(w, r)
	}))
	defer proxy.Close()
	flipCli := newTestGCSClient(proxy, "state-bkt", "hibernaut", 64*1024)
	flipCli.RetryMaxAttempts = 1
	flipCli.SetManifestHMACKey(key, true)
	var verifyCalls atomic.Int32
	saved, err = flipCli.SaveWorkloadStateWithOptions(ctx, makePrevIn(flipKey), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			verifyCalls.Add(1)
			return "", "", false, nil // P disappeared before the retry; must not write
		},
	})
	require.NoError(t, err)
	require.True(t, flipped.Load())
	require.Equal(t, int32(1), verifyCalls.Load())
	require.Empty(t, saved.LastSnapshotID)
}

func TestWorkloadStateV2PreserveSelectionSymmetricMissingBucket(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-sym-key-012345678")
	now := time.Date(2026, 12, 24, 13, 0, 0, 0, time.UTC)

	var posts atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
			posts.Add(1)
		}
		fake.serveHTTP(w, r)
	}))
	defer proxy.Close()

	cli := newTestGCSClient(proxy, "state-bkt", "hibernaut", 64*1024)
	cli.RetryMaxAttempts = 1
	cli.SetManifestHMACKey(key, true)

	makeIn := func(lk, prevBkt, cont string, att, intr int64) WorkloadState {
		return WorkloadState{
			LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
			HibernautUID: "A", OwnerUID: "owner-A", ContainerName: cont, Phase: "Migrating",
			PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: prevBkt,
			UpdatedAt: now,
			Ext: &WorkloadStateExt{
				V: 2, ResetEpoch: 3,
				Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: prevBkt, Attempts: att, Interruptions: intr}},
			},
		}
	}

	// Case (a1): incoming omits bucket, stored Last=snap-p@state-bkt.
	// Verify transient error defers, !ok and mismatched resolved bucket skip with 0 POSTs,
	// and ok uses existing.ContainerName fallback and merges into (snap-p, state-bkt).
	const a1Key = "default/sym-a1"
	_, err := cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: a1Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "worker", Phase: "Migrating",
		LastSnapshotID: "snap-p", SnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 1, Interruptions: 3}},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)

	posts.Store(0)
	_, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(a1Key, "", "", 2, 1), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(_ context.Context, id, bkt, cont string) (string, string, bool, error) {
			require.Equal(t, "snap-p", id)
			require.Equal(t, "state-bkt", bkt)
			require.Equal(t, "worker", cont)
			return "", "", false, context.DeadlineExceeded
		},
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, posts.Load())

	for _, res := range []struct {
		bkt string
		ok  bool
	}{{"", false}, {"other-bkt", true}, {"", true}} {
		saved, sErr := cli.SaveWorkloadStateWithOptions(ctx, makeIn(a1Key, "", "", 2, 1), WorkloadStateSaveOptions{
			PreserveExistingSelection: true,
			VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
				return "worker", res.bkt, res.ok, nil
			},
		})
		require.NoError(t, sErr)
		slot, ok := saved.Ext.FindSlot("snap-p", "state-bkt")
		require.True(t, ok)
		require.Equal(t, int64(1), slot.Attempts)
		require.Zero(t, posts.Load())
	}

	saved, err := cli.SaveWorkloadStateWithOptions(ctx, makeIn(a1Key, "", "", 2, 1), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "worker", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, int32(1), posts.Load())
	slot, ok := saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(2), slot.Attempts)
	require.Equal(t, int64(3), slot.Interruptions)

	// Case (a2): incoming omits bucket, stored (Last=snap-n@state-bkt, Prev=snap-p@state-bkt).
	const a2Key = "default/sym-a2"
	_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: a2Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "trainer", Phase: "Migrating",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{
				{SnapshotID: "snap-n", Bucket: "state-bkt", Attempts: 1},
				{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 1, Interruptions: 2},
			},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(a2Key, "", "trainer", 3, 1), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "trainer", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, "snap-n", saved.LastSnapshotID)
	require.Equal(t, "state-bkt", saved.PreviousSnapshotBucket)
	slot, ok = saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(3), slot.Attempts)
	require.Equal(t, int64(2), slot.Interruptions)

	// Case (b1): incoming has bucket, stored Last=snap-p@"" carries prior (snap-p, "") slot.
	const b1Key = "default/sym-b1"
	_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: b1Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "trainer", Phase: "Migrating",
		LastSnapshotID: "snap-p", SnapshotBucket: "",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "", Attempts: 1, Interruptions: 4, PostRestoreCrashCount: 2}},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(b1Key, "state-bkt", "trainer", 4, 1), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(_ context.Context, _, bkt, _ string) (string, string, bool, error) {
			require.Equal(t, "state-bkt", bkt)
			return "trainer", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, "state-bkt", saved.SnapshotBucket)
	require.Len(t, saved.Ext.Slots, 1)
	slot, ok = saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(4), slot.Attempts)
	require.Equal(t, int64(4), slot.Interruptions)
	require.Equal(t, int64(2), slot.PostRestoreCrashCount)

	// Case (b2): incoming has bucket, stored (Last=snap-n@state-bkt, Prev=snap-p@"") carries prior slot.
	const b2Key = "default/sym-b2"
	_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: b2Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "trainer", Phase: "Migrating",
		LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{
				{SnapshotID: "snap-n", Bucket: "state-bkt", Attempts: 2},
				{SnapshotID: "snap-p", Bucket: "", Attempts: 3, Interruptions: 1},
			},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(b2Key, "state-bkt", "trainer", 2, 5), WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "trainer", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, "snap-n", saved.LastSnapshotID)
	require.Equal(t, "state-bkt", saved.PreviousSnapshotBucket)
	slot, ok = saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(3), slot.Attempts)
	require.Equal(t, int64(5), slot.Interruptions)
	nSlot, ok := saved.Ext.FindSlot("snap-n", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(2), nSlot.Attempts)

	// Case (c): empty-Last with missing bucket on either side carries/merges, while
	// conflicting non-empty buckets and terminal Failed never verify or write.
	for _, tc := range []struct {
		name      string
		exPrevBkt string
		inPrevBkt string
	}{
		{name: "stored-empty", exPrevBkt: "", inPrevBkt: "state-bkt"},
		{name: "incoming-empty", exPrevBkt: "state-bkt", inPrevBkt: ""},
	} {
		lk := "default/sym-c-" + tc.name
		_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
			LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
			HibernautUID: "A", OwnerUID: "owner-A", ContainerName: "trainer", Phase: "Migrating",
			PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: tc.exPrevBkt,
			UpdatedAt: now.Add(-10 * time.Second),
			Ext: &WorkloadStateExt{
				V: 2, ResetEpoch: 3,
				Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: tc.exPrevBkt, Attempts: 3, Interruptions: 1}},
			},
		}, WorkloadStateSaveOptions{})
		require.NoError(t, err)
		saved, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(lk, tc.inPrevBkt, "trainer", 2, 4), WorkloadStateSaveOptions{
			PreserveExistingSelection: true,
			VerifyPreviousSnapshotCommitted: func(_ context.Context, _, bkt, _ string) (string, string, bool, error) {
				require.Equal(t, "state-bkt", bkt)
				return "trainer", "state-bkt", true, nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, "snap-p", saved.LastSnapshotID)
		require.Equal(t, "state-bkt", saved.SnapshotBucket)
		slot, ok = saved.Ext.FindSlot("snap-p", "state-bkt")
		require.True(t, ok)
		require.Equal(t, int64(3), slot.Attempts)
		require.Equal(t, int64(4), slot.Interruptions)
	}

	const emptyConflictKey = "default/sym-empty-conflict"
	_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: emptyConflictKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second), Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	const emptyFailedKey = "default/sym-empty-failed"
	_, err = cli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: emptyFailedKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "B", Phase: "Failed", PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second), Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)

	posts.Store(0)
	for _, tc := range []struct {
		lk    string
		inBkt string
	}{
		{a1Key, "other-bkt"},
		{a2Key, "other-bkt"},
		{emptyConflictKey, "other-bkt"},
		{emptyFailedKey, ""},
	} {
		_, err = cli.SaveWorkloadStateWithOptions(ctx, makeIn(tc.lk, tc.inBkt, "trainer", 5, 5), WorkloadStateSaveOptions{
			PreserveExistingSelection: true,
			VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
				t.Fatalf("unexpected verify for %s", tc.lk)
				return "", "", false, nil
			},
		})
		require.NoError(t, err)
	}
	require.Zero(t, posts.Load())
}

func TestWorkloadStateV2FlagNormalizationAndUnsignedHMACClear(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-norm-key-01234567")
	now := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)

	strict := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	strict.RetryMaxAttempts = 1
	strict.SetManifestHMACKey(key, true)

	unsigned := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	unsigned.RetryMaxAttempts = 1

	// Corrupt prior under RequireSignedManifests must still fail even when
	// NewSnapshotCommit is passed alongside SecuritySlotOnly or PreserveExistingSelection.
	const corruptKey = "default/norm-corrupt"
	fake.seedObject("state-bkt", strict.workloadStateObjectName(corruptKey), []byte(`{not-json`))
	for _, opts := range []WorkloadStateSaveOptions{
		{SecuritySlotOnly: true, NewSnapshotCommit: true, BumpResetEpoch: true},
		{PreserveExistingSelection: true, NewSnapshotCommit: true, BumpResetEpoch: true},
	} {
		_, err := strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
			LogicalKey: corruptKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
			HibernautUID: "A", PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
			UpdatedAt: now,
			Ext: &WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 2}},
			},
		}, opts)
		require.Error(t, err)
	}

	// PreserveExistingSelection ignores NewSnapshotCommit/BumpResetEpoch before
	// isStaleEpochWriter (epoch 2 stays stale vs 3) and during empty-Last promotion.
	const staleKey = "default/norm-stale"
	_, err := strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: staleKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "B", Phase: "Resumed", LastSnapshotID: "snap-p", SnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err := strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: staleKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 2,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 4}},
		},
	}, WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		NewSnapshotCommit:         true,
		BumpResetEpoch:            true,
	})
	require.NoError(t, err)
	require.Equal(t, "B", saved.HibernautUID)
	require.Equal(t, uint64(3), saved.Ext.ResetEpoch)
	require.Empty(t, saved.Ext.Slots)

	const promoKey = "default/norm-promo"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: promoKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
		Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: promoKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", ContainerName: "trainer",
		PreviousSnapshotID: "snap-p", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-p", Bucket: "state-bkt", Attempts: 2}},
		},
	}, WorkloadStateSaveOptions{
		PreserveExistingSelection: true,
		NewSnapshotCommit:         true,
		BumpResetEpoch:            true,
		VerifyPreviousSnapshotCommitted: func(context.Context, string, string, string) (string, string, bool, error) {
			return "trainer", "state-bkt", true, nil
		},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(3), saved.Ext.ResetEpoch)
	slot, ok := saved.Ext.FindSlot("snap-p", "state-bkt")
	require.True(t, ok)
	require.Equal(t, int64(2), slot.Attempts)

	// SecuritySlotOnly clearing excluded Last ignores NewSnapshotCommit/BumpResetEpoch.
	saved, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: staleKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "snap-q", SnapshotBucket: "state-bkt",
		UpdatedAt: now, Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3},
	}, WorkloadStateSaveOptions{
		SecuritySlotOnly:    true,
		NewSnapshotCommit:   true,
		BumpResetEpoch:      true,
		ExcludedSnapshotIDs: []string{"snap-p"},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(3), saved.Ext.ResetEpoch)

	// Unsigned output clears stale HMACKeyID, HMACSHA256, HMACV2, Ext, and
	// verification flags, including when copying from a signed-v1 prior on
	// exclusion clear.
	const unsignedKey = "default/norm-unsigned"
	saved, err = unsigned.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: unsignedKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		UpdatedAt:  now,
		HMACKeyID:  "stale-key",
		HMACSHA256: "deadbeef",
		HMACV2:     "cafebabe",
		V1Verified: true,
		V2Verified: true,
		Ext:        &WorkloadStateExt{V: 2, ResetEpoch: 1},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	require.Nil(t, saved.Ext)
	require.Empty(t, saved.HMACKeyID)
	require.Empty(t, saved.HMACSHA256)
	require.Empty(t, saved.HMACV2)
	require.False(t, saved.V1Verified)
	require.False(t, saved.V2Verified)
	raw, nf, err := unsigned.downloadOptionalBytesWithRetry(ctx, unsigned.workloadStateObjectName(unsignedKey))
	require.NoError(t, err)
	require.False(t, nf)
	var rawMap map[string]any
	require.NoError(t, json.Unmarshal(raw, &rawMap))
	for _, field := range []string{"hmacKeyId", "hmacSha256", "hmacV2", "ext"} {
		_, present := rawMap[field]
		require.False(t, present, "unexpected field %s in unsigned state: %s", field, string(raw))
	}

	const v1Key = "default/norm-signed-v1"
	_, err = strict.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: v1Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		PreviousSnapshotID: "snap-old", PreviousSnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(-10 * time.Second),
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	unsignedWithPrev := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	unsignedWithPrev.RetryMaxAttempts = 1
	unsignedWithPrev.PreviousManifestHMACKey = append([]byte(nil), key...)
	saved, err = unsignedWithPrev.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: v1Key, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "B", Phase: "Migrating", LastSnapshotID: "snap-n", SnapshotBucket: "state-bkt",
		UpdatedAt: now, V1Verified: true, V2Verified: true,
	}, WorkloadStateSaveOptions{SecuritySlotOnly: true, ExcludedSnapshotIDs: []string{"snap-old"}})
	require.NoError(t, err)
	require.Empty(t, saved.PreviousSnapshotID)
	require.Empty(t, saved.HMACKeyID)
	require.Empty(t, saved.HMACSHA256)
	require.Empty(t, saved.HMACV2)
	require.False(t, saved.V1Verified)
	require.False(t, saved.V2Verified)

	// Unsigned client still refuses to overwrite a signed v2 record.
	_, err = unsigned.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: staleKey, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
		HibernautUID: "A", Phase: "Migrating", LastSnapshotID: "snap-q", SnapshotBucket: "state-bkt",
		UpdatedAt: now.Add(time.Minute),
	}, WorkloadStateSaveOptions{})
	require.ErrorContains(t, err, "refusing to overwrite signed WorkloadState v2")
}

func TestWorkloadStateV2HealthyResetCASGuard(t *testing.T) {
	ctx := context.Background()
	fake := newFaultInjectingGCSServer(t)
	key := []byte("workload-state-reset-guard-01234")
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	c := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	c.RetryMaxAttempts = 1
	c.SetManifestHMACKey(key, true)

	seed := func(logicalKey string, st WorkloadState) {
		t.Helper()
		st.LogicalKey = logicalKey
		st.Namespace = "default"
		st.WorkloadKind = "Job"
		st.WorkloadName = "job"
		if st.UpdatedAt.IsZero() {
			st.UpdatedAt = now
		}
		_, err := c.SaveWorkloadStateWithOptions(ctx, st, WorkloadStateSaveOptions{})
		require.NoError(t, err)
	}
	u64 := func(v uint64) *uint64 { return &v }
	baseSlot := WorkloadStateSlot{SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2, Interruptions: 1, PostRestoreCrashCount: 1}

	skipCases := []struct {
		name   string
		stored WorkloadState
		opts   WorkloadStateSaveOptions
	}{
		{
			name: "newer_snapshot_same_preemption_count",
			stored: WorkloadState{
				LastSnapshotID: "snap-2", SnapshotBucket: "state-bkt", Phase: "Migrating", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true},
		},
		{
			name: "bucket_mismatch",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "other-bkt", Phase: "Resumed", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true},
		},
		{
			name: "phase_failed",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Failed", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{baseSlot}},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true},
		},
		{
			name: "epoch_mismatch",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 4},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true, ExpectedResetEpoch: u64(3)},
		},
		{
			name: "new_attempt_charge",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{{
					SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 3, Interruptions: 1, PostRestoreCrashCount: 1,
				}}},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true, ExpectedResetEpoch: u64(3), ExpectedResetSlot: &baseSlot},
		},
		{
			name: "new_interruption_charge",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{{
					SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2, Interruptions: 2, PostRestoreCrashCount: 1,
				}}},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true, ExpectedResetEpoch: u64(3), ExpectedResetSlot: &baseSlot},
		},
		{
			name: "new_crash_charge",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{{
					SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2, Interruptions: 1, PostRestoreCrashCount: 2,
				}}},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true, ExpectedResetEpoch: u64(3), ExpectedResetSlot: &baseSlot},
		},
		{
			name: "new_security_exhaustion",
			stored: WorkloadState{
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed", PreemptionCount: 1,
				Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{{
					SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 2, Exhausted: true, Reason: WorkloadStateReasonSecurityFingerprintMismatch,
				}}},
			},
			opts: WorkloadStateSaveOptions{BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt", OnlyIfExists: true, ExpectedResetEpoch: u64(3), ExpectedResetSlot: &baseSlot},
		},
	}
	for _, tc := range skipCases {
		t.Run(tc.name, func(t *testing.T) {
			lk := "default/rg-" + tc.name
			seed(lk, tc.stored)
			skipped := false
			opts := tc.opts
			opts.ResetSkipped = &skipped
			got, err := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
				LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
				LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
				PreemptionCount: 1, UpdatedAt: now.Add(5 * time.Minute),
			}, opts)
			require.NoError(t, err)
			require.True(t, skipped, "expected healthy reset skipped")
			require.NotNil(t, got)
			require.Equal(t, tc.stored.LastSnapshotID, got.LastSnapshotID)
			require.Equal(t, tc.stored.Phase, got.Phase)
			require.Equal(t, tc.stored.Ext.ResetEpoch, got.Ext.ResetEpoch)
			after, err := c.LoadWorkloadState(ctx, lk)
			require.NoError(t, err)
			require.Equal(t, tc.stored.LastSnapshotID, after.LastSnapshotID)
			require.Equal(t, tc.stored.SnapshotBucket, after.SnapshotBucket)
			require.Equal(t, tc.stored.Phase, after.Phase)
			require.Equal(t, tc.stored.Ext.ResetEpoch, after.Ext.ResetEpoch)
			require.Equal(t, tc.stored.Ext.Slots, after.Ext.Slots)
		})
	}

	t.Run("newer_updated_at_from_controller_sync_still_resets", func(t *testing.T) {
		const lk = "default/rg-newer-updated-at"
		seed(lk, WorkloadState{
			LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating", PreemptionCount: 1,
			UpdatedAt: now.Add(10 * time.Minute),
			Ext:       &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{baseSlot}},
		})
		skipped := true
		got, err := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
			LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
			LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
			PreemptionCount: 1, UpdatedAt: now.Add(time.Minute),
		}, WorkloadStateSaveOptions{
			BumpResetEpoch:      true,
			ResetSnapshotID:     "snap-1",
			ResetSnapshotBucket: "state-bkt",
			OnlyIfExists:        true,
			ExpectedResetEpoch:  u64(3),
			ExpectedResetSlot:   &baseSlot,
			ResetSkipped:        &skipped,
		})
		require.NoError(t, err)
		require.False(t, skipped)
		require.NotNil(t, got)
		require.Equal(t, uint64(4), got.Ext.ResetEpoch)
		require.Empty(t, got.Ext.Slots)
	})

	t.Run("missing_object_not_marked_guard_skipped", func(t *testing.T) {
		skipped := true
		got, err := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
			LogicalKey: "default/rg-missing", LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt",
			Phase: "Resumed", UpdatedAt: now,
		}, WorkloadStateSaveOptions{
			BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
			OnlyIfExists: true, ExpectedResetEpoch: u64(0), ResetSkipped: &skipped,
		})
		require.NoError(t, err)
		require.Nil(t, got)
		require.False(t, skipped)
	})

	t.Run("cas_retry_does_not_rebase_onto_concurrent_failure", func(t *testing.T) {
		const lk = "default/rg-cas-race"
		seed(lk, WorkloadState{
			LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed", PreemptionCount: 1,
			Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{baseSlot}},
		})
		var raced atomic.Bool
		var posts atomic.Int32
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.RawQuery, "state.json") {
				posts.Add(1)
				if raced.CompareAndSwap(false, true) {
					_, sErr := c.SaveWorkloadStateWithOptions(ctx, WorkloadState{
						LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
						LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Migrating",
						PreemptionCount: 1, UpdatedAt: now.Add(time.Second),
						Ext: &WorkloadStateExt{V: 2, ResetEpoch: 3, Slots: []WorkloadStateSlot{{
							SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 3, Interruptions: 1, PostRestoreCrashCount: 1,
						}}},
					}, WorkloadStateSaveOptions{})
					if sErr != nil {
						t.Errorf("concurrent failure save: %v", sErr)
					}
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			fake.srv.Config.Handler.ServeHTTP(w, r)
		}))
		defer proxy.Close()
		pc := newTestGCSClient(proxy, "state-bkt", "hibernaut", 64*1024)
		pc.RetryMaxAttempts = 1
		pc.SetManifestHMACKey(key, true)

		var skipped bool
		got, err := pc.SaveWorkloadStateWithOptions(ctx, WorkloadState{
			LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "job",
			LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
			PreemptionCount: 1, UpdatedAt: now.Add(2 * time.Minute),
		}, WorkloadStateSaveOptions{
			BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
			OnlyIfExists: true, ResetSkipped: &skipped,
		})
		require.NoError(t, err)
		require.True(t, raced.Load())
		require.True(t, skipped)
		require.Equal(t, int32(1), posts.Load(), "expected no second POST after guard skipped")
		require.Equal(t, uint64(3), got.Ext.ResetEpoch)
		slot, ok := got.Ext.FindSlot("snap-1", "state-bkt")
		require.True(t, ok)
		require.Equal(t, int64(3), slot.Attempts)
	})

	t.Run("nil_existing_skips_when_baseline_established", func(t *testing.T) {
		skip, _, _ := evaluateHealthyResetGuard(nil, WorkloadState{LastSnapshotID: "snap-1"}, WorkloadStateSaveOptions{
			BumpResetEpoch: true,
		}, true, 3, baseSlot)
		require.True(t, skip)

		skipNoBase, _, _ := evaluateHealthyResetGuard(nil, WorkloadState{LastSnapshotID: "snap-1"}, WorkloadStateSaveOptions{
			BumpResetEpoch: true,
		}, false, 0, WorkloadStateSlot{})
		require.False(t, skipNoBase)
	})
}

func TestWorkloadStateBumpResetEpochRequiresObjectVersion(t *testing.T) {
	ctx := context.Background()
	key := []byte("workload-state-ver-key-012345678")
	now := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	const lk = "default/ver-job"

	fake := newFaultInjectingGCSServer(t)
	seedCli := newTestGCSClient(fake.srv, "state-bkt", "hibernaut", 64*1024)
	seedCli.RetryMaxAttempts = 1
	seedCli.SetManifestHMACKey(key, true)
	seeded, err := seedCli.SaveWorkloadStateWithOptions(ctx, WorkloadState{
		LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "ver-job",
		LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
		PreemptionCount: 1, UpdatedAt: now,
		Ext: &WorkloadStateExt{
			V: 2, ResetEpoch: 3,
			Slots: []WorkloadStateSlot{{SnapshotID: "snap-1", Bucket: "state-bkt", Attempts: 1}},
		},
	}, WorkloadStateSaveOptions{})
	require.NoError(t, err)
	rawSeeded, err := json.Marshal(seeded)
	require.NoError(t, err)

	resetPayload := WorkloadState{
		LogicalKey: lk, Namespace: "default", WorkloadKind: "Job", WorkloadName: "ver-job",
		LastSnapshotID: "snap-1", SnapshotBucket: "state-bkt", Phase: "Resumed",
		PreemptionCount: 1, UpdatedAt: now.Add(time.Minute),
	}

	for _, tc := range []struct {
		name string
		omit bool
		gen  string
	}{
		{name: "omitted", omit: true},
		{name: "empty", gen: ""},
		{name: "whitespace", gen: "   "},
		{name: "zero", gen: "0"},
		{name: "padded_zero", gen: " 0 "},
	} {
		t.Run("gcs_"+tc.name, func(t *testing.T) {
			var writes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost || r.Method == http.MethodPut {
					writes.Add(1)
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(rawSeeded)
					return
				}
				if r.Method == http.MethodGet {
					meta := map[string]string{
						"name":   seedCli.workloadStateObjectName(lk),
						"bucket": "state-bkt",
						"size":   strconv.Itoa(len(rawSeeded)),
					}
					if !tc.omit {
						meta["generation"] = tc.gen
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(meta)
					return
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()

			cli := newTestGCSClient(srv, "state-bkt", "hibernaut", 64*1024)
			cli.RetryMaxAttempts = 1
			cli.SetManifestHMACKey(key, true)

			skipped := true
			got, err := cli.SaveWorkloadStateWithOptions(ctx, resetPayload, WorkloadStateSaveOptions{
				BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
				OnlyIfExists: true, ResetSkipped: &skipped,
			})
			require.Error(t, err)
			require.Contains(t, err.Error(), "missing object generation")
			require.Nil(t, got)
			require.False(t, skipped)
			require.Zero(t, writes.Load())
		})
	}

	t.Run("gcs_not_found_only_if_exists", func(t *testing.T) {
		var writes atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				writes.Add(1)
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()
		cli := newTestGCSClient(srv, "state-bkt", "hibernaut", 64*1024)
		cli.RetryMaxAttempts = 1
		cli.SetManifestHMACKey(key, true)

		skipped := true
		got, err := cli.SaveWorkloadStateWithOptions(ctx, resetPayload, WorkloadStateSaveOptions{
			BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
			OnlyIfExists: true, ResetSkipped: &skipped,
		})
		require.NoError(t, err)
		require.Nil(t, got)
		require.False(t, skipped)
		require.Zero(t, writes.Load())
	})

	newS3 := func(srv *httptest.Server) *Client {
		return &Client{
			Provider: StorageProviderS3,
			Bucket:   "state-bkt",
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
			RetryMaxAttempts:             1,
			httpClient:                   srv.Client(),
			ManifestHMACKey:              key,
			RequireSignedManifests:       true,
		}
	}

	for _, tc := range []struct {
		name string
		set  bool
		etag string
	}{
		{name: "missing", set: false},
		{name: "empty", set: true, etag: ""},
		{name: "whitespace", set: true, etag: "   "},
	} {
		t.Run("s3_etag_"+tc.name, func(t *testing.T) {
			var writes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost || r.Method == http.MethodPut {
					writes.Add(1)
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodHead {
					w.Header().Set("Content-Length", strconv.Itoa(len(rawSeeded)))
					if tc.set {
						w.Header().Set("ETag", tc.etag)
					}
					w.WriteHeader(http.StatusOK)
					return
				}
				if r.Method == http.MethodGet {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(rawSeeded)
					return
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()

			skipped := true
			got, err := newS3(srv).SaveWorkloadStateWithOptions(ctx, resetPayload, WorkloadStateSaveOptions{
				BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
				OnlyIfExists: true, ResetSkipped: &skipped,
			})
			require.Error(t, err)
			require.Contains(t, err.Error(), "missing object generation")
			require.Nil(t, got)
			require.False(t, skipped)
			require.Zero(t, writes.Load())
		})
	}

	t.Run("s3_not_found_only_if_exists", func(t *testing.T) {
		var writes atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				writes.Add(1)
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		skipped := true
		got, err := newS3(srv).SaveWorkloadStateWithOptions(ctx, resetPayload, WorkloadStateSaveOptions{
			BumpResetEpoch: true, ResetSnapshotID: "snap-1", ResetSnapshotBucket: "state-bkt",
			OnlyIfExists: true, ResetSkipped: &skipped,
		})
		require.NoError(t, err)
		require.Nil(t, got)
		require.False(t, skipped)
		require.Zero(t, writes.Load())
	})
}
