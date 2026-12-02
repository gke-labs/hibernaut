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
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"
)

// (audit): hydration may clear a dangling WorkloadState only on a
// definitive HTTP 404 of the recorded snapshot commit marker, with a generation-matched
// delete, and SaveWorkloadState must never carry a definitively missing lastSnapshotID into
// a newer run's state.

const (
	rc12StateBucket = "shared-state-bkt"
	rc12SnapBucket  = "local-snap-bkt"
	rc12StateKey    = "train-ns/train-key"
)

func newWorkloadStateTestClient(t *testing.T) (*faultGCSServer, *Client) {
	t.Helper()
	fake := newFaultInjectingGCSServer(t)
	client := newTestGCSClient(fake.srv, rc12StateBucket, "hibernaut", 256*1024)
	client.RetryMaxAttempts = 2
	return fake, client
}

func TestWorkloadStateGenerationMatchedDelete(t *testing.T) {
	ctx := context.Background()
	fake, client := newWorkloadStateTestClient(t)

	if ws, gen, err := client.LoadWorkloadStateWithGeneration(ctx, rc12StateKey); err != nil || ws != nil || gen != "" {
		t.Fatalf("expected (nil, \"\", nil) for a missing state, got ws=%+v gen=%q err=%v", ws, gen, err)
	}
	save := func(snapID string) {
		t.Helper()
		if err := client.SaveWorkloadState(ctx, WorkloadState{LogicalKey: rc12StateKey, Namespace: "train-ns", LastSnapshotID: snapID, ContainerName: "trainer"}); err != nil {
			t.Fatalf("SaveWorkloadState(%s): %v", snapID, err)
		}
	}
	save("0001-snap-a")
	ws, gen1, err := client.LoadWorkloadStateWithGeneration(ctx, rc12StateKey)
	if err != nil || ws == nil || ws.LastSnapshotID != "0001-snap-a" || gen1 == "" {
		t.Fatalf("expected the state with its generation, got ws=%+v gen=%q err=%v", ws, gen1, err)
	}
	objName := client.workloadStateObjectName(rc12StateKey)

	if err := client.DeleteWorkloadStateIfGenerationMatch(ctx, rc12StateKey, ""); err == nil || errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected an empty generation to be refused before any request, got %v", err)
	}
	// A concurrent rewrite bumps the generation: the stale generation-matched delete is a 412
	// and keeps the newer state.
	save("0002-snap-b")
	if err := client.DeleteWorkloadStateIfGenerationMatch(ctx, rc12StateKey, gen1); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed for a stale generation, got %v", err)
	}
	if !fake.hasObject(rc12StateBucket, objName) {
		t.Fatalf("expected the rewritten state kept after the 412")
	}
	if n := fake.opCount("delete"); n != 1 {
		t.Fatalf("expected the 412 never to be retried, got %d delete requests", n)
	}
	_, gen2, err := client.LoadWorkloadStateWithGeneration(ctx, rc12StateKey)
	if err != nil || gen2 == "" || gen2 == gen1 {
		t.Fatalf("expected a new generation after the rewrite, got %q (was %q) err=%v", gen2, gen1, err)
	}
	if err := client.DeleteWorkloadStateIfGenerationMatch(ctx, rc12StateKey, gen2); err != nil {
		t.Fatalf("expected the matching generation to delete the state, got %v", err)
	}
	if fake.hasObject(rc12StateBucket, objName) {
		t.Fatalf("expected the state deleted")
	}
	if err := client.DeleteWorkloadStateIfGenerationMatch(ctx, rc12StateKey, gen2); err != nil {
		t.Fatalf("expected an already-deleted state to be a no-op, got %v", err)
	}
	fake.mu.Lock()
	genMatches := slices.Clone(fake.deleteGenMatches)
	fake.mu.Unlock()
	if !slices.Equal(genMatches, []string{gen1, gen2, gen2}) {
		t.Fatalf("expected every WorkloadState delete to carry ifGenerationMatch, got %v", genMatches)
	}
}

func TestSnapshotCommitIndexMissingOnlyOnDefinitive404(t *testing.T) {
	ctx := context.Background()
	fake, client := newWorkloadStateTestClient(t)
	snaps := client.WithBucket(rc12SnapBucket)
	idxObj := func(snapID string) string { return "hibernaut/" + snapID + "/trainer/" + indexFileName }

	if missing, err := snaps.SnapshotCommitIndexMissing(ctx, "0001-snap-gone", "trainer"); err != nil || !missing {
		t.Fatalf("expected a definitive 404 to report missing, got missing=%v err=%v", missing, err)
	}
	fake.seedObject(rc12SnapBucket, idxObj("0002-snap-present"), []byte(`{"contentUID":"0002-snap-present"}`))
	if missing, err := snaps.SnapshotCommitIndexMissing(ctx, "0002-snap-present", "trainer"); err != nil || missing {
		t.Fatalf("expected a present index never to be missing, got missing=%v err=%v", missing, err)
	}
	// A present but unverifiable index (corrupt JSON, wrong HMAC keyId) is not absence.
	fake.seedObject(rc12SnapBucket, idxObj("0003-snap-corrupt"), []byte(`{not json`))
	if missing, err := snaps.SnapshotCommitIndexMissing(ctx, "0003-snap-corrupt", "trainer"); err != nil || missing {
		t.Fatalf("expected a corrupt index never to be missing, got missing=%v err=%v", missing, err)
	}
	if missing, err := snaps.SnapshotCommitIndexMissing(ctx, "0001-snap-gone", ""); err == nil || missing {
		t.Fatalf("expected an unrecorded container to be an error, got missing=%v err=%v", missing, err)
	}
	for _, code := range []int{http.StatusServiceUnavailable, http.StatusForbidden, http.StatusUnauthorized, http.StatusTooManyRequests} {
		fake.addRule(gcsFaultRule{Op: "metadata", PathContains: "0004-snap-flaky", Kind: faultHTTPStatus, StatusCode: code, RemainingCount: 100})
		missing, err := snaps.SnapshotCommitIndexMissing(ctx, "0004-snap-flaky", "trainer")
		if err == nil || missing {
			t.Fatalf("HTTP %d: expected an error and never missing, got missing=%v err=%v", code, missing, err)
		}
		fake.mu.Lock()
		fake.rules = nil
		fake.mu.Unlock()
	}
}

func TestSaveWorkloadStateNeverResurrectsDefinitivelyMissingSnapshot(t *testing.T) {
	ctx := context.Background()
	const dangling, fresh = "0010-snap-dangling-run1", "0011-snap-fresh-run2"
	existing := WorkloadState{
		LogicalKey:      rc12StateKey,
		Namespace:       "train-ns",
		ContainerName:   "trainer",
		LastSnapshotID:  dangling,
		SnapshotBucket:  rc12SnapBucket,
		Phase:           "Migrating",
		PreemptionCount: 3,
		UpdatedAt:       time.Now().Add(-time.Hour).UTC(),
	}
	incoming := WorkloadState{
		LogicalKey:      rc12StateKey,
		Namespace:       "train-ns",
		ContainerName:   "trainer",
		LastSnapshotID:  fresh,
		SnapshotBucket:  rc12SnapBucket,
		Phase:           "Migrating",
		PreemptionCount: 1,
		UpdatedAt:       time.Now().UTC(),
	}

	for _, tc := range []struct {
		name      string
		mutate    func(ex *WorkloadState)
		nsIsolate bool
		setup     func(fake *faultGCSServer)
		wantLast  string
	}{
		{name: "definitive 404 keeps the new run's checkpoint", wantLast: fresh},
		{name: "definitive 404 under namespace isolation keeps the new run's checkpoint", nsIsolate: true, wantLast: fresh},
		{
			name: "a committed existing checkpoint is still adopted",
			setup: func(fake *faultGCSServer) {
				fake.seedObject(rc12SnapBucket, "hibernaut/"+dangling+"/trainer/"+indexFileName, []byte("{}"))
			},
			wantLast: dangling,
		},
		{
			name:      "namespaced committed existing checkpoint is still adopted",
			nsIsolate: true,
			setup: func(fake *faultGCSServer) {
				fake.seedObject(rc12SnapBucket, "hibernaut/ns/train-ns/"+dangling+"/trainer/"+indexFileName, []byte("{}"))
			},
			wantLast: dangling,
		},
		{
			name: "a transient error is never treated as missing",
			setup: func(fake *faultGCSServer) {
				fake.addRule(gcsFaultRule{Op: "metadata", PathContains: dangling, Kind: faultHTTPStatus, StatusCode: http.StatusServiceUnavailable, RemainingCount: 100})
			},
			wantLast: dangling,
		},
		{name: "an unrecorded container is never definitive", mutate: func(ex *WorkloadState) { ex.ContainerName = "" }, wantLast: dangling},
		{name: "an unrecorded bucket is never definitive", mutate: func(ex *WorkloadState) { ex.SnapshotBucket = "" }, wantLast: dangling},
		{name: "an unrecorded namespace under isolation is never definitive", nsIsolate: true, mutate: func(ex *WorkloadState) { ex.Namespace = "" }, wantLast: dangling},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake, client := newWorkloadStateTestClient(t)
			client.NamespaceIsolation = tc.nsIsolate
			ex := existing
			if tc.mutate != nil {
				tc.mutate(&ex)
			}
			if err := client.SaveWorkloadState(ctx, ex); err != nil {
				t.Fatalf("seed existing state: %v", err)
			}
			if tc.setup != nil {
				tc.setup(fake)
			}
			if err := client.SaveWorkloadState(ctx, incoming); err != nil {
				t.Fatalf("SaveWorkloadState: %v", err)
			}
			fake.mu.Lock()
			fake.rules = nil
			fake.mu.Unlock()
			got, err := client.LoadWorkloadState(ctx, rc12StateKey)
			if err != nil || got == nil {
				t.Fatalf("LoadWorkloadState: ws=%+v err=%v", got, err)
			}
			if got.LastSnapshotID != tc.wantLast {
				t.Fatalf("expected lastSnapshotID=%s after the merge, got %s", tc.wantLast, got.LastSnapshotID)
			}
			if got.PreemptionCount != 3 {
				t.Fatalf("expected the merge to keep the highest preemption count 3, got %d", got.PreemptionCount)
			}
		})
	}

	t.Run("merge without a usability check keeps the historical behavior", func(t *testing.T) {
		ex := existing
		if got := mergeWorkloadState(&ex, incoming); got.LastSnapshotID != dangling {
			t.Fatalf("expected mergeWorkloadState to adopt the newer-looking existing checkpoint, got %s", got.LastSnapshotID)
		}
		if got := mergeWorkloadStateWith(&ex, incoming, func(*WorkloadState) bool { return false }); got.LastSnapshotID != fresh || got.PreemptionCount != 3 {
			t.Fatalf("expected an unusable existing checkpoint to keep the incoming one and the max counters, got %+v", got)
		}
	})
}
