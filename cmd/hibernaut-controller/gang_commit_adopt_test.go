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

package main

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newCapturedGangLogger(mu *sync.Mutex, lines *[]string) func(string, string) {
	return func(prefix, args string) {
		mu.Lock()
		*lines = append(*lines, prefix+" "+args)
		mu.Unlock()
	}
}

func countAdoptionLogs(mu *sync.Mutex, lines *[]string, source, snapID string) int {
	mu.Lock()
	defer mu.Unlock()
	n := 0
	for _, line := range *lines {
		if strings.Contains(line, "Adopted committed gang member snapshot") &&
			strings.Contains(line, source) &&
			strings.Contains(line, snapID) {
			n++
		}
	}
	return n
}

func setupGangAdoptFixture(
	t *testing.T,
	gangID types.UID,
	phase gang.Phase,
	m0State gang.MemberState,
	m0Victim bool,
	m1State gang.MemberState,
	m1Victim bool,
	smStatus map[string]any,
	cutStartedOffset time.Duration,
	includePeerPod bool,
) (*Controller, *k8sfake.Clientset, *gangAdmissionContext, *corev1.Pod, *atomic.Int32, *sync.Mutex, *[]string) {
	t.Helper()
	migName := workload.ReplicaMigrationName(workload.KindJob, "t", "", 0, 0)
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": migName, "namespace": "default"},
		"status":     smStatus,
	}}
	job, replPod := makeIndexedGangJobAndPod("default", "t", gangID, 2, 0, "", "t-0-new", "", "", true)
	kubeObjs := []runtime.Object{job}
	if includePeerPod {
		peer := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "t-1",
				Namespace: "default",
				UID:       "u1",
				Annotations: map[string]string{
					gang.AnnGangID:        string(gangID),
					gang.AnnGangIndex:     "1",
					gang.AnnGangGen:       "2",
					gang.AnnGangDirective: `{"v":1,"gen":2,"rev":1}`,
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.2"},
		}
		kubeObjs = append(kubeObjs, peer)
	}
	kube := k8sfake.NewSimpleClientset(kubeObjs...)
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm)
	c := newTestGangController(t, kube, dyn, nil, true)
	var logMu sync.Mutex
	var logLines []string
	c.log = funcr.New(newCapturedGangLogger(&logMu, &logLines), funcr.Options{})

	now := c.now()
	_, _, err := c.mutateGangRecord(context.Background(), gangID, func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{
			ID:           gangID,
			WKey:         "default/t",
			Namespace:    "default",
			RootKind:     workload.KindJob,
			RootName:     "t",
			Size:         2,
			SurvivorHold: true,
		}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		r.Gen = 2
		r.Rev = 5
		r.Phase = phase
		r.CutStartedAtUnix = now.Add(cutStartedOffset).Unix()
		r.CutDeadlineUnix = now.Add(5 * time.Minute).Unix()
		r.Members[0] = &gang.MemberRecord{
			Index:           0,
			PodUID:          "u0",
			PodName:         "t-0",
			Namespace:       "default",
			HibernautName:   migName,
			LogicalKey:      "default/t-0",
			Victim:          m0Victim,
			State:           m0State,
			PriorSnapshotID: "snap-old",
		}
		if m0State == gang.MemberCommitted {
			r.Members[0].SnapshotID = "snap-existing"
			r.Members[0].SnapshotGen = 2
		}
		r.Members[1] = &gang.MemberRecord{
			Index:     1,
			PodUID:    "u1",
			PodName:   "t-1",
			Namespace: "default",
			Victim:    m1Victim,
			State:     m1State,
		}
		if m1State == gang.MemberCommitted {
			r.Members[1].SnapshotID = "snap-1"
			r.Members[1].SnapshotGen = 2
		}
		return r, true, nil
	})
	if err != nil {
		t.Fatalf("seed gang record: %v", err)
	}

	var cmWrites atomic.Int32
	kube.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		cmWrites.Add(1)
		return false, nil, nil
	})
	kube.PrependReactor("create", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		cmWrites.Add(1)
		return false, nil, nil
	})

	gctx := &gangAdmissionContext{
		spec: &gang.Spec{
			ID:           gangID,
			WKey:         "default/t",
			Namespace:    "default",
			RootKind:     workload.KindJob,
			RootName:     "t",
			Size:         2,
			Index:        0,
			SurvivorHold: true,
		},
		vip:           "198.18.0.1",
		mode:          gang.ModeAuto,
		holdTimeout:   gang.DefaultHoldTimeout,
		hibernautName: migName,
		logicalKey:    "default/t-0",
		hasGPU:        true,
	}
	return c, kube, gctx, replPod, &cmWrites, &logMu, &logLines
}

func TestGangAdmissionAdoptsCommittedSnapshotAndFansOut(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	cases := []struct {
		name      string
		phase     gang.Phase
		m1State   gang.MemberState
		m1Victim  bool
		wantPhase gang.Phase
	}{
		{"cutting_to_holdm1", gang.PhaseCutting, gang.MemberPlugged, false, gang.PhaseHoldM1},
		{"escalating_to_suspended", gang.PhaseEscalating, gang.MemberCommitted, true, gang.PhaseSuspended},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status := map[string]any{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-new",
				"snapshotBucket":        "bkt-a",
				"lastSnapshotCreatedAt": now.Add(2 * time.Second).UTC().Format(time.RFC3339),
			}
			c, kube, gctx, pod, cmWrites, logMu, logLines := setupGangAdoptFixture(
				t, types.UID("g-"+tc.name), tc.phase, gang.MemberPlugged, true, tc.m1State, tc.m1Victim, status, 0, true,
			)
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatalf("gangCommitAdmit failed: %v", err)
			}
			if cmWrites.Load() != 1 {
				t.Fatalf("expected exactly 1 ConfigMap update, got %d", cmWrites.Load())
			}
			if gctx.rec.Phase != tc.wantPhase || gctx.rec.Members[0].State != gang.MemberCommitted || gctx.rec.Members[0].SnapshotID != "snap-new" {
				t.Fatalf("unexpected adopted record: phase=%s m0=%+v", gctx.rec.Phase, gctx.rec.Members[0])
			}
			restoreTarget := "snap-new"
			restoreBucket := "bkt-a"
			target := workload.Target{Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "t", HibernautName: gctx.hibernautName}
			if _, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, nil, target, gctx.hibernautName, false, &restoreTarget, &restoreBucket, nil); err != nil {
				t.Fatalf("gangConstrainRestoreTarget failed: %v", err)
			}
			if restoreTarget != "snap-new" {
				t.Fatalf("expected restoreTarget preserved as snap-new, got %q (phase=%s)", restoreTarget, gctx.rec.Phase)
			}
			if gotLogs := countAdoptionLogs(logMu, logLines, "admission", "snap-new"); gotLogs != 1 {
				t.Fatalf("expected 1 admission adoption log, got %d", gotLogs)
			}
			// Wait for async bounded fan-out to update survivor peer Pod directive.
			deadline := time.Now().Add(time.Second)
			fanned := false
			for time.Now().Before(deadline) && !fanned {
				peer, err := kube.CoreV1().Pods("default").Get(ctx, "t-1", metav1.GetOptions{})
				if err == nil {
					var dir gang.Directive
					if json.Unmarshal([]byte(peer.Annotations[gang.AnnGangDirective]), &dir) == nil && dir.Phase == tc.wantPhase {
						fanned = true
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
			}
			if !fanned {
				t.Fatalf("expected peer Pod directive fanned out to phase %s", tc.wantPhase)
			}
		})
	}
}

func TestGangAdmissionRejectsStaleSnapshotsWrongPhaseAndAlreadyCommitted(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	staleCases := []struct {
		name   string
		status map[string]any
	}{
		{"matches_prior", map[string]any{"phase": "Migrating", "lastSnapshotID": "snap-old"}},
		{"empty_last", map[string]any{"phase": "Migrating", "lastSnapshotID": ""}},
		{"in_progress", map[string]any{"phase": "Migrating", "lastSnapshotID": "snap-new", "inProgressSnapshotID": "snap-wip"}},
		{"older_than_cut", map[string]any{"phase": "Migrating", "lastSnapshotID": "snap-new", "lastSnapshotCreatedAt": now.Add(-30 * time.Second).UTC().Format(time.RFC3339)}},
	}
	for _, tc := range staleCases {
		t.Run("stale_"+tc.name, func(t *testing.T) {
			c, _, gctx, pod, _, logMu, logLines := setupGangAdoptFixture(
				t, types.UID("g-stale-"+tc.name), gang.PhaseCutting, gang.MemberPlugged, true, gang.MemberPlugged, false, tc.status, 0, false,
			)
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatalf("gangCommitAdmit failed: %v", err)
			}
			if gctx.rec.Members[0].State != gang.MemberPlugged || gctx.rec.Members[0].SnapshotID != "" {
				t.Fatalf("stale snapshot should not be adopted: m0=%+v", gctx.rec.Members[0])
			}
			if n := countAdoptionLogs(logMu, logLines, "admission", "snap"); n != 0 {
				t.Fatalf("expected 0 adoption logs, got %d", n)
			}
		})
	}

	freshStatus := map[string]any{
		"phase":                 "Migrating",
		"lastSnapshotID":        "snap-new",
		"lastSnapshotCreatedAt": now.Add(2 * time.Second).UTC().Format(time.RFC3339),
	}
	for _, ph := range []gang.Phase{gang.PhaseForming, gang.PhaseRunning, gang.PhaseHoldM1, gang.PhaseSuspended} {
		t.Run("phase_"+string(ph), func(t *testing.T) {
			c, _, gctx, pod, _, logMu, logLines := setupGangAdoptFixture(
				t, types.UID("g-ph-"+ph), ph, gang.MemberPlugged, true, gang.MemberPlugged, false, freshStatus, 0, false,
			)
			if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
				t.Fatalf("gangCommitAdmit failed: %v", err)
			}
			if gctx.rec.Members[0].SnapshotID != "" {
				t.Fatalf("phase %s must not adopt snapshot: m0=%+v", ph, gctx.rec.Members[0])
			}
			if n := countAdoptionLogs(logMu, logLines, "admission", "snap-new"); n != 0 {
				t.Fatalf("expected 0 adoption logs for phase %s, got %d", ph, n)
			}
		})
	}

	t.Run("already_committed", func(t *testing.T) {
		c, _, gctx, pod, cmWrites, logMu, logLines := setupGangAdoptFixture(
			t, "g-already", gang.PhaseCutting, gang.MemberCommitted, true, gang.MemberPlugged, true, freshStatus, 0, false,
		)
		if err := c.gangCommitAdmit(ctx, gctx, pod, false, false); err != nil {
			t.Fatalf("gangCommitAdmit failed: %v", err)
		}
		if gctx.rec.Members[0].SnapshotID != "snap-existing" || cmWrites.Load() != 0 {
			t.Fatalf("already-committed member must not be re-adopted: m0=%+v writes=%d", gctx.rec.Members[0], cmWrites.Load())
		}
		if n := countAdoptionLogs(logMu, logLines, "admission", "snap-new"); n != 0 {
			t.Fatalf("expected 0 adoption logs for already-committed member, got %d", n)
		}
	})
}

func TestGangAdmissionAdoptDryRunAndCASRetryLogOnce(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	freshStatus := map[string]any{
		"phase":                 "Migrating",
		"lastSnapshotID":        "snap-new",
		"lastSnapshotCreatedAt": now.Add(2 * time.Second).UTC().Format(time.RFC3339),
	}

	// dryRun=true: evaluates adopted clone accurately, 0 ConfigMap writes, 0 peer fan-out, 0 adoption logs.
	cDry, kubeDry, gctxDry, podDry, cmWritesDry, logMuDry, logLinesDry := setupGangAdoptFixture(
		t, "g-dry", gang.PhaseCutting, gang.MemberPlugged, true, gang.MemberPlugged, false, freshStatus, 0, true,
	)
	var podUpdates atomic.Int32
	kubeDry.PrependReactor("update", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		podUpdates.Add(1)
		return false, nil, nil
	})
	if err := cDry.gangCommitAdmit(ctx, gctxDry, podDry, false, true); err != nil {
		t.Fatalf("dryRun gangCommitAdmit failed: %v", err)
	}
	if !gang.AllowsRestoreOf(gctxDry.rec, 0, "snap-new", false) {
		t.Fatalf("expected dryRun cloned record to allow restore of snap-new, rec=%+v", gctxDry.rec)
	}
	time.Sleep(50 * time.Millisecond)
	if cmWritesDry.Load() != 0 || podUpdates.Load() != 0 {
		t.Fatalf("dryRun must not write ConfigMaps (%d) or fan out to Pods (%d)", cmWritesDry.Load(), podUpdates.Load())
	}
	stored, _ := cDry.getGangRecord(ctx, "g-dry")
	if stored.Phase != gang.PhaseCutting || stored.Members[0].State != gang.MemberPlugged {
		t.Fatalf("dryRun mutated persisted gang record: phase=%s m0=%+v", stored.Phase, stored.Members[0])
	}
	if n := countAdoptionLogs(logMuDry, logLinesDry, "admission", "snap-new"); n != 0 {
		t.Fatalf("dryRun must not emit adoption log, got %d", n)
	}

	// CAS conflict on first update: adoption log emitted strictly once after winning CAS retry.
	cCAS, kubeCAS, gctxCAS, podCAS, _, logMuCAS, logLinesCAS := setupGangAdoptFixture(
		t, "g-cas", gang.PhaseCutting, gang.MemberPlugged, true, gang.MemberPlugged, false, freshStatus, 0, false,
	)
	var injected atomic.Bool
	kubeCAS.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if injected.CompareAndSwap(false, true) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, gang.ShardName("g-cas"), nil)
		}
		return false, nil, nil
	})
	if err := cCAS.gangCommitAdmit(ctx, gctxCAS, podCAS, false, false); err != nil {
		t.Fatalf("gangCommitAdmit with CAS retry failed: %v", err)
	}
	if n := countAdoptionLogs(logMuCAS, logLinesCAS, "admission", "snap-new"); n != 1 {
		t.Fatalf("expected exactly 1 admission adoption log across CAS retry, got %d", n)
	}
}
