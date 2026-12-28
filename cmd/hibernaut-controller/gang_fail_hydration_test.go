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
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestGangAdmissionFallbackPolicyFailPreservesSnapshots(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797005000, 0).UTC()
	snapG2 := workload.FormatShardedSnapshotID("train-0", now.Add(-10*time.Minute))
	snapG1 := workload.FormatShardedSnapshotID("train-0", now.Add(-20*time.Minute))
	snap0 := workload.FormatShardedSnapshotID("xc-0", now.Add(-10*time.Minute))
	snap1 := workload.FormatShardedSnapshotID("xc-1", now.Add(-10*time.Minute))

	mkSM := func(name, wlName, policy, last, prev, bkt string) *unstructured.Unstructured {
		status := map[string]any{"phase": "Pending"}
		if last != "" {
			status["phase"] = "Migrating"
			status["lastSnapshotID"] = last
			status["snapshotBucket"] = bkt
			status["containerName"] = "trainer"
		}
		if prev != "" {
			status["previousSnapshotID"] = prev
			status["previousSnapshotBucket"] = bkt
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"annotations": map[string]any{workload.AnnotationFallbackPolicy: policy},
			},
			"spec": map[string]any{
				"workloadKind":   workload.KindJob,
				"workloadName":   wlName,
				"fallbackPolicy": policy,
			},
			"status": status,
		}}
	}

	newFailCtrl := func(t *testing.T, kube *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient, snaps ...string) (*Controller, *gcsstore.Client) {
		t.Helper()
		gcs, _ := newSignedRetryCarryGCS(t, snaps...)
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.localBucket = "mk-bkt"
		c.nowFn = func() time.Time { return now }
		c.asyncDeleteCtx = ctx
		c.asyncDeleteCh = make(chan asyncDeleteTask, 16)
		c.asyncDeletePending = make(map[string]bool)
		return c, gcs
	}

	assertFailHalted := func(t *testing.T, c *Controller, kube *k8sfake.Clientset, dyn *dynamicfake.FakeDynamicClient, gcs *gcsstore.Client, smName, logicalKey, wantLast, wantPrev string) {
		t.Helper()
		got, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, smName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get CR %s: %v", smName, err)
		}
		phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		last, _, _ := unstructured.NestedString(got.Object, "status", "lastSnapshotID")
		prev, _, _ := unstructured.NestedString(got.Object, "status", "previousSnapshotID")
		if phase != "Failed" || last != wantLast || prev != wantPrev {
			t.Fatalf("expected Failed preserving (%q, %q), got phase=%q last=%q prev=%q", wantLast, wantPrev, phase, last, prev)
		}
		if q := len(c.asyncDeleteCh); q != 0 {
			t.Fatalf("expected 0 queued snapshot deletes, got %d", q)
		}
		c.failedSnapshotProtectedMu.Lock()
		_, protLast := c.failedSnapshotProtectedTill[wantLast]
		_, protPrev := c.failedSnapshotProtectedTill[wantPrev]
		c.failedSnapshotProtectedMu.Unlock()
		if !protLast || (wantPrev != "" && !protPrev) {
			t.Fatalf("expected failed snapshot protection recorded (last=%v prev=%v)", protLast, protPrev)
		}
		if !hasEventReasonInNS(t, kube, "default", events.ReasonFallbackFailHalted) {
			t.Fatal("expected FallbackFailHalted event")
		}
		if ws, err := gcs.LoadWorkloadState(ctx, logicalKey); err == nil && ws != nil && ws.Ext != nil {
			if slot, ok := ws.Ext.FindSlot(wantLast, "mk-bkt"); ok && slot.Exhausted {
				t.Fatalf("expected slot.Exhausted=false, got %+v", slot)
			}
		}
	}

	// Local cases 1-3: Aborting, Forming, Running replacement (+ ColdRestart control, dry-run, status-write failure).
	for _, tc := range []struct {
		name            string
		phase           gang.Phase
		policy          string
		dryRun          bool
		failStatusWrite bool
	}{
		{name: "aborting_fail", phase: gang.PhaseAborting, policy: workload.FallbackFail},
		{name: "forming_fail", phase: gang.PhaseForming, policy: workload.FallbackFail},
		{name: "running_replace_fail", phase: gang.PhaseRunning, policy: workload.FallbackFail},
		{name: "aborting_fail_dry_run", phase: gang.PhaseAborting, policy: workload.FallbackFail, dryRun: true},
		{name: "aborting_fail_status_write_err", phase: gang.PhaseAborting, policy: workload.FallbackFail, failStatusWrite: true},
		{name: "aborting_cold_restart", phase: gang.PhaseAborting, policy: workload.FallbackColdRestart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, pod0 := makeIndexedGangJobAndPod("default", "train", "train-uid", 2, 0, "", "train-0-new", "", "", true)
			job.Annotations[workload.AnnotationFallbackPolicy] = tc.policy
			job.Spec.Template.Annotations[workload.AnnotationFallbackPolicy] = tc.policy
			pod0.Annotations[workload.AnnotationFallbackPolicy] = tc.policy
			sm0Name := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 0)
			sm0 := mkSM(sm0Name, "train", tc.policy, snapG2, snapG1, "mk-bkt")
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm0)
			if tc.failStatusWrite {
				dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "status" {
						return true, nil, apierrors.NewInternalError(errors.New("apiserver down"))
					}
					return false, nil, nil
				})
			}
			c, gcs := newFailCtrl(t, kube, dyn, snapG2, snapG1)
			spec := &gang.Spec{ID: "train-uid", RootUID: "train-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "train", WKey: "default/train", Size: 2}
			rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
			rec.Gen = 2
			rec.Phase = tc.phase
			rec.FallbackPolicy = tc.policy
			rec.LastReason = "prior cut failed"
			rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "train-0-old", PodUID: "old-u0", State: gang.MemberReady}
			rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "train-1-old", PodUID: "old-u1", State: gang.MemberReady}
			if _, _, err := c.mutateGangRecord(ctx, "train-uid", func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
				t.Fatal(err)
			}

			resp, mut := mutatePodForTest(t, c, pod0, tc.dryRun)
			if tc.policy == workload.FallbackColdRestart {
				if !resp.Allowed || mut.Annotations[annRestoreFrom] != "" {
					t.Fatalf("expected ColdRestart admitted cold, got allowed=%v anns=%v", resp.Allowed, mut.Annotations)
				}
				got, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, sm0Name, metav1.GetOptions{})
				phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
				last, _, _ := unstructured.NestedString(got.Object, "status", "lastSnapshotID")
				if phase != "Migrating (ColdRestart)" || last != "" || len(c.asyncDeleteCh) == 0 {
					t.Fatalf("expected ColdRestart cleanup, got phase=%q last=%q deletes=%d", phase, last, len(c.asyncDeleteCh))
				}
				return
			}
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
				t.Fatalf("expected 403 Forbidden, got allowed=%v result=%+v", resp.Allowed, resp.Result)
			}
			if tc.dryRun {
				got, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, sm0Name, metav1.GetOptions{})
				if phase, _, _ := unstructured.NestedString(got.Object, "status", "phase"); phase != "Migrating" {
					t.Fatalf("dry-run must not mutate CR, got phase=%q", phase)
				}
				if hasEventReasonInNS(t, kube, "default", events.ReasonFallbackFailHalted) || len(c.asyncDeleteCh) != 0 {
					t.Fatal("dry-run must not emit events or queue deletes")
				}
				return
			}
			if tc.failStatusWrite {
				if len(c.asyncDeleteCh) != 0 {
					t.Fatalf("expected 0 deletes on failed status write, got %d", len(c.asyncDeleteCh))
				}
				return
			}
			assertFailHalted(t, c, kube, dyn, gcs, sm0Name, workload.BuildLogicalKey("default", sm0Name, "", ""), snapG2, snapG1)
		})
	}

	// Local case 4: M1 hold survivor 1 replaced, then victim 0's replacement arrives.
	t.Run("m1_survivor_replace_fail", func(t *testing.T) {
		job, pod0 := makeIndexedGangJobAndPod("default", "train", "train-uid", 2, 0, "", "train-0-new", "", "", true)
		_, pod1 := makeIndexedGangJobAndPod("default", "train", "train-uid", 2, 1, "", "train-1-new", "", "", true)
		for _, m := range []map[string]string{job.Annotations, job.Spec.Template.Annotations, pod0.Annotations, pod1.Annotations} {
			m[workload.AnnotationFallbackPolicy] = workload.FallbackFail
		}
		sm0Name := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 0)
		sm1Name := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 1)
		kube := k8sfake.NewSimpleClientset(job)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(),
			mkSM(sm0Name, "train", workload.FallbackFail, snapG2, "", "mk-bkt"),
			mkSM(sm1Name, "train", workload.FallbackFail, "", "", ""),
		)
		c, gcs := newFailCtrl(t, kube, dyn, snapG2)
		spec := &gang.Spec{ID: "train-uid", RootUID: "train-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "train", WKey: "default/train", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		rec.Gen = 2
		rec.Phase = gang.PhaseHoldM1
		rec.FallbackPolicy = workload.FallbackFail
		rec.HoldDeadlineUnix = now.Add(5 * time.Minute).Unix()
		rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "train-0-old", PodUID: "old-u0", Victim: true, State: gang.MemberCommitted, SnapshotID: snapG2, SnapshotGen: 2, SnapshotBucket: "mk-bkt"}
		rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "train-1-old", PodUID: "old-u1", Victim: false, State: gang.MemberPlugged}
		if _, _, err := c.mutateGangRecord(ctx, "train-uid", func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
			t.Fatal(err)
		}
		// Survivor 1 (no prior snapshot) replacement triggers HoldM1 -> Aborting.
		_, _ = mutatePodForTest(t, c, pod1, false)
		after1, _ := c.getGangRecord(ctx, "train-uid")
		if after1 == nil || after1.Phase != gang.PhaseAborting {
			t.Fatalf("expected HoldM1 -> Aborting on survivor replace, got %+v", after1)
		}
		// Victim 0 replacement must be denied 403 and preserve snapG2.
		resp0, _ := mutatePodForTest(t, c, pod0, false)
		if resp0.Allowed || resp0.Result == nil || resp0.Result.Code != http.StatusForbidden {
			t.Fatalf("expected victim 0 denied 403, got allowed=%v result=%+v", resp0.Allowed, resp0.Result)
		}
		assertFailHalted(t, c, kube, dyn, gcs, sm0Name, workload.BuildLogicalKey("default", sm0Name, "", ""), snapG2, "")
	})

	// Cross-cluster cases 5-7 (with recorded snapshot -> 403) and 4 fresh-first-launch controls (no snapshot -> cold).
	for _, tc := range []struct {
		name         string
		hasCRSnap    bool
		manifestKind string
		want403      bool
	}{
		{name: "xc_vip_cidr_with_snap", hasCRSnap: true, manifestKind: "vip", want403: true},
		{name: "xc_spec_fp_with_snap", hasCRSnap: true, manifestKind: "fp", want403: true},
		{name: "xc_25h_unclaimed_with_snap", hasCRSnap: true, manifestKind: "25h", want403: true},
		{name: "fresh_no_manifest", hasCRSnap: false, manifestKind: "none", want403: false},
		{name: "fresh_old_spec_fp", hasCRSnap: false, manifestKind: "fp", want403: false},
		{name: "fresh_48h_manifest", hasCRSnap: false, manifestKind: "48h", want403: false},
		{name: "fresh_tombstone", hasCRSnap: false, manifestKind: "tombstone", want403: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, pod0 := makeIndexedGangJobAndPod("default", "xc", "xc-uid", 2, 0, "", "xc-0", "", "", true)
			for _, m := range []map[string]string{job.Annotations, job.Spec.Template.Annotations, pod0.Annotations} {
				m[workload.AnnotationFallbackPolicy] = workload.FallbackFail
				m[workload.AnnotationCrossCluster] = "true"
			}
			sm0Name := workload.ReplicaMigrationName(workload.KindJob, "xc", "", 0, 0)
			last := ""
			if tc.hasCRSnap {
				last = snap0
			}
			kube := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(),
				mkSM(sm0Name, "xc", workload.FallbackFail, last, "", "mk-bkt"),
			)
			c, gcs := newFailCtrl(t, kube, dyn, snap0, snap1)
			spec, dec, err := c.gang.registry.Resolve(ctx, controllerGangReader{c: c}, pod0)
			if err != nil || dec != nil || spec == nil {
				t.Fatalf("resolve: %v %+v", err, dec)
			}
			if tc.manifestKind != "none" {
				st := makeCompleteTestGangState(c, spec, 4, now)
				st.SpecFingerprint = workload.ComputePodSpecFingerprint(workload.KindJob, &pod0.Spec)
				st.Members[0].SnapshotID = snap0
				st.Members[0].Bucket = "mk-bkt"
				st.Members[1].SnapshotID = snap1
				st.Members[1].Bucket = "mk-bkt"
				switch tc.manifestKind {
				case "vip":
					st.VIPCIDR = "198.19.0.0/24"
				case "fp":
					st.SpecFingerprint = "old-different-fp"
				case "25h":
					st.UpdatedAtUnix = now.Add(-25 * time.Hour).Unix()
				case "48h":
					st.UpdatedAtUnix = now.Add(-48 * time.Hour).Unix()
				case "tombstone":
					st.Tombstone = true
				}
				if err := gcs.SaveGangStateCAS(ctx, st, "0"); err != nil {
					t.Fatalf("SaveGangStateCAS: %v", err)
				}
			}
			resp, mut := mutatePodForTest(t, c, pod0, false)
			if tc.want403 {
				if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
					t.Fatalf("expected 403, got allowed=%v result=%+v", resp.Allowed, resp.Result)
				}
				assertFailHalted(t, c, kube, dyn, gcs, sm0Name, workload.BuildLogicalKey("default", sm0Name, "", ""), snap0, "")
			} else {
				if !resp.Allowed || mut.Annotations[annRestoreFrom] != "" || mut.Annotations[gang.AnnGangID] != "xc-uid" {
					t.Fatalf("expected fresh first-launch admitted cold, got allowed=%v result=%+v anns=%v", resp.Allowed, resp.Result, mut.Annotations)
				}
				if q := len(c.asyncDeleteCh); q != 0 {
					t.Fatalf("expected 0 queued deletes, got %d", q)
				}
			}
		})
	}
}

func TestDeploymentHydrationFailedExhaustedHalt(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797006000, 0).UTC()
	snapS := workload.FormatShardedSnapshotID("dep-0", now.Add(-10*time.Minute))
	snapP := workload.FormatShardedSnapshotID("dep-0", now.Add(-20*time.Minute))
	tpl := &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "trainer", Image: "example.invalid/app:1",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
		}}},
	}
	th2, err := workload.ComputeTemplateHashV2(tpl)
	if err != nil {
		t.Fatalf("ComputeTemplateHashV2: %v", err)
	}
	tplOther := tpl.DeepCopy()
	tplOther.Spec.Containers[0].Image = "example.invalid/app:2"
	th2Other, err := workload.ComputeTemplateHashV2(tplOther)
	if err != nil {
		t.Fatalf("ComputeTemplateHashV2 other: %v", err)
	}

	dmName := workload.DeploymentMigrationName("web")
	key := workload.BuildLogicalKey("default", dmName, "", "")
	makeDM := func(policy string, replicas int32, dstTH2 string) desiredMigration {
		return desiredMigration{
			Namespace:          "default",
			Name:               dmName,
			LogicalKey:         key,
			WorkloadKind:       workload.KindDeployment,
			WorkloadName:       "web",
			OwnerAPIVer:        "apps/v1",
			OwnerUID:           "dep-uid-dst",
			FallbackPolicy:     policy,
			CrossCluster:       true,
			DeploymentReplicas: ptr.To(replicas),
			TemplateHash:       "abc123",
			TemplateHashV2:     dstTH2,
			Annotations:        map[string]string{workload.AnnotationCrossCluster: "true"},
		}
	}
	makeWS := func(last, prev, prevBkt, srcTH2 string, exhausted bool, attempts int64, v1 bool) gcsstore.WorkloadState {
		ws := gcsstore.WorkloadState{
			LogicalKey:             key,
			Namespace:              "default",
			WorkloadKind:           workload.KindDeployment,
			WorkloadName:           "web",
			Phase:                  "Failed",
			FallbackPolicy:         workload.FallbackFail,
			LastSnapshotID:         last,
			SnapshotBucket:         "mk-bkt",
			PreviousSnapshotID:     prev,
			PreviousSnapshotBucket: prevBkt,
			ContainerName:          "trainer",
			PreemptionCount:        3,
			ColdRestartCount:       1,
			UpdatedAt:              now,
		}
		if !v1 {
			ext := &gcsstore.WorkloadStateExt{
				V:              gcsstore.WorkloadStateExtVersion,
				TemplateHashV2: srcTH2,
				ResetEpoch:     7,
			}
			if last != "" {
				ext.Slots = []gcsstore.WorkloadStateSlot{{
					SnapshotID:            last,
					Bucket:                "mk-bkt",
					Attempts:              attempts,
					Interruptions:         2,
					PostRestoreCrashCount: 1,
					Exhausted:             exhausted,
					Reason:                "global-attempts-exhausted",
				}}
			}
			ws.Ext = ext
		}
		return ws
	}

	// validateDeploymentHydrationState itself must stay strictly Suspended/Migrating.
	probeWS := makeWS(snapS, "", "", th2, true, 6, false)
	probeWS.V2Verified = true
	probeWS.HMACV2 = "deadbeef"
	if reason := validateDeploymentHydrationState(&probeWS, makeDM(workload.FallbackFail, 1, th2)); reason == "" {
		t.Fatal("validateDeploymentHydrationState must still reject Failed")
	}

	for _, tc := range []struct {
		name      string
		committed bool
		ws        gcsstore.WorkloadState
		dm        desiredMigration
		wantPhase string
		wantSnap  string
		wantHalt  bool
		failRS    bool
	}{
		{
			name: "exhausted_committed_halts", committed: true,
			ws:        makeWS(snapS, snapP, "unallowed-bkt", th2, true, 6, false),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Failed", wantSnap: snapS, wantHalt: true,
		},
		{
			name: "exhausted_404_halts_without_clearing", committed: false,
			ws:        makeWS(snapS, snapP, "mk-bkt", th2, true, 6, false),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Failed", wantSnap: snapS, wantHalt: true,
		},
		{
			name: "empty_id_halts", committed: false,
			ws: func() gcsstore.WorkloadState {
				w := makeWS("", "", "", th2, false, 0, false)
				w.OwnerUID = "dep-uid-dst"
				return w
			}(),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Failed", wantSnap: "", wantHalt: true,
		},
		{
			name: "mismatched_template_hash_v2_skips", committed: true,
			ws:        makeWS(snapS, "", "", th2Other, true, 6, false),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Pending",
		},
		{
			name: "local_only_non_exhausted_skips", committed: true,
			ws:        makeWS(snapS, "", "", th2, false, 1, false),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Pending",
		},
		{
			name: "legacy_v1_skips", committed: true,
			ws:        makeWS(snapS, "", "", "", false, 0, true),
			dm:        makeDM(workload.FallbackFail, 1, th2),
			wantPhase: "Pending",
		},
		{
			name: "cold_restart_skips", committed: true,
			ws:        makeWS(snapS, "", "", th2, true, 6, false),
			dm:        makeDM(workload.FallbackColdRestart, 1, th2),
			wantPhase: "Pending",
		},
		{
			name: "replicas_2_skips", committed: true,
			ws:        makeWS(snapS, "", "", th2, true, 6, false),
			dm:        makeDM(workload.FallbackFail, 2, th2),
			wantPhase: "Pending",
		},
		{
			name: "deploy_rs_err_fails_closed", committed: true,
			ws: makeWS(snapS, "", "", th2, true, 6, false),
			dm: func() desiredMigration {
				d := makeDM(workload.FallbackFail, 1, "")
				d.TemplateHash = ""
				return d
			}(),
			failRS: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var snaps []string
			if tc.committed {
				snaps = []string{snapS}
			}
			gcs, _ := newSignedRetryCarryGCS(t, snaps...)
			if err := gcs.SaveWorkloadState(ctx, tc.ws); err != nil {
				t.Fatalf("SaveWorkloadState: %v", err)
			}
			kube := k8sfake.NewSimpleClientset()
			if tc.failRS {
				kube.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, apierrors.NewInternalError(errors.New("rs get failed"))
				})
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds())
			c := newTestGangController(t, kube, dyn, gcs, false)
			c.localBucket = "mk-bkt"
			c.nowFn = func() time.Time { return now }
			if tc.failRS {
				rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
				_ = rsIdx.Add(&appsv1.ReplicaSet{
					ObjectMeta: metav1.ObjectMeta{
						Name: "web-abc123", Namespace: "default", UID: "rs-uid",
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "apps/v1", Kind: workload.KindDeployment, Name: "web", UID: "dep-uid-dst",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1))},
				})
				c.informersMu.Lock()
				c.rsLister = appslisters.NewReplicaSetLister(rsIdx)
				c.informersMu.Unlock()
				c.informersSynced.Store(true)
			}

			newSM, status, hydSnap, cleanup, err := c.buildHydratedHibernautDeferringCleanup(ctx, tc.dm, false, true)
			if tc.failRS {
				if err == nil {
					t.Fatal("expected error when deployRSErr != nil and dstTH2 is empty")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if status["phase"] != tc.wantPhase || hydSnap != tc.wantSnap {
				t.Fatalf("got phase=%v snap=%q, want phase=%q snap=%q (status=%+v)", status["phase"], hydSnap, tc.wantPhase, tc.wantSnap, status)
			}
			if tc.wantHalt {
				if cleanup == nil {
					t.Fatal("expected exhaustedFailHaltCleanup to be chained")
				}
				cleanup(ctx, newSM, nil)
				if !hasEventReasonInNS(t, kube, "default", events.ReasonFallbackFailHalted) {
					t.Fatal("expected FallbackFailHalted event from cleanup")
				}
			}
			if tc.wantSnap == snapS {
				if status["lastSnapshotID"] != snapS || status["snapshotBucket"] != "mk-bkt" || status["exhaustedSnapshotID"] != snapS {
					t.Fatalf("unexpected snapshot fields: %+v", status)
				}
				if status["previousSnapshotID"] != snapP {
					t.Fatalf("expected previousSnapshotID=%q, got %v", snapP, status["previousSnapshotID"])
				}
				wantPrevBkt := ""
				if tc.ws.PreviousSnapshotBucket == "mk-bkt" {
					wantPrevBkt = "mk-bkt"
				}
				gotPrevBkt, _ := status["previousSnapshotBucket"].(string)
				if gotPrevBkt != wantPrevBkt {
					t.Fatalf("expected previousSnapshotBucket=%q, got %q", wantPrevBkt, gotPrevBkt)
				}
				if status["restoreAttempts"] != int64(6) || status["restoreInterruptions"] != int64(2) || status["postRestoreCrashCount"] != int64(1) {
					t.Fatalf("unexpected slot counters: %+v", status)
				}
				if newSM.GetAnnotations()[workload.AnnotationHydratedResetEpoch] != "7" {
					t.Fatalf("expected resetEpoch annotation 7, got %v", newSM.GetAnnotations())
				}
				loaded, lErr := gcs.LoadWorkloadState(ctx, key)
				if lErr != nil || loaded == nil || loaded.LastSnapshotID != snapS {
					t.Fatalf("expected WorkloadState preserved (not cleared as dangling), got %+v err=%v", loaded, lErr)
				}
			}
		})
	}
}

func TestGangHydrationNamespaceBeforeTombstoneAndIdentityConflict(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797007000, 0).UTC()
	gcs, _ := newCASGangGCS(t, "bkt")
	kube := k8sfake.NewSimpleClientset()
	c := newTestGangController(t, kube, nil, gcs, true)
	c.nowFn = func() time.Time { return now }

	// 1. Namespace mismatch checked before Tombstone -> genFloor == 0.
	tomb := gcsstore.GangState{
		WKey:          "ns-b/train",
		Namespace:     "ns-b",
		RootKind:      workload.KindJob,
		RootName:      "train",
		Gen:           99,
		Size:          2,
		Tombstone:     true,
		UpdatedAtUnix: now.Unix(),
	}
	if err := gcs.SaveGangStateCAS(ctx, tomb, "0"); err != nil {
		t.Fatal(err)
	}
	otherNS := &gang.Spec{ID: "a-uid", WKey: "ns-b/train", Namespace: "ns-a", RootKind: workload.KindJob, RootName: "train", Size: 2}
	rec, _, _, warn, genFloor, err := c.hydrateGangFromBucket(ctx, nil, otherNS, gang.ModeAuto, gang.DefaultHoldTimeout, "", false)
	if err != nil || rec != nil || genFloor != 0 || warn == "" {
		t.Fatalf("expected namespace mismatch before tombstone with genFloor=0, got rec=%v warn=%q genFloor=%d err=%v", rec, warn, genFloor, err)
	}

	// 2. Same-path distinct key (ml/team/run vs ml/team__run) rejected and not overwritten.
	orig := gcsstore.GangState{
		WKey:          "ml/team/run",
		Namespace:     "ml",
		RootKind:      workload.KindJob,
		RootName:      "run",
		Gen:           77,
		Size:          2,
		Tombstone:     true,
		UpdatedAtUnix: now.Add(-48 * time.Hour).Unix(),
	}
	if err := gcs.SaveGangStateCAS(ctx, orig, "0"); err != nil {
		t.Fatal(err)
	}
	collSpec := &gang.Spec{ID: "c-uid", WKey: "ml/team__run", Namespace: "ml", RootKind: workload.KindJob, RootName: "run", Size: 2}
	rec, _, _, _, genFloor, err = c.hydrateGangFromBucket(ctx, nil, collSpec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false)
	var idErr *gcsstore.GangManifestIdentityMismatchError
	if rec != nil || genFloor != 0 || !errors.As(err, &idErr) {
		t.Fatalf("expected identity mismatch error with genFloor=0, got rec=%v genFloor=%d err=%v", rec, genFloor, err)
	}
	collRec := &gang.Record{ID: "c-uid", WKey: "ml/team__run", Namespace: "ml", FallbackPolicy: workload.FallbackColdRestart}
	wrote, mErr := c.mutateGangManifestAllowingExpiredUnverifiable(ctx, gcs, collRec, now.Add(72*time.Hour), func(*gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		return &gcsstore.GangState{WKey: "ml/team__run", Namespace: "ml", Gen: 1, Size: 2}, true, nil
	})
	if wrote || !errors.As(mErr, &idErr) {
		t.Fatalf("expected identity mismatch never overwritten, got wrote=%v err=%v", wrote, mErr)
	}
}

func TestSyncGangHydratedStatusIncompatibleAndStaleBucket(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797008000, 0).UTC()
	smIncompat := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": "g-0", "namespace": "default", "uid": "sm-0"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "fallbackPolicy": workload.FallbackFail},
		"status": map[string]any{
			"phase":                   "Migrating",
			"lastSnapshotID":          "snap-new",
			"restoreTargetSnapshotID": "snap-prev",
			"incompatibleSnapshotIDs": []any{"snap-new"},
		},
	}}
	smStaleBkt := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
		"metadata": map[string]any{"name": "g-1", "namespace": "default", "uid": "sm-1"},
		"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g"},
		"status": map[string]any{
			"phase":                 "Migrating",
			"lastSnapshotID":        "snap-old",
			"snapshotBucket":        "old-bkt",
			"lastSnapshotCreatedAt": "2026-01-01T00:00:00Z",
		},
	}}
	kube := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), smIncompat, smStaleBkt)
	c := newTestGangController(t, kube, dyn, nil, true)
	c.nowFn = func() time.Time { return now }

	ok, snapExhausted, latest, err := c.syncGangHydratedHibernautStatusDetailed(ctx, "default", "g-0", "snap-new", "bkt", true, false)
	if err != nil || ok || snapExhausted || latest == nil {
		t.Fatalf("expected locally blocked (false, false, latest, nil), got ok=%v exhausted=%v latest=%v err=%v", ok, snapExhausted, latest != nil, err)
	}
	// Also verify gangConstrainRestoreTarget with smObj==nil falls back to latestSM and returns 403 under Fail.
	spec := &gang.Spec{ID: "g-uid", RootUID: "g-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "g", WKey: "default/g", Size: 2, Index: 0}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
	rec.Gen = 2
	rec.Phase = gang.PhaseSuspended
	rec.ManifestWritten = true
	rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-new", SnapshotGen: 2, SnapshotBucket: "bkt"}
	gctx := &gangAdmissionContext{spec: spec, rec: rec, slotTakeover: false}
	rt, rb := "", ""
	_, cErr := c.gangConstrainRestoreTarget(ctx, gctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "g-0", Namespace: "default"}}, nil, workload.Target{}, "g-0", false, &rt, &rb, nil)
	var forbErr *gangForbiddenAdmissionError
	if !errors.As(cErr, &forbErr) || rt != "" {
		t.Fatalf("expected 403 forbidden for locally incompatible snapshot under Fail, got rt=%q err=%v", rt, cErr)
	}
	got0, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "g-0", metav1.GetOptions{})
	if phase, _, _ := unstructured.NestedString(got0.Object, "status", "phase"); phase != "Failed" {
		t.Fatalf("expected latestSM fallback to mark g-0 Failed, got %q", phase)
	}

	// Stale snapshotBucket cleared when lastSnap != snapID && snapBucket == "".
	ok, _, _, err = c.syncGangHydratedHibernautStatusDetailed(ctx, "default", "g-1", "snap-fresh", "", true, false)
	if err != nil || !ok {
		t.Fatalf("expected sync ok, got ok=%v err=%v", ok, err)
	}
	got1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "g-1", metav1.GetOptions{})
	last, _, _ := unstructured.NestedString(got1.Object, "status", "lastSnapshotID")
	bkt, hasBkt, _ := unstructured.NestedString(got1.Object, "status", "snapshotBucket")
	if last != "snap-fresh" || hasBkt || bkt != "" {
		t.Fatalf("expected stale snapshotBucket cleared, got last=%q hasBkt=%v bkt=%q", last, hasBkt, bkt)
	}
}

func TestGangFanOutClaimFencedIsEssentialWithinHardLimit(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797009000, 0).UTC()
	spec := &gang.Spec{ID: "f-uid", RootUID: "f-uid", Namespace: "default", RootKind: workload.KindJob, RootName: "f", WKey: "default/f", Size: 2}
	makeRec := func(fenced bool, rev uint64) *gang.Record {
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
		rec.Gen = 2
		rec.Rev = rev
		rec.Phase = gang.PhaseSuspended
		rec.ClaimFenced = fenced
		rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "f-0", PodUID: "u-0", Victim: true, State: gang.MemberCommitted, SnapshotID: "s0", SnapshotGen: 2}
		gang.SyncDirectiveRevs(rec)
		return rec
	}

	// Pad pod right above MaxPodMetadataBytes (240 KiB) but well below MaxK8sAnnotationsBytes (256 KiB).
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "f-0", Namespace: "default", UID: types.UID("u-0"),
		Annotations: map[string]string{"example.com/pad": strings.Repeat("a", gang.MaxPodMetadataBytes+100)},
	}}
	kube := k8sfake.NewSimpleClientset(pod)
	c := newTestGangController(t, kube, nil, nil, true)
	c.nowFn = func() time.Time { return now }

	// Non-essential growing update is skipped.
	recPlain := makeRec(false, 2)
	c.writeGangPodDirective(&gangFanOutTask{gangID: "f-uid", ns: "default", podName: "f-0", podUID: "u-0", index: 0, memberIdxStr: "0", gen: 2, rev: 2, rec: recPlain})
	got, _ := kube.CoreV1().Pods("default").Get(ctx, "f-0", metav1.GetOptions{})
	if got.Annotations[gang.AnnGangDirective] != "" {
		t.Fatal("expected non-essential directive skipped above MaxPodMetadataBytes")
	}

	// ClaimFenced growing update is essential and written when <= MaxK8sAnnotationsBytes.
	recFenced := makeRec(true, 3)
	c.writeGangPodDirective(&gangFanOutTask{gangID: "f-uid", ns: "default", podName: "f-0", podUID: "u-0", index: 0, memberIdxStr: "0", gen: 2, rev: 3, rec: recFenced})
	got, _ = kube.CoreV1().Pods("default").Get(ctx, "f-0", metav1.GetOptions{})
	var dir gang.Directive
	if err := json.Unmarshal([]byte(got.Annotations[gang.AnnGangDirective]), &dir); err != nil || !dir.ClaimFenced {
		t.Fatalf("expected ClaimFenced directive written, got raw=%q err=%v", got.Annotations[gang.AnnGangDirective], err)
	}

	// Above MaxK8sAnnotationsBytes hard ceiling, even ClaimFenced is skipped.
	hugePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "f-0", Namespace: "default", UID: types.UID("u-0"),
		Annotations: map[string]string{"example.com/pad": strings.Repeat("a", gang.MaxK8sAnnotationsBytes)},
	}}
	kubeHuge := k8sfake.NewSimpleClientset(hugePod)
	cHuge := newTestGangController(t, kubeHuge, nil, nil, true)
	cHuge.writeGangPodDirective(&gangFanOutTask{gangID: "f-uid", ns: "default", podName: "f-0", podUID: "u-0", index: 0, memberIdxStr: "0", gen: 2, rev: 3, rec: recFenced})
	gotHuge, _ := kubeHuge.CoreV1().Pods("default").Get(ctx, "f-0", metav1.GetOptions{})
	if gotHuge.Annotations[gang.AnnGangDirective] != "" {
		t.Fatal("expected ClaimFenced directive skipped above MaxK8sAnnotationsBytes")
	}
}
