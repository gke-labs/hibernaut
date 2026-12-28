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

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

func TestHydrationV2RetryCapsLegacyFailedAndDeploymentTemplateHash(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	hmacKey := []byte("controller-v2-hmac-key-012345678")

	gcsCli, _ := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.SetManifestHMACKey(hmacKey, true)
	snap1 := workload.FormatShardedSnapshotID("mk-job-0", time.Unix(1797000200, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")

	newCtrl := func(objs ...runtime.Object) (*Controller, *k8sfake.Clientset, *dynamicfake.FakeDynamicClient) {
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, objs...)
		c := &Controller{
			clientset:   kube,
			dynClient:   dyn,
			gcsClient:   gcsCli,
			localBucket: "mk-bkt",
			nowFn:       func() time.Time { return now },
			log:         logr.Discard(),
		}
		return c, kube, dyn
	}

	// 1. Cluster-local ABI skew (phase=Failed, attempts=1, exhausted=false) does NOT block Cluster B.
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/abi-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "abi-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Failed",
		FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-abi", UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 2,
			Slots: []gcsstore.WorkloadStateSlot{{
				SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1, Interruptions: 2, PostRestoreCrashCount: 1,
				Exhausted: false, Reason: "cluster-local-abi-skew",
			}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	c1, _, _ := newCtrl()
	sm1, st1, _, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "abi-job", LogicalKey: "default/abi-job",
		WorkloadKind: workload.KindJob, WorkloadName: "abi-job", FallbackPolicy: workload.FallbackFail,
		PrebuiltWorkloadName: "wl-abi", CrossCluster: true,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	if st1["phase"] != "Migrating" || st1["restoreAttempts"] != int64(1) || st1["restoreInterruptions"] != int64(2) || st1["postRestoreCrashCount"] != int64(1) {
		t.Fatalf("unexpected cluster-local skew hydration status: %+v", st1)
	}
	if sm1.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "1" || sm1.GetAnnotations()[workload.AnnotationHydratedResetEpoch] != "2" {
		t.Fatalf("unexpected hydration annotations: %+v", sm1.GetAnnotations())
	}

	// 2. Global attempt cap (6) under Fail hydrates Failed, emits FallbackFailHalted, and sets Kueue Workload spec.active=false.
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/exh-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "exh-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Failed",
		FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-exh", UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 1,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 6}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	wl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]any{
			"name": "wl-exh", "namespace": "default", "uid": "wl-uid-1",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "batch/v1", "kind": "Job", "name": "exh-job", "uid": "job-uid-exh", "controller": true,
			}},
		},
		"spec": map[string]any{"active": true},
	}}
	c2, kube2, dyn2 := newCtrl(wl)
	created, err := c2.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn2, desiredMigration{
		Namespace: "default", Name: "exh-job", LogicalKey: "default/exh-job",
		WorkloadKind: workload.KindJob, WorkloadName: "exh-job", OwnerAPIVer: "batch/v1", OwnerUID: "job-uid-exh",
		FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-exh", CrossCluster: true,
	}, nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if ph, _, _ := unstructured.NestedString(created.Object, "status", "phase"); ph != "Failed" {
		t.Fatalf("expected Failed phase, got %q", ph)
	}
	gotWL, err := dyn2.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-exh", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if active, found, _ := unstructured.NestedBool(gotWL.Object, "spec", "active"); !found || active {
		t.Fatalf("expected Kueue Workload spec.active=false, got found=%v active=%v", found, active)
	}
	evs, _ := kube2.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawHalt := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonFallbackFailHalted {
			sawHalt = true
		}
	}
	if !sawHalt {
		t.Fatalf("expected FallbackFailHalted event, got %+v", evs.Items)
	}

	// 2b. Global interruption cap (6) is exempt: hydrates Migrating with restoreInterruptions=6
	// so the 7th+ interruption charges restoreAttempts up to the global attempt cap.
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/intr-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "intr-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
		FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-intr", UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 1,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Interruptions: 6}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	_, stIntr, _, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "intr-job", LogicalKey: "default/intr-job",
		WorkloadKind: workload.KindJob, WorkloadName: "intr-job", FallbackPolicy: workload.FallbackFail,
		PrebuiltWorkloadName: "wl-intr", CrossCluster: true,
	}, false)
	if err != nil || stIntr["phase"] != "Migrating" || stIntr["restoreInterruptions"] != int64(6) || stIntr["exhaustedSnapshotID"] != nil {
		t.Fatalf("expected interruptions=6 to hydrate Migrating (exempt), got status=%+v err=%v", stIntr, err)
	}

	// 2c. SecurityFingerprintMismatch exhaustion does NOT fall back to an unexhausted PreviousSnapshotID.
	snapPrev := workload.FormatShardedSnapshotID("mk-job-0", time.Unix(1797000100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapPrev, "trainer")
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/secfp-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "secfp-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt",
		PreviousSnapshotID: snapPrev, PreviousSnapshotBucket: "mk-bkt",
		Phase: "Failed", FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-secfp", UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 1,
			Slots: []gcsstore.WorkloadStateSlot{{
				SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1, Exhausted: true,
				Reason: workload.EventReasonSecurityFingerprintMismatch,
			}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	_, stSec, secSnap, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "secfp-job", LogicalKey: "default/secfp-job",
		WorkloadKind: workload.KindJob, WorkloadName: "secfp-job", FallbackPolicy: workload.FallbackFail,
		PrebuiltWorkloadName: "wl-secfp", CrossCluster: true,
	}, false)
	if err != nil || stSec["phase"] != "Failed" || stSec["exhaustedSnapshotID"] != snap1 || stSec["restoreTargetSnapshotID"] != nil || secSnap == snapPrev {
		t.Fatalf("expected SecurityFingerprintMismatch to halt without fallback, got snap=%q status=%+v err=%v", secSnap, stSec, err)
	}

	// 3. Signed legacy v1 Failed+Fail with matching prebuiltWorkloadName halts; non-matching stays Migrating.
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/leg-job", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "leg-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Failed",
		FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-leg", OwnerUID: "old-owner", UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	_, stLeg, _, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "leg-job", LogicalKey: "default/leg-job",
		WorkloadKind: workload.KindJob, WorkloadName: "leg-job", FallbackPolicy: workload.FallbackFail,
		PrebuiltWorkloadName: "wl-leg", OwnerUID: "new-owner", CrossCluster: true,
	}, false)
	if err != nil || stLeg["phase"] != "Failed" {
		t.Fatalf("expected signed legacy v1 Failed+Fail to halt, got status=%+v err=%v", stLeg, err)
	}
	_, stLegOther, _, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "leg-job", LogicalKey: "default/leg-job",
		WorkloadKind: workload.KindJob, WorkloadName: "leg-job", FallbackPolicy: workload.FallbackFail,
		PrebuiltWorkloadName: "wl-other", OwnerUID: "new-owner", ExplicitWorkloadKey: true, CrossCluster: true,
	}, false)
	if err != nil || stLegOther["phase"] != "Migrating" {
		t.Fatalf("expected non-matching signed legacy v1 Failed+Fail to stay Migrating, got status=%+v err=%v", stLegOther, err)
	}

	// 4. Cross-cluster Deployment replicas=1 hydrates ONLY with valid hmacV2, phase in {Suspended, Migrating},
	// and matching TemplateHashV2 (even across different native pod-template-hash).
	tpl := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web", workload.LabelPodTemplateHash: "src-hash"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}}},
	}
	th2, err := workload.ComputeTemplateHashV2(tpl)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/deploy-web", Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "web",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Suspended", UpdatedAt: now,
		Ext: &gcsstore.WorkloadStateExt{V: 2, TemplateHashV2: th2},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}
	depSM, depSt, depSnap, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "deploy-web", LogicalKey: "default/deploy-web",
		WorkloadKind: workload.KindDeployment, WorkloadName: "web", CrossCluster: true,
		DeploymentReplicas: ptr.To(int32(1)), TemplateHash: "dst-hash-136", TemplateHashV2: th2,
	}, false)
	if err != nil || depSnap != snap1 || depSt["phase"] != "Migrating" || depSt["templateHash"] != "dst-hash-136" {
		t.Fatalf("expected Deployment hydration: snap=%q st=%+v err=%v", depSnap, depSt, err)
	}
	if depSM.GetAnnotations()[workload.AnnotationTemplateHashV2] != th2 {
		t.Fatalf("expected %s=%s, got %+v", workload.AnnotationTemplateHashV2, th2, depSM.GetAnnotations())
	}

	// Mismatched TemplateHashV2 -> cold + Warning.
	cDep, kubeDep, dynDep := newCtrl()
	badDep, err := cDep.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynDep, desiredMigration{
		Namespace: "default", Name: "deploy-web", LogicalKey: "default/deploy-web",
		WorkloadKind: workload.KindDeployment, WorkloadName: "web", CrossCluster: true,
		DeploymentReplicas: ptr.To(int32(1)), TemplateHash: "dst-hash-136",
		TemplateHashV2: "th2-ffffffffffffffffffffffffffffffffffffffff",
	}, nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if ph, _, _ := unstructured.NestedString(badDep.Object, "status", "phase"); ph != "Pending" {
		t.Fatalf("expected cold Pending on TemplateHashV2 mismatch, got %q", ph)
	}
	depEvs, _ := kubeDep.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawSkip := false
	for _, ev := range depEvs.Items {
		if ev.Reason == events.ReasonWorkloadStateHydrationSkipped {
			sawSkip = true
		}
	}
	if !sawSkip {
		t.Fatalf("expected WorkloadStateHydrationSkipped warning event, got %+v", depEvs.Items)
	}

	// replicas=2 (while still Suspended) -> cold; legacy v1 (no hmacV2) -> cold; Phase Running -> cold.
	if _, _, s, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "deploy-web", LogicalKey: "default/deploy-web",
		WorkloadKind: workload.KindDeployment, WorkloadName: "web", CrossCluster: true,
		DeploymentReplicas: ptr.To(int32(2)), TemplateHash: "dst-hash-136", TemplateHashV2: th2,
	}, false); err != nil || s != "" {
		t.Fatalf("expected replicas=2 Deployment cold, got snap=%q err=%v", s, err)
	}
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/deploy-leg", Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "leg",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Suspended", UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, s, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "deploy-leg", LogicalKey: "default/deploy-leg",
		WorkloadKind: workload.KindDeployment, WorkloadName: "leg", CrossCluster: true,
		DeploymentReplicas: ptr.To(int32(1)), TemplateHash: "dst-hash-136", TemplateHashV2: th2,
	}, false); err != nil || s != "" {
		t.Fatalf("expected legacy v1 Deployment without hmacV2 cold, got snap=%q err=%v", s, err)
	}
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/deploy-web", Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "web",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Running", UpdatedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, s, err := c1.buildHydratedHibernautInMemory(ctx, desiredMigration{
		Namespace: "default", Name: "deploy-web", LogicalKey: "default/deploy-web",
		WorkloadKind: workload.KindDeployment, WorkloadName: "web", CrossCluster: true,
		DeploymentReplicas: ptr.To(int32(1)), TemplateHash: "dst-hash-136", TemplateHashV2: th2,
	}, false); err != nil || s != "" {
		t.Fatalf("expected Running Deployment cold, got snap=%q err=%v", s, err)
	}
}

func TestStockoutBackoffGangRequiresAllOpen(t *testing.T) {
	ctx := context.Background()
	kube := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "g-0", Namespace: "default", UID: "u0",
			Annotations: map[string]string{gang.AnnGangID: "gid", gang.AnnGangIndex: "0"},
		},
	}
	_, _, _ = c.mutateGangRecord(ctx, "gid", func(*gang.Record) (*gang.Record, bool, error) {
		return &gang.Record{
			SchemaVersion: 1, ID: "gid", Namespace: "default", Size: 2, Gen: 2, Rev: 10,
			Phase: gang.PhaseResuming, ResumeOpenRev: 10,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, PodUID: "u0", State: gang.MemberOpen, OpenRev: 10, SnapshotID: "s0", SnapshotGen: 2},
				1: {Index: 1, PodUID: "u1", State: gang.MemberMapped, MappedRev: 9, SnapshotID: "s1", SnapshotGen: 2},
			},
		}, true, nil
	})
	if c.isGangAllOpenForResumedPod(ctx, pod, "u0", "s0") {
		t.Fatal("expected false when only 1/2 gang members are Open")
	}
	_, _, _ = c.mutateGangRecord(ctx, "gid", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Phase = gang.PhaseRunning
		cur.LastReason = "resumed"
		cur.Members[0].State = gang.MemberReady
		cur.Members[1].State = gang.MemberReady
		return cur, true, nil
	})
	if !c.isGangAllOpenForResumedPod(ctx, pod, "u0", "s0") {
		t.Fatal("expected true once all 2/2 gang members opened and transitioned to Running (resumed)")
	}
}

func TestWorkloadStateV2ControllerHardening(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	now := time.Date(2026, 12, 24, 13, 0, 0, 0, time.UTC)
	hmacKey := []byte("controller-v2-hard-key-012345678")

	gcsCli, fakeGCS := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.SetManifestHMACKey(hmacKey, true)
	snap0 := workload.FormatShardedSnapshotID("mk-job-0", time.Unix(1797001000, 0))
	snap1 := workload.FormatShardedSnapshotID("mk-job-0", time.Unix(1797001100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap0, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snap1, "trainer")

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	t.Run("unverified_v2_slot_ignored", func(t *testing.T) {
		ws := &gcsstore.WorkloadState{
			V2Verified: false,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 6, Exhausted: true}},
			},
		}
		slot, exh, reason := evaluateHydratedSnapshotSlot(ws, desiredMigration{FallbackPolicy: workload.FallbackFail}, snap1, "mk-bkt", "mk-bkt")
		if exh || slot.Attempts != 0 || reason != "" {
			t.Fatalf("expected unverified v2 slot ignored, got slot=%+v exh=%v reason=%q", slot, exh, reason)
		}
	})

	t.Run("empty_snapshot_v2_failed_halts_and_expiry_chains_halt_cleanup", func(t *testing.T) {
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/empty-v2", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "empty-v2",
			LastSnapshotID: "", Phase: "Failed", FallbackPolicy: workload.FallbackFail,
			PrebuiltWorkloadName: "wl-empty", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		kube := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		c := &Controller{clientset: kube, dynClient: dyn, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		_, st, _, err := c.buildHydratedHibernautInMemory(ctx, desiredMigration{
			Namespace: "default", Name: "empty-v2", LogicalKey: "default/empty-v2",
			WorkloadKind: workload.KindJob, WorkloadName: "empty-v2",
			FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-empty", CrossCluster: true,
		}, false)
		if err != nil || st["phase"] != "Failed" {
			t.Fatalf("expected verified empty-snapshot v2 Failed+Fail to halt, got st=%+v err=%v", st, err)
		}

		// Expired v2 snapshot under Fail sets clearedWS.FallbackPolicy=Fail and deactivates Kueue Workload.
		snapExp := workload.FormatShardedSnapshotID("mk-exp-0", time.Unix(1797000001, 0))
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", snapExp, "trainer")
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/exp-v2", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "exp-v2",
			ContainerName: "trainer", LastSnapshotID: snapExp, SnapshotBucket: "mk-bkt",
			LastSnapshotCreatedAt: now.Add(-48 * time.Hour).Format(time.RFC3339),
			Phase:                 "Migrating", FallbackPolicy: workload.FallbackColdRestart,
			PrebuiltWorkloadName: "wl-exp", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 2},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		wl := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
			"metadata": map[string]any{
				"name": "wl-exp", "namespace": "default", "uid": "wl-exp-uid",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": "exp-v2", "uid": "job-exp-uid", "controller": true,
				}},
			},
			"spec": map[string]any{"active": true},
		}}
		dynExp := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wl)
		cExp := &Controller{clientset: k8sfake.NewSimpleClientset(), dynClient: dynExp, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		_, err = cExp.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynExp, desiredMigration{
			Namespace: "default", Name: "exp-v2", LogicalKey: "default/exp-v2",
			WorkloadKind: workload.KindJob, WorkloadName: "exp-v2", OwnerAPIVer: "batch/v1", OwnerUID: "job-exp-uid",
			FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-exp", CrossCluster: true,
			Annotations: map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}, nil, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		gotWL, _ := dynExp.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-exp", metav1.GetOptions{})
		if active, found, _ := unstructured.NestedBool(gotWL.Object, "spec", "active"); !found || active {
			t.Fatalf("expected expired Fail halt to deactivate Kueue Workload, got found=%v active=%v", found, active)
		}
		cleared, err := gcsCli.LoadWorkloadState(ctx, "default/exp-v2")
		if err != nil || cleared == nil || cleared.Phase != "Failed" || cleared.FallbackPolicy != workload.FallbackFail {
			t.Fatalf("expected clearedWS Phase=Failed FallbackPolicy=Fail, got %+v err=%v", cleared, err)
		}
	})

	t.Run("n6_prev5_stamps_exhausted_admits_single_node_and_halts_gang", func(t *testing.T) {
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/n6p5", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "n6p5",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snap0, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-n6p5", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{
					{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 6, Exhausted: true},
					{SnapshotID: snap0, Bucket: "mk-bkt", Attempts: 5, Interruptions: 1},
				},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "n6p5", Namespace: "default", UID: "job-n6p5"}}
		kube := k8sfake.NewSimpleClientset(job)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		c := &Controller{clientset: kube, dynClient: dyn, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		cr, err := c.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn, desiredMigration{
			Namespace: "default", Name: "n6p5", LogicalKey: "default/n6p5",
			WorkloadKind: workload.KindJob, WorkloadName: "n6p5", OwnerAPIVer: "batch/v1", OwnerUID: "job-n6p5",
			FallbackPolicy: workload.FallbackFail, PrebuiltWorkloadName: "wl-n6p5", CrossCluster: true,
		}, nil, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		exh, _, _ := unstructured.NestedString(cr.Object, "status", "exhaustedSnapshotID")
		rt, _, _ := unstructured.NestedString(cr.Object, "status", "restoreTargetSnapshotID")
		att, _, _ := unstructured.NestedInt64(cr.Object, "status", "restoreAttempts")
		if exh != snap1 || rt != snap0 || att != 5 {
			t.Fatalf("expected exh=%s rt=%s att=5, got exh=%q rt=%q att=%d", snap1, snap0, exh, rt, att)
		}

		// Single-node Pod admission admits prev (snap0) despite exhaustedSnapshotID=snap1.
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "n6p5-pod", Namespace: "default", UID: "pod-n6p5",
				Labels:      map[string]string{labelEnabled: "true", "job-name": "n6p5"},
				Annotations: map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "n6p5", UID: "job-n6p5", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "trainer", Image: "img:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
		}
		rawPod, _ := json.Marshal(pod)
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), snap0) {
			t.Fatalf("expected single-node admission of prev=%s, got allowed=%v result=%+v patch=%s", snap0, resp.Allowed, resp.Result, string(resp.Patch))
		}

		// Gang sync rejects exhausted N and gangConstrainRestoreTarget aborts + halts (403) under Fail.
		ok, err := c.syncGangHydratedHibernautStatus(ctx, "default", "n6p5", snap1, "mk-bkt", true, false)
		if err != nil || ok {
			t.Fatalf("expected syncGangHydratedHibernautStatus to reject exhausted N, got ok=%v err=%v", ok, err)
		}
		gangKube := k8sfake.NewSimpleClientset()
		gangDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, cr.DeepCopy())
		gc := newTestGangController(t, gangKube, gangDyn, gcsCli, true)
		gc.nowFn = func() time.Time { return now }
		spec := &gang.Spec{ID: "job-g-n6p5", WKey: "default/g-n6p5", Namespace: "default", RootKind: "Job", RootName: "g-n6p5", Size: 2, Index: 0}
		rec := &gang.Record{
			ID: "job-g-n6p5", WKey: "default/g-n6p5", Namespace: "default", RootKind: "Job", RootName: "g-n6p5",
			Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Gen: 2, Phase: gang.PhaseSuspended,
			CrossCluster: true, ManifestWritten: true, ManifestGen: 2,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, SnapshotID: snap1, SnapshotBucket: "mk-bkt", SnapshotGen: 2, Victim: true, State: gang.MemberCommitted},
				1: {Index: 1, SnapshotID: "snap-peer", SnapshotBucket: "mk-bkt", SnapshotGen: 2, Victim: true, State: gang.MemberCommitted},
			},
		}
		_, _, _ = gc.mutateGangRecord(ctx, spec.ID, func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil })
		gPod := pod.DeepCopy()
		gctx := &gangAdmissionContext{spec: spec, rec: rec.Clone(), crossCluster: true, slotTakeover: true}
		gRT, gRB := snap0, "mk-bkt"
		_, cErr := gc.gangConstrainRestoreTarget(ctx, gctx, gPod, cr.DeepCopy(), workload.Target{Namespace: "default", HibernautName: "n6p5", LogicalKey: "default/n6p5"}, "n6p5", false, &gRT, &gRB, nil)
		reason, code := gangAdmissionErrorStatus(cErr)
		if cErr == nil || code != http.StatusForbidden || reason != metav1.StatusReasonForbidden || gRT != "" || gctx.rec.Phase != gang.PhaseAborting {
			t.Fatalf("expected 403 Forbidden + PhaseAborting + empty rt, got err=%v code=%d rt=%q phase=%s", cErr, code, gRT, gctx.rec.Phase)
		}
		failedSM, _ := gangDyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "n6p5", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(failedSM.Object, "status", "phase"); ph != "Failed" {
			t.Fatalf("expected companion CR marked Failed, got %q", ph)
		}
	})

	t.Run("n_viable_prev6_and_fallback_baseline_lifecycle", func(t *testing.T) {
		// N=viable (1), prev=6 hydrates N (not prev) and admits N.
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/n1p6", Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "n1p6",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snap0, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", FallbackPolicy: workload.FallbackFail, UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{
					{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1},
					{SnapshotID: snap0, Bucket: "mk-bkt", Attempts: 6, Exhausted: true},
				},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "n1p6", Namespace: "default", UID: "job-n1p6"}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		c := &Controller{clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		cr, err := c.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn, desiredMigration{
			Namespace: "default", Name: "n1p6", LogicalKey: "default/n1p6",
			WorkloadKind: workload.KindJob, WorkloadName: "n1p6", OwnerAPIVer: "batch/v1", OwnerUID: "job-n1p6",
			FallbackPolicy: workload.FallbackFail, CrossCluster: true,
		}, nil, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "n1p6-pod", Namespace: "default", UID: "pod-n1p6",
				Labels:          map[string]string{labelEnabled: "true", "job-name": "n1p6"},
				Annotations:     map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "n1p6", UID: "job-n1p6", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "trainer", Image: "img:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
		}
		rawPod, _ := json.Marshal(pod)
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPod}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), snap1) {
			t.Fatalf("expected admission of viable N=%s, got allowed=%v result=%+v", snap1, resp.Allowed, resp.Result)
		}
		// Once agent rejects prev=6 and marks CR Failed, next Pod admission is denied 403.
		_ = unstructured.SetNestedField(cr.Object, "Failed", "status", "phase")
		_ = unstructured.SetNestedField(cr.Object, snap1, "status", "exhaustedSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cr, metav1.UpdateOptions{})
		resp2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPod}})
		if resp2.Allowed || resp2.Result == nil || resp2.Result.Code != http.StatusForbidden {
			t.Fatalf("expected 403 after N=viable/prev=6 fails, got allowed=%v result=%+v", resp2.Allowed, resp2.Result)
		}

		// Baseline lifecycle: kept during Resumed with attempts>0, cleared after 60s zeroing or lastSnapshotID change, seeded on N-1 switch.
		sm := cr.DeepCopy()
		_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "restoreAttempts")
		if clr, seed, _ := desiredHydratedRestoreBaselineChange(sm, true); clr || seed != "" {
			t.Fatalf("expected baseline kept while Resumed with attempts=1, got clr=%v seed=%q", clr, seed)
		}
		_ = unstructured.SetNestedField(sm.Object, int64(0), "status", "restoreAttempts")
		if clr, _, _ := desiredHydratedRestoreBaselineChange(sm, true); !clr {
			t.Fatal("expected baseline cleared once 60s reset zeroes counters")
		}
		_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, snap0, "status", "restoreTargetSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, int64(2), "status", "restoreAttempts")
		if clr, seed, att := desiredHydratedRestoreBaselineChange(sm, true); clr || seed != snap0 || att != "2" {
			t.Fatalf("expected N-1 baseline seeded %s=2, got clr=%v seed=%q att=%q", snap0, clr, seed, att)
		}
		sm.SetAnnotations(map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap0,
			workload.AnnotationHydratedRestoreAttempts: "2",
		})
		_ = unstructured.SetNestedField(sm.Object, int64(3), "status", "restoreAttempts")
		if clr, seed, _ := desiredHydratedRestoreBaselineChange(sm, true); clr || seed != "" {
			t.Fatalf("expected seeded N-1 baseline not bumped after local failure, got clr=%v seed=%q", clr, seed)
		}
		_ = unstructured.SetNestedField(sm.Object, "", "status", "restoreTargetSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, "snap-new", "status", "lastSnapshotID")
		if clr, _, _ := desiredHydratedRestoreBaselineChange(sm, true); !clr {
			t.Fatal("expected baseline cleared when lastSnapshotID changes")
		}
	})

	t.Run("controller_slot_reconstruction_and_stockout_defers_on_sync_error", func(t *testing.T) {
		defer fakeGCS.setFault(nil)
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "so-job", "namespace": "default", "uid": "sm-so"},
			"spec":     map[string]any{"workloadKind": "Job", "workloadName": "so-job", "logicalKey": "default/so-job", "fallbackPolicy": workload.FallbackFail},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt", "containerName": "trainer",
				"restoreAttempts": int64(2), "restoreInterruptions": int64(6), "postRestoreCrashCount": int64(1),
				"failureReason": workload.EventReasonRuntimeClassUnsupported, "crossCluster": true,
			},
		}}
		wl := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "Workload",
			"metadata": map[string]any{
				"name": "wl-so", "namespace": "default", "uid": "wl-so-uid",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": "so-job", "uid": "job-so", "controller": true,
				}},
			},
			"status": map[string]any{
				"conditions": []any{map[string]any{"type": "Admitted", "status": "True"}},
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm, wl)
		c := &Controller{clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard()}
		dm := desiredMigration{
			Namespace: "default", Name: "so-job", LogicalKey: "default/so-job",
			WorkloadKind: "Job", WorkloadName: "so-job", OwnerAPIVer: "batch/v1", OwnerUID: "job-so",
			CrossCluster: true,
		}
		fakeGCS.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		hasEvictedCond := func(u *unstructured.Unstructured) bool {
			conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
			for _, raw := range conds {
				if m, ok := raw.(map[string]any); ok && m["type"] == "Evicted" && m["status"] == "True" {
					return true
				}
			}
			return false
		}
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
		gotWL, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-so", metav1.GetOptions{})
		if hasEvictedCond(gotWL) {
			t.Fatal("expected voluntary cross-cluster stockout eviction deferred on WorkloadState sync failure")
		}

		// Once GCS recovers, slot is synced (not exhausted for cluster-local skew or 6 interruptions) and eviction runs.
		fakeGCS.setFault(nil)
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
		gotWL, _ = dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-so", metav1.GetOptions{})
		if !hasEvictedCond(gotWL) {
			t.Fatal("expected stockout eviction once WorkloadState sync succeeds")
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "default/so-job")
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("expected synced v2 WorkloadState, got ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 2 || slot.Interruptions != 6 || slot.PostRestoreCrashCount != 1 || slot.Exhausted {
			t.Fatalf("unexpected reconstructed slot: ok=%v slot=%+v", ok, slot)
		}

		// SecurityFingerprintMismatch and attempts=6 DO mark Exhausted=true.
		smSec := sm.DeepCopy()
		_ = unstructured.SetNestedField(smSec.Object, workload.EventReasonSecurityFingerprintMismatch, "status", "failureReason")
		_ = unstructured.SetNestedField(smSec.Object, snap1, "status", "exhaustedSnapshotID")
		if slot := reconstructWorkloadStateSlotFromStatus(smSec, snap1, "mk-bkt", "", "", now); slot == nil || !slot.Exhausted || slot.Reason != workload.EventReasonSecurityFingerprintMismatch {
			t.Fatalf("expected SecurityFingerprintMismatch slot exhausted, got %+v", slot)
		}
		smCap := sm.DeepCopy()
		_ = unstructured.SetNestedField(smCap.Object, int64(6), "status", "restoreAttempts")
		if slot := reconstructWorkloadStateSlotFromStatus(smCap, snap1, "mk-bkt", "", "", now); slot == nil || !slot.Exhausted {
			t.Fatalf("expected attempts=6 slot exhausted, got %+v", slot)
		}
	})

	t.Run("deployment_rs_error_grace_and_rollout_annotation_order", func(t *testing.T) {
		tpl1 := corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "d", workload.LabelPodTemplateHash: "h1"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}}},
		}
		tpl2 := corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "d", workload.LabelPodTemplateHash: "h2"}},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:v2"}}},
		}
		th1, _ := workload.ComputeTemplateHashV2(&tpl1)
		th2, _ := workload.ComputeTemplateHashV2(&tpl2)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: "default/dep-rs", Namespace: "default", WorkloadKind: workload.KindDeployment, WorkloadName: "dep-rs",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Suspended", UpdatedAt: now,
			Ext: &gcsstore.WorkloadStateExt{V: 2, TemplateHashV2: th1},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}

		// 30s grace starts at first replicas==1 observation even for a Deployment created 2h ago.
		clock := now
		kubeGrace := k8sfake.NewSimpleClientset()
		dynGrace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		cGrace := &Controller{clientset: kubeGrace, dynClient: dynGrace, gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return clock }, log: logr.Discard()}
		dmOld := desiredMigration{
			Namespace: "default", Name: "dep-rs", LogicalKey: "default/dep-rs",
			WorkloadKind: workload.KindDeployment, WorkloadName: "dep-rs", OwnerUID: "dep-uid-1",
			CrossCluster: true, DeploymentReplicas: ptr.To(int32(1)), PodCreatedAt: now.Add(-2 * time.Hour),
		}
		if _, err := cGrace.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynGrace, dmOld, nil, 5*time.Second); err == nil || !strings.Contains(err.Error(), "deferring") {
			t.Fatalf("expected deferral within 30s of first replicas=1 observation, got %v", err)
		}
		clock = now.Add(31 * time.Second)
		if created, err := cGrace.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynGrace, dmOld, nil, 5*time.Second); err != nil || created == nil {
			t.Fatalf("expected cold creation after 30s grace with no RS error, got err=%v", err)
		}

		// Transient rsErr fails closed when a WorkloadState snapshot exists.
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "dep-rs-h1", Namespace: "default", UID: "rs-uid-1",
				Labels:          map[string]string{workload.LabelPodTemplateHash: "h1"},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "dep-rs", UID: "dep-uid-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}},
			},
			Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1)), Template: tpl1},
		}
		rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = rsIdx.Add(rs)
		kubeErr := k8sfake.NewSimpleClientset(rs)
		failRSGet := true
		kubeErr.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failRSGet {
				return true, nil, apierrors.NewServiceUnavailable("apiserver blip")
			}
			return false, nil, nil
		})
		cErr := &Controller{
			clientset: kubeErr, dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			gcsClient: gcsCli, localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			rsLister: appslisters.NewReplicaSetLister(rsIdx),
		}
		cErr.informersSynced.Store(true)
		if _, _, _, err := cErr.buildHydratedHibernautInMemory(ctx, dmOld, false); err == nil || !strings.Contains(err.Error(), "apiserver blip") {
			t.Fatalf("expected transient rsErr to fail closed when snapshot exists, got %v", err)
		}
		// Live RS recheck rejects changed replicas=2.
		failRSGet = false
		rsScaled := rs.DeepCopy()
		rsScaled.Spec.Replicas = ptr.To(int32(2))
		_, _ = kubeErr.AppsV1().ReplicaSets("default").Update(ctx, rsScaled, metav1.UpdateOptions{})
		if h, v2, err := cErr.resolveLiveDeploymentReplicaSetTemplateHash(ctx, dmOld); err != nil || h != "" || v2 != "" {
			t.Fatalf("expected live RS with replicas=2 rejected, got h=%q v2=%q err=%v", h, v2, err)
		}

		// Rollout clears AnnotationTemplateHashV2 BEFORE advancing status.templateHash.
		smRoll := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "dep-roll", "namespace": "default", "uid": "sm-roll",
				"annotations": map[string]any{workload.AnnotationTemplateHashV2: th1},
			},
			"spec":   map[string]any{"workloadKind": "Deployment", "workloadName": "dep-roll"},
			"status": map[string]any{"phase": "Running", "templateHash": "h1"},
		}}
		dynRoll := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smRoll)
		failMeta := true
		var order []string
		dynRoll.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "" {
				order = append(order, "meta")
				if failMeta {
					return true, nil, errors.New("meta update failed")
				}
			} else {
				order = append(order, "status")
			}
			return false, nil, nil
		})
		cRoll := &Controller{clientset: k8sfake.NewSimpleClientset(), dynClient: dynRoll, nowFn: func() time.Time { return now }, log: logr.Discard()}
		if _, err := cRoll.abandonDeploymentSnapshotsOnRollout(ctx, "default", smRoll, "h1", "h2"); err == nil {
			t.Fatal("expected rollout to fail when clearing template-hash-v2 fails")
		}
		gotRoll, _ := dynRoll.Resource(hibernautGVR).Namespace("default").Get(ctx, "dep-roll", metav1.GetOptions{})
		if h, _, _ := unstructured.NestedString(gotRoll.Object, "status", "templateHash"); h != "h1" {
			t.Fatalf("expected status.templateHash unchanged at h1, got %q", h)
		}
		failMeta = false
		order = nil
		if _, err := cRoll.abandonDeploymentSnapshotsOnRollout(ctx, "default", gotRoll, "h1", "h2"); err != nil {
			t.Fatalf("rollout retry: %v", err)
		}
		if strings.Join(order, ",") != "meta,status" {
			t.Fatalf("expected meta update before status update, got %v", order)
		}

		// Reconcile stale template-hash-v2 when storedHash == incomingHash only if no live snapshot exists.
		rs2 := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: "dep-roll-h2", Namespace: "default", UID: "rs-uid-2", Labels: map[string]string{workload.LabelPodTemplateHash: "h2"}},
			Spec:       appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1)), Template: tpl2},
		}
		pod2 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "dep-roll-h2-p", Namespace: "default",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "dep-roll-h2", UID: "rs-uid-2", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}},
		}}
		smStale := smRoll.DeepCopy()
		_ = unstructured.SetNestedField(smStale.Object, "h2", "status", "templateHash")
		_ = unstructured.SetNestedField(smStale.Object, snap1, "status", "lastSnapshotID")
		dynStale := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smStale)
		cStale := &Controller{clientset: k8sfake.NewSimpleClientset(rs2), dynClient: dynStale, nowFn: func() time.Time { return now }, log: logr.Discard()}
		kept, err := cStale.reconcileStaleDeploymentTemplateHashV2(ctx, "default", smStale, pod2, "h2")
		if err != nil || kept.GetAnnotations()[workload.AnnotationTemplateHashV2] != th1 {
			t.Fatalf("expected live snapshot digest preserved, got %+v err=%v", kept.GetAnnotations(), err)
		}
		_ = unstructured.SetNestedField(smStale.Object, "", "status", "lastSnapshotID")
		_, _ = dynStale.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smStale, metav1.UpdateOptions{})
		fixed, err := cStale.reconcileStaleDeploymentTemplateHashV2(ctx, "default", smStale, pod2, "h2")
		if err != nil || fixed.GetAnnotations()[workload.AnnotationTemplateHashV2] != th2 {
			t.Fatalf("expected stale digest reconciled to %s, got %+v err=%v", th2, fixed.GetAnnotations(), err)
		}
	})
}
