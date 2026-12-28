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
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func seedCommittedSnapshotWithManifestABI(t *testing.T, client *gcsstore.Client, ns, snapID, containerName, kernel, driver, arch string, gpuCount int) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	dir, err := nsmount.ResolveArtifactPath(tmp, snapID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	m := &types.CheckpointManifest{
		Host: types.HostManifest{
			KernelVersion: kernel,
			CPUArch:       arch,
		},
		K8s: types.SourcePodManifest{
			PodName: "trainer-0",
		},
		Artifact: types.ArtifactManifest{
			ContentUID:    snapID,
			ContainerName: containerName,
		},
	}
	if driver != "" || gpuCount > 0 {
		m.CUDA.SourceDriverVersion = driver
		for i := 0; i < gpuCount; i++ {
			m.CUDA.SourceGPUs = append(m.CUDA.SourceGPUs, types.GPUManifest{
				UUID:        "GPU-TEST-0",
				ProductName: "NVIDIA L4",
			})
		}
	}
	if err := types.WriteManifest(dir, m); err != nil {
		t.Fatalf("WriteManifest(%s): %v", snapID, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), []byte("checkpoint-pages"), 0o644); err != nil {
		t.Fatal(err)
	}
	upClient := client.WithNamespace(ns)
	sess, err := upClient.StartPipelinedUpload(ctx, tmp, snapID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(%s): %v", snapID, err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish(%s): %v", snapID, err)
	}
}

func makeABISkewTestNode(name, accel, kernel, driver, arch string) *corev1.Node {
	labels := map[string]string{
		"kubernetes.io/arch": arch,
		"kubernetes.io/os":   "linux",
	}
	alloc := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("8"),
		corev1.ResourceMemory: resource.MustParse("32Gi"),
	}
	if accel != "" {
		labels["cloud.google.com/gke-accelerator"] = accel
		alloc["nvidia.com/gpu"] = resource.MustParse("1")
	}
	if driver != "" {
		labels["nvidia.com/cuda.driver-version.full"] = driver
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: labels,
		},
		Status: corev1.NodeStatus{
			NodeInfo: corev1.NodeSystemInfo{
				KernelVersion: kernel,
				Architecture:  arch,
			},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: alloc,
		},
	}
}

func makeABISkewWorkloadPod(ns, name, accel string) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/gke-accelerator": accel,
			},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	return p
}

func TestReconcileClusterWideABISkewGC(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	baseNow := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

	makeSM := func(ns, name, fbPolicy, lastSnap, prevSnap string, incompat []interface{}, failAt time.Time) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":            name,
					"namespace":       ns,
					"resourceVersion": "42",
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   name,
					"logicalKey":     ns + "/" + name,
					"fallbackPolicy": fbPolicy,
				},
				"status": map[string]interface{}{
					"phase":                   "Running (ColdRestart)",
					"containerName":           "trainer",
					"lastSnapshotID":          lastSnap,
					"snapshotBucket":          "abi-bkt",
					"previousSnapshotID":      prevSnap,
					"previousSnapshotBucket":  "abi-bkt",
					"exhaustedSnapshotID":     lastSnap,
					"coldRestartCause":        workload.ColdRestartCauseClusterWideABISkew,
					"incompatibleSnapshotIDs": incompat,
					"lastRestoreFailureTime":  failAt.UTC().Format(time.RFC3339),
					"lastTransitionTime":      failAt.UTC().Format(time.RFC3339),
					"message":                 "ColdRestart after ABI skew",
				},
			},
		}
	}

	t.Run("skips_when_age_below_15m_and_under_fallbackPolicy_Fail", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-young", time.Unix(1796002000, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		upgradedL4 := makeABISkewTestNode("l4-upgraded", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)

		// 1. Age 14m59s (< 15m) -> MUST NOT GC.
		smYoung := makeSM("ml", "abi-young", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-14*time.Minute-59*time.Second))
		dynYoung := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smYoung)
		ctrlYoung := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynYoung,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrlYoung)
		ctrlYoung.startAsyncDeleteWorkers(ctx, 1)
		ctrlYoung.reconcileClusterWideABISkewGC(ctx, smYoung, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-young",
			LogicalKey:     "ml/abi-young",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrlYoung.WaitAsyncDeletes()
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatal("expected snapshot to be preserved when cause age < 15m")
		}

		// 2. Age 20m, fallbackPolicy=Fail -> MUST NOT GC (forensics preserved).
		smFail := makeSM("ml", "abi-fail", workload.FallbackFail, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		dynFail := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smFail)
		ctrlFail := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynFail,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrlFail)
		ctrlFail.startAsyncDeleteWorkers(ctx, 1)
		ctrlFail.reconcileClusterWideABISkewGC(ctx, smFail, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-fail",
			LogicalKey:     "ml/abi-fail",
			FallbackPolicy: workload.FallbackFail,
			TemplatePod:    wPod,
		})
		ctrlFail.WaitAsyncDeletes()
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatal("expected snapshot to be preserved under fallbackPolicy=Fail")
		}
	})

	t.Run("compatible_matching_ready_node_blocks_gc", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-compat", time.Unix(1796002100, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		upgradedL4 := makeABISkewTestNode("l4-upgraded", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		compatL4 := makeABISkewTestNode("l4-old", "nvidia-l4", "6.6.72+", "550.90.07", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-compat", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4, compatL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-compat",
			LogicalKey:     "ml/abi-compat",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatal("expected compatible matching Ready L4 node to block ABI skew GC")
		}
	})

	t.Run("unrelated_pool_old_node_ignored_triggers_status_first_gc", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapN := workload.FormatShardedSnapshotID("abi-mixed-n", time.Unix(1796002200, 0))
		snapPrev := workload.FormatShardedSnapshotID("abi-mixed-p", time.Unix(1796002150, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapN, "trainer", "6.6.72+", "550.90.07", "amd64", 1)
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapPrev, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		// Matching L4 pool is upgraded; unrelated A100 pool still runs old driver 550.90.07.
		upgradedL4 := makeABISkewTestNode("l4-upgraded", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		unrelatedA100 := makeABISkewTestNode("a100-old", "nvidia-tesla-a100", "6.6.72+", "550.90.07", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-mixed", workload.FallbackColdRestart, snapN, snapPrev, []interface{}{snapN, snapPrev}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4, unrelatedA100),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-mixed",
			LogicalKey:     "ml/abi-mixed",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		gotSM, err := dynClient.Resource(hibernautGVR).Namespace("ml").Get(ctx, "abi-mixed", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if last, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); last != "" {
			t.Fatalf("expected lastSnapshotID cleared, got %q", last)
		}
		if prev, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotID"); prev != "" {
			t.Fatalf("expected previousSnapshotID cleared, got %q", prev)
		}
		if cause, _, _ := unstructured.NestedString(gotSM.Object, "status", "coldRestartCause"); cause != "" {
			t.Fatalf("expected coldRestartCause cleared, got %q", cause)
		}
		if incompat, _, _ := unstructured.NestedStringSlice(gotSM.Object, "status", "incompatibleSnapshotIDs"); len(incompat) != 0 {
			t.Fatalf("expected incompatibleSnapshotIDs cleared, got %v", incompat)
		}
		abandoned, _, _ := unstructured.NestedString(gotSM.Object, "status", "abandonedSnapshots")
		if !strings.Contains(abandoned, snapN+"@abi-bkt=") || !strings.Contains(abandoned, snapPrev+"@abi-bkt=") {
			t.Fatalf("expected abandonedSnapshots to record both deleted IDs, got %q", abandoned)
		}
		if fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapN, "trainer") {
			t.Fatalf("expected %s to be async-deleted from GCS", snapN)
		}
		if fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapPrev, "trainer") {
			t.Fatalf("expected %s to be async-deleted from GCS", snapPrev)
		}
	})

	t.Run("zero_matching_ready_nodes_scaled_to_zero_triggers_gc", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-zero", time.Unix(1796002300, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		// Pool scaled to 0 L4 nodes (only unrelated CPU node present).
		cpuNode := makeABISkewTestNode("cpu-node-1", "", "6.6.87+", "", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-zero", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(cpuNode),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-zero",
			LogicalKey:     "ml/abi-zero",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatalf("expected %s to be GC'd when pool scaled to 0 matching Ready nodes after >=15m", snapID)
		}
	})

	t.Run("update_status_conflict_skips_async_delete", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-conflict", time.Unix(1796002400, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		upgradedL4 := makeABISkewTestNode("l4-upgraded", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-conflict", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "abi-conflict", os.ErrExist)
			}
			return false, nil, nil
		})
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-conflict",
			LogicalKey:     "ml/abi-conflict",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatal("expected ZERO GCS deletions when UpdateStatus fails with 409 Conflict")
		}
	})

	t.Run("mutatePod_excludes_incompatibleSnapshotIDs_from_n_minus_1_fallback", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, _ := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapN := workload.FormatShardedSnapshotID("abi-excl-n", time.Unix(1796002500, 0))
		snapPrev := workload.FormatShardedSnapshotID("abi-excl-p", time.Unix(1796002450, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapPrev, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "abi-excl-job", "abi-excl-pod")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind":   "Job",
					"workloadName":   job.Name,
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"containerName":           "trainer",
					"lastSnapshotID":          snapN,
					"snapshotBucket":          "abi-bkt",
					"previousSnapshotID":      snapPrev,
					"previousSnapshotBucket":  "abi-bkt",
					"restoreTargetSnapshotID": snapPrev,
					"incompatibleSnapshotIDs": []interface{}{snapN, snapPrev},
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:        k8sClient,
			webhookClientset: k8sClient,
			dynClient:        dynClient,
			webhookDynClient: dynClient,
			gcsClient:        gcsCli,
			localBucket:      "abi-bkt",
			log:              logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-abi-excl",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed {
			t.Fatalf("expected allowed step-0 ColdRestart admission, got %+v", resp.Result)
		}
		if strings.Contains(string(resp.Patch), snapPrev) || strings.Contains(string(resp.Patch), snapN) {
			t.Fatalf("expected incompatible snapshots excluded from restore-from, got patch %s", string(resp.Patch))
		}
		if resp.Result != nil && resp.Result.Code == http.StatusForbidden {
			t.Fatalf("unexpected forbidden result: %+v", resp.Result)
		}
	})

	t.Run("peer_bucket_snapshot_zero_deletes_and_no_state_rewrite", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
		gcsCli, fakeSrv := newFakeControllerGCS(t, "owned-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapPeer := workload.FormatShardedSnapshotID("abi-peer", time.Unix(1796002600, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli.WithBucket("peer-bkt"), "ml", snapPeer, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		// Seed an existing WorkloadState in owned-bkt and verify ABI GC does NOT overwrite it.
		stateKey := "hibernaut/workloads/ml__abi-peer/state.json"
		fakeSrv.mu.Lock()
		if fakeSrv.buckets["owned-bkt"] == nil {
			fakeSrv.buckets["owned-bkt"] = make(map[string]fakeCtrlGCSObj)
		}
		origState := []byte(`{"lastSnapshotID":"` + snapPeer + `","snapshotBucket":"peer-bkt"}`)
		fakeSrv.buckets["owned-bkt"][stateKey] = fakeCtrlGCSObj{data: origState, generation: 1, created: baseNow}
		fakeSrv.mu.Unlock()

		upgradedL4 := makeABISkewTestNode("l4-up-peer", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-peer", workload.FallbackColdRestart, snapPeer, "", []interface{}{snapPeer}, baseNow.Add(-20*time.Minute))
		_ = unstructured.SetNestedField(sm.Object, "peer-bkt", "status", "snapshotBucket")
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "owned-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		fakeSrv.mu.RLock()
		beforeDel := fakeSrv.deleteCount
		fakeSrv.mu.RUnlock()
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-peer",
			LogicalKey:     "ml/abi-peer",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected local lastSnapshotID cleared, got %q", gotLast)
		}
		if gotCause, _, _ := unstructured.NestedString(updated.Object, "status", "coldRestartCause"); gotCause != "" {
			t.Fatalf("expected coldRestartCause cleared, got %q", gotCause)
		}
		if gotDel, _, _ := unstructured.NestedInt64(updated.Object, "status", "gcDeletedSnapshots"); gotDel != 0 {
			t.Fatalf("expected gcDeletedSnapshots=0 for peer-only snapshot, got %d", gotDel)
		}
		if !fakeSrv.hasSnapshotIndex("peer-bkt", "hibernaut", "ml", snapPeer, "trainer") {
			t.Fatalf("expected peer-bucket snapshot %s untouched (0 peer deletes)", snapPeer)
		}
		fakeSrv.mu.RLock()
		gotState := string(fakeSrv.buckets["owned-bkt"][stateKey].data)
		delCount := fakeSrv.deleteCount - beforeDel
		fakeSrv.mu.RUnlock()
		if delCount != 0 {
			t.Fatalf("expected 0 new GCS deletes for peer-only snapshot, got %d", delCount)
		}
		if gotState != string(origState) {
			t.Fatalf("expected shared WorkloadState untouched for peer-only snapshot, got %s", gotState)
		}
	})

	t.Run("cross_cluster_cr_clears_local_refs_without_gcs_delete_or_state_rewrite", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "shared-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapCC := workload.FormatShardedSnapshotID("abi-cross", time.Unix(1796002650, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapCC, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		upgradedL4 := makeABISkewTestNode("l4-up-cc", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-cross", workload.FallbackColdRestart, snapCC, "", []interface{}{snapCC}, baseNow.Add(-20*time.Minute))
		_ = unstructured.SetNestedField(sm.Object, true, "status", "crossCluster")
		_ = unstructured.SetNestedField(sm.Object, "shared-bkt", "status", "snapshotBucket")
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "shared-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		fakeSrv.mu.RLock()
		beforeDel := fakeSrv.deleteCount
		fakeSrv.mu.RUnlock()
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-cross",
			LogicalKey:     "ml/abi-cross",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected local lastSnapshotID cleared on cross-cluster CR, got %q", gotLast)
		}
		if !fakeSrv.hasSnapshotIndex("shared-bkt", "hibernaut", "ml", snapCC, "trainer") {
			t.Fatalf("expected snapshot %s retained in GCS for crossCluster CR", snapCC)
		}
		fakeSrv.mu.RLock()
		delCount := fakeSrv.deleteCount - beforeDel
		fakeSrv.mu.RUnlock()
		if delCount != 0 {
			t.Fatalf("expected 0 new GCS deletes on crossCluster CR, got %d", delCount)
		}
	})

	t.Run("computeclass_lookup_error_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-ccerr", time.Unix(1796002700, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		// Compatible node does NOT carry cloud.google.com/compute-class label, so nil ComputeClass makes matchedNodes=0.
		compatL4 := makeABISkewTestNode("l4-compat", "nvidia-l4", "6.6.72+", "550.90.07", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		wPod.Spec.NodeSelector["cloud.google.com/compute-class"] = "custom-l4-class"
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-ccerr", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		dynClient.PrependReactor("get", "computeclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver timeout")
		})
		ctrl := &Controller{
			clientset:        k8sfake.NewSimpleClientset(compatL4),
			dynClient:        dynClient,
			webhookDynClient: dynClient,
			gcsClient:        gcsCli,
			localBucket:      "abi-bkt",
			nowFn:            func() time.Time { return baseNow },
			log:              logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-ccerr",
			LogicalKey:     "ml/abi-ccerr",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID"); gotLast != snapID {
			t.Fatalf("expected fail-closed preservation on ComputeClass lookup error, got lastSnapshotID=%q", gotLast)
		}
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapID, "trainer") {
			t.Fatal("expected snapshot retained in GCS when ComputeClass lookup fails")
		}
	})

	t.Run("cpu_workload_empty_cpu_selector_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapCPU := workload.FormatShardedSnapshotID("abi-cpusel", time.Unix(1796002750, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapCPU, "trainer", "6.6.72+", "", "amd64", 0)

		cpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "cpu-node-1",
				Labels: map[string]string{"kubernetes.io/arch": "amd64", "hibernaut-enabled": "true"},
			},
			Status: corev1.NodeStatus{
				NodeInfo:   corev1.NodeSystemInfo{Architecture: "amd64", KernelVersion: "6.6.72+"},
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
		cpuPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "cpu-train", Namespace: "ml"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "python:3.12"}}},
		}
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-cpusel", workload.FallbackColdRestart, snapCPU, "", []interface{}{snapCPU}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:            k8sfake.NewSimpleClientset(cpuNode),
			dynClient:            dynClient,
			gcsClient:            gcsCli,
			localBucket:          "abi-bkt",
			cpuAgentNodeSelector: nil, // explicitly empty CPU selector -> must fail closed
			nowFn:                func() time.Time { return baseNow },
			log:                  logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-cpusel",
			LogicalKey:     "ml/abi-cpusel",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    cpuPod,
		})
		ctrl.WaitAsyncDeletes()

		if gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID"); gotLast != snapCPU {
			t.Fatalf("expected fail-closed preservation for CPU workload with empty cpuAgentNodeSelector, got %q", gotLast)
		}
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", snapCPU, "trainer") {
			t.Fatal("expected CPU snapshot retained when cpuAgentNodeSelector is empty")
		}
	})

	t.Run("unreferenced_and_foreign_ids_pruned_without_gc_or_counters", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		foreignSnap := workload.FormatShardedSnapshotID("foreign-other", time.Unix(1796002800, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", foreignSnap, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-prune", workload.FallbackColdRestart, "", "", []interface{}{foreignSnap, "bad/invalid:id"}, baseNow.Add(-20*time.Minute))
		_ = unstructured.SetNestedField(sm.Object, "Resumed cleanly", "status", "message")
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-prune",
			LogicalKey:     "ml/abi-prune",
			FallbackPolicy: workload.FallbackColdRestart,
		})
		ctrl.WaitAsyncDeletes()

		if rem, _, _ := unstructured.NestedStringSlice(updated.Object, "status", "incompatibleSnapshotIDs"); len(rem) != 0 {
			t.Fatalf("expected unreferenced/foreign IDs pruned, got %v", rem)
		}
		if cause, _, _ := unstructured.NestedString(updated.Object, "status", "coldRestartCause"); cause != "" {
			t.Fatalf("expected coldRestartCause cleared after pruning, got %q", cause)
		}
		if delCnt, _, _ := unstructured.NestedInt64(updated.Object, "status", "gcDeletedSnapshots"); delCnt != 0 {
			t.Fatalf("expected gcDeletedSnapshots=0 when only pruning unreferenced IDs, got %d", delCnt)
		}
		if aband, _, _ := unstructured.NestedString(updated.Object, "status", "abandonedSnapshots"); aband != "" {
			t.Fatalf("expected empty abandonedSnapshots when only pruning unreferenced IDs, got %q", aband)
		}
		if msg, _, _ := unstructured.NestedString(updated.Object, "status", "message"); msg != "Resumed cleanly" {
			t.Fatalf("expected message untouched when only pruning unreferenced IDs, got %q", msg)
		}
		if !fakeSrv.hasSnapshotIndex("abi-bkt", "hibernaut", "ml", foreignSnap, "trainer") {
			t.Fatalf("expected foreign unreferenced snapshot %s untouched in GCS", foreignSnap)
		}
	})

	t.Run("empty_manifest_bytes_fails_closed_not_notfound", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapEmpty := workload.FormatShardedSnapshotID("abi-empty", time.Unix(1796002850, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapEmpty, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		// Seed empty (0-byte) manifest.yaml without gcs-index.json so DownloadManifestBytes
		// returns (nil, nil) and exercises the len(raw)==0 error guard in loadManifestForABISkewGC.
		fakeSrv.mu.Lock()
		for k := range fakeSrv.buckets["abi-bkt"] {
			if strings.Contains(k, snapEmpty) && strings.HasSuffix(k, "gcs-index.json") {
				delete(fakeSrv.buckets["abi-bkt"], k)
			}
			if strings.Contains(k, snapEmpty) && strings.HasSuffix(k, "manifest.yaml") {
				v := fakeSrv.buckets["abi-bkt"][k]
				v.data = nil
				fakeSrv.buckets["abi-bkt"][k] = v
			}
		}
		fakeSrv.mu.Unlock()

		upgradedL4 := makeABISkewTestNode("l4-empty", "nvidia-l4", "6.6.87+", "570.124.06", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-empty", workload.FallbackColdRestart, snapEmpty, "", []interface{}{snapEmpty}, baseNow.Add(-20*time.Minute))
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(upgradedL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return baseNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		ctrl.startAsyncDeleteWorkers(ctx, 1)
		updated := ctrl.reconcileClusterWideABISkewGC(ctx, sm, &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-empty",
			LogicalKey:     "ml/abi-empty",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		})
		ctrl.WaitAsyncDeletes()

		if gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID"); gotLast != snapEmpty {
			t.Fatalf("expected empty manifest bytes to fail closed (preserve snapshot), got %q", gotLast)
		}
	})

	t.Run("per_cr_re_evaluation_backoff_bounds_manifest_gets", func(t *testing.T) {
		ctx := context.Background()
		gcsCli, fakeSrv := newFakeControllerGCS(t, "abi-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		snapID := workload.FormatShardedSnapshotID("abi-backoff", time.Unix(1796002900, 0))
		seedCommittedSnapshotWithManifestABI(t, gcsCli, "ml", snapID, "trainer", "6.6.72+", "550.90.07", "amd64", 1)

		var manifestGets atomic.Int32
		fakeSrv.setFault(func(r *http.Request, _ string, objName string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(objName, "manifest.yaml") {
				manifestGets.Add(1)
			}
			return 0
		})

		// Compatible node prevents deletion, exercising repeated reconcile ticks.
		compatL4 := makeABISkewTestNode("l4-compat-bo", "nvidia-l4", "6.6.72+", "550.90.07", "amd64")
		wPod := makeABISkewWorkloadPod("ml", "train-pod", "nvidia-l4")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := makeSM("ml", "abi-backoff", workload.FallbackColdRestart, snapID, "", []interface{}{snapID}, baseNow.Add(-20*time.Minute))
		sm.SetResourceVersion("rv-1")
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		curNow := baseNow
		ctrl := &Controller{
			clientset:   k8sfake.NewSimpleClientset(compatL4),
			dynClient:   dynClient,
			gcsClient:   gcsCli,
			localBucket: "abi-bkt",
			nowFn:       func() time.Time { return curNow },
			log:         logr.Discard(),
		}
		wireSyncedTestInformersForExplicitDelete(t, ctrl)
		dm := &desiredMigration{
			Namespace:      "ml",
			Name:           "abi-backoff",
			LogicalKey:     "ml/abi-backoff",
			FallbackPolicy: workload.FallbackColdRestart,
			TemplatePod:    wPod,
		}
		// 1st evaluation performs manifest GET.
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, dm)
		firstGets := manifestGets.Load()
		if firstGets == 0 {
			t.Fatal("expected initial ABI GC evaluation to fetch manifest")
		}
		// 2nd evaluation 30s later with same RV MUST be suppressed by 5m backoff.
		curNow = baseNow.Add(30 * time.Second)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, dm)
		if got := manifestGets.Load(); got != firstGets {
			t.Fatalf("expected 0 new manifest GETs during 5m backoff, had %d -> %d", firstGets, got)
		}
		// 3rd evaluation after 5m1s re-evaluates.
		curNow = baseNow.Add(5*time.Minute + time.Second)
		ctrl.reconcileClusterWideABISkewGC(ctx, sm, dm)
		if got := manifestGets.Load(); got <= firstGets {
			t.Fatalf("expected manifest GET after 5m backoff expired, stayed at %d", got)
		}
	})
}
