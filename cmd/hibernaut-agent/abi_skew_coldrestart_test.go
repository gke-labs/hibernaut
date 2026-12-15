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
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestResolvePendingRestoreInfo_ExcludesIncompatibleSnapshotIDs(t *testing.T) {
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "abi-pend-pod",
			Namespace: "ml",
			UID:       "uid-abi-pend-pod",
			Labels: map[string]string{
				labelEnabled: "true",
				"job-name":   "abi-pend-job",
			},
			Annotations: map[string]string{
				annRestoreFrom: pendingRestorePrefix + "snap-inprog",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "abi-pend-job",
				UID:                "uid-job-abi-pend",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok {
		t.Fatal("failed to resolve migration target")
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "abi-pend-job"},
			"status": map[string]interface{}{
				"phase":                   "Migrating",
				"lastSnapshotID":          "snap-n",
				"snapshotBucket":          "bkt-1",
				"previousSnapshotID":      "snap-prev",
				"previousSnapshotBucket":  "bkt-1",
				"restoreTargetSnapshotID": "snap-prev",
				"coldRestartCause":        workload.ColdRestartCauseClusterWideABISkew,
				"incompatibleSnapshotIDs": []interface{}{"snap-n", "snap-prev"},
			},
		},
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
		sm,
	)
	agent := &HibernautAgent{
		cfg:         &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:    "node-1",
		localBucket: "bkt-1",
		dynClient:   dyn,
		log:         logr.Discard(),
	}

	resolvedID, _, _, _, ready, shouldCold := agent.resolvePendingRestoreInfo(ctx, pod, pendingRestorePrefix+"snap-inprog")
	if !ready || !shouldCold || resolvedID != "" {
		t.Fatalf("expected cold fallback when both lastSnapshotID and restoreTargetSnapshotID are in incompatibleSnapshotIDs, got resolvedID=%q ready=%v shouldCold=%v", resolvedID, ready, shouldCold)
	}

	// When lastSnapshotID is incompatible and restoreTargetSnapshotID is empty, prefer compatible previousSnapshotID.
	_ = unstructured.SetNestedField(sm.Object, "", "status", "restoreTargetSnapshotID")
	_ = unstructured.SetNestedField(sm.Object, "prev-bkt", "status", "previousSnapshotBucket")
	_ = unstructured.SetNestedStringSlice(sm.Object, []string{"snap-n"}, "status", "incompatibleSnapshotIDs")
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GCS_ALLOWED_BUCKETS", "bkt-1,prev-bkt")
	resolvedID2, resolvedBkt2, _, _, ready2, shouldCold2 := agent.resolvePendingRestoreInfo(ctx, pod, pendingRestorePrefix+"snap-inprog")
	if !ready2 || shouldCold2 || resolvedID2 != "snap-prev" || resolvedBkt2 != "prev-bkt" {
		t.Fatalf("expected fallback to compatible previousSnapshotID=snap-prev in prev-bkt, got id=%q bkt=%q ready=%v cold=%v", resolvedID2, resolvedBkt2, ready2, shouldCold2)
	}
}
