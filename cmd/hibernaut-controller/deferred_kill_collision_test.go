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
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestIsDeferredKillCollisionExempt_Matrix(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)
	existing := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-pod-0",
			Namespace: "ml",
			UID:       "uid-src-0",
		},
	}
	makeSM := func(status map[string]interface{}, deleting bool) *unstructured.Unstructured {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "pod-custom-key", "namespace": "ml"},
				"status":     status,
			},
		}
		if deleting {
			ts := metav1.NewTime(now)
			sm.SetDeletionTimestamp(&ts)
		}
		return sm
	}

	cases := []struct {
		name string
		pod  *corev1.Pod
		sm   *unstructured.Unstructured
		want bool
	}{
		{
			name: "nil_sm",
			pod:  existing,
			sm:   nil,
			want: false,
		},
		{
			name: "deleting_sm",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-src-0",
				"captureDeadline": now.Add(30 * time.Second).Format(time.RFC3339),
			}, true),
			want: false,
		},
		{
			name: "mismatched_activePodUID",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-other",
				"captureDeadline": now.Add(30 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "empty_activePodUID",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "",
				"captureDeadline": now.Add(30 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "snapshotting_within_captureDeadline",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-src-0",
				"captureDeadline": now.Add(60 * time.Second).Format(time.RFC3339),
			}, false),
			want: true,
		},
		{
			name: "snapshotting_at_exact_captureDeadline_plus_30s",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-src-0",
				"captureDeadline": now.Add(-30 * time.Second).Format(time.RFC3339),
			}, false),
			want: true,
		},
		{
			name: "snapshotting_past_captureDeadline_plus_30s",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-src-0",
				"captureDeadline": now.Add(-31 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "snapshotting_missing_captureDeadline",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":        "Snapshotting",
				"activePodUID": "uid-src-0",
			}, false),
			want: false,
		},
		{
			name: "snapshotting_unparseable_captureDeadline",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":           "Snapshotting",
				"activePodUID":    "uid-src-0",
				"captureDeadline": "not-a-timestamp",
			}, false),
			want: false,
		},
		{
			name: "migrating_within_60s",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastTransitionTime":    now.Add(-10 * time.Second).Format(time.RFC3339),
				"lastSnapshotCreatedAt": now.Add(-10 * time.Second).Format(time.RFC3339),
			}, false),
			want: true,
		},
		{
			name: "migrating_at_exact_60s",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastTransitionTime":    now.Add(-60 * time.Second).Format(time.RFC3339),
				"lastSnapshotCreatedAt": now.Add(-60 * time.Second).Format(time.RFC3339),
			}, false),
			want: true,
		},
		{
			name: "migrating_past_60s",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastTransitionTime":    now.Add(-61 * time.Second).Format(time.RFC3339),
				"lastSnapshotCreatedAt": now.Add(-61 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "migrating_rollback_stale_lastSnapshotCreatedAt_not_rearmed",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastTransitionTime":    now.Add(-5 * time.Second).Format(time.RFC3339),
				"lastSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "migrating_missing_lastSnapshotCreatedAt",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":              "Migrating",
				"activePodUID":       "uid-src-0",
				"lastTransitionTime": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "migrating_missing_lastTransitionTime",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastSnapshotCreatedAt": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "migrating_unparseable_lastTransitionTime",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":                 "Migrating",
				"activePodUID":          "uid-src-0",
				"lastTransitionTime":    "bad-ts",
				"lastSnapshotCreatedAt": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "suspended_explicitly_excluded",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":              "Suspended",
				"activePodUID":       "uid-src-0",
				"lastTransitionTime": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "migrating_coldrestart_explicitly_excluded",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":              "Migrating (ColdRestart)",
				"activePodUID":       "uid-src-0",
				"lastTransitionTime": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
		{
			name: "running_excluded",
			pod:  existing,
			sm: makeSM(map[string]interface{}{
				"phase":              "Running",
				"activePodUID":       "uid-src-0",
				"lastTransitionTime": now.Add(-5 * time.Second).Format(time.RFC3339),
			}, false),
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDeferredKillCollisionExempt(tc.pod, tc.sm, now); got != tc.want {
				t.Fatalf("isDeferredKillCollisionExempt = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMutatePod_DeferredKillCollisionExemptionEndToEnd(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	curNow := time.Date(2026, 12, 11, 14, 30, 0, 0, time.UTC)

	gcsCli, _ := newFakeControllerGCS(t, "defkill-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	snapID := workload.FormatShardedSnapshotID("defkill-snap", time.Unix(1796003000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "ml", snapID, "trainer")

	makeCustomPod := func(name string, uid types.UID, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ml",
				UID:       uid,
				Labels: map[string]string{
					labelEnabled: "true",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "custom-ctrl-job",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
	}

	srcPod := makeCustomPod("custom-pod-0", "uid-src-0", corev1.PodRunning)
	target, ok := workload.ResolvePodTarget(srcPod)
	if !ok {
		t.Fatal("expected bare pod with workload-key to resolve target")
	}
	srcPod.Labels[workload.LabelMigration] = target.HibernautName
	srcPod.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName
	replPod := makeCustomPod("custom-pod-1", "uid-repl-1", corev1.PodPending)
	rawRepl, _ := json.Marshal(replPod)

	runCase := func(t *testing.T, status map[string]interface{}) *admissionv1.AdmissionResponse {
		t.Helper()
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:  podMigrationIndexFunc,
		})
		_ = podIdx.Add(srcPod.DeepCopy())
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        srcPod.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
				},
				"status": status,
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		ctrl := &Controller{
			clientset:                k8sClient,
			webhookClientset:         k8sClient,
			dynClient:                dynClient,
			webhookDynClient:         dynClient,
			gcsClient:                gcsCli,
			localBucket:              "defkill-bkt",
			standbyPodIndexer:        podIdx,
			standbyPodInformerSynced: func() bool { return true },
			nowFn:                    func() time.Time { return curNow },
			log:                      logr.Discard(),
		}
		return ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-defkill",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawRepl},
		})
	}

	// 1. Snapshotting within captureDeadline + 30s -> newcomer admitted in pending-restore (NOT bypassed).
	respSnap := runCase(t, map[string]interface{}{
		"phase":                    "Snapshotting",
		"activePod":                srcPod.Name,
		"activePodUID":             string(srcPod.UID),
		"inProgressSnapshotID":     snapID,
		"inProgressSnapshotBucket": "defkill-bkt",
		"captureDeadline":          curNow.Add(90 * time.Second).Format(time.RFC3339),
		"containerName":            "trainer",
	})
	if !respSnap.Allowed || strings.Contains(string(respSnap.Patch), workload.AnnotationBypassed) || !strings.Contains(string(respSnap.Patch), pendingRestorePrefix+snapID) {
		t.Fatalf("expected Snapshotting deferred-kill newcomer to be admitted in pending-restore, got allowed=%v patch=%s", respSnap.Allowed, string(respSnap.Patch))
	}

	// 2. Migrating within 60s deferred-kill window -> newcomer admitted restoring committed snapID (NOT bypassed).
	respMig := runCase(t, map[string]interface{}{
		"phase":                 "Migrating",
		"activePod":             srcPod.Name,
		"activePodUID":          string(srcPod.UID),
		"lastSnapshotID":        snapID,
		"snapshotBucket":        "defkill-bkt",
		"lastTransitionTime":    curNow.Add(-15 * time.Second).Format(time.RFC3339),
		"lastSnapshotCreatedAt": curNow.Add(-15 * time.Second).Format(time.RFC3339),
		"containerName":         "trainer",
	})
	if !respMig.Allowed || strings.Contains(string(respMig.Patch), workload.AnnotationBypassed) || !strings.Contains(string(respMig.Patch), snapID) {
		t.Fatalf("expected Migrating deferred-kill newcomer to be admitted restoring %s, got allowed=%v patch=%s", snapID, respMig.Allowed, string(respMig.Patch))
	}

	// 2b. Rollback Migrating (fresh lastTransitionTime but stale lastSnapshotCreatedAt) -> NOT re-armed, bypassed as collision.
	respMigRollback := runCase(t, map[string]interface{}{
		"phase":                 "Migrating",
		"activePod":             srcPod.Name,
		"activePodUID":          string(srcPod.UID),
		"lastSnapshotID":        snapID,
		"snapshotBucket":        "defkill-bkt",
		"lastTransitionTime":    curNow.Add(-5 * time.Second).Format(time.RFC3339),
		"lastSnapshotCreatedAt": curNow.Add(-10 * time.Minute).Format(time.RFC3339),
		"containerName":         "trainer",
	})
	if !respMigRollback.Allowed || !strings.Contains(string(respMigRollback.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected rollback Migrating with stale lastSnapshotCreatedAt to bypass as collision, got allowed=%v patch=%s", respMigRollback.Allowed, string(respMigRollback.Patch))
	}

	// 3. Migrating past 60s window -> bypassed as WorkloadKeyCollision.
	respMigLate := runCase(t, map[string]interface{}{
		"phase":                 "Migrating",
		"activePod":             srcPod.Name,
		"activePodUID":          string(srcPod.UID),
		"lastSnapshotID":        snapID,
		"snapshotBucket":        "defkill-bkt",
		"lastTransitionTime":    curNow.Add(-65 * time.Second).Format(time.RFC3339),
		"lastSnapshotCreatedAt": curNow.Add(-65 * time.Second).Format(time.RFC3339),
		"containerName":         "trainer",
	})
	if !respMigLate.Allowed || !strings.Contains(string(respMigLate.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected Migrating past 60s to bypass as collision, got allowed=%v patch=%s", respMigLate.Allowed, string(respMigLate.Patch))
	}

	// 4. Running (genuine duplicate) -> bypassed as WorkloadKeyCollision.
	respRun := runCase(t, map[string]interface{}{
		"phase":              "Running",
		"activePod":          srcPod.Name,
		"activePodUID":       string(srcPod.UID),
		"lastTransitionTime": curNow.Add(-5 * time.Second).Format(time.RFC3339),
	})
	if !respRun.Allowed || !strings.Contains(string(respRun.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected Running duplicate to bypass as collision, got allowed=%v patch=%s", respRun.Allowed, string(respRun.Patch))
	}

	// 5. Suspended -> explicitly excluded, bypassed as WorkloadKeyCollision.
	respSusp := runCase(t, map[string]interface{}{
		"phase":              "Suspended",
		"activePod":          srcPod.Name,
		"activePodUID":       string(srcPod.UID),
		"lastTransitionTime": curNow.Add(-5 * time.Second).Format(time.RFC3339),
	})
	if !respSusp.Allowed || !strings.Contains(string(respSusp.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected Suspended to bypass as collision, got allowed=%v patch=%s", respSusp.Allowed, string(respSusp.Patch))
	}

	// 6. Migrating (ColdRestart) -> explicitly excluded, bypassed as WorkloadKeyCollision.
	respCold := runCase(t, map[string]interface{}{
		"phase":              "Migrating (ColdRestart)",
		"activePod":          srcPod.Name,
		"activePodUID":       string(srcPod.UID),
		"lastTransitionTime": curNow.Add(-5 * time.Second).Format(time.RFC3339),
	})
	if !respCold.Allowed || !strings.Contains(string(respCold.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected Migrating (ColdRestart) to bypass as collision, got allowed=%v patch=%s", respCold.Allowed, string(respCold.Patch))
	}
}
