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
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newSignedRetryCarryGCS(t *testing.T, snaps ...string) (*gcsstore.Client, *fakeCtrlGCSServer) {
	t.Helper()
	cli, srv := newFakeControllerGCS(t, "mk-bkt", "hibernaut")
	cli.NamespaceIsolation = true
	cli.RetryMaxAttempts = 1
	cli.SetManifestHMACKey([]byte("controller-rc-hmac-0123456789012"), true)
	for _, s := range snaps {
		seedCommittedSnapshotInFakeGCS(t, cli, "default", s, "trainer")
	}
	return cli, srv
}

func makeRetryCarryKueueJob(name string, uid types.UID, suspended bool) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: uid,
			Labels: map[string]string{labelEnabled: "true", workload.LabelKueueQueueName: "q1"},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(suspended),
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers: []corev1.Container{{
					Name: "trainer", Image: "img:v1",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			}},
		},
	}
}

func makeRetryCarryAdmissionJobPod(t *testing.T, name string) (*batchv1.Job, []byte) {
	t.Helper()
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name + "-0", Namespace: "default",
			Labels: map[string]string{labelEnabled: "true", "job-name": name},
			Annotations: map[string]string{
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
				workload.AnnotationCrossCluster:   "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: name, UID: job.UID,
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name: "trainer", Image: "img:v1", Command: []string{"python", "train.py"},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	return job, raw
}

func TestFallbackBaselineRefetchDriftAndPartialShortcut(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 17, 0, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("fb-0", time.Unix(1797010100, 0))
	snapN := workload.FormatShardedSnapshotID("fb-0", time.Unix(1797010200, 0))
	snapQ := workload.FormatShardedSnapshotID("fb-0", time.Unix(1797010300, 0))
	gcsCli, _ := newSignedRetryCarryGCS(t, snapP, snapN)

	makeFallbackSM := func(name string, anns map[string]string) *unstructured.Unstructured {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name, "fallbackPolicy": workload.FallbackFail},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
				"restoreTargetSnapshotID": snapP, "containerName": "trainer",
				"restoreAttempts": int64(2),
			},
		}}
		if anns != nil {
			sm.SetAnnotations(anns)
		}
		return sm
	}
	admitWithCrossCluster := func(name string, dyn *dynamicfake.FakeDynamicClient, crossCluster bool) *admissionv1.AdmissionResponse {
		job, raw := makeRetryCarryAdmissionJobPod(t, name)
		if !crossCluster {
			var pod corev1.Pod
			if err := json.Unmarshal(raw, &pod); err != nil {
				t.Fatal(err)
			}
			delete(pod.Annotations, workload.AnnotationCrossCluster)
			var err error
			raw, err = json.Marshal(&pod)
			if err != nil {
				t.Fatal(err)
			}
		}
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: gcsCli,
			localBucket: "mk-bkt", initImage: "example.invalid/hibernaut:test",
			nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		return c.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default", Operation: admissionv1.Create,
			Object: runtime.RawExtension{Raw: raw},
		})
	}
	admit := func(name string, dyn *dynamicfake.FakeDynamicClient) *admissionv1.AdmissionResponse {
		return admitWithCrossCluster(name, dyn, true)
	}

	driftModes := []string{
		"failed_with_seeded_baseline",
		"exhausted_prev",
		"incompatible_prev",
		"prev_bucket_drift",
		"in_progress_drift",
		"active_restore_started_drift",
		"attempts_accrued_before_put",
		"partial_baseline_on_refetch",
		"empty_orig_uid_to_nonempty",
		"drifted_update_response",
		"update_response_missing_attempts",
		"update_response_wrong_attempts",
		"update_response_wrong_snapshot",
	}
	for _, mode := range driftModes {
		t.Run(mode, func(t *testing.T) {
			name := "fb-" + strings.ReplaceAll(mode, "_", "-")
			sm := makeFallbackSM(name, nil)
			if mode == "empty_orig_uid_to_nonempty" {
				sm.SetUID("")
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var metaUpdates atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "" {
					return false, nil, nil
				}
				metaUpdates.Add(1)
				switch mode {
				case "drifted_update_response":
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
					_ = unstructured.SetNestedField(cp.Object, "Failed", "status", "phase")
					return true, cp, nil
				case "update_response_missing_attempts":
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
					cp.SetAnnotations(map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP})
					_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, cp, nil
				case "update_response_wrong_attempts":
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
					cp.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapP,
						workload.AnnotationHydratedRestoreAttempts: "1",
					})
					_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, cp, nil
				case "update_response_wrong_snapshot":
					cp := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
					cp.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapN,
						workload.AnnotationHydratedRestoreAttempts: "2",
					})
					_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, cp, nil
				}
				obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
				cp := obj.(*unstructured.Unstructured).DeepCopy()
				switch mode {
				case "failed_with_seeded_baseline":
					cp.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapP,
						workload.AnnotationHydratedRestoreAttempts: "2",
					})
					_ = unstructured.SetNestedField(cp.Object, "Failed", "status", "phase")
					_ = unstructured.SetNestedField(cp.Object, "", "status", "restoreTargetSnapshotID")
					_ = unstructured.SetNestedField(cp.Object, "", "status", "previousSnapshotID")
				case "exhausted_prev":
					_ = unstructured.SetNestedField(cp.Object, snapP, "status", "exhaustedSnapshotID")
				case "incompatible_prev":
					_ = unstructured.SetNestedField(cp.Object, []any{snapP}, "status", "incompatibleSnapshotIDs")
				case "prev_bucket_drift":
					_ = unstructured.SetNestedField(cp.Object, "other-bkt", "status", "previousSnapshotBucket")
				case "in_progress_drift":
					_ = unstructured.SetNestedField(cp.Object, snapQ, "status", "inProgressSnapshotID")
				case "active_restore_started_drift":
					_ = unstructured.SetNestedField(cp.Object, now.Format(time.RFC3339), "status", "activeRestoreStartedAt")
				case "attempts_accrued_before_put":
					_ = unstructured.SetNestedField(cp.Object, int64(3), "status", "restoreAttempts")
				case "partial_baseline_on_refetch":
					cp.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapP,
						workload.AnnotationHydratedRestoreAttempts: "",
					})
				case "empty_orig_uid_to_nonempty":
					cp.SetUID("sm-new")
				}
				_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
			})
			resp := admit(name, dyn)
			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("expected HTTP 500, got allowed=%v result=%+v", resp.Allowed, resp.Result)
			}
			if metaUpdates.Load() != 1 {
				t.Fatalf("expected no second metadata PUT after drift, got %d", metaUpdates.Load())
			}
		})
	}

	t.Run("initial_shortcut_rejects_partial_or_invalid_and_accepts_zero", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			phase        string
			crossCluster bool
			anns         map[string]string
			want         bool
		}{
			{"empty_attempts", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP, workload.AnnotationHydratedRestoreAttempts: ""}, false},
			{"missing_attempts", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP}, false},
			{"negative_attempts", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP, workload.AnnotationHydratedRestoreAttempts: "-1"}, false},
			{"non_numeric_attempts", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP, workload.AnnotationHydratedRestoreAttempts: "abc"}, false},
			{"stale_above_attempts", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP, workload.AnnotationHydratedRestoreAttempts: "5"}, false},
			{"valid_zero", "Migrating", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP, workload.AnnotationHydratedRestoreAttempts: "0"}, true},
			{"missing_pair_seeds", "Migrating", true, nil, true},
			{"other_partial_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN}, false},
			{"other_empty_attempts_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: ""}, false},
			{"other_negative_attempts_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: "-1"}, false},
			{"other_non_numeric_attempts_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: "abc"}, false},
			{"orphan_attempts_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreAttempts: "2"}, false},
			{"absent_pair_suspended", "Suspended", true, nil, true},
			{"valid_leftover_other_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: "1"}, true},
			{"valid_leftover_other_zero_suspended", "Suspended", true, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: "0"}, true},
			{"valid_leftover_other_single_cluster", "Migrating", false, map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapN, workload.AnnotationHydratedRestoreAttempts: "3"}, true},
		} {
			name := "fb-init-" + strings.ReplaceAll(tc.name, "_", "-")
			sm := makeFallbackSM(name, tc.anns)
			_ = unstructured.SetNestedField(sm.Object, tc.phase, "status", "phase")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			resp := admitWithCrossCluster(name, dyn, tc.crossCluster)
			if tc.want {
				if !resp.Allowed {
					t.Fatalf("%s: expected allowed, got result=%+v", tc.name, resp.Result)
				}
				if tc.name == "missing_pair_seeds" {
					live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
					if live.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
						t.Fatalf("expected missing baseline seeded to 2, got %v", live.GetAnnotations())
					}
				}
			} else if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("%s: expected HTTP 500, got allowed=%v result=%+v", tc.name, resp.Allowed, resp.Result)
			}
		}

		// Partial pair is also marked for clearing so reconciliation can self-heal.
		partial := makeFallbackSM("fb-partial", map[string]string{workload.AnnotationHydratedRestoreSnapshot: snapP})
		if clr, seed, _ := desiredHydratedRestoreBaselineChange(partial, true); !clr || seed != "" {
			t.Fatalf("expected partial baseline marked clear, got clear=%v seed=%q", clr, seed)
		}
	})

	t.Run("attempt_zero_in_progress_captured_and_allowed", func(t *testing.T) {
		const name = "fb-inprog-ok"
		sm := makeFallbackSM(name, nil)
		_ = unstructured.SetNestedField(sm.Object, snapQ, "status", "inProgressSnapshotID")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		resp := admit(name, dyn)
		if !resp.Allowed {
			t.Fatalf("expected unchanged inProgressSnapshotID allowed in Migrating, got result=%+v", resp.Result)
		}
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if live.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapP ||
			live.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected baseline seeded, got %v", live.GetAnnotations())
		}
	})
}

func TestPhaseOnlyPreTransitionCarry(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 24, 17, 10, 0, 0, time.UTC)
	snap1 := workload.FormatShardedSnapshotID("pt-0", time.Unix(1797011100, 0))

	seedB := func(t *testing.T, cli *gcsstore.Client, key, name string, updatedAt time.Time) {
		t.Helper()
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			HibernautUID: "B", OwnerUID: "owner-B", ContainerName: "trainer",
			LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: updatedAt,
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	assertBIntact := func(t *testing.T, cli *gcsstore.Client, key string) {
		t.Helper()
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws == nil || ws.Ext == nil || ws.HibernautUID != "B" || ws.Phase != "Resumed" || len(ws.Ext.Slots) != 0 {
			t.Fatalf("expected B/Resumed/empty slots, got ws=%+v err=%v", ws, err)
		}
	}
	makeSM := func(name, phase string, ltt time.Time, kueueEvicted bool) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
				"finalizers":  []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "uid-" + name, "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name},
			"status": map[string]any{
				"phase": phase, "lastSnapshotID": snap1, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "kueueEvicted": kueueEvicted,
				"restoreAttempts": int64(0), "restoreInterruptions": int64(1),
				"lastTransitionTime": ltt.UTC().Format(time.RFC3339),
			},
		}}
	}
	makeEvictedWL := func(name string) *unstructured.Unstructured {
		wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
		_ = unstructured.SetNestedSlice(wl.Object, []any{
			map[string]any{"type": "Evicted", "status": "True", "reason": "Preempted"},
		}, "status", "conditions")
		return wl
	}

	t.Run("suspension_503_then_retry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-retry", "default/pt-retry"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		sm := makeSM(name, "Migrating", now.Add(-50*time.Second), false)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedWL(name))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)
		if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
			t.Fatal("expected retry queued after 503")
		}
		if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); hasSupp || !hasPre || !pre.ts.Equal(now.Add(-50*time.Second)) {
			t.Fatalf("expected unconfirmed carry only after 503, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
		}
		srv.setFault(nil)
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		c.reconcileWorkloads(ctx)
		assertBIntact(t, cli, key)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("resumed_past_45s_to_suspended", func(t *testing.T) {
		now := baseNow
		cli, _ := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-resumed", "default/pt-resumed"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), false)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedWL(name))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected Suspended, got %q", ph)
		}
		assertBIntact(t, cli, key)
	})

	t.Run("suspension_503_then_gc_preserve", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-gc", "default/pt-gc"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		kube := k8sfake.NewSimpleClientset(job)
		sm := makeSM(name, "Migrating", now.Add(-50*time.Second), false)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedWL(name))
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)

		// Delete parent Job and mark CR deleting before the 5s retry becomes due.
		srv.setFault(nil)
		now = now.Add(time.Second)
		if err := kube.BatchV1().Jobs("default").Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		live, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		dt := metav1.NewTime(now)
		live.SetDeletionTimestamp(&dt)
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Update(ctx, live, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.reconcileWorkloads(ctx)
		assertBIntact(t, cli, key)
		if pending, _ := c.workloadStateSyncRetryState(key, now); pending {
			t.Fatal("expected GC preserve sync to clear retry after confirmed suppression")
		}
	})

	t.Run("two_phase_only_bumps_preserve_earliest", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-two", "default/pt-two"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		kube := k8sfake.NewSimpleClientset(job)
		sm := makeSM(name, "Migrating", now.Add(-50*time.Second), false)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedWL(name))
		c := &Controller{
			clientset: kube, dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		// Bump 1: Migrating (T-50s) -> Suspended (T), sync fails 503.
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)

		// Bump 2: Kueue re-admits at T+2s (while retry is still in backoff, no sync):
		// Suspended (T) -> Migrating (T+2s). Earliest T-50s must be preserved.
		now = now.Add(2 * time.Second)
		job.Spec.Suspend = ptr.To(false)
		if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		admittedWL := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
		if _, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").UpdateStatus(ctx, admittedWL, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.reconcileWorkloads(ctx)
		live2, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if ph, _, _ := unstructured.NestedString(live2.Object, "status", "phase"); ph != "Migrating" {
			t.Fatalf("expected phase Migrating after bump 2, got %q", ph)
		}
		if ltt, _, _ := unstructured.NestedString(live2.Object, "status", "lastTransitionTime"); ltt != baseNow.Add(2*time.Second).UTC().Format(time.RFC3339) {
			t.Fatalf("expected lastTransitionTime %s after bump 2, got %q", baseNow.Add(2*time.Second).UTC().Format(time.RFC3339), ltt)
		}
		if _, _, pre, hasPre := c.snapshotSuppressionEntries(key); !hasPre || !pre.ts.Equal(baseNow.Add(-50*time.Second)) {
			t.Fatalf("expected earliest timestamp %s preserved across re-admission, got hasPre=%v pre=%+v", baseNow.Add(-50*time.Second), hasPre, pre)
		}

		// Bump 3: Kueue suspends again at T+4s with storage healthy; immediate sync
		// must still use T-50s (not T+2s) and keep B intact.
		srv.setFault(nil)
		now = baseNow.Add(4 * time.Second)
		job.Spec.Suspend = ptr.To(true)
		if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").UpdateStatus(ctx, makeEvictedWL(name), metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.reconcileWorkloads(ctx)
		live3, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if ph, _, _ := unstructured.NestedString(live3.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected phase Suspended after bump 3, got %q", ph)
		}
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry after bump 3, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
		if retryPending, _ := c.workloadStateSyncRetryState(key, now); retryPending {
			t.Fatal("expected retry cleared after bump 3")
		}
		assertBIntact(t, cli, key)
	})

	t.Run("settled_suspension_first_bump_carry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-settled", "default/pt-settled"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, true)
		sm := makeSM(name, "Migrating", now.Add(-50*time.Second), true)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, makeEvictedWL(name))
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected settled Suspended phase, got %q", ph)
		}
		if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); hasSupp || !hasPre || !pre.ts.Equal(baseNow.Add(-50*time.Second)) {
			t.Fatalf("expected first-bump carry at T-50s, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
		}
		srv.setFault(nil)
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		c.reconcileWorkloads(ctx)
		assertBIntact(t, cli, key)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("readmission_first_bump_carry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-readmit", "default/pt-readmit"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		sm := makeSM(name, "Suspended", now.Add(-50*time.Second), true)
		admittedWL := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, admittedWL)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Migrating" {
			t.Fatalf("expected re-admitted Migrating phase, got %q", ph)
		}
		if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); hasSupp || !hasPre || !pre.ts.Equal(baseNow.Add(-50*time.Second)) {
			t.Fatalf("expected first-bump carry at T-50s, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
		}
		srv.setFault(nil)
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		c.reconcileWorkloads(ctx)
		assertBIntact(t, cli, key)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("stockout_suspension_first_bump_carry", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snap1)
		const name, key = "pt-so-susp", "default/pt-so-susp"
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		// Start in Resumed >= 45s so pre-eviction sync suppresses without
		// recording suppressedStateSlot; post-eviction 503 then proves the
		// stockout suspension bump itself carries T-50s.
		sm := makeSM(name, "Resumed", now.Add(-50*time.Second), false)
		wl := makeAdmittedKueueWorkload("wl-"+name, "batch/v1", workload.KindJob, name, "uid-"+name, "")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
		var suspended atomic.Bool
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				suspended.Store(true)
			}
			return false, nil, nil
		})
		srv.setFault(func(r *http.Request, _, obj string) int {
			if suspended.Load() && r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: name, LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: name, OwnerAPIVer: "batch/v1", OwnerUID: "uid-" + name,
			CrossCluster: true,
		}
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph != "Suspended" {
			t.Fatalf("expected Suspended after stockout eviction, got %q", ph)
		}
		if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); hasSupp || !hasPre || !pre.ts.Equal(baseNow.Add(-50*time.Second)) {
			t.Fatalf("expected first-bump carry at T-50s without prior suppression, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
		}
		if pending, _ := c.workloadStateSyncRetryState(key, now); !pending {
			t.Fatal("expected retry marked after post-eviction 503")
		}
		srv.setFault(nil)
		now = now.Add(workloadStateSyncRetryDelay + time.Second)
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, live, key, workloadStateSyncOptions{}); err != nil {
			t.Fatalf("retry sync: %v", err)
		}
		assertBIntact(t, cli, key)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || hasPre {
			t.Fatalf("expected confirmed suppression and cleared carry, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("stockout_unsuspend_records_carry_and_lifecycle", func(t *testing.T) {
		now := baseNow
		const name, key = "pt-so", "default/pt-so"
		sm := makeSM(name, "Suspended", now.Add(-50*time.Second), true)
		_ = unstructured.SetNestedField(sm.Object, false, "status", "crossCluster")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		dm := desiredMigration{
			Namespace: "default", Name: name, LogicalKey: key,
			WorkloadKind: workload.KindJob, WorkloadName: name, OwnerAPIVer: "batch/v1", OwnerUID: "uid-" + name,
		}
		// No matching Kueue Workload triggers the Suspended -> Migrating bump without sync.
		c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
		if _, _, pre, hasPre := c.snapshotSuppressionEntries(key); !hasPre || !pre.ts.Equal(now.Add(-50*time.Second)) {
			t.Fatalf("expected stockout unsuspend to record carry, got hasPre=%v pre=%+v", hasPre, pre)
		}

		// Pruning keeps matching-UID live CR and drops UID-mismatched carry.
		c.pruneHydrationBackoff(map[string]bool{})
		if _, _, _, hasPre := c.snapshotSuppressionEntries(key); !hasPre {
			t.Fatal("expected pruneHydrationBackoff to retain carry for matching-UID live CR")
		}
		c.recordPendingPreTransition(key, "sm-other", 2, "sig", now.Add(-time.Minute))
		c.pruneHydrationBackoff(map[string]bool{})
		if _, _, _, hasPre := c.snapshotSuppressionEntries(key); hasPre {
			t.Fatal("expected pruneHydrationBackoff to drop UID-mismatched carry")
		}

		// A new restore (activeRestoreStartedAt change) invalidates the carry and lets
		// a newer transition write; definitive save clears carry.
		cli, _ := newSignedRetryCarryGCS(t, snap1)
		seedB(t, cli, key, name, now.Add(-10*time.Second))
		c.gcsClient = cli
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		c.recordPendingPreTransition(key, live.GetUID(), 2, workloadStateRawChargeSignature(live), now.Add(-50*time.Second))
		_ = unstructured.SetNestedField(live.Object, now.Format(time.RFC3339), "status", "activeRestoreStartedAt")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, live, key, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws.HibernautUID != "sm-"+name {
			t.Fatalf("expected new restore to invalidate carry and save, got ws=%+v err=%v", ws, err)
		}
		if _, _, _, hasPre := c.snapshotSuppressionEntries(key); hasPre {
			t.Fatal("expected carry cleared on mismatch")
		}

		// Newer lastRestoreFailureTime takes precedence over an older matching carry,
		// and definitive save completion clears the matching carry.
		const fName, fKey = "pt-ft", "default/pt-ft"
		seedB(t, cli, fKey, fName, now.Add(-10*time.Second))
		fSM := makeSM(fName, "Suspended", now, true)
		_ = unstructured.SetNestedField(fSM.Object, now.Add(-2*time.Second).Format(time.RFC3339), "status", "lastRestoreFailureTime")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Create(ctx, fSM, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.recordPendingPreTransition(fKey, fSM.GetUID(), 2, workloadStateRawChargeSignature(fSM), now.Add(-50*time.Second))
		if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, fSM, fKey, workloadStateSyncOptions{}); err != nil {
			t.Fatal(err)
		}
		ws, err = cli.LoadWorkloadState(ctx, fKey)
		if err != nil || ws.HibernautUID != "sm-"+fName {
			t.Fatalf("expected lastRestoreFailureTime precedence to save, got ws=%+v err=%v", ws, err)
		}
		if _, _, _, hasPre := c.snapshotSuppressionEntries(fKey); hasPre {
			t.Fatal("expected carry cleared on definitive save completion")
		}
	})
}

func TestZeroSlotPendingCommitLaggingListerAndDeliberateClear(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 17, 20, 0, 0, time.UTC)
	snapN := workload.FormatShardedSnapshotID("zs-0", time.Unix(1797012100, 0))
	snapQ := workload.FormatShardedSnapshotID("zs-0", time.Unix(1797012200, 0))
	snapR := workload.FormatShardedSnapshotID("zs-0", time.Unix(1797012300, 0))

	setup := func(t *testing.T, name string) (*Controller, *dynamicfake.FakeDynamicClient, *gcsstore.Client, *fakeCtrlGCSServer, *unstructured.Unstructured, cache.Indexer) {
		t.Helper()
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ, snapR)
		key := "default/" + name
		job := makeRetryCarryKueueJob(name, types.UID("uid-"+name), false)
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"finalizers": []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "uid-" + name, "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "restoreAttempts": int64(0), "crossCluster": true,
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		old, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		if err := idx.Add(old.DeepCopy()); err != nil {
			t.Fatal(err)
		}
		c.hibernautLister = cache.NewGenericLister(idx, hibernautGVR.GroupResource())
		c.hibernautInformerSynced = func() bool { return true }
		c.informersSynced.Store(true)
		return c, dyn, cli, srv, old, idx
	}

	t.Run("lagging_lister_commits_live_snapshot_and_cached_in_progress", func(t *testing.T) {
		for _, cachedInProg := range []bool{false, true} {
			name := "zs-ok"
			if cachedInProg {
				name = "zs-ok-inprog"
			}
			key := "default/" + name
			c, dyn, cli, _, old, idx := setup(t, name)
			if cachedInProg {
				cached := old.DeepCopy()
				_ = unstructured.SetNestedField(cached.Object, "Snapshotting", "status", "phase")
				_ = unstructured.SetNestedField(cached.Object, snapQ, "status", "inProgressSnapshotID")
				_ = unstructured.SetNestedField(cached.Object, now.Add(time.Hour).Format(time.RFC3339), "status", "captureDeadline")
				_ = idx.Update(cached)
			}
			live := old.DeepCopy()
			_ = unstructured.SetNestedField(live.Object, snapQ, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(live.Object, snapN, "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(live.Object, "mk-bkt", "status", "previousSnapshotBucket")
			if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			c.markWorkloadStateNewSnapshotCommit(key, live.GetUID(), snapQ)
			c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
			c.reconcileWorkloads(ctx)
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil || ws.LastSnapshotID != snapQ || ws.Ext == nil || ws.Ext.ResetEpoch != 1 {
				t.Fatalf("cachedInProg=%v: expected %s at epoch 1, got ws=%+v err=%v", cachedInProg, snapQ, ws, err)
			}
			if _, pending := c.getPendingNewSnapshotCommit(key); pending {
				t.Fatalf("cachedInProg=%v: expected pending intent consumed", cachedInProg)
			}
			if retry, _ := c.workloadStateSyncRetryState(key, now); retry {
				t.Fatalf("cachedInProg=%v: expected retry cleared", cachedInProg)
			}
		}
	})

	t.Run("inconclusive_get_and_live_in_progress_defer_without_stale_put", func(t *testing.T) {
		for _, mode := range []string{"get_503", "get_nil", "live_in_progress", "concurrent_newer_intent"} {
			name := "zs-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			c, dyn, _, srv, old, _ := setup(t, name)
			prevHB := time.Now().Add(-10 * time.Minute)
			c.lastStateHeartbeat[key] = prevHB
			c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapQ)
			c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
			var posts atomic.Int32
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				}
				return 0
			})
			var replaced atomic.Bool
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() != name {
					return false, nil, nil
				}
				switch mode {
				case "get_503":
					return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
				case "get_nil":
					return true, nil, nil
				case "live_in_progress":
					cp := old.DeepCopy()
					_ = unstructured.SetNestedField(cp.Object, snapQ, "status", "inProgressSnapshotID")
					return true, cp, nil
				case "concurrent_newer_intent":
					if replaced.CompareAndSwap(false, true) {
						c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapR)
					}
					return true, old.DeepCopy(), nil
				}
				return false, nil, nil
			})
			c.reconcileWorkloads(ctx)
			if posts.Load() != 0 {
				t.Fatalf("%s: expected 0 stale state.json POSTs, got %d", mode, posts.Load())
			}
			if !c.lastStateHeartbeat[key].Equal(prevHB) {
				t.Fatalf("%s: expected heartbeat not advanced", mode)
			}
			retry, due := c.workloadStateSyncRetryState(key, now)
			if !retry {
				t.Fatalf("%s: expected retry preserved", mode)
			}
			if (mode == "get_503" || mode == "get_nil") && due {
				t.Fatalf("%s: expected 5s backoff rescheduled (not immediately due)", mode)
			}
			wantSnap := snapQ
			if mode == "concurrent_newer_intent" {
				wantSnap = snapR
			}
			if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.snapshotID != wantSnap {
				t.Fatalf("%s: expected pending intent %s, got ok=%v entry=%+v", mode, wantSnap, ok, entry)
			}
			rec := &gang.Record{ID: "uid-" + name, Namespace: "default", Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "default", HibernautName: name, LogicalKey: key},
			}}
			c.passDesiredKeys = map[string]bool{key: true}
			if veto := c.gangStockoutDirtySiblingReason(ctx, rec, "default", "leader", nil); veto == "" {
				t.Fatalf("%s: expected sibling stockout veto preserved", mode)
			}
		}
	})

	t.Run("live_gained_slots_and_peer_cleared_last", func(t *testing.T) {
		const name, key = "zs-slots", "default/zs-slots"
		c, dyn, cli, srv, old, _ := setup(t, name)
		live := old.DeepCopy()
		_ = unstructured.SetNestedField(live.Object, snapQ, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(live.Object, int64(2), "status", "restoreAttempts")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var orderMu sync.Mutex
		var order []string
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodGet && strings.HasSuffix(obj, "state.json") && r.URL.Query().Get("alt") == "media" {
				orderMu.Lock()
				order = append(order, "gcs-load")
				orderMu.Unlock()
			}
			return 0
		})
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name {
				orderMu.Lock()
				order = append(order, "cr-get")
				orderMu.Unlock()
			}
			return false, nil, nil
		})
		c.markWorkloadStateNewSnapshotCommit(key, live.GetUID(), snapQ)
		res, err := c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{})
		if err != nil || res.skipped {
			t.Fatalf("expected sync success, got res=%+v err=%v", res, err)
		}
		if len(order) < 3 || order[0] != "cr-get" || order[1] != "gcs-load" || order[2] != "cr-get" {
			t.Fatalf("expected cr-get -> gcs-load -> cr-get epoch-pinned order, got %v", order)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws.LastSnapshotID != snapQ {
			t.Fatalf("expected %s, got ws=%+v err=%v", snapQ, ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snapQ, "mk-bkt"); !ok || slot.Attempts != 2 {
			t.Fatalf("expected slot attempts=2, got ok=%v slot=%+v", ok, slot)
		}

		// Peer-replica cleared Last skips instead of saving stale N and clears Q.
		cleared := old.DeepCopy()
		_ = unstructured.SetNestedField(cleared.Object, "", "status", "lastSnapshotID")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cleared, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var posts atomic.Int32
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				posts.Add(1)
			}
			return 0
		})
		c.markWorkloadStateNewSnapshotCommit(key, old.GetUID(), snapR)
		res, err = c.syncWorkloadStateToGCSWithOptions(ctx, old, key, workloadStateSyncOptions{})
		if err != nil || !res.skipped || posts.Load() != 0 {
			t.Fatalf("expected skipped with 0 POSTs on peer clear, got res=%+v err=%v posts=%d", res, err, posts.Load())
		}
		if _, pending := c.getPendingNewSnapshotCommit(key); pending {
			t.Fatal("expected stale pending intent cleared on peer clear")
		}
	})

	t.Run("deliberate_clear_with_stale_intent_and_failing_get", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			newLast    string
			allowEmpty bool
			excluded   []string
		}{
			{"cold_restart_allow_empty", "", true, nil},
			{"exclusion_clear", snapR, false, []string{snapN}},
		} {
			key := "default/zs-" + tc.name
			cli, _ := newSignedRetryCarryGCS(t, snapN, snapQ, snapR)
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "zs-" + tc.name,
				HibernautUID: "sm-dc", ContainerName: "trainer",
				LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", Phase: "Migrating",
				UpdatedAt: now.Add(-10 * time.Second),
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			updated := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": "zs-" + tc.name, "namespace": "default", "uid": "sm-dc"},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "zs-" + tc.name, "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating (ColdRestart)", "lastSnapshotID": tc.newLast, "snapshotBucket": "mk-bkt",
					"containerName": "trainer",
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), updated)
			dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewServiceUnavailable("get 503")
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			c.markWorkloadStateNewSnapshotCommit(key, "sm-dc", snapQ)
			if err := c.syncWorkloadStateToGCSAllowEmpty(ctx, updated, key, tc.allowEmpty, tc.excluded...); err != nil {
				t.Fatalf("%s: expected deliberate clear to succeed despite GET 503, got %v", tc.name, err)
			}
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil || ws.LastSnapshotID != tc.newLast {
				t.Fatalf("%s: expected LastSnapshotID=%q, got ws=%+v err=%v", tc.name, tc.newLast, ws, err)
			}
			if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.snapshotID != snapQ {
				t.Fatalf("%s: expected inconclusive GET to retain pending intent, got ok=%v entry=%+v", tc.name, ok, entry)
			}
		}
	})
}

func TestWatchdogPromotionMarksIntentBeforeFirstSave(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 24, 17, 30, 0, 0, time.UTC)
	snapN := workload.FormatShardedSnapshotID("wd-0", time.Unix(1797013100, 0))
	snapQ := workload.FormatShardedSnapshotID("wd-0", time.Unix(1797013200, 0))
	snapR := workload.FormatShardedSnapshotID("wd-0", time.Unix(1797013300, 0))

	makeWD := func(name string, now time.Time) (*unstructured.Unstructured, desiredMigration) {
		key := "default/" + name
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Snapshotting", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"inProgressSnapshotID": snapQ, "inProgressSnapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(2),
				"lastTransitionTime": now.Add(-20 * time.Second).Format(time.RFC3339),
				"captureDeadline":    now.Add(-45 * time.Second).Format(time.RFC3339),
			},
		}}
		dm := desiredMigration{Namespace: "default", Name: name, LogicalKey: key, WorkloadKind: workload.KindJob, WorkloadName: name, CrossCluster: true}
		return sm, dm
	}

	t.Run("first_cas_retains_other_then_heartbeat_bumps_epoch", func(t *testing.T) {
		now := baseNow
		cli, _ := newSignedRetryCarryGCS(t, snapN, snapQ)
		const name, key = "wd-cas", "default/wd-cas"
		if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			HibernautUID: "sm-old-a", ContainerName: "trainer",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: now.Add(5 * time.Second),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 2,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapN, Bucket: "mk-bkt", Attempts: 1}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		sm, dm := makeWD(name, now)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		if last, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID"); last != snapQ {
			t.Fatalf("expected watchdog promotion to %s, got %q", snapQ, last)
		}
		ws, err := cli.LoadWorkloadState(ctx, key)
		if err != nil || ws.LastSnapshotID != snapN {
			t.Fatalf("expected first CAS to retain %s, got ws=%+v err=%v", snapN, ws, err)
		}
		if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.snapshotID != snapQ {
			t.Fatalf("expected pending intent %s retained, got ok=%v entry=%+v", snapQ, ok, entry)
		}
		if retry, _ := c.workloadStateSyncRetryState(key, now); retry {
			t.Fatal("expected no 5s retry scheduled on nil-error CAS retention")
		}
		now = now.Add(time.Minute)
		if err := c.syncWorkloadStateToGCS(ctx, out, key); err != nil {
			t.Fatal(err)
		}
		ws, err = cli.LoadWorkloadState(ctx, key)
		if err != nil || ws.LastSnapshotID != snapQ || ws.Ext == nil || ws.Ext.ResetEpoch != 3 {
			t.Fatalf("expected %s at epoch 3, got ws=%+v err=%v", snapQ, ws, err)
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected pending intent consumed after matching save")
		}
	})

	t.Run("nil_status_response_and_no_remark_on_error", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		const name, key = "wd-nil", "default/wd-nil"
		sm, dm := makeWD(name, now)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var returnNil atomic.Bool
		returnNil.Store(true)
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" && returnNil.Load() {
				return true, nil, nil
			}
			return false, nil, nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		if ph, _, _ := unstructured.NestedString(out.Object, "status", "phase"); ph != "Snapshotting" {
			t.Fatalf("expected liveSM returned on nil UpdateStatus, got phase=%q", ph)
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected no pending intent on nil UpdateStatus")
		}

		// When first save fails 503 after a newer intent R superseded Q, do not
		// resurrect Q; still schedule the 5s retry.
		returnNil.Store(false)
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				c.markWorkloadStateNewSnapshotCommit(key, sm.GetUID(), snapR)
				return http.StatusServiceUnavailable
			}
			return 0
		})
		_ = c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		if entry, ok := c.getPendingNewSnapshotCommit(key); !ok || entry.snapshotID != snapR {
			t.Fatalf("expected newer intent %s preserved, got ok=%v entry=%+v", snapR, ok, entry)
		}
		if retry, _ := c.workloadStateSyncRetryState(key, now); !retry {
			t.Fatal("expected 5s retry scheduled on save error")
		}
	})

	t.Run("refresh_uid_mismatch_skips_sync", func(t *testing.T) {
		now := baseNow
		cli, srv := newSignedRetryCarryGCS(t, snapN, snapQ)
		const name, key = "wd-uid", "default/wd-uid"
		sm, dm := makeWD(name, now)
		replPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name + "-1", Namespace: "default",
				Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: name},
			},
			Spec:   corev1.PodSpec{NodeName: "node-b"},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var promoted atomic.Bool
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				promoted.Store(true)
			}
			return false, nil, nil
		})
		dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == name && promoted.Load() {
				rep := sm.DeepCopy()
				rep.SetUID("sm-wd-replaced")
				_ = unstructured.SetNestedField(rep.Object, "Migrating", "status", "phase")
				_ = unstructured.SetNestedField(rep.Object, "node-b", "status", "targetNode")
				_ = unstructured.SetNestedField(rep.Object, snapN, "status", "lastSnapshotID")
				_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
				return true, rep, nil
			}
			return false, nil, nil
		})
		var posts atomic.Int32
		srv.setFault(func(r *http.Request, _, obj string) int {
			if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
				posts.Add(1)
			}
			return 0
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(replPod), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		out := c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		if out.GetUID() != "sm-wd-replaced" || posts.Load() != 0 {
			t.Fatalf("expected sync skipped on UID mismatch, got uid=%q posts=%d", out.GetUID(), posts.Load())
		}
		if _, ok := c.getPendingNewSnapshotCommit(key); ok {
			t.Fatal("expected old pending intent cleared on UID mismatch")
		}
	})
}

func TestPreSwitchBaselineOverwriteAndConcurrentTargetHandoff(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 17, 40, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("ps-0", time.Unix(1797014100, 0))
	snapN := workload.FormatShardedSnapshotID("ps-0", time.Unix(1797014200, 0))
	snapMissing := workload.FormatShardedSnapshotID("ps-0", time.Unix(1797014300, 0))

	t.Run("expiry_retry_overwrites_stale_pre_switch_baseline", func(t *testing.T) {
		cli, _ := newSignedRetryCarryGCS(t, snapP, snapN)
		const name, key = "ps-exp", "default/ps-exp"
		saveP := func(att int64, at time.Time) {
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
				Phase: "Migrating", UpdatedAt: at,
				Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1, Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: att}}},
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		saveP(2, now.Add(-time.Minute))
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key, "fallbackPolicy": workload.FallbackFail},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
				"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
				"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
				"containerName":             "trainer", "restoreAttempts": int64(4), "restoreInterruptions": int64(2),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var failStatus atomic.Bool
		failStatus.Store(true)
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" && failStatus.Load() {
				return true, nil, apierrors.NewServiceUnavailable("status 503")
			}
			return false, nil, nil
		})
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		out, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
		if err == nil || out.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected status error after seeding baseline 2, got err=%v anns=%v", err, out.GetAnnotations())
		}
		failStatus.Store(false)
		saveP(3, now.Add(-time.Second))
		outRec, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, out, "default", nil, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		c.WaitAsyncDeletes()
		last, _, _ := unstructured.NestedString(outRec.Object, "status", "lastSnapshotID")
		att, _, _ := unstructured.NestedInt64(outRec.Object, "status", "restoreAttempts")
		base := outRec.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts]
		if last != snapP || att != 3 || base != "3" {
			t.Fatalf("got last=%q attempts=%d baseline=%q, want %q/3/3", last, att, base, snapP)
		}
	})

	t.Run("implicit_rollback_retry_overwrites_stale_baseline", func(t *testing.T) {
		const name = "ps-rb"
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": snapMissing, "snapshotBucket": "mk-bkt",
				"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		var failStatus atomic.Bool
		failStatus.Store(true)
		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" && failStatus.Load() {
				return true, nil, apierrors.NewServiceUnavailable("status 503")
			}
			return false, nil, nil
		})
		c := &Controller{dynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}
		rb2 := &implicitRollbackSwitch{
			origLastSnapID: snapMissing, origLastBucket: "mk-bkt",
			prevSnapID: snapP, origPrevBucket: "mk-bkt", prevBucket: "mk-bkt",
			slot:         gcsstore.WorkloadStateSlot{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 2},
			crossCluster: true, decision: captureRollbackDecisionState(sm),
		}
		out, err := c.persistImplicitRollbackSwitch(ctx, "default", sm, rb2)
		if err == nil || out.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected status error after seeding 2, got err=%v anns=%v", err, out.GetAnnotations())
		}
		failStatus.Store(false)
		rb3 := *rb2
		rb3.slot.Attempts = 3
		rb3.decision = captureRollbackDecisionState(out)
		outRec, err := c.persistImplicitRollbackSwitch(ctx, "default", out, &rb3)
		if err != nil {
			t.Fatal(err)
		}
		att, _, _ := unstructured.NestedInt64(outRec.Object, "status", "restoreAttempts")
		if att != 3 || outRec.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "3" {
			t.Fatalf("expected attempts=3 baseline=3, got att=%d anns=%v", att, outRec.GetAnnotations())
		}
	})

	t.Run("implicit_rollback_409_concurrent_target_preserves_baseline", func(t *testing.T) {
		for _, concurrentBase := range []string{"0", "1"} {
			name := "ps-conc-" + concurrentBase
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "default/" + name},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapMissing, "snapshotBucket": "mk-bkt",
					"previousSnapshotID": snapP, "previousSnapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": true,
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var metaUpdates, statusUpdates atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					statusUpdates.Add(1)
					return false, nil, nil
				}
				if metaUpdates.Add(1) == 1 {
					obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
					cp := obj.(*unstructured.Unstructured).DeepCopy()
					_ = unstructured.SetNestedField(cp.Object, snapP, "status", "restoreTargetSnapshotID")
					_ = unstructured.SetNestedField(cp.Object, int64(2), "status", "restoreAttempts")
					cp.SetAnnotations(map[string]string{
						workload.AnnotationHydratedRestoreSnapshot: snapP,
						workload.AnnotationHydratedRestoreAttempts: concurrentBase,
					})
					_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), name, nil)
				}
				return false, nil, nil
			})
			c := &Controller{dynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}
			rb := &implicitRollbackSwitch{
				origLastSnapID: snapMissing, origLastBucket: "mk-bkt",
				prevSnapID: snapP, origPrevBucket: "mk-bkt", prevBucket: "mk-bkt",
				slot:         gcsstore.WorkloadStateSlot{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 3},
				crossCluster: true, decision: captureRollbackDecisionState(sm),
			}
			out, err := c.persistImplicitRollbackSwitch(ctx, "default", sm, rb)
			if err != nil {
				t.Fatalf("base=%s: unexpected error: %v", concurrentBase, err)
			}
			if got := out.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts]; got != concurrentBase {
				t.Fatalf("base=%s: expected concurrent baseline preserved, got %q", concurrentBase, got)
			}
			if metaUpdates.Load() != 1 || statusUpdates.Load() != 0 {
				t.Fatalf("base=%s: expected no overwrite after handoff, got meta=%d status=%d", concurrentBase, metaUpdates.Load(), statusUpdates.Load())
			}
		}
	})
}

func TestPreviousSlotOnlySymmetricBucketAndUncachedVerify(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 17, 50, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("pb-0", time.Unix(1797015100, 0))
	snapN := workload.FormatShardedSnapshotID("pb-0", time.Unix(1797015200, 0))

	cases := []struct {
		name      string
		crPrevBkt string
		wsLast    string
		wsLastBkt string
		wsPrev    string
		wsPrevBkt string
		priorSlot *gcsstore.WorkloadStateSlot
		wantAtt   int64
		wantIntr  int64
	}{
		{"cr_empty_stored_last", "", snapP, "mk-bkt", "", "", nil, 2, 0},
		{"cr_empty_stored_prev", "", snapN, "mk-bkt", snapP, "mk-bkt", &gcsstore.WorkloadStateSlot{SnapshotID: snapP, Bucket: "mk-bkt", Attempts: 1, Interruptions: 3}, 2, 3},
		{"cr_set_stored_last_empty", "mk-bkt", snapP, "", "", "", &gcsstore.WorkloadStateSlot{SnapshotID: snapP, Bucket: "", Attempts: 1, Interruptions: 4}, 2, 4},
		{"cr_set_stored_prev_empty", "mk-bkt", snapN, "mk-bkt", snapP, "", &gcsstore.WorkloadStateSlot{SnapshotID: snapP, Bucket: "", Attempts: 1, Interruptions: 4}, 2, 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli, _ := newSignedRetryCarryGCS(t, snapP, snapN)
			const key = "default/g-0"
			ext := &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3}
			if tc.priorSlot != nil {
				ext.Slots = []gcsstore.WorkloadStateSlot{*tc.priorSlot}
			}
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "g",
				HibernautUID: "sm-g-0", OwnerUID: "uid-g", ContainerName: "trainer",
				LastSnapshotID: tc.wsLast, SnapshotBucket: tc.wsLastBkt,
				PreviousSnapshotID: tc.wsPrev, PreviousSnapshotBucket: tc.wsPrevBkt,
				Phase: "Migrating", UpdatedAt: now.Add(-10 * time.Second), Ext: ext,
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": "g-0", "namespace": "default", "uid": "sm-g-0"},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": "", "snapshotBucket": "",
					"previousSnapshotID": snapP, "previousSnapshotBucket": tc.crPrevBkt,
					"restoreTargetSnapshotID": snapP, "containerName": "trainer",
					"crossCluster": true, "restoreAttempts": int64(2),
				},
			}}
			wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
			c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
			c.localBucket = "mk-bkt"
			c.nowFn = func() time.Time { return now }
			dm := desiredMigration{
				Namespace: "default", Name: "g-0", LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g",
				CrossCluster: true, FallbackPolicy: workload.FallbackFail,
			}
			c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
			ws, err := cli.LoadWorkloadState(ctx, key)
			if err != nil || ws == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			slot, ok := ws.Ext.FindSlot(snapP, "mk-bkt")
			if !ok || slot.Attempts != tc.wantAtt || slot.Interruptions != tc.wantIntr {
				t.Fatalf("expected slot (%d, %d), got ok=%v slot=%+v ext=%+v", tc.wantAtt, tc.wantIntr, ok, slot, ws.Ext)
			}
			if tc.wsLast == snapP && ws.SnapshotBucket != "mk-bkt" {
				t.Fatalf("expected SnapshotBucket normalized to mk-bkt, got %q", ws.SnapshotBucket)
			}
			if tc.wsPrev == snapP && ws.PreviousSnapshotBucket != "mk-bkt" {
				t.Fatalf("expected PreviousSnapshotBucket normalized to mk-bkt, got %q", ws.PreviousSnapshotBucket)
			}
			if wantRaw := workloadStateSlotSignature(sm, now); c.lastStateSlotSig[key] != wantRaw {
				t.Fatalf("expected raw syncedSlotSig %q, got %q", wantRaw, c.lastStateSlotSig[key])
			}
			if tc.wsLast == snapP {
				_, post, _, hErr := c.buildHydratedHibernautInMemory(ctx, dm, false)
				if hErr != nil || post["restoreAttempts"] != tc.wantAtt {
					t.Fatalf("expected hydrated restoreAttempts=%d, got %v err=%v", tc.wantAtt, post["restoreAttempts"], hErr)
				}
			}
		})
	}

	t.Run("uncached_verify_rejects_stale_cache_after_remote_delete", func(t *testing.T) {
		t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
		for _, tc := range []struct {
			name      string
			crPrevBkt string
			cont      string
		}{
			{"known_bucket_empty_container", "mk-bkt", ""},
			{"empty_bucket_cached_hit", "", "trainer"},
		} {
			cli, srv := newSignedRetryCarryGCS(t, snapP)
			key := "default/pb-" + tc.name
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": "pb-" + tc.name, "namespace": "default", "uid": "sm-pb"},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "pb", "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": "",
					"previousSnapshotID": snapP, "previousSnapshotBucket": tc.crPrevBkt,
					"restoreTargetSnapshotID": snapP, "containerName": tc.cont,
					"crossCluster": true, "restoreAttempts": int64(2),
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			// Warm the 60s snapshotIndexCache, then delete snapP remotely.
			if _, _, ok, err := c.resolveCommittedSnapshotContainerAndBucketChecked(ctx, sm, snapP, tc.cont, tc.crPrevBkt); err != nil || !ok {
				t.Fatalf("%s: expected cache warm hit, ok=%v err=%v", tc.name, ok, err)
			}
			if _, _, hit := c.lookupCommittedSnapshotCache("default", sm, snapP, tc.cont, tc.crPrevBkt); !hit {
				t.Fatalf("%s: expected snapshotIndexCache populated", tc.name)
			}
			if _, err := cli.DeleteSnapshotInNamespace(ctx, "default", snapP, logr.Discard()); err != nil {
				t.Fatal(err)
			}

			var posts, peerHits atomic.Int32
			srv.setFault(func(r *http.Request, bucket, obj string) int {
				if bucket == "peer-bkt" {
					peerHits.Add(1)
				}
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				}
				return 0
			})
			if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{pendingPrevSlotOnly: true}); err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.name, err)
			}
			if posts.Load() != 0 {
				t.Fatalf("%s: expected stale cache rejected with 0 state.json POSTs, got %d", tc.name, posts.Load())
			}
			if tc.crPrevBkt != "" && peerHits.Load() != 0 {
				t.Fatalf("%s: expected only %s checked, got %d peer-bkt requests", tc.name, tc.crPrevBkt, peerHits.Load())
			}

			// Transient 503 on direct uncached verification must propagate as error.
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodGet && strings.Contains(obj, snapP) {
					return http.StatusServiceUnavailable
				}
				return 0
			})
			if _, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, key, workloadStateSyncOptions{pendingPrevSlotOnly: true}); err == nil {
				t.Fatalf("%s: expected transient 503 to defer sync", tc.name)
			}
		}
	})
}

func TestStockoutUIDReplacementGuards(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 18, 0, 0, 0, time.UTC)
	snap1 := workload.FormatShardedSnapshotID("su-0", time.Unix(1797016100, 0))

	for _, tc := range []struct {
		name         string
		replaceOnGet int32
		crossCluster bool
		attempts     int64
		emptyLast    bool
		unsigned     bool
		seedSupp     bool
	}{
		{"first_get_local", 1, false, 1, false, false, false},
		{"first_get_cross_cluster", 1, true, 1, false, false, false},
		{"first_get_local_zero_attempts", 1, false, 0, false, false, false},
		{"first_get_cross_cluster_zero_attempts", 1, true, 0, false, false, false},
		{"second_get_local", 2, false, 1, false, false, false},
		{"second_get_cross_cluster", 2, true, 1, false, false, false},
		{"second_get_local_zero_attempts_suppression", 2, false, 0, false, false, true},
		{"second_get_cross_cluster_zero_attempts_suppression", 2, true, 0, false, false, true},
		{"second_get_local_zero_attempts_unsigned_suppression", 2, false, 0, false, true, true},
		{"second_get_cross_cluster_zero_attempts_unsigned_suppression", 2, true, 0, false, true, true},
		{"second_get_local_empty_last_suppression", 2, false, 0, true, false, true},
		{"second_get_cross_cluster_empty_last_suppression", 2, true, 0, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, srv := newSignedRetryCarryGCS(t, snap1)
			if tc.unsigned {
				cli.SetManifestHMACKey(nil, false)
			}
			var posts atomic.Int32
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				}
				return 0
			})
			lastSnap := snap1
			if tc.emptyLast {
				lastSnap = ""
			}
			const key = "default/g-0"
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{"name": "g-0", "namespace": "default", "uid": "sm-g-0"},
				"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g", "logicalKey": key},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": lastSnap, "snapshotBucket": "mk-bkt",
					"containerName": "trainer", "crossCluster": tc.crossCluster, "restoreAttempts": tc.attempts,
				},
			}}
			wl := makeAdmittedKueueWorkload("wl-g", "batch/v1", workload.KindJob, "g", "uid-g", "")
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm, wl)
			var gets atomic.Int32
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == "g-0" && gets.Add(1) == tc.replaceOnGet {
					rep := sm.DeepCopy()
					rep.SetUID("sm-g-0-replaced")
					_ = dyn.Tracker().Update(hibernautGVR, rep, "default")
					return true, rep, nil
				}
				return false, nil, nil
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
				lastStateSlotSig: map[string]string{key: "keep-sig"},
			}
			c.markWorkloadStateSyncRetry(key, now.Add(-time.Minute))
			if tc.seedSupp {
				c.recordSuppressedStateSlot(key, sm.GetUID(), 2, "old-charge", 3)
				c.recordPendingPreTransition(key, "sm-g-0-replaced", 2, "rep-charge", now.Add(-30*time.Second))
			}
			dm := desiredMigration{
				Namespace: "default", Name: "g-0", LogicalKey: key,
				WorkloadKind: workload.KindJob, WorkloadName: "g", OwnerAPIVer: "batch/v1", OwnerUID: "uid-g",
				CrossCluster: tc.crossCluster,
			}
			c.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)
			if gets.Load() < tc.replaceOnGet {
				t.Fatalf("expected at least %d Hibernaut GETs, got %d", tc.replaceOnGet, gets.Load())
			}
			if posts.Load() != 0 {
				t.Fatalf("expected 0 state.json POSTs after UID replacement, got %d", posts.Load())
			}
			gotWL, _ := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-g", metav1.GetOptions{})
			if hasWorkloadEvictedCondition(gotWL) {
				t.Fatal("expected stockout not to evict Kueue Workload after UID replacement")
			}
			live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "g-0", metav1.GetOptions{})
			if ph, _, _ := unstructured.NestedString(live.Object, "status", "phase"); ph == "Suspended" {
				t.Fatal("expected replacement CR not marked Suspended")
			}
			if c.lastStateSlotSig[key] != "keep-sig" {
				t.Fatalf("expected lastStateSlotSig untouched, got %q", c.lastStateSlotSig[key])
			}
			if pending, due := c.workloadStateSyncRetryState(key, now); !pending || !due {
				t.Fatalf("expected stateSyncRetryAt untouched, got pending=%v due=%v", pending, due)
			}
			if tc.seedSupp {
				if _, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || !hasPre || pre.uid != "sm-g-0-replaced" {
					t.Fatalf("expected suppression and replacement carry untouched, got hasSupp=%v hasPre=%v pre=%+v", hasSupp, hasPre, pre)
				}
			}
		})
	}
}

func TestGangStockoutDrainedSiblingMemo(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 18, 10, 0, 0, time.UTC)
	snap1 := workload.FormatShardedSnapshotID("dm-0", time.Unix(1797017100, 0))
	snap2 := workload.FormatShardedSnapshotID("dm-0", time.Unix(1797017200, 0))
	cli, _ := newSignedRetryCarryGCS(t, snap1)

	const n = 64
	objs := make([]runtime.Object, 0, n)
	sms := make([]*unstructured.Unstructured, n)
	rec := &gang.Record{ID: "uid-g64", Namespace: "default", Members: make(map[int]*gang.MemberRecord, n)}
	desired := make(map[string]bool, n)
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("g-%d", i)
		key := "default/" + name
		last := snap1
		if i == 1 {
			last = ""
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": name, "namespace": "default", "uid": "sm-" + name},
			"spec":     map[string]any{"workloadKind": workload.KindJob, "workloadName": "g64", "logicalKey": key},
			"status": map[string]any{
				"phase": "Migrating", "lastSnapshotID": last, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true, "restoreAttempts": int64(0),
			},
		}}
		sms[i] = sm
		if i != 2 {
			objs = append(objs, sm)
		}
		rec.Members[i] = &gang.MemberRecord{Index: i, Namespace: "default", HibernautName: name, LogicalKey: key}
		desired[key] = true
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), objs...)
	var liveGets atomic.Int32
	dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
		liveGets.Add(1)
		return false, nil, nil
	})
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, cli, true)
	c.localBucket = "mk-bkt"
	c.nowFn = func() time.Time { return now }
	c.passDesiredKeys = desired
	c.passGangStockoutChecks = make(map[string]string)
	c.passDrainedEmptySiblings = make(map[string]struct{})

	// g-1 is live-empty with a pinned pending-commit retry; g-2 is NotFound with a due retry.
	c.markWorkloadStateSyncRetry("default/g-1", now.Add(-time.Minute))
	c.markWorkloadStateNewSnapshotCommit("default/g-1", "sm-g-1", snap2)
	c.markWorkloadStateSyncRetry("default/g-2", now.Add(-time.Minute))

	for i := 0; i < n; i++ {
		if reason := c.gangStockoutDirtySiblingReason(ctx, rec, "default", sms[i].GetName(), sms[i]); reason != "" {
			t.Fatalf("member %d: unexpected veto %q", i, reason)
		}
	}
	if got := liveGets.Load(); got != 63 {
		t.Fatalf("expected 63 live GETs across 64-member pass, got %d", got)
	}
	if pending, _ := c.workloadStateSyncRetryState("default/g-1", now); !pending {
		t.Fatal("expected pinned retry marker on g-1 preserved")
	}

	// If another sibling triggers Pass 2 and g-1 now holds a live snapshot,
	// tgt.retryDue must still be set so Pass 2 vetoes g-1.
	g1Full := sms[1].DeepCopy()
	_ = unstructured.SetNestedField(g1Full.Object, snap2, "status", "lastSnapshotID")
	if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, g1Full, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	g3Empty := sms[3].DeepCopy()
	_ = unstructured.SetNestedField(g3Empty.Object, "", "status", "lastSnapshotID")
	if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, g3Empty, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.markWorkloadStateSyncRetry("default/g-3", now.Add(-time.Minute))
	if reason := c.gangStockoutDirtySiblingReason(ctx, rec, "default", "g-0", sms[0]); !strings.Contains(reason, "default/g-1") {
		t.Fatalf("expected Pass 2 to still veto newly non-empty g-1, got %q", reason)
	}

	// reconcileWorkloads resets passDrainedEmptySiblings on exit.
	cReset := &Controller{
		clientset: k8sfake.NewSimpleClientset(),
		dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds()),
		nowFn:     func() time.Time { return now }, log: logr.Discard(),
		passDrainedEmptySiblings: map[string]struct{}{"default/stale": {}},
	}
	cReset.reconcileWorkloads(ctx)
	if cReset.passDrainedEmptySiblings != nil {
		t.Fatalf("expected passDrainedEmptySiblings cleared after reconcileWorkloads, got %v", cReset.passDrainedEmptySiblings)
	}
}

func TestSuppressionClearOnRealZeroResetAndExpiryUIDGuard(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 18, 20, 0, 0, time.UTC)
	snapP := workload.FormatShardedSnapshotID("zr-0", time.Unix(1797018100, 0))
	snapN := workload.FormatShardedSnapshotID("zr-0", time.Unix(1797018200, 0))

	t.Run("zero_reset_clears_both_maps_without_stale_cache_or_resumed_wipe", func(t *testing.T) {
		cli, _ := newSignedRetryCarryGCS(t, snapN)
		const name, key = "zr-job", "default/zr-job"
		job := makeRetryCarryKueueJob(name, "uid-"+name, false)
		job.Annotations = map[string]string{workload.AnnotationCrossCluster: "true"}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": name, "namespace": "default", "uid": "sm-" + name,
				"annotations": map[string]any{workload.AnnotationHydratedResetEpoch: "2"},
				"finalizers":  []any{gcFinalizer},
				"ownerReferences": []any{map[string]any{
					"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": "uid-" + name, "controller": true,
				}},
			},
			"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key},
			"status": map[string]any{
				"phase": "Resumed", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
				"containerName": "trainer", "crossCluster": true,
				"restoreAttempts": int64(0), "restoreInterruptions": int64(1),
				"lastTransitionTime": now.Add(-50 * time.Second).Format(time.RFC3339),
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
		c := &Controller{
			clientset: k8sfake.NewSimpleClientset(job), dynClient: dyn, gcsClient: cli,
			localBucket: "mk-bkt", nowFn: func() time.Time { return now }, log: logr.Discard(),
		}
		c.reconcileWorkloads(ctx)
		live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = idx.Add(live.DeepCopy())
		c.hibernautLister = cache.NewGenericLister(idx, hibernautGVR.GroupResource())
		c.hibernautInformerSynced = func() bool { return true }
		c.informersSynced.Store(true)

		seedBoth := func() {
			c.recordSuppressedStateSlot(key, live.GetUID(), 2, "sig-1", 3)
			c.recordPendingPreTransition(key, live.GetUID(), 2, workloadStateRawChargeSignature(live), now.Add(-50*time.Second))
		}
		// Resumed >= 45s with non-zero raw interruptions must not clear either map or issue a GET.
		seedBoth()
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || !hasPre {
			t.Fatalf("expected Resumed >= 45s to keep both maps, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
		for _, a := range dyn.Actions() {
			if a.GetVerb() == "get" && a.GetResource() == hibernautGVR {
				t.Fatal("expected no live GET when raw counters are non-zero")
			}
		}

		// Stale cached zero counters must not wipe either map when live still has interruptions=1.
		staleZero := live.DeepCopy()
		_ = unstructured.SetNestedField(staleZero.Object, int64(0), "status", "restoreInterruptions")
		_ = idx.Update(staleZero)
		dyn.ClearActions()
		c.reconcileWorkloads(ctx)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); !hasSupp || !hasPre {
			t.Fatalf("expected stale cache not to wipe maps, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
		sawConfirmGet := false
		for _, a := range dyn.Actions() {
			if a.GetVerb() == "get" && a.GetResource() == hibernautGVR {
				sawConfirmGet = true
			}
		}
		if !sawConfirmGet {
			t.Fatal("expected live GET to confirm cached zero counters")
		}

		// Real zero reset on live CR clears both maps via reconcileWorkloads.
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, staleZero, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		c.reconcileWorkloads(ctx)
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); hasSupp || hasPre {
			t.Fatalf("expected real zero reset to clear both maps, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}

		// Empty-prep sync path also clears both maps on real zero reset.
		empty := staleZero.DeepCopy()
		_ = unstructured.SetNestedField(empty.Object, "", "status", "lastSnapshotID")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, empty, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		seedBoth()
		if res, err := c.syncWorkloadStateToGCSWithOptions(ctx, empty, key, workloadStateSyncOptions{}); err != nil || !res.skipped {
			t.Fatalf("expected empty sync skipped, got res=%+v err=%v", res, err)
		}
		if _, hasSupp, _, hasPre := c.snapshotSuppressionEntries(key); hasSupp || hasPre {
			t.Fatalf("expected empty-prep sync to clear both maps, got hasSupp=%v hasPre=%v", hasSupp, hasPre)
		}
	})

	t.Run("expiry_zero_seed_uid_and_phase_drift_during_gc_persist", func(t *testing.T) {
		for _, mode := range []string{"uid_mismatch", "phase_drift"} {
			cli, srv := newSignedRetryCarryGCS(t, snapP, snapN)
			name := "exp-" + strings.ReplaceAll(mode, "_", "-")
			key := "default/" + name
			if _, err := cli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: key, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				HibernautUID: "sm-" + name, ContainerName: "trainer",
				LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
				PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
				Phase: "Migrating", UpdatedAt: now.Add(-time.Minute),
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
				"metadata": map[string]any{
					"name": name, "namespace": "default", "uid": "sm-" + name,
					"annotations": map[string]any{
						workload.AnnotationHydratedRestoreSnapshot: snapN,
						workload.AnnotationHydratedRestoreAttempts: "2",
					},
				},
				"spec": map[string]any{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": key, "fallbackPolicy": workload.FallbackFail},
				"status": map[string]any{
					"phase": "Migrating", "lastSnapshotID": snapN, "snapshotBucket": "mk-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":    snapP, "previousSnapshotBucket": "mk-bkt",
					"previousSnapshotCreatedAt": now.Add(-10 * time.Minute).Format(time.RFC3339),
					"containerName":             "trainer", "restoreAttempts": int64(2),
				},
			}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), workloadStateTestListKinds(), sm)
			var promoted, mutated atomic.Bool
			dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "status" {
					promoted.Store(true)
				}
				return false, nil, nil
			})
			dyn.PrependReactor("get", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.(k8stesting.GetAction).GetName() == name && promoted.Load() && mutated.CompareAndSwap(false, true) {
					obj, _ := dyn.Tracker().Get(hibernautGVR, "default", name)
					cp := obj.(*unstructured.Unstructured).DeepCopy()
					if mode == "uid_mismatch" {
						cp.SetUID("sm-replaced")
					} else {
						_ = unstructured.SetNestedField(cp.Object, "Suspended", "status", "phase")
					}
					_ = dyn.Tracker().Update(hibernautGVR, cp, "default")
					return true, cp, nil
				}
				return false, nil, nil
			})
			var posts atomic.Int32
			srv.setFault(func(r *http.Request, _, obj string) int {
				if r.Method == http.MethodPost && strings.HasSuffix(obj, "state.json") {
					posts.Add(1)
				}
				return 0
			})
			c := &Controller{
				clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: cli,
				localBucket: "mk-bkt", defaultMaxSnapshotAge: time.Hour, nowFn: func() time.Time { return now }, log: logr.Discard(),
			}
			_, _, _, _, err := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, "default", nil, nil, false)
			if err == nil {
				t.Fatalf("%s: expected error on drift during GC persist", mode)
			}
			c.WaitAsyncDeletes()
			live, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
			if live.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snapN {
				t.Fatalf("%s: expected baseline not cleared on drifted CR, got %v", mode, live.GetAnnotations())
			}
			if mode == "uid_mismatch" {
				if !errors.Is(err, errHibernautUIDReplaced) {
					t.Fatalf("uid_mismatch: expected errHibernautUIDReplaced, got %v", err)
				}
				if strings.Contains(live.GetAnnotations()[annAuthorizedGC], snapN) {
					t.Fatalf("uid_mismatch: expected replacement GC annotation untouched, got %q", live.GetAnnotations()[annAuthorizedGC])
				}
				if posts.Load() != 0 {
					t.Fatalf("uid_mismatch: expected exclusion sync skipped, got %d POSTs", posts.Load())
				}
				if !srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatal("uid_mismatch: expected snapshot N delete skipped")
				}
			} else {
				if errors.Is(err, errHibernautUIDReplaced) {
					t.Fatalf("phase_drift: unexpected errHibernautUIDReplaced: %v", err)
				}
				ws, lErr := cli.LoadWorkloadState(ctx, key)
				if lErr != nil || ws.LastSnapshotID != snapP {
					t.Fatalf("phase_drift: expected exclusion sync to persist %s, got ws=%+v err=%v", snapP, ws, lErr)
				}
				if srv.hasSnapshotIndex("mk-bkt", "hibernaut", "default", snapN, "trainer") {
					t.Fatal("phase_drift: expected expired snapshot N deleted")
				}
			}
		}
	})
}
