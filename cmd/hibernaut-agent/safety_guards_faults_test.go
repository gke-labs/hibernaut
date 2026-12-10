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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func listAgentTestEventsByReason(t *testing.T, cs *k8sfake.Clientset, ns, reason string) []corev1.Event {
	t.Helper()
	evList, err := cs.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	var out []corev1.Event
	for _, ev := range evList.Items {
		if ev.Reason == reason {
			out = append(out, ev)
		}
	}
	return out
}

func makeSafetyTestPod(name, uid, nodeName, jobName, jobUID string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			UID:       k8stypes.UID(uid),
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": jobName,
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				annTriggerPreemption:        "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                k8stypes.UID(jobUID),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "trainer",
				ContainerID: "containerd://cid-" + name,
				Ready:       true,
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

func TestCaptureSnapshotQuotaExhaustedWarningEvent(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("rapid_429_during_upload_emits_SnapshotQuotaExhausted_and_fast_fails", func(t *testing.T) {
		gcsstore.ResetXMLBucketCacheForTest()
		defer gcsstore.ResetXMLBucketCacheForTest()

		var putHits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut || r.Method == http.MethodPost {
				putHits.Add(1)
				w.Header().Set("Retry-After", "3")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`<Error><Code>TooManyRequests</Code><Message>Quota exceeded for rapid_zonal_bytes (Rapid storage class byte limit reached)</Message></Error>`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
		gcsClient := gcsstore.NewClient("zonal-rapid-quota-bkt", "hibernaut")
		gcsClient.BaseURL = srv.URL
		gcsClient.AllowLoopbackEndpointForTest = true
		gcsClient.Protocol = gcsstore.GCSProtocolXML
		gcsClient.Concurrency = 2
		gcsClient.RetryMaxAttempts = 12

		origExec := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origExec })
		basePath := t.TempDir()
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(artDir, 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o600)
		}

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "quota-job", Namespace: "default", UID: "uid-quota-job"}}
		pod := makeSafetyTestPod("quota-pod-1", "uid-quota-pod-1", "node-quota-1", "quota-job", "uid-quota-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "quota-job", "namespace": "default", "uid": "uid-sm-quota"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "quota-job", "logicalKey": "default/quota-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    pod.Name,
					"activePodUID": string(pod.UID),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-quota-1", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-quota-1",
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		start := time.Now()
		agent.capturePodOnce(ctx, pod, "SimulatedPreemption")
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("expected rapid quota fast-fail well under 5s, took %v", elapsed)
		}

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "quota-job", metav1.GetOptions{})
		gotMsg, _, _ := unstructured.NestedString(afterSM.Object, "status", "message")
		quotaEvents := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonSnapshotQuotaExhausted)
		if len(quotaEvents) == 0 {
			t.Fatalf("expected Warning Event %q on Rapid 429 quota exhaustion (putHits=%d status.message=%q)", workload.EventReasonSnapshotQuotaExhausted, putHits.Load(), gotMsg)
		}
		if quotaEvents[0].Type != corev1.EventTypeWarning {
			t.Fatalf("expected Warning event type, got %q", quotaEvents[0].Type)
		}
		lastSnap, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		if lastSnap != "" {
			t.Fatalf("expected lastSnapshotID to remain empty after quota failure, got %q", lastSnap)
		}
	})

	t.Run("non_quota_capture_failure_does_not_emit_SnapshotQuotaExhausted", func(t *testing.T) {
		origExec := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origExec })
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.CheckpointRequest, _ *types.AgentConfig) error {
			return errors.New("generic criu dump error")
		}

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "nonquota-job", Namespace: "default", UID: "uid-nonquota-job"}}
		pod := makeSafetyTestPod("nonquota-pod-1", "uid-nonquota-pod-1", "node-nq-1", "nonquota-job", "uid-nonquota-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "nonquota-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "nonquota-job", "logicalKey": "default/nonquota-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    pod.Name,
					"activePodUID": string(pod.UID),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-nq-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-nq-1",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		agent.capturePodOnce(ctx, pod, "SimulatedPreemption")

		quotaEvents := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonSnapshotQuotaExhausted)
		if len(quotaEvents) != 0 {
			t.Fatalf("expected 0 SnapshotQuotaExhausted events on generic error, got %d", len(quotaEvents))
		}
	})
}

func TestAgentWorkloadKeyCollisionActivePodUIDCheck(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("pre_capture_refuses_when_activePodUID_belongs_to_another_pod", func(t *testing.T) {
		origExec := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origExec })
		var execCalled atomic.Bool
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.CheckpointRequest, _ *types.AgentConfig) error {
			execCalled.Store(true)
			return nil
		}

		gcsClient, gcsState := newFakeAgentGCS(t, "collision-bkt", "hibernaut")
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "col-job", Namespace: "default", UID: "uid-col-job"}}
		ownerPod := makeSafetyTestPod("col-pod-owner", "uid-owner", "node-col-1", "col-job", "uid-col-job")
		intruderPod := makeSafetyTestPod("col-pod-intruder", "uid-intruder", "node-col-2", "col-job", "uid-col-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "col-job", "namespace": "default", "uid": "uid-sm-col"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "col-job", "logicalKey": "default/col-job"},
				"status": map[string]interface{}{
					"phase":          "Running",
					"activePod":      "col-pod-owner",
					"activePodUID":   "uid-owner",
					"lastSnapshotID": "snap-existing-owner",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, ownerPod, intruderPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-col-2", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-col-2",
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.capturePodOnce(ctx, intruderPod, "SimulatedPreemption")

		if execCalled.Load() {
			t.Fatal("expected checkpointExecutorFn not to run when activePodUID belongs to another pod")
		}
		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "col-job", metav1.GetOptions{})
		gotUID, _, _ := unstructured.NestedString(afterSM.Object, "status", "activePodUID")
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		if gotUID != "uid-owner" || gotPhase != "Running" || gotLast != "snap-existing-owner" {
			t.Fatalf("expected CR status untouched, got activePodUID=%q phase=%q lastSnapshotID=%q", gotUID, gotPhase, gotLast)
		}
		if len(gcsState.buckets["collision-bkt"]) != 0 {
			t.Fatalf("expected 0 GCS objects uploaded by colliding pod, got %d", len(gcsState.buckets["collision-bkt"]))
		}
		evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonWorkloadKeyCollision)
		if len(evs) == 0 || evs[0].Type != corev1.EventTypeWarning {
			t.Fatalf("expected Warning Event %q, got %+v", workload.EventReasonWorkloadKeyCollision, evs)
		}
	})

	t.Run("pre_commit_refuses_and_aborts_snapshot_when_owner_changes_mid_capture", func(t *testing.T) {
		gcsClient, gcsState := newFakeAgentGCS(t, "collision-race-bkt", "hibernaut")
		basePath := t.TempDir()
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "col-race-job", Namespace: "default", UID: "uid-col-race-job"}}
		podA := makeSafetyTestPod("col-race-pod-a", "uid-race-a", "node-race-1", "col-race-job", "uid-col-race-job")
		podB := makeSafetyTestPod("col-race-pod-b", "uid-race-b", "node-race-2", "col-race-job", "uid-col-race-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "col-race-job", "namespace": "default", "uid": "uid-sm-race"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "col-race-job", "logicalKey": "default/col-race-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    podA.Name,
					"activePodUID": string(podA.UID),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, podA, podB)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)

		origExec := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origExec })
		var capturedID string
		checkpointExecutorFn = func(execCtx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			capturedID = req.ContentUID
			artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(artDir, 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o600); err != nil {
				return err
			}
			// Simulate another Pod taking over the Hibernaut CR binding before commit.
			cur, gErr := dyn.Resource(hibernautGVR).Namespace("default").Get(execCtx, "col-race-job", metav1.GetOptions{})
			if gErr != nil {
				return gErr
			}
			_ = unstructured.SetNestedField(cur.Object, "col-race-pod-b", "status", "activePod")
			_ = unstructured.SetNestedField(cur.Object, "uid-race-b", "status", "activePodUID")
			_ = unstructured.SetNestedField(cur.Object, "Running", "status", "phase")
			_, uErr := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(execCtx, cur, metav1.UpdateOptions{})
			return uErr
		}

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-race-1", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-race-1",
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		agent.capturePodOnce(ctx, podA, "SimulatedPreemption")

		if capturedID == "" {
			t.Fatal("expected checkpointExecutorFn to run before mid-capture ownership takeover")
		}
		if gcsState.hasSnapshotIndex("collision-race-bkt", capturedID, "trainer") {
			t.Fatalf("expected colliding pod NOT to commit gcs-index.json for %s", capturedID)
		}
		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "col-race-job", metav1.GetOptions{})
		gotUID, _, _ := unstructured.NestedString(afterSM.Object, "status", "activePodUID")
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		if gotUID != "uid-race-b" || gotLast != "" {
			t.Fatalf("expected owner pod-b status preserved without commit, got activePodUID=%q lastSnapshotID=%q", gotUID, gotLast)
		}
		evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonWorkloadKeyCollision)
		if len(evs) == 0 {
			t.Fatalf("expected Warning Event %q on mid-capture collision", workload.EventReasonWorkloadKeyCollision)
		}
		// Pre-commit collision refusal must disown and delete podA when intent.disownPod is true.
		if _, pErr := cs.CoreV1().Pods("default").Get(ctx, podA.Name, metav1.GetOptions{}); !apierrors.IsNotFound(pErr) {
			t.Fatalf("expected colliding podA to be disowned and deleted on pre-commit refusal, got err=%v", pErr)
		}
	})

	t.Run("stale_activePod_binding_allows_replacement_pod_capture_and_rebinds", func(t *testing.T) {
		now := metav1.Now()
		for _, tc := range []struct {
			name     string
			phase    string
			stalePod *corev1.Pod
		}{
			{
				name:     "not_found_in_Running",
				phase:    "Running",
				stalePod: nil,
			},
			{
				name:  "pod_failed_in_Resumed",
				phase: "Resumed",
				stalePod: func() *corev1.Pod {
					p := makeSafetyTestPod("stale-pod-old", "uid-old", "node-stale-1", "stale-job", "uid-stale-job")
					p.Status.Phase = corev1.PodFailed
					return p
				}(),
			},
			{
				name:  "deleting_in_ColdRestart",
				phase: "Running (ColdRestart)",
				stalePod: func() *corev1.Pod {
					p := makeSafetyTestPod("stale-pod-old", "uid-old", "node-stale-1", "stale-job", "uid-stale-job")
					p.DeletionTimestamp = &now
					return p
				}(),
			},
			{
				name:  "disowned_old_pod",
				phase: "Running",
				stalePod: func() *corev1.Pod {
					p := makeSafetyTestPod("stale-pod-old", "uid-old", "node-stale-1", "stale-job", "uid-stale-job")
					p.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
					return p
				}(),
			},
			{
				name:  "uid_mismatch_recreated_same_name",
				phase: "Running",
				stalePod: func() *corev1.Pod {
					return makeSafetyTestPod("stale-pod-old", "uid-different", "node-stale-1", "stale-job", "uid-stale-job")
				}(),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gcsClient, gcsState := newFakeAgentGCS(t, "stale-rebind-bkt", "hibernaut")
				basePath := t.TempDir()
				job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "stale-job", Namespace: "default", UID: "uid-stale-job"}}
				replacementPod := makeSafetyTestPod("stale-pod-new", "uid-new", "node-stale-2", "stale-job", "uid-stale-job")
				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "stale-job", "namespace": "default"},
						"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "stale-job", "logicalKey": "default/stale-job"},
						"status": map[string]interface{}{
							"phase":        tc.phase,
							"activePod":    "stale-pod-old",
							"activePodUID": "uid-old",
						},
					},
				}
				objs := []k8sruntime.Object{job, replacementPod}
				if tc.stalePod != nil {
					objs = append(objs, tc.stalePod)
				}
				cs := k8sfake.NewSimpleClientset(objs...)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)

				origExec := checkpointExecutorFn
				t.Cleanup(func() { checkpointExecutorFn = origExec })
				var capturedUID string
				checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
					closeMockPageServerFileForTest(req.PageServerFile)
					capturedUID = req.ContentUID
					artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
					if err != nil {
						return err
					}
					if err := os.MkdirAll(artDir, 0o755); err != nil {
						return err
					}
					if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
						return err
					}
					return os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o600)
				}

				agent := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: "node-stale-2", Storage: types.StorageSpec{BasePath: basePath}},
					nodeName:  "node-stale-2",
					clientset: cs,
					dynClient: dyn,
					gcsClient: gcsClient,
					log:       logr.Discard(),
				}
				agent.capturePodOnce(ctx, replacementPod, "SimulatedPreemption")

				if capturedUID == "" || !gcsState.hasSnapshotIndex("stale-rebind-bkt", capturedUID, "trainer") {
					t.Fatalf("expected stale activePod binding (%s) to allow capture and commit, capturedUID=%q", tc.name, capturedUID)
				}
				afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "stale-job", metav1.GetOptions{})
				gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
				if gotLast != capturedUID {
					t.Fatalf("expected CR lastSnapshotID=%q after rebinding stale activePod, got %q", capturedUID, gotLast)
				}
				evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonWorkloadKeyCollision)
				if len(evs) != 0 {
					t.Fatalf("expected 0 WorkloadKeyCollision events for stale binding, got %d", len(evs))
				}
			})
		}
	})

	t.Run("pre_commit_collision_clears_own_inProgressSnapshotID_when_unbound", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "collision-clear-bkt", "hibernaut")
		basePath := t.TempDir()
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "col-clear-job", Namespace: "default", UID: "uid-col-clear-job"}}
		podA := makeSafetyTestPod("col-clear-pod", "uid-clear-a", "node-clear-1", "col-clear-job", "uid-col-clear-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "col-clear-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "col-clear-job", "logicalKey": "default/col-clear-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    podA.Name,
					"activePodUID": string(podA.UID),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, podA)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)

		origExec := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origExec })
		checkpointExecutorFn = func(execCtx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(artDir, 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o600); err != nil {
				return err
			}
			cur, gErr := dyn.Resource(hibernautGVR).Namespace("default").Get(execCtx, "col-clear-job", metav1.GetOptions{})
			if gErr != nil {
				return gErr
			}
			_ = unstructured.SetNestedField(cur.Object, true, "status", "collision")
			_ = unstructured.SetNestedField(cur.Object, "", "status", "activePod")
			_ = unstructured.SetNestedField(cur.Object, "", "status", "activePodUID")
			_ = unstructured.SetNestedField(cur.Object, req.ContentUID, "status", "inProgressSnapshotID")
			_, uErr := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(execCtx, cur, metav1.UpdateOptions{})
			return uErr
		}

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-clear-1", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-clear-1",
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		agent.capturePodOnce(ctx, podA, "SimulatedPreemption")

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "col-clear-job", metav1.GetOptions{})
		gotInProg, _, _ := unstructured.NestedString(afterSM.Object, "status", "inProgressSnapshotID")
		gotCol, _, _ := unstructured.NestedBool(afterSM.Object, "status", "collision")
		if gotInProg != "" || !gotCol {
			t.Fatalf("expected CAS clear of own inProgressSnapshotID while preserving collision=true, got inProg=%q collision=%v", gotInProg, gotCol)
		}
	})

	t.Run("collision_flag_with_unbound_active_pod_refuses_capture", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"status": map[string]interface{}{
					"phase":         "Running",
					"collision":     true,
					"collisionPods": []interface{}{"pod-x", "pod-y"},
				},
			},
		}
		pod := makeSafetyTestPod("pod-x", "uid-x", "node-1", "job-x", "uid-job-x")
		if collided, _ := checkActiveMigrationBindingCollision(sm, pod); !collided {
			t.Fatal("expected collision=true with empty activePod/activePodUID to refuse capture")
		}
	})

	t.Run("matching_activePodUID_proceeds_cleanly", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    "pod-match",
					"activePodUID": "uid-match",
				},
			},
		}
		pod := makeSafetyTestPod("pod-match", "uid-match", "node-1", "job-match", "uid-job-match")
		if collided, detail := checkActiveMigrationBindingCollision(sm, pod); collided {
			t.Fatalf("expected matching pod UID not to collide, got %q", detail)
		}
	})
}

func TestAgentRDMAUnsupportedPreCheckpointFDScanner(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	makeFakeProcTree := func(t *testing.T, rootPID int, childPID int, rootFDs, childFDs map[string]string) string {
		t.Helper()
		procRoot := t.TempDir()
		rootDir := filepath.Join(procRoot, strconv.Itoa(rootPID))
		if err := os.MkdirAll(filepath.Join(rootDir, "fd"), 0o755); err != nil {
			t.Fatal(err)
		}
		for fd, target := range rootFDs {
			if err := os.Symlink(target, filepath.Join(rootDir, "fd", fd)); err != nil {
				t.Fatal(err)
			}
		}
		if childPID > 0 {
			taskDir := filepath.Join(rootDir, "task", strconv.Itoa(rootPID))
			if err := os.MkdirAll(taskDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(taskDir, "children"), []byte(strconv.Itoa(childPID)+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			childDir := filepath.Join(procRoot, strconv.Itoa(childPID))
			if err := os.MkdirAll(filepath.Join(childDir, "fd"), 0o755); err != nil {
				t.Fatal(err)
			}
			for fd, target := range childFDs {
				if err := os.Symlink(target, filepath.Join(childDir, "fd", fd)); err != nil {
					t.Fatal(err)
				}
			}
		}
		return procRoot
	}

	t.Run("detects_uverbs_and_rdma_cm_in_descendant_process_and_refuses_capture", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target string
		}{
			{name: "uverbs0", target: "/dev/infiniband/uverbs0"},
			{name: "uverbs_deleted", target: "/dev/infiniband/uverbs3 (deleted)"},
			{name: "rdma_cm", target: "/dev/infiniband/rdma_cm"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				origProc := agentProcRootPath
				origExec := checkpointExecutorFn
				t.Cleanup(func() {
					agentProcRootPath = origProc
					checkpointExecutorFn = origExec
				})
				agentProcRootPath = makeFakeProcTree(t, 4100, 4101,
					map[string]string{"0": "/dev/null", "3": "/dev/nvidia0"},
					map[string]string{"4": "/dev/nvidiactl", "8": tc.target},
				)
				var execCalled atomic.Bool
				checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.CheckpointRequest, _ *types.AgentConfig) error {
					execCalled.Store(true)
					return nil
				}

				job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "rdma-job", Namespace: "default", UID: "uid-rdma-job"}}
				pod := makeSafetyTestPod("rdma-pod-1", "uid-rdma-pod-1", "node-h200-1", "rdma-job", "uid-rdma-job")
				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "rdma-job", "namespace": "default"},
						"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "rdma-job", "logicalKey": "default/rdma-job"},
						"status": map[string]interface{}{
							"phase":        "Running",
							"activePod":    pod.Name,
							"activePodUID": string(pod.UID),
						},
					},
				}
				cs := k8sfake.NewSimpleClientset(job, pod)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
				agent := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: "node-h200-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:  "node-h200-1",
					rt:        &fakeTestRuntime{pid: 4100},
					clientset: cs,
					dynClient: dyn,
					log:       logr.Discard(),
				}

				agent.capturePodOnce(ctx, pod, "SimulatedPreemption")

				if execCalled.Load() {
					t.Fatalf("expected CRIU checkpoint NOT to run when descendant holds %s", tc.target)
				}
				afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "rdma-job", metav1.GetOptions{})
				gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
				gotInProg, _, _ := unstructured.NestedString(afterSM.Object, "status", "inProgressSnapshotID")
				if gotPhase != "Running" || gotInProg != "" {
					t.Fatalf("expected Hibernaut CR left unstuck (phase=Running, inProgressSnapshotID=\"\"), got phase=%q inProg=%q", gotPhase, gotInProg)
				}
				livePod, gErr := cs.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
				if gErr != nil || len(livePod.OwnerReferences) == 0 {
					t.Fatalf("expected Pod not deleted or disowned on RDMA refusal, err=%v owners=%d", gErr, len(livePod.OwnerReferences))
				}
				evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonRDMAUnsupported)
				if len(evs) == 0 || evs[0].Type != corev1.EventTypeWarning {
					t.Fatalf("expected Warning Event %q, got %+v", workload.EventReasonRDMAUnsupported, evs)
				}
				if !strings.Contains(evs[0].Message, tc.target) {
					t.Fatalf("expected RDMA event message to mention %q, got %q", tc.target, evs[0].Message)
				}
			})
		}
	})

	t.Run("non_rdma_gpu_pod_proceeds_cleanly_without_RDMAUnsupported", func(t *testing.T) {
		origProc := agentProcRootPath
		origExec := checkpointExecutorFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			checkpointExecutorFn = origExec
		})
		agentProcRootPath = makeFakeProcTree(t, 4200, 4201,
			map[string]string{"0": "/dev/null", "3": "/dev/nvidia0", "4": "/dev/nvidiactl"},
			map[string]string{"5": "/dev/nvidia-uvm", "6": "socket:[12345]"},
		)
		basePath := t.TempDir()
		var execCalled atomic.Bool
		var capturedUID string
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			execCalled.Store(true)
			capturedUID = req.ContentUID
			artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(artDir, 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o600)
		}

		gcsClient, gcsState := newFakeAgentGCS(t, "non-rdma-bkt", "hibernaut")
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gpu-only-job", Namespace: "default", UID: "uid-gpu-only-job"}}
		pod := makeSafetyTestPod("gpu-only-pod", "uid-gpu-only-pod", "node-h200-2", "gpu-only-job", "uid-gpu-only-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "gpu-only-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "gpu-only-job", "logicalKey": "default/gpu-only-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"activePod":    pod.Name,
					"activePodUID": string(pod.UID),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-h200-2", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-h200-2",
			rt:        &fakeTestRuntime{pid: 4200},
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.capturePodOnce(ctx, pod, "SimulatedPreemption")

		if !execCalled.Load() {
			t.Fatal("expected non-RDMA GPU pod to proceed to checkpointExecutorFn")
		}
		if capturedUID == "" || !gcsState.hasSnapshotIndex("non-rdma-bkt", capturedUID, "trainer") {
			t.Fatalf("expected non-RDMA GPU pod to commit snapshot cleanly, capturedUID=%q", capturedUID)
		}
		evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonRDMAUnsupported)
		if len(evs) != 0 {
			t.Fatalf("expected 0 RDMAUnsupported events for non-RDMA GPU pod, got %d", len(evs))
		}
	})

	t.Run("expired_deadline_fails_open_without_blocking_capture", func(t *testing.T) {
		procRoot := makeFakeProcTree(t, 4300, 4301,
			map[string]string{"0": "/dev/null"},
			map[string]string{"8": "/dev/infiniband/uverbs0"},
		)
		hasRDMA, _, _, _ := scanProcessTreeRDMAFDsAtWithDeadline(procRoot, 4300, time.Now().Add(-time.Millisecond))
		if hasRDMA {
			t.Fatal("expected RDMA FD scanner to fail open when deadline is already expired")
		}
	})
}

func TestHostGPURestoreFaultClassificationAndAttemptExemption(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	origSleep := restoreBackoffSleepFn
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

	t.Run("CUDA_ERROR_NOT_SUPPORTED_and_Xid_79_promote_hard_avoid_without_charging_restoreAttempts", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			err  error
			node string
		}{
			{name: "cuda_not_supported", err: fmt.Errorf("restore failed: cuda-checkpoint returned CUDA_ERROR_NOT_SUPPORTED"), node: "node-dead-gpu-1"},
			{
				name: "wrapped_host_cuda_not_supported_across_cgroup_kill_exit_137",
				err:  fmt.Errorf("restore failed after 1.45s: nsrestore failed: CUDA restore failed: cuda-checkpoint-helper [--action restore --pid 14607 --device-map GPU-src=GPU-dst] failed for pid 14607 after 2ms: exit status 1 (output: CUDA_ERROR_NOT_SUPPORTED: operation not supported) (nsrestore exited with status 137 without reporting a cause)"),
				node: "node-dead-gpu-exit137",
			},
			{name: "xid_79", err: fmt.Errorf("restore failed: NVRM Xid 79: GPU has fallen off the bus"), node: "node-dead-gpu-2"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Setenv("HIBERNAUT_HOST_FAULT_NODE_AVOID_TTL", "20m")
				job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gpu-fault-job", Namespace: "default", UID: "uid-gpu-fault-job"}}
				pod := makeSafetyTestPod("gpu-fault-pod", "uid-gpu-fault-pod", tc.node, "gpu-fault-job", "uid-gpu-fault-job")
				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "gpu-fault-job", "namespace": "default"},
						"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "gpu-fault-job", "logicalKey": "default/gpu-fault-job"},
						"status": map[string]interface{}{
							"phase":                "Restoring",
							"lastSnapshotID":       "snap-healthy-1",
							"restoreAttempts":      int64(0),
							"restoreInterruptions": int64(0),
						},
					},
				}
				cs := k8sfake.NewSimpleClientset(job, pod)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
				agent := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: tc.node, Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:  tc.node,
					clientset: cs,
					dynClient: dyn,
					log:       logr.Discard(),
				}

				agent.handleRestoreAttemptFailure(ctx, pod, "cid-1", "snap-healthy-1", "trainer", "150ms", tc.err, false, false, true)

				afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "gpu-fault-job", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
				gotAttempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
				gotInterrupts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
				gotReason, _, _ := unstructured.NestedString(afterSM.Object, "status", "failureReason")
				gotMsg, _, _ := unstructured.NestedString(afterSM.Object, "status", "message")
				rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")

				if gotPhase != "Migrating" {
					t.Fatalf("expected phase=Migrating, got %q", gotPhase)
				}
				if gotAttempts != 0 {
					t.Fatalf("expected fatal host-GPU fault NOT to charge restoreAttempts (want 0, got %d)", gotAttempts)
				}
				if gotInterrupts != 1 {
					t.Fatalf("expected restoreInterruptions=1, got %d", gotInterrupts)
				}
				if gotReason != workload.FailureReasonHostGPURestoreFault {
					t.Fatalf("expected failureReason=%q, got %q", workload.FailureReasonHostGPURestoreFault, gotReason)
				}
				if !workload.IsHostGPURestoreFaultMessage(gotMsg) {
					t.Fatalf("expected raw fault signature preserved in status.message, got %q", gotMsg)
				}
				activeFaultNodes := workload.ActiveHostFaultRestoreNodeNames(rawFaults, time.Now().UTC())
				if len(activeFaultNodes) != 1 || activeFaultNodes[0] != tc.node {
					t.Fatalf("expected active hostFaultRestoreNodes=[%s], got %v (raw=%v)", tc.node, activeFaultNodes, rawFaults)
				}
			})
		}
	})

	t.Run("host_gpu_fault_exceeding_exemption_cap_charges_restoreAttempts", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cap-job", Namespace: "default", UID: "uid-gpu-cap-job"}}
		pod := makeSafetyTestPod("gpu-cap-pod", "uid-gpu-cap-pod", "node-bad-7", "gpu-cap-job", "uid-gpu-cap-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "gpu-cap-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "gpu-cap-job", "logicalKey": "default/gpu-cap-job"},
				"status": map[string]interface{}{
					"phase":                "Restoring",
					"lastSnapshotID":       "snap-cap-1",
					"restoreAttempts":      int64(0),
					"restoreInterruptions": int64(maxPreemptionRestoreInterruptions),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-bad-7", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-bad-7",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "cid-7", "snap-cap-1", "trainer", "100ms", errors.New("CUDA_ERROR_NOT_SUPPORTED"), false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "gpu-cap-job", metav1.GetOptions{})
		gotAttempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")
		if gotAttempts != 1 {
			t.Fatalf("expected 7th host-GPU fault beyond cap to charge restoreAttempts=1, got %d", gotAttempts)
		}
		if nodes := workload.ActiveHostFaultRestoreNodeNames(rawFaults, time.Now().UTC()); len(nodes) != 1 || nodes[0] != "node-bad-7" {
			t.Fatalf("expected node-bad-7 in hostFaultRestoreNodes, got %v", nodes)
		}
	})

	t.Run("repeat_same_node_non_gpu_failure_charges_attempts_and_promotes_to_hostFaultRestoreNodes", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "repeat-node-job", Namespace: "default", UID: "uid-repeat-node-job"}}
		pod1 := makeSafetyTestPod("repeat-pod-1", "uid-repeat-1", "node-flaky-a", "repeat-node-job", "uid-repeat-node-job")
		pod2 := makeSafetyTestPod("repeat-pod-2", "uid-repeat-2", "node-flaky-a", "repeat-node-job", "uid-repeat-node-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "repeat-node-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "repeat-node-job", "logicalKey": "default/repeat-node-job"},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  "snap-repeat-1",
					"restoreAttempts": int64(0),
				},
			},
		}
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "3")
		cs := k8sfake.NewSimpleClientset(job, pod1, pod2)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-flaky-a", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-flaky-a",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		// First generic failure: soft-avoid only, charges attempt 1, does not populate hostFaultRestoreNodes.
		agent.handleRestoreAttemptFailure(ctx, pod1, "cid-1", "snap-repeat-1", "trainer", "100ms", errors.New("criu restore exited 1"), false, false, true)
		sm1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "repeat-node-job", metav1.GetOptions{})
		att1, _, _ := unstructured.NestedInt64(sm1.Object, "status", "restoreAttempts")
		rawFaults1, _, _ := unstructured.NestedSlice(sm1.Object, "status", "hostFaultRestoreNodes")
		if att1 != 1 || len(rawFaults1) != 0 {
			t.Fatalf("after 1st generic failure: want attempts=1 hostFaultRestoreNodes=[], got attempts=%d faults=%v", att1, rawFaults1)
		}

		// Second generic failure on the same node: charges attempt 2 AND promotes node-flaky-a to hostFaultRestoreNodes.
		agent.handleRestoreAttemptFailure(ctx, pod2, "cid-2", "snap-repeat-1", "trainer", "100ms", errors.New("criu restore exited 1 again"), false, false, true)
		sm2, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "repeat-node-job", metav1.GetOptions{})
		att2, _, _ := unstructured.NestedInt64(sm2.Object, "status", "restoreAttempts")
		rawFaults2, _, _ := unstructured.NestedSlice(sm2.Object, "status", "hostFaultRestoreNodes")
		reason2, _, _ := unstructured.NestedString(sm2.Object, "status", "failureReason")
		if att2 != 2 {
			t.Fatalf("after 2nd generic failure on same node: want attempts=2, got %d", att2)
		}
		if reason2 != workload.FailureReasonRepeatSameNodeRestoreFailure {
			t.Fatalf("expected failureReason=%q, got %q", workload.FailureReasonRepeatSameNodeRestoreFailure, reason2)
		}
		parsed := workload.ParseHostFaultRestoreNodes(rawFaults2)
		if len(parsed) != 1 || parsed[0].Node != "node-flaky-a" || parsed[0].Reason != workload.FailureReasonRepeatSameNodeRestoreFailure {
			t.Fatalf("expected hostFaultRestoreNodes=[{node:node-flaky-a, reason:%s}], got %+v", workload.FailureReasonRepeatSameNodeRestoreFailure, parsed)
		}
	})

	t.Run("post_restore_crash_with_cuda_error_message_does_not_exempt_restoreAttempts", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "postcrash-job", Namespace: "default", UID: "uid-postcrash-job"}}
		pod := makeSafetyTestPod("postcrash-pod", "uid-postcrash-pod", "node-postcrash", "postcrash-job", "uid-postcrash-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "postcrash-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "postcrash-job", "logicalKey": "default/postcrash-job"},
				"status": map[string]interface{}{
					"phase":           "Resumed",
					"activePod":       pod.Name,
					"activePodUID":    string(pod.UID),
					"lastSnapshotID":  "snap-postcrash-1",
					"restoreAttempts": int64(0),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-postcrash", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-postcrash",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "cid-pc", "snap-postcrash-1", "trainer", "2s", errors.New("CUDA_ERROR_NOT_SUPPORTED"), true, false, true)
		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "postcrash-job", metav1.GetOptions{})
		att, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")
		if att != 1 || len(rawFaults) != 0 {
			t.Fatalf("expected post-restore crash to charge restoreAttempts=1 and leave hostFaultRestoreNodes empty, got att=%d faults=%v", att, rawFaults)
		}
	})

	t.Run("unsupported_driver_error_classified_as_incompatible_before_host_gpu_fault", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "driver-incompat-job", Namespace: "default", UID: "uid-driver-incompat-job"}}
		pod := makeSafetyTestPod("driver-incompat-pod", "uid-driver-incompat-pod", "node-r535", "driver-incompat-job", "uid-driver-incompat-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "driver-incompat-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "driver-incompat-job", "logicalKey": "default/driver-incompat-job"},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  "snap-driver-1",
					"restoreAttempts": int64(0),
					"failureReason":   workload.FailureReasonHostGPURestoreFault,
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-r535", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-r535",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "cid-drv", "snap-driver-1", "trainer", "100ms",
			errors.New("driver does not support CUDA checkpointing: CUDA_ERROR_NOT_SUPPORTED"), false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "driver-incompat-job", metav1.GetOptions{})
		att, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		incompatNodes, _, _ := unstructured.NestedStringSlice(afterSM.Object, "status", "incompatibleRestoreNodes")
		rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")
		gotReason, _, _ := unstructured.NestedString(afterSM.Object, "status", "failureReason")
		if att != 1 {
			t.Fatalf("expected unsupported-driver error to charge restoreAttempts=1, got %d", att)
		}
		if len(incompatNodes) != 1 || incompatNodes[0] != "node-r535" {
			t.Fatalf("expected node-r535 in incompatibleRestoreNodes, got %v", incompatNodes)
		}
		if len(rawFaults) != 0 {
			t.Fatalf("expected unsupported-driver error NOT to populate hostFaultRestoreNodes, got %v", rawFaults)
		}
		if gotReason != "" {
			t.Fatalf("expected non-host-fault retry to clear stale failureReason, got %q", gotReason)
		}
	})

	t.Run("distinct_host_fault_node_exemption_cap_charges_on_third_distinct_node", func(t *testing.T) {
		futureExp := time.Now().UTC().Add(15 * time.Minute).Format(time.RFC3339)
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "distinct-cap-job", Namespace: "default", UID: "uid-distinct-cap-job"}}
		pod := makeSafetyTestPod("distinct-cap-pod", "uid-distinct-cap-pod", "node-bad-3", "distinct-cap-job", "uid-distinct-cap-job")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "distinct-cap-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "distinct-cap-job", "logicalKey": "default/distinct-cap-job"},
				"status": map[string]interface{}{
					"phase":                "Restoring",
					"lastSnapshotID":       "snap-dist-1",
					"restoreAttempts":      int64(0),
					"restoreInterruptions": int64(2),
					"hostFaultRestoreNodes": []interface{}{
						map[string]interface{}{"node": "node-bad-1", "reason": workload.FailureReasonHostGPURestoreFault, "expiresAt": futureExp},
						map[string]interface{}{"node": "node-bad-2", "reason": workload.FailureReasonHostGPURestoreFault, "expiresAt": futureExp},
					},
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-bad-3", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-bad-3",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "cid-d3", "snap-dist-1", "trainer", "100ms",
			errors.New("restore failed: CUDA_ERROR_NOT_SUPPORTED"), false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "distinct-cap-job", metav1.GetOptions{})
		att, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")
		if att != 1 {
			t.Fatalf("expected 3rd distinct host-fault node to charge restoreAttempts=1, got %d", att)
		}
		active := workload.ActiveHostFaultRestoreNodeNames(rawFaults, time.Now().UTC())
		if len(active) != 3 {
			t.Fatalf("expected all 3 distinct faulty nodes recorded in hostFaultRestoreNodes, got %v", active)
		}
	})

	t.Run("controllerless_pod_host_gpu_fault_falls_through_and_unlatches", func(t *testing.T) {
		standalonePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "standalone-gpu-pod",
				Namespace: "default",
				UID:       "uid-standalone-gpu",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":    "true",
					workload.AnnotationWorkloadKey: "standalone-gpu-key",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:      "node-dead-standalone",
				RestartPolicy: corev1.RestartPolicyOnFailure,
				Containers:    []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		target, ok := resolvePodMigrationTarget(standalonePod)
		if !ok {
			t.Fatal("failed to resolve standalone pod migration target")
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Pod", "workloadName": standalonePod.Name, "logicalKey": target.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  "snap-standalone-1",
					"restoreAttempts": int64(0),
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(standalonePod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-dead-standalone", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:           "node-dead-standalone",
			clientset:          cs,
			dynClient:          dyn,
			restoredPods:       map[string]bool{string(standalonePod.UID): true},
			unlatchRestorePods: make(map[string]bool),
			log:                logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, standalonePod, "cid-sa", "snap-standalone-1", "trainer", "100ms",
			errors.New("restore failed: CUDA_ERROR_NOT_SUPPORTED"), false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		att, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		rawFaults, _, _ := unstructured.NestedSlice(afterSM.Object, "status", "hostFaultRestoreNodes")
		if att != 1 {
			t.Fatalf("expected controllerless pod host-GPU fault to charge restoreAttempts=1 instead of zero-charge wedging, got %d", att)
		}
		if active := workload.ActiveHostFaultRestoreNodeNames(rawFaults, time.Now().UTC()); len(active) != 1 || active[0] != "node-dead-standalone" {
			t.Fatalf("expected node-dead-standalone recorded in hostFaultRestoreNodes, got %v", active)
		}
		agent.mu.Lock()
		unlatched := agent.unlatchRestorePods[string(standalonePod.UID)]
		agent.mu.Unlock()
		if !unlatched {
			t.Fatal("expected controllerless pod to request restore unlatch on fall-through retry")
		}
	})

	t.Run("cold_restart_clears_stale_failureReason", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "1")
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "cold-clear-job", Namespace: "default", UID: "uid-cold-clear-job"}}
		pod := makeSafetyTestPod("cold-clear-pod", "uid-cold-clear-pod", "node-cold-1", "cold-clear-job", "uid-cold-clear-job")
		pod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "cold-clear-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "cold-clear-job", "logicalKey": "default/cold-clear-job"},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  "snap-cold-1",
					"restoreAttempts": int64(0),
					"failureReason":   workload.FailureReasonHostGPURestoreFault,
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, pod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-cold-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-cold-1",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "cid-cold", "snap-cold-1", "trainer", "100ms",
			errors.New("generic restore failure"), false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "cold-clear-job", metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotReason, _, _ := unstructured.NestedString(afterSM.Object, "status", "failureReason")
		if gotPhase != "Migrating (ColdRestart)" {
			t.Fatalf("expected phase=Migrating (ColdRestart), got %q", gotPhase)
		}
		if gotReason != "" {
			t.Fatalf("expected ColdRestart to clear stale failureReason, got %q", gotReason)
		}
	})

	t.Run("restore_success_prunes_expired_and_self_but_retains_other_unexpired_faulty_nodes", func(t *testing.T) {
		now := time.Now().UTC()
		raw := []interface{}{
			map[string]interface{}{"node": "node-expired", "reason": workload.FailureReasonHostGPURestoreFault, "expiresAt": now.Add(-5 * time.Minute).Format(time.RFC3339)},
			map[string]interface{}{"node": "node-healthy-self", "reason": workload.FailureReasonHostGPURestoreFault, "expiresAt": now.Add(10 * time.Minute).Format(time.RFC3339)},
			map[string]interface{}{"node": "node-still-broken", "reason": workload.FailureReasonHostGPURestoreFault, "expiresAt": now.Add(12 * time.Minute).Format(time.RFC3339)},
		}
		pruned := pruneHostFaultRestoreNodesOnSuccess(raw, "node-healthy-self", now)
		parsed := workload.ParseHostFaultRestoreNodes(pruned)
		if len(parsed) != 1 || parsed[0].Node != "node-still-broken" {
			t.Fatalf("expected only node-still-broken retained after restore success on node-healthy-self, got %+v", parsed)
		}
	})
}

func TestZeroGPUCrossVendorE2CPUFeaturesFallbackAndKernelSkew(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	origSleep := restoreBackoffSleepFn
	origArch := hostCPUArchFn
	origFeats := readHostCPUFeaturesFn
	t.Cleanup(func() {
		restoreBackoffSleepFn = origSleep
		hostCPUArchFn = origArch
		readHostCPUFeaturesFn = origFeats
	})
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	hostCPUArchFn = func() string { return "amd64" }

	t.Run("e2_intel_to_amd_cpufeatures_mismatch_records_incompatibleRestoreNodes_and_retries_cleanly", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
		// Source snapshot captured on e2 Intel Xeon carrying avx512f + avx512vnni.
		manifest := &types.CheckpointManifest{
			Host: types.HostManifest{
				CPUArch:       "amd64",
				CPUFeatures:   []string{"sse4_2", "avx", "avx2", "fma", "avx512f", "avx512vnni"},
				KernelVersion: "6.8.0-1020-gke",
			},
		}

		// Target attempt 1 lands on heterogeneous e2 AMD EPYC (lacks avx512f / avx512vnni).
		readHostCPUFeaturesFn = func() []string { return []string{"sse4_2", "avx", "avx2", "fma"} }

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "e2-cpu-job", Namespace: "default", UID: "uid-e2-cpu-job"}}
		podOnAMD := makeSafetyTestPod("e2-cpu-job-r1", "uid-r1", "e2-amd-1", job.Name, string(job.UID))
		podOnAMD.Annotations[annRestoreFrom] = "snap-e2-intel-1"
		podOnAMD.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": "snap-e2-intel-1",
					"preemptedNode":  "e2-intel-1",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, podOnAMD)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agentAMD := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "e2-amd-1", HostKernelVersion: "6.8.0-1020-gke", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "e2-amd-1",
			nodeClass: "cpu",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		verifyErr := agentAMD.verifyManifestCompatibility(ctx, podOnAMD, manifest, false)
		if verifyErr == nil {
			t.Fatal("expected verifyManifestCompatibility to reject Intel->AMD e2 CPUFeatures mismatch")
		}
		var incompatErr *compat.IncompatibleError
		if !errors.As(verifyErr, &incompatErr) {
			t.Fatalf("expected *compat.IncompatibleError, got %T: %v", verifyErr, verifyErr)
		}
		if !isIncompatibleOrStuckRestoreError(verifyErr) {
			t.Fatalf("expected isIncompatibleOrStuckRestoreError=true for CPUFeatures mismatch: %v", verifyErr)
		}

		agentAMD.handleRestoreAttemptFailure(ctx, podOnAMD, "cid-r1", "snap-e2-intel-1", "trainer", "15ms", verifyErr, false, false, true)

		afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get hibernaut: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotIncompatNodes, _, _ := unstructured.NestedStringSlice(afterSM.Object, "status", "incompatibleRestoreNodes")
		gotIncompatAccels, _, _ := unstructured.NestedStringSlice(afterSM.Object, "status", "incompatibleAccelerators")
		if gotPhase != "Migrating" {
			t.Fatalf("expected phase=Migrating for bounded retry away from e2-amd-1, got %q", gotPhase)
		}
		if !slices.Contains(gotIncompatNodes, "e2-amd-1") {
			t.Fatalf("expected e2-amd-1 recorded in status.incompatibleRestoreNodes, got %v", gotIncompatNodes)
		}
		if len(gotIncompatAccels) != 0 {
			t.Fatalf("expected empty status.incompatibleAccelerators for CPUFeatures mismatch, got %v", gotIncompatAccels)
		}

		// Target attempt 2 lands on compatible e2-intel-2 -> passes verifyManifestCompatibility cleanly!
		readHostCPUFeaturesFn = func() []string { return []string{"sse4_2", "avx", "avx2", "fma", "avx512f", "avx512vnni"} }
		agentIntel2 := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "e2-intel-2", HostKernelVersion: "6.8.0-1020-gke"},
			nodeName:  "e2-intel-2",
			nodeClass: "cpu",
			log:       logr.Discard(),
		}
		if err := agentIntel2.verifyManifestCompatibility(ctx, podOnAMD, manifest, false); err != nil {
			t.Fatalf("expected retry on e2-intel-2 to pass CPUFeatures check, got: %v", err)
		}
	})

	t.Run("zero_gpu_agent_kernel_skew_ignores_driver_unlabeled_gpu_tpu_and_uses_cpu_wording", func(t *testing.T) {
		makeNode := func(name, kernel string, lbls map[string]string, alloc corev1.ResourceList) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls},
				Status: corev1.NodeStatus{
					NodeInfo:    corev1.NodeSystemInfo{KernelVersion: kernel},
					Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					Allocatable: alloc,
				},
			}
		}
		cpuSkewNode := makeNode("cpu-1", "6.12.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		unlabeledMatch := makeNode("kube-sys-1", "6.8.0-gke", map[string]string{"cloud.google.com/gke-nodepool": "default-pool"}, nil)
		gpuMatch := makeNode("gpu-1", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true", "cloud.google.com/gke-accelerator": "nvidia-l4"}, corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")})
		tpuMatch := makeNode("tpu-1", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true", "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice"}, corev1.ResourceList{"google.com/tpu": resource.MustParse("4")})

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "cpu-skew-job", Namespace: "default", UID: "uid-cpu-skew-job"}}
		cpuPod := makeSafetyTestPod("cpu-skew-pod", "uid-cpu-skew-pod", "cpu-1", job.Name, string(job.UID))
		cpuPod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
		cpuPod.Annotations[annEntrypointContainer] = "true"

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": "snap-cpu-old-kernel",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(cpuSkewNode, unlabeledMatch, gpuMatch, tpuMatch, job, cpuPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                  &types.AgentConfig{NodeName: "cpu-1", HostKernelVersion: "6.12.0-gke", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:             "cpu-1",
			nodeClass:            "cpu",
			cpuAgentNodeSelector: map[string]string{"hibernaut-enabled": "true"},
			clientset:            cs,
			dynClient:            dyn,
			log:                  logr.Discard(),
		}

		// Driver mismatch alone on 0-GPU Pod must return false.
		if agent.isClusterWideKernelOrDriverSkew(ctx, cpuPod, "6.12.0-gke", "570.124.06", "6.12.0-gke", "580.82.07") {
			t.Fatal("expected 0-GPU driver mismatch to return false")
		}
		// Kernel mismatch across all Ready labeled CPU nodes (ignoring unlabeled/GPU/TPU) -> true.
		if !agent.isClusterWideKernelOrDriverSkew(ctx, cpuPod, "6.8.0-gke", "", "6.12.0-gke", "") {
			t.Fatal("expected 0-GPU kernel mismatch across all Ready labeled CPU nodes to return true")
		}

		// handleRestoreAttemptFailure emits CPU-worded message (never "Ready GPU nodes").
		kernelErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
			Check:  compat.CheckKernelVersion,
			Source: "6.8.0-gke",
			Target: "6.12.0-gke",
		}})
		agent.handleRestoreAttemptFailure(ctx, cpuPod, "cid-skew", "snap-cpu-old-kernel", "trainer", "10ms", kernelErr, false, false, true)
		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotMsg, _, _ := unstructured.NestedString(afterSM.Object, "status", "message")
		if gotPhase != "Migrating (ColdRestart)" {
			t.Fatalf("expected immediate ColdRestart on cluster-wide CPU kernel skew, got phase=%q msg=%q", gotPhase, gotMsg)
		}
		if strings.Contains(gotMsg, "GPU") || !strings.Contains(gotMsg, "Ready CPU nodes") {
			t.Fatalf("expected CPU-worded skew message without GPU wording, got %q", gotMsg)
		}
	})
}

type exitStatusTestRuntime struct {
	*fakeTestRuntime
	exited   bool
	exitCode int32
	exitErr  error
	calls    atomic.Int32
}

func (r *exitStatusTestRuntime) ResolveContainerExitStatus(_ context.Context, _ string) (bool, int32, error) {
	r.calls.Add(1)
	return r.exited, r.exitCode, r.exitErr
}

var _ snapshotruntime.ContainerExitStatusRuntime = (*exitStatusTestRuntime)(nil)

func TestCycle1ZeroGPUCPUFeaturesSixNodeExemptionCap(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	origSleep := restoreBackoffSleepFn
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }

	cpuFeatErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check:  compat.CheckCPUFeatureSet,
		Source: "avx512f,avx512vnni",
		Target: "missing avx512f,avx512vnni",
	}})

	t.Run("zero_gpu_exempts_up_to_6_distinct_incompatible_nodes_then_charges_attempt_and_converges_to_ColdRestart", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "1")
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "e2-cap-job", Namespace: "default", UID: "uid-e2-cap-job"}}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": "snap-e2-cap-1",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)

		// Nodes 1..6: restoreAttempts MUST remain 0, restoreInterruptions increments 1..6,
		// and each incompatible node is recorded in status.incompatibleRestoreNodes.
		for i := 1; i <= int(maxPreemptionRestoreInterruptions); i++ {
			nodeName := fmt.Sprintf("e2-amd-%d", i)
			pod := makeSafetyTestPod(fmt.Sprintf("e2-cap-pod-%d", i), fmt.Sprintf("uid-pod-%d", i), nodeName, job.Name, string(job.UID))
			pod.Annotations[annRestoreFrom] = "snap-e2-cap-1"
			pod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
			pod.Annotations[annEntrypointContainer] = "true"
			_, _ = cs.CoreV1().Pods("default").Create(ctx, pod, metav1.CreateOptions{})

			agent := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: nodeName, Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:  nodeName,
				nodeClass: "cpu",
				clientset: cs,
				dynClient: dyn,
				log:       logr.Discard(),
			}
			agent.handleRestoreAttemptFailure(ctx, pod, fmt.Sprintf("cid-%d", i), "snap-e2-cap-1", "trainer", "10ms", cpuFeatErr, false, false, true)

			curSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("step %d get hibernaut: %v", i, err)
			}
			gotPhase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
			gotAttempts, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
			gotInterrupts, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreInterruptions")
			gotIncompat, _, _ := unstructured.NestedStringSlice(curSM.Object, "status", "incompatibleRestoreNodes")
			if gotPhase != "Migrating" || gotAttempts != 0 || gotInterrupts != int64(i) {
				t.Fatalf("step %d (%s): want phase=Migrating attempts=0 interrupts=%d, got phase=%q attempts=%d interrupts=%d",
					i, nodeName, i, gotPhase, gotAttempts, gotInterrupts)
			}
			if !slices.Contains(gotIncompat, nodeName) || len(gotIncompat) != i {
				t.Fatalf("step %d (%s): expected %d incompatible nodes containing %s, got %v", i, nodeName, i, nodeName, gotIncompat)
			}
		}

		// 7th distinct incompatible node exceeds cap (6) -> charges restoreAttempts and converges to ColdRestart.
		pod7 := makeSafetyTestPod("e2-cap-pod-7", "uid-pod-7", "e2-amd-7", job.Name, string(job.UID))
		pod7.Annotations[annRestoreFrom] = "snap-e2-cap-1"
		pod7.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
		pod7.Annotations[annEntrypointContainer] = "true"
		_, _ = cs.CoreV1().Pods("default").Create(ctx, pod7, metav1.CreateOptions{})
		agent7 := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "e2-amd-7", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "e2-amd-7",
			nodeClass: "cpu",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		agent7.handleRestoreAttemptFailure(ctx, pod7, "cid-7", "snap-e2-cap-1", "trainer", "10ms", cpuFeatErr, false, false, true)

		finalSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("step 7 get hibernaut: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(finalSM.Object, "status", "phase")
		gotExhausted, _, _ := unstructured.NestedString(finalSM.Object, "status", "exhaustedSnapshotID")
		if gotPhase != "Migrating (ColdRestart)" || gotExhausted != "snap-e2-cap-1" {
			t.Fatalf("step 7: expected convergence to Migrating (ColdRestart) with exhaustedSnapshotID=snap-e2-cap-1, got phase=%q exhausted=%q",
				gotPhase, gotExhausted)
		}
	})

	t.Run("gpu_pod_cpufeatures_mismatch_is_never_exempt_and_charges_restoreAttempts_immediately", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "gpu-cpufeat-job", Namespace: "default", UID: "uid-gpu-cpufeat-job"}}
		gpuPod := makeSafetyTestPod("gpu-cpufeat-pod-1", "uid-gpu-pod-1", "g2-node-1", job.Name, string(job.UID))
		gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
		}
		gpuPod.Annotations[annRestoreFrom] = "snap-gpu-1"
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": "snap-gpu-1",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, gpuPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "g2-node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "g2-node-1",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		agent.handleRestoreAttemptFailure(ctx, gpuPod, "cid-gpu", "snap-gpu-1", "trainer", "10ms", cpuFeatErr, false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		gotAttempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		gotInterrupts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		if gotAttempts != 1 || gotInterrupts != 0 {
			t.Fatalf("GPU pod accounting must remain unchanged: want attempts=1 interrupts=0, got attempts=%d interrupts=%d",
				gotAttempts, gotInterrupts)
		}
	})

	t.Run("zero_gpu_GateInspect_cpufeatures_mismatch_also_exempt_while_gpu_charges_attempt", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
		inspectErr := compat.NewIncompatibleError(compat.GateInspect, []compat.Mismatch{{
			Check:  compat.CheckCPUFeatureSet,
			Source: "avx512f",
			Target: "missing avx512f",
		}})
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "inspect-cpufeat-job", Namespace: "default", UID: "uid-inspect-cpufeat-job"}}
		cpuPod := makeSafetyTestPod("inspect-cpufeat-pod-1", "uid-inspect-pod-1", "e2-amd-inspect-1", job.Name, string(job.UID))
		cpuPod.Annotations[annRestoreFrom] = "snap-inspect-1"
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job.Name, "logicalKey": "default/" + job.Name},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"lastSnapshotID": "snap-inspect-1",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(job, cpuPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "e2-amd-inspect-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "e2-amd-inspect-1",
			nodeClass: "cpu",
			clientset: cs,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		agent.handleRestoreAttemptFailure(ctx, cpuPod, "cid-inspect", "snap-inspect-1", "trainer", "10ms", inspectErr, false, false, true)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		gotAttempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		gotInterrupts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		gotIncompat, _, _ := unstructured.NestedStringSlice(afterSM.Object, "status", "incompatibleRestoreNodes")
		if gotAttempts != 0 || gotInterrupts != 1 || !slices.Contains(gotIncompat, "e2-amd-inspect-1") {
			t.Fatalf("expected GateInspect 0-GPU CPUFeatures mismatch exempt (attempts=0 interrupts=1 incompat=[e2-amd-inspect-1]), got attempts=%d interrupts=%d incompat=%v",
				gotAttempts, gotInterrupts, gotIncompat)
		}
		gpuPod := cpuPod.DeepCopy()
		gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
		}
		if isZeroGPUCPUFeaturesOnlyPreflightMismatch(gpuPod, inspectErr) {
			t.Fatal("GPU pod must never match isZeroGPUCPUFeaturesOnlyPreflightMismatch under GateInspect")
		}
	})
}

func TestCycle1SentinelENOENTCRIExitZeroConfirmation(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	origSleep := restoreBackoffSleepFn
	origRestoreFn := restoreExecutorFn
	origWriteSentinel := writeControlSentinelFn
	t.Cleanup(func() {
		restoreBackoffSleepFn = origSleep
		restoreExecutorFn = origRestoreFn
		writeControlSentinelFn = origWriteSentinel
	})
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 7100, RestoredPID: 7101}, nil
	}

	runCase := func(t *testing.T, name string, sentinelErr error, exited bool, exitCode int32, exitErr error, wantResumed bool, wantCRICheck bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
			writeControlSentinelFn = func(_ int, file string, _ []byte) error {
				if file == podcontract.RestoreCompleteFile {
					return sentinelErr
				}
				return nil
			}
			jobName := "u2d-" + strings.ToLower(strings.ReplaceAll(name, "_", "-"))
			snapID := "01aa-" + jobName
			job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: k8stypes.UID("uid-" + jobName)}}
			pod := makeSafetyTestPod(jobName+"-0", "uid-"+jobName+"-0", "cpu-node-1", jobName, string(job.UID))
			pod.Annotations[annMigrationName] = jobName
			pod.Annotations[annRestoreFrom] = snapID
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:        "trainer",
				ContainerID: "containerd://ctr-u2d-1",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": jobName, "namespace": "default"},
					"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": jobName, "logicalKey": "default/" + jobName},
					"status": map[string]interface{}{
						"phase":          "Migrating",
						"lastSnapshotID": snapID,
						"snapshotBucket": "test-bkt",
					},
				},
			}
			gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
			seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)

			rt := &exitStatusTestRuntime{
				fakeTestRuntime: &fakeTestRuntime{pid: 7100, nextCID: "containerd://ctr-u2d-1"},
				exited:          exited,
				exitCode:        exitCode,
				exitErr:         exitErr,
			}
			cs := k8sfake.NewSimpleClientset(job, pod)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), listKinds, sm)
			agent := &HibernautAgent{
				cfg: &types.AgentConfig{
					NodeName: "cpu-node-1",
					Storage:  types.StorageSpec{BasePath: t.TempDir()},
					Restore:  types.RestoreSpec{RestoreTimeoutSeconds: 30, SkipCompatCheck: true},
				},
				nodeName:  "cpu-node-1",
				nodeClass: "cpu",
				rt:        rt,
				clientset: cs,
				dynClient: dyn,
				gcsClient: gcsClient,
				log:       logr.Discard(),
			}

			agent.restorePodOnce(ctx, pod, snapID)

			afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get hibernaut: %v", err)
			}
			gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
			gotAttempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
			if wantCRICheck && rt.calls.Load() == 0 {
				t.Fatal("expected ResolveContainerExitStatus to be consulted")
			}
			if !wantCRICheck && rt.calls.Load() != 0 {
				t.Fatalf("expected ResolveContainerExitStatus NOT to be called, got %d calls", rt.calls.Load())
			}
			if wantResumed {
				if gotPhase != "Resumed" || gotAttempts != 0 {
					t.Fatalf("expected clean exit-0 restore success (phase=Resumed, attempts=0), got phase=%q attempts=%d", gotPhase, gotAttempts)
				}
			} else {
				if gotPhase == "Resumed" || gotAttempts == 0 {
					t.Fatalf("expected fail-closed restore failure (phase!=Resumed, attempts>0), got phase=%q attempts=%d", gotPhase, gotAttempts)
				}
			}
		})
	}

	// Positive cases: ENOENT / ESRCH + CRI confirms exited && exitCode == 0 -> restore succeeds.
	runCase(t, "ENOENT_with_CRI_exit_0_succeeds", &os.PathError{Op: "open", Path: "/proc/7100/root/tmp/restore-complete", Err: syscall.ENOENT}, true, 0, nil, true, true)
	runCase(t, "ESRCH_with_CRI_exit_0_succeeds", fmt.Errorf("write sentinel: %w", syscall.ESRCH), true, 0, nil, true, true)

	// Fail-closed negative cases.
	runCase(t, "ENOENT_with_CRI_exit_137_fails_closed", &os.PathError{Op: "open", Path: "/proc/7100/root/tmp/restore-complete", Err: syscall.ENOENT}, true, 137, nil, false, true)
	runCase(t, "ENOENT_with_CRI_still_running_fails_closed", &os.PathError{Op: "open", Path: "/proc/7100/root/tmp/restore-complete", Err: syscall.ENOENT}, false, 0, nil, false, true)
	runCase(t, "ENOENT_with_CRI_error_fails_closed", &os.PathError{Op: "open", Path: "/proc/7100/root/tmp/restore-complete", Err: syscall.ENOENT}, false, 0, errors.New("cri unavailable"), false, true)
	runCase(t, "EACCES_never_treated_as_clean_exit_0", &os.PathError{Op: "open", Path: "/proc/7100/root/tmp/restore-complete", Err: syscall.EACCES}, true, 0, nil, false, false)
}
