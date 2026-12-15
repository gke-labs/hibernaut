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
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makePendingRestoreTestPod(ns, name, uid, jobName, restoreFrom string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       k8stypes.UID("uid-" + uid),
			Labels: map[string]string{
				labelEnabled: "true",
				"job-name":   jobName,
			},
			Annotations: map[string]string{
				annRestoreFrom: restoreFrom,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                k8stypes.UID("uid-job-" + jobName),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

func startCaptureAgentActionServer(t *testing.T) (*httptest.Server, func() []internalauth.AgentActionRequest, chan internalauth.AgentActionRequest) {
	t.Helper()
	var mu sync.Mutex
	var got []internalauth.AgentActionRequest
	ch := make(chan internalauth.AgentActionRequest, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req internalauth.AgentActionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		got = append(got, req)
		mu.Unlock()
		ch <- req
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
	}))
	t.Cleanup(srv.Close)
	snapshot := func() []internalauth.AgentActionRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]internalauth.AgentActionRequest(nil), got...)
	}
	return srv, snapshot, ch
}

func makeRetryProxyAgent(t *testing.T, srvURL string, dyn dynamic.Interface) *HibernautAgent {
	t.Helper()
	tokPath := filepath.Join(t.TempDir(), "sa-token")
	if err := os.WriteFile(tokPath, []byte("test-sa-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &HibernautAgent{
		cfg:                        &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:                   "node-1",
		controllerServiceURL:       srvURL,
		customControllerHTTPClient: &http.Client{Timeout: 5 * time.Second},
		saTokenPath:                tokPath,
		dynClient:                  dyn,
		restoredSnapshotID:         make(map[string]string),
		restoreDoneInFlight:        make(map[string]bool),
		activeRestores:             make(map[string]bool),
		lastRestoreDoneRetry:       make(map[string]time.Time),
		log:                        logr.Discard(),
	}
}

func TestMaybeRetryMarkPodRestoreDone_UsesActualRestoredSnapshotIDAndNeverStripsPending(t *testing.T) {
	ctx := context.Background()
	snapAbandoned := workload.FormatShardedSnapshotID("abandoned-n", time.Unix(1796004100, 0))
	snapActualNMinus1 := workload.FormatShardedSnapshotID("actual-prev", time.Unix(1796004000, 0))

	// 1. In-memory restoredSnapshotID[uid] takes precedence over pending:<abandoned-N> annotation.
	t.Run("uses_in_memory_restoredSnapshotID_after_rollback", func(t *testing.T) {
		srv, _, reqCh := startCaptureAgentActionServer(t)
		agent := makeRetryProxyAgent(t, srv.URL, nil)
		pod := makePendingRestoreTestPod("ml", "pod-rb", "rb1", "job-rb", pendingRestorePrefix+snapAbandoned)
		agent.restoredSnapshotID[string(pod.UID)] = snapActualNMinus1

		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		select {
		case req := <-reqCh:
			if req.Action != internalauth.ActionMarkPodRestoreDone {
				t.Fatalf("unexpected action %q", req.Action)
			}
			if req.SnapshotID != snapActualNMinus1 {
				t.Fatalf("expected retry SnapshotID=%q (actual N-1), got %q", snapActualNMinus1, req.SnapshotID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for markPodRestoreDone retry")
		}
	})

	// 2. After agent restart (empty in-memory map), recovers true restored_from from /snapshot-control/pod-info.json.
	t.Run("recovers_from_pod_info_json_on_agent_restart", func(t *testing.T) {
		tmpKubelet := t.TempDir()
		origDir := hostKubeletPodsDir
		origAlt := altHostKubeletPodsDir
		hostKubeletPodsDir = tmpKubelet
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origDir
			altHostKubeletPodsDir = origAlt
		})

		pod := makePendingRestoreTestPod("ml", "pod-restart", "rs1", "job-rs", pendingRestorePrefix+snapAbandoned)
		target, ok := resolvePodMigrationTarget(pod)
		if !ok {
			t.Fatal("failed to resolve pod migration target")
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "job-rs"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapActualNMinus1,
					"snapshotBucket": "bkt-1",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			sm,
		)
		srv, _, reqCh := startCaptureAgentActionServer(t)
		agent := makeRetryProxyAgent(t, srv.URL, dyn)
		infoDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		if err := os.MkdirAll(infoDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(infoDir, "pod-info.json"), []byte(`{"restored_from":"`+snapActualNMinus1+`"}`), 0o644); err != nil {
			t.Fatal(err)
		}

		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		select {
		case req := <-reqCh:
			if req.SnapshotID != snapActualNMinus1 {
				t.Fatalf("expected SnapshotID recovered from pod-info.json=%q, got %q", snapActualNMinus1, req.SnapshotID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for restarted-agent markPodRestoreDone retry")
		}
	})

	// 2b. Rejects tampered/unverified pod-info.json IDs, stops retrying on 403, and drops cached ID on snapshot_scope.
	t.Run("rejects_mismatched_pod_info_and_403_snapshot_scope", func(t *testing.T) {
		tmpKubelet := t.TempDir()
		origDir := hostKubeletPodsDir
		origAlt := altHostKubeletPodsDir
		hostKubeletPodsDir = tmpKubelet
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origDir
			altHostKubeletPodsDir = origAlt
		})
		snapForeign := workload.FormatShardedSnapshotID("foreign-snap", time.Unix(1796003900, 0))
		pod := makePendingRestoreTestPod("ml", "pod-tamper", "tm1", "job-tm", pendingRestorePrefix+snapAbandoned)
		infoDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		if err := os.MkdirAll(infoDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(infoDir, "pod-info.json"), []byte(`{"restored_from":"`+snapForeign+`"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		// Without matching CR, pod-info.json alone is rejected.
		agentNoCR := makeRetryProxyAgent(t, "http://127.0.0.1:1", nil)
		if got := agentNoCR.resolveRetryRestoreDoneSnapshotID(ctx, pod, pod.Annotations[annRestoreFrom], ""); got != "" {
			t.Fatalf("expected empty snapshot ID without CR confirmation, got %q", got)
		}
		// With CR holding snapActualNMinus1, forged snapForeign is ignored and CR value returned.
		target, _ := resolvePodMigrationTarget(pod)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"status":     map[string]interface{}{"lastSnapshotID": snapActualNMinus1},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			sm,
		)
		var calls403 int
		var mu sync.Mutex
		srv403 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			calls403++
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Hibernaut-Deny-Reason", "snapshot_scope")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: false, Error: "forbidden: snapshotID not authorized"})
		}))
		defer srv403.Close()
		agent403 := makeRetryProxyAgent(t, srv403.URL, dyn)
		if got := agent403.resolveRetryRestoreDoneSnapshotID(ctx, pod, pod.Annotations[annRestoreFrom], ""); got != snapActualNMinus1 {
			t.Fatalf("expected CR snapshot ID %q when pod-info.json mismatches, got %q", snapActualNMinus1, got)
		}
		agent403.restoredSnapshotID[string(pod.UID)] = snapForeign
		if ok := agent403.markPodRestoreDone(ctx, pod, snapForeign); ok {
			t.Fatal("expected markPodRestoreDone to return false on 403")
		}
		mu.Lock()
		gotCalls := calls403
		mu.Unlock()
		if gotCalls != 1 {
			t.Fatalf("expected 1 attempt on 403 (no retry), got %d", gotCalls)
		}
		if cached := agent403.getRestoredSnapshotID(string(pod.UID)); cached != "" {
			t.Fatalf("expected cached restoredSnapshotID cleared on 403 snapshot_scope, got %q", cached)
		}
	})

	// 3. When pod-info.json is absent on restart, recovers from resolvePendingRestoreInfo instead of stripping pending:.
	t.Run("recovers_from_resolvePendingRestoreInfo_not_pending_prefix", func(t *testing.T) {
		tmpKubelet := t.TempDir()
		origDir := hostKubeletPodsDir
		origAlt := altHostKubeletPodsDir
		hostKubeletPodsDir = tmpKubelet
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origDir
			altHostKubeletPodsDir = origAlt
		})

		pod := makePendingRestoreTestPod("ml", "pod-cr", "cr1", "job-cr", pendingRestorePrefix+snapAbandoned)
		target, ok := resolvePodMigrationTarget(pod)
		if !ok {
			t.Fatal("failed to resolve pod migration target")
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "job-cr"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapActualNMinus1,
					"snapshotBucket": "bkt-1",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			sm,
		)
		srv, _, reqCh := startCaptureAgentActionServer(t)
		agent := makeRetryProxyAgent(t, srv.URL, dyn)

		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		select {
		case req := <-reqCh:
			if req.SnapshotID != snapActualNMinus1 {
				t.Fatalf("expected SnapshotID recovered via resolvePendingRestoreInfo=%q, got %q", snapActualNMinus1, req.SnapshotID)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for CR-recovered markPodRestoreDone retry")
		}
	})

	// 4. When pending: cannot be resolved (no pod-info.json and CR unavailable), skips markPodRestoreDone instead of sending "" or stripping pending:.
	t.Run("skips_when_pending_unresolvable_never_strips_prefix", func(t *testing.T) {
		tmpKubelet := t.TempDir()
		origDir := hostKubeletPodsDir
		origAlt := altHostKubeletPodsDir
		hostKubeletPodsDir = tmpKubelet
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origDir
			altHostKubeletPodsDir = origAlt
		})

		srv, getReqs, _ := startCaptureAgentActionServer(t)
		agent := makeRetryProxyAgent(t, srv.URL, nil)
		pod := makePendingRestoreTestPod("ml", "pod-nostrip", "ns1", "job-ns", pendingRestorePrefix+snapAbandoned)

		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			agent.mu.Lock()
			inFlight := agent.restoreDoneInFlight[string(pod.UID)]
			agent.mu.Unlock()
			if !inFlight {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if reqs := getReqs(); len(reqs) != 0 {
			t.Fatalf("expected 0 markPodRestoreDone requests when pending: is unresolvable, got %+v", reqs)
		}
	})

	// 5. Retries are suppressed while inline completion or active restore is in flight.
	t.Run("suppressed_while_inline_completion_in_flight", func(t *testing.T) {
		srv, getReqs, _ := startCaptureAgentActionServer(t)
		agent := makeRetryProxyAgent(t, srv.URL, nil)
		pod := makePendingRestoreTestPod("ml", "pod-inflight", "if1", "job-if", snapActualNMinus1)

		agent.restoreDoneInFlight[string(pod.UID)] = true
		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		delete(agent.restoreDoneInFlight, string(pod.UID))

		agent.activeRestores[string(pod.UID)] = true
		agent.maybeRetryMarkPodRestoreDone(ctx, pod, pod.Annotations[annRestoreFrom])
		time.Sleep(100 * time.Millisecond)

		if len(getReqs()) != 0 {
			t.Fatalf("expected 0 retries while activeRestore or restoreDoneInFlight is set, got %d", len(getReqs()))
		}
	})

	// 6. restoredSnapshotID[uid] is pruned on pod cleanup (clearPodRestoreDoneForRetry and markPodColdRestarted).
	t.Run("pruned_on_pod_cleanup", func(t *testing.T) {
		pod := makePendingRestoreTestPod("ml", "pod-prune", "pr1", "job-pr", snapActualNMinus1)
		k8s := k8sfake.NewSimpleClientset(pod)
		agent := &HibernautAgent{
			cfg:                 &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:            "node-1",
			clientset:           k8s,
			restoredSnapshotID:  map[string]string{string(pod.UID): snapActualNMinus1},
			restoreDoneInFlight: make(map[string]bool),
			restoredPods:        map[string]bool{string(pod.UID): true},
			resumedAt:           map[string]time.Time{string(pod.UID): time.Now()},
			restoredContainers:  make(map[string]restoredContainerIdentity),
			log:                 logr.Discard(),
		}
		if err := agent.clearPodRestoreDoneForRetry(ctx, pod, "", "trainer"); err != nil {
			t.Fatalf("clearPodRestoreDoneForRetry: %v", err)
		}
		if got := agent.getRestoredSnapshotID(string(pod.UID)); got != "" {
			t.Fatalf("expected restoredSnapshotID pruned by clearPodRestoreDoneForRetry, got %q", got)
		}

		agent.restoredSnapshotID[string(pod.UID)] = snapActualNMinus1
		if !agent.markPodColdRestarted(ctx, pod, "cold-test") {
			t.Fatal("expected markPodColdRestarted to succeed")
		}
		if got := agent.getRestoredSnapshotID(string(pod.UID)); got != "" {
			t.Fatalf("expected restoredSnapshotID pruned by markPodColdRestarted, got %q", got)
		}
	})
}

func TestReadRestoredSnapshotIDFromPodInfo_RejectsSymlinkFIFOAndDir(t *testing.T) {
	ctx := context.Background()
	snapValid := workload.FormatShardedSnapshotID("valid-pi", time.Unix(1796004200, 0))
	payload := []byte(`{"restored_from":"` + snapValid + `"}`)

	setupBase := func(t *testing.T) (string, *corev1.Pod, string) {
		t.Helper()
		tmpKubelet := t.TempDir()
		origDir := hostKubeletPodsDir
		origAlt := altHostKubeletPodsDir
		hostKubeletPodsDir = tmpKubelet
		altHostKubeletPodsDir = ""
		t.Cleanup(func() {
			hostKubeletPodsDir = origDir
			altHostKubeletPodsDir = origAlt
		})
		pod := makePendingRestoreTestPod("ml", "pod-safe", "safe1", "job-safe", pendingRestorePrefix+snapValid)
		ctrlDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes", "kubernetes.io~empty-dir", resolvePodControlVolumeName(pod))
		return tmpKubelet, pod, ctrlDir
	}

	t.Run("rejects_symlink_pod_info", func(t *testing.T) {
		tmpKubelet, pod, ctrlDir := setupBase(t)
		if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(tmpKubelet, "outside.json")
		if err := os.WriteFile(target, payload, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(ctrlDir, "pod-info.json")); err != nil {
			t.Fatal(err)
		}
		agent := &HibernautAgent{log: logr.Discard()}
		if got := agent.readRestoredSnapshotIDFromPodInfo(ctx, pod); got != "" {
			t.Fatalf("expected symlink pod-info.json rejected, got %q", got)
		}
	})

	t.Run("rejects_fifo_nonblocking", func(t *testing.T) {
		_, pod, ctrlDir := setupBase(t)
		if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
			t.Fatal(err)
		}
		fifoPath := filepath.Join(ctrlDir, "pod-info.json")
		if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
			t.Fatalf("Mkfifo: %v", err)
		}
		agent := &HibernautAgent{log: logr.Discard()}
		done := make(chan string, 1)
		go func() {
			done <- agent.readRestoredSnapshotIDFromPodInfo(ctx, pod)
		}()
		select {
		case got := <-done:
			if got != "" {
				t.Fatalf("expected FIFO pod-info.json rejected, got %q", got)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("readRestoredSnapshotIDFromPodInfo blocked on FIFO")
		}
	})

	t.Run("rejects_symlink_control_dir_and_directory_file", func(t *testing.T) {
		tmpKubelet, pod, ctrlDir := setupBase(t)
		realDir := filepath.Join(tmpKubelet, "real-ctrl")
		if err := os.MkdirAll(realDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(realDir, "pod-info.json"), payload, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(ctrlDir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(realDir, ctrlDir); err != nil {
			t.Fatal(err)
		}
		agent := &HibernautAgent{log: logr.Discard()}
		if got := agent.readRestoredSnapshotIDFromPodInfo(ctx, pod); got != "" {
			t.Fatalf("expected symlinked control dir rejected, got %q", got)
		}
		_ = os.Remove(ctrlDir)
		if err := os.MkdirAll(filepath.Join(ctrlDir, "pod-info.json"), 0o755); err != nil {
			t.Fatal(err)
		}
		if got := agent.readRestoredSnapshotIDFromPodInfo(ctx, pod); got != "" {
			t.Fatalf("expected directory pod-info.json rejected, got %q", got)
		}
	})
}

func TestHandleFailedCheckpoint_NonDisownKillsUnstoppedSourceBeforeRollbackWhenNewcomerWaiting(t *testing.T) {
	ctx := context.Background()
	snapPrev := workload.FormatShardedSnapshotID("prev-ok", time.Unix(1796004300, 0))
	snapFailed := workload.FormatShardedSnapshotID("fail-cur", time.Unix(1796004400, 0))

	makeCustomPod := func(name string, uid k8stypes.UID, restoreFrom string) *corev1.Pod {
		anns := map[string]string{
			workload.AnnotationWorkloadKey: "custom-rb-key",
		}
		if restoreFrom != "" {
			anns[annRestoreFrom] = restoreFrom
		}
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "ml",
				UID:         uid,
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: anns,
			},
			Spec: corev1.PodSpec{
				NodeName:      "node-1",
				RestartPolicy: corev1.RestartPolicyAlways,
				Containers:    []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if target, ok := resolvePodMigrationTarget(p); ok {
			p.Labels[workload.LabelMigration] = target.HibernautName
			p.Annotations[annMigrationName] = target.HibernautName
		}
		return p
	}

	srcPod := makeCustomPod("custom-src-0", "uid-src-0", "")
	newcomerPod := makeCustomPod("custom-new-1", "uid-new-1", pendingRestorePrefix+snapFailed)
	newcomerPod.Status.Phase = corev1.PodPending
	target, ok := resolvePodMigrationTarget(srcPod)
	if !ok {
		t.Fatal("failed to resolve custom workload-key target")
	}

	makeSM := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{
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
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"activePod":            srcPod.Name,
					"activePodUID":         string(srcPod.UID),
					"currentNode":          "node-1",
					"lastSnapshotID":       snapPrev,
					"snapshotBucket":       "bkt-1",
					"inProgressSnapshotID": snapFailed,
				},
			},
		}
	}

	t.Run("with_waiting_newcomer_kills_and_deletes_source_before_rollback_status", func(t *testing.T) {
		var mu sync.Mutex
		var order []string
		record := func(step string) {
			mu.Lock()
			order = append(order, step)
			mu.Unlock()
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionDisownAndDeletePod {
				record("proxy_delete")
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			makeSM(),
		)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				record("update_status")
			}
			return false, nil, nil
		})
		k8s := k8sfake.NewSimpleClientset(srcPod.DeepCopy(), newcomerPod.DeepCopy())
		tokPath := filepath.Join(t.TempDir(), "sa-tok")
		_ = os.WriteFile(tokPath, []byte("tok"), 0o600)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:                   "node-1",
			clientset:                  k8s,
			dynClient:                  dyn,
			controllerServiceURL:       srv.URL,
			customControllerHTTPClient: &http.Client{Timeout: 5 * time.Second},
			saTokenPath:                tokPath,
			rt: &fakeTestRuntime{
				pid: 0,
				onTerminate: func(cid string) error {
					record("terminate_container")
					return nil
				},
			},
			log: logr.Discard(),
		}

		intent := captureIntent{postPhase: "Migrating", disownPod: false, preemptedNode: ""}
		agent.handleFailedCheckpointOrUploadWithSourceState(
			ctx, srcPod, snapFailed, "bkt-1", snapPrev, "bkt-1", "", "", "", "trainer", "containerd://ctr-src-0",
			nil, false, time.Now(), intent, errors.New("checkpoint preflight failed"), nil, nil,
		)

		termIdx := slices.Index(order, "terminate_container")
		delIdx := slices.Index(order, "proxy_delete")
		updIdx := slices.Index(order, "update_status")
		if termIdx < 0 || delIdx < 0 || updIdx < 0 || !(termIdx < updIdx && delIdx < updIdx) {
			t.Fatalf("expected terminate_container and proxy_delete BEFORE update_status, got order=%v", order)
		}
	})

	t.Run("without_waiting_newcomer_preserves_graceful_degradation", func(t *testing.T) {
		var termCalls, delCalls int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionDisownAndDeletePod {
				delCalls++
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			makeSM(),
		)
		k8s := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		tokPath := filepath.Join(t.TempDir(), "sa-tok")
		_ = os.WriteFile(tokPath, []byte("tok"), 0o600)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:                   "node-1",
			clientset:                  k8s,
			dynClient:                  dyn,
			controllerServiceURL:       srv.URL,
			customControllerHTTPClient: &http.Client{Timeout: 5 * time.Second},
			saTokenPath:                tokPath,
			rt: &fakeTestRuntime{
				pid: 0,
				onTerminate: func(cid string) error {
					termCalls++
					return nil
				},
			},
			log: logr.Discard(),
		}

		intent := captureIntent{postPhase: "Migrating", disownPod: false, preemptedNode: ""}
		agent.handleFailedCheckpointOrUploadWithSourceState(
			ctx, srcPod, snapFailed, "bkt-1", snapPrev, "bkt-1", "", "", "", "trainer", "containerd://ctr-src-0",
			nil, false, time.Now(), intent, errors.New("checkpoint preflight failed"), nil, nil,
		)

		if termCalls != 0 || delCalls != 0 {
			t.Fatalf("expected 0 kills and 0 pod deletes when no newcomer is waiting, got term=%d del=%d", termCalls, delCalls)
		}
	})
}
