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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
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

type pollHookRuntime struct {
	fakeTestRuntime
	onResolveID func(ctx context.Context) (string, error)
}

func (r *pollHookRuntime) ResolveContainerIDByPod(ctx context.Context, ns, podName, ctrName string) (string, error) {
	if r.onResolveID != nil {
		return r.onResolveID(ctx)
	}
	return r.fakeTestRuntime.ResolveContainerIDByPod(ctx, ns, podName, ctrName)
}

func TestAgentShutdownRestorePreservation(t *testing.T) {
	origStop := hostSystemStateStoppingFn
	origSleep := restoreBackoffSleepFn
	origExec := restoreExecutorFn
	origSentinel := writeControlSentinelFn
	origPollInt := restoreContainerPollInterval
	origPollTO := restoreContainerPollTimeout
	origMeminfo := hostProcMeminfoPath
	origSysSched := hostSystemdShutdownScheduledPath
	origKubeletDir := hostKubeletPodsDir
	origAltKubeletDir := altHostKubeletPodsDir
	t.Cleanup(func() {
		hostSystemStateStoppingFn = origStop
		restoreBackoffSleepFn = origSleep
		restoreExecutorFn = origExec
		writeControlSentinelFn = origSentinel
		restoreContainerPollInterval = origPollInt
		restoreContainerPollTimeout = origPollTO
		hostProcMeminfoPath = origMeminfo
		hostSystemdShutdownScheduledPath = origSysSched
		hostKubeletPodsDir = origKubeletDir
		altHostKubeletPodsDir = origAltKubeletDir
	})
	hostSystemStateStoppingFn = func(context.Context) bool { return false }
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	writeControlSentinelFn = func(int, string, []byte) error { return nil }
	restoreContainerPollInterval = 5 * time.Millisecond
	restoreContainerPollTimeout = 200 * time.Millisecond
	hostProcMeminfoPath = filepath.Join(t.TempDir(), "no-meminfo")
	hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "no-scheduled")
	hostKubeletPodsDir = t.TempDir()
	altHostKubeletPodsDir = t.TempDir()

	const (
		ns     = "default"
		node   = "node-1"
		snapID = "01aa-snap-shutdown"
	)
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	newFixture := func(t *testing.T, jobName, podName string, podUID k8stypes.UID, controllerless bool, status map[string]interface{}, rt snapshotruntime.Runtime, gcs *gcsstore.Client) (*HibernautAgent, *corev1.Pod, string) {
		t.Helper()
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: ns,
				UID:       podUID,
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					annRestoreFrom: snapID,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:      node,
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		}
		var objs []k8sruntime.Object
		if controllerless {
			pod.Annotations[workload.AnnotationWorkloadKey] = jobName
			objs = append(objs, pod)
		} else {
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: ns, UID: k8stypes.UID("job-uid-" + jobName)},
			}
			pod.Labels["batch.kubernetes.io/job-name"] = jobName
			pod.OwnerReferences = []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                job.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}}
			objs = append(objs, job, pod)
		}
		target, ok := workload.ResolvePodTarget(pod)
		if !ok {
			t.Fatalf("failed to resolve pod target for %s", podName)
		}
		baseStatus := map[string]interface{}{
			"phase":                "Migrating",
			"currentNode":          node,
			"lastSnapshotID":       snapID,
			"snapshotBucket":       "test-bkt",
			"restoreAttempts":      int64(0),
			"restoreInterruptions": int64(0),
			"preemptionCount":      int64(2),
			"preemptedNode":        "old-spot-node",
		}
		for k, v := range status {
			baseStatus[k] = v
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": hibernautGVR.Group + "/" + hibernautGVR.Version,
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      target.HibernautName,
					"namespace": ns,
				},
				"spec": map[string]interface{}{
					"workloadKind": target.WorkloadKind,
					"workloadName": target.WorkloadName,
				},
				"status": baseStatus,
			},
		}
		scheme := k8sruntime.NewScheme()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		cs := k8sfake.NewSimpleClientset(objs...)
		if rt == nil {
			rt = &fakeRuntimeWithName{Runtime: &fakeTestRuntime{pid: 1234}, name: "io.containerd.runc.v2"}
		}
		cfg := &types.AgentConfig{NodeName: node}
		cfg.Storage.BasePath = t.TempDir()
		cfg.Restore.SkipCompatCheck = true
		if gcs == nil {
			artDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, snapID, "trainer")
			if err != nil {
				t.Fatalf("resolve artifact path: %v", err)
			}
			if err := os.MkdirAll(filepath.Join(artDir, "checkpoint"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+snapID+"\n  containerName: trainer\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		agent := &HibernautAgent{
			cfg:       cfg,
			nodeName:  node,
			rt:        rt,
			clientset: cs,
			dynClient: dyn,
			gcsClient: gcs,
			log:       logr.Discard(),
		}
		return agent, pod, target.HibernautName
	}

	getSMStatus := func(t *testing.T, a *HibernautAgent, smName string) map[string]interface{} {
		t.Helper()
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(context.Background(), smName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut %s: %v", smName, err)
		}
		st, _, _ := unstructured.NestedMap(sm.Object, "status")
		return st
	}

	podExists := func(t *testing.T, a *HibernautAgent, podName string) bool {
		t.Helper()
		_, err := a.clientset.CoreV1().Pods(ns).Get(context.Background(), podName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false
		}
		if err != nil {
			t.Fatalf("get Pod %s: %v", podName, err)
		}
		return true
	}

	t.Run("pre-CRIU SIGTERM during container poll keeps pod and preserves restoreAttempts", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var agentRef atomic.Pointer[HibernautAgent]
		var smNameRef atomic.Value
		rt := &fakeRuntimeWithName{
			name: "io.containerd.runc.v2",
			Runtime: &pollHookRuntime{
				fakeTestRuntime: fakeTestRuntime{pid: 1234},
				onResolveID: func(context.Context) (string, error) {
					if a := agentRef.Load(); a != nil {
						if name, _ := smNameRef.Load().(string); name != "" {
							if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(context.Background(), name, metav1.GetOptions{}); err == nil {
								if ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); ph == "Restoring" {
									a.markProcessShuttingDown()
									cancel()
								}
							}
						}
					}
					return "", context.Canceled
				},
			},
		}
		a, pod, smName := newFixture(t, "job-poll", "pod-poll", "uid-poll", false, map[string]interface{}{
			"restoreAttempts": int64(1),
		}, rt, nil)
		smNameRef.Store(smName)
		agentRef.Store(a)

		a.restorePodOnce(ctx, pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if !podExists(t, a, pod.Name) {
			t.Fatal("expected kept pod NOT to be deleted on pre-CRIU SIGTERM")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["phase"].(string); got != "Migrating" {
			t.Fatalf("phase = %q, want Migrating", got)
		}
		if got, _ := st["preemptedNode"].(string); got != "" {
			t.Fatalf("preemptedNode = %q, want empty", got)
		}
		if got, _ := st["activeRestoreSnapshotID"].(string); got != "" {
			t.Fatalf("activeRestoreSnapshotID = %q, want empty", got)
		}
		if got, _ := st["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("restoreAttempts = %d, want 1 (unchanged)", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 1 {
			t.Fatalf("restoreInterruptions = %d, want 1", got)
		}
		if got, _ := st["preemptionCount"].(int64); got != 2 {
			t.Fatalf("preemptionCount = %d, want 2 (unchanged)", got)
		}
		if got, _ := st["failureReason"].(string); got != workload.FailureReasonAgentShutdownRestoreInterrupted {
			t.Fatalf("failureReason = %q, want %q", got, workload.FailureReasonAgentShutdownRestoreInterrupted)
		}
		a.mu.Lock()
		latched := a.restoredPods[string(pod.UID)]
		a.mu.Unlock()
		if latched {
			t.Fatal("expected kept pod to remain unlatched")
		}
	})

	t.Run("pre-CRIU SIGTERM during download keeps pod and preserves restoreAttempts", func(t *testing.T) {
		t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var agentRef atomic.Pointer[HibernautAgent]
		var canceledOnce atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if canceledOnce.CompareAndSwap(false, true) {
				if a := agentRef.Load(); a != nil {
					a.markProcessShuttingDown()
				}
				cancel()
			}
			<-r.Context().Done()
		}))
		defer srv.Close()

		gcs := gcsstore.NewClient("test-bkt", "hibernaut")
		gcs.BaseURL = srv.URL
		gcs.RequireSignedManifests = false
		a, pod, smName := newFixture(t, "job-dl", "pod-dl", "uid-dl", false, map[string]interface{}{
			"restoreAttempts": int64(1),
		}, nil, gcs)
		a.requireManifestHMAC = false
		agentRef.Store(a)

		a.restorePodOnce(ctx, pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if !podExists(t, a, pod.Name) {
			t.Fatal("expected kept pod NOT to be deleted on pre-CRIU download SIGTERM")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["phase"].(string); got != "Migrating" {
			t.Fatalf("phase = %q, want Migrating", got)
		}
		if got, _ := st["preemptedNode"].(string); got != "" {
			t.Fatalf("preemptedNode = %q, want empty", got)
		}
		if got, _ := st["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("restoreAttempts = %d, want 1", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 1 {
			t.Fatalf("restoreInterruptions = %d, want 1", got)
		}
	})

	t.Run("post-CRIU SIGTERM deletes controller-owned pod and preserves restoreAttempts", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, pod, smName := newFixture(t, "job-post", "pod-post", "uid-post", false, map[string]interface{}{
			"restoreAttempts": int64(1),
		}, nil, nil)
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			a.markProcessShuttingDown()
			cancel()
			return executor.RestoreResult{}, context.Canceled
		}

		a.restorePodOnce(ctx, pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if podExists(t, a, pod.Name) {
			t.Fatal("expected controller-owned pod to be deleted on post-CRIU SIGTERM")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["phase"].(string); got != "Migrating" {
			t.Fatalf("phase = %q, want Migrating", got)
		}
		if got, _ := st["preemptedNode"].(string); got != "" {
			t.Fatalf("preemptedNode = %q, want empty", got)
		}
		if got, _ := st["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("restoreAttempts = %d, want 1", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 1 {
			t.Fatalf("restoreInterruptions = %d, want 1", got)
		}
		if got, _ := st["failureReason"].(string); got != "" {
			t.Fatalf("failureReason = %q, want empty", got)
		}
	})

	t.Run("post-CRIU SIGTERM keeps controllerless pod intact", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, pod, smName := newFixture(t, "standalone-post", "pod-standalone", "uid-standalone", true, nil, nil, nil)
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			a.markProcessShuttingDown()
			cancel()
			return executor.RestoreResult{}, context.Canceled
		}

		a.restorePodOnce(ctx, pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if !podExists(t, a, pod.Name) {
			t.Fatal("expected controllerless pod NOT to be deleted on post-CRIU SIGTERM")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["restoreAttempts"].(int64); got != 0 {
			t.Fatalf("restoreAttempts = %d, want 0", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 1 {
			t.Fatalf("restoreInterruptions = %d, want 1", got)
		}
	})

	t.Run("cap-6 restoreInterruptions escalates to restoreAttempts and deletes pod", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var agentRef atomic.Pointer[HibernautAgent]
		var smNameRef atomic.Value
		rt := &fakeRuntimeWithName{
			name: "io.containerd.runc.v2",
			Runtime: &pollHookRuntime{
				fakeTestRuntime: fakeTestRuntime{pid: 1234},
				onResolveID: func(context.Context) (string, error) {
					if a := agentRef.Load(); a != nil {
						if name, _ := smNameRef.Load().(string); name != "" {
							if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(context.Background(), name, metav1.GetOptions{}); err == nil {
								if ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); ph == "Restoring" {
									a.markProcessShuttingDown()
									cancel()
								}
							}
						}
					}
					return "", context.Canceled
				},
			},
		}
		a, pod, smName := newFixture(t, "job-cap", "pod-cap", "uid-cap", false, map[string]interface{}{
			"restoreAttempts":      int64(0),
			"restoreInterruptions": int64(6),
		}, rt, nil)
		smNameRef.Store(smName)
		agentRef.Store(a)

		a.restorePodOnce(ctx, pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if podExists(t, a, pod.Name) {
			t.Fatal("expected pod deleted once restoreInterruptions exceeds cap 6")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("restoreAttempts = %d, want 1 after cap-6 escalation", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 7 {
			t.Fatalf("restoreInterruptions = %d, want 7", got)
		}
	})

	t.Run("incompatible error and DeadlineExceeded during SIGTERM are not treated as interruptions", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		a, _, _ := newFixture(t, "job-excl", "pod-excl", "uid-excl", false, nil, nil, nil)
		a.markProcessShuttingDown()
		cancel()

		incompatErr := compat.NewIncompatibleError(compat.GateInspect, []compat.Mismatch{{Check: "driver_version", Source: "550", Target: "535"}})
		if a.isAgentShutdownRestoreInterruption(ctx, incompatErr) {
			t.Fatal("expected incompatible error NOT to be classified as shutdown interruption")
		}
		if a.isAgentShutdownRestoreInterruption(ctx, context.DeadlineExceeded) {
			t.Fatal("expected DeadlineExceeded error NOT to be classified as shutdown interruption")
		}
		dlCtx, dlCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer dlCancel()
		if a.isAgentShutdownRestoreInterruption(dlCtx, errors.New("boom")) {
			t.Fatal("expected DeadlineExceeded ctx NOT to be classified as shutdown interruption")
		}
	})

	t.Run("handoff pod startup-window expiry classifies as interruption while fresh pod charges attempt", func(t *testing.T) {
		a, pod, smName := newFixture(t, "job-handoff", "pod-handoff", "uid-handoff", false, map[string]interface{}{
			"phase":                "Migrating",
			"failureReason":        workload.FailureReasonAgentShutdownRestoreInterrupted,
			"activePod":            "pod-handoff",
			"activePodUID":         "uid-handoff",
			"restoreAttempts":      int64(1),
			"restoreInterruptions": int64(1),
		}, nil, nil)
		oldStart := metav1.NewTime(time.Now().Add(-20 * time.Minute))
		pod.Status.StartTime = &oldStart
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			t.Fatal("expected expired handoff pod to be handled before invoking restoreExecutorFn")
			return executor.RestoreResult{}, nil
		}

		a.restorePodOnce(context.Background(), pod, snapID)
		a.waitForActiveRestores(2 * time.Second)

		if podExists(t, a, pod.Name) {
			t.Fatal("expected expired handoff pod to be deleted")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("handoff restoreAttempts = %d, want 1 (unchanged)", got)
		}
		if got, _ := st["restoreInterruptions"].(int64); got != 2 {
			t.Fatalf("handoff restoreInterruptions = %d, want 2", got)
		}
		if got, _ := st["preemptedNode"].(string); got != "" {
			t.Fatalf("handoff preemptedNode = %q, want empty", got)
		}

		// Failed handoff pod handled on successor agent reconcile.
		aFail, failPod, failSM := newFixture(t, "job-handoff-fail", "pod-handoff-fail", "uid-handoff-fail", false, map[string]interface{}{
			"phase":                "Migrating",
			"failureReason":        workload.FailureReasonAgentShutdownRestoreInterrupted,
			"activePod":            "pod-handoff-fail",
			"activePodUID":         "uid-handoff-fail",
			"restoreAttempts":      int64(1),
			"restoreInterruptions": int64(1),
		}, nil, nil)
		failPod.Status.Phase = corev1.PodFailed
		failPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "trainer",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 113, Reason: "Error"}},
		}}
		aFail.maybeHandleFailedShutdownHandoffPod(context.Background(), failPod, "trainer", snapID)
		aFail.waitForActiveRestores(2 * time.Second)
		if podExists(t, aFail, failPod.Name) {
			t.Fatal("expected failed handoff pod to be deleted")
		}
		stFail := getSMStatus(t, aFail, failSM)
		if got, _ := stFail["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("failed handoff restoreAttempts = %d, want 1", got)
		}
		if got, _ := stFail["restoreInterruptions"].(int64); got != 2 {
			t.Fatalf("failed handoff restoreInterruptions = %d, want 2", got)
		}

		// Fresh pod (NOT a handoff pod) with old start time still charges restoreAttempts.
		aFresh, freshPod, freshSM := newFixture(t, "job-fresh", "pod-fresh", "uid-fresh", false, map[string]interface{}{
			"phase":                "Migrating",
			"failureReason":        workload.FailureReasonAgentShutdownRestoreInterrupted,
			"activePod":            "previous-pod",
			"activePodUID":         "uid-different",
			"restoreAttempts":      int64(0),
			"restoreInterruptions": int64(1),
		}, nil, nil)
		freshPod.Status.StartTime = &oldStart
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			return executor.RestoreResult{}, errors.New("criu restore error")
		}
		aFresh.restorePodOnce(context.Background(), freshPod, snapID)
		aFresh.waitForActiveRestores(2 * time.Second)
		stFresh := getSMStatus(t, aFresh, freshSM)
		if got, _ := stFresh["restoreAttempts"].(int64); got != 1 {
			t.Fatalf("fresh pod restoreAttempts = %d, want 1", got)
		}
		if got, _ := stFresh["restoreInterruptions"].(int64); got != 1 {
			t.Fatalf("fresh pod restoreInterruptions = %d, want 1 (unchanged)", got)
		}
	})

	t.Run("preemption precedence evaluates node taint and systemd stop on canceled ctx", func(t *testing.T) {
		for _, mode := range []string{"node_taint", "systemd_stopping"} {
			t.Run(mode, func(t *testing.T) {
				taintedNode := &corev1.Node{
					TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Node"},
					ObjectMeta: metav1.ObjectMeta{Name: node},
				}
				if mode == "node_taint" {
					taintedNode.Spec.Taints = []corev1.Taint{{Key: "cloud.google.com/impending-node-termination", Effect: corev1.TaintEffectNoSchedule}}
				}
				var nodeGetSawReq atomic.Int32
				nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/"+node {
						nodeGetSawReq.Add(1)
						w.Header().Set("Content-Type", "application/json")
						_ = json.NewEncoder(w).Encode(taintedNode)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
				}))
				defer nodeSrv.Close()
				httpCS, err := kubernetes.NewForConfig(&rest.Config{Host: nodeSrv.URL})
				if err != nil {
					t.Fatal(err)
				}

				a, pod, smName := newFixture(t, "job-prec-"+mode, "pod-prec-"+mode, k8stypes.UID("uid-prec-"+mode), true, nil, nil, nil)
				a.clientset = httpCS
				a.markProcessShuttingDown()
				if a.hasDetectedPreemption() {
					t.Fatal("expected hasDetectedPreemption=false initially")
				}
				if mode == "systemd_stopping" {
					hostSystemStateStoppingFn = func(probeCtx context.Context) bool {
						_, hasDL := probeCtx.Deadline()
						return probeCtx.Err() == nil && hasDL
					}
				} else {
					hostSystemStateStoppingFn = func(context.Context) bool { return false }
				}
				canceledCtx, cancel := context.WithCancel(context.Background())
				cancel()

				preemptActive, _, _, keepPod := a.classifyRestoreFailure(canceledCtx, pod, "trainer", false, context.Canceled, true)
				if !preemptActive || keepPod {
					t.Fatalf("%s: classifyRestoreFailure = (preemptActive=%v, keepPod=%v), want (true, false)", mode, preemptActive, keepPod)
				}
				if nodeGetSawReq.Load() == 0 {
					t.Fatalf("%s: expected Node Get to execute with uncanceled probe context", mode)
				}
				a.handleRestoreAttemptFailureWithShutdown(canceledCtx, pod, "", snapID, "trainer", "0s", context.Canceled, false, preemptActive, false, false, keepPod)
				st := getSMStatus(t, a, smName)
				if got, _ := st["preemptedNode"].(string); got != node {
					t.Fatalf("%s: preemptedNode = %q, want %q", mode, got, node)
				}
			})
		}
		hostSystemStateStoppingFn = func(context.Context) bool { return false }
	})

	t.Run("controllerless rollout interruption with keepPod=false clears sentinels without backoff", func(t *testing.T) {
		var sleepCalls atomic.Int32
		restoreBackoffSleepFn = func(context.Context, time.Duration) error {
			sleepCalls.Add(1)
			return nil
		}
		defer func() { restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil } }()

		var resolveCalls atomic.Int32
		rt := &fakeRuntimeWithName{
			name: "io.containerd.runc.v2",
			Runtime: &pollHookRuntime{
				fakeTestRuntime: fakeTestRuntime{pid: 0},
				onResolveID: func(context.Context) (string, error) {
					resolveCalls.Add(1)
					return "cid-ctrl-less", nil
				},
			},
		}
		a, pod, _ := newFixture(t, "standalone-clean", "pod-standalone-clean", "uid-standalone-clean", true, nil, rt, nil)
		ctrlDir := filepath.Join(hostKubeletPodsDir, string(pod.UID), "volumes/kubernetes.io~empty-dir/snapshot-control")
		if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
			t.Fatal(err)
		}
		sentinelPath := filepath.Join(ctrlDir, podcontract.RestoreFailedFile)
		if err := os.WriteFile(sentinelPath, []byte("restore failed\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		a.handleRestoreAttemptFailureWithShutdown(context.Background(), pod, "", snapID, "trainer", "0s", context.Canceled, false, false, false, true, false)
		if !podExists(t, a, pod.Name) {
			t.Fatal("expected controllerless pod not deleted")
		}
		if _, err := os.Stat(sentinelPath); !os.IsNotExist(err) {
			t.Fatalf("expected non-cold RestoreFailed sentinel removed, stat err=%v", err)
		}
		if sleepCalls.Load() != 0 {
			t.Fatalf("expected zero backoff sleep calls, got %d", sleepCalls.Load())
		}
		if resolveCalls.Load() == 0 {
			t.Fatalf("expected placeholder cleanup path to resolve container")
		}
	})

	t.Run("failed handoff polling negative cache and RV invalidation and transient retry", func(t *testing.T) {
		// Unsynced: non-handoff is cached by pod.UID after 1 GET; transient error is retried without caching.
		aUnsync, podU, smU := newFixture(t, "job-poll-u", "pod-poll-u", "uid-poll-u", false, map[string]interface{}{
			"phase": "Running",
		}, nil, nil)
		dynU := aUnsync.dynClient.(*dynamicfake.FakeDynamicClient)
		var getsU atomic.Int32
		dynU.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if getsU.Add(1) == 1 {
				return true, nil, errors.New("transient apiserver error")
			}
			return false, nil, nil
		})
		aUnsync.maybeHandleFailedShutdownHandoffPod(context.Background(), podU, "trainer", snapID)
		aUnsync.maybeHandleFailedShutdownHandoffPod(context.Background(), podU, "trainer", snapID)
		aUnsync.maybeHandleFailedShutdownHandoffPod(context.Background(), podU, "trainer", snapID)
		if got := getsU.Load(); got != 2 {
			t.Fatalf("unsynced: expected 2 GETs (1 transient retry + 1 cached negative), got %d", got)
		}
		_ = smU

		// Synced: non-handoff incurs 0 live GETs; cached handoff rejected by live GET is cached by RV until RV changes.
		aSync, podS, smS := newFixture(t, "job-poll-s", "pod-poll-s", "uid-poll-s", false, map[string]interface{}{
			"phase": "Running",
		}, nil, nil)
		hibIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		cachedSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": hibernautGVR.Group + "/" + hibernautGVR.Version,
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": smS, "namespace": ns, "resourceVersion": "10"},
				"status":     map[string]interface{}{"phase": "Running"},
			},
		}
		if err := hibIdx.Add(cachedSM); err != nil {
			t.Fatal(err)
		}
		aSync.hibernautLister = cache.NewGenericLister(hibIdx, hibernautGVR.GroupResource())
		aSync.hibernautInformerSynced = func() bool { return true }
		dynS := aSync.dynClient.(*dynamicfake.FakeDynamicClient)
		var getsS atomic.Int32
		dynS.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			getsS.Add(1)
			return false, nil, nil
		})
		aSync.maybeHandleFailedShutdownHandoffPod(context.Background(), podS, "trainer", snapID)
		aSync.maybeHandleFailedShutdownHandoffPod(context.Background(), podS, "trainer", snapID)
		if got := getsS.Load(); got != 0 {
			t.Fatalf("synced non-handoff: expected 0 live GETs, got %d", got)
		}

		// Cache reports handoff at RV 11, live GET still returns Running -> 1 live GET, cached for RV 11.
		cachedRV11 := cachedSM.DeepCopy()
		cachedRV11.SetResourceVersion("11")
		_ = unstructured.SetNestedField(cachedRV11.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(cachedRV11.Object, workload.FailureReasonAgentShutdownRestoreInterrupted, "status", "failureReason")
		_ = unstructured.SetNestedField(cachedRV11.Object, string(podS.UID), "status", "activePodUID")
		_ = hibIdx.Update(cachedRV11)
		aSync.maybeHandleFailedShutdownHandoffPod(context.Background(), podS, "trainer", snapID)
		aSync.maybeHandleFailedShutdownHandoffPod(context.Background(), podS, "trainer", snapID)
		if got := getsS.Load(); got != 1 {
			t.Fatalf("synced cached-handoff rejected at RV 11: expected 1 live GET, got %d", got)
		}

		// Bump RV to 12 -> auto-invalidates negative cache and triggers a second live GET.
		cachedRV12 := cachedRV11.DeepCopy()
		cachedRV12.SetResourceVersion("12")
		_ = hibIdx.Update(cachedRV12)
		aSync.maybeHandleFailedShutdownHandoffPod(context.Background(), podS, "trainer", snapID)
		if got := getsS.Load(); got != 2 {
			t.Fatalf("synced RV-change invalidation: expected 2 live GETs, got %d", got)
		}

		// Synced NotFound followed by CR arriving in informer with rv != "" must not stay pinned on failedHandoffNegNotFound.
		aNF, podNF, smNF := newFixture(t, "job-poll-nf", "pod-poll-nf", "uid-poll-nf", false, map[string]interface{}{
			"phase": "Running",
		}, nil, nil)
		nfIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		aNF.hibernautLister = cache.NewGenericLister(nfIdx, hibernautGVR.GroupResource())
		aNF.hibernautInformerSynced = func() bool { return true }
		dynNF := aNF.dynClient.(*dynamicfake.FakeDynamicClient)
		var getsNF atomic.Int32
		dynNF.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			getsNF.Add(1)
			return false, nil, nil
		})
		aNF.maybeHandleFailedShutdownHandoffPod(context.Background(), podNF, "trainer", snapID)
		if got := getsNF.Load(); got != 0 {
			t.Fatalf("synced initial NotFound: expected 0 live GETs, got %d", got)
		}
		arrived := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": hibernautGVR.Group + "/" + hibernautGVR.Version,
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": smNF, "namespace": ns, "resourceVersion": "21"},
				"status": map[string]interface{}{
					"phase":         "Migrating",
					"failureReason": workload.FailureReasonAgentShutdownRestoreInterrupted,
					"activePodUID":  string(podNF.UID),
				},
			},
		}
		if err := nfIdx.Add(arrived); err != nil {
			t.Fatal(err)
		}
		aNF.maybeHandleFailedShutdownHandoffPod(context.Background(), podNF, "trainer", snapID)
		if got := getsNF.Load(); got != 1 {
			t.Fatalf("synced CR arrived with rv after NotFound: expected 1 live GET, got %d", got)
		}
	})

	t.Run("restore pre-Restoring live Get transient error returns unlatched without clearing failureReason", func(t *testing.T) {
		a, pod, smName := newFixture(t, "job-preget", "pod-preget", "uid-preget", false, map[string]interface{}{
			"phase":                   "Migrating",
			"failureReason":           workload.FailureReasonAgentShutdownRestoreInterrupted,
			"activePod":               "pod-preget",
			"activePodUID":            "uid-preget",
			"lastSnapshotID":          snapID,
			"restoreTargetSnapshotID": snapID,
		}, nil, nil)
		hibIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		liveSM, err := a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(context.Background(), smName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = hibIdx.Add(liveSM.DeepCopy())
		a.hibernautLister = cache.NewGenericLister(hibIdx, hibernautGVR.GroupResource())
		a.hibernautInformerSynced = func() bool { return true }

		dyn := a.dynClient.(*dynamicfake.FakeDynamicClient)
		var failLiveGet atomic.Bool
		failLiveGet.Store(true)
		var liveGets atomic.Int32
		dyn.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
			if failLiveGet.Load() && liveGets.Add(1) == 1 {
				return true, nil, errors.New("temporary network glitch")
			}
			return false, nil, nil
		})
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			t.Fatal("expected restoreExecutorFn not invoked on transient pre-Restoring Get error")
			return executor.RestoreResult{}, nil
		}

		a.restorePodOnce(context.Background(), pod, snapID)
		a.waitForActiveRestores(2 * time.Second)
		failLiveGet.Store(false)

		a.mu.Lock()
		latched := a.restoredPods[string(pod.UID)]
		a.mu.Unlock()
		if latched {
			t.Fatal("expected pod to remain unlatched after transient pre-Restoring Get error")
		}
		st := getSMStatus(t, a, smName)
		if got, _ := st["failureReason"].(string); got != workload.FailureReasonAgentShutdownRestoreInterrupted {
			t.Fatalf("expected failureReason preserved, got %q", got)
		}
		if got, _ := st["phase"].(string); got != "Migrating" {
			t.Fatalf("expected phase unchanged (Migrating), got %q", got)
		}
	})
}

func TestFormatSnapshotUploadSummaryNamespaceIsolation(t *testing.T) {
	stats := gcsstore.TransferStats{
		TotalBytes:     64 * 1024 * 1024,
		TotalChunks:    1,
		StreamedChunks: 1,
		StreamMode:     "page-server",
		ThroughputMBps: 500.0,
	}

	iso := gcsstore.NewClient("snap-bkt", "hibernaut")
	iso.NamespaceIsolation = true
	iso.Namespace = "team-a"
	gotIso := formatSnapshotUploadSummary(iso, "01cc-snap", stats)
	if !strings.Contains(gotIso, "to gs://snap-bkt/hibernaut/ns/team-a/01cc-snap]") {
		t.Fatalf("isolated summary = %q, want ns/team-a URI", gotIso)
	}

	plain := gcsstore.NewClient("snap-bkt", "hibernaut")
	plain.NamespaceIsolation = false
	plain.Namespace = "team-a"
	gotPlain := formatSnapshotUploadSummary(plain, "01cc-snap", stats)
	if !strings.Contains(gotPlain, "to gs://snap-bkt/hibernaut/01cc-snap]") {
		t.Fatalf("non-isolated summary = %q, want flat URI without ns/", gotPlain)
	}
}
