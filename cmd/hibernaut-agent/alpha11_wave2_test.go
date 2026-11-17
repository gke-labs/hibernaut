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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestAlpha11A10RT1HibernautCRDRestoreInterruptionsSchema(t *testing.T) {
	crdPath := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut", "crds", "hibernauts.yaml")
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("read %s: %v", crdPath, err)
	}
	var doc map[string]interface{}
	if err := k8syaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal %s: %v", crdPath, err)
	}
	versions, found, err := unstructured.NestedSlice(doc, "spec", "versions")
	if err != nil || !found || len(versions) == 0 {
		t.Fatalf("spec.versions missing in %s (found=%v, err=%v)", crdPath, found, err)
	}
	v0, ok := versions[0].(map[string]interface{})
	if !ok {
		t.Fatalf("spec.versions[0] has unexpected type %T", versions[0])
	}
	gotType, found, err := unstructured.NestedString(
		v0,
		"schema", "openAPIV3Schema", "properties", "status", "properties", "restoreInterruptions", "type",
	)
	if err != nil || !found {
		t.Fatalf("status.properties.restoreInterruptions.type missing in CRD (found=%v, err=%v)", found, err)
	}
	if gotType != "integer" {
		t.Fatalf("status.properties.restoreInterruptions.type = %q, want \"integer\"", gotType)
	}
}

func TestAlpha11N8Agent1PreemptedRestoreFloorBackoff(t *testing.T) {
	ctx := context.Background()
	origBackoffSleep := restoreBackoffSleepFn
	origShutdownPath := hostSystemdShutdownScheduledPath
	t.Cleanup(func() {
		restoreBackoffSleepFn = origBackoffSleep
		hostSystemdShutdownScheduledPath = origShutdownPath
	})

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	runCase := func(
		t *testing.T,
		nodeName string,
		prevPreemptedNode string,
		prevInterruptions int64,
		hostShuttingDown bool,
	) ([]string, *unstructured.Unstructured) {
		t.Helper()
		var mu sync.Mutex
		var timeline []string

		restoreBackoffSleepFn = func(_ context.Context, d time.Duration) error {
			mu.Lock()
			timeline = append(timeline, fmt.Sprintf("sleep:%s", d))
			mu.Unlock()
			return nil
		}
		if hostShuttingDown {
			schedFile := filepath.Join(t.TempDir(), "scheduled")
			if err := os.WriteFile(schedFile, []byte("USEC=1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			hostSystemdShutdownScheduledPath = schedFile
		} else {
			hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "absent-scheduled")
		}

		jobName := "n8-floor-job"
		snapID := "01aa-snap-floor"
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-0",
				Namespace: "default",
				UID:       k8stypes.UID("uid-" + jobName),
				Labels: map[string]string{
					workload.LabelEnabled:      "true",
					workload.LabelBatchJobName: jobName,
				},
				Annotations: map[string]string{
					annMigrationName: jobName,
					annRestoreFrom:   snapID,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       jobName,
					UID:        k8stypes.UID("uid-owner-" + jobName),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   nodeName,
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": jobName, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": jobName,
				},
				"status": map[string]interface{}{
					"phase":                "Migrating",
					"lastSnapshotID":       snapID,
					"snapshotBucket":       "test-bkt",
					"restoreAttempts":      int64(0),
					"restoreInterruptions": prevInterruptions,
					"preemptedNode":        prevPreemptedNode,
				},
			},
		}

		cs := k8sfake.NewSimpleClientset(pod)
		cs.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			delAct, ok := action.(k8stesting.DeleteAction)
			if ok {
				mu.Lock()
				timeline = append(timeline, "delete:"+delAct.GetName())
				mu.Unlock()
			}
			return false, nil, nil
		})
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: nodeName},
			nodeName:  nodeName,
			clientset: cs,
			dynClient: dynClient,
			log:       logr.Discard(),
		}

		agent.handleRestoreAttemptFailure(ctx, pod, "", snapID, "trainer", "100ms", fmt.Errorf("download canceled by preemption"), false, true, false)

		updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get updated Hibernaut CR: %v", err)
		}
		mu.Lock()
		gotTimeline := slices.Clone(timeline)
		mu.Unlock()
		return gotTimeline, updatedSM
	}

	t.Run("first_interruption_on_distinct_healthy_node_skips_floor_sleep", func(t *testing.T) {
		timeline, sm := runCase(t, "node-spot-2", "node-spot-1", 0, false)
		want := []string{"delete:n8-floor-job-0"}
		if !slices.Equal(timeline, want) {
			t.Fatalf("timeline = %v, want %v (no floor sleep on first distinct-node interruption)", timeline, want)
		}
		interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
		attempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
		if interruptions != 1 || attempts != 0 {
			t.Fatalf("status = (restoreInterruptions=%d, restoreAttempts=%d), want (1, 0)", interruptions, attempts)
		}
	})

	t.Run("same_uncordoned_preempted_node_sleeps_floor_backoff_before_delete", func(t *testing.T) {
		timeline, sm := runCase(t, "node-spot-same", "node-spot-same", 0, false)
		want := []string{"sleep:2s", "delete:n8-floor-job-0"}
		if !slices.Equal(timeline, want) {
			t.Fatalf("timeline = %v, want %v", timeline, want)
		}
		interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
		if interruptions != 1 {
			t.Fatalf("restoreInterruptions = %d, want 1", interruptions)
		}
	})

	t.Run("host_shutting_down_sleeps_floor_backoff_before_delete", func(t *testing.T) {
		timeline, _ := runCase(t, "node-spot-shutting-down", "", 0, true)
		want := []string{"sleep:2s", "delete:n8-floor-job-0"}
		if !slices.Equal(timeline, want) {
			t.Fatalf("timeline = %v, want %v", timeline, want)
		}
	})

	t.Run("repeated_interruption_sleeps_floor_backoff_before_delete", func(t *testing.T) {
		timeline, sm := runCase(t, "node-spot-3", "node-spot-2", 1, false)
		want := []string{"sleep:2s", "delete:n8-floor-job-0"}
		if !slices.Equal(timeline, want) {
			t.Fatalf("timeline = %v, want %v", timeline, want)
		}
		interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
		if interruptions != 2 {
			t.Fatalf("restoreInterruptions = %d, want 2", interruptions)
		}
	})
}

func TestAlpha11A10RT2StartupRuntimeModesLogAndResolution(t *testing.T) {
	newCapturingLogger := func(lines *[]string) logr.Logger {
		return funcr.New(func(prefix, args string) {
			*lines = append(*lines, prefix+" "+args)
		}, funcr.Options{})
	}

	t.Run("defaults_to_commit_and_auto_and_logs_startup_modes", func(t *testing.T) {
		t.Setenv("HIBERNAUT_DEFER_SOURCE_KILL", "")
		t.Setenv("HIBERNAUT_PAUSE_NVML_COLLECTORS", "")
		var logs []string
		agent := &HibernautAgent{
			nodeName: "node-modes-default",
			log:      newCapturingLogger(&logs),
		}
		deferMode, nvmlMode := agent.configureStartupRuntimeModes()
		if deferMode != deferSourceKillCommit || nvmlMode != nvmlPauseModeAuto {
			t.Fatalf("modes = (%q, %q), want (%q, %q)", deferMode, nvmlMode, deferSourceKillCommit, nvmlPauseModeAuto)
		}
		if agent.deferSourceKill != deferSourceKillCommit || agent.ensureNVMLPauseManager().mode != nvmlPauseModeAuto {
			t.Fatalf("agent resolved fields = (%q, %q), want (commit, auto)", agent.deferSourceKill, agent.ensureNVMLPauseManager().mode)
		}
		joined := strings.Join(logs, "\n")
		if !strings.Contains(joined, "Configured agent runtime execution modes") ||
			!strings.Contains(joined, `"deferSourceKill"="commit"`) ||
			!strings.Contains(joined, `"pauseNvmlCollectors"="auto"`) {
			t.Fatalf("expected startup mode log line, got:\n%s", joined)
		}
	})

	t.Run("explicit_workers_async_and_always_resolved_on_agent_and_nvml_manager", func(t *testing.T) {
		t.Setenv("HIBERNAUT_DEFER_SOURCE_KILL", deferSourceKillWorkersAsync)
		t.Setenv("HIBERNAUT_PAUSE_NVML_COLLECTORS", "always")
		var logs []string
		agent := &HibernautAgent{
			nodeName: "node-modes-explicit",
			log:      newCapturingLogger(&logs),
		}
		deferMode, nvmlMode := agent.configureStartupRuntimeModes()
		if deferMode != deferSourceKillWorkersAsync || nvmlMode != nvmlPauseModeAlways {
			t.Fatalf("modes = (%q, %q), want (%q, %q)", deferMode, nvmlMode, deferSourceKillWorkersAsync, nvmlPauseModeAlways)
		}
		if agent.effectiveDeferSourceKillMode() != deferSourceKillWorkersAsync {
			t.Fatalf("effectiveDeferSourceKillMode() = %q, want %q", agent.effectiveDeferSourceKillMode(), deferSourceKillWorkersAsync)
		}
		if agent.ensureNVMLPauseManager().mode != nvmlPauseModeAlways {
			t.Fatalf("nvmlPause.mode = %q, want %q", agent.ensureNVMLPauseManager().mode, nvmlPauseModeAlways)
		}
		joined := strings.Join(logs, "\n")
		if !strings.Contains(joined, `"deferSourceKill"="workers_async"`) ||
			!strings.Contains(joined, `"pauseNvmlCollectors"="always"`) {
			t.Fatalf("expected explicit startup mode log line, got:\n%s", joined)
		}
	})

	t.Run("invalid_values_warn_once_and_fall_back_safely", func(t *testing.T) {
		t.Setenv("HIBERNAUT_DEFER_SOURCE_KILL", "unsupported-mode")
		t.Setenv("HIBERNAUT_PAUSE_NVML_COLLECTORS", "unsupported-nvml")
		var logs []string
		agent := &HibernautAgent{
			nodeName: "node-modes-invalid",
			log:      newCapturingLogger(&logs),
		}
		deferMode, nvmlMode := agent.configureStartupRuntimeModes()
		if deferMode != deferSourceKillCommit || nvmlMode != nvmlPauseModeAuto {
			t.Fatalf("fallback modes = (%q, %q), want (commit, auto)", deferMode, nvmlMode)
		}
		joined := strings.Join(logs, "\n")
		if strings.Count(joined, "Unrecognized HIBERNAUT_DEFER_SOURCE_KILL") != 1 {
			t.Fatalf("expected exactly 1 HIBERNAUT_DEFER_SOURCE_KILL warning, got:\n%s", joined)
		}
		if strings.Count(joined, "Unrecognized HIBERNAUT_PAUSE_NVML_COLLECTORS") != 1 {
			t.Fatalf("expected exactly 1 HIBERNAUT_PAUSE_NVML_COLLECTORS warning, got:\n%s", joined)
		}
	})
}

func TestAlpha11A10RT3NVMLPauseShutdownResumesCollectorsImmediately(t *testing.T) {
	ctx := context.Background()

	t.Run("active_paused_collector_without_liveness_probe_resumed_on_agent_shutdown_before_watchdog", func(t *testing.T) {
		procRoot := t.TempDir()
		stateFile := filepath.Join(t.TempDir(), "paused-nvml-collectors.json")

		// PID 410: kubepods collector with NO livenessProbe or startupProbe.
		writeFakeNVMLProcEntry(t, procRoot, 410, "dcgm-exporter", "/usr/bin/dcgm-exporter", 8101,
			"0::/kubepods.slice/pod-dcgm/cri-containerd-ctr-dcgm-noprobe.scope\n", nil)
		// PID 420: second collector whose PID gets recycled before shutdown.
		writeFakeNVMLProcEntry(t, procRoot, 420, "gke-metrics-col", "/usr/bin/gke-metrics-collector", 8102,
			"0::/system.slice/gke-metrics.service\n", nil)

		pods := []*corev1.Pod{{
			ObjectMeta: metav1.ObjectMeta{Name: "dcgm-noprobe", Namespace: "kube-system"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "dcgm"}}},
			Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "dcgm", ContainerID: "containerd://ctr-dcgm-noprobe"}}},
		}}

		node := makeTestGPUNode("node-rt3", "a3-megagpu-8g", 8)
		cs := k8sfake.NewSimpleClientset(node)

		var mu sync.Mutex
		var stops, conts []int
		mgr := &nvmlCollectorPauseManager{
			mode:            nvmlPauseModeAlways,
			procRoot:        procRoot,
			stateFilePath:   stateFile,
			watchdogTimeout: 75 * time.Second,
			nodeName:        "node-rt3",
			clientset:       cs,
			podListerFn: func() ([]*corev1.Pod, error) {
				return pods, nil
			},
			killFn: func(pid int, sig syscall.Signal) error {
				mu.Lock()
				defer mu.Unlock()
				switch sig {
				case syscall.SIGSTOP:
					stops = append(stops, pid)
				case syscall.SIGCONT:
					conts = append(conts, pid)
				}
				return nil
			},
			log: logr.Discard(),
		}
		agent := &HibernautAgent{
			nodeName:  "node-rt3",
			clientset: cs,
			nvmlPause: mgr,
			log:       logr.Discard(),
		}

		releaseFn := mgr.PauseForPhase(ctx, "checkpoint", makeTestGPUPod("train-0", 8))
		mu.Lock()
		gotStops := slices.Clone(stops)
		mu.Unlock()
		if !slices.Equal(gotStops, []int{410, 420}) {
			t.Fatalf("SIGSTOP PIDs = %v, want [410 420]", gotStops)
		}
		if !agent.IsNVMLCollectorPauseActive() {
			t.Fatal("expected IsNVMLCollectorPauseActive() == true while collector is paused")
		}
		if _, err := os.Stat(stateFile); err != nil {
			t.Fatalf("expected state file %s to exist before shutdown: %v", stateFile, err)
		}

		// Simulate PID 420 recycling to a new process starttime before shutdown runs.
		_ = os.RemoveAll(filepath.Join(procRoot, "420"))
		writeFakeNVMLProcEntry(t, procRoot, 420, "other-daemon", "/usr/bin/other-daemon", 9999,
			"0::/system.slice/other.service\n", nil)

		// Agent receives SIGTERM and runs shutdownNVMLPauseManager BEFORE releaseFn() or 75s watchdog fires.
		resumedCount := agent.shutdownNVMLPauseManager(ctx)
		if resumedCount != 1 {
			t.Fatalf("shutdownNVMLPauseManager resumedCount = %d, want 1 (PID 410 only)", resumedCount)
		}
		mu.Lock()
		gotConts := slices.Clone(conts)
		mu.Unlock()
		if !slices.Equal(gotConts, []int{410}) {
			t.Fatalf("SIGCONT PIDs on shutdown = %v, want [410] (starttime-verified)", gotConts)
		}
		if agent.IsNVMLCollectorPauseActive() {
			t.Fatal("expected IsNVMLCollectorPauseActive() == false after shutdown")
		}
		if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
			t.Fatalf("expected state file %s removed on shutdown, stat err = %v", stateFile, err)
		}

		// Late releaseFn() after shutdown must be a no-op and must not send duplicate SIGCONT.
		releaseFn()
		mu.Lock()
		gotContsAfterRelease := slices.Clone(conts)
		mu.Unlock()
		if !slices.Equal(gotContsAfterRelease, []int{410}) {
			t.Fatalf("SIGCONT PIDs after late releaseFn = %v, want [410]", gotContsAfterRelease)
		}

		evList, err := cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		foundResumeEv := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonNVMLCollectorsResumed && strings.Contains(ev.Message, "shutdown") {
				foundResumeEv = true
				break
			}
		}
		if !foundResumeEv {
			t.Fatalf("expected NVMLCollectorsResumed shutdown event on node, got %+v", evList.Items)
		}
	})

	t.Run("belt_and_suspenders_shutdown_recovers_stranded_state_file_when_refcount_zero", func(t *testing.T) {
		procRoot := t.TempDir()
		stateFile := filepath.Join(t.TempDir(), "paused-nvml-collectors.json")
		writeFakeNVMLProcEntry(t, procRoot, 450, "dcgm-exporter", "/usr/bin/dcgm-exporter", 8450,
			"0::/system.slice/dcgm.service\n", nil)
		if err := writePausedNVMLStateFile(stateFile, []pausedNVMLCollectorEntry{{
			PID:       450,
			StartTime: 8450,
			Comm:      "dcgm-exporter",
			PausedAt:  time.Now().Add(-10 * time.Second),
		}}); err != nil {
			t.Fatal(err)
		}

		var conts []int
		mgr := &nvmlCollectorPauseManager{
			mode:          nvmlPauseModeAlways,
			procRoot:      procRoot,
			stateFilePath: stateFile,
			killFn: func(pid int, sig syscall.Signal) error {
				if sig == syscall.SIGCONT {
					conts = append(conts, pid)
				}
				return nil
			},
			log: logr.Discard(),
		}
		if got := mgr.Shutdown(ctx); got != 1 {
			t.Fatalf("Shutdown() recovered = %d, want 1", got)
		}
		if !slices.Equal(conts, []int{450}) {
			t.Fatalf("SIGCONT PIDs = %v, want [450]", conts)
		}
		if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
			t.Fatalf("expected stranded state file removed, got err=%v", err)
		}
	})
}

func TestAlpha11A10RT4ProbeWindowWatchdogBoundStartupProbeAndSkippedEvent(t *testing.T) {
	ctx := context.Background()

	t.Run("conservative_probe_formula_and_defaults", func(t *testing.T) {
		// Kubernetes defaults when fields <= 0: period=10s, timeout=1s, failureThreshold=3 -> (3-1)*10 + 1 = 21s.
		if got := computeProbeSafetyWindow(&corev1.Probe{}); got != 21*time.Second {
			t.Fatalf("computeProbeSafetyWindow(defaults) = %s, want 21s", got)
		}
		// failureThreshold=1 -> (1-1)*10 + 1 = 1s.
		if got := computeProbeSafetyWindow(&corev1.Probe{PeriodSeconds: 30, FailureThreshold: 1, TimeoutSeconds: 2}); got != 2*time.Second {
			t.Fatalf("computeProbeSafetyWindow(threshold=1) = %s, want 2s", got)
		}
		// (3-1)*25 + 1 = 51s (< 75s watchdog bound, even though naive 3*25 == 75s).
		if got := computeProbeSafetyWindow(&corev1.Probe{PeriodSeconds: 25, FailureThreshold: 3, TimeoutSeconds: 1}); got != 51*time.Second {
			t.Fatalf("computeProbeSafetyWindow(25s,3,1s) = %s, want 51s", got)
		}
		// (3-1)*37 + 2 = 76s (>= 75s watchdog bound).
		if got := computeProbeSafetyWindow(&corev1.Probe{PeriodSeconds: 37, FailureThreshold: 3, TimeoutSeconds: 2}); got != 76*time.Second {
			t.Fatalf("computeProbeSafetyWindow(37s,3,2s) = %s, want 76s", got)
		}
	})

	t.Run("startupProbe_active_vs_completed_and_75s_watchdog_bound", func(t *testing.T) {
		procRoot := t.TempDir()
		// PID 510: naive 3*25=75s, conservative (3-1)*25+1=51s < 75s -> MUST SKIP on both checkpoint and restore.
		writeFakeNVMLProcEntry(t, procRoot, 510, "dcgm-exporter", "/usr/bin/dcgm-exporter", 9101,
			"0::/kubepods.slice/pod-510/cri-containerd-ctr-510.scope\n", nil)
		// PID 520: LivenessProbe is safe (120s), but StartupProbe is active (Started=false) with 21s window -> MUST SKIP.
		writeFakeNVMLProcEntry(t, procRoot, 520, "dcgm-exporter", "/usr/bin/dcgm-exporter", 9102,
			"0::/kubepods.slice/pod-520/cri-containerd-ctr-520.scope\n", nil)
		// PID 530: StartupProbe is active because Started==nil (not yet reported started) with 21s window -> MUST SKIP.
		writeFakeNVMLProcEntry(t, procRoot, 530, "dcgm-exporter", "/usr/bin/dcgm-exporter", 9103,
			"0::/kubepods.slice/pod-530/cri-containerd-ctr-530.scope\n", nil)
		// PID 540: StartupProbe has 21s window, but Started==true and LivenessProbe has (3-1)*40+5 = 85s >= 75s -> ALLOWED.
		writeFakeNVMLProcEntry(t, procRoot, 540, "gke-metrics-col", "/usr/bin/gke-metrics-collector", 9104,
			"0::/kubepods.slice/pod-540/cri-containerd-ctr-540.scope\n", nil)

		pods := []*corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "p-510", Namespace: "kube-system"},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:          "c",
					LivenessProbe: &corev1.Probe{PeriodSeconds: 25, FailureThreshold: 3, TimeoutSeconds: 1},
				}}},
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "c", ContainerID: "containerd://ctr-510"}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "p-520", Namespace: "kube-system"},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:          "c",
					StartupProbe:  &corev1.Probe{PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 1},
					LivenessProbe: &corev1.Probe{PeriodSeconds: 60, FailureThreshold: 3, TimeoutSeconds: 5},
				}}},
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
					Name: "c", ContainerID: "containerd://ctr-520", Started: ptr.To(false),
				}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "p-530", Namespace: "kube-system"},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:         "c",
					StartupProbe: &corev1.Probe{PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 1},
				}}},
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
					Name: "c", ContainerID: "containerd://ctr-530",
				}}},
			},
			{
				ObjectMeta: metav1.ObjectMeta{Name: "p-540", Namespace: "kube-system"},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:          "c",
					StartupProbe:  &corev1.Probe{PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 1},
					LivenessProbe: &corev1.Probe{PeriodSeconds: 40, FailureThreshold: 3, TimeoutSeconds: 5},
				}}},
				Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
					Name: "c", ContainerID: "containerd://ctr-540", Started: ptr.To(true),
				}}},
			},
		}

		for _, phase := range []string{"checkpoint", "restore"} {
			var stopped []int
			mgr := &nvmlCollectorPauseManager{
				mode:          nvmlPauseModeAlways,
				procRoot:      procRoot,
				stateFilePath: filepath.Join(t.TempDir(), "paused.json"),
				podListerFn:   func() ([]*corev1.Pod, error) { return pods, nil },
				killFn: func(pid int, sig syscall.Signal) error {
					if sig == syscall.SIGSTOP {
						stopped = append(stopped, pid)
					}
					return nil
				},
				log: logr.Discard(),
			}
			rel := mgr.PauseForPhase(ctx, phase, makeTestGPUPod("train", 8))
			rel()
			if !slices.Equal(stopped, []int{540}) {
				t.Fatalf("phase %s stopped PIDs = %v, want [540]", phase, stopped)
			}
		}
	})

	t.Run("all_collectors_skipped_emits_NVMLCollectorsSkipped_warning_event_on_node", func(t *testing.T) {
		procRoot := t.TempDir()
		writeFakeNVMLProcEntry(t, procRoot, 610, "dcgm-exporter", "/usr/bin/dcgm-exporter", 9610,
			"0::/kubepods.slice/pod-610/cri-containerd-ctr-610.scope\n", nil)
		pods := []*corev1.Pod{{
			ObjectMeta: metav1.ObjectMeta{Name: "dcgm-tight", Namespace: "kube-system"},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:         "dcgm",
				StartupProbe: &corev1.Probe{PeriodSeconds: 5, FailureThreshold: 2, TimeoutSeconds: 1},
			}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
				Name: "dcgm", ContainerID: "containerd://ctr-610", Started: ptr.To(false),
			}}},
		}}

		node := makeTestGPUNode("node-rt4-skip", "a3-megagpu-8g", 8)
		cs := k8sfake.NewSimpleClientset(node)
		var logs []string
		mgr := &nvmlCollectorPauseManager{
			mode:          nvmlPauseModeAlways,
			procRoot:      procRoot,
			stateFilePath: filepath.Join(t.TempDir(), "paused.json"),
			nodeName:      "node-rt4-skip",
			clientset:     cs,
			podListerFn:   func() ([]*corev1.Pod, error) { return pods, nil },
			killFn:        func(int, syscall.Signal) error { return nil },
			log: funcr.New(func(prefix, args string) {
				logs = append(logs, prefix+" "+args)
			}, funcr.Options{}),
		}

		rel := mgr.PauseForPhase(ctx, "checkpoint", makeTestGPUPod("train", 8))
		rel()

		evList, err := cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		foundSkipEvent := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonNVMLCollectorsSkipped &&
				ev.Type == corev1.EventTypeWarning &&
				ev.InvolvedObject.Kind == "Node" &&
				ev.InvolvedObject.Name == "node-rt4-skip" &&
				strings.Contains(ev.Message, "startupProbe") {
				foundSkipEvent = true
				break
			}
		}
		if !foundSkipEvent {
			t.Fatalf("expected Warning Node Event %q mentioning startupProbe, got %+v", events.ReasonNVMLCollectorsSkipped, evList.Items)
		}
		if !strings.Contains(strings.Join(logs, "\n"), "Skipped pausing all discovered NVML telemetry collectors") {
			t.Fatalf("expected warning log when all collectors skipped, got:\n%s", strings.Join(logs, "\n"))
		}

		// Empty /proc with zero collectors must NOT emit NVMLCollectorsSkipped.
		csEmpty := k8sfake.NewSimpleClientset(node)
		mgrEmpty := &nvmlCollectorPauseManager{
			mode:          nvmlPauseModeAlways,
			procRoot:      t.TempDir(),
			stateFilePath: filepath.Join(t.TempDir(), "paused-empty.json"),
			nodeName:      "node-rt4-skip",
			clientset:     csEmpty,
			killFn:        func(int, syscall.Signal) error { return nil },
			log:           logr.Discard(),
		}
		relEmpty := mgrEmpty.PauseForPhase(ctx, "checkpoint", makeTestGPUPod("train", 8))
		relEmpty()
		evEmpty, _ := csEmpty.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if len(evEmpty.Items) != 0 {
			t.Fatalf("expected 0 events when no NVML collectors exist on node, got %+v", evEmpty.Items)
		}
	})
}

func TestAlpha11R2New4RecreatedFixedIdentityPodNotMarkedAlreadyRestored(t *testing.T) {
	ctx := context.Background()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	origProcRoot := agentProcRootPath
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
		agentProcRootPath = origProcRoot
	})

	kubeletDir := t.TempDir()
	procRoot := t.TempDir()
	hostKubeletPodsDir = kubeletDir
	altHostKubeletPodsDir = ""
	agentProcRootPath = procRoot

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	t.Run("recreated_FixedPodIdentity_StatefulSet_ordinal_pod_waiting_at_restore_proxy_returns_false", func(t *testing.T) {
		podName := "trainer-worker-0"
		migName := workload.FixedPodMigrationName(workload.KindStatefulSet, podName)
		snapID := "01aa-sts-snap-1"

		recreatedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       "uid-trainer-worker-0-gen2",
				Labels: map[string]string{
					workload.LabelEnabled:            "true",
					workload.LabelAllowStatefulSet:   "true",
					workload.LabelStatefulSetPodName: podName,
				},
				Annotations: map[string]string{
					annMigrationName: migName,
					annRestoreFrom:   snapID,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       workload.KindStatefulSet,
					Name:       "trainer-worker",
					UID:        "uid-sts-1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Command: []string{"/hibernaut/bin/snapshot-restore-proxy", "--", "python", "train.py"},
				}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-sts-gen2"}},
			},
		}

		// Hibernaut CR transiently still reflects prior generation's Resumed status with identical pod name.
		staleResumedSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": migName, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindStatefulSet,
					"workloadName": "trainer-worker",
				},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      podName,
					"lastSnapshotID": snapID,
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, staleResumedSM)
		agent := &HibernautAgent{
			rt:        &fakeTestRuntime{pid: 7711},
			dynClient: dynClient,
			log:       logr.Discard(),
		}

		already, err := agent.checkPodAlreadyRestored(ctx, recreatedPod)
		if err != nil || already {
			t.Fatalf("checkPodAlreadyRestored(recreated StatefulSet pod) = (%v, %v), want (false, nil)", already, err)
		}

		// Even if annRestoreFrom was stripped in a synthetic fixture, snapshot-restore-proxy command + FixedPodIdentity still returns false.
		podNoAnn := recreatedPod.DeepCopy()
		delete(podNoAnn.Annotations, annRestoreFrom)
		alreadyNoAnn, errNoAnn := agent.checkPodAlreadyRestored(ctx, podNoAnn)
		if errNoAnn != nil || alreadyNoAnn {
			t.Fatalf("checkPodAlreadyRestored(proxy command without sentinel) = (%v, %v), want (false, nil)", alreadyNoAnn, errNoAnn)
		}

		// Once this exact UID's restore-complete sentinel exists on disk, checkPodAlreadyRestored returns true.
		sentinelPath := filepath.Join(kubeletDir, string(recreatedPod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName, podcontract.RestoreCompleteFile)
		if err := os.MkdirAll(filepath.Dir(sentinelPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(sentinelPath, []byte("PID=7712\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		alreadyAfterSentinel, errAfter := agent.checkPodAlreadyRestored(ctx, recreatedPod)
		if errAfter != nil || !alreadyAfterSentinel {
			t.Fatalf("checkPodAlreadyRestored(with UID restore-complete sentinel) = (%v, %v), want (true, nil)", alreadyAfterSentinel, errAfter)
		}
	})

	t.Run("recreated_StatefulSet_ordinal_pod_with_mismatched_activePodUID_returns_false", func(t *testing.T) {
		podName := "trainer-sts-0"
		migName := workload.FixedPodMigrationName(workload.KindStatefulSet, podName)
		stsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       "uid-sts-0-gen2",
				Labels: map[string]string{
					workload.LabelEnabled:            "true",
					workload.LabelAllowStatefulSet:   "true",
					workload.LabelStatefulSetPodName: podName,
				},
				Annotations: map[string]string{
					annMigrationName: migName,
					annRestoreFrom:   "01aa-sts-snap",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       workload.KindStatefulSet,
					Name:       "trainer-sts",
					UID:        "uid-sts-owner",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Command: []string{"/hibernaut/bin/snapshot-restore-proxy", "--", "python", "train.py"},
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": migName, "namespace": "default"},
				"status": map[string]interface{}{
					"phase":        "Resumed",
					"activePod":    podName,
					"activePodUID": "uid-sts-0-gen1",
				},
			},
		}
		agent := &HibernautAgent{
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:       logr.Discard(),
		}
		already, err := agent.checkPodAlreadyRestored(ctx, stsPod)
		if err != nil || already {
			t.Fatalf("checkPodAlreadyRestored(recreated StatefulSet pod) = (%v, %v), want (false, nil)", already, err)
		}
		var _ = appsv1.StatefulSet{}
	})
}

func TestAlpha11A9Ctrl2X8AgentCAS1AndR2New9Hardening(t *testing.T) {
	ctx := context.Background()

	t.Run("verifyRestorePodOwnerChain_rejects_unsupported_owner_kinds", func(t *testing.T) {
		listKinds := map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		forgedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unsupported-owner-0",
				Namespace: "default",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "slinky.slurm.net/v1alpha1",
					Kind:       "NodeSet",
					Name:       "slurm-compute",
					UID:        "uid-nodeset",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		target := workload.Target{
			Namespace:        "default",
			HibernautName:    "ns-unsupported-owner-0",
			WorkloadKind:     "NodeSet",
			WorkloadName:     "slurm-compute",
			FixedPodIdentity: true,
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "ns-unsupported-owner-0", "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "NodeSet",
					"workloadName": "slurm-compute",
				},
			},
		}
		agent := &HibernautAgent{dynClient: dynClient, log: logr.Discard()}
		err := agent.verifyRestorePodOwnerChain(ctx, forgedPod, target, sm, "01aa-snap")
		if !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected unauthorizedRestoreSnapshotError for unsupported NodeSet owner kind, got %v", err)
		}
	})

	t.Run("casPromoteCommittedCapture_aborts_on_Migrating_ColdRestart_when_early_not_persisted", func(t *testing.T) {
		listKinds := map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cas-cold-pod-0",
				Namespace: "default",
				UID:       "uid-cas-cold-0",
				Labels: map[string]string{
					workload.LabelEnabled:      "true",
					workload.LabelBatchJobName: "cas-cold-job",
				},
				Annotations: map[string]string{annMigrationName: "cas-cold-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "cas-cold-job",
					UID:        "uid-cas-cold-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "cas-cold-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Migrating (ColdRestart)",
					"activePod":            "",
					"inProgressSnapshotID": "",
					"lastSnapshotID":       "01aa-prior-snap",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-cas"},
			nodeName:  "node-cas",
			dynClient: dynClient,
			log:       logr.Discard(),
		}

		var earlyFlag atomic.Bool
		doneCh := make(chan struct{})
		close(doneCh)
		_, outcome, _ := agent.casPromoteCommittedCaptureWithEarlyStatus(ctx, pod, "01bb-late-snap", map[string]interface{}{
			"phase":          "Migrating",
			"lastSnapshotID": "01bb-late-snap",
		}, &earlyFlag, doneCh)
		if outcome != promoteAbortedByWatchdog {
			t.Fatalf("casPromoteCommittedCaptureWithEarlyStatus on Migrating (ColdRestart) = %v, want promoteAbortedByWatchdog (%v)",
				outcome, promoteAbortedByWatchdog)
		}

		gotSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cas-cold-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
		if gotPhase != "Migrating (ColdRestart)" || gotLast != "01aa-prior-snap" {
			t.Fatalf("Hibernaut status mutated unexpectedly: phase=%q lastSnapshotID=%q", gotPhase, gotLast)
		}
		var _ = batchv1.Job{}
	})

	t.Run("name", func(t *testing.T) {
		badKeys := []string{
			"../../victim-ns/secret-state",
			"../sibling",
			"default/../escape",
			".",
			"default/.",
			"default/./nested",
			"other-ns/stolen-key",
			`default\backslash`,
			"default/bad\x00null",
		}
		for _, badKey := range badKeys {
			// 1. Disowned pod fallback branch in resolvePodMigrationTarget (where ResolvePodTarget returns false).
			disownedPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "disowned-pod",
					Namespace: "default",
					Annotations: map[string]string{
						workload.AnnotationDisownedOnPreemption: "true",
						annMigrationName:                        "my-standalone-mig",
						workload.AnnotationWorkloadKey:          badKey,
					},
				},
			}
			target, ok := resolvePodMigrationTarget(disownedPod)
			if !ok {
				t.Fatalf("resolvePodMigrationTarget failed for disownedPod with workload-key %q", badKey)
			}
			if target.LogicalKey != "default/my-standalone-mig" {
				t.Fatalf("disownedPod workload-key %q produced LogicalKey=%q, want \"default/my-standalone-mig\"", badKey, target.LogicalKey)
			}

			// 2. Non-disowned standalone pod branch (ResolvePodTarget + sanitizeTargetLogicalKey).
			standalonePod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "standalone-pod",
					Namespace: "default",
					Annotations: map[string]string{
						annMigrationName:               "my-standalone-mig",
						workload.AnnotationWorkloadKey: badKey,
					},
				},
			}
			stTarget, stOK := resolvePodMigrationTarget(standalonePod)
			if !stOK {
				t.Fatalf("resolvePodMigrationTarget failed for standalonePod with workload-key %q", badKey)
			}
			if !strings.HasPrefix(stTarget.LogicalKey, "default/") ||
				strings.Contains(stTarget.LogicalKey, "..") ||
				strings.Contains(stTarget.LogicalKey, "\\") ||
				strings.ContainsRune(stTarget.LogicalKey, 0) {
				t.Fatalf("standalonePod workload-key %q produced unsafe LogicalKey=%q", badKey, stTarget.LogicalKey)
			}
			for _, seg := range strings.Split(stTarget.LogicalKey, "/") {
				if seg == "" || seg == "." || seg == ".." {
					t.Fatalf("standalonePod workload-key %q produced invalid segment in LogicalKey=%q", badKey, stTarget.LogicalKey)
				}
			}
		}

		// Traversal characters in migration-name itself are sanitized via SanitizeDNSName.
		traversalMigPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "traversal-mig-pod",
				Namespace: "train-ns",
				Annotations: map[string]string{
					annMigrationName: "../../etc/passwd",
				},
			},
		}
		migTarget, ok := resolvePodMigrationTarget(traversalMigPod)
		if !ok {
			t.Fatal("expected traversalMigPod to resolve sanitized target")
		}
		if strings.Contains(migTarget.HibernautName, "/") || strings.Contains(migTarget.HibernautName, "..") {
			t.Fatalf("unsanitized HibernautName = %q", migTarget.HibernautName)
		}
		if migTarget.LogicalKey != "train-ns/"+migTarget.HibernautName {
			t.Fatalf("LogicalKey = %q, want %q", migTarget.LogicalKey, "train-ns/"+migTarget.HibernautName)
		}

		// Valid same-namespace workload-key overrides continue to work cleanly.
		validPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "valid-pod",
				Namespace: "ml-team",
				Annotations: map[string]string{
					annMigrationName:               "run-42",
					workload.AnnotationWorkloadKey: "shared-exp-42",
				},
			},
		}
		validTarget, ok := resolvePodMigrationTarget(validPod)
		if !ok || validTarget.LogicalKey != "ml-team/shared-exp-42" {
			t.Fatalf("valid workload-key resolved to (%+v, %v), want LogicalKey=\"ml-team/shared-exp-42\"", validTarget, ok)
		}
	})
}
