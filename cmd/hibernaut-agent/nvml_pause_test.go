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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
)

func writeFakeNVMLProcEntry(
	t *testing.T,
	procRoot string,
	pid int,
	comm string,
	exePath string,
	startTime uint64,
	cgroupContent string,
	environEntries []string,
) {
	t.Helper()
	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	if err := os.MkdirAll(pidDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", pidDir, err)
	}
	if err := os.WriteFile(filepath.Join(pidDir, "comm"), []byte(comm+"\n"), 0o644); err != nil {
		t.Fatalf("write comm: %v", err)
	}
	if err := os.Symlink(exePath, filepath.Join(pidDir, "exe")); err != nil {
		t.Fatalf("symlink exe: %v", err)
	}
	// Field 3 (state) is fields[0] after ')', field 22 (starttime) is fields[19].
	afterParen := make([]string, 25)
	afterParen[0] = "S"
	for i := 1; i < len(afterParen); i++ {
		afterParen[i] = "0"
	}
	afterParen[19] = strconv.FormatUint(startTime, 10)
	statLine := fmt.Sprintf("%d (%s) %s\n", pid, comm, strings.Join(afterParen, " "))
	if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(statLine), 0o644); err != nil {
		t.Fatalf("write stat: %v", err)
	}
	if cgroupContent != "" {
		if err := os.WriteFile(filepath.Join(pidDir, "cgroup"), []byte(cgroupContent), 0o644); err != nil {
			t.Fatalf("write cgroup: %v", err)
		}
	}
	if len(environEntries) > 0 {
		rawEnv := strings.Join(environEntries, "\x00") + "\x00"
		if err := os.WriteFile(filepath.Join(pidDir, "environ"), []byte(rawEnv), 0o644); err != nil {
			t.Fatalf("write environ: %v", err)
		}
	}
}

func makeTestGPUPod(name string, gpus int64) *corev1.Pod {
	qty := resource.MustParse(strconv.FormatInt(gpus, 10))
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): qty,
						},
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): qty,
						},
					},
				},
			},
		},
	}
}

func makeTestGPUNode(name, machineType string, allocGPUs int64) *corev1.Node {
	qty := resource.MustParse(strconv.FormatInt(allocGPUs, 10))
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			UID:  "uid-node-1",
			Labels: map[string]string{
				"node.kubernetes.io/instance-type":  machineType,
				"cloud.google.com/gke-Machine-Type": machineType,
			},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): qty,
			},
			Capacity: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): qty,
			},
		},
	}
}

func TestNVMLPauseManagerAllowlistAndNvidiaSMISuppression(t *testing.T) {
	ctx := context.Background()
	procRoot := t.TempDir()
	stateFile := filepath.Join(t.TempDir(), "paused-nvml-collectors.json")

	// Allowlisted collectors (including 15-byte Linux TASK_COMM_LEN-1 truncated comm names).
	writeFakeNVMLProcEntry(t, procRoot, 110, "dcgm-exporter", "/usr/bin/dcgm-exporter", 5001, "0::/kubepods.slice/pod-1/cri-containerd-ctr-dcgm.scope\n", nil)
	writeFakeNVMLProcEntry(t, procRoot, 120, "nvidia-metrics-", "/usr/local/bin/nvidia-metrics-collector", 5002, "0::/system.slice/nvidia-metrics.service\n", nil)
	writeFakeNVMLProcEntry(t, procRoot, 130, "gke-metrics-col", "/usr/bin/gke-metrics-collector", 5003, "0::/kubepods.slice/pod-2/cri-containerd-ctr-gke.scope\n", nil)

	// Non-allowlisted binaries MUST NEVER be signaled.
	writeFakeNVMLProcEntry(t, procRoot, 140, "nvidia-gpu-devi", "/usr/bin/nvidia-gpu-device-plugin", 5004, "0::/kubepods.slice/pod-3/cri-containerd-ctr-dp.scope\n", nil)
	writeFakeNVMLProcEntry(t, procRoot, 150, "python3", "/usr/bin/python3", 5005, "0::/kubepods.slice/pod-4/cri-containerd-ctr-train.scope\n", nil)
	writeFakeNVMLProcEntry(t, procRoot, 160, "dcgm-exporter", "/tmp/spoofed-binary", 5006, "0::/kubepods.slice/pod-5/cri-containerd-ctr-spoof.scope\n", nil)

	node := makeTestGPUNode("node-a2-ultra-1", "a2-ultragpu-8g", 8)
	cs := k8sfake.NewSimpleClientset(node)
	reg := metrics.NewRegistry(false)

	type sigCall struct {
		pid           int
		sig           syscall.Signal
		stateOnDiskOK bool
	}
	var sigMu sync.Mutex
	var sigCalls []sigCall

	mgr := &nvmlCollectorPauseManager{
		mode:             nvmlPauseModeAuto,
		procRoot:         procRoot,
		stateFilePath:    stateFile,
		watchdogTimeout:  5 * time.Second,
		checkpointWindow: defaultNVMLCheckpointWindowMargin,
		restoreWindow:    defaultNVMLRestoreWindowMargin,
		nodeName:         node.Name,
		clientset:        cs,
		nodeGetterFn: func(context.Context) (*corev1.Node, error) {
			return node, nil
		},
		killFn: func(pid int, sig syscall.Signal) error {
			_, statErr := os.Stat(stateFile)
			sigMu.Lock()
			sigCalls = append(sigCalls, sigCall{
				pid:           pid,
				sig:           sig,
				stateOnDiskOK: statErr == nil,
			})
			sigMu.Unlock()
			return nil
		},
		metrics: reg,
		log:     logr.Discard(),
	}

	pod := makeTestGPUPod("train-8gpu", 8)
	release := mgr.PauseForPhase(ctx, "checkpoint", pod)

	if !mgr.IsActive() || !IsAnyNVMLCollectorPauseActive() {
		t.Fatalf("expected NVML collector pause to be active during checkpoint window")
	}
	if !cuda.IsNvidiaSMISuppressed() {
		t.Fatalf("expected cuda.IsNvidiaSMISuppressed() to report true while NVML pause is active")
	}
	if vram, ok := defaultQueryPodVRAMUsedBytes(ctx, pod, 999); ok || vram != 0 {
		t.Fatalf("expected defaultQueryPodVRAMUsedBytes to be suppressed during NVML pause, got (%d, %v)", vram, ok)
	}

	sigMu.Lock()
	stopCalls := slices.Clone(sigCalls)
	sigMu.Unlock()
	if len(stopCalls) != 3 {
		t.Fatalf("expected exactly 3 SIGSTOP calls for allowlisted collectors, got %+v", stopCalls)
	}
	gotStopPIDs := []int{stopCalls[0].pid, stopCalls[1].pid, stopCalls[2].pid}
	if !slices.Equal(gotStopPIDs, []int{110, 120, 130}) {
		t.Fatalf("stopped PIDs = %v, want [110 120 130] (device plugin 140 must never be touched)", gotStopPIDs)
	}
	for _, sc := range stopCalls {
		if sc.sig != syscall.SIGSTOP {
			t.Fatalf("expected SIGSTOP, got %v", sc.sig)
		}
		if !sc.stateOnDiskOK {
			t.Fatalf("state file %s was not persisted on disk BEFORE sending SIGSTOP to PID %d", stateFile, sc.pid)
		}
	}

	time.Sleep(10 * time.Millisecond)
	release()
	// Idempotent double-release must not re-signal.
	release()

	if mgr.IsActive() || IsAnyNVMLCollectorPauseActive() || cuda.IsNvidiaSMISuppressed() {
		t.Fatalf("expected NVML collector pause and nvidia-smi guard to clear after release")
	}
	if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
		t.Fatalf("expected state file %s removed on release, stat err = %v", stateFile, err)
	}

	sigMu.Lock()
	allCalls := slices.Clone(sigCalls)
	sigMu.Unlock()
	if len(allCalls) != 6 {
		t.Fatalf("expected 3 SIGSTOP + 3 SIGCONT calls (total 6), got %d: %+v", len(allCalls), allCalls)
	}
	gotContPIDs := []int{allCalls[3].pid, allCalls[4].pid, allCalls[5].pid}
	if !slices.Equal(gotContPIDs, []int{110, 120, 130}) {
		t.Fatalf("resumed PIDs = %v, want [110 120 130]", gotContPIDs)
	}
	for _, cc := range allCalls[3:] {
		if cc.sig != syscall.SIGCONT {
			t.Fatalf("expected SIGCONT on resume, got %v", cc.sig)
		}
	}

	evList, err := cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var sawPaused, sawResumed bool
	for _, ev := range evList.Items {
		if ev.InvolvedObject.Kind == "Node" && ev.InvolvedObject.Name == node.Name {
			if ev.Reason == events.ReasonNVMLCollectorsPaused {
				sawPaused = true
			}
			if ev.Reason == events.ReasonNVMLCollectorsResumed {
				sawResumed = true
			}
		}
	}
	if !sawPaused || !sawResumed {
		t.Fatalf("expected node Events %s and %s, got sawPaused=%v sawResumed=%v (events=%+v)",
			events.ReasonNVMLCollectorsPaused, events.ReasonNVMLCollectorsResumed, sawPaused, sawResumed, evList.Items)
	}

	mRec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	mBody := mRec.Body.String()
	sawCounter := strings.Contains(mBody, `hibernaut_nvml_collector_pauses_total{phase="checkpoint"} 1`)
	sawHistogram := strings.Contains(mBody, "hibernaut_nvml_collector_pause_duration_seconds_count 1")
	if !sawCounter || !sawHistogram {
		t.Fatalf("expected NVML pause counter and duration histogram recorded, got counter=%v histogram=%v:\n%s", sawCounter, sawHistogram, mBody)
	}
}

func TestNVMLPauseManagerAutoGateAndModes(t *testing.T) {
	ctx := context.Background()
	procRoot := t.TempDir()
	writeFakeNVMLProcEntry(t, procRoot, 201, "dcgm-exporter", "/usr/bin/dcgm-exporter", 6001, "0::/system.slice/dcgm.service\n", nil)

	runCase := func(mode nvmlPauseMode, node *corev1.Node, pod *corev1.Pod) int {
		var stops int
		mgr := &nvmlCollectorPauseManager{
			mode:          mode,
			procRoot:      procRoot,
			stateFilePath: filepath.Join(t.TempDir(), "paused.json"),
			nodeGetterFn: func(context.Context) (*corev1.Node, error) {
				return node, nil
			},
			killFn: func(_ int, sig syscall.Signal) error {
				if sig == syscall.SIGSTOP {
					stops++
				}
				return nil
			},
			log: logr.Discard(),
		}
		rel := mgr.PauseForPhase(ctx, "checkpoint", pod)
		rel()
		return stops
	}

	ultraNode := makeTestGPUNode("node-ultra", "a2-ultragpu-8g", 8)
	l4Node := makeTestGPUNode("node-l4", "g2-standard-96", 8)

	if got := runCase(nvmlPauseModeAuto, ultraNode, makeTestGPUPod("whole", 8)); got != 1 {
		t.Fatalf("auto on a2-ultragpu-8g with 8/8 GPUs: stops = %d, want 1", got)
	}
	if got := runCase(nvmlPauseModeAuto, ultraNode, makeTestGPUPod("partial", 4)); got != 1 {
		t.Fatalf("auto on a2-ultragpu-8g with 4/8 GPUs (co-packed): stops = %d, want 1", got)
	}
	if got := runCase(nvmlPauseModeAuto, ultraNode, makeTestGPUPod("cpu-only", 0)); got != 0 {
		t.Fatalf("auto on a2-ultragpu-8g with 0 GPUs: stops = %d, want 0", got)
	}
	if got := runCase(nvmlPauseModeAuto, l4Node, makeTestGPUPod("l4-whole", 8)); got != 0 {
		t.Fatalf("auto on g2-standard-96 with 8/8 GPUs: stops = %d, want 0", got)
	}
	if got := runCase(nvmlPauseModeAlways, l4Node, makeTestGPUPod("l4-partial", 1)); got != 1 {
		t.Fatalf("always on g2-standard-96 with 1/8 GPUs: stops = %d, want 1", got)
	}
	if got := runCase(nvmlPauseModeOff, ultraNode, makeTestGPUPod("ultra-whole", 8)); got != 0 {
		t.Fatalf("off on a2-ultragpu-8g with 8/8 GPUs: stops = %d, want 0", got)
	}

	if got := parseNVMLCollectorPauseMode("false", logr.Discard()); got != nvmlPauseModeOff {
		t.Fatalf("parseNVMLCollectorPauseMode(false) = %q, want off", got)
	}
	if got := parseNVMLCollectorPauseMode("1", logr.Discard()); got != nvmlPauseModeAlways {
		t.Fatalf("parseNVMLCollectorPauseMode(1) = %q, want always", got)
	}
	if got := parseNVMLCollectorPauseMode("", logr.Discard()); got != nvmlPauseModeAuto {
		t.Fatalf("parseNVMLCollectorPauseMode(\"\") = %q, want auto", got)
	}
}

func TestNVMLPauseManagerLivenessProbeAndWatchdogWindowSkip(t *testing.T) {
	ctx := context.Background()
	procRoot := t.TempDir()

	// PID 210: kubepods container with 21s conservative liveness window ((3-1)*10s + 1s) -> skip on default 75s watchdog bound.
	writeFakeNVMLProcEntry(t, procRoot, 210, "dcgm-exporter", "/usr/bin/dcgm-exporter", 6101,
		"0::/kubepods.slice/pod-a/cri-containerd-ctr-short.scope\n", nil)
	// PID 220: kubepods container with 41s conservative liveness window ((3-1)*20s + 1s) -> skip on 55s/75s, allow when custom watchdogTimeout=30s and restoreWindow=36s.
	writeFakeNVMLProcEntry(t, procRoot, 220, "dcgm-exporter", "/usr/bin/dcgm-exporter", 6102,
		"0::/kubepods.slice/pod-b/cri-containerd-ctr-medium.scope\n", nil)
	// PID 230: kubepods container with 85s conservative liveness window ((3-1)*40s + 5s) -> allow on default 75s watchdog bound.
	writeFakeNVMLProcEntry(t, procRoot, 230, "gke-metrics-col", "/usr/bin/gke-metrics-collector", 6103,
		"0::/kubepods.slice/pod-c/cri-containerd-ctr-long.scope\n", nil)
	// PID 240: host systemd service with WATCHDOG_USEC=30s -> skip on both checkpoint and restore.
	writeFakeNVMLProcEntry(t, procRoot, 240, "nvidia-metrics-", "/usr/bin/nvidia-metrics-collector", 6104,
		"0::/system.slice/nv-short.service\n", []string{"PATH=/usr/bin", "WATCHDOG_USEC=30000000"})
	// PID 250: host systemd service with WATCHDOG_USEC=90s -> allow on both.
	writeFakeNVMLProcEntry(t, procRoot, 250, "nvidia-metrics-", "/usr/bin/nvidia-metrics-collector", 6105,
		"0::/system.slice/nv-long.service\n", []string{"WATCHDOG_USEC=90000000"})

	pods := []*corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "dcgm-short", Namespace: "kube-system"},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:          "dcgm",
				LivenessProbe: &corev1.Probe{PeriodSeconds: 10, FailureThreshold: 3, TimeoutSeconds: 1},
			}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "dcgm", ContainerID: "containerd://ctr-short"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "dcgm-medium", Namespace: "kube-system"},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:          "dcgm",
				LivenessProbe: &corev1.Probe{PeriodSeconds: 20, FailureThreshold: 3, TimeoutSeconds: 1},
			}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "dcgm", ContainerID: "containerd://ctr-medium"}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "gke-long", Namespace: "kube-system"},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:          "collector",
				LivenessProbe: &corev1.Probe{PeriodSeconds: 40, FailureThreshold: 3, TimeoutSeconds: 5},
			}}},
			Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "collector", ContainerID: "containerd://ctr-long"}}},
		},
	}

	var stopped []int
	mgr := &nvmlCollectorPauseManager{
		mode:          nvmlPauseModeAlways,
		procRoot:      procRoot,
		stateFilePath: filepath.Join(t.TempDir(), "paused.json"),
		podListerFn: func() ([]*corev1.Pod, error) {
			return pods, nil
		},
		killFn: func(pid int, sig syscall.Signal) error {
			if sig == syscall.SIGSTOP {
				stopped = append(stopped, pid)
			}
			return nil
		},
		log: logr.Discard(),
	}

	relCkpt := mgr.PauseForPhase(ctx, "checkpoint", makeTestGPUPod("p", 8))
	relCkpt()
	if !slices.Equal(stopped, []int{230, 250}) {
		t.Fatalf("checkpoint paused PIDs = %v, want [230 250] (short/medium probes < 75s watchdog bound and short systemd watchdog skipped)", stopped)
	}

	stopped = nil
	mgrCustomWatchdog := &nvmlCollectorPauseManager{
		mode:             nvmlPauseModeAlways,
		procRoot:         procRoot,
		stateFilePath:    filepath.Join(t.TempDir(), "paused-restore.json"),
		watchdogTimeout:  30 * time.Second,
		checkpointWindow: 55 * time.Second,
		restoreWindow:    36 * time.Second,
		podListerFn: func() ([]*corev1.Pod, error) {
			return pods, nil
		},
		killFn: func(pid int, sig syscall.Signal) error {
			if sig == syscall.SIGSTOP {
				stopped = append(stopped, pid)
			}
			return nil
		},
		log: logr.Discard(),
	}
	relRestore := mgrCustomWatchdog.PauseForPhase(ctx, "restore", makeTestGPUPod("p", 8))
	relRestore()
	if !slices.Equal(stopped, []int{220, 230, 250}) {
		t.Fatalf("restore paused PIDs = %v, want [220 230 250] (41s conservative probe allowed when max(restoreWindow=36s, watchdog=30s)=36s)", stopped)
	}
}

func TestNVMLPauseManagerRefCountWatchdogAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	procRoot := t.TempDir()
	stateDir := t.TempDir()
	stateFile := filepath.Join(stateDir, "paused-nvml-collectors.json")

	writeFakeNVMLProcEntry(t, procRoot, 310, "dcgm-exporter", "/usr/bin/dcgm-exporter", 7001, "0::/system.slice/dcgm.service\n", nil)
	writeFakeNVMLProcEntry(t, procRoot, 320, "python3", "/usr/bin/python3", 9999, "0::/kubepods.slice/pod-train.scope\n", nil)

	var mu sync.Mutex
	var stops, conts []int
	contCh := make(chan int, 8)
	node := makeTestGPUNode("node-wd", "a2-ultragpu-8g", 8)
	cs := k8sfake.NewSimpleClientset(node)

	mgr := &nvmlCollectorPauseManager{
		mode:            nvmlPauseModeAlways,
		procRoot:        procRoot,
		stateFilePath:   stateFile,
		watchdogTimeout: 40 * time.Millisecond,
		nodeName:        node.Name,
		clientset:       cs,
		killFn: func(pid int, sig syscall.Signal) error {
			mu.Lock()
			defer mu.Unlock()
			switch sig {
			case syscall.SIGSTOP:
				stops = append(stops, pid)
			case syscall.SIGCONT:
				conts = append(conts, pid)
				contCh <- pid
			}
			return nil
		},
		log: logr.Discard(),
	}

	// 1. Overlapping PauseForPhase calls coalesce via refcount.
	rel1 := mgr.PauseForPhase(ctx, "checkpoint", nil)
	rel2 := mgr.PauseForPhase(ctx, "checkpoint", nil)
	mu.Lock()
	if len(stops) != 1 || stops[0] != 310 {
		mu.Unlock()
		t.Fatalf("expected coalesced SIGSTOP [310], got %v", stops)
	}
	mu.Unlock()
	rel1()
	if !mgr.IsActive() {
		t.Fatalf("expected pause to stay active while second refcount holder remains")
	}
	rel2()
	if mgr.IsActive() {
		t.Fatalf("expected pause to release when refcount reaches 0")
	}
	select {
	case gotPID := <-contCh:
		if gotPID != 310 {
			t.Fatalf("expected SIGCONT for 310, got %d", gotPID)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for SIGCONT after refcount=0 release")
	}

	// 2. Watchdog auto-SIGCONT when caller hangs beyond watchdogTimeout.
	hangRelease := mgr.PauseForPhase(ctx, "restore", nil)
	select {
	case gotPID := <-contCh:
		if gotPID != 310 {
			t.Fatalf("expected watchdog SIGCONT for 310, got %d", gotPID)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for watchdog auto-SIGCONT")
	}
	waitDeadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(waitDeadline) {
		_, statErr := os.Stat(stateFile)
		if !mgr.IsActive() && !IsAnyNVMLCollectorPauseActive() && os.IsNotExist(statErr) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if mgr.IsActive() || IsAnyNVMLCollectorPauseActive() {
		t.Fatalf("expected watchdog to clear active pause state")
	}
	if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
		t.Fatalf("expected watchdog to remove state file, stat err = %v", err)
	}
	// Late release after watchdog fired must be a safe no-op.
	hangRelease()

	// 3. Startup/idle crash recovery verifies /proc/<pid>/stat starttime before sending SIGCONT.
	stranded := []pausedNVMLCollectorEntry{
		{PID: 310, StartTime: 7001, Comm: "dcgm-exporter", PausedAt: time.Now().Add(-time.Minute)},
		{PID: 320, StartTime: 7002, Comm: "gke-metrics-collector", PausedAt: time.Now().Add(-time.Minute)}, // Recycled PID (live starttime=9999)!
	}
	rawStranded, err := json.Marshal(stranded)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stateFile, rawStranded, 0o600); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	conts = nil
	mu.Unlock()

	recovered := mgr.RecoverStrandedCollectors(ctx)
	if recovered != 1 {
		t.Fatalf("RecoverStrandedCollectors = %d, want 1 (only starttime-matching PID 310)", recovered)
	}
	mu.Lock()
	gotRecoveredPIDs := slices.Clone(conts)
	mu.Unlock()
	if !slices.Equal(gotRecoveredPIDs, []int{310}) {
		t.Fatalf("crash recovery SIGCONT PIDs = %v, want [310] (recycled PID 320 must not be signaled)", gotRecoveredPIDs)
	}
	if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
		t.Fatalf("expected RecoverStrandedCollectors to remove state file, stat err = %v", err)
	}
}
