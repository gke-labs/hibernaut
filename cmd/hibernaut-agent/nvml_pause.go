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
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

type nvmlPauseMode string

const (
	nvmlPauseModeAuto   nvmlPauseMode = "auto"
	nvmlPauseModeAlways nvmlPauseMode = "always"
	nvmlPauseModeOff    nvmlPauseMode = "off"

	defaultPausedNVMLStateFilePath    = "/run/hibernaut/paused-nvml-collectors.json"
	defaultNVMLPauseWatchdogTimeout   = 75 * time.Second
	defaultNVMLCheckpointWindowMargin = 55 * time.Second // 40s expected pause + 15s safety margin
	defaultNVMLRestoreWindowMargin    = 36 * time.Second // 21s expected pause + 15s safety margin
	nvmlNodeCacheTTL                  = 2 * time.Minute
	prePauseVRAMSnapshotBudget        = 1500 * time.Millisecond
)

// Strict allowlist of NVML telemetry collector binaries that may be paused during
// CUDA DtoH checkpoint and CUDA HtoD restore windows.
// NEVER include nvidia-gpu-device-plugin or any scheduling/allocation binary.
var allowedNVMLCollectorBinaries = []string{
	"dcgm-exporter",
	"nvidia-metrics-collector",
	"gke-metrics-collector",
}

var (
	globalNVMLPauseActiveCount atomic.Int32
	globalNVMLPauseGenSeq      atomic.Uint64
	globalNVMLActivePauseGen   atomic.Uint64
	// nvmlSamplerGateMu coordinates live elevation-time nvidia-smi sampling (RLock)
	// with NVML collector pause activation (Lock) so PauseForPhase always drains any
	// in-flight nvidia-smi call before setting pauseActive=true and issuing SIGSTOP.
	nvmlSamplerGateMu sync.RWMutex
)

func init() {
	cuda.SetNvidiaSMIGuard(IsAnyNVMLCollectorPauseActive)
}

// IsAnyNVMLCollectorPauseActive reports whether any NVML collector pause session
// is currently active in this agent process.
func IsAnyNVMLCollectorPauseActive() bool {
	return globalNVMLPauseActiveCount.Load() > 0
}

func activeNVMLPauseSessionGen() uint64 {
	if !IsAnyNVMLCollectorPauseActive() {
		return 0
	}
	return globalNVMLActivePauseGen.Load()
}

func parseNVMLCollectorPauseMode(raw string, log logr.Logger) nvmlPauseMode {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", "auto":
		return nvmlPauseModeAuto
	case "always", "true", "1", "yes", "on":
		return nvmlPauseModeAlways
	case "off", "false", "0", "no":
		return nvmlPauseModeOff
	default:
		log.Info("WARNING: Unrecognized HIBERNAUT_PAUSE_NVML_COLLECTORS value; defaulting to auto", "value", raw)
		return nvmlPauseModeAuto
	}
}

type pausedNVMLCollectorEntry struct {
	PID       int       `json:"pid"`
	StartTime uint64    `json:"starttime"`
	Comm      string    `json:"comm"`
	PausedAt  time.Time `json:"pausedAt"`
}

type nvmlCollectorPauseManager struct {
	mode             nvmlPauseMode
	procRoot         string
	stateFilePath    string
	watchdogTimeout  time.Duration
	checkpointWindow time.Duration
	restoreWindow    time.Duration
	nodeName         string
	clientset        kubernetes.Interface
	podListerFn      func() ([]*corev1.Pod, error)
	nodeGetterFn     func(ctx context.Context) (*corev1.Node, error)
	killFn           func(pid int, sig syscall.Signal) error
	metrics          *metrics.Registry
	log              logr.Logger

	mu               sync.Mutex
	pauseActive      atomic.Bool
	refCount         int
	sessionGen       uint64
	activePhase      string
	pausedAt         time.Time
	pausedEntries    []pausedNVMLCollectorEntry
	watchdogTimer    *time.Timer
	watchdogDeadline time.Time

	nodeCacheMu sync.Mutex
	cachedNode  *corev1.Node
	cachedAt    time.Time
}

func newNVMLCollectorPauseManagerFromAgent(a *HibernautAgent) *nvmlCollectorPauseManager {
	log := logr.Discard()
	var cs kubernetes.Interface
	var nodeName string
	var reg *metrics.Registry
	if a != nil {
		log = a.log
		cs = a.clientset
		nodeName = a.effectiveNodeName()
		reg = a.metrics
	}
	mode := parseNVMLCollectorPauseMode(os.Getenv("HIBERNAUT_PAUSE_NVML_COLLECTORS"), log)
	if (a != nil && a.isCPUNodeClass()) || (a == nil && isCPUNodeClassEnv()) {
		mode = nvmlPauseModeOff
	}
	m := &nvmlCollectorPauseManager{
		mode:             mode,
		procRoot:         agentProcRootPath,
		stateFilePath:    defaultPausedNVMLStateFilePath,
		watchdogTimeout:  defaultNVMLPauseWatchdogTimeout,
		checkpointWindow: defaultNVMLCheckpointWindowMargin,
		restoreWindow:    defaultNVMLRestoreWindowMargin,
		nodeName:         nodeName,
		clientset:        cs,
		killFn:           syscall.Kill,
		metrics:          reg,
		log:              log,
	}
	if a != nil {
		m.podListerFn = func() ([]*corev1.Pod, error) {
			if a.podLister != nil {
				return a.podLister.List(labels.Everything())
			}
			return nil, nil
		}
		m.nodeGetterFn = func(ctx context.Context) (*corev1.Node, error) {
			nName := a.effectiveNodeName()
			if a.clientset == nil || nName == "" {
				return nil, nil
			}
			getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			return a.clientset.CoreV1().Nodes().Get(getCtx, nName, metav1.GetOptions{})
		}
	}
	return m
}

func (m *nvmlCollectorPauseManager) IsActive() bool {
	if m == nil {
		return false
	}
	return m.pauseActive.Load()
}

func (m *nvmlCollectorPauseManager) setPauseActiveLocked(active bool) {
	wasActive := m.pauseActive.Swap(active)
	if active && !wasActive {
		globalNVMLPauseActiveCount.Add(1)
	} else if !active && wasActive {
		if globalNVMLPauseActiveCount.Add(-1) <= 0 {
			globalNVMLActivePauseGen.Store(0)
		}
	}
}

func (m *nvmlCollectorPauseManager) effectiveProcRoot() string {
	cand := strings.TrimSpace(m.procRoot)
	if cand == "" {
		cand = "/host/proc"
	}
	if info, err := os.Stat(cand); err == nil && info.IsDir() {
		return cand
	}
	return "/proc"
}

func (m *nvmlCollectorPauseManager) effectiveStateFilePath() string {
	if p := strings.TrimSpace(m.stateFilePath); p != "" {
		return p
	}
	return defaultPausedNVMLStateFilePath
}

func (m *nvmlCollectorPauseManager) effectiveWatchdogTimeout() time.Duration {
	if m != nil && m.watchdogTimeout > 0 {
		return m.watchdogTimeout
	}
	return defaultNVMLPauseWatchdogTimeout
}

func (m *nvmlCollectorPauseManager) requiredWindowForPhase(phase string) time.Duration {
	var phaseWindow time.Duration
	if strings.EqualFold(strings.TrimSpace(phase), "restore") {
		if m != nil && m.restoreWindow > 0 {
			phaseWindow = m.restoreWindow
		} else {
			phaseWindow = defaultNVMLRestoreWindowMargin
		}
	} else {
		if m != nil && m.checkpointWindow > 0 {
			phaseWindow = m.checkpointWindow
		} else {
			phaseWindow = defaultNVMLCheckpointWindowMargin
		}
	}
	// A paused collector may remain SIGSTOPped up to the watchdog bound
	// if checkpoint or restore stalls, so requiredWindow is always at least the
	// effective watchdog timeout.
	if wdTimeout := m.effectiveWatchdogTimeout(); wdTimeout > phaseWindow {
		return wdTimeout
	}
	return phaseWindow
}

func (m *nvmlCollectorPauseManager) getNodeCached(ctx context.Context) *corev1.Node {
	if m.nodeGetterFn == nil {
		return nil
	}
	m.nodeCacheMu.Lock()
	if m.cachedNode != nil && time.Since(m.cachedAt) < nvmlNodeCacheTTL {
		n := m.cachedNode
		m.nodeCacheMu.Unlock()
		return n
	}
	m.nodeCacheMu.Unlock()

	node, err := m.nodeGetterFn(ctx)
	if err != nil || node == nil {
		return nil
	}
	m.nodeCacheMu.Lock()
	m.cachedNode = node
	m.cachedAt = time.Now()
	m.nodeCacheMu.Unlock()
	return node
}

func isA100SXM480GBNode(node *corev1.Node, procRoot string) bool {
	if node != nil && len(node.Labels) > 0 {
		for _, k := range []string{
			"node.kubernetes.io/instance-type",
			"beta.kubernetes.io/instance-type",
			"cloud.google.com/gke-Machine-Type",
			"cloud.google.com/machine-family",
		} {
			val := strings.ToLower(strings.TrimSpace(node.Labels[k]))
			if strings.HasPrefix(val, "a2-ultragpu-") {
				return true
			}
		}
		for _, k := range []string{
			"nvidia.com/gpu.product",
			"cloud.google.com/gke-accelerator",
			"cloud.google.com/gke-gpu-driver-version",
		} {
			val := strings.ToLower(strings.TrimSpace(node.Labels[k]))
			if strings.Contains(val, "a100-sxm4-80gb") || val == "nvidia-a100-80gb" {
				return true
			}
		}
	}
	if procRoot != "" {
		if matches, err := filepath.Glob(filepath.Join(procRoot, "driver/nvidia/gpus/*/information")); err == nil {
			for _, infoPath := range matches {
				raw, rErr := os.ReadFile(infoPath)
				if rErr != nil {
					continue
				}
				if strings.Contains(strings.ToUpper(string(raw)), "A100-SXM4-80GB") {
					return true
				}
			}
		}
	}
	return false
}

func countRequestedPodGPUs(pod *corev1.Pod) int64 {
	if pod == nil {
		return 0
	}
	const gpuRes = corev1.ResourceName("nvidia.com/gpu")
	var appTotal int64
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		var cGPU int64
		if q, ok := c.Resources.Requests[gpuRes]; ok && q.Value() > cGPU {
			cGPU = q.Value()
		}
		if q, ok := c.Resources.Limits[gpuRes]; ok && q.Value() > cGPU {
			cGPU = q.Value()
		}
		appTotal += cGPU
	}
	var maxInit int64
	for i := range pod.Spec.InitContainers {
		ic := &pod.Spec.InitContainers[i]
		var icGPU int64
		if q, ok := ic.Resources.Requests[gpuRes]; ok && q.Value() > icGPU {
			icGPU = q.Value()
		}
		if q, ok := ic.Resources.Limits[gpuRes]; ok && q.Value() > icGPU {
			icGPU = q.Value()
		}
		if icGPU > maxInit {
			maxInit = icGPU
		}
	}
	return max(appTotal, maxInit)
}

func (m *nvmlCollectorPauseManager) shouldActivate(ctx context.Context, pod *corev1.Pod) bool {
	if m == nil {
		return false
	}
	switch m.mode {
	case nvmlPauseModeOff:
		return false
	case nvmlPauseModeAlways:
		return true
	default:
		procRoot := m.effectiveProcRoot()
		node := m.getNodeCached(ctx)
		if !isA100SXM480GBNode(node, procRoot) {
			return false
		}
		podGPUs := countRequestedPodGPUs(pod)
		return podGPUs > 0
	}
}

func matchAllowedNVMLCollector(procRoot string, pid int) (string, bool) {
	if pid <= 1 || pid == os.Getpid() {
		return "", false
	}
	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	commBytes, err := os.ReadFile(filepath.Join(pidDir, "comm"))
	if err != nil {
		return "", false
	}
	comm := strings.TrimSpace(string(commBytes))
	if comm == "" {
		return "", false
	}
	exeTarget, err := os.Readlink(filepath.Join(pidDir, "exe"))
	if err != nil {
		return "", false
	}
	exeTarget = strings.TrimSuffix(strings.TrimSpace(exeTarget), " (deleted)")
	exeBase := filepath.Base(exeTarget)
	for _, allowed := range allowedNVMLCollectorBinaries {
		if exeBase != allowed {
			continue
		}
		// Linux truncates /proc/<pid>/comm to TASK_COMM_LEN-1 (15 bytes); accept
		// either the full binary name or its 15-byte kernel-truncated prefix while
		// requiring exact basename match on /proc/<pid>/exe.
		truncPrefix := allowed
		if len(truncPrefix) > 15 {
			truncPrefix = truncPrefix[:15]
		}
		if comm == allowed || comm == truncPrefix {
			return allowed, true
		}
	}
	return "", false
}

func readProcStatStartTimeAt(procRoot string, pid int) (uint64, bool) {
	if pid <= 1 {
		return 0, false
	}
	rawBytes, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, false
	}
	raw := string(rawBytes)
	lastParen := strings.LastIndexByte(raw, ')')
	if lastParen < 0 || lastParen+1 >= len(raw) {
		return 0, false
	}
	fields := strings.Fields(raw[lastParen+1:])
	if len(fields) <= 19 {
		return 0, false
	}
	st, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || st == 0 {
		return 0, false
	}
	return st, true
}

func stripContainerRuntimePrefix(containerID string) string {
	trimmed := strings.TrimSpace(containerID)
	if idx := strings.Index(trimmed, "://"); idx >= 0 {
		return strings.TrimSpace(trimmed[idx+3:])
	}
	return trimmed
}

type containerProbeMatch struct {
	podRef        string
	containerName string
	livenessProbe *corev1.Probe
	startupProbe  *corev1.Probe
}

func findContainerProbesForCgroup(cgroupContent string, pods []*corev1.Pod) (containerProbeMatch, bool) {
	for _, pod := range pods {
		if pod == nil {
			continue
		}
		for _, cs := range pod.Status.ContainerStatuses {
			cid := stripContainerRuntimePrefix(cs.ContainerID)
			if cid == "" || !strings.Contains(cgroupContent, cid) {
				continue
			}
			for i := range pod.Spec.Containers {
				if pod.Spec.Containers[i].Name == cs.Name {
					var startup *corev1.Probe
					if pod.Spec.Containers[i].StartupProbe != nil && (cs.Started == nil || !*cs.Started) {
						startup = pod.Spec.Containers[i].StartupProbe
					}
					return containerProbeMatch{
						podRef:        pod.Namespace + "/" + pod.Name,
						containerName: cs.Name,
						livenessProbe: pod.Spec.Containers[i].LivenessProbe,
						startupProbe:  startup,
					}, true
				}
			}
		}
		for _, ics := range pod.Status.InitContainerStatuses {
			cid := stripContainerRuntimePrefix(ics.ContainerID)
			if cid == "" || !strings.Contains(cgroupContent, cid) {
				continue
			}
			for i := range pod.Spec.InitContainers {
				if pod.Spec.InitContainers[i].Name == ics.Name {
					var startup *corev1.Probe
					if pod.Spec.InitContainers[i].StartupProbe != nil && (ics.Started == nil || !*ics.Started) {
						startup = pod.Spec.InitContainers[i].StartupProbe
					}
					return containerProbeMatch{
						podRef:        pod.Namespace + "/" + pod.Name,
						containerName: ics.Name,
						livenessProbe: pod.Spec.InitContainers[i].LivenessProbe,
						startupProbe:  startup,
					}, true
				}
			}
		}
	}
	return containerProbeMatch{}, false
}

// computeProbeSafetyWindow calculates the conservative worst-case survival window
// max(failureThreshold-1, 0)*periodSeconds + timeoutSeconds using standard Kubernetes
// probe defaults (periodSeconds=10, timeoutSeconds=1, failureThreshold=3) when unset.
func computeProbeSafetyWindow(probe *corev1.Probe) time.Duration {
	if probe == nil {
		return 0
	}
	periodSec := int64(probe.PeriodSeconds)
	if periodSec <= 0 {
		periodSec = 10
	}
	timeoutSec := int64(probe.TimeoutSeconds)
	if timeoutSec <= 0 {
		timeoutSec = 1
	}
	failureThreshold := int64(probe.FailureThreshold)
	if failureThreshold <= 0 {
		failureThreshold = 3
	}
	windowSec := max(failureThreshold-1, 0)*periodSec + timeoutSec
	return time.Duration(windowSec) * time.Second
}

func parseWatchdogUsecFromEnviron(rawEnviron []byte) (time.Duration, bool) {
	for _, entry := range strings.Split(string(rawEnviron), "\x00") {
		val, ok := strings.CutPrefix(entry, "WATCHDOG_USEC=")
		if !ok {
			continue
		}
		usec, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
		if err == nil && usec > 0 {
			return time.Duration(usec) * time.Microsecond, true
		}
	}
	return 0, false
}

func (m *nvmlCollectorPauseManager) checkCollectorWindowSafe(procRoot string, pid int, daemonName string, requiredWindow time.Duration, pods []*corev1.Pod) (bool, string) {
	cgroupBytes, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		return true, ""
	}
	cgroupStr := string(cgroupBytes)
	if strings.Contains(cgroupStr, "kubepods") {
		if match, ok := findContainerProbesForCgroup(cgroupStr, pods); ok {
			if match.livenessProbe != nil {
				livenessWindow := computeProbeSafetyWindow(match.livenessProbe)
				if livenessWindow < requiredWindow {
					m.log.Info("Skipping NVML collector pause because container livenessProbe window is shorter than required safety window",
						"daemon", daemonName,
						"pid", pid,
						"pod", match.podRef,
						"container", match.containerName,
						"livenessWindow", livenessWindow.String(),
						"requiredWindow", requiredWindow.String(),
					)
					return false, fmt.Sprintf("%s(pid=%d, livenessProbeWindow=%s<%s)", daemonName, pid, livenessWindow, requiredWindow)
				}
			}
			if match.startupProbe != nil {
				startupWindow := computeProbeSafetyWindow(match.startupProbe)
				if startupWindow < requiredWindow {
					m.log.Info("Skipping NVML collector pause because container startupProbe window is shorter than required safety window",
						"daemon", daemonName,
						"pid", pid,
						"pod", match.podRef,
						"container", match.containerName,
						"startupWindow", startupWindow.String(),
						"requiredWindow", requiredWindow.String(),
					)
					return false, fmt.Sprintf("%s(pid=%d, startupProbeWindow=%s<%s)", daemonName, pid, startupWindow, requiredWindow)
				}
			}
		}
		return true, ""
	}
	if strings.Contains(cgroupStr, ".service") {
		if envBytes, envErr := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "environ")); envErr == nil {
			if wdWindow, ok := parseWatchdogUsecFromEnviron(envBytes); ok && wdWindow < requiredWindow {
				m.log.Info("Skipping NVML collector pause because systemd WATCHDOG_USEC window is shorter than required safety window",
					"daemon", daemonName,
					"pid", pid,
					"watchdogWindow", wdWindow.String(),
					"requiredWindow", requiredWindow.String(),
				)
				return false, fmt.Sprintf("%s(pid=%d, watchdogWindow=%s<%s)", daemonName, pid, wdWindow, requiredWindow)
			}
		}
	}
	return true, ""
}

func (m *nvmlCollectorPauseManager) discoverEligibleCollectors(procRoot string, requiredWindow time.Duration) ([]pausedNVMLCollectorEntry, []string) {
	dirEntries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil, nil
	}
	var pods []*corev1.Pod
	if m.podListerFn != nil {
		pods, _ = m.podListerFn()
	}
	now := time.Now().UTC()
	var out []pausedNVMLCollectorEntry
	var skipped []string
	for _, de := range dirEntries {
		if !de.IsDir() {
			continue
		}
		pid, pErr := strconv.Atoi(de.Name())
		if pErr != nil || pid <= 1 {
			continue
		}
		daemonName, ok := matchAllowedNVMLCollector(procRoot, pid)
		if !ok {
			continue
		}
		startTime, stOK := readProcStatStartTimeAt(procRoot, pid)
		if !stOK {
			continue
		}
		if safe, skipReason := m.checkCollectorWindowSafe(procRoot, pid, daemonName, requiredWindow, pods); !safe {
			if skipReason != "" {
				skipped = append(skipped, skipReason)
			}
			continue
		}
		out = append(out, pausedNVMLCollectorEntry{
			PID:       pid,
			StartTime: startTime,
			Comm:      daemonName,
			PausedAt:  now,
		})
	}
	slices.SortFunc(out, func(a, b pausedNVMLCollectorEntry) int {
		return cmp.Compare(a.PID, b.PID)
	})
	slices.Sort(skipped)
	return out, skipped
}

func writePausedNVMLStateFile(statePath string, entries []pausedNVMLCollectorEntry) error {
	if err := os.MkdirAll(filepath.Dir(statePath), 0o755); err != nil {
		return err
	}
	raw, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	return writeFileAtomicSameDir(statePath, raw, 0o600)
}

func formatPausedCollectorSummary(entries []pausedNVMLCollectorEntry) string {
	parts := make([]string, 0, len(entries))
	for _, e := range entries {
		parts = append(parts, fmt.Sprintf("%s(pid=%d)", e.Comm, e.PID))
	}
	return strings.Join(parts, ", ")
}

func (m *nvmlCollectorPauseManager) observePauseMetric(phase string, dur time.Duration) {
	p := cmp.Or(strings.ToLower(strings.TrimSpace(phase)), "checkpoint")
	sec := max(0.0, dur.Seconds())
	metrics.ObserveNVMLCollectorPause(p, sec)
	if m.metrics != nil && m.metrics != metrics.Default() {
		m.metrics.ObserveNVMLCollectorPause(p, sec)
	}
}

func (m *nvmlCollectorPauseManager) PauseForPhase(ctx context.Context, phase string, pod *corev1.Pod) func() {
	if m == nil {
		return func() {}
	}
	normPhase := "checkpoint"
	if strings.EqualFold(strings.TrimSpace(phase), "restore") {
		normPhase = "restore"
	}
	if !m.shouldActivate(ctx, pod) {
		return func() {}
	}

	m.mu.Lock()
	if m.refCount > 0 {
		m.refCount++
		wdTimeout := m.effectiveWatchdogTimeout()
		newDeadline := time.Now().Add(wdTimeout)
		if newDeadline.After(m.watchdogDeadline) {
			m.watchdogDeadline = newDeadline
		}
		if m.watchdogTimer != nil {
			m.watchdogTimer.Reset(max(time.Millisecond, time.Until(m.watchdogDeadline)))
		}
		gen := m.sessionGen
		m.mu.Unlock()
		var releaseOnce sync.Once
		return func() {
			releaseOnce.Do(func() {
				m.releaseSession(gen)
			})
		}
	}

	procRoot := m.effectiveProcRoot()
	reqWindow := m.requiredWindowForPhase(normPhase)
	candidates, skipped := m.discoverEligibleCollectors(procRoot, reqWindow)
	if len(candidates) == 0 {
		nodeName := m.nodeName
		m.mu.Unlock()
		if len(skipped) > 0 {
			skippedSummary := strings.Join(skipped, "; ")
			msg := fmt.Sprintf("Skipped pausing all discovered NVML telemetry collectors [%s] on node %s during CUDA %s phase because probe or watchdog window is shorter than %s",
				skippedSummary, cmp.Or(nodeName, "local"), normPhase, reqWindow.Round(time.Millisecond))
			m.log.Info("WARNING: Skipped pausing all discovered NVML telemetry collectors due to short probe or watchdog window",
				"phase", normPhase,
				"requiredWindow", reqWindow.String(),
				"skippedCollectors", skippedSummary,
			)
			if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
				evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonNVMLCollectorsSkipped, msg, nodeRef)
				cancel()
			}
		}
		return func() {}
	}

	statePath := m.effectiveStateFilePath()
	if err := writePausedNVMLStateFile(statePath, candidates); err != nil {
		m.log.Error(err, "Failed to persist paused NVML collector state file before SIGSTOP; skipping collector pause", "path", statePath)
		m.mu.Unlock()
		return func() {}
	}

	// Acquire the exclusive NVML sampler gate so any in-flight elevation-time
	// nvidia-smi exits before we capture one bounded pre-pause VRAM snapshot,
	// flip pauseActive=true, and SIGSTOP NVML collectors.
	nvmlSamplerGateMu.Lock()
	if !IsAnyNVMLCollectorPauseActive() {
		nextGlobalGen := globalNVMLPauseGenSeq.Add(1)
		var localPods []*corev1.Pod
		if m.podListerFn != nil {
			localPods, _ = m.podListerFn()
		}
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		prePauseCtx, prePauseCancel := context.WithTimeout(baseCtx, prePauseVRAMSnapshotBudget)
		cachePodsVRAMBeforeNVMLPauseLocked(prePauseCtx, pod, localPods, nextGlobalGen)
		prePauseCancel()
		globalNVMLActivePauseGen.Store(nextGlobalGen)
	}
	m.setPauseActiveLocked(true)
	nvmlSamplerGateMu.Unlock()

	killFn := m.killFn
	if killFn == nil {
		killFn = syscall.Kill
	}
	stopped := make([]pausedNVMLCollectorEntry, 0, len(candidates))
	for _, entry := range candidates {
		liveST, ok := readProcStatStartTimeAt(procRoot, entry.PID)
		if !ok || liveST != entry.StartTime {
			continue
		}
		if err := killFn(entry.PID, syscall.SIGSTOP); err == nil {
			stopped = append(stopped, entry)
		}
	}
	if len(stopped) == 0 {
		_ = os.Remove(statePath)
		m.setPauseActiveLocked(false)
		m.mu.Unlock()
		return func() {}
	}
	if len(stopped) < len(candidates) {
		_ = writePausedNVMLStateFile(statePath, stopped)
	}

	m.sessionGen++
	gen := m.sessionGen
	m.refCount = 1
	m.activePhase = normPhase
	m.pausedAt = time.Now()
	m.pausedEntries = stopped
	wdTimeout := m.effectiveWatchdogTimeout()
	m.watchdogDeadline = time.Now().Add(wdTimeout)
	m.watchdogTimer = time.AfterFunc(wdTimeout, func() {
		m.handleWatchdogTimeout(gen, wdTimeout)
	})
	summary := formatPausedCollectorSummary(stopped)
	nodeName := m.nodeName
	m.mu.Unlock()

	msg := fmt.Sprintf("Paused NVML telemetry collectors [%s] on node %s during CUDA %s phase", summary, cmp.Or(nodeName, "local"), normPhase)
	m.log.Info("Paused NVML telemetry collectors for CUDA phase", "phase", normPhase, "collectors", summary)
	if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
		evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonNVMLCollectorsPaused, msg, nodeRef)
		cancel()
	}

	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			m.releaseSession(gen)
		})
	}
}

func (m *nvmlCollectorPauseManager) resumeEntriesVerifiedLocked(procRoot string, entries []pausedNVMLCollectorEntry) []pausedNVMLCollectorEntry {
	killFn := m.killFn
	if killFn == nil {
		killFn = syscall.Kill
	}
	var resumed []pausedNVMLCollectorEntry
	for _, entry := range entries {
		liveST, ok := readProcStatStartTimeAt(procRoot, entry.PID)
		if !ok || liveST != entry.StartTime {
			continue
		}
		if err := killFn(entry.PID, syscall.SIGCONT); err == nil {
			resumed = append(resumed, entry)
		}
	}
	return resumed
}

func (m *nvmlCollectorPauseManager) releaseSession(gen uint64) {
	m.mu.Lock()
	if m.refCount <= 0 || m.sessionGen != gen {
		m.mu.Unlock()
		return
	}
	m.refCount--
	if m.refCount > 0 {
		m.mu.Unlock()
		return
	}
	if m.watchdogTimer != nil {
		m.watchdogTimer.Stop()
		m.watchdogTimer = nil
	}
	procRoot := m.effectiveProcRoot()
	entries := slices.Clone(m.pausedEntries)
	phase := m.activePhase
	elapsed := time.Since(m.pausedAt)
	m.pausedEntries = nil
	resumed := m.resumeEntriesVerifiedLocked(procRoot, entries)
	_ = os.Remove(m.effectiveStateFilePath())
	m.setPauseActiveLocked(false)
	nodeName := m.nodeName
	m.mu.Unlock()

	m.observePauseMetric(phase, elapsed)
	summary := formatPausedCollectorSummary(entries)
	resumedSummary := formatPausedCollectorSummary(resumed)
	msg := fmt.Sprintf("Resumed NVML telemetry collectors [%s] on node %s after %s (%s phase)",
		cmp.Or(resumedSummary, summary), cmp.Or(nodeName, "local"), elapsed.Round(time.Millisecond), phase)
	m.log.Info("Resumed NVML telemetry collectors after CUDA phase",
		"phase", phase,
		"collectors", cmp.Or(resumedSummary, summary),
		"duration", elapsed.Round(time.Millisecond).String(),
	)
	if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
		evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonNVMLCollectorsResumed, msg, nodeRef)
		cancel()
	}
}

func (m *nvmlCollectorPauseManager) handleWatchdogTimeout(gen uint64, timeout time.Duration) {
	m.mu.Lock()
	if m.refCount <= 0 || m.sessionGen != gen {
		m.mu.Unlock()
		return
	}
	if rem := time.Until(m.watchdogDeadline); rem > 0 {
		m.watchdogTimer = time.AfterFunc(rem, func() {
			m.handleWatchdogTimeout(gen, timeout)
		})
		m.mu.Unlock()
		return
	}
	m.refCount = 0
	m.watchdogTimer = nil
	m.watchdogDeadline = time.Time{}
	procRoot := m.effectiveProcRoot()
	entries := slices.Clone(m.pausedEntries)
	phase := m.activePhase
	elapsed := time.Since(m.pausedAt)
	m.pausedEntries = nil
	resumed := m.resumeEntriesVerifiedLocked(procRoot, entries)
	_ = os.Remove(m.effectiveStateFilePath())
	m.setPauseActiveLocked(false)
	nodeName := m.nodeName
	m.mu.Unlock()

	m.observePauseMetric(phase, elapsed)
	summary := cmp.Or(formatPausedCollectorSummary(resumed), formatPausedCollectorSummary(entries))
	msg := fmt.Sprintf("Watchdog (%s) auto-resumed NVML telemetry collectors [%s] on node %s after %s (%s phase)",
		timeout.Round(time.Millisecond), summary, cmp.Or(nodeName, "local"), elapsed.Round(time.Millisecond), phase)
	m.log.Error(nil, "NVML collector pause watchdog fired; forced SIGCONT on paused collectors",
		"phase", phase,
		"watchdogTimeout", timeout.String(),
		"collectors", summary,
		"duration", elapsed.Round(time.Millisecond).String(),
	)
	if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
		evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonNVMLCollectorsResumed, msg, nodeRef)
		cancel()
	}
}

// RecoverStrandedCollectors inspects the persistent state file on agent startup
// or when the node is idle and sends starttime-verified SIGCONT to any collector
// stranded by a prior crash.
func (m *nvmlCollectorPauseManager) RecoverStrandedCollectors(ctx context.Context) int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	if m.refCount > 0 || m.pauseActive.Load() {
		m.mu.Unlock()
		return 0
	}
	statePath := m.effectiveStateFilePath()
	raw, err := os.ReadFile(statePath)
	if err != nil {
		m.mu.Unlock()
		return 0
	}
	var entries []pausedNVMLCollectorEntry
	if uErr := json.Unmarshal(raw, &entries); uErr != nil {
		m.log.Error(uErr, "Removing unreadable paused NVML collector state file", "path", statePath)
		_ = os.Remove(statePath)
		m.mu.Unlock()
		return 0
	}
	procRoot := m.effectiveProcRoot()
	resumed := m.resumeEntriesVerifiedLocked(procRoot, entries)
	_ = os.Remove(statePath)
	nodeName := m.nodeName
	m.mu.Unlock()

	if len(resumed) > 0 {
		summary := formatPausedCollectorSummary(resumed)
		msg := fmt.Sprintf("Recovered stranded NVML telemetry collectors [%s] on node %s via SIGCONT sweep", summary, cmp.Or(nodeName, "local"))
		m.log.Info("Recovered stranded NVML telemetry collectors from state file", "collectors", summary, "path", statePath)
		if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
			evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonNVMLCollectorsResumed, msg, nodeRef)
			cancel()
		}
	}
	return len(resumed)
}

func (a *HibernautAgent) ensureNVMLPauseManager() *nvmlCollectorPauseManager {
	if a == nil {
		return nil
	}
	a.nvmlPauseInitMu.Lock()
	defer a.nvmlPauseInitMu.Unlock()
	if a.nvmlPause == nil {
		a.nvmlPause = newNVMLCollectorPauseManagerFromAgent(a)
	}
	return a.nvmlPause
}

// IsNVMLCollectorPauseActive reports whether NVML collectors are currently paused on this agent/node.
func (a *HibernautAgent) IsNVMLCollectorPauseActive() bool {
	if a != nil && a.nvmlPause != nil && a.nvmlPause.IsActive() {
		return true
	}
	return IsAnyNVMLCollectorPauseActive()
}

// Shutdown stops any active watchdog timer, sends starttime-verified SIGCONT to any
// currently paused NVML telemetry collectors, clears in-memory pause state and the
// persistent state file, and runs a belt-and-suspenders stranded-collector sweep
// before agent exit.
func (m *nvmlCollectorPauseManager) Shutdown(ctx context.Context) int {
	if m == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.watchdogTimer != nil {
		m.watchdogTimer.Stop()
		m.watchdogTimer = nil
	}
	hadActive := m.refCount > 0 || len(m.pausedEntries) > 0 || m.pauseActive.Load()
	m.sessionGen++
	entries := slices.Clone(m.pausedEntries)
	phase := m.activePhase
	pausedAt := m.pausedAt
	procRoot := m.effectiveProcRoot()
	statePath := m.effectiveStateFilePath()
	nodeName := m.nodeName

	m.refCount = 0
	m.activePhase = ""
	m.pausedAt = time.Time{}
	m.pausedEntries = nil

	var resumed []pausedNVMLCollectorEntry
	if len(entries) > 0 {
		resumed = m.resumeEntriesVerifiedLocked(procRoot, entries)
	}
	if hadActive {
		_ = os.Remove(statePath)
		m.setPauseActiveLocked(false)
	}
	m.mu.Unlock()

	if hadActive && len(entries) > 0 {
		var elapsed time.Duration
		if !pausedAt.IsZero() {
			elapsed = time.Since(pausedAt)
		}
		m.observePauseMetric(phase, elapsed)
		summary := cmp.Or(formatPausedCollectorSummary(resumed), formatPausedCollectorSummary(entries))
		msg := fmt.Sprintf("Resumed NVML telemetry collectors [%s] on node %s during agent shutdown after %s (%s phase)",
			summary, cmp.Or(nodeName, "local"), elapsed.Round(time.Millisecond), cmp.Or(phase, "checkpoint"))
		m.log.Info("Resumed paused NVML telemetry collectors during agent shutdown",
			"phase", cmp.Or(phase, "checkpoint"),
			"collectors", summary,
			"duration", elapsed.Round(time.Millisecond).String(),
		)
		if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
			evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			events.Emit(evCtx, m.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonNVMLCollectorsResumed, msg, nodeRef)
			cancel()
		}
	}

	recovered := m.RecoverStrandedCollectors(ctx)
	return len(resumed) + recovered
}

func (a *HibernautAgent) shutdownNVMLPauseManager(ctx context.Context) int {
	if a == nil || a.isCPUNodeClass() {
		return 0
	}
	if mgr := a.ensureNVMLPauseManager(); mgr != nil {
		return mgr.Shutdown(ctx)
	}
	return 0
}

func (a *HibernautAgent) recoverStrandedNVMLCollectorsIfIdle(ctx context.Context) {
	if a == nil || a.isCPUNodeClass() {
		return
	}
	a.mu.Lock()
	busy := len(a.activeCaptures) > 0 || len(a.activeRestores) > 0
	a.mu.Unlock()
	if busy {
		return
	}
	if mgr := a.ensureNVMLPauseManager(); mgr != nil {
		mgr.RecoverStrandedCollectors(ctx)
	}
}
