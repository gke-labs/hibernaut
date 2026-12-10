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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

func makeTestPodWithUIDAndGPUs(ns, name, uid string, gpus int) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       k8stypes.UID(uid),
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if gpus > 0 {
		p.Spec.Containers[0].Resources = corev1.ResourceRequirements{
			Limits: corev1.ResourceList{
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse(strconv.Itoa(gpus)),
			},
		}
	}
	return p
}

func TestPodResourcesVRAMAttributionCacheAndFallback(t *testing.T) {
	const mib = int64(1024 * 1024)
	const gib = int64(1024 * 1024 * 1024)

	origSamplesFn := queryHostGPUMemorySamplesFn
	origListAllFn := listAllPodGPUUUIDsFn
	origPodUUIDsFn := getPodGPUUUIDsFn
	origTotalFn := queryPerGPUMemoryTotalBytesFn
	origVRAMFn := queryPodVRAMUsedBytesFn
	origTTL := podVRAMCacheTTL
	origNowFn := podVRAMCacheNowFn
	origMeminfo := hostProcMeminfoPath
	origCgRoot := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origWriteMax := writeCgroupMemoryMaxFn
	t.Cleanup(func() {
		queryHostGPUMemorySamplesFn = origSamplesFn
		listAllPodGPUUUIDsFn = origListAllFn
		getPodGPUUUIDsFn = origPodUUIDsFn
		queryPerGPUMemoryTotalBytesFn = origTotalFn
		queryPodVRAMUsedBytesFn = origVRAMFn
		podVRAMCacheTTL = origTTL
		podVRAMCacheNowFn = origNowFn
		hostProcMeminfoPath = origMeminfo
		hostCgroupRootPath = origCgRoot
		resolveCgroupRootFromHostPIDFn = origResolveCg
		writeCgroupMemoryMaxFn = origWriteMax
		resetPodVRAMCacheForTest()
	})

	t.Run("ParseNvidiaSMICSVFourAndThreeColumns", func(t *testing.T) {
		raw := strings.Join([]string{
			"0, GPU-aaaa-0000, 12288, 81920",
			"1, GPU-bbbb-1111, 24576, 81920",
			"2, GPU-cccc-2222, 4096",
			"malformed-line",
		}, "\n")
		samples := parseNvidiaSMIGPUMemoryOutput(raw)
		if len(samples) != 3 {
			t.Fatalf("expected 3 parsed GPU samples, got %d: %+v", len(samples), samples)
		}
		if samples[0].uuid != "GPU-aaaa-0000" || samples[0].usedBytes != 12288*mib || samples[0].totalBytes != 81920*mib {
			t.Fatalf("unexpected sample[0]: %+v", samples[0])
		}
		if samples[2].uuid != "GPU-cccc-2222" || samples[2].usedBytes != 4096*mib || samples[2].totalBytes != 0 {
			t.Fatalf("unexpected 3-column sample[2]: %+v", samples[2])
		}
	})

	t.Run("ZeroGPUPodShortCircuitsWithoutNVMLOrPodResources", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		var smiCalls, podResCalls atomic.Int32
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			smiCalls.Add(1)
			return []gpuMemorySample{{idx: "0", uuid: "GPU-0", usedBytes: 10 * gib, totalBytes: 80 * gib}}, true
		}
		getPodGPUUUIDsFn = func(context.Context, *corev1.Pod) ([]string, error) {
			podResCalls.Add(1)
			return []string{"GPU-0"}, nil
		}

		if vram, ok := defaultQueryPodVRAMUsedBytes(context.Background(), nil, 1234); ok || vram != 0 {
			t.Fatalf("expected nil pod to short-circuit (0, false), got (%d, %v)", vram, ok)
		}
		cpuPod := makeTestPodWithUIDAndGPUs("default", "cpu-job-0", "uid-cpu-0", 0)
		if vram, ok := defaultQueryPodVRAMUsedBytes(context.Background(), cpuPod, 1234); ok || vram != 0 {
			t.Fatalf("expected 0-GPU pod to short-circuit (0, false), got (%d, %v)", vram, ok)
		}
		if smiCalls.Load() != 0 || podResCalls.Load() != 0 {
			t.Fatalf("expected zero nvidia-smi and PodResources calls for 0-GPU pods, got smi=%d podRes=%d",
				smiCalls.Load(), podResCalls.Load())
		}
	})

	t.Run("PodResourcesUUIDMappingAttributesExactCoPackedGPUs", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		samples := []gpuMemorySample{
			{idx: "0", uuid: "GPU-0000", usedBytes: 4 * gib, totalBytes: 96 * gib},
			{idx: "1", uuid: "GPU-1111", usedBytes: 80 * gib, totalBytes: 96 * gib},
			{idx: "2", uuid: "GPU-2222", usedBytes: 18 * gib, totalBytes: 96 * gib},
			{idx: "3", uuid: "GPU-3333", usedBytes: 22 * gib, totalBytes: 96 * gib},
			{idx: "4", uuid: "GPU-4444", usedBytes: 0, totalBytes: 96 * gib},
		}
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			return samples, true
		}
		uuidByPod := map[string][]string{
			"pod-small": {"GPU-0000"},
			"pod-two":   {"gpu-2222", "GPU-3333"}, // verify case-insensitive UUID matching
			"pod-idle":  {"GPU-4444"},
		}
		getPodGPUUUIDsFn = func(_ context.Context, pod *corev1.Pod) ([]string, error) {
			return uuidByPod[pod.Name], nil
		}

		podSmall := makeTestPodWithUIDAndGPUs("ml", "pod-small", "uid-small", 1)
		vramSmall, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podSmall, 0)
		if !ok || vramSmall != 4*gib {
			t.Fatalf("pod-small VRAM = (%d, %v), want (%d, true) (must not pick top-K 80 GiB GPU)", vramSmall, ok, 4*gib)
		}

		podTwo := makeTestPodWithUIDAndGPUs("ml", "pod-two", "uid-two", 2)
		vramTwo, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podTwo, 0)
		if !ok || vramTwo != 40*gib {
			t.Fatalf("pod-two VRAM = (%d, %v), want (%d, true)", vramTwo, ok, 40*gib)
		}

		// A pod whose allocated GPU reports 0 used bytes must NOT steal a neighbor's 80 GiB via top-K.
		podIdle := makeTestPodWithUIDAndGPUs("ml", "pod-idle", "uid-idle", 1)
		if vramIdle, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podIdle, 0); ok || vramIdle != 0 {
			t.Fatalf("pod-idle VRAM = (%d, %v), want (0, false)", vramIdle, ok)
		}
	})

	t.Run("PreNVMLPauseCacheServesCoPackedPodsWhilePausedWithoutNvidiaSMI", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		now := time.Unix(1790600000, 0)
		podVRAMCacheNowFn = func() time.Time { return now }
		podVRAMCacheTTL = 2 * time.Minute

		procDir := t.TempDir()
		binDir := t.TempDir()
		fakeDCGM := filepath.Join(binDir, "dcgm-exporter")
		if err := os.WriteFile(fakeDCGM, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFakeNVMLProcEntry(t, procDir, 410, "dcgm-exporter", fakeDCGM, 5555, "0::/system.slice/dcgm.service\n", nil)

		podA := makeTestPodWithUIDAndGPUs("ml", "copack-a", "uid-copack-a", 1)
		podB := makeTestPodWithUIDAndGPUs("ml", "copack-b", "uid-copack-b", 1)
		podC := makeTestPodWithUIDAndGPUs("ml", "copack-c", "uid-copack-c", 1)
		podCPU := makeTestPodWithUIDAndGPUs("ml", "cpu-side", "uid-cpu-side", 0)
		podDone := makeTestPodWithUIDAndGPUs("ml", "done-gpu", "uid-done-gpu", 1)
		podDone.Status.Phase = corev1.PodSucceeded
		podUncached := makeTestPodWithUIDAndGPUs("ml", "uncached-d", "uid-uncached-d", 1)

		var smiCalls atomic.Int32
		var smiCalledWhilePaused atomic.Bool
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			if IsAnyNVMLCollectorPauseActive() {
				smiCalledWhilePaused.Store(true)
			}
			smiCalls.Add(1)
			return []gpuMemorySample{
				{idx: "0", uuid: "GPU-A", usedBytes: 12 * gib, totalBytes: 80 * gib},
				{idx: "1", uuid: "GPU-B", usedBytes: 34 * gib, totalBytes: 80 * gib},
				{idx: "2", uuid: "GPU-C", usedBytes: 56 * gib, totalBytes: 80 * gib},
			}, true
		}
		getPodGPUUUIDsFn = func(_ context.Context, pod *corev1.Pod) ([]string, error) {
			switch pod.Name {
			case "copack-a":
				return []string{"GPU-A"}, nil
			case "copack-b":
				return []string{"GPU-B"}, nil
			case "copack-c":
				return []string{"GPU-C"}, nil
			default:
				return nil, nil
			}
		}

		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "a2-ultra-node-1",
				Labels: map[string]string{"node.kubernetes.io/instance-type": "a2-ultragpu-8g"},
			},
		}
		mgr := &nvmlCollectorPauseManager{
			mode:            nvmlPauseModeAuto,
			procRoot:        procDir,
			stateFilePath:   filepath.Join(t.TempDir(), "paused.json"),
			watchdogTimeout: 30 * time.Second,
			nodeName:        node.Name,
			clientset:       k8sfake.NewSimpleClientset(node),
			nodeGetterFn:    func(context.Context) (*corev1.Node, error) { return node, nil },
			podListerFn: func() ([]*corev1.Pod, error) {
				return []*corev1.Pod{podA, podB, podC, podCPU, podDone}, nil
			},
			killFn:  func(int, syscall.Signal) error { return nil },
			metrics: metrics.NewRegistry(false),
			log:     logr.Discard(),
		}

		release := mgr.PauseForPhase(context.Background(), "checkpoint", podA)
		defer release()

		if !IsAnyNVMLCollectorPauseActive() {
			t.Fatal("expected NVML collector pause to be active")
		}
		if smiCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 pre-pause nvidia-smi snapshot call, got %d", smiCalls.Load())
		}
		if smiCalledWhilePaused.Load() {
			t.Fatal("nvidia-smi was invoked while NVML collector pause was active")
		}

		// All 3 co-packed pods hit the pre-pause cache during active NVML pause with zero new nvidia-smi calls.
		for _, tc := range []struct {
			pod  *corev1.Pod
			want int64
		}{
			{podA, 12 * gib},
			{podB, 34 * gib},
			{podC, 56 * gib},
		} {
			got, ok := defaultQueryPodVRAMUsedBytes(context.Background(), tc.pod, 0)
			if !ok || got != tc.want {
				t.Fatalf("cached VRAM during NVML pause for %s = (%d, %v), want (%d, true)", tc.pod.Name, got, ok, tc.want)
			}
		}

		// Uncached pod misses cleanly without invoking nvidia-smi.
		if got, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podUncached, 0); ok || got != 0 {
			t.Fatalf("expected cache miss (0, false) for uncached pod during NVML pause, got (%d, %v)", got, ok)
		}
		if smiCalls.Load() != 1 {
			t.Fatalf("expected zero additional nvidia-smi calls during NVML pause, got total=%d", smiCalls.Load())
		}

		// Verify isolation: a recreated pod with the same Namespace/Name but new UID must NOT inherit old UID's cache.
		recreatedPodA := makeTestPodWithUIDAndGPUs("ml", "copack-a", "uid-copack-a-recreated", 1)
		if got, ok := defaultQueryPodVRAMUsedBytes(context.Background(), recreatedPodA, 0); ok || got != 0 {
			t.Fatalf("recreated pod with new UID inherited stale cache entry: (%d, %v)", got, ok)
		}

		// Verify expiry: advancing past podVRAMCacheTTL expires cached entries cleanly.
		now = now.Add(podVRAMCacheTTL + time.Second)
		if got, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podB, 0); ok || got != 0 {
			t.Fatalf("expected expired cache entry for podB to return (0, false), got (%d, %v)", got, ok)
		}
	})

	t.Run("StaticFallbackCapsAtMin192GiBAndDetectedGPUMemoryTotal", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		t.Setenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB", "")

		memFile := filepath.Join(t.TempDir(), "meminfo")
		_ = os.WriteFile(memFile, []byte("MemTotal: 536870912 kB\nMemAvailable: 536870912 kB\n"), 0o644)
		hostProcMeminfoPath = memFile

		writeCgroupMemoryMaxFn = func(path string, data []byte) error {
			return os.WriteFile(path, data, 0o644)
		}
		// Force static fallback path (VRAM usage unavailable).
		queryPodVRAMUsedBytesFn = func(context.Context, *corev1.Pod, int) (int64, bool) {
			return 0, false
		}

		runFallbackCase := func(name string, gpus int, detectedPerGPUTotal int64, envOverride string, wantReserved int64) {
			t.Helper()
			t.Run(name, func(t *testing.T) {
				resetPodVRAMCacheForTest()
				t.Setenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB", envOverride)
				queryPerGPUMemoryTotalBytesFn = func(context.Context, *corev1.Pod) int64 {
					return detectedPerGPUTotal
				}
				cgRoot := t.TempDir()
				hostCgroupRootPath = cgRoot
				podRel := "kubepods.slice/kubepods-podfb.slice"
				ctrRel := filepath.Join(podRel, "cri-containerd-fb.scope")
				if err := os.MkdirAll(filepath.Join(cgRoot, ctrRel), 0o755); err != nil {
					t.Fatal(err)
				}
				for _, rel := range []string{podRel, ctrRel} {
					_ = os.WriteFile(filepath.Join(cgRoot, rel, "memory.max"), []byte(strconv.FormatInt(16*gib, 10)+"\n"), 0o644)
					_ = os.WriteFile(filepath.Join(cgRoot, rel, "memory.current"), []byte(strconv.FormatInt(8*gib, 10)+"\n"), 0o644)
				}
				resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "/" + ctrRel, nil }

				agent := &HibernautAgent{
					cfg: &types.AgentConfig{NodeName: "gpu-node-fb"},
					rt:  &fakeTestRuntime{pid: 8001},
					log: logr.Discard(),
				}
				pod := makeTestPodWithUIDAndGPUs("default", "fb-pod", "uid-fb", gpus)
				entries := agent.elevateMemcgForEvacuation(context.Background(), pod, "ctr-fb")
				if len(entries) == 0 {
					t.Fatal("expected non-empty memcg elevation entries")
				}
				defer agent.restoreMemcgLimits(pod, entries)
				if agent.memcgReservedBytes != wantReserved {
					t.Fatalf("memcgReservedBytes = %d GiB, want %d GiB", agent.memcgReservedBytes/gib, wantReserved/gib)
				}
			})
		}

		// L4 24 GiB -> T=24, pad=max(4,2,6)=6 -> 30 GiB
		runFallbackCase("L4_24GiB_1GPU", 1, 24*gib, "", 30*gib)
		// 2x H100 80 GiB -> T=160, pad=max(4,4,40)=40 -> 200 GiB
		runFallbackCase("H100_80GiB_2GPU", 2, 80*gib, "", 200*gib)
		// Future 256 GiB default capped at 192 GiB maxBound
		runFallbackCase("Future_256GiB_CappedAt192GiB", 1, 256*gib, "", 192*gib)
		// Unknown total falls back to 192 GiB maxBound
		runFallbackCase("UnknownTotal_FallsBackTo192GiB", 1, 0, "", 192*gib)
		// Explicit narrow override (40 GiB) wins over 80 GiB GPU total
		runFallbackCase("ExplicitNarrowEnvOverrideWins", 1, 80*gib, "40", 40*gib)
		// Explicit wide override (256 GiB) is honored on 288 GiB GPU (never pinned at 192 GiB)
		runFallbackCase("ExplicitWideEnvOverrideOn288GiB", 1, 288*gib, "256", 256*gib)
		// Explicit wide override (256 GiB) on 180 GiB GPU -> T=180, pad=45 -> 225 GiB
		runFallbackCase("ExplicitWideEnvOverrideOn180GiB", 1, 180*gib, "256", 225*gib)

		// Invariant check: padded static fallback is ALWAYS >= known-VRAM elevation at VRAM == gpuMemTotal.
		for _, inv := range []struct {
			name        string
			gpus        int64
			gpuMemTotal int64
			envOverride string
		}{
			{"1xL4_24GiB", 1, 24 * gib, ""},
			{"1xH100_80GiB", 1, 80 * gib, ""},
			{"8xH100_80GiB", 8, 80 * gib, ""},
			{"1xB200_180GiB", 1, 180 * gib, ""},
			{"1x288GiB_Override256", 1, 288 * gib, "256"},
		} {
			t.Run("InvariantFallbackGEKnownVRAM_"+inv.name, func(t *testing.T) {
				t.Setenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB", inv.envOverride)
				queryPerGPUMemoryTotalBytesFn = func(context.Context, *corev1.Pod) int64 {
					return inv.gpuMemTotal
				}
				maxBound := inv.gpus * resolveMemcgPerGPUEvacuationBytes()
				usedAtFull := inv.gpus * inv.gpuMemTotal
				knownPad := max(max(int64(4*gib), requiredPodCgroupCaptureHeadroom(inv.gpus)), usedAtFull/4)
				knownPathBytes := min(maxBound, pageAlign4K(usedAtFull+knownPad))
				fallbackBytes := resolveCaptureStaticFallbackMemcgBytes(context.Background(), makeTestPodWithUIDAndGPUs("default", "inv-pod", "uid-inv", int(inv.gpus)), inv.gpus, maxBound)
				if fallbackBytes < knownPathBytes {
					t.Fatalf("%s: static fallback %d GiB < known-VRAM path at full VRAM %d GiB",
						inv.name, fallbackBytes/gib, knownPathBytes/gib)
				}
			})
		}
	})

	t.Run("StaleVRAMCacheRejectedOutsideActivePauseSession", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		now := time.Unix(1790700000, 0)
		podVRAMCacheNowFn = func() time.Time { return now }
		podVRAMCacheTTL = 2 * time.Minute
		queryPodVRAMUsedBytesFn = defaultQueryPodVRAMUsedBytes
		getPodGPUUUIDsFn = nil

		procDir := t.TempDir()
		binDir := t.TempDir()
		fakeDCGM := filepath.Join(binDir, "dcgm-exporter")
		if err := os.WriteFile(fakeDCGM, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFakeNVMLProcEntry(t, procDir, 510, "dcgm-exporter", fakeDCGM, 6666, "0::/system.slice/dcgm.service\n", nil)

		podA := makeTestPodWithUIDAndGPUs("ml", "stale-a", "uid-stale-a", 1)
		podB := makeTestPodWithUIDAndGPUs("ml", "stale-b", "uid-stale-b", 1)

		var includePodB atomic.Bool
		includePodB.Store(true)
		var smiShouldFail atomic.Bool
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			if smiShouldFail.Load() {
				return nil, false
			}
			return []gpuMemorySample{
				{idx: "0", uuid: "GPU-SA", usedBytes: 12 * gib, totalBytes: 80 * gib},
				{idx: "1", uuid: "GPU-SB", usedBytes: 10 * gib, totalBytes: 80 * gib},
			}, true
		}
		listAllPodGPUUUIDsFn = func(context.Context) (map[string]cuda.PodGPUAllocation, error) {
			m := map[string]cuda.PodGPUAllocation{
				"ml/stale-a": {ByContainer: map[string][]string{"trainer": {"GPU-SA"}}, AllUUIDs: []string{"GPU-SA"}},
			}
			if includePodB.Load() {
				m["ml/stale-b"] = cuda.PodGPUAllocation{ByContainer: map[string][]string{"trainer": {"GPU-SB"}}, AllUUIDs: []string{"GPU-SB"}}
			}
			return m, nil
		}

		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "a2-ultra-stale-1",
				Labels: map[string]string{"node.kubernetes.io/instance-type": "a2-ultragpu-8g"},
			},
		}
		mgr := &nvmlCollectorPauseManager{
			mode:            nvmlPauseModeAuto,
			procRoot:        procDir,
			stateFilePath:   filepath.Join(t.TempDir(), "paused-stale.json"),
			watchdogTimeout: 30 * time.Second,
			nodeName:        node.Name,
			clientset:       k8sfake.NewSimpleClientset(node),
			nodeGetterFn:    func(context.Context) (*corev1.Node, error) { return node, nil },
			podListerFn:     func() ([]*corev1.Pod, error) { return []*corev1.Pod{podA, podB}, nil },
			killFn:          func(int, syscall.Signal) error { return nil },
			metrics:         metrics.NewRegistry(false),
			log:             logr.Discard(),
		}

		// Session 1 caches both podA and podB.
		release1 := mgr.PauseForPhase(context.Background(), "checkpoint", podA)
		if v, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podB, 0); !ok || v != 10*gib {
			release1()
			t.Fatalf("session 1 cached podB = (%d, %v), want (%d, true)", v, ok, 10*gib)
		}
		release1()

		// Outside pause window, nvidia-smi failure MUST NOT return stale cached podB (10 GiB).
		smiShouldFail.Store(true)
		now = now.Add(5 * time.Second)
		if v, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podB, 0); ok || v != 0 {
			t.Fatalf("unpaused nvidia-smi failure served stale cached podB = (%d, %v), want (0, false)", v, ok)
		}

		// Session 2 caches only podA (podB absent from session 2 snapshot); session 1's podB entry must NOT match session 2.
		smiShouldFail.Store(false)
		includePodB.Store(false)
		release2 := mgr.PauseForPhase(context.Background(), "checkpoint", podA)
		defer release2()
		if v, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podA, 0); !ok || v != 12*gib {
			t.Fatalf("session 2 podA = (%d, %v), want (%d, true)", v, ok, 12*gib)
		}
		if v, ok := defaultQueryPodVRAMUsedBytes(context.Background(), podB, 0); ok || v != 0 {
			t.Fatalf("session 2 served stale session-1 podB cache entry = (%d, %v), want (0, false)", v, ok)
		}
	})

	t.Run("SharedSampleBatchesPodResourcesOutsideMemcgMuAndNoDoubleNvidiaSMI", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		t.Setenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB", "")
		now := time.Unix(1790800000, 0)
		podVRAMCacheNowFn = func() time.Time { return now }
		queryPodVRAMUsedBytesFn = defaultQueryPodVRAMUsedBytes
		queryPerGPUMemoryTotalBytesFn = defaultQueryPerGPUMemoryTotalBytes
		getPodGPUUUIDsFn = nil

		memFile := filepath.Join(t.TempDir(), "meminfo")
		_ = os.WriteFile(memFile, []byte("MemTotal: 1073741824 kB\nMemAvailable: 1073741824 kB\n"), 0o644)
		hostProcMeminfoPath = memFile
		writeCgroupMemoryMaxFn = func(path string, data []byte) error {
			return os.WriteFile(path, data, 0o644)
		}

		cgRoot := t.TempDir()
		hostCgroupRootPath = cgRoot
		const podCount = 8
		pods := make([]*corev1.Pod, podCount)
		samples := make([]gpuMemorySample, podCount)
		allocMap := make(map[string]cuda.PodGPUAllocation, podCount)
		for i := 0; i < podCount; i++ {
			pods[i] = makeTestPodWithUIDAndGPUs("ml", fmt.Sprintf("copack-%d", i), fmt.Sprintf("uid-cp-%d", i), 1)
			uuid := fmt.Sprintf("GPU-cp-%04d", i)
			samples[i] = gpuMemorySample{idx: strconv.Itoa(i), uuid: uuid, usedBytes: int64(8+i) * gib, totalBytes: 80 * gib}
			allocMap[fmt.Sprintf("ml/copack-%d", i)] = cuda.PodGPUAllocation{
				ByContainer: map[string][]string{"trainer": {uuid}},
				AllUUIDs:    []string{uuid},
			}
			podRel := fmt.Sprintf("kubepods.slice/kubepods-podcp%d.slice", i)
			ctrRel := filepath.Join(podRel, fmt.Sprintf("cri-containerd-cp%d.scope", i))
			if err := os.MkdirAll(filepath.Join(cgRoot, ctrRel), 0o755); err != nil {
				t.Fatal(err)
			}
			for _, rel := range []string{podRel, ctrRel} {
				_ = os.WriteFile(filepath.Join(cgRoot, rel, "memory.max"), []byte(strconv.FormatInt(16*gib, 10)+"\n"), 0o644)
				_ = os.WriteFile(filepath.Join(cgRoot, rel, "memory.current"), []byte(strconv.FormatInt(8*gib, 10)+"\n"), 0o644)
			}
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			idx := pid - 9000
			return fmt.Sprintf("/kubepods.slice/kubepods-podcp%d.slice/cri-containerd-cp%d.scope", idx, idx), nil
		}

		agent := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "gpu-node-batch"},
			rt:  &fakeTestRuntime{pid: 9000},
			log: logr.Discard(),
		}

		var smiCalls, listCalls atomic.Int32
		var memcgMuHeldDuringSMI atomic.Bool
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			if agent.memcgMu.TryLock() {
				agent.memcgMu.Unlock()
			} else {
				memcgMuHeldDuringSMI.Store(true)
			}
			smiCalls.Add(1)
			time.Sleep(20 * time.Millisecond)
			return samples, true
		}
		listAllPodGPUUUIDsFn = func(context.Context) (map[string]cuda.PodGPUAllocation, error) {
			listCalls.Add(1)
			return allocMap, nil
		}

		var wg sync.WaitGroup
		for i := 0; i < podCount; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				entries := agent.elevateMemcgForEvacuation(context.Background(), pods[idx], fmt.Sprintf("ctr-cp-%d", idx))
				if len(entries) > 0 {
					agent.restoreMemcgLimits(pods[idx], entries)
				}
			}(i)
		}
		wg.Wait()

		if memcgMuHeldDuringSMI.Load() {
			t.Fatal("a.memcgMu was held while executing nvidia-smi / PodResources query")
		}
		if smiCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 shared nvidia-smi call across 8 concurrent co-packed captures, got %d", smiCalls.Load())
		}
		if listCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 batched PodResources List call across 8 concurrent co-packed captures, got %d", listCalls.Load())
		}

		// Verify no double nvidia-smi invocation on failure.
		resetPodVRAMCacheForTest()
		var failSMICalls atomic.Int32
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			failSMICalls.Add(1)
			return nil, false
		}
		entries := agent.elevateMemcgForEvacuation(context.Background(), pods[0], "ctr-fail")
		if len(entries) > 0 {
			agent.restoreMemcgLimits(pods[0], entries)
		}
		if failSMICalls.Load() != 1 {
			t.Fatalf("expected exactly 1 nvidia-smi attempt on failure (no fallback re-query), got %d", failSMICalls.Load())
		}
	})

	t.Run("PauseForPhaseZeroCandidatesSkipsPrePauseSampling", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		getPodGPUUUIDsFn = nil
		var smiCalls, listCalls atomic.Int32
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			smiCalls.Add(1)
			return []gpuMemorySample{{idx: "0", uuid: "GPU-0", usedBytes: 10 * gib, totalBytes: 80 * gib}}, true
		}
		listAllPodGPUUUIDsFn = func(context.Context) (map[string]cuda.PodGPUAllocation, error) {
			listCalls.Add(1)
			return nil, nil
		}
		mgr := &nvmlCollectorPauseManager{
			mode:            nvmlPauseModeAlways,
			procRoot:        t.TempDir(), // empty proc dir -> 0 eligible collector candidates
			stateFilePath:   filepath.Join(t.TempDir(), "paused-empty.json"),
			watchdogTimeout: 30 * time.Second,
			nodeName:        "empty-node",
			podListerFn: func() ([]*corev1.Pod, error) {
				return []*corev1.Pod{makeTestPodWithUIDAndGPUs("ml", "p0", "u0", 1)}, nil
			},
			killFn:  func(int, syscall.Signal) error { return nil },
			metrics: metrics.NewRegistry(false),
			log:     logr.Discard(),
		}
		release := mgr.PauseForPhase(context.Background(), "checkpoint", makeTestPodWithUIDAndGPUs("ml", "p0", "u0", 1))
		release()
		if smiCalls.Load() != 0 || listCalls.Load() != 0 {
			t.Fatalf("expected 0 pre-pause sampling calls when len(candidates)==0, got smi=%d list=%d", smiCalls.Load(), listCalls.Load())
		}
	})

	t.Run("NVMLSamplerGatePreventsNvidiaSMIOverlapWithPauseActive", func(t *testing.T) {
		resetPodVRAMCacheForTest()
		podVRAMCacheNowFn = time.Now
		podVRAMCacheTTL = 2 * time.Minute
		queryPodVRAMUsedBytesFn = defaultQueryPodVRAMUsedBytes
		getPodGPUUUIDsFn = nil

		procDir := t.TempDir()
		binDir := t.TempDir()
		fakeDCGM := filepath.Join(binDir, "dcgm-exporter")
		if err := os.WriteFile(fakeDCGM, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFakeNVMLProcEntry(t, procDir, 610, "dcgm-exporter", fakeDCGM, 7777, "0::/system.slice/dcgm.service\n", nil)

		const podCount = 4
		pods := make([]*corev1.Pod, podCount)
		samples := make([]gpuMemorySample, podCount)
		allocMap := make(map[string]cuda.PodGPUAllocation, podCount)
		for i := 0; i < podCount; i++ {
			pods[i] = makeTestPodWithUIDAndGPUs("ml", fmt.Sprintf("race-pod-%d", i), fmt.Sprintf("uid-race-%d", i), 1)
			uuid := fmt.Sprintf("GPU-race-%d", i)
			samples[i] = gpuMemorySample{idx: strconv.Itoa(i), uuid: uuid, usedBytes: int64(10+i) * gib, totalBytes: 80 * gib}
			allocMap[fmt.Sprintf("ml/race-pod-%d", i)] = cuda.PodGPUAllocation{
				ByContainer: map[string][]string{"trainer": {uuid}},
				AllUUIDs:    []string{uuid},
			}
		}

		var (
			inFlightSMI     atomic.Int32
			smiPauseOverlap atomic.Int32
			stopSMIOverlap  atomic.Int32
			totalSMICalls   atomic.Int32
		)
		queryHostGPUMemorySamplesFn = func(context.Context) ([]gpuMemorySample, bool) {
			inFlightSMI.Add(1)
			defer inFlightSMI.Add(-1)
			totalSMICalls.Add(1)
			if IsAnyNVMLCollectorPauseActive() {
				smiPauseOverlap.Add(1)
			}
			time.Sleep(2 * time.Millisecond)
			if IsAnyNVMLCollectorPauseActive() {
				smiPauseOverlap.Add(1)
			}
			return samples, true
		}
		listAllPodGPUUUIDsFn = func(context.Context) (map[string]cuda.PodGPUAllocation, error) {
			return allocMap, nil
		}

		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "a2-ultra-race-1",
				Labels: map[string]string{"node.kubernetes.io/instance-type": "a2-ultragpu-8g"},
			},
		}
		mgr := &nvmlCollectorPauseManager{
			mode:            nvmlPauseModeAlways,
			procRoot:        procDir,
			stateFilePath:   filepath.Join(t.TempDir(), "paused-race.json"),
			watchdogTimeout: 30 * time.Second,
			nodeName:        node.Name,
			clientset:       k8sfake.NewSimpleClientset(node),
			nodeGetterFn:    func(context.Context) (*corev1.Node, error) { return node, nil },
			podListerFn:     func() ([]*corev1.Pod, error) { return pods, nil },
			killFn: func(_ int, sig syscall.Signal) error {
				if sig == syscall.SIGSTOP && inFlightSMI.Load() > 0 {
					stopSMIOverlap.Add(1)
				}
				return nil
			},
			metrics: metrics.NewRegistry(false),
			log:     logr.Discard(),
		}

		var wg sync.WaitGroup
		stopCh := make(chan struct{})
		// 6 concurrent VRAM sampler goroutines expiring shared cache to repeatedly hit nvidia-smi.
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				pod := pods[idx%podCount]
				for {
					select {
					case <-stopCh:
						return
					default:
					}
					sharedGPUSampleMu.Lock()
					sharedGPUSampleCached = sharedHostGPUSample{}
					sharedGPUSampleMu.Unlock()
					_, _ = defaultQueryPodVRAMUsedBytes(context.Background(), pod, 0)
				}
			}(g)
		}
		// 4 concurrent pause/release goroutines stressing the PauseForPhase <-> sampler RW gate.
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				pod := pods[idx%podCount]
				for iter := 0; iter < 12; iter++ {
					rel := mgr.PauseForPhase(context.Background(), "checkpoint", pod)
					time.Sleep(2 * time.Millisecond)
					rel()
					time.Sleep(1 * time.Millisecond)
				}
			}(g)
		}

		time.Sleep(180 * time.Millisecond)
		close(stopCh)
		wg.Wait()

		if smiPauseOverlap.Load() > 0 {
			t.Fatalf("detected %d overlaps between nvidia-smi and IsAnyNVMLCollectorPauseActive()==true", smiPauseOverlap.Load())
		}
		if stopSMIOverlap.Load() > 0 {
			t.Fatalf("detected %d SIGSTOP calls while nvidia-smi was still in flight", stopSMIOverlap.Load())
		}
		if totalSMICalls.Load() == 0 {
			t.Fatal("expected concurrency stress test to execute live nvidia-smi calls")
		}
	})
}

func makeTestHibernautCR(ns, name string, gen int64, annotations map[string]string, status map[string]interface{}) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       name,
				"namespace":  ns,
				"generation": gen,
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": name,
			},
			"status": status,
		},
	}
	if len(annotations) > 0 {
		obj.SetAnnotations(annotations)
	}
	return obj
}

func assertWake(t *testing.T, wakeCh chan struct{}, wantWake bool, desc string) {
	t.Helper()
	select {
	case <-wakeCh:
		if !wantWake {
			t.Fatalf("%s: unexpected reconcile wake", desc)
		}
	default:
		if wantWake {
			t.Fatalf("%s: expected immediate reconcile wake, got none", desc)
		}
	}
}

func TestHibernautInformerWakeFilter(t *testing.T) {
	podIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	localRunningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-local-abc",
			Namespace: "team-a",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				annMigrationName: "job-local",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-local"},
	}
	localPendingRestorePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-pending-xyz",
			Namespace: "team-a",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				annMigrationName: "job-pending",
				annRestoreFrom:   pendingRestorePrefix + "01aa-snap-1",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-local"},
	}
	remotePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-remote-abc",
			Namespace: "team-a",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				annMigrationName: "job-remote",
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-other"},
	}
	for _, p := range []*corev1.Pod{localRunningPod, localPendingRestorePod, remotePod} {
		if err := podIndexer.Add(p); err != nil {
			t.Fatal(err)
		}
	}

	agent := &HibernautAgent{
		cfg:               &types.AgentConfig{NodeName: "node-local"},
		nodeName:          "node-local",
		podLister:         corelisters.NewPodLister(podIndexer),
		podInformerSynced: func() bool { return true },
		reconcileWakeCh:   make(chan struct{}, 1),
		log:               logr.Discard(),
	}
	handler := agent.hibernautInformerEventHandler()

	// 1. Drop cases: remote CR add/update/delete never wake this node.
	remoteCR := makeTestHibernautCR("team-a", "job-remote", 1, nil, map[string]interface{}{
		"phase":       "Running",
		"currentNode": "node-other",
	})
	handler.OnAdd(remoteCR, false)
	assertWake(t, agent.reconcileWakeCh, false, "remote CR add")

	remoteCRUpdated := makeTestHibernautCR("team-a", "job-remote", 2,
		map[string]string{annTriggerPreemption: "true"},
		map[string]interface{}{
			"phase":          "Migrating",
			"currentNode":    "node-other",
			"lastSnapshotID": "01aa-snap-remote",
		})
	handler.OnUpdate(remoteCR, remoteCRUpdated)
	assertWake(t, agent.reconcileWakeCh, false, "remote CR update with trigger-preemption and phase transition")

	handler.OnDelete(remoteCRUpdated)
	assertWake(t, agent.reconcileWakeCh, false, "remote CR delete")

	// 2. Drop cases: local CR resync / message-only / GC stats / unrelated annotation updates.
	localCR := makeTestHibernautCR("team-a", "job-local", 1,
		map[string]string{"example.com/note": "v1"},
		map[string]interface{}{
			"phase":              "Running",
			"currentNode":        "node-local",
			"activePod":          "job-local-abc",
			"message":            "running",
			"lastTransitionTime": "2026-12-07T00:00:00Z",
			"gcDeletedSnapshots": int64(1),
		})
	localCRNoop := localCR.DeepCopy()
	localCRNoop.SetResourceVersion("42")
	handler.OnUpdate(localCR, localCRNoop)
	assertWake(t, agent.reconcileWakeCh, false, "local CR resync resourceVersion-only update")

	localCRStatusNoise := localCR.DeepCopy()
	localCRStatusNoise.SetAnnotations(map[string]string{"example.com/note": "v2"})
	_ = unstructured.SetNestedField(localCRStatusNoise.Object, "updated heartbeat message", "status", "message")
	_ = unstructured.SetNestedField(localCRStatusNoise.Object, "2026-12-07T00:01:00Z", "status", "lastTransitionTime")
	_ = unstructured.SetNestedField(localCRStatusNoise.Object, int64(2), "status", "gcDeletedSnapshots")
	handler.OnUpdate(localCR, localCRStatusNoise)
	assertWake(t, agent.reconcileWakeCh, false, "local CR irrelevant message/GC/annotation update")

	// 3. Wake cases: local CR add, trigger-preemption, pending-restore commit via podLister,
	//    live-tail inProgressSnapshotID, spec generation bump, deletionTimestamp, and delete.
	handler.OnAdd(localCR, false)
	assertWake(t, agent.reconcileWakeCh, true, "local CR add")

	localCRTrigger := localCR.DeepCopy()
	localCRTrigger.SetAnnotations(map[string]string{annTriggerPreemption: "true"})
	handler.OnUpdate(localCR, localCRTrigger)
	assertWake(t, agent.reconcileWakeCh, true, "local CR trigger-preemption=true")

	// Pending restore on node-local while CR still shows currentNode=node-source and empty targetNode:
	// MUST match via local podLister and wake immediately on snapshot commit!
	pendingOld := makeTestHibernautCR("team-a", "job-pending", 1, nil, map[string]interface{}{
		"phase":                "Snapshotting",
		"currentNode":          "node-source",
		"targetNode":           "",
		"inProgressSnapshotID": "01aa-snap-1",
	})
	pendingCommitted := makeTestHibernautCR("team-a", "job-pending", 1, nil, map[string]interface{}{
		"phase":                "Migrating",
		"currentNode":          "node-source",
		"targetNode":           "",
		"inProgressSnapshotID": "",
		"lastSnapshotID":       "01aa-snap-1",
	})
	handler.OnUpdate(pendingOld, pendingCommitted)
	assertWake(t, agent.reconcileWakeCh, true, "pending-restore CR snapshot commit matched by local podLister")

	localCRSpecBump := localCR.DeepCopy()
	localCRSpecBump.SetGeneration(2)
	handler.OnUpdate(localCR, localCRSpecBump)
	assertWake(t, agent.reconcileWakeCh, true, "local CR generation/spec change")

	localCRDeleting := localCR.DeepCopy()
	nowMeta := metav1.Now()
	localCRDeleting.SetDeletionTimestamp(&nowMeta)
	handler.OnUpdate(localCR, localCRDeleting)
	assertWake(t, agent.reconcileWakeCh, true, "local CR deletionTimestamp set")

	localCRExhausted := localCR.DeepCopy()
	_ = unstructured.SetNestedField(localCRExhausted.Object, "01aa-snap-old", "status", "exhaustedSnapshotID")
	handler.OnUpdate(localCR, localCRExhausted)
	assertWake(t, agent.reconcileWakeCh, true, "local CR exhaustedSnapshotID change")

	handler.OnDelete(localCR)
	assertWake(t, agent.reconcileWakeCh, true, "local CR direct delete")

	handler.OnDelete(cache.DeletedFinalStateUnknown{Key: "team-a/job-local", Obj: localCR})
	assertWake(t, agent.reconcileWakeCh, true, "local CR tombstone delete")

	// 4. End-to-end startInformers test with fake clientset + fake dynamic client.
	t.Run("EndToEndStartInformersFiltersRemoteAndWakesLocal", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cs := k8sfake.NewSimpleClientset(localRunningPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
			remoteCR.DeepCopy(),
			localCR.DeepCopy(),
		)
		e2eAgent := &HibernautAgent{
			cfg:             &types.AgentConfig{NodeName: "node-local"},
			nodeName:        "node-local",
			clientset:       cs,
			dynClient:       dyn,
			reconcileWakeCh: make(chan struct{}, 1),
			log:             logr.Discard(),
		}
		e2eAgent.startInformers(ctx)

		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if e2eAgent.podInformerSynced != nil && e2eAgent.podInformerSynced() &&
				e2eAgent.hibernautInformerSynced != nil && e2eAgent.hibernautInformerSynced() {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if e2eAgent.podInformerSynced == nil || !e2eAgent.podInformerSynced() ||
			e2eAgent.hibernautInformerSynced == nil || !e2eAgent.hibernautInformerSynced() {
			t.Fatal("timed out waiting for agent informers to sync")
		}
		// Drain initial sync wake from local pod / local CR add.
		time.Sleep(40 * time.Millisecond)
		select {
		case <-e2eAgent.reconcileWakeCh:
		default:
		}

		// Mutate remote CR -> must NOT wake reconcileWakeCh.
		remMut := remoteCR.DeepCopy()
		remMut.SetAnnotations(map[string]string{annTriggerPreemption: "true"})
		if _, err := dyn.Resource(hibernautGVR).Namespace("team-a").Update(ctx, remMut, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update remote CR: %v", err)
		}
		select {
		case <-e2eAgent.reconcileWakeCh:
			t.Fatal("remote CR update woke agent reconcileWakeCh")
		case <-time.After(120 * time.Millisecond):
		}

		// Mutate local CR with trigger-preemption -> MUST wake reconcileWakeCh immediately.
		locMut := localCR.DeepCopy()
		locMut.SetAnnotations(map[string]string{annTriggerPreemption: "true"})
		if _, err := dyn.Resource(hibernautGVR).Namespace("team-a").Update(ctx, locMut, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update local CR: %v", err)
		}
		select {
		case <-e2eAgent.reconcileWakeCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("local CR trigger-preemption update did not wake agent reconcileWakeCh (node=%s)", fmt.Sprint(e2eAgent.effectiveNodeName()))
		}
	})
}
