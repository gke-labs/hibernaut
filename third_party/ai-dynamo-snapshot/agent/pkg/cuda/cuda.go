// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// Package cuda provides CUDA checkpoint and restore operations.
package cuda

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"k8s.io/client-go/kubernetes"
	podresourcesv1 "k8s.io/kubelet/pkg/apis/podresources/v1"

	"github.com/ai-dynamo/snapshot/api/compat"
)

const (
	nvidiaGPUResource  = "nvidia.com/gpu"
	nvidiaGPUDRADriver = "gpu.nvidia.com"

	// HelperBinaryName is the cuda-checkpoint-helper executable name.
	HelperBinaryName = "cuda-checkpoint-helper"
	// DefaultHelperBinaryPath is the agent-side cuda-checkpoint-helper absolute path.
	// In the placeholder namespace pass filepath.Join(bundleDir, HelperBinaryName) instead.
	DefaultHelperBinaryPath = "/usr/local/bin/" + HelperBinaryName

	// nvidiaSMITimeout is what the agent bounds every nsenter nvidia-smi call
	// by. The agent's own context carries no deadline, so a hung one would block
	// the worker for good and cost the node every restore that followed.
	nvidiaSMITimeout = 30 * time.Second
)

var podResourcesSocketPath = "/var/lib/kubelet/pod-resources/kubelet.sock"

var gpuUUIDPattern = regexp.MustCompile(`^GPU-[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$`)

type CheckpointPhaseTimings struct {
	LockDuration             time.Duration
	CheckpointDuration       time.Duration
	TotalDuration            time.Duration
	PerPIDLockDuration       map[int]time.Duration
	PerPIDCheckpointDuration map[int]time.Duration
}

type RestorePhaseTimings struct {
	RestoreDuration       time.Duration
	UnlockDuration        time.Duration
	TotalDuration         time.Duration
	PerPIDRestoreDuration map[int]time.Duration
	PerPIDUnlockDuration  map[int]time.Duration
}

const (
	// CUDACheckpointConcurrencyEnvVar bounds concurrent cuda-checkpoint-helper
	// --action checkpoint and --action restore invocations per node. Values <= 0
	// or unset mean unlimited concurrency.
	CUDACheckpointConcurrencyEnvVar = "HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY"

	filterProcessesMaxConcurrency = 16

	containerGPUCacheTTL        = 6 * time.Hour
	containerGPUCacheMaxEntries = 256
)

type cachedContainerGPUs struct {
	pid        int
	visibleKey string
	gpus       compat.GPUInfo
	migChecked bool
	cachedAt   time.Time
}

var (
	containerGPUCacheMu sync.RWMutex
	containerGPUCache   = map[string]cachedContainerGPUs{}
)

func visibleDevicesCacheKey(env []string) string {
	val := VisibleDevicesValue(env)
	if val == nil {
		return "<unset>"
	}
	return "set:" + *val
}

func cloneGPUDevice(dev compat.GPUDevice) compat.GPUDevice {
	if dev.NUMANode != nil {
		n := *dev.NUMANode
		dev.NUMANode = &n
	}
	return dev
}

func cloneGPUInfo(in compat.GPUInfo) compat.GPUInfo {
	devices := make([]compat.GPUDevice, len(in.Devices))
	for i, dev := range in.Devices {
		devices[i] = cloneGPUDevice(dev)
	}
	return compat.GPUInfo{
		DriverVersion: in.DriverVersion,
		Devices:       devices,
	}
}

// CacheContainerGPUs stores a non-empty container GPU discovery result keyed by
// containerID so subsequent checkpoints of the same container skip PodResources
// and nsenter nvidia-smi calls.
func CacheContainerGPUs(containerID string, pid int, env []string, gpus compat.GPUInfo, migChecked bool) {
	if containerID == "" || len(gpus.Devices) == 0 {
		return
	}
	now := time.Now()
	containerGPUCacheMu.Lock()
	defer containerGPUCacheMu.Unlock()
	for k, entry := range containerGPUCache {
		if now.Sub(entry.cachedAt) > containerGPUCacheTTL {
			delete(containerGPUCache, k)
		}
	}
	if len(containerGPUCache) >= containerGPUCacheMaxEntries {
		var oldestKey string
		var oldestAt time.Time
		for k, entry := range containerGPUCache {
			if oldestKey == "" || entry.cachedAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = entry.cachedAt
			}
		}
		if oldestKey != "" {
			delete(containerGPUCache, oldestKey)
		}
	}
	containerGPUCache[containerID] = cachedContainerGPUs{
		pid:        pid,
		visibleKey: visibleDevicesCacheKey(env),
		gpus:       cloneGPUInfo(gpus),
		migChecked: migChecked,
		cachedAt:   now,
	}
}

// LookupCachedContainerGPUs returns a cached non-empty GPUInfo for containerID
// when the container init PID (if non-zero in both cache and lookup) and
// NVIDIA_VISIBLE_DEVICES selection still match.
func LookupCachedContainerGPUs(containerID string, pid int, env []string) (compat.GPUInfo, bool, bool) {
	if containerID == "" {
		return compat.GPUInfo{}, false, false
	}
	now := time.Now()
	visKey := visibleDevicesCacheKey(env)
	containerGPUCacheMu.RLock()
	entry, ok := containerGPUCache[containerID]
	containerGPUCacheMu.RUnlock()
	if !ok {
		return compat.GPUInfo{}, false, false
	}
	if now.Sub(entry.cachedAt) > containerGPUCacheTTL ||
		entry.visibleKey != visKey ||
		(entry.pid > 0 && pid > 0 && entry.pid != pid) ||
		len(entry.gpus.Devices) == 0 {
		InvalidateContainerGPUs(containerID)
		return compat.GPUInfo{}, false, false
	}
	return cloneGPUInfo(entry.gpus), entry.migChecked, true
}

// InvalidateContainerGPUs removes any cached GPU discovery entry for containerID.
func InvalidateContainerGPUs(containerID string) {
	if containerID == "" {
		return
	}
	containerGPUCacheMu.Lock()
	delete(containerGPUCache, containerID)
	containerGPUCacheMu.Unlock()
}

func cudaCheckpointConcurrencyLimit() int {
	raw := strings.TrimSpace(os.Getenv(CUDACheckpointConcurrencyEnvVar))
	if raw == "" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// GetPodGPUUUIDs resolves GPU UUIDs for a pod/container from kubelet
// PodResources (nvidia.com/gpu entries in GetDevices()).
func GetPodGPUUUIDs(ctx context.Context, podName, podNamespace, containerName string) ([]string, error) {
	if podName == "" || podNamespace == "" {
		return nil, nil
	}

	conn, err := grpc.NewClient(
		"unix://"+podResourcesSocketPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := podresourcesv1.NewPodResourcesListerClient(conn)
	resp, err := client.List(ctx, &podresourcesv1.ListPodResourcesRequest{})
	if err != nil {
		return nil, err
	}

	var uuids []string
	for _, pod := range resp.GetPodResources() {
		if pod.GetName() != podName || pod.GetNamespace() != podNamespace {
			continue
		}
		for _, container := range pod.GetContainers() {
			if containerName != "" && container.GetName() != containerName {
				continue
			}
			for _, device := range container.GetDevices() {
				if device.GetResourceName() == nvidiaGPUResource {
					for _, rawID := range device.GetDeviceIds() {
						if resolved := resolvePodResourceDeviceID(rawID); resolved != "" {
							uuids = append(uuids, resolved)
						}
					}
				}
			}

		}
	}

	return sortGPUUUIDsByPCIBusOrder(uuids), nil
}

// PodGPUAllocation holds the GPU UUIDs allocated to a single Pod in kubelet
// PodResources, grouped by container name and aggregated across the Pod.
type PodGPUAllocation struct {
	ByContainer map[string][]string
	AllUUIDs    []string
}

// ListAllPodGPUUUIDs queries kubelet PodResources in a single List RPC and
// returns GPU UUID allocations keyed by "<namespace>/<podName>".
func ListAllPodGPUUUIDs(ctx context.Context) (map[string]PodGPUAllocation, error) {
	conn, err := grpc.NewClient(
		"unix://"+podResourcesSocketPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := podresourcesv1.NewPodResourcesListerClient(conn)
	resp, err := client.List(ctx, &podresourcesv1.ListPodResourcesRequest{})
	if err != nil {
		return nil, err
	}

	out := make(map[string]PodGPUAllocation, len(resp.GetPodResources()))
	for _, pod := range resp.GetPodResources() {
		if pod == nil || pod.GetName() == "" || pod.GetNamespace() == "" {
			continue
		}
		var byContainer map[string][]string
		var allUUIDs []string
		for _, container := range pod.GetContainers() {
			if container == nil {
				continue
			}
			var ctrUUIDs []string
			for _, device := range container.GetDevices() {
				if device.GetResourceName() == nvidiaGPUResource {
					for _, rawID := range device.GetDeviceIds() {
						if resolved := resolvePodResourceDeviceID(rawID); resolved != "" {
							ctrUUIDs = append(ctrUUIDs, resolved)
						}
					}
				}
			}
			if len(ctrUUIDs) > 0 {
				sortedCtr := sortGPUUUIDsByPCIBusOrder(ctrUUIDs)
				if byContainer == nil {
					byContainer = make(map[string][]string)
				}
				byContainer[container.GetName()] = sortedCtr
				allUUIDs = append(allUUIDs, sortedCtr...)
			}
		}
		if len(allUUIDs) > 0 {
			out[pod.GetNamespace()+"/"+pod.GetName()] = PodGPUAllocation{
				ByContainer: byContainer,
				AllUUIDs:    sortGPUUUIDsByPCIBusOrder(allUUIDs),
			}
		}
	}
	return out, nil
}

type gpuPCILocation struct {
	domain   uint64
	bus      uint64
	device   uint64
	function uint64
	hasBDF   bool
	minor    int
	hasMinor bool
	numaNode int
	hasNUMA  bool
}

func sysRootsForProcRoot(procRoot string) []string {
	trimmed := strings.TrimRight(procRoot, "/")
	switch trimmed {
	case "", "/host/proc":
		return []string{"/host/proc/1/root/sys", "/host/sys", "/sys"}
	case "/proc":
		return []string{"/sys"}
	default:
		return []string{
			filepath.Join(trimmed, "1/root/sys"),
			filepath.Join(filepath.Dir(trimmed), "sys"),
			filepath.Join(trimmed, "sys"),
		}
	}
}

func readPCINUMANodeForProcRoot(procRoot string, domain, bus, device, function uint64) (int, bool) {
	bdf := fmt.Sprintf("%04x:%02x:%02x.%x", domain, bus, device, function)
	for _, sysRoot := range sysRootsForProcRoot(procRoot) {
		raw, err := os.ReadFile(filepath.Join(sysRoot, "bus/pci/devices", bdf, "numa_node"))
		if err != nil {
			continue
		}
		val, convErr := strconv.Atoi(strings.TrimSpace(string(raw)))
		if convErr != nil {
			continue
		}
		if val >= 0 {
			return val, true
		}
		return 0, false
	}
	return 0, false
}

func parsePCIBDF(raw string) (domain, bus, device, function uint64, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, 0, 0, 0, false
	}
	parts := strings.Split(trimmed, ":")
	var domStr, busStr, devFnStr string
	switch len(parts) {
	case 2:
		domStr, busStr, devFnStr = "0", parts[0], parts[1]
	case 3:
		domStr, busStr, devFnStr = parts[0], parts[1], parts[2]
	default:
		return 0, 0, 0, 0, false
	}
	devStr, fnStr, hasDot := strings.Cut(devFnStr, ".")
	if !hasDot {
		return 0, 0, 0, 0, false
	}
	d, err1 := strconv.ParseUint(domStr, 16, 64)
	b, err2 := strconv.ParseUint(busStr, 16, 64)
	dv, err3 := strconv.ParseUint(devStr, 16, 64)
	fn, err4 := strconv.ParseUint(fnStr, 16, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return 0, 0, 0, 0, false
	}
	return d, b, dv, fn, true
}

func readGPUPCILocationsFromRoots(procRoots []string) map[string]gpuPCILocation {
	for _, procRoot := range procRoots {
		files, err := filepath.Glob(filepath.Join(procRoot, "driver/nvidia/gpus/*/information"))
		if err != nil || len(files) == 0 {
			continue
		}
		locations := make(map[string]gpuPCILocation, len(files))
		for _, file := range files {
			data, err := os.ReadFile(file)
			if err != nil {
				continue
			}
			var uuid, busLoc, minorStr string
			for _, line := range strings.Split(string(data), "\n") {
				key, value, _ := strings.Cut(line, ":")
				switch strings.TrimSpace(key) {
				case "GPU UUID":
					uuid = strings.TrimSpace(value)
				case "Bus Location":
					busLoc = strings.TrimSpace(value)
				case "Device Minor":
					minorStr = strings.TrimSpace(value)
				}
			}
			if uuid == "" {
				continue
			}
			var loc gpuPCILocation
			if d, b, dv, fn, ok := parsePCIBDF(busLoc); ok {
				loc.domain, loc.bus, loc.device, loc.function, loc.hasBDF = d, b, dv, fn, true
			} else if d, b, dv, fn, ok := parsePCIBDF(filepath.Base(filepath.Dir(file))); ok {
				loc.domain, loc.bus, loc.device, loc.function, loc.hasBDF = d, b, dv, fn, true
			}
			if loc.hasBDF {
				if n, ok := readPCINUMANodeForProcRoot(procRoot, loc.domain, loc.bus, loc.device, loc.function); ok {
					loc.numaNode, loc.hasNUMA = n, true
				}
			}
			if m, err := strconv.Atoi(minorStr); err == nil && m >= 0 {
				loc.minor, loc.hasMinor = m, true
			}
			if loc.hasBDF || loc.hasMinor || loc.hasNUMA {
				locations[uuid] = loc
			}
		}
		if len(locations) > 0 {
			return locations
		}
	}
	return nil
}

// sortGPUUUIDsByPCIBusOrder orders PodResources GPU UUIDs deterministically by
// physical PCI Bus-Device-Function (and Device Minor fallback) so topologies
// with isolated PCIe switch pairs (such as g4-standard-384 with 4x 2-GPU PIX
// switches) preserve exact switch-pair ordinals even when placeholder containers
// lack nvidia-smi.
func sortGPUUUIDsByPCIBusOrder(uuids []string) []string {
	return sortGPUUUIDsByPCIBusOrderFromRoots(uuids, []string{"/host/proc", "/proc"})
}

func sortGPUUUIDsByPCIBusOrderFromRoots(uuids []string, procRoots []string) []string {
	if len(uuids) <= 1 {
		return uuids
	}
	locations := readGPUPCILocationsFromRoots(procRoots)
	if len(locations) == 0 {
		return uuids
	}
	type indexedUUID struct {
		uuid string
		idx  int
		loc  gpuPCILocation
		ok   bool
	}
	items := make([]indexedUUID, len(uuids))
	matched := 0
	for i, u := range uuids {
		loc, ok := locations[u]
		if ok {
			matched++
		}
		items[i] = indexedUUID{uuid: u, idx: i, loc: loc, ok: ok}
	}
	if matched == 0 {
		return uuids
	}
	slices.SortFunc(items, func(a, b indexedUUID) int {
		if a.ok != b.ok {
			if a.ok {
				return -1
			}
			return 1
		}
		if !a.ok {
			return cmp.Compare(a.idx, b.idx)
		}
		if a.loc.hasBDF != b.loc.hasBDF {
			if a.loc.hasBDF {
				return -1
			}
			return 1
		}
		if a.loc.hasBDF {
			if c := cmp.Compare(a.loc.domain, b.loc.domain); c != 0 {
				return c
			}
			if c := cmp.Compare(a.loc.bus, b.loc.bus); c != 0 {
				return c
			}
			if c := cmp.Compare(a.loc.device, b.loc.device); c != 0 {
				return c
			}
			if c := cmp.Compare(a.loc.function, b.loc.function); c != 0 {
				return c
			}
		}
		if a.loc.hasMinor && b.loc.hasMinor {
			if c := cmp.Compare(a.loc.minor, b.loc.minor); c != 0 {
				return c
			}
		}
		return cmp.Compare(a.idx, b.idx)
	})
	sorted := make([]string, len(items))
	for i, item := range items {
		sorted[i] = item.uuid
	}
	return sorted
}

// resolvePodResourceDeviceID normalizes a kubelet PodResources device ID to a
// physical GPU UUID ("GPU-..."). Upstream NVIDIA k8s-device-plugin reports
// "GPU-..." directly, whereas GKE's nvidia-gpu-device-plugin reports "nvidia0",
// "nvidia1", etc. (device minor numbers).
func resolvePodResourceDeviceID(rawID string) string {
	rawID = strings.TrimSpace(rawID)
	if gpuUUIDPattern.MatchString(rawID) || strings.HasPrefix(rawID, "GPU-") || strings.HasPrefix(rawID, "MIG-") {
		return rawID
	}
	minorStr, ok := strings.CutPrefix(rawID, "nvidia")
	if !ok || minorStr == "" {
		return ""
	}
	for _, procRoot := range []string{"/host/proc", "/proc"} {
		files, err := filepath.Glob(filepath.Join(procRoot, "driver/nvidia/gpus/*/information"))
		if err != nil || len(files) == 0 {
			continue
		}
		for _, file := range files {
			data, err := os.ReadFile(file)
			if err != nil {
				continue
			}
			var uuid, minor string
			for _, line := range strings.Split(string(data), "\n") {
				key, value, _ := strings.Cut(line, ":")
				switch strings.TrimSpace(key) {
				case "GPU UUID":
					uuid = strings.TrimSpace(value)
				case "Device Minor":
					minor = strings.TrimSpace(value)
				}
			}
			if minor == minorStr && gpuUUIDPattern.MatchString(uuid) {
				return uuid
			}
		}
	}
	return ""
}

type exposedContainerNVIDIADevices struct {
	gpuMinorsInOrdinalOrder []uint32
	gpuMinorSet             map[uint32]bool
	migCapMinors            map[uint32]bool
}

func inspectContainerNVIDIADeviceNodes(hostProcPath string, pid int) (exposedContainerNVIDIADevices, error) {
	devDir := filepath.Join(strings.TrimRight(hostProcPath, "/"), strconv.Itoa(pid), "root", "dev")
	entries, err := os.ReadDir(devDir)
	if err != nil {
		return exposedContainerNVIDIADevices{}, fmt.Errorf("inspect container /dev for pid %d: %w", pid, err)
	}
	type ordinalMinor struct {
		ordinal uint32
		minor   uint32
	}
	var pairs []ordinalMinor
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "nvidia") {
			continue
		}
		ordStr := strings.TrimPrefix(name, "nvidia")
		if ordStr == "" {
			continue
		}
		ord, ordErr := strconv.ParseUint(ordStr, 10, 32)
		if ordErr != nil {
			continue
		}
		var st unix.Stat_t
		if err := lstatDeviceNode(filepath.Join(devDir, name), &st); err != nil {
			continue
		}
		if st.Mode&unix.S_IFMT != unix.S_IFCHR || unix.Major(st.Rdev) != nvidiaDeviceMajor {
			continue
		}
		minor := unix.Minor(st.Rdev)
		if minor > nvidiaMaxPhysicalMinor {
			continue
		}
		pairs = append(pairs, ordinalMinor{ordinal: uint32(ord), minor: minor})
	}
	slices.SortFunc(pairs, func(a, b ordinalMinor) int {
		if c := cmp.Compare(a.ordinal, b.ordinal); c != 0 {
			return c
		}
		return cmp.Compare(a.minor, b.minor)
	})
	gpuMinorSet := make(map[uint32]bool, len(pairs))
	gpuMinors := make([]uint32, 0, len(pairs))
	for _, p := range pairs {
		if !gpuMinorSet[p.minor] {
			gpuMinorSet[p.minor] = true
			gpuMinors = append(gpuMinors, p.minor)
		}
	}

	migCapMinors := make(map[uint32]bool)
	capsDir := filepath.Join(devDir, "nvidia-caps")
	var capsStat unix.Stat_t
	if err := lstatDeviceNode(capsDir, &capsStat); err == nil && capsStat.Mode&unix.S_IFMT == unix.S_IFDIR {
		if capEntries, cErr := os.ReadDir(capsDir); cErr == nil {
			for _, ce := range capEntries {
				if !strings.HasPrefix(ce.Name(), nvidiaCapsDeviceNodePref) {
					continue
				}
				var st unix.Stat_t
				if err := lstatDeviceNode(filepath.Join(capsDir, ce.Name()), &st); err != nil {
					continue
				}
				if st.Mode&unix.S_IFMT == unix.S_IFCHR {
					migCapMinors[unix.Minor(st.Rdev)] = true
				}
			}
		}
	}

	return exposedContainerNVIDIADevices{
		gpuMinorsInOrdinalOrder: gpuMinors,
		gpuMinorSet:             gpuMinorSet,
		migCapMinors:            migCapMinors,
	}, nil
}

func procRootsToSearch(hostProcPath string) []string {
	trimmed := strings.TrimRight(hostProcPath, "/")
	if trimmed == "" || trimmed == "/host/proc" {
		return []string{"/host/proc", "/proc"}
	}
	return []string{trimmed}
}

func readGPUMinorToUUIDMap(hostProcPath string) map[uint32]string {
	roots := procRootsToSearch(hostProcPath)
	for _, procRoot := range roots {
		if procRoot == "" {
			continue
		}
		files, err := filepath.Glob(filepath.Join(procRoot, "driver/nvidia/gpus/*/information"))
		if err != nil || len(files) == 0 {
			continue
		}
		out := make(map[uint32]string, len(files))
		for _, file := range files {
			data, rErr := os.ReadFile(file)
			if rErr != nil {
				continue
			}
			var uuid, minorStr string
			for _, line := range strings.Split(string(data), "\n") {
				key, val, _ := strings.Cut(line, ":")
				switch strings.TrimSpace(key) {
				case "GPU UUID":
					uuid = strings.TrimSpace(val)
				case "Device Minor":
					minorStr = strings.TrimSpace(val)
				}
			}
			if uuid == "" || minorStr == "" {
				continue
			}
			if n, pErr := strconv.ParseUint(minorStr, 10, 32); pErr == nil {
				out[uint32(n)] = uuid
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

func readMIGCapMinorParentGPUs(hostProcPath string, exposedCapMinors map[uint32]bool) map[uint32]bool {
	if len(exposedCapMinors) == 0 {
		return nil
	}
	roots := procRootsToSearch(hostProcPath)
	for _, procRoot := range roots {
		if procRoot == "" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(procRoot, "driver/nvidia-caps/mig-minors"))
		if err != nil || len(data) == 0 {
			continue
		}
		parents := make(map[uint32]bool)
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			capMinor, cErr := strconv.ParseUint(fields[1], 10, 32)
			if cErr != nil || !exposedCapMinors[uint32(capMinor)] {
				continue
			}
			// Format: gpu<G>/gi<GI>/... <capMinor>
			if rest, ok := strings.CutPrefix(fields[0], "gpu"); ok {
				gpuIdxStr, _, _ := strings.Cut(rest, "/")
				if gIdx, gErr := strconv.ParseUint(gpuIdxStr, 10, 32); gErr == nil {
					parents[uint32(gIdx)] = true
				}
			}
		}
		if len(parents) > 0 {
			return parents
		}
	}
	return nil
}

func enrichGPUDevicesWithNUMA(hostProcPath string, gpus compat.GPUInfo) compat.GPUInfo {
	if len(gpus.Devices) == 0 {
		return gpus
	}
	locations := readGPUPCILocationsFromRoots(procRootsToSearch(hostProcPath))
	if len(locations) == 0 {
		return gpus
	}
	for i := range gpus.Devices {
		if gpus.Devices[i].NUMANode != nil {
			continue
		}
		if loc, ok := locations[gpus.Devices[i].UUID]; ok && loc.hasNUMA {
			n := loc.numaNode
			gpus.Devices[i].NUMANode = &n
		}
	}
	return gpus
}

// DiscoverVisibleGPUs describes the GPUs a container can see by inspecting the
// container's exposed /dev/nvidiaN character nodes from the host (Lstat, no
// symlink traversal) and querying host-side nvidia-smi with a sanitized minimal
// environment, never executing binaries inside the untrusted container.
func DiscoverVisibleGPUs(ctx context.Context, hostProcPath string, pid int, timeout time.Duration) (compat.GPUInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	exposed, err := inspectContainerNVIDIADeviceNodes(hostProcPath, pid)
	if err != nil {
		return compat.GPUInfo{}, err
	}
	if len(exposed.gpuMinorsInOrdinalOrder) == 0 {
		return compat.GPUInfo{}, nil
	}

	output, err := runHostNvidiaSMI(ctx, pid, "--query-gpu=gpu_uuid,name,driver_version", "--format=csv,noheader")
	if err != nil {
		return compat.GPUInfo{}, err
	}
	hostGPUs := parseNvidiaSmiGPUs(string(output))
	byUUID := make(map[string]compat.GPUDevice, len(hostGPUs.Devices))
	for _, dev := range hostGPUs.Devices {
		byUUID[dev.UUID] = dev
	}
	minorToUUID := readGPUMinorToUUIDMap(hostProcPath)

	out := compat.GPUInfo{
		DriverVersion: hostGPUs.DriverVersion,
		Devices:       make([]compat.GPUDevice, 0, len(exposed.gpuMinorsInOrdinalOrder)),
	}
	seenUUIDs := make(map[string]bool, len(exposed.gpuMinorsInOrdinalOrder))
	for _, minor := range exposed.gpuMinorsInOrdinalOrder {
		if len(minorToUUID) > 0 {
			uuid, ok := minorToUUID[minor]
			if !ok || uuid == "" || seenUUIDs[uuid] {
				continue
			}
			seenUUIDs[uuid] = true
			if dev, found := byUUID[uuid]; found {
				out.Devices = append(out.Devices, dev)
			} else {
				out.Devices = append(out.Devices, compat.GPUDevice{UUID: uuid})
			}
			continue
		}
		if int(minor) < len(hostGPUs.Devices) {
			dev := hostGPUs.Devices[minor]
			if dev.UUID != "" && !seenUUIDs[dev.UUID] {
				seenUUIDs[dev.UUID] = true
				out.Devices = append(out.Devices, dev)
			}
		}
	}
	return enrichGPUDevicesWithNUMA(hostProcPath, out), nil
}

// DiscoverMIGSlices lists the MIG slices exposed to a container by inspecting
// its /dev/nvidia* and /dev/nvidia-caps/* nodes from the host and filtering
// host-side nvidia-smi -L output without entering the container namespace.
func DiscoverMIGSlices(ctx context.Context, hostProcPath string, pid int) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, nvidiaSMITimeout)
	defer cancel()

	exposed, err := inspectContainerNVIDIADeviceNodes(hostProcPath, pid)
	if err != nil {
		return nil, err
	}
	if len(exposed.gpuMinorsInOrdinalOrder) == 0 && len(exposed.migCapMinors) == 0 {
		return nil, nil
	}

	output, err := runHostNvidiaSMI(ctx, pid, "-L")
	if err != nil {
		return nil, err
	}
	minorToUUID := readGPUMinorToUUIDMap(hostProcPath)
	exposedUUIDs := make(map[string]bool, len(exposed.gpuMinorsInOrdinalOrder))
	for minor := range exposed.gpuMinorSet {
		if uuid := minorToUUID[minor]; uuid != "" {
			exposedUUIDs[uuid] = true
		}
	}
	migParentGPUs := readMIGCapMinorParentGPUs(hostProcPath, exposed.migCapMinors)
	return parseExposedNvidiaSmiMIGSlices(string(output), exposed, len(minorToUUID) > 0, exposedUUIDs, migParentGPUs), nil
}

const (
	extraNvidiaSMISearchPath    = "/usr/local/nvidia/bin:/usr/local/cuda/bin:/home/kubernetes/bin/nvidia/bin:/usr/bin:/bin"
	trustedNvidiaSMILibraryPath = "/usr/local/nvidia/lib64:/home/kubernetes/bin/nvidia/lib64"
)

// nvidiaSMIEnv appends standard GKE/NVIDIA container binary directories to PATH
// without overriding existing PATH entries (preserving test shims prepended to PATH).
func nvidiaSMIEnv(baseEnv []string) []string {
	out := make([]string, 0, len(baseEnv)+1)
	foundPath := false
	for _, entry := range baseEnv {
		if k, v, ok := strings.Cut(entry, "="); ok && k == "PATH" {
			foundPath = true
			if strings.TrimSpace(v) == "" {
				out = append(out, "PATH="+extraNvidiaSMISearchPath)
			} else {
				out = append(out, "PATH="+v+":"+extraNvidiaSMISearchPath)
			}
			continue
		}
		out = append(out, entry)
	}
	if !foundPath {
		out = append(out, "PATH="+extraNvidiaSMISearchPath)
	}
	return out
}

// sanitizedNvidiaSMIEnv strips all host environment variables (secrets, tokens,
// LD_PRELOAD, untrusted LD_LIBRARY_PATH, etc.) except a sanitized PATH and
// fixed trusted host NVIDIA library directories required by GKE COS nvidia-smi.
func sanitizedNvidiaSMIEnv(baseEnv []string) []string {
	for _, entry := range nvidiaSMIEnv(baseEnv) {
		if strings.HasPrefix(entry, "PATH=") {
			return []string{entry, "LD_LIBRARY_PATH=" + trustedNvidiaSMILibraryPath}
		}
	}
	return []string{
		"PATH=" + extraNvidiaSMISearchPath,
		"LD_LIBRARY_PATH=" + trustedNvidiaSMILibraryPath,
	}
}

// ErrNvidiaSMISuppressed is returned when host nvidia-smi execution is
// suppressed during an active NVML collector pause window.
var ErrNvidiaSMISuppressed = errors.New("host nvidia-smi suppressed during active NVML collector pause window")

var (
	nvidiaSMISuppressed atomic.Bool
	nvidiaSMIGuardMu    sync.RWMutex
	nvidiaSMIGuardFn    func() bool
)

// SetNvidiaSMISuppressed sets process-wide suppression of host nvidia-smi subprocesses.
func SetNvidiaSMISuppressed(suppressed bool) {
	nvidiaSMISuppressed.Store(suppressed)
}

// SetNvidiaSMIGuard registers an optional callback checked before spawning host nvidia-smi.
func SetNvidiaSMIGuard(fn func() bool) {
	nvidiaSMIGuardMu.Lock()
	nvidiaSMIGuardFn = fn
	nvidiaSMIGuardMu.Unlock()
}

// IsNvidiaSMISuppressed reports whether host nvidia-smi invocations are currently suppressed.
func IsNvidiaSMISuppressed() bool {
	if nvidiaSMISuppressed.Load() {
		return true
	}
	nvidiaSMIGuardMu.RLock()
	fn := nvidiaSMIGuardFn
	nvidiaSMIGuardMu.RUnlock()
	return fn != nil && fn()
}

func runHostNvidiaSMI(ctx context.Context, pid int, args ...string) ([]byte, error) {
	if IsNvidiaSMISuppressed() {
		return nil, fmt.Errorf("host nvidia-smi (for pid %d) failed: %w", pid, ErrNvidiaSMISuppressed)
	}
	cmd := exec.CommandContext(ctx, "nvidia-smi", args...)
	cmd.Env = sanitizedNvidiaSMIEnv(os.Environ())
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("host nvidia-smi (for pid %d) failed: %w", pid, err)
	}
	return output, nil
}

func parseExposedNvidiaSmiMIGSlices(
	output string,
	exposed exposedContainerNVIDIADevices,
	hasMinorInventory bool,
	exposedUUIDs map[string]bool,
	migParentGPUs map[uint32]bool,
) []string {
	var out []string
	currentCardExposed := len(exposed.migCapMinors) > 0 && len(migParentGPUs) == 0 && len(exposed.gpuMinorSet) == 0
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if fields[0] == "GPU" && len(fields) >= 2 {
			idxStr := strings.TrimSuffix(fields[1], ":")
			idx, idxErr := strconv.ParseUint(idxStr, 10, 32)
			uuid := listedUUID(fields)
			cardExposed := false
			if hasMinorInventory {
				if uuid != "" && exposedUUIDs[uuid] {
					cardExposed = true
				}
			} else if idxErr == nil && exposed.gpuMinorSet[uint32(idx)] {
				cardExposed = true
			}
			if idxErr == nil && migParentGPUs[uint32(idx)] {
				cardExposed = true
			}
			if len(exposed.migCapMinors) > 0 && len(migParentGPUs) == 0 && len(exposed.gpuMinorSet) == 0 {
				cardExposed = true
			}
			currentCardExposed = cardExposed
			continue
		}
		if fields[0] != "MIG" || !currentCardExposed {
			continue
		}
		slice := strings.Join(fields, " ")
		if uuid := listedUUID(fields); uuid != "" && len(fields) > 1 {
			slice = fields[1] + " " + uuid
		}
		out = append(out, slice)
	}
	return out
}

// parseNvidiaSmiMIGSlices reads the line nvidia-smi -L nests under a card for
// each of its slices, "  MIG 1g.10gb Device 0: (UUID: MIG-...)", as
// "1g.10gb MIG-...". A line it cannot take apart is still a slice, so it is
// reported as printed rather than dropped.
func parseNvidiaSmiMIGSlices(output string) []string {
	var slices []string
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "MIG" {
			continue
		}
		slice := strings.Join(fields, " ")
		if uuid := listedUUID(fields); uuid != "" && len(fields) > 1 {
			slice = fields[1] + " " + uuid
		}
		slices = append(slices, slice)
	}
	return slices
}

func listedUUID(fields []string) string {
	for i := 0; i+1 < len(fields); i++ {
		if fields[i] == "(UUID:" {
			return strings.TrimSuffix(fields[i+1], ")")
		}
	}
	return ""
}

// parseNvidiaSmiGPUs reads the unquoted CSV nvidia-smi writes. Splitting on
// commas is safe because nvidia-smi documents name and driver_version as
// alphanumeric strings: https://docs.nvidia.com/deploy/nvidia-smi/index.html
// A row it cannot make sense of still contributes its UUID, because the device
// map is built from UUIDs and must not start failing over a model name.
func parseNvidiaSmiGPUs(output string) compat.GPUInfo {
	var env compat.GPUInfo
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.SplitN(line, ",", 3)
		uuid := nvidiaSmiValue(fields[0])
		if uuid == "" {
			continue
		}
		device := compat.GPUDevice{UUID: uuid}
		if len(fields) == 3 {
			device.ProductName = nvidiaSmiValue(fields[1])
			if driverVersion := nvidiaSmiValue(fields[2]); driverVersion != "" {
				env.DriverVersion = driverVersion
			}
		}
		env.Devices = append(env.Devices, device)
	}
	return env
}

func nvidiaSmiValue(value string) string {
	value = strings.TrimSpace(value)
	switch strings.ToLower(value) {
	case "n/a", "[n/a]", "not supported", "[not supported]":
		return ""
	default:
		return value
	}
}

type visibleGPUDiscovery func(context.Context, string, int, time.Duration) (compat.GPUInfo, error)

// DiscoverGPUUUIDs resolves GPU UUIDs in the container's runtime ordinal order.
func DiscoverGPUUUIDs(ctx context.Context, clientset kubernetes.Interface, podName, podNamespace, containerName, hostProcPath string, pid int, log logr.Logger) ([]string, error) {
	env, err := DiscoverGPUs(ctx, clientset, podName, podNamespace, containerName, hostProcPath, pid, nil, log)
	if err != nil {
		return nil, err
	}
	return GPUUUIDs(env), nil
}

// DiscoverGPUs resolves the same GPUs as DiscoverGPUUUIDs, in the same
// order, described by model and driver version wherever nvidia-smi can be
// reached. Whichever path finds the GPUs, they come out the same shape, so
// what gets recorded does not depend on how this cluster allocates GPUs.
// Explicit environment selections are resolved on the host; disabled legacy
// selections inspect only container visibility, which can include CDI devices.
func DiscoverGPUs(ctx context.Context, clientset kubernetes.Interface, podName, podNamespace, containerName, hostProcPath string, pid int, env []string, log logr.Logger) (compat.GPUInfo, error) {
	if value := VisibleDevicesValue(env); value != nil && *value != "all" {
		if *value == "" || *value == "none" || *value == "void" {
			// These disable legacy injection, not CDI. Inspect only actual
			// container visibility; never substitute host/allocation UUIDs.
			return DiscoverVisibleGPUs(ctx, hostProcPath, pid, nvidiaSMITimeout)
		}
		return resolveSelectedGPUs(ctx, *value)
	}
	return discoverGPUs(
		ctx,
		clientset,
		podName,
		podNamespace,
		containerName,
		hostProcPath,
		pid,
		nvidiaSMITimeout,
		DiscoverVisibleGPUs,
		log,
	)
}

func discoverGPUs(
	ctx context.Context,
	clientset kubernetes.Interface,
	podName,
	podNamespace,
	containerName,
	hostProcPath string,
	pid int,
	timeout time.Duration,
	discoverVisibleGPUs visibleGPUDiscovery,
	log logr.Logger,
) (compat.GPUInfo, error) {
	gpuUUIDs, hasNVIDIADRAAllocation, err := GetGPUUUIDsViaDRAAPI(ctx, clientset, podName, podNamespace, containerName, log)
	if err != nil {
		if hasNVIDIADRAAllocation {
			return compat.GPUInfo{}, fmt.Errorf("DRA GPU UUID lookup failed: %w", err)
		}
		log.Error(
			err,
			"DRA API GPU UUID lookup failed, trying other discovery paths",
			"pod", podNamespace+"/"+podName,
		)
		gpuUUIDs = nil
	}

	if hasNVIDIADRAAllocation {
		if len(gpuUUIDs) == 0 {
			return compat.GPUInfo{}, errors.New(
				"DRA GPU allocation has no resolvable UUIDs",
			)
		}
		visible, err := discoverVisibleGPUs(ctx, hostProcPath, pid, timeout)
		if err != nil {
			return compat.GPUInfo{}, fmt.Errorf(
				"discover DRA GPUs in container ordinal order: %w",
				err,
			)
		}
		orderedUUIDs, err := orderDRAUUIDsByRuntime(gpuUUIDs, GPUUUIDs(visible))
		if err != nil {
			return compat.GPUInfo{}, err
		}
		log.Info(
			"resolved DRA GPU UUIDs in container ordinal order",
			"uuids", orderedUUIDs,
		)
		return enrichGPUDevicesWithNUMA(hostProcPath, describeGPUs(orderedUUIDs, visible)), nil
	}

	gpuUUIDs, err = GetPodGPUUUIDs(ctx, podName, podNamespace, containerName)
	if err != nil {
		return compat.GPUInfo{}, fmt.Errorf("PodResources GPU UUID lookup failed: %w", err)
	}
	if len(gpuUUIDs) > 0 {
		// This path has its GPUs already and needs nvidia-smi only to describe
		// them, so a failure here costs the description, not the checkpoint.
		visible, err := discoverVisibleGPUs(ctx, hostProcPath, pid, timeout)
		if err != nil {
			log.V(1).Info("Failed to describe PodResources GPUs; recording their UUIDs alone",
				"pid", pid,
				"error", err,
			)
			return enrichGPUDevicesWithNUMA(hostProcPath, describeGPUs(gpuUUIDs, compat.GPUInfo{})), nil
		}
		if ordered, orderErr := orderDRAUUIDsByRuntime(gpuUUIDs, GPUUUIDs(visible)); orderErr == nil {
			gpuUUIDs = ordered
		}
		return enrichGPUDevicesWithNUMA(hostProcPath, describeGPUs(gpuUUIDs, visible)), nil
	}

	log.Info("PodResources API returned no GPU UUIDs, falling back to nvidia-smi", "pid", pid)
	visible, err := discoverVisibleGPUs(ctx, hostProcPath, pid, timeout)
	if err != nil {
		return compat.GPUInfo{}, fmt.Errorf("nvidia-smi GPU UUID fallback failed: %w", err)
	}
	log.Info("nvidia-smi fallback discovered GPU UUIDs", "uuids", GPUUUIDs(visible))
	return enrichGPUDevicesWithNUMA(hostProcPath, visible), nil
}

// describeGPUs keeps the allocated order and fills each UUID in from what
// nvidia-smi reported about it. A UUID nvidia-smi did not report keeps its
// place undescribed rather than dropping out of the set.
func describeGPUs(uuids []string, visible compat.GPUInfo) compat.GPUInfo {
	described := make(map[string]compat.GPUDevice, len(visible.Devices))
	for _, device := range visible.Devices {
		described[device.UUID] = device
	}
	env := compat.GPUInfo{
		DriverVersion: visible.DriverVersion,
		Devices:       make([]compat.GPUDevice, 0, len(uuids)),
	}
	for _, uuid := range uuids {
		device, ok := described[uuid]
		if !ok {
			device = compat.GPUDevice{UUID: uuid}
		}
		env.Devices = append(env.Devices, device)
	}
	return env
}

// GPUUUIDs returns device UUIDs in discovery order.
func GPUUUIDs(env compat.GPUInfo) []string {
	var uuids []string
	for _, device := range env.Devices {
		if device.UUID != "" {
			uuids = append(uuids, device.UUID)
		}
	}
	return uuids
}

// orderDRAUUIDsByRuntime re-sorts allocated UUIDs into the order the container
// sees them. CUDA addresses GPUs by ordinal and a checkpoint records that
// ordering, but the DRA API returns devices in claim order, which need not
// match. A count mismatch is an error rather than a partial ordering.
func orderDRAUUIDsByRuntime(allocatedUUIDs, visibleUUIDs []string) ([]string, error) {
	if len(allocatedUUIDs) != len(visibleUUIDs) {
		return nil, fmt.Errorf(
			"DRA allocation and container-visible GPU count differ: allocated=%d visible=%d",
			len(allocatedUUIDs),
			len(visibleUUIDs),
		)
	}

	allocated := make(map[string]struct{}, len(allocatedUUIDs))
	for _, uuid := range allocatedUUIDs {
		if !gpuUUIDPattern.MatchString(uuid) {
			return nil, fmt.Errorf("DRA allocation contains invalid GPU UUID %q", uuid)
		}
		if _, duplicate := allocated[uuid]; duplicate {
			return nil, fmt.Errorf("DRA allocation contains duplicate GPU UUID %q", uuid)
		}
		allocated[uuid] = struct{}{}
	}

	seen := make(map[string]struct{}, len(visibleUUIDs))
	for _, uuid := range visibleUUIDs {
		if !gpuUUIDPattern.MatchString(uuid) {
			return nil, fmt.Errorf("container reports invalid GPU UUID %q", uuid)
		}
		if _, duplicate := seen[uuid]; duplicate {
			return nil, fmt.Errorf("container reports duplicate GPU UUID %q", uuid)
		}
		if _, ok := allocated[uuid]; !ok {
			return nil, fmt.Errorf(
				"container-visible GPU %q is not in the DRA allocation",
				uuid,
			)
		}
		seen[uuid] = struct{}{}
	}

	return append([]string(nil), visibleUUIDs...), nil
}

// IsUnsupportedCUDADriverOutput reports whether cuda-checkpoint-helper failed
// because the installed host libcuda.so.1 lacks the R580+ cuCheckpointProcess*
// driver entry points (for example on NVIDIA driver R535 or R550).
func IsUnsupportedCUDADriverOutput(output string) bool {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return false
	}
	return strings.Contains(trimmed, "undefined symbol: cuCheckpointProcess") ||
		(strings.Contains(trimmed, "symbol lookup error") && strings.Contains(trimmed, "libcuda")) ||
		strings.Contains(trimmed, "CUDA_ERROR_NOT_SUPPORTED")
}

// filterProcessesProcRoots overrides the procfs roots consulted by
// pidMapsDefinitelyNonCUDA during unit tests. When nil, FilterProcessesChecked
// inspects /host/proc and /proc when using DefaultHelperBinaryPath, and skips
// host /proc when cudaCheckpointHelperBinary is overridden by a test unless
// filterProcessesProcRoots is explicitly set.
var filterProcessesProcRoots []string

func activeFilterProcessesProcRoots() []string {
	if filterProcessesProcRoots != nil {
		return filterProcessesProcRoots
	}
	if cudaCheckpointHelperBinary == DefaultHelperBinaryPath {
		return []string{"/host/proc", "/proc"}
	}
	return nil
}

// pidMapsDefinitelyNonCUDA reports true only when <procRoot>/<pid>/maps can be
// read with non-zero bytes and contains neither "nvidia" nor "libcuda". Any
// missing, unreadable, or empty maps file returns false so FilterProcessesChecked
// falls back to running cuda-checkpoint-helper --get-restore-tid.
func pidMapsDefinitelyNonCUDA(pid int, procRoots []string) bool {
	pidStr := strconv.Itoa(pid)
	for _, root := range procRoots {
		if root == "" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, pidStr, "maps"))
		if err != nil || len(data) == 0 {
			continue
		}
		return !bytes.Contains(data, []byte("nvidia")) && !bytes.Contains(data, []byte("libcuda"))
	}
	return false
}

// FilterProcessesChecked returns the candidate PIDs with a CUDA driver restore
// thread, failing explicitly if the installed NVIDIA driver lacks the R580+
// cuCheckpointProcess* symbols instead of silently returning an empty list.
func FilterProcessesChecked(ctx context.Context, allPIDs []int, log logr.Logger) ([]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(allPIDs) == 0 {
		return []int{}, nil
	}
	procRoots := activeFilterProcessesProcRoots()
	matched := make([]bool, len(allPIDs))

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(filterProcessesMaxConcurrency)

	for i, pid := range allPIDs {
		if pid <= 0 {
			continue
		}
		if pidMapsDefinitelyNonCUDA(pid, procRoots) {
			log.V(1).Info("Skipping CUDA restore-tid probe for non-CUDA process via proc maps", "pid", pid)
			continue
		}
		i, pid := i, pid
		g.Go(func() error {
			if gctx.Err() != nil {
				return nil
			}
			cmd, closeCmd := CommandWithLoaderInhibitCache(gctx, cudaCheckpointHelperBinary, "--get-restore-tid", "--pid", strconv.Itoa(pid))
			defer closeCmd()
			cmd.Env = scrubbedCUDAHelperEnv()
			output, err := cmd.CombinedOutput()
			outStr := strings.TrimSpace(string(output))
			if err != nil {
				if IsUnsupportedCUDADriverOutput(outStr) {
					return fmt.Errorf("NVIDIA driver does not support CUDA checkpointing (driver >= R580 with cuCheckpointProcess APIs required): %s", outStr)
				}
				if gctx.Err() != nil {
					return nil
				}
				log.V(1).Info("CUDA restore-tid probe negative", "pid", pid)
				return nil
			}
			log.V(1).Info("CUDA restore-tid probe positive", "pid", pid, "tid", outStr)
			matched[i] = true
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	// Check the parent context (not gctx, which g.Wait cancels) so a timeout or
	// cancellation never returns a partial or empty CUDA PID list as success.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cudaPIDs := make([]int, 0, len(allPIDs))
	for i, pid := range allPIDs {
		if matched[i] {
			cudaPIDs = append(cudaPIDs, pid)
		}
	}
	return cudaPIDs, nil
}

// FilterProcesses returns the candidate PIDs with a CUDA driver restore thread.
// Driver initialization can create that thread without a cuInterpose core runtime.
// Uses --get-restore-tid (the same technique as the CRIU CUDA plugin) instead of
// --get-state, because --get-state incorrectly matches coordinator processes like
// cuda-checkpoint --launch-job that share a /proc namespace with CUDA processes but
// do not have their own CUDA driver restore thread.
func FilterProcesses(ctx context.Context, allPIDs []int, log logr.Logger) []int {
	pids, err := FilterProcessesChecked(ctx, allPIDs, log)
	if err != nil {
		log.Error(err, "CUDA restore-tid probe failed due to unsupported driver")
		return nil
	}
	return pids
}

// BuildDeviceMap creates a cuda-checkpoint-helper --device-map value from source and target GPU UUID lists.
// When a source UUID exists in the target set, it maps to itself (identity mapping) to avoid
// unnecessary cross-GPU restore on same-node restores where kubelet returns GPUs in different order.
// Remaining unmatched source UUIDs are paired with remaining unmatched target UUIDs positionally.
// If all mappings are identity mappings, it returns an empty string so same-GPU restores use the
// default CUDA restore path instead of forcing the GPU migration path.
func BuildDeviceMap(sourceUUIDs, targetUUIDs []string, log logr.Logger) (string, error) {
	if len(sourceUUIDs) != len(targetUUIDs) {
		return "", fmt.Errorf("GPU count mismatch: source has %d, target has %d", len(sourceUUIDs), len(targetUUIDs))
	}
	if len(sourceUUIDs) == 0 {
		return "", fmt.Errorf("GPU UUID list is empty")
	}
	log.V(1).Info("BuildDeviceMap inputs", "source_uuids", sourceUUIDs, "target_uuids", targetUUIDs)

	targetSet := make(map[string]bool, len(targetUUIDs))
	for _, t := range targetUUIDs {
		targetSet[t] = true
	}

	// First pass: identity-map any source UUID that exists in the target set
	mapping := make(map[string]string, len(sourceUUIDs))
	usedTargets := make(map[string]bool, len(targetUUIDs))
	for _, src := range sourceUUIDs {
		if targetSet[src] {
			mapping[src] = src
			usedTargets[src] = true
		}
	}

	// Second pass: pair remaining source UUIDs with remaining target UUIDs positionally
	var remainingTargets []string
	for _, t := range targetUUIDs {
		if !usedTargets[t] {
			remainingTargets = append(remainingTargets, t)
		}
	}
	idx := 0
	for _, src := range sourceUUIDs {
		if _, ok := mapping[src]; !ok {
			mapping[src] = remainingTargets[idx]
			idx++
		}
	}

	allIdentity := true
	for _, src := range sourceUUIDs {
		if mapping[src] != src {
			allIdentity = false
			break
		}
	}
	if allIdentity {
		return "", nil
	}

	pairs := make([]string, len(sourceUUIDs))
	for i, src := range sourceUUIDs {
		pairs[i] = src + "=" + mapping[src]
	}
	joined := strings.Join(pairs, ",")
	log.Info("Built cross-GPU CUDA device map", "pairs", len(pairs), "device_map", joined)
	return joined, nil
}

// BuildDeviceMapWithTopology creates a cuda-checkpoint-helper --device-map value
// while preserving CUDA's per-NUMA-socket first-ordinal pairing invariant when
// source and target GPU NUMA nodes are known.
//
// In libcuda.so.1, cuMemCreate(HOST_NUMA: n) selects the earliest container GPU
// ordinal whose pre-checkpoint CUdevice had host NUMA node n, and nvidia.ko
// requires that ordinal's restored hDevice to reside on destination NUMA node n.
// Pairing the earliest source GPU on each NUMA node n with a target GPU on NUMA
// node n (whenever one exists in the target set) keeps HOST_NUMA allocations
// valid across co-packed multi-socket GPU slices without breaking identity maps.
func BuildDeviceMapWithTopology(sourceGPUs, targetGPUs []compat.GPUDevice, log logr.Logger) (string, error) {
	if len(sourceGPUs) != len(targetGPUs) {
		return "", fmt.Errorf("GPU count mismatch: source has %d, target has %d", len(sourceGPUs), len(targetGPUs))
	}
	if len(sourceGPUs) == 0 {
		return "", fmt.Errorf("GPU UUID list is empty")
	}

	sourceUUIDs := make([]string, len(sourceGPUs))
	targetUUIDs := make([]string, len(targetGPUs))
	sourceHasNUMA := false
	targetHasNUMA := false
	for i := range sourceGPUs {
		sourceUUIDs[i] = sourceGPUs[i].UUID
		targetUUIDs[i] = targetGPUs[i].UUID
		if sourceGPUs[i].NUMANode != nil {
			sourceHasNUMA = true
		}
		if targetGPUs[i].NUMANode != nil {
			targetHasNUMA = true
		}
	}
	if !sourceHasNUMA || !targetHasNUMA {
		return BuildDeviceMap(sourceUUIDs, targetUUIDs, log)
	}

	n := len(sourceGPUs)
	mappedTargetIdx := make([]int, n)
	for i := range mappedTargetIdx {
		mappedTargetIdx[i] = -1
	}
	usedTarget := make([]bool, n)

	// Pass 1: identity-map any source UUID that exists in the target set.
	for i, src := range sourceGPUs {
		for j, dst := range targetGPUs {
			if !usedTarget[j] && dst.UUID == src.UUID {
				mappedTargetIdx[i] = j
				usedTarget[j] = true
				break
			}
		}
	}

	// Pass 2a: for each distinct source NUMA node, ensure its earliest container
	// ordinal maps to a target GPU on the same NUMA node when available.
	seenFirstSourceNUMA := make(map[int]bool)
	for i, src := range sourceGPUs {
		if src.NUMANode == nil {
			continue
		}
		numa := *src.NUMANode
		if seenFirstSourceNUMA[numa] {
			continue
		}
		seenFirstSourceNUMA[numa] = true
		if mappedTargetIdx[i] != -1 {
			continue
		}
		for j, dst := range targetGPUs {
			if !usedTarget[j] && dst.NUMANode != nil && *dst.NUMANode == numa {
				mappedTargetIdx[i] = j
				usedTarget[j] = true
				break
			}
		}
	}

	// Pass 2b: pair remaining unmapped source GPUs with same-NUMA target GPUs
	// in ordinal order to preserve intra-socket locality and PCIe switch pairs.
	for i, src := range sourceGPUs {
		if mappedTargetIdx[i] != -1 || src.NUMANode == nil {
			continue
		}
		numa := *src.NUMANode
		for j, dst := range targetGPUs {
			if !usedTarget[j] && dst.NUMANode != nil && *dst.NUMANode == numa {
				mappedTargetIdx[i] = j
				usedTarget[j] = true
				break
			}
		}
	}

	// Pass 3: pair any remaining source GPUs positionally with remaining targets.
	nextUnused := 0
	for i := range sourceGPUs {
		if mappedTargetIdx[i] != -1 {
			continue
		}
		for nextUnused < n && usedTarget[nextUnused] {
			nextUnused++
		}
		if nextUnused >= n {
			return "", fmt.Errorf("internal error building GPU topology map: exhausted target GPUs at index %d", i)
		}
		mappedTargetIdx[i] = nextUnused
		usedTarget[nextUnused] = true
		nextUnused++
	}

	allIdentity := true
	pairs := make([]string, n)
	for i, src := range sourceGPUs {
		dst := targetGPUs[mappedTargetIdx[i]]
		if src.UUID != dst.UUID {
			allIdentity = false
		}
		pairs[i] = src.UUID + "=" + dst.UUID
	}
	if allIdentity {
		return "", nil
	}

	joined := strings.Join(pairs, ",")
	log.Info("Built topology-aware cross-GPU CUDA device map", "pairs", len(pairs), "device_map", joined)
	return joined, nil
}

// CheckpointProcessTree locks and checkpoints CUDA state for all given PIDs,
// then persists the launch-job state needed to restore them.
// On failure, the caller is expected to fail the operation and terminate the workload.
func CheckpointProcessTree(ctx context.Context, cudaPIDs []int, jobFile, checkpointDir string, log logr.Logger) (CheckpointPhaseTimings, error) {
	var timings CheckpointPhaseTimings
	concurrencyLimit := cudaCheckpointConcurrencyLimit()

	start := time.Now()
	lockStart := time.Now()
	lockDurs := make([]time.Duration, len(cudaPIDs))
	if jobFile == "" && len(cudaPIDs) > 1 {
		var wg sync.WaitGroup
		errCh := make(chan error, len(cudaPIDs))
		for i, pid := range cudaPIDs {
			i, pid := i, pid
			wg.Add(1)
			go func() {
				defer wg.Done()
				dur, err := lockWithJobFileTimed(ctx, pid, jobFile, log)
				lockDurs[i] = dur
				if err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		if err, ok := <-errCh; ok && err != nil {
			timings.LockDuration = time.Since(lockStart)
			timings.PerPIDLockDuration = buildPerPIDDurationMap(cudaPIDs, lockDurs)
			timings.TotalDuration = time.Since(start)
			return timings, err
		}
	} else {
		for i, pid := range cudaPIDs {
			dur, err := lockWithJobFileTimed(ctx, pid, jobFile, log)
			lockDurs[i] = dur
			if err != nil {
				timings.LockDuration = time.Since(lockStart)
				timings.PerPIDLockDuration = buildPerPIDDurationMap(cudaPIDs, lockDurs)
				timings.TotalDuration = time.Since(start)
				return timings, err
			}
		}
	}
	timings.LockDuration = time.Since(lockStart)
	timings.PerPIDLockDuration = buildPerPIDDurationMap(cudaPIDs, lockDurs)
	summarizeActionPIDTimings(log, actionLock, timings.LockDuration, cudaPIDs, lockDurs, 0)

	ckptStart := time.Now()
	ckptDurs := make([]time.Duration, len(cudaPIDs))
	if jobFile == "" && len(cudaPIDs) > 1 {
		var g errgroup.Group
		if concurrencyLimit > 0 {
			g.SetLimit(concurrencyLimit)
		}
		for i, pid := range cudaPIDs {
			i, pid := i, pid
			g.Go(func() error {
				dur, err := checkpointWithJobFileTimed(ctx, pid, jobFile, log)
				ckptDurs[i] = dur
				return err
			})
		}
		if err := g.Wait(); err != nil {
			timings.CheckpointDuration = time.Since(ckptStart)
			timings.PerPIDCheckpointDuration = buildPerPIDDurationMap(cudaPIDs, ckptDurs)
			timings.TotalDuration = time.Since(start)
			return timings, err
		}
	} else {
		for i, pid := range cudaPIDs {
			dur, err := checkpointWithJobFileTimed(ctx, pid, jobFile, log)
			ckptDurs[i] = dur
			if err != nil {
				timings.CheckpointDuration = time.Since(ckptStart)
				timings.PerPIDCheckpointDuration = buildPerPIDDurationMap(cudaPIDs, ckptDurs)
				timings.TotalDuration = time.Since(start)
				return timings, err
			}
		}
	}
	timings.CheckpointDuration = time.Since(ckptStart)
	timings.PerPIDCheckpointDuration = buildPerPIDDurationMap(cudaPIDs, ckptDurs)
	summarizeActionPIDTimings(log, actionCheckpoint, timings.CheckpointDuration, cudaPIDs, ckptDurs, concurrencyLimit)

	if err := refreshJobFileArtifact(jobFile, checkpointDir); err != nil {
		timings.TotalDuration = time.Since(start)
		return timings, err
	}
	timings.TotalDuration = time.Since(start)

	return timings, nil
}

// RestoreAndUnlockProcessTree restores and unlocks CUDA state for the given PIDs. It
// runs inside nsrestore and shares its process group so cancellation reaches the CUDA
// helper. helperBinaryPath identifies the binary in that namespace, including through
// an inherited descriptor opened before CRIU restores the workload filesystem.
func RestoreAndUnlockProcessTree(ctx context.Context, cudaPIDs []int, deviceMap, helperBinaryPath string, log logr.Logger) (RestorePhaseTimings, error) {
	var timings RestorePhaseTimings
	concurrencyLimit := cudaCheckpointConcurrencyLimit()

	start := time.Now()
	restoreStart := time.Now()
	restoreDurs := make([]time.Duration, len(cudaPIDs))
	if len(cudaPIDs) > 1 {
		var g errgroup.Group
		if concurrencyLimit > 0 {
			g.SetLimit(concurrencyLimit)
		}
		for i, pid := range cudaPIDs {
			i, pid := i, pid
			g.Go(func() error {
				dur, err := restoreProcessTimed(ctx, pid, deviceMap, helperBinaryPath, log)
				restoreDurs[i] = dur
				return err
			})
		}
		if err := g.Wait(); err != nil {
			timings.RestoreDuration = time.Since(restoreStart)
			timings.PerPIDRestoreDuration = buildPerPIDDurationMap(cudaPIDs, restoreDurs)
			timings.TotalDuration = time.Since(start)
			return timings, err
		}
	} else {
		for i, pid := range cudaPIDs {
			dur, err := restoreProcessTimed(ctx, pid, deviceMap, helperBinaryPath, log)
			restoreDurs[i] = dur
			if err != nil {
				timings.RestoreDuration = time.Since(restoreStart)
				timings.PerPIDRestoreDuration = buildPerPIDDurationMap(cudaPIDs, restoreDurs)
				timings.TotalDuration = time.Since(start)
				return timings, err
			}
		}
	}
	timings.RestoreDuration = time.Since(restoreStart)
	timings.PerPIDRestoreDuration = buildPerPIDDurationMap(cudaPIDs, restoreDurs)
	summarizeActionPIDTimings(log, actionRestore, timings.RestoreDuration, cudaPIDs, restoreDurs, concurrencyLimit)

	unlockStart := time.Now()
	unlockDurs := make([]time.Duration, len(cudaPIDs))
	if len(cudaPIDs) > 1 {
		var wg sync.WaitGroup
		errCh := make(chan error, len(cudaPIDs))
		for i, pid := range cudaPIDs {
			i, pid := i, pid
			wg.Add(1)
			go func() {
				defer wg.Done()
				dur, err := unlockTimed(ctx, pid, helperBinaryPath, log)
				unlockDurs[i] = dur
				if err != nil {
					state, stateErr := getState(ctx, pid, helperBinaryPath)
					if stateErr == nil && state == "running" {
						log.Info("cuda-checkpoint-helper unlock returned error but process is already running", "pid", pid)
						return
					}
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		if err, ok := <-errCh; ok && err != nil {
			timings.UnlockDuration = time.Since(unlockStart)
			timings.PerPIDUnlockDuration = buildPerPIDDurationMap(cudaPIDs, unlockDurs)
			timings.TotalDuration = time.Since(start)
			return timings, err
		}
	} else {
		for i, pid := range cudaPIDs {
			dur, err := unlockTimed(ctx, pid, helperBinaryPath, log)
			unlockDurs[i] = dur
			if err != nil {
				timings.UnlockDuration = time.Since(unlockStart)
				timings.PerPIDUnlockDuration = buildPerPIDDurationMap(cudaPIDs, unlockDurs)
				timings.TotalDuration = time.Since(start)
				state, stateErr := getState(ctx, pid, helperBinaryPath)
				if stateErr == nil && state == "running" {
					log.Info("cuda-checkpoint-helper unlock returned error but process is already running", "pid", pid)
					continue
				}
				return timings, err
			}
		}
	}
	timings.UnlockDuration = time.Since(unlockStart)
	timings.PerPIDUnlockDuration = buildPerPIDDurationMap(cudaPIDs, unlockDurs)
	summarizeActionPIDTimings(log, actionUnlock, timings.UnlockDuration, cudaPIDs, unlockDurs, 0)
	timings.TotalDuration = time.Since(start)

	return timings, nil
}

// RollbackCheckpointedProcessTree restores and unlocks CUDA state on the source
// host when a downstream capture step (such as CRIU dump) fails after
// CheckpointProcessTree succeeded, preventing GPUs on surviving/reused nodes
// from remaining wedged in CHECKPOINTED/LOCKED state.
func RollbackCheckpointedProcessTree(ctx context.Context, cudaPIDs []int, jobFile, helperBinaryPath string, log logr.Logger) error {
	if helperBinaryPath == "" {
		helperBinaryPath = cudaCheckpointHelperBinary
	}
	var errs error
	for _, pid := range cudaPIDs {
		if pid <= 0 {
			continue
		}
		state, stateErr := getStateWithJobFile(ctx, pid, jobFile, helperBinaryPath)
		if stateErr == nil && state == "running" {
			continue
		}
		if stateErr != nil || state == "checkpointed" {
			if rErr := restoreWithJobFile(ctx, pid, jobFile, helperBinaryPath, log); rErr != nil {
				errs = errors.Join(errs, fmt.Errorf("rollback restore pid %d: %w", pid, rErr))
			}
		}
		if uErr := unlockWithJobFile(ctx, pid, jobFile, helperBinaryPath, log); uErr != nil {
			afterState, afterErr := getStateWithJobFile(ctx, pid, jobFile, helperBinaryPath)
			if afterErr == nil && afterState == "running" {
				continue
			}
			errs = errors.Join(errs, fmt.Errorf("rollback unlock pid %d: %w", pid, uErr))
		}
	}
	return errs
}
