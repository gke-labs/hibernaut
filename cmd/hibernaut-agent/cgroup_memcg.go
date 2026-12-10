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
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func parseCgroupMemoryStatReclaimableBytes(content string) int64 {
	const (
		maxInt64          = uint64(^uint64(0) >> 1)
		mappedHotGuardMax = uint64(256 * 1024 * 1024)
	)
	var inactiveFile, activeFile, fileMapped, fileDirty, fileWriteback uint64
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "inactive_file":
			inactiveFile = val
		case "active_file":
			activeFile = val
		case "file_mapped":
			fileMapped = val
		case "file_dirty":
			fileDirty = val
		case "file_writeback":
			fileWriteback = val
		}
	}
	reclaimable := saturatingSubUint64(
		saturatingSubUint64(
			saturatingAddUint64(inactiveFile, activeFile),
			saturatingAddUint64(fileDirty, fileWriteback),
		),
		min(fileMapped, mappedHotGuardMax),
	)
	if reclaimable > maxInt64 {
		return int64(maxInt64)
	}
	return int64(reclaimable)
}

func readCgroupReclaimableFileBytes(path string) int64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return parseCgroupMemoryStatReclaimableBytes(string(raw))
}

func requiredPodCgroupCaptureHeadroom(podGPUs int64) int64 {
	_, bounceWindow, progressFloor, _ := computeTmpfsSafetyHeadroom(0, podGPUs, 1)
	if podGPUs > 0 {
		const mib = int64(1024 * 1024)
		return bounceWindow + max(progressFloor, podGPUs*256*mib) + 256*mib
	}
	return progressFloor
}

func cgroupAncestorScopes(cgBase, cgRel string) (scopes []string, podSliceDir, containerDir string) {
	cleanBase := filepath.Clean(cgBase)
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Clean(filepath.Join(cleanBase, podRel))
		containerDir = filepath.Clean(filepath.Join(cleanBase, podRel, subRel))
	} else {
		containerDir = filepath.Clean(filepath.Join(cleanBase, cgRel))
		parent := filepath.Clean(filepath.Dir(containerDir))
		if parent != cleanBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}
	seen := make(map[string]bool, 6)
	cur := containerDir
	basePrefix := cleanBase
	if basePrefix != "/" {
		basePrefix += string(filepath.Separator)
	}
	for cur != "" && cur != "." {
		if cur != cleanBase && cleanBase != "/" && !strings.HasPrefix(cur, basePrefix) {
			break
		}
		if !seen[cur] {
			seen[cur] = true
			scopes = append(scopes, cur)
		}
		if cur == cleanBase || cur == "/" {
			break
		}
		next := filepath.Clean(filepath.Dir(cur))
		if next == cur {
			break
		}
		cur = next
	}
	return scopes, podSliceDir, containerDir
}

func (a *HibernautAgent) checkPodCgroupCaptureHeadroom(ctx context.Context, pod *corev1.Pod, containerID string, leaveRunning bool) error {
	if pod == nil {
		return nil
	}
	if a == nil || a.rt == nil || strings.TrimSpace(containerID) == "" || resolveCgroupRootFromHostPIDFn == nil {
		return nil
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return nil
	}
	resolvedCg, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(resolvedCg) == "" {
		return nil
	}
	cgRel := strings.TrimSpace(resolvedCg)

	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	scopes, podSliceDir, containerDir := cgroupAncestorScopes(cgBase, cgRel)

	podGPUs := workload.PodGPUCount(pod)
	requiredHeadroom := requiredPodCgroupCaptureHeadroom(podGPUs)

	var elevationDelta int64
	var ctrElevatedTarget int64
	if !leaveRunning && a.shouldRelaxMemcgOnEvacuate(pod) {
		canElevate := podGPUs > 0 || (pod.Annotations != nil && pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate] == "true")
		ctrMaxPath := filepath.Join(containerDir, "memory.max")
		_, ctrMaxErr := os.Stat(ctrMaxPath)
		if canElevate && (ctrMaxErr == nil || !os.IsNotExist(ctrMaxErr)) {
			a.memcgMu.Lock()
			reserved := a.memcgReservedBytes
			a.memcgMu.Unlock()
			if hostMemAvail, ok := readHostMemAvailableBytes(); ok {
				availHeadroom := hostMemAvail - int64(memcgHostSafetyReserveBytes) - reserved
				if availHeadroom > 0 {
					gpuCount := max(podGPUs, int64(1))
					maxBound := gpuCount * resolveMemcgPerGPUEvacuationBytes()
					elevationDelta = min(maxBound, availHeadroom)
					if elevationDelta > 0 {
						ctrCurUsage, hasCtrCur := readCgroupUintFile(filepath.Join(containerDir, "memory.current"))
						if !hasCtrCur {
							if ctrOrigRaw, rErr := os.ReadFile(ctrMaxPath); rErr == nil {
								ctrOrigStr := strings.TrimSpace(string(ctrOrigRaw))
								if ctrOrigStr != "max" {
									if parsedLim, pErr := strconv.ParseInt(ctrOrigStr, 10, 64); pErr == nil && parsedLim > 0 {
										ctrCurUsage = parsedLim / 2
									}
								}
							}
						}
						ctrElevatedTarget = pageAlign4K(ctrCurUsage + elevationDelta)
					}
				}
			}
		}
	}

	type tightestLevel struct {
		dir               string
		maxBytes          int64
		limitAfterElev    int64
		curBytes          int64
		reclaimableFile   int64
		effectiveUsed     int64
		effectiveHeadroom int64
	}
	var tightest tightestLevel
	var boundedScopes []tightestLevel
	hasBounded := false

	for _, dir := range scopes {
		maxRaw, err := os.ReadFile(filepath.Join(dir, "memory.max"))
		if err != nil {
			continue
		}
		maxStr := strings.TrimSpace(string(maxRaw))
		if maxStr == "" || maxStr == "max" {
			continue
		}
		maxBytes, pErr := strconv.ParseInt(maxStr, 10, 64)
		if pErr != nil || maxBytes <= 0 {
			continue
		}
		curBytes, ok := readCgroupUintFile(filepath.Join(dir, "memory.current"))
		if !ok {
			continue
		}
		reclaimableFile := readCgroupReclaimableFileBytes(filepath.Join(dir, "memory.stat"))
		effectiveUsed := max(int64(0), curBytes-reclaimableFile)
		currentEffectiveHeadroom := max(int64(0), maxBytes-effectiveUsed)
		levelHeadroom := currentEffectiveHeadroom
		limitAfterElev := maxBytes
		if elevationDelta > 0 {
			cleanDir := filepath.Clean(dir)
			if cleanDir == containerDir {
				elevatedTarget := max(maxBytes, ctrElevatedTarget)
				limitAfterElev = elevatedTarget
				elevatedHeadroom := max(int64(0), elevatedTarget-effectiveUsed)
				levelHeadroom = max(currentEffectiveHeadroom, elevatedHeadroom)
			} else if podSliceDir != "" && cleanDir == podSliceDir {
				elevatedTarget := max(maxBytes, max(pageAlign4K(curBytes+elevationDelta), ctrElevatedTarget))
				limitAfterElev = elevatedTarget
				elevatedHeadroom := max(int64(0), elevatedTarget-effectiveUsed)
				levelHeadroom = max(currentEffectiveHeadroom, elevatedHeadroom)
			}
		}
		level := tightestLevel{
			dir:               dir,
			maxBytes:          maxBytes,
			limitAfterElev:    limitAfterElev,
			curBytes:          curBytes,
			reclaimableFile:   reclaimableFile,
			effectiveUsed:     effectiveUsed,
			effectiveHeadroom: levelHeadroom,
		}
		boundedScopes = append(boundedScopes, level)
		if !hasBounded || levelHeadroom < tightest.effectiveHeadroom {
			hasBounded = true
			tightest = level
		}
	}
	if hasBounded && tightest.effectiveHeadroom < requiredHeadroom {
		return fmt.Errorf("insufficient pod/container cgroup memory headroom at %s for tmpfs checkpoint preflight on pod %s/%s: %d MiB available (memory.max=%d MiB, memory.current=%d MiB, reclaimable_file=%d MiB, effective_used=%d MiB) < %d MiB required",
			tightest.dir, pod.Namespace, pod.Name,
			tightest.effectiveHeadroom/(1024*1024),
			tightest.maxBytes/(1024*1024),
			tightest.curBytes/(1024*1024),
			tightest.reclaimableFile/(1024*1024),
			tightest.effectiveUsed/(1024*1024),
			requiredHeadroom/(1024*1024))
	}
	if !leaveRunning && writeCgroupMemoryReclaimFn != nil {
		for _, sc := range boundedScopes {
			if sc.reclaimableFile <= 0 {
				continue
			}
			curNow := sc.curBytes
			if refreshedCur, ok := readCgroupUintFile(filepath.Join(sc.dir, "memory.current")); ok {
				curNow = refreshedCur
			}
			rawFree := sc.maxBytes - curNow
			if rawFree >= requiredHeadroom {
				continue
			}
			var shortfall int64
			if rawFree+sc.reclaimableFile >= requiredHeadroom {
				shortfall = requiredHeadroom - rawFree
			} else if elevFree := sc.limitAfterElev - curNow; elevFree < requiredHeadroom && elevFree+sc.reclaimableFile >= requiredHeadroom {
				shortfall = requiredHeadroom - elevFree
			}
			if shortfall <= 0 {
				continue
			}
			reclaimPath := filepath.Join(sc.dir, "memory.reclaim")
			err := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", shortfall)))
			if err != nil && errors.Is(err, syscall.EINVAL) {
				err = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", shortfall)))
			}
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					a.log.V(1).Info("Proactive cgroup memory.reclaim returned non-fatal error",
						"pod", pod.Name, "scope", sc.dir, "shortfallMiB", shortfall/(1024*1024), "error", err.Error())
				}
			} else {
				a.log.Info("Proactively reclaimed clean cgroup file page cache before checkpoint",
					"pod", pod.Name, "scope", sc.dir, "shortfallMiB", shortfall/(1024*1024), "reclaimableMiB", sc.reclaimableFile/(1024*1024))
			}
		}
	}
	return nil
}

func (a *HibernautAgent) activeConcurrentCapturePeers() int64 {
	if a == nil {
		return 1
	}
	a.mu.Lock()
	n := int64(len(a.activeCaptures))
	a.mu.Unlock()
	if n < 1 {
		return 1
	}
	return n
}

func (a *HibernautAgent) candidateCaptureSpilloverDir() string {
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_CAPTURE_SPILLOVER_DIR")); raw != "" {
		return raw
	}
	if a != nil && a.gcsClient != nil && strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath) != "" {
		return strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)
	}
	return ""
}

func (a *HibernautAgent) reserveCapturePreflightAtBasePath(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	leaveRunning bool,
	basePath string,
) (*gcsstore.StagingReservation, error) {
	const (
		mib = int64(1024 * 1024)
		gib = 1024 * mib
	)
	rawMinEnv, hasMinEnv := os.LookupEnv("HIBERNAUT_MIN_HOST_AVAILABLE_MIB")
	_, hasPerGPUEnv := os.LookupEnv("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB")
	if hasMinEnv && strings.TrimSpace(rawMinEnv) != "" {
		if parsed, err := strconv.ParseInt(strings.TrimSpace(rawMinEnv), 10, 64); err == nil && parsed <= 0 {
			return &gcsstore.StagingReservation{}, nil
		}
	}

	isTmpfs := false
	if isTmpfsStagingPathFn != nil {
		isTmpfs = isTmpfsStagingPathFn(basePath)
	}
	podGPUs := workload.PodGPUCount(pod)
	hasExplicitEnvOverride := (hasMinEnv && strings.TrimSpace(rawMinEnv) != "") || hasPerGPUEnv

	if isTmpfs {
		if err := a.checkPodCgroupCaptureHeadroom(ctx, pod, containerID, leaveRunning); err != nil {
			return nil, err
		}
		if hasExplicitEnvOverride {
			minMiB := parseNonNegativeInt64Env("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", 4096)
			if minMiB <= 0 {
				return &gcsstore.StagingReservation{}, nil
			}
			perGPUMiB := parseNonNegativeInt64Env("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB", minMiB)
			explicitBytes := minMiB * mib
			if podGPUs > 1 && perGPUMiB > 0 {
				if gpuFootprint := podGPUs * perGPUMiB * mib; gpuFootprint > explicitBytes {
					explicitBytes = gpuFootprint
				}
			}
			if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
				memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
				if memAvail < explicitBytes {
					return nil, fmt.Errorf("insufficient host MemAvailable for checkpoint preflight on node %s: %d MiB available < %d MiB required (HIBERNAUT_MIN_HOST_AVAILABLE_MIB)",
						a.effectiveNodeName(), memAvail/mib, explicitBytes/mib)
				}
			}
			if statfsAvailBytesFn != nil {
				if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
					diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
					if diskAvail < explicitBytes {
						return nil, fmt.Errorf("insufficient staging filesystem space on %s for checkpoint preflight: %d MiB available < %d MiB required (HIBERNAUT_MIN_HOST_AVAILABLE_MIB)",
							basePath, diskAvail/mib, explicitBytes/mib)
					}
				}
			}
			// Reserve only progressFloor (512 MiB) inside gcsstore so gcsstore's internal
			// ramReserve never double-charges +4 GiB on top of explicitBytes.
			resSlice := min(explicitBytes, 512*mib)
			return gcsstore.ReserveStagingBytes(basePath, "", resSlice, false)
		}

		memTotal, _ := readHostMemTotalBytes()
		peers := a.activeConcurrentCapturePeers()
		_, bounceWindow, progressFloor, _ := computeTmpfsSafetyHeadroom(memTotal, podGPUs, peers)
		nodeReserve, _, _, singlePeerRequired := computeTmpfsSafetyHeadroom(memTotal, podGPUs, 1)
		// gcsstore.ReservedUnwrittenTmpfsBytes() already accounts for (existing_peers * progressFloor),
		// so comparing memAvailRaw - ReservedUnwrittenTmpfsBytes() against nodeReserve + bounceWindow + progressFloor
		// enforces node_reserve + bounce_window + peers * progress_floor without double-charging.
		extraPeerCount := max(int64(0), peers-1)
		untrackedPeerBytes := max(int64(0), extraPeerCount*progressFloor-gcsstore.ReservedUnwrittenTmpfsBytes())
		requiredAvailAfterReserved := singlePeerRequired + untrackedPeerBytes
		if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
			memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
			if memAvail < requiredAvailAfterReserved {
				return nil, fmt.Errorf("insufficient host MemAvailable for tmpfs checkpoint preflight on node %s: %d MiB available < %d MiB required (node_reserve=%d MiB + bounce_window=%d MiB + %d*progress_floor=%d MiB)",
					a.effectiveNodeName(), memAvail/mib, requiredAvailAfterReserved/mib, nodeReserve/mib, bounceWindow/mib, peers, (peers*progressFloor)/mib)
			}
		}
		fsMinNeeded := bounceWindow + progressFloor
		if statfsAvailBytesFn != nil {
			if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
				diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
				if diskAvail < fsMinNeeded {
					return nil, fmt.Errorf("insufficient staging filesystem space on %s for tmpfs checkpoint preflight: %d MiB available < %d MiB required",
						basePath, diskAvail/mib, fsMinNeeded/mib)
				}
			}
		}
		return gcsstore.ReserveStagingBytes(basePath, "", progressFloor, false)
	}

	// Disk / NVMe Local SSD staging (!isTmpfs): only require host RAM for bounce buffers +
	// upload buffers (min(4 GiB, podGPUs * 2 GiB) + gcsstore's ramReserve), never podGPUs*4GiB + 4GiB!
	var requiredRAMBytes int64
	var requiredDiskBytes int64
	if hasExplicitEnvOverride {
		minMiB := parseNonNegativeInt64Env("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", 4096)
		if minMiB <= 0 {
			return &gcsstore.StagingReservation{}, nil
		}
		perGPUMiB := parseNonNegativeInt64Env("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB", minMiB)
		requiredRAMBytes = minMiB * mib
		if podGPUs > 1 && perGPUMiB > 0 {
			if gpuFootprint := podGPUs * perGPUMiB * mib; gpuFootprint > requiredRAMBytes {
				requiredRAMBytes = gpuFootprint
			}
		}
		requiredDiskBytes = requiredRAMBytes
	} else {
		memTotal, _ := readHostMemTotalBytes()
		gcsRamReserve := int64(3 * gib)
		if memTotal > 0 {
			gcsRamReserve = min(4*gib, memTotal/20)
		}
		bounceAndUpload := min(4*gib, max(int64(0), podGPUs)*2*gib)
		requiredRAMBytes = bounceAndUpload + gcsRamReserve
		requiredDiskBytes = max(2*gib, bounceAndUpload)
	}

	if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
		memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
		if memAvail < requiredRAMBytes {
			return nil, fmt.Errorf("insufficient host MemAvailable for disk-backed checkpoint preflight on node %s: %d MiB available < %d MiB required",
				a.effectiveNodeName(), memAvail/mib, requiredRAMBytes/mib)
		}
	}
	if statfsAvailBytesFn != nil {
		if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
			diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
			if diskAvail < requiredDiskBytes {
				return nil, fmt.Errorf("insufficient staging filesystem space on %s for checkpoint preflight: %d MiB available < %d MiB required",
					basePath, diskAvail/mib, requiredDiskBytes/mib)
			}
		}
	}
	res, err := gcsstore.ReserveStagingBytes(basePath, "", requiredDiskBytes, false)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// reserveCapturePreflightHeadroomForCapture enforces capture
// staging headroom and allows spillover ONLY onto verified NVMe Local SSD (never
// slow pd-balanced / pd-standard boot nodefs).
func (a *HibernautAgent) reserveCapturePreflightHeadroomForCapture(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	leaveRunning bool,
) (*gcsstore.StagingReservation, string, error) {
	basePath := "/checkpoints"
	if a != nil && a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		basePath = strings.TrimSpace(a.cfg.Storage.BasePath)
	}
	res, primaryErr := a.reserveCapturePreflightAtBasePath(ctx, pod, containerID, leaveRunning, basePath)
	if primaryErr == nil {
		return res, basePath, nil
	}

	spilloverCandidate := a.candidateCaptureSpilloverDir()
	if spilloverCandidate != "" && filepath.Clean(spilloverCandidate) != filepath.Clean(basePath) {
		if isVerifiedNVMeLocalSSDPathFn != nil && isVerifiedNVMeLocalSSDPathFn(spilloverCandidate) {
			if dirErr := ensurePrivateStagingDir(spilloverCandidate); dirErr == nil {
				if spillRes, spillErr := a.reserveCapturePreflightAtBasePath(ctx, pod, containerID, leaveRunning, spilloverCandidate); spillErr == nil {
					if a != nil {
						a.log.Info("Spilling capture staging onto verified NVMe Local SSD after primary tmpfs headroom shortfall",
							"primaryBasePath", basePath,
							"spilloverBasePath", spilloverCandidate,
							"primaryError", primaryErr.Error(),
						)
					}
					return spillRes, spilloverCandidate, nil
				}
			}
		} else if a != nil {
			a.log.Info("Refusing capture staging spillover onto non-Local-SSD directory (pd-balanced/pd-standard/boot nodefs prohibited)",
				"candidateDir", spilloverCandidate,
				"primaryError", primaryErr.Error(),
			)
		}
	}
	return nil, basePath, primaryErr
}

// reserveCapturePreflightHeadroom preserves the single-argument helper signature.
func (a *HibernautAgent) reserveCapturePreflightHeadroom(pod *corev1.Pod) (*gcsstore.StagingReservation, error) {
	res, _, err := a.reserveCapturePreflightHeadroomForCapture(context.Background(), pod, "", false)
	return res, err
}

func (a *HibernautAgent) checkCapturePreflightHeadroom(pod *corev1.Pod) error {
	res, err := a.reserveCapturePreflightHeadroom(pod)
	if res != nil {
		res.Release()
	}
	return err
}

type memcgElevationEntry struct {
	path          string
	origValue     string
	markerPath    string
	reservedBytes int64
	restored      bool
}

type elevatedMemcgLimitRecord struct {
	Path      string `json:"path"`
	OrigValue string `json:"origValue"`
}

type elevatedMemcgMarker struct {
	CgroupRoot   string                     `json:"cgroupRoot"`
	PodNamespace string                     `json:"podNamespace,omitempty"`
	PodName      string                     `json:"podName,omitempty"`
	PodUID       string                     `json:"podUID,omitempty"`
	ContainerID  string                     `json:"containerID,omitempty"`
	Phase        string                     `json:"phase,omitempty"`
	CreatedAt    string                     `json:"createdAt,omitempty"`
	Limits       []elevatedMemcgLimitRecord `json:"limits"`
}

func (a *HibernautAgent) waitForActiveRestores(timeout time.Duration) bool {
	if a == nil {
		return true
	}
	done := make(chan struct{})
	go func() {
		a.restoreWG.Wait()
		close(done)
	}()
	if timeout <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		a.log.Info("Timed out waiting for in-flight restores to finish during SIGTERM drain; startup memcg markers remain on disk for reconciliation",
			"timeout", timeout.String())
		return false
	}
}

func readProcessVisibleDevicesEnv(hostPID int) string {
	if hostPID <= 0 {
		return ""
	}
	for _, p := range []string{
		filepath.Join(agentProcRootPath, strconv.Itoa(hostPID), "environ"),
		filepath.Join("/proc", strconv.Itoa(hostPID), "environ"),
	} {
		raw, err := os.ReadFile(p)
		if err != nil || len(raw) == 0 {
			continue
		}
		for _, kv := range bytes.Split(raw, []byte{0}) {
			if bytes.HasPrefix(kv, []byte("NVIDIA_VISIBLE_DEVICES=")) {
				return strings.TrimSpace(string(bytes.TrimPrefix(kv, []byte("NVIDIA_VISIBLE_DEVICES="))))
			}
		}
	}
	return ""
}

const (
	defaultPodVRAMCacheTTL    = 2 * time.Minute
	maxPodVRAMCacheEntries    = 256
	defaultSharedGPUSampleTTL = 1 * time.Second
)

type gpuMemorySample struct {
	idx        string
	uuid       string
	usedBytes  int64
	totalBytes int64
}

type cachedPodVRAMEntry struct {
	usedBytes         int64
	perGPUMemoryTotal int64
	pauseSessionGen   uint64
	cachedAt          time.Time
}

type sharedHostGPUSample struct {
	samples       []gpuMemorySample
	podGPUUUIDs   map[string]cuda.PodGPUAllocation
	hasBatchUUIDs bool
	ok            bool
	sampledAt     time.Time
}

type sharedGPUSampleFlight struct {
	done   chan struct{}
	result sharedHostGPUSample
}

var (
	podVRAMCacheMu          sync.Mutex
	podVRAMCache            = make(map[string]cachedPodVRAMEntry)
	nodeGPUMemoryTotalBytes atomic.Int64

	sharedGPUSampleMu     sync.Mutex
	sharedGPUSampleCached sharedHostGPUSample
	sharedGPUSampleInProg *sharedGPUSampleFlight
)

func podVRAMCacheKey(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" {
		return "uid:" + uid
	}
	name := strings.TrimSpace(pod.Name)
	if name == "" {
		return ""
	}
	return "nsname:" + strings.TrimSpace(pod.Namespace) + "/" + name
}

func effectivePodVRAMCacheTTL() time.Duration {
	if podVRAMCacheTTL > 0 {
		return podVRAMCacheTTL
	}
	return defaultPodVRAMCacheTTL
}

func podVRAMNow() time.Time {
	if podVRAMCacheNowFn != nil {
		return podVRAMCacheNowFn()
	}
	return time.Now()
}

func storeCachedPodVRAMForPause(pod *corev1.Pod, usedBytes, perGPUMemoryTotal int64, pauseSessionGen uint64) {
	key := podVRAMCacheKey(pod)
	if key == "" || usedBytes <= 0 || pauseSessionGen == 0 {
		return
	}
	now := podVRAMNow()
	ttl := effectivePodVRAMCacheTTL()
	podVRAMCacheMu.Lock()
	if podVRAMCache == nil {
		podVRAMCache = make(map[string]cachedPodVRAMEntry)
	}
	if len(podVRAMCache) >= maxPodVRAMCacheEntries {
		for k, ent := range podVRAMCache {
			if now.Sub(ent.cachedAt) > ttl {
				delete(podVRAMCache, k)
			}
		}
		if len(podVRAMCache) >= maxPodVRAMCacheEntries {
			var oldestKey string
			var oldestAt time.Time
			for k, ent := range podVRAMCache {
				if oldestKey == "" || ent.cachedAt.Before(oldestAt) {
					oldestKey = k
					oldestAt = ent.cachedAt
				}
			}
			if oldestKey != "" {
				delete(podVRAMCache, oldestKey)
			}
		}
	}
	podVRAMCache[key] = cachedPodVRAMEntry{
		usedBytes:         usedBytes,
		perGPUMemoryTotal: perGPUMemoryTotal,
		pauseSessionGen:   pauseSessionGen,
		cachedAt:          now,
	}
	podVRAMCacheMu.Unlock()
}

func lookupCachedPodVRAMForPauseGen(pod *corev1.Pod, pauseSessionGen uint64) (int64, int64, bool) {
	key := podVRAMCacheKey(pod)
	if key == "" || pauseSessionGen == 0 {
		return 0, 0, false
	}
	now := podVRAMNow()
	ttl := effectivePodVRAMCacheTTL()
	podVRAMCacheMu.Lock()
	defer podVRAMCacheMu.Unlock()
	ent, ok := podVRAMCache[key]
	if !ok {
		return 0, 0, false
	}
	if now.Sub(ent.cachedAt) > ttl {
		delete(podVRAMCache, key)
		return 0, 0, false
	}
	if ent.pauseSessionGen != pauseSessionGen {
		return 0, 0, false
	}
	if ent.usedBytes <= 0 {
		return 0, ent.perGPUMemoryTotal, false
	}
	return ent.usedBytes, ent.perGPUMemoryTotal, true
}

func resetPodVRAMCacheForTest() {
	podVRAMCacheMu.Lock()
	podVRAMCache = make(map[string]cachedPodVRAMEntry)
	podVRAMCacheMu.Unlock()
	sharedGPUSampleMu.Lock()
	sharedGPUSampleCached = sharedHostGPUSample{}
	sharedGPUSampleInProg = nil
	sharedGPUSampleMu.Unlock()
	nodeGPUMemoryTotalBytes.Store(0)
}

func parseNvidiaSMIGPUMemoryOutput(raw string) []gpuMemorySample {
	var all []gpuMemorySample
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.Split(line, ",")
		if len(parts) < 3 {
			continue
		}
		usedMiB, pErr := strconv.ParseInt(strings.TrimSpace(parts[2]), 10, 64)
		if pErr != nil || usedMiB < 0 {
			continue
		}
		var totalBytes int64
		if len(parts) >= 4 {
			if totalMiB, tErr := strconv.ParseInt(strings.TrimSpace(parts[3]), 10, 64); tErr == nil && totalMiB > 0 {
				totalBytes = totalMiB * 1024 * 1024
			}
		}
		all = append(all, gpuMemorySample{
			idx:        strings.TrimSpace(parts[0]),
			uuid:       strings.TrimSpace(parts[1]),
			usedBytes:  usedMiB * 1024 * 1024,
			totalBytes: totalBytes,
		})
	}
	return all
}

func recordNodeGPUMemoryTotalFromSamples(samples []gpuMemorySample) int64 {
	var maxTotal int64
	for _, g := range samples {
		if g.totalBytes > maxTotal {
			maxTotal = g.totalBytes
		}
	}
	if maxTotal > 0 {
		nodeGPUMemoryTotalBytes.Store(maxTotal)
	}
	return maxTotal
}

func defaultQueryHostGPUMemorySamples(ctx context.Context) ([]gpuMemorySample, bool) {
	if isCPUNodeClassEnv() || IsAnyNVMLCollectorPauseActive() {
		return nil, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	qCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()

	var cmd *exec.Cmd
	if _, err := os.Stat("/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "/usr/local/nvidia/bin/nvidia-smi", "--query-gpu=index,uuid,memory.used,memory.total", "--format=csv,noheader,nounits")
	} else if _, err := os.Stat("/host/proc/1/root/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"/usr/local/nvidia/bin/nvidia-smi", "--query-gpu=index,uuid,memory.used,memory.total", "--format=csv,noheader,nounits")
	} else {
		return nil, false
	}
	cmd.Env = []string{
		"PATH=/usr/local/nvidia/bin:/usr/bin:/bin",
		"LD_LIBRARY_PATH=/usr/local/nvidia/lib64",
	}
	out, err := cmd.Output()
	if err != nil {
		return nil, false
	}
	samples := parseNvidiaSMIGPUMemoryOutput(string(out))
	if len(samples) == 0 {
		return nil, false
	}
	recordNodeGPUMemoryTotalFromSamples(samples)
	return samples, true
}

func defaultListAllPodGPUUUIDs(ctx context.Context) (map[string]cuda.PodGPUAllocation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	qCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	return cuda.ListAllPodGPUUUIDs(qCtx)
}

func extractPodUUIDsFromBatch(pod *corev1.Pod, batch map[string]cuda.PodGPUAllocation) []string {
	if pod == nil || len(batch) == 0 {
		return nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	name := strings.TrimSpace(pod.Name)
	if ns == "" || name == "" {
		return nil
	}
	alloc, ok := batch[ns+"/"+name]
	if !ok {
		return nil
	}
	if len(pod.Spec.Containers) > 0 {
		c0 := strings.TrimSpace(pod.Spec.Containers[0].Name)
		if c0 != "" {
			if uuids := alloc.ByContainer[c0]; len(uuids) > 0 {
				return uuids
			}
		}
	}
	return alloc.AllUUIDs
}

func matchSamplesByUUIDList(uuids []string, samples []gpuMemorySample) (usedBytes, perGPUMemTotal int64, matchedCount int) {
	if len(uuids) == 0 || len(samples) == 0 {
		return 0, 0, 0
	}
	want := make(map[string]bool, len(uuids))
	for _, u := range uuids {
		if norm := strings.ToLower(strings.TrimSpace(u)); norm != "" {
			want[norm] = true
		}
	}
	if len(want) == 0 {
		return 0, 0, 0
	}
	for _, g := range samples {
		if want[strings.ToLower(strings.TrimSpace(g.uuid))] {
			usedBytes += g.usedBytes
			if g.totalBytes > perGPUMemTotal {
				perGPUMemTotal = g.totalBytes
			}
			matchedCount++
		}
	}
	return usedBytes, perGPUMemTotal, matchedCount
}

func resolvePodUUIDsForSample(ctx context.Context, pod *corev1.Pod, batch map[string]cuda.PodGPUAllocation, hasBatch bool) []string {
	if getPodGPUUUIDsFn != nil {
		if uuids, err := getPodGPUUUIDsFn(ctx, pod); err == nil && len(uuids) > 0 {
			return uuids
		}
		return nil
	}
	if hasBatch {
		return extractPodUUIDsFromBatch(pod, batch)
	}
	return nil
}

func acquireSharedHostGPUSample(ctx context.Context) (sharedHostGPUSample, bool) {
	if IsAnyNVMLCollectorPauseActive() || queryHostGPUMemorySamplesFn == nil {
		return sharedHostGPUSample{}, false
	}
	if ctx != nil && ctx.Err() != nil {
		return sharedHostGPUSample{}, false
	}

	sharedGPUSampleMu.Lock()
	now := podVRAMNow()
	if sharedGPUSampleCached.ok && !sharedGPUSampleCached.sampledAt.IsZero() && now.Sub(sharedGPUSampleCached.sampledAt) < defaultSharedGPUSampleTTL {
		cached := sharedGPUSampleCached
		sharedGPUSampleMu.Unlock()
		if IsAnyNVMLCollectorPauseActive() {
			return sharedHostGPUSample{}, false
		}
		return cached, true
	}
	if sharedGPUSampleInProg != nil {
		flight := sharedGPUSampleInProg
		sharedGPUSampleMu.Unlock()
		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}
		select {
		case <-flight.done:
			if IsAnyNVMLCollectorPauseActive() {
				return sharedHostGPUSample{}, false
			}
			return flight.result, flight.result.ok
		case <-ctxDone:
			return sharedHostGPUSample{}, false
		}
	}
	flight := &sharedGPUSampleFlight{done: make(chan struct{})}
	sharedGPUSampleInProg = flight
	sharedGPUSampleMu.Unlock()

	var result sharedHostGPUSample
	defer func() {
		sharedGPUSampleMu.Lock()
		if result.ok {
			sharedGPUSampleCached = result
		}
		if sharedGPUSampleInProg == flight {
			sharedGPUSampleInProg = nil
		}
		flight.result = result
		close(flight.done)
		sharedGPUSampleMu.Unlock()
	}()

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	sampleCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), prePauseVRAMSnapshotBudget)
	defer cancel()

	// Hold nvmlSamplerGateMu.RLock strictly around the live nvidia-smi sample so
	// PauseForPhase (nvmlSamplerGateMu.Lock) always waits for any in-flight
	// nvidia-smi to finish before setting pauseActive=true and issuing SIGSTOP.
	nvmlSamplerGateMu.RLock()
	var samples []gpuMemorySample
	var ok bool
	if !IsAnyNVMLCollectorPauseActive() && queryHostGPUMemorySamplesFn != nil {
		samples, ok = queryHostGPUMemorySamplesFn(sampleCtx)
	}
	nvmlSamplerGateMu.RUnlock()

	if !ok || len(samples) == 0 {
		return sharedHostGPUSample{}, false
	}
	recordNodeGPUMemoryTotalFromSamples(samples)

	var batch map[string]cuda.PodGPUAllocation
	hasBatch := false
	if getPodGPUUUIDsFn == nil && listAllPodGPUUUIDsFn != nil {
		if listed, lErr := listAllPodGPUUUIDsFn(sampleCtx); lErr == nil && len(listed) > 0 {
			batch = listed
			hasBatch = true
		}
	}
	result = sharedHostGPUSample{
		samples:       samples,
		podGPUUUIDs:   batch,
		hasBatchUUIDs: hasBatch,
		ok:            true,
		sampledAt:     podVRAMNow(),
	}
	return result, true
}

func matchPodVRAMFromSharedSample(ctx context.Context, pod *corev1.Pod, hostPID int, snap sharedHostGPUSample) (int64, int64, bool) {
	if pod == nil || len(snap.samples) == 0 {
		return 0, 0, false
	}
	reqGPUs := int(workload.PodGPUCount(pod))
	if reqGPUs <= 0 {
		return 0, 0, false
	}
	nodePerGPUTotal := recordNodeGPUMemoryTotalFromSamples(snap.samples)

	if uuids := resolvePodUUIDsForSample(ctx, pod, snap.podGPUUUIDs, snap.hasBatchUUIDs); len(uuids) > 0 {
		matchedUsed, matchedPerGPUTotal, matchedCount := matchSamplesByUUIDList(uuids, snap.samples)
		if matchedCount > 0 {
			if matchedPerGPUTotal <= 0 {
				matchedPerGPUTotal = nodePerGPUTotal
			}
			return matchedUsed, matchedPerGPUTotal, matchedUsed > 0
		}
	}

	visible := readProcessVisibleDevicesEnv(hostPID)
	if visible != "" && !strings.EqualFold(visible, "all") && !strings.EqualFold(visible, "none") && !strings.EqualFold(visible, "void") {
		tokens := make(map[string]bool)
		lowerTokens := make(map[string]bool)
		for _, tok := range strings.Split(visible, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				tokens[t] = true
				lowerTokens[strings.ToLower(t)] = true
			}
		}
		var matched int64
		var matchedPerGPUTotal int64
		var matchedCount int
		for _, g := range snap.samples {
			if tokens[g.uuid] || lowerTokens[strings.ToLower(g.uuid)] || tokens[g.idx] {
				matched += g.usedBytes
				if g.totalBytes > matchedPerGPUTotal {
					matchedPerGPUTotal = g.totalBytes
				}
				matchedCount++
			}
		}
		if matchedCount > 0 {
			if matchedPerGPUTotal <= 0 {
				matchedPerGPUTotal = nodePerGPUTotal
			}
			return matched, matchedPerGPUTotal, matched > 0
		}
	}

	if reqGPUs >= len(snap.samples) {
		var sum int64
		for _, g := range snap.samples {
			sum += g.usedBytes
		}
		return sum, nodePerGPUTotal, sum > 0
	}
	sorted := slices.Clone(snap.samples)
	slices.SortFunc(sorted, func(a, b gpuMemorySample) int {
		return cmp.Compare(b.usedBytes, a.usedBytes)
	})
	var topSum int64
	for i := 0; i < reqGPUs; i++ {
		topSum += sorted[i].usedBytes
	}
	return topSum, nodePerGPUTotal, topSum > 0
}

// cachePodsVRAMBeforeNVMLPauseLocked captures a single host nvidia-smi GPU memory
// snapshot and a single kubelet PodResources List BEFORE NVML collectors are
// SIGSTOPped, stamping cached per-Pod entries with pauseSessionGen. Caller MUST
// hold nvmlSamplerGateMu.Lock() while IsAnyNVMLCollectorPauseActive() is false.
func cachePodsVRAMBeforeNVMLPauseLocked(ctx context.Context, triggerPod *corev1.Pod, localPods []*corev1.Pod, pauseSessionGen uint64) int {
	if pauseSessionGen == 0 || IsAnyNVMLCollectorPauseActive() || queryHostGPUMemorySamplesFn == nil {
		return 0
	}
	seenKeys := make(map[string]bool, len(localPods)+1)
	var gpuPods []*corev1.Pod
	addPod := func(p *corev1.Pod) {
		if p == nil || workload.PodGPUCount(p) <= 0 {
			return
		}
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			return
		}
		key := podVRAMCacheKey(p)
		if key == "" || seenKeys[key] {
			return
		}
		seenKeys[key] = true
		gpuPods = append(gpuPods, p)
	}
	addPod(triggerPod)
	for _, p := range localPods {
		addPod(p)
	}
	if len(gpuPods) == 0 {
		return 0
	}

	samples, ok := queryHostGPUMemorySamplesFn(ctx)
	if !ok || len(samples) == 0 {
		return 0
	}
	nodePerGPUTotal := recordNodeGPUMemoryTotalFromSamples(samples)

	var batch map[string]cuda.PodGPUAllocation
	hasBatch := false
	if getPodGPUUUIDsFn == nil && listAllPodGPUUUIDsFn != nil {
		if listed, lErr := listAllPodGPUUUIDsFn(ctx); lErr == nil && len(listed) > 0 {
			batch = listed
			hasBatch = true
		}
	}

	cached := 0
	for _, p := range gpuPods {
		if uuids := resolvePodUUIDsForSample(ctx, p, batch, hasBatch); len(uuids) > 0 {
			used, perGPUTotal, matchedCount := matchSamplesByUUIDList(uuids, samples)
			if matchedCount > 0 && used > 0 {
				if perGPUTotal <= 0 {
					perGPUTotal = nodePerGPUTotal
				}
				storeCachedPodVRAMForPause(p, used, perGPUTotal, pauseSessionGen)
				cached++
			}
			continue
		}
		if int(workload.PodGPUCount(p)) >= len(samples) {
			var sum int64
			for _, g := range samples {
				sum += g.usedBytes
			}
			if sum > 0 {
				storeCachedPodVRAMForPause(p, sum, nodePerGPUTotal, pauseSessionGen)
				cached++
			}
		}
	}
	return cached
}

func defaultQueryPerGPUMemoryTotalBytes(_ context.Context, pod *corev1.Pod) int64 {
	if isCPUNodeClassEnv() || (pod != nil && workload.PodGPUCount(pod) <= 0) {
		return 0
	}
	if activeGen := activeNVMLPauseSessionGen(); activeGen > 0 {
		if _, perGPUTotal, ok := lookupCachedPodVRAMForPauseGen(pod, activeGen); ok && perGPUTotal > 0 {
			return perGPUTotal
		}
	}
	return nodeGPUMemoryTotalBytes.Load()
}

func resolveCaptureStaticFallbackMemcgBytes(ctx context.Context, pod *corev1.Pod, gpuCount, maxBound int64) int64 {
	if gpuCount <= 0 {
		return maxBound
	}
	perGPUCap := resolveMemcgPerGPUEvacuationBytes()
	if queryPerGPUMemoryTotalBytesFn != nil {
		if gpuMemTotal := queryPerGPUMemoryTotalBytesFn(ctx, pod); gpuMemTotal > 0 && gpuMemTotal < perGPUCap {
			perGPUCap = gpuMemTotal
		}
	}
	totalVRAM := gpuCount * perGPUCap
	if maxBound > 0 && totalVRAM >= maxBound {
		return maxBound
	}
	pad := max(max(int64(4*1024*1024*1024), requiredPodCgroupCaptureHeadroom(gpuCount)), totalVRAM/4)
	padded := pageAlign4K(totalVRAM + pad)
	if maxBound > 0 && maxBound < padded {
		return maxBound
	}
	return padded
}

func defaultQueryPodVRAMUsedBytes(ctx context.Context, pod *corev1.Pod, hostPID int) (int64, bool) {
	if isCPUNodeClassEnv() || pod == nil || workload.PodGPUCount(pod) <= 0 {
		return 0, false
	}
	if IsAnyNVMLCollectorPauseActive() {
		if activeGen := activeNVMLPauseSessionGen(); activeGen > 0 {
			if used, _, ok := lookupCachedPodVRAMForPauseGen(pod, activeGen); ok && used > 0 {
				return used, true
			}
		}
		return 0, false
	}
	if snap, ok := acquireSharedHostGPUSample(ctx); ok && len(snap.samples) > 0 {
		used, _, matched := matchPodVRAMFromSharedSample(ctx, pod, hostPID, snap)
		if matched && used > 0 {
			return used, true
		}
		return 0, false
	}
	// If NVML pause activated while waiting on the RW gate, read the newly
	// populated cache entry stamped for that active pause session. Outside an
	// active pause window, never fall back to a stale cached VRAM reading.
	if activeGen := activeNVMLPauseSessionGen(); activeGen > 0 {
		if used, _, ok := lookupCachedPodVRAMForPauseGen(pod, activeGen); ok && used > 0 {
			return used, true
		}
	}
	return 0, false
}

func resolveMemcgPerGPUEvacuationBytes() int64 {
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB")); raw != "" {
		if gib, err := strconv.ParseInt(raw, 10, 64); err == nil && gib > 0 {
			return gib * 1024 * 1024 * 1024
		}
	}
	return int64(memcgPerGPUEvacuationBytes)
}

func resolveCaptureUploaderReserveMiB(uploadClient *gcsstore.Client, pipeSession *gcsstore.PipelinedUploadSession) uint64 {
	const mib = int64(1024 * 1024)
	reserveMiB := gcsstore.ActiveNodeUploaderReserveMiB()
	if pipeSession != nil {
		if sessBytes := pipeSession.MaxInflightUploadBytes(); sessBytes > 0 {
			sessMiB := max(uint64(1), uint64(sessBytes/mib))
			if reserveMiB == 0 || sessMiB < reserveMiB {
				reserveMiB = sessMiB
			}
		}
	} else if uploadClient != nil {
		if cliBytes := uploadClient.MaxInflightUploadBytes(); cliBytes > 0 {
			cliMiB := max(uint64(1), uint64(cliBytes/mib))
			if reserveMiB == 0 || cliMiB < reserveMiB {
				reserveMiB = cliMiB
			}
		}
	}
	return reserveMiB
}

func pageAlign4K(v int64) int64 {
	const page = int64(4096)
	if v <= 0 {
		return page
	}
	rem := v % page
	if rem == 0 {
		return v
	}
	return v + (page - rem)
}

func resolveEffectiveHostCgroupBase(cgRel string) string {
	base := strings.TrimSpace(hostCgroupRootPath)
	if base == "" {
		base = snapshotruntime.HostCgroupPath
	}
	if base == snapshotruntime.HostCgroupPath {
		if _, err := os.Stat(filepath.Join(base, cgRel)); err != nil {
			alt := "/host/sys/fs/cgroup"
			if _, altErr := os.Stat(filepath.Join(alt, cgRel)); altErr == nil {
				return alt
			}
		}
	}
	return base
}

func readCgroupUintFile(path string) (int64, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	val, pErr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if pErr != nil || val < 0 {
		return 0, false
	}
	return val, true
}

// elevateMemcgForEvacuation implements dynamic cgroup v2 memory.max and
// memory.high elevation during terminal GPU evacuation (LeaveRunning == false). It
// raises the parent Kubelet Pod slice FIRST and the container scope SECOND, capped by
// currentUsage + min(neededEvacuationBytes, max(0, hostMemAvailable - 16GiB - memcgReservedBytes)),
// tracks node-wide active reservations across concurrent captures, and never lowers an
// already higher or "max" limit.
func (a *HibernautAgent) resolveContainerMemcgDirs(ctx context.Context, containerID string) (podSliceDir, containerDir string) {
	if a == nil || a.rt == nil || containerID == "" || resolveCgroupRootFromHostPIDFn == nil {
		return "", ""
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return "", ""
	}
	cgRel, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(cgRel) == "" {
		return "", ""
	}
	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Join(cgBase, podRel)
		containerDir = filepath.Join(cgBase, podRel, subRel)
	} else {
		containerDir = filepath.Join(cgBase, cgRel)
		parent := filepath.Dir(containerDir)
		if parent != cgBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}
	return podSliceDir, containerDir
}

func resolveElevatedMemcgWriteDir() string {
	dir := strings.TrimSpace(elevatedMemcgMarkerDir)
	if dir == "" {
		dir = defaultElevatedMemcgDir
	}
	if dir == defaultElevatedMemcgDir {
		cgRoot := strings.TrimSpace(hostCgroupRootPath)
		if cgRoot != "" && filepath.Clean(cgRoot) != filepath.Clean(snapshotruntime.HostCgroupPath) {
			return filepath.Join(cgRoot, ".hibernaut-elevated-memcg")
		}
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			if hostRunInfo, hErr := os.Stat(filepath.Dir(altHostElevatedMemcgDir)); hErr == nil && hostRunInfo.IsDir() {
				return altHostElevatedMemcgDir
			}
		}
	}
	return dir
}

func elevatedMemcgMarkerFilename(cgRel string) string {
	cleanRel := "/" + strings.TrimPrefix(filepath.Clean("/"+strings.TrimSpace(cgRel)), "/")
	sum := sha256.Sum256([]byte(cleanRel))
	return "memcg-" + hex.EncodeToString(sum[:12]) + ".json"
}

// persistElevatedMemcgMarkerBeforeWrite atomically records original memory.max / memory.high
// values on disk BEFORE raising cgroup limits. If a marker already exists for cgRel from a
// prior crashed agent process, its recorded origValues win and are never overwritten with
// already-elevated cgroup limits.
func persistElevatedMemcgMarkerBeforeWrite(
	cgRel string,
	pod *corev1.Pod,
	containerID string,
	phase string,
	candidatePaths []string,
) (markerPath string, origByPath map[string]string, err error) {
	origByPath = make(map[string]string, len(candidatePaths))
	markerDir := resolveElevatedMemcgWriteDir()
	if mkErr := os.MkdirAll(markerDir, 0o700); mkErr != nil {
		return "", nil, mkErr
	}
	markerPath = filepath.Join(markerDir, elevatedMemcgMarkerFilename(cgRel))
	if existingRaw, rErr := os.ReadFile(markerPath); rErr == nil && len(existingRaw) > 0 {
		var existing elevatedMemcgMarker
		if uErr := json.Unmarshal(existingRaw, &existing); uErr == nil && len(existing.Limits) > 0 {
			for _, rec := range existing.Limits {
				cleanP := filepath.Clean(strings.TrimSpace(rec.Path))
				val := strings.TrimSpace(rec.OrigValue)
				if cleanP != "" && val != "" {
					origByPath[cleanP] = val
					if rel, ok := isValidKubepodsMemcgLimitFile(cleanP, hostCgroupRootPath); ok {
						origByPath[filepath.Clean(filepath.Join(resolveEffectiveHostCgroupBase(filepath.Dir(rel)), rel))] = val
					}
				}
			}
			if len(origByPath) > 0 {
				return markerPath, origByPath, nil
			}
		}
	}

	var records []elevatedMemcgLimitRecord
	for _, p := range candidatePaths {
		cleanP := filepath.Clean(p)
		raw, rErr := os.ReadFile(cleanP)
		if rErr != nil {
			continue
		}
		orig := strings.TrimSpace(string(raw))
		if orig == "" {
			continue
		}
		origByPath[cleanP] = orig
		records = append(records, elevatedMemcgLimitRecord{
			Path:      cleanP,
			OrigValue: orig,
		})
	}
	if len(records) == 0 {
		return "", origByPath, nil
	}
	m := elevatedMemcgMarker{
		CgroupRoot:  cgRel,
		ContainerID: containerID,
		Phase:       phase,
		CreatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Limits:      records,
	}
	if pod != nil {
		m.PodNamespace = pod.Namespace
		m.PodName = pod.Name
		m.PodUID = string(pod.UID)
	}
	payload, mErr := json.Marshal(m)
	if mErr != nil {
		return "", origByPath, mErr
	}
	tmpFile, tErr := os.CreateTemp(markerDir, ".marker-*.tmp")
	if tErr != nil {
		return "", origByPath, tErr
	}
	tmpPath := tmpFile.Name()
	if _, wErr := tmpFile.Write(payload); wErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", origByPath, wErr
	}
	_ = tmpFile.Chmod(0o600)
	if sErr := tmpFile.Sync(); sErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", origByPath, sErr
	}
	if cErr := tmpFile.Close(); cErr != nil {
		_ = os.Remove(tmpPath)
		return "", origByPath, cErr
	}
	if rnErr := os.Rename(tmpPath, markerPath); rnErr != nil {
		_ = os.Remove(tmpPath)
		return "", origByPath, rnErr
	}
	return markerPath, origByPath, nil
}

func isValidKubepodsMemcgLimitFile(rawPath, cgBase string) (string, bool) {
	clean := filepath.Clean(strings.TrimSpace(rawPath))
	base := filepath.Base(clean)
	if base != "memory.max" && base != "memory.high" {
		return "", false
	}
	dirRel, ok := isValidKubepodsCgroupRelPath(filepath.Dir(clean), cgBase)
	if !ok {
		return "", false
	}
	return filepath.Join(dirRel, base), true
}

func isValidMemcgOrigValue(v string) bool {
	s := strings.TrimSpace(v)
	if s == "max" {
		return true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n > 0
}

// recoverStrandedElevatedMemcgOnStartup sweeps /run/hibernaut/elevated-memcg/*.json markers
// left behind if hibernaut-agent crashed or restarted while Pod/container memory.max was
// temporarily elevated during capture or restore, reclaiming clean page cache and
// restoring the original Kubernetes memory limits in child-before-parent order.
func recoverStrandedElevatedMemcgOnStartup(log logr.Logger) int {
	markerDir := strings.TrimSpace(elevatedMemcgMarkerDir)
	if markerDir == "" {
		markerDir = defaultElevatedMemcgDir
	}
	candidateDirs := []string{markerDir}
	if markerDir == defaultElevatedMemcgDir {
		if _, err := os.Stat(markerDir); err != nil {
			if _, altErr := os.Stat(altHostElevatedMemcgDir); altErr == nil {
				candidateDirs = []string{altHostElevatedMemcgDir}
			}
		} else if _, altErr := os.Stat(altHostElevatedMemcgDir); altErr == nil {
			if s1, e1 := os.Stat(markerDir); e1 == nil {
				if s2, e2 := os.Stat(altHostElevatedMemcgDir); e2 == nil && !os.SameFile(s1, s2) {
					candidateDirs = append(candidateDirs, altHostElevatedMemcgDir)
				}
			}
		}
	}
	recovered := 0
	for _, dir := range candidateDirs {
		recovered += recoverStrandedElevatedMemcgInDir(dir, hostCgroupRootPath, log)
	}
	return recovered
}

func recoverStrandedElevatedMemcgInDir(markerDir, cgBase string, log logr.Logger) int {
	entries, err := os.ReadDir(markerDir)
	if err != nil {
		return 0
	}
	if strings.TrimSpace(cgBase) == "" {
		cgBase = snapshotruntime.HostCgroupPath
	}
	recovered := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		fullMarker := filepath.Join(markerDir, ent.Name())
		if strings.HasPrefix(ent.Name(), ".marker-") && strings.HasSuffix(ent.Name(), ".tmp") {
			_ = os.Remove(fullMarker)
			continue
		}
		if !strings.HasSuffix(ent.Name(), ".json") {
			continue
		}
		raw, rErr := os.ReadFile(fullMarker)
		if rErr != nil {
			continue
		}
		var marker elevatedMemcgMarker
		if uErr := json.Unmarshal(raw, &marker); uErr != nil {
			log.Info("WARNING: Skipping corrupt elevated-memcg marker file", "path", fullMarker, "error", uErr.Error())
			continue
		}
		allOK := true
		restoredAny := false
		for i := len(marker.Limits) - 1; i >= 0; i-- {
			rec := marker.Limits[i]
			limitRel, validPath := isValidKubepodsMemcgLimitFile(rec.Path, cgBase)
			if !validPath || !isValidMemcgOrigValue(rec.OrigValue) {
				log.Info("WARNING: Refusing invalid elevated-memcg marker limit entry",
					"marker", fullMarker, "path", rec.Path, "origValue", rec.OrigValue)
				allOK = false
				continue
			}
			effectiveBase := cgBase
			if effectiveBase == snapshotruntime.HostCgroupPath {
				effectiveBase = resolveEffectiveHostCgroupBase(filepath.Dir(limitRel))
			}
			targetPath := filepath.Clean(filepath.Join(effectiveBase, limitRel))
			origVal := strings.TrimSpace(rec.OrigValue)
			if filepath.Base(targetPath) == "memory.max" && origVal != "max" && writeCgroupMemoryReclaimFn != nil {
				if origMax, pErr := strconv.ParseInt(origVal, 10, 64); pErr == nil && origMax > 0 {
					scopeDir := filepath.Dir(targetPath)
					if curBytes, ok := readCgroupUintFile(filepath.Join(scopeDir, "memory.current")); ok && curBytes > origMax {
						excess := pageAlign4K(curBytes - origMax)
						reclaimPath := filepath.Join(scopeDir, "memory.reclaim")
						if rcErr := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", excess))); rcErr != nil && errors.Is(rcErr, syscall.EINVAL) {
							_ = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", excess)))
						}
					}
				}
			}
			if wErr := writeCgroupMemoryMaxFn(targetPath, []byte(origVal+"\n")); wErr != nil {
				if !os.IsNotExist(wErr) {
					log.Error(wErr, "Failed to reconcile stranded elevated cgroup memory limit on startup",
						"marker", fullMarker, "path", targetPath, "origValue", origVal)
					allOK = false
					continue
				}
			} else {
				restoredAny = true
			}
		}
		if allOK {
			_ = os.Remove(fullMarker)
			recovered++
			if restoredAny {
				log.Info("Recovered stranded elevated Pod/container cgroup memory limits from startup marker",
					"marker", fullMarker, "pod", marker.PodName, "namespace", marker.PodNamespace, "phase", marker.Phase)
			}
		}
	}
	return recovered
}

func estimateStagedSnapshotBytes(basePath, contentUID, containerName string) int64 {
	if strings.TrimSpace(basePath) == "" || strings.TrimSpace(contentUID) == "" {
		return 0
	}
	dir, err := nsmount.ResolveArtifactPath(basePath, contentUID, containerName)
	if err != nil {
		return 0
	}
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d == nil || d.IsDir() {
			return nil
		}
		if info, iErr := d.Info(); iErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			total += info.Size()
		}
		return nil
	})
	return total
}

func (a *HibernautAgent) elevateMemcgForRestore(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	contentUID string,
	containerName string,
	downloadedBytes int64,
) []memcgElevationEntry {
	var snapBytes int64
	if a != nil && a.cfg != nil {
		snapBytes = estimateStagedSnapshotBytes(a.cfg.Storage.BasePath, contentUID, containerName)
	}
	if downloadedBytes > snapBytes {
		snapBytes = downloadedBytes
	}
	return a.elevateMemcgInternal(ctx, pod, containerID, "restore", snapBytes)
}

func (a *HibernautAgent) elevateMemcgForEvacuation(ctx context.Context, pod *corev1.Pod, containerID string) []memcgElevationEntry {
	return a.elevateMemcgInternal(ctx, pod, containerID, "capture", 0)
}

func (a *HibernautAgent) elevateMemcgInternal(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	phase string,
	restoreSnapshotBytes int64,
) []memcgElevationEntry {
	if a == nil || a.rt == nil || containerID == "" || resolveCgroupRootFromHostPIDFn == nil {
		return nil
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return nil
	}
	cgRel, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(cgRel) == "" {
		return nil
	}

	rawGPUCount := workload.PodGPUCount(pod)
	if rawGPUCount <= 0 && (pod == nil || pod.Annotations == nil || pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate] != "true") {
		return nil
	}
	gpuCount := max(rawGPUCount, int64(1))
	maxBound := gpuCount * resolveMemcgPerGPUEvacuationBytes()
	neededBytes := maxBound
	if phase == "restore" {
		if restoreSnapshotBytes > 0 {
			pad := max(max(int64(4*1024*1024*1024), requiredPodCgroupCaptureHeadroom(rawGPUCount)), restoreSnapshotBytes/4)
			neededBytes = min(maxBound, pageAlign4K(restoreSnapshotBytes+pad))
		} else {
			fallbackPerGPU := int64(32 * 1024 * 1024 * 1024)
			neededBytes = min(maxBound, gpuCount*fallbackPerGPU)
		}
	} else if rawGPUCount > 0 {
		var usedVRAM int64
		var vramOK bool
		if queryPodVRAMUsedBytesFn != nil {
			usedVRAM, vramOK = queryPodVRAMUsedBytesFn(ctx, pod, hostPID)
		}
		if vramOK && usedVRAM > 0 {
			pad := max(max(int64(4*1024*1024*1024), requiredPodCgroupCaptureHeadroom(rawGPUCount)), usedVRAM/4)
			neededBytes = min(maxBound, pageAlign4K(usedVRAM+pad))
		} else {
			neededBytes = resolveCaptureStaticFallbackMemcgBytes(ctx, pod, rawGPUCount, maxBound)
		}
	}

	a.memcgMu.Lock()
	defer a.memcgMu.Unlock()

	hostMemAvail, ok := readHostMemAvailableBytes()
	if !ok {
		return nil
	}
	availHeadroom := hostMemAvail - int64(memcgHostSafetyReserveBytes) - a.memcgReservedBytes
	if availHeadroom <= 0 {
		a.log.Info("Skipping dynamic cgroup memory.max elevation because host MemAvailable minus active reservations is at or below 16 GiB reserve",
			"pod", pod.Name,
			"memAvailableMiB", hostMemAvail/(1024*1024),
			"reservedMiB", a.memcgReservedBytes/(1024*1024),
		)
		return nil
	}
	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	var podSliceDir, containerDir string
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Join(cgBase, podRel)
		containerDir = filepath.Join(cgBase, podRel, subRel)
	} else {
		containerDir = filepath.Join(cgBase, cgRel)
		parent := filepath.Dir(containerDir)
		if parent != cgBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}
	delta := min(neededBytes, availHeadroom)
	if delta <= 0 {
		return nil
	}

	ctrMaxPath := filepath.Join(containerDir, "memory.max")
	ctrOrigRaw, ctrMaxErr := os.ReadFile(ctrMaxPath)
	if ctrMaxErr != nil && os.IsNotExist(ctrMaxErr) {
		if !a.loggedMissingMemcgMax {
			a.loggedMissingMemcgMax = true
			a.log.Info("Container cgroup v2 memory.max not found; skipping dynamic memcg elevation",
				"pod", pod.Name, "path", ctrMaxPath)
		}
		return nil
	}

	var candidatePaths []string
	if podSliceDir != "" && filepath.Clean(podSliceDir) != filepath.Clean(containerDir) {
		candidatePaths = append(candidatePaths,
			filepath.Join(podSliceDir, "memory.max"),
			filepath.Join(podSliceDir, "memory.high"),
		)
	}
	if ctrMaxErr == nil {
		candidatePaths = append(candidatePaths,
			ctrMaxPath,
			filepath.Join(containerDir, "memory.high"),
		)
	}
	markerPath, origByPath, markerErr := persistElevatedMemcgMarkerBeforeWrite(cgRel, pod, containerID, phase, candidatePaths)
	if markerErr != nil {
		a.log.Error(markerErr, "Failed to persist crash-safe memcg elevation marker; skipping cgroup memory.max elevation",
			"pod", pod.Name, "phase", phase)
		return nil
	}

	ctrOrigStr := strings.TrimSpace(cmp.Or(origByPath[filepath.Clean(ctrMaxPath)], string(ctrOrigRaw)))
	ctrCurUsage, hasCtrCur := readCgroupUintFile(filepath.Join(containerDir, "memory.current"))
	if !hasCtrCur && ctrMaxErr == nil && ctrOrigStr != "max" {
		if parsedLim, pErr := strconv.ParseInt(ctrOrigStr, 10, 64); pErr == nil && parsedLim > 0 {
			ctrCurUsage = parsedLim / 2
		}
	}
	ctrTarget := pageAlign4K(ctrCurUsage + delta)

	var elevated []memcgElevationEntry
	maybeRaise := func(limitPath string, targetBytes int64) {
		cleanP := filepath.Clean(limitPath)
		orig := strings.TrimSpace(origByPath[cleanP])
		if orig == "" {
			raw, rErr := os.ReadFile(cleanP)
			if rErr != nil {
				return
			}
			orig = strings.TrimSpace(string(raw))
		}
		if orig == "" || orig == "max" {
			return
		}
		origLim, pErr := strconv.ParseInt(orig, 10, 64)
		if pErr != nil {
			return
		}
		curRaw, curErr := os.ReadFile(cleanP)
		curLim := origLim
		if curErr == nil {
			if parsedCur, cPErr := strconv.ParseInt(strings.TrimSpace(string(curRaw)), 10, 64); cPErr == nil {
				curLim = parsedCur
			}
		}
		if origLim >= targetBytes && curLim >= targetBytes {
			return
		}
		if curLim < targetBytes {
			newStr := strconv.FormatInt(targetBytes, 10)
			if wErr := writeCgroupMemoryMaxFn(cleanP, []byte(newStr+"\n")); wErr != nil {
				a.log.Error(wErr, "Failed to elevate cgroup v2 memory limit for GPU evacuation",
					"pod", pod.Name, "path", cleanP, "from", orig, "to", newStr)
				return
			}
		}
		elevated = append(elevated, memcgElevationEntry{
			path:       cleanP,
			origValue:  orig,
			markerPath: markerPath,
		})
		a.log.Info("Elevated cgroup v2 memory limit for GPU evacuation/restore",
			"pod", pod.Name, "phase", phase, "path", cleanP, "previousBytes", origLim, "elevatedBytes", max(targetBytes, curLim))
	}

	// 1. Always raise parent Kubelet Pod slice FIRST so cgroup v2 hierarchy enforcement
	// never clamps the child container scope below its elevated ceiling.
	if podSliceDir != "" && filepath.Clean(podSliceDir) != filepath.Clean(containerDir) {
		podCurUsage, hasPodCur := readCgroupUintFile(filepath.Join(podSliceDir, "memory.current"))
		if !hasPodCur {
			podCurUsage = ctrCurUsage
		}
		podTarget := max(pageAlign4K(podCurUsage+delta), ctrTarget)
		maybeRaise(filepath.Join(podSliceDir, "memory.max"), podTarget)
		maybeRaise(filepath.Join(podSliceDir, "memory.high"), podTarget)
	}

	// 2. Raise child container scope SECOND.
	if ctrMaxErr == nil {
		maybeRaise(ctrMaxPath, ctrTarget)
		maybeRaise(filepath.Join(containerDir, "memory.high"), ctrTarget)
	}
	if len(elevated) > 0 {
		elevated[0].reservedBytes = delta
		a.memcgReservedBytes += delta
	} else if markerPath != "" {
		_ = os.Remove(markerPath)
	}
	return elevated
}

func (a *HibernautAgent) releaseMemcgReservation(entries []memcgElevationEntry) {
	if a == nil || len(entries) == 0 {
		return
	}
	a.memcgMu.Lock()
	var released int64
	for i := range entries {
		if entries[i].reservedBytes > 0 {
			released += entries[i].reservedBytes
			entries[i].reservedBytes = 0
		}
	}
	if released > 0 {
		a.memcgReservedBytes = max(0, a.memcgReservedBytes-released)
	}
	a.memcgMu.Unlock()
}

// restoreMemcgLimits releases the node-wide memcg headroom reservation and writes back
// original memory.max / memory.high limits in reverse order (child container scope first,
// parent Pod slice second), ignoring ENOENT if the cgroup was already torn down.
func (a *HibernautAgent) restoreMemcgLimits(pod *corev1.Pod, entries []memcgElevationEntry) {
	a.releaseMemcgReservation(entries)
	allRestored := true
	markerPaths := make(map[string]struct{})
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].markerPath != "" {
			markerPaths[entries[i].markerPath] = struct{}{}
		}
		if entries[i].restored {
			continue
		}
		e := entries[i]
		if err := writeCgroupMemoryMaxFn(e.path, []byte(e.origValue+"\n")); err != nil && !os.IsNotExist(err) {
			allRestored = false
			podName := ""
			if pod != nil {
				podName = pod.Name
			}
			a.log.Error(err, "Failed to restore original cgroup v2 memory limit",
				"pod", podName, "path", e.path, "origValue", e.origValue)
			continue
		}
		entries[i].restored = true
	}
	if allRestored {
		for mp := range markerPaths {
			_ = os.Remove(mp)
		}
	}
}

// reclaimAndRestoreElevatedMemcg best-effort reclaims clean file page cache in
// child-before-parent order whenever memory.current exceeds the original
// memory.max on an elevated scope, and then restores the original Kubernetes
// memory.max and memory.high limits.
func (a *HibernautAgent) reclaimAndRestoreElevatedMemcg(pod *corev1.Pod, entries []memcgElevationEntry) {
	if a == nil || len(entries) == 0 {
		return
	}
	if writeCgroupMemoryReclaimFn != nil {
		for i := len(entries) - 1; i >= 0; i-- {
			e := entries[i]
			if e.restored || filepath.Base(e.path) != "memory.max" {
				continue
			}
			origMax, pErr := strconv.ParseInt(strings.TrimSpace(e.origValue), 10, 64)
			if pErr != nil || origMax <= 0 {
				continue
			}
			scopeDir := filepath.Dir(e.path)
			curBytes, ok := readCgroupUintFile(filepath.Join(scopeDir, "memory.current"))
			if !ok || curBytes <= origMax {
				continue
			}
			excess := pageAlign4K(curBytes - origMax)
			reclaimPath := filepath.Join(scopeDir, "memory.reclaim")
			if rErr := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", excess))); rErr != nil {
				if errors.Is(rErr, syscall.EINVAL) {
					_ = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", excess)))
				}
			}
		}
	}
	a.restoreMemcgLimits(pod, entries)
}
