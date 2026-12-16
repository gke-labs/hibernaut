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
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	maxResolvConfReadBytes         = 64 * 1024
	maxResolvConfNameservers       = 16
	maxCgroupProcsReadBytes        = 1024 * 1024
	maxCgroupWalkDirs              = 128
	maxFDInfoReadBytes             = 8 * 1024
	writableFUSEWarningCooldown    = 24 * time.Hour
	maxWritableFUSEWarningMapSize  = 512
	defaultWritableFUSEScanTimeout = 250 * time.Millisecond
	defaultWritableFUSEScanMaxPIDs = 512
	defaultWritableFUSEScanMaxFDs  = 4096
	asyncDriftWarningEventTimeout  = 3 * time.Second
)

var (
	writableFUSEScanTimeout = defaultWritableFUSEScanTimeout
	writableFUSEScanMaxPIDs = defaultWritableFUSEScanMaxPIDs
	writableFUSEScanMaxFDs  = defaultWritableFUSEScanMaxFDs
	driftWarningNowFn       = time.Now
)

// podStatusIPs returns the deduplicated, trimmed pod IP list from Status.PodIPs,
// preserving order and falling back to Status.PodIP when PodIPs is empty.
func podStatusIPs(pod *corev1.Pod) []string {
	if pod == nil {
		return nil
	}
	var out []string
	seen := make(map[string]bool, len(pod.Status.PodIPs)+1)
	add := func(raw string) {
		ip := strings.TrimSpace(raw)
		if ip == "" || seen[ip] {
			return
		}
		seen[ip] = true
		out = append(out, ip)
	}
	for _, entry := range pod.Status.PodIPs {
		add(entry.IP)
	}
	if len(out) == 0 {
		add(pod.Status.PodIP)
	}
	return out
}

func normalizeNameservers(entries []string) []string {
	if len(entries) == 0 {
		return nil
	}
	out := make([]string, 0, min(len(entries), maxResolvConfNameservers))
	seen := make(map[string]bool, len(entries))
	for _, raw := range entries {
		tok := strings.TrimSpace(raw)
		if tok == "" {
			continue
		}
		addr, err := netip.ParseAddr(tok)
		if err != nil {
			continue
		}
		norm := addr.Unmap().String()
		if seen[norm] {
			continue
		}
		seen[norm] = true
		out = append(out, norm)
		if len(out) >= maxResolvConfNameservers {
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// parseResolvConfNameservers extracts valid IP nameserver addresses in order,
// deduplicated and normalized (ignoring comments and non-IP tokens).
func parseResolvConfNameservers(content string) []string {
	var raw []string
	for _, line := range strings.Split(content, "\n") {
		if idx := strings.IndexAny(line, "#;"); idx >= 0 {
			line = line[:idx]
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "nameserver" {
			raw = append(raw, fields[1])
		}
	}
	return normalizeNameservers(raw)
}

func readContainerResolvConfNameservers(hostPID int) ([]string, bool) {
	procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
	return readContainerResolvConfNameserversAt(procRoot, hostPID)
}

// readContainerResolvConfNameserversAt reads /etc/resolv.conf strictly inside
// <procRoot>/<hostPID>/root using os.OpenRoot (blocking symlink escapes) and
// O_NONBLOCK + regular-file verification (blocking FIFO hangs).
func readContainerResolvConfNameserversAt(procRoot string, hostPID int) ([]string, bool) {
	if hostPID <= 1 {
		return nil, false
	}
	rootPath := filepath.Join(procRoot, strconv.Itoa(hostPID), "root")
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return nil, false
	}
	defer root.Close()

	f, err := root.OpenFile("etc/resolv.conf", os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxResolvConfReadBytes))
	if err != nil {
		return nil, false
	}
	return parseResolvConfNameservers(string(data)), true
}

func (a *HibernautAgent) checkAndWarnDNSResolverDrift(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName string,
	sm *unstructured.Unstructured,
) {
	if a == nil || pod == nil || a.cfg == nil {
		return
	}
	artifactPath, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, contentUID, containerName)
	if err != nil {
		return
	}
	manifest, err := types.ReadManifest(artifactPath)
	if err != nil {
		return
	}
	a.warnIfDNSResolverChangedForContainer(ctx, pod, containerID, manifest, sm)
}

func (a *HibernautAgent) warnIfDNSResolverChangedForContainer(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	manifest *types.CheckpointManifest,
	sm *unstructured.Unstructured,
) {
	if a == nil || pod == nil || manifest == nil || a.rt == nil || strings.TrimSpace(containerID) == "" {
		return
	}
	if len(manifest.K8s.DNSNameservers) == 0 {
		return
	}
	targetPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || targetPID <= 1 {
		return
	}
	dstNS, ok := readContainerResolvConfNameservers(targetPID)
	if !ok {
		return
	}
	a.warnIfDNSResolverChanged(pod, manifest, dstNS, sm)
}

func (a *HibernautAgent) warnIfDNSResolverChanged(
	pod *corev1.Pod,
	manifest *types.CheckpointManifest,
	targetNameservers []string,
	sm *unstructured.Unstructured,
) {
	if a == nil || pod == nil || manifest == nil {
		return
	}
	srcNS := normalizeNameservers(manifest.K8s.DNSNameservers)
	if len(srcNS) == 0 {
		return
	}
	dstNS := normalizeNameservers(targetNameservers)
	if slices.Equal(srcNS, dstNS) {
		return
	}

	snapID := strings.TrimSpace(manifest.Artifact.ContentUID)
	key := "dns-drift|" + snapID + "|" + cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	now := driftWarningNowFn()
	a.mu.Lock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if _, seen := a.loggedUnsupportedPods[key]; seen {
		a.mu.Unlock()
		return
	}
	if _, exists := a.loggedUnsupportedPods[key]; !exists && len(a.loggedUnsupportedPods) >= 512 {
		clear(a.loggedUnsupportedPods)
	}
	a.loggedUnsupportedPods[key] = now
	a.mu.Unlock()

	msg := fmt.Sprintf("Container /etc/resolv.conf nameservers changed from [%s] at capture to [%s] at restore for pod %s/%s; long-lived processes may continue using cached resolvers until reloaded",
		strings.Join(srcNS, ", "), strings.Join(dstNS, ", "), pod.Namespace, pod.Name)
	a.log.Info(msg, "pod", pod.Name, "namespace", pod.Namespace, "snapshotID", snapID)
	if a.clientset != nil {
		cs := a.clientset
		nodeName := a.effectiveNodeName()
		podCopy := pod.DeepCopy()
		var smCopy *unstructured.Unstructured
		if sm != nil {
			smCopy = sm.DeepCopy()
		}
		go func() {
			evCtx, cancel := context.WithTimeout(context.Background(), asyncDriftWarningEventTimeout)
			defer cancel()
			events.Emit(evCtx, cs, "hibernaut-agent", nodeName, corev1.EventTypeWarning, workload.EventReasonDNSResolverChanged, msg,
				a.eventRefsForPod(evCtx, podCopy, smCopy)...)
		}()
	}
}

func isFUSEFSType(fsType string) bool {
	lower := strings.ToLower(strings.TrimSpace(fsType))
	return lower == "fuse" || strings.HasPrefix(lower, "fuse.")
}

func parseMountInfoDev(raw string) (uint64, bool) {
	majStr, minStr, ok := strings.Cut(strings.TrimSpace(raw), ":")
	if !ok || majStr == "" || minStr == "" {
		return 0, false
	}
	maj, err := strconv.ParseUint(majStr, 10, 32)
	if err != nil {
		return 0, false
	}
	minor, err := strconv.ParseUint(minStr, 10, 32)
	if err != nil {
		return 0, false
	}
	return unix.Mkdev(uint32(maj), uint32(minor)), true
}

type writableFUSETargets struct {
	byMountID map[uint64]writableExternalMount
	byDev     map[uint64]writableExternalMount
}

func (t writableFUSETargets) empty() bool {
	return len(t.byMountID) == 0 && len(t.byDev) == 0
}

func collectWritableFUSETargets(mounts []writableExternalMount) writableFUSETargets {
	var out writableFUSETargets
	for _, m := range mounts {
		if !isFUSEFSType(m.fsType) {
			continue
		}
		if rawID := strings.TrimSpace(m.mountID); rawID != "" {
			if mntID, err := strconv.ParseUint(rawID, 10, 64); err == nil {
				if out.byMountID == nil {
					out.byMountID = make(map[uint64]writableExternalMount, 2)
				}
				if _, exists := out.byMountID[mntID]; !exists {
					out.byMountID[mntID] = m
				}
			}
		}
		if dev, ok := parseMountInfoDev(m.dev); ok {
			if out.byDev == nil {
				out.byDev = make(map[uint64]writableExternalMount, 2)
			}
			if _, exists := out.byDev[dev]; !exists {
				out.byDev[dev] = m
			}
		}
	}
	return out
}

type openWriteFUSEHit struct {
	pid   int
	fd    string
	mount writableExternalMount
}

func collectContainerCgroupPIDs(procRoot, cgBase string, hostPID, maxPIDs int, deadline time.Time) []int {
	if hostPID <= 1 || maxPIDs <= 0 {
		return nil
	}
	seen := make(map[int]bool, 16)
	out := make([]int, 0, 16)
	addPID := func(pid int) bool {
		if len(out) >= maxPIDs {
			return true
		}
		if pid <= 1 || seen[pid] {
			return false
		}
		seen[pid] = true
		out = append(out, pid)
		return len(out) >= maxPIDs
	}

	if resolveCgroupRootFromHostPIDFn != nil {
		if rawRel, err := resolveCgroupRootFromHostPIDFn(hostPID); err == nil {
			cgRel := normalizeCgroupRelPath(rawRel)
			if cgRel != "" && !strings.Contains(cgRel, "..") && !filepath.IsAbs(cgRel) {
				base := strings.TrimSpace(cgBase)
				if base == "" {
					base = resolveEffectiveHostCgroupBase(cgRel)
				}
				if root, rErr := os.OpenRoot(base); rErr == nil {
					defer root.Close()
					dirsVisited := 0
					queue := []string{cgRel}
					stop := false
					for len(queue) > 0 && !stop {
						if !deadline.IsZero() && driftWarningNowFn().After(deadline) {
							break
						}
						relDir := queue[0]
						queue = queue[1:]
						dirsVisited++
						if dirsVisited > maxCgroupWalkDirs {
							break
						}
						if pf, pErr := root.OpenFile(filepath.Join(relDir, "cgroup.procs"), os.O_RDONLY|syscall.O_NONBLOCK, 0); pErr == nil {
							if info, sErr := pf.Stat(); sErr == nil && info.Mode().IsRegular() {
								if raw, rdErr := io.ReadAll(io.LimitReader(pf, maxCgroupProcsReadBytes)); rdErr == nil {
									for _, field := range strings.Fields(string(raw)) {
										if pid, convErr := strconv.Atoi(field); convErr == nil {
											if addPID(pid) {
												stop = true
												break
											}
										}
									}
								}
							}
							_ = pf.Close()
						}
						if stop {
							break
						}
						df, dErr := root.Open(relDir)
						if dErr != nil {
							continue
						}
						entries, eErr := df.ReadDir(maxCgroupWalkDirs)
						_ = df.Close()
						if eErr != nil {
							continue
						}
						for _, ent := range entries {
							if ent.Type()&fs.ModeSymlink != 0 || !ent.IsDir() {
								continue
							}
							if len(queue)+dirsVisited >= maxCgroupWalkDirs {
								break
							}
							queue = append(queue, filepath.Join(relDir, ent.Name()))
						}
					}
					if len(out) > 0 {
						if len(out) < maxPIDs {
							_ = addPID(hostPID)
						}
						return out
					}
				}
			}
		}
	}

	treePIDs := collectProcessTreePIDsAtWithDeadline(procRoot, hostPID, deadline)
	for _, pid := range treePIDs {
		if addPID(pid) {
			break
		}
	}
	if len(out) == 0 {
		_ = addPID(hostPID)
	}
	return out
}

type parsedFDInfo struct {
	writable bool
	mntID    uint64
	hasMntID bool
}

func parseFDInfo(fdInfoPath string) (parsedFDInfo, bool) {
	f, err := os.OpenFile(fdInfoPath, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return parsedFDInfo{}, false
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxFDInfoReadBytes))
	if err != nil {
		return parsedFDInfo{}, false
	}
	var out parsedFDInfo
	hasFlags := false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "flags:") {
			val := strings.TrimSpace(strings.TrimPrefix(line, "flags:"))
			flags, pErr := strconv.ParseUint(val, 8, 64)
			if pErr != nil {
				return parsedFDInfo{}, false
			}
			hasFlags = true
			if flags&uint64(unix.O_PATH) == 0 && flags&3 != 0 {
				out.writable = true
			}
		} else if strings.HasPrefix(line, "mnt_id:") {
			val := strings.TrimSpace(strings.TrimPrefix(line, "mnt_id:"))
			if id, pErr := strconv.ParseUint(val, 10, 64); pErr == nil {
				out.mntID = id
				out.hasMntID = true
			}
		}
		if hasFlags && out.hasMntID {
			break
		}
	}
	if !hasFlags {
		return parsedFDInfo{}, false
	}
	return out, true
}

func scanOpenWriteFUSEDescriptor(
	procRoot, cgBase string,
	hostPID int,
	targets writableFUSETargets,
	timeout time.Duration,
	maxPIDs, maxFDs int,
) (hit openWriteFUSEHit, found bool, truncated bool) {
	if hostPID <= 1 || targets.empty() || maxPIDs <= 0 || maxFDs <= 0 {
		return openWriteFUSEHit{}, false, false
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = driftWarningNowFn().Add(timeout)
	}
	pids := collectContainerCgroupPIDs(procRoot, cgBase, hostPID, maxPIDs, deadline)
	if len(pids) >= maxPIDs {
		truncated = true
	}
	fdsScanned := 0
	for _, pid := range pids {
		if !deadline.IsZero() && driftWarningNowFn().After(deadline) {
			return openWriteFUSEHit{}, false, true
		}
		if fdsScanned >= maxFDs {
			return openWriteFUSEHit{}, false, true
		}
		pidStr := strconv.Itoa(pid)
		fdDirPath := filepath.Join(procRoot, pidStr, "fd")
		fdDir, err := os.Open(fdDirPath)
		if err != nil {
			continue
		}
		remaining := maxFDs - fdsScanned + 1
		names, rErr := fdDir.Readdirnames(remaining)
		_ = fdDir.Close()
		if rErr != nil && rErr != io.EOF {
			continue
		}
		if len(names) > maxFDs-fdsScanned {
			names = names[:maxFDs-fdsScanned]
			truncated = true
		}
		fdInfoDir := filepath.Join(procRoot, pidStr, "fdinfo")
		for _, fdName := range names {
			if !deadline.IsZero() && driftWarningNowFn().After(deadline) {
				return openWriteFUSEHit{}, false, true
			}
			if _, convErr := strconv.Atoi(fdName); convErr != nil {
				continue
			}
			fdsScanned++
			info, ok := parseFDInfo(filepath.Join(fdInfoDir, fdName))
			if !ok || !info.writable {
				continue
			}
			if info.hasMntID {
				if m, matched := targets.byMountID[info.mntID]; matched {
					return openWriteFUSEHit{
						pid:   pid,
						fd:    fdName,
						mount: m,
					}, true, truncated
				}
				continue
			}
			var stx unix.Statx_t
			if sErr := unix.Statx(unix.AT_FDCWD, filepath.Join(fdDirPath, fdName), unix.AT_STATX_DONT_SYNC, unix.STATX_BASIC_STATS, &stx); sErr != nil {
				continue
			}
			if m, matched := targets.byDev[unix.Mkdev(stx.Dev_major, stx.Dev_minor)]; matched {
				return openWriteFUSEHit{
					pid:   pid,
					fd:    fdName,
					mount: m,
				}, true, truncated
			}
		}
	}
	return openWriteFUSEHit{}, false, truncated
}

func (a *HibernautAgent) checkWritableFUSEMountsFromList(procRoot string, pod *corev1.Pod, hostPID int, mounts []writableExternalMount) {
	if a == nil || pod == nil || hostPID <= 1 {
		return
	}
	targets := collectWritableFUSETargets(mounts)
	if targets.empty() {
		return
	}
	hibName := strings.TrimSpace(pod.Labels[workload.LabelMigration])
	if hibName == "" && pod.Annotations != nil {
		hibName = strings.TrimSpace(pod.Annotations["hibernaut.gke.io/migration-name"])
	}
	if hibName == "" {
		if target, ok := workload.ResolvePodTarget(pod); ok {
			hibName = strings.TrimSpace(target.HibernautName)
		}
	}
	dedupeKey := pod.Namespace + "/" + cmp.Or(hibName, pod.Name)
	now := driftWarningNowFn()
	a.mu.Lock()
	if prev, ok := a.warnedWritableFUSE[dedupeKey]; ok && now.Sub(prev) < writableFUSEWarningCooldown {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()

	timeout := writableFUSEScanTimeout
	if timeout <= 0 {
		timeout = defaultWritableFUSEScanTimeout
	}
	maxPIDs := writableFUSEScanMaxPIDs
	if maxPIDs <= 0 {
		maxPIDs = defaultWritableFUSEScanMaxPIDs
	}
	maxFDs := writableFUSEScanMaxFDs
	if maxFDs <= 0 {
		maxFDs = defaultWritableFUSEScanMaxFDs
	}
	cgBase := strings.TrimSpace(hostCgroupRootPath)
	if cgBase == snapshotruntime.HostCgroupPath {
		cgBase = ""
	}
	hit, found, _ := scanOpenWriteFUSEDescriptor(procRoot, cgBase, hostPID, targets, timeout, maxPIDs, maxFDs)
	if !found {
		return
	}
	now = driftWarningNowFn()
	a.mu.Lock()
	if a.warnedWritableFUSE == nil {
		a.warnedWritableFUSE = make(map[string]time.Time)
	}
	if prev, ok := a.warnedWritableFUSE[dedupeKey]; ok && now.Sub(prev) < writableFUSEWarningCooldown {
		a.mu.Unlock()
		return
	}
	if _, exists := a.warnedWritableFUSE[dedupeKey]; !exists && len(a.warnedWritableFUSE) >= maxWritableFUSEWarningMapSize {
		for k, ts := range a.warnedWritableFUSE {
			if now.Sub(ts) >= writableFUSEWarningCooldown {
				delete(a.warnedWritableFUSE, k)
			}
		}
		if len(a.warnedWritableFUSE) >= maxWritableFUSEWarningMapSize {
			clear(a.warnedWritableFUSE)
		}
	}
	a.warnedWritableFUSE[dedupeKey] = now
	a.mu.Unlock()

	msg := fmt.Sprintf("Pod %s/%s process PID %d holds an open writable file descriptor (fd=%s) on FUSE mount %s (%s); syncfs flushes kernel page cache only, so uncommitted writes may be lost across checkpoint/restore unless flushed or closed by the application",
		pod.Namespace, pod.Name, hit.pid, hit.fd, hit.mount.mountPoint, hit.mount.fsType)
	a.log.Info("WARNING: "+msg, "pod", pod.Name, "namespace", pod.Namespace, "pid", hit.pid, "fd", hit.fd, "mountPoint", hit.mount.mountPoint, "fsType", hit.mount.fsType)
	if a.clientset != nil {
		cs := a.clientset
		nodeName := a.effectiveNodeName()
		podCopy := pod.DeepCopy()
		go func() {
			evCtx, cancel := context.WithTimeout(context.Background(), asyncDriftWarningEventTimeout)
			defer cancel()
			events.Emit(evCtx, cs, "hibernaut-agent", nodeName, corev1.EventTypeWarning, workload.EventReasonWritableFUSEMount, msg,
				a.eventRefsForPod(evCtx, podCopy, nil)...)
		}()
	}
}
