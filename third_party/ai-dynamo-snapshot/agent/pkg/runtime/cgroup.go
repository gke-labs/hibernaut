// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const HostCgroupPath = "/sys/fs/cgroup"

const DefaultCgroupFreezeTimeout = 5 * time.Second

// ErrRefuseSelfCgroupFreeze is returned when a cgroup freeze target equals "/"
// or equals or is an ancestor of the agent process's own cgroup, preventing
// the agent from freezing itself into the kernel cgroup refrigerator.
var ErrRefuseSelfCgroupFreeze = errors.New("refuse to freeze cgroup equal to or ancestor of agent self cgroup")

// ErrRefuseContainerCgroupKill is returned when a cgroup.kill target is root,
// outside kubepods, a pod/QoS parent slice rather than a container leaf cgroup,
// or equals or contains the caller's own cgroup.
var ErrRefuseContainerCgroupKill = errors.New("refuse cgroup.kill outside validated non-self container leaf cgroup")

var selfCgroupFilePath = "/proc/self/cgroup"

func parseUnifiedCgroupData(data []byte, source string) (string, error) {
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "0::") {
			continue
		}
		path := strings.TrimPrefix(line, "0::")
		if path == "" {
			return "/", nil
		}
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		return filepath.Clean(path), nil
	}
	return "", fmt.Errorf("unified cgroup entry not found in %s", source)
}

// ResolveCgroupRootFromHostPID reads the unified cgroup v2 path for a PID via /host/proc.
func ResolveCgroupRootFromHostPID(pid int) (string, error) {
	cgroupFile := filepath.Join(HostProcPath, strconv.Itoa(pid), "cgroup")
	data, err := os.ReadFile(cgroupFile)
	if err != nil {
		return "", fmt.Errorf("failed reading %s: %w", cgroupFile, err)
	}
	return parseUnifiedCgroupData(data, cgroupFile)
}

// ResolveSelfCgroupRoots returns the unified cgroup v2 path(s) of the current
// process read from /proc/self/cgroup (and /host/proc/<self>/cgroup when available).
func ResolveSelfCgroupRoots() ([]string, error) {
	data, err := os.ReadFile(selfCgroupFilePath)
	if err != nil {
		return nil, fmt.Errorf("failed reading %s: %w", selfCgroupFilePath, err)
	}
	selfCg, err := parseUnifiedCgroupData(data, selfCgroupFilePath)
	if err != nil {
		return nil, err
	}
	roots := []string{selfCg}
	if selfCgroupFilePath == "/proc/self/cgroup" {
		if hostSelfCg, hErr := ResolveCgroupRootFromHostPID(os.Getpid()); hErr == nil && hostSelfCg != "" && !slices.Contains(roots, hostSelfCg) {
			roots = append(roots, hostSelfCg)
		}
	}
	return roots, nil
}

// IsSelfOrAncestorCgroup reports whether targetCgRel is "/" or equals or is a
// cgroup ancestor of selfCgRel.
func IsSelfOrAncestorCgroup(targetCgRel, selfCgRel string) bool {
	trimmedTarget := strings.TrimSpace(targetCgRel)
	if trimmedTarget == "" {
		return false
	}
	cleanTarget := filepath.Clean("/" + strings.TrimPrefix(trimmedTarget, "/"))
	if cleanTarget == "/" {
		return true
	}
	cleanSelf := filepath.Clean("/" + strings.TrimPrefix(strings.TrimSpace(selfCgRel), "/"))
	if cleanTarget == cleanSelf {
		return true
	}
	return strings.HasPrefix(cleanSelf, cleanTarget+"/")
}

// CheckFreezeCgroupSafe verifies that targetCgRel (a unified cgroup v2 path
// relative to the cgroup mount root) does not equal or contain the agent's own
// cgroup.
func CheckFreezeCgroupSafe(targetCgRel string) error {
	if strings.TrimSpace(targetCgRel) == "" {
		return nil
	}
	selfRoots, err := ResolveSelfCgroupRoots()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrRefuseSelfCgroupFreeze, err)
	}
	for _, selfCg := range selfRoots {
		if IsSelfOrAncestorCgroup(targetCgRel, selfCg) {
			return fmt.Errorf("%w: target=%q self=%q", ErrRefuseSelfCgroupFreeze, targetCgRel, selfCg)
		}
	}
	return nil
}

// CheckFreezeHostCgroupDirSafe maps a host cgroup directory path back to its
// cgroup-root-relative path and enforces CheckFreezeCgroupSafe.
func CheckFreezeHostCgroupDirSafe(cgroupDir, cgroupBase string) error {
	trimmed := strings.TrimSpace(cgroupDir)
	if trimmed == "" {
		return nil
	}
	cleanDir := filepath.Clean(trimmed)
	cleanBase := filepath.Clean(strings.TrimSpace(cgroupBase))
	if cleanBase == "" || cleanBase == "." {
		cleanBase = HostCgroupPath
	}

	var rel string
	switch {
	case cleanDir == cleanBase || cleanDir == HostCgroupPath || cleanDir == "/":
		rel = "/"
	case strings.HasPrefix(cleanDir, cleanBase+"/"):
		rel = "/" + strings.TrimPrefix(cleanDir, cleanBase+"/")
	case strings.HasPrefix(cleanDir, HostCgroupPath+"/"):
		rel = "/" + strings.TrimPrefix(cleanDir, HostCgroupPath+"/")
	default:
		rel = cleanDir
	}
	return CheckFreezeCgroupSafe(rel)
}

// UnfreezeCgroup writes "0" to <hostCgroupPath>/cgroup.freeze when that cgroup
// v2 control file exists and is currently frozen, ensuring a failed or canceled
// checkpoint never leaves a container cgroup frozen.
func UnfreezeCgroup(hostCgroupPath string) error {
	if strings.TrimSpace(hostCgroupPath) == "" {
		return nil
	}
	freezeFile := filepath.Join(hostCgroupPath, "cgroup.freeze")
	data, err := os.ReadFile(freezeFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read %s: %w", freezeFile, err)
	}
	if strings.TrimSpace(string(data)) == "0" {
		return nil
	}
	f, err := os.OpenFile(freezeFile, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("unfreeze %s: %w", freezeFile, err)
	}
	_, writeErr := f.Write([]byte("0\n"))
	closeErr := f.Close()
	if writeErr != nil {
		if os.IsNotExist(writeErr) {
			return nil
		}
		return fmt.Errorf("unfreeze %s: %w", freezeFile, writeErr)
	}
	if closeErr != nil && !os.IsNotExist(closeErr) {
		return fmt.Errorf("unfreeze %s: %w", freezeFile, closeErr)
	}
	return nil
}

// isPauseSandboxCgroup reports whether relSubPath (relative to a Kubelet pod
// slice) is literally named as a pause sandbox cgroup ("pause", "pause.*", or
// "cri-containerd-pause*"). Note that on GKE containerd, the Pod sandbox scope
// is named "cri-containerd-<64hex>.scope" without a "pause" prefix, so during
// multi-hop /proc alignment it is safely frozen for the ~2-5ms remount window
// and thawed alongside sibling/ephemeral container scopes (while cgroup.kill on
// failure remains strictly scoped to the validated target workload container leaf).
func isPauseSandboxCgroup(relSubPath string) bool {
	return relSubPath == "pause" || strings.HasPrefix(relSubPath, "pause.") || strings.HasPrefix(relSubPath, "cri-containerd-pause")
}

// ValidateContainerLeafCgroupForKill verifies that targetCgRel is a non-root
// container leaf cgroup strictly beneath a kubepods pod slice and is neither
// equal to nor an ancestor of the current process's cgroup. It returns the
// cleaned cgroup path without a leading slash for safe openat2 resolution.
func ValidateContainerLeafCgroupForKill(targetCgRel string) (string, error) {
	trimmed := strings.TrimSpace(targetCgRel)
	if trimmed == "" || trimmed == "/" || trimmed == "." {
		return "", fmt.Errorf("%w: empty or root cgroup %q", ErrRefuseContainerCgroupKill, targetCgRel)
	}
	for _, seg := range strings.Split(strings.TrimPrefix(trimmed, "/"), "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: invalid path segment in %q", ErrRefuseContainerCgroupKill, targetCgRel)
		}
	}
	clean := filepath.Clean("/" + strings.TrimPrefix(trimmed, "/"))
	if clean == "/" {
		return "", fmt.Errorf("%w: root cgroup %q", ErrRefuseContainerCgroupKill, targetCgRel)
	}
	podSlicePath, relSubPath, ok := ParsePodCgroupSlice(clean)
	if !ok {
		return "", fmt.Errorf("%w: %q is not beneath a kubepods pod slice", ErrRefuseContainerCgroupKill, clean)
	}
	if !strings.HasPrefix(podSlicePath, "/kubepods.slice/") && !strings.HasPrefix(podSlicePath, "/kubepods/") {
		return "", fmt.Errorf("%w: pod slice %q is outside kubepods hierarchy", ErrRefuseContainerCgroupKill, podSlicePath)
	}
	if relSubPath == "" || strings.HasSuffix(relSubPath, ".slice") {
		return "", fmt.Errorf("%w: %q is a parent/pod slice rather than a container leaf cgroup", ErrRefuseContainerCgroupKill, clean)
	}
	if isPauseSandboxCgroup(relSubPath) {
		return "", fmt.Errorf("%w: refusing to target pause sandbox cgroup %q", ErrRefuseContainerCgroupKill, clean)
	}
	if err := CheckFreezeCgroupSafe(clean); err != nil {
		return "", fmt.Errorf("%w: %w", ErrRefuseContainerCgroupKill, err)
	}
	return strings.TrimPrefix(clean, "/"), nil
}

func writeCgroupControlFileAtFD(hostCgroupFD int, relPath, payload string) error {
	if hostCgroupFD < 0 {
		return errors.New("invalid host cgroup directory fd")
	}
	fd, err := unix.Openat2(hostCgroupFD, relPath, &unix.OpenHow{
		Flags:   unix.O_WRONLY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), relPath)
	_, writeErr := f.Write([]byte(payload))
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func readCgroupControlFileAtFD(hostCgroupFD int, relPath string) ([]byte, error) {
	if hostCgroupFD < 0 {
		return nil, errors.New("invalid host cgroup directory fd")
	}
	fd, err := unix.Openat2(hostCgroupFD, relPath, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), relPath)
	defer f.Close()
	var buf [512]byte
	n, rErr := f.Read(buf[:])
	if rErr != nil && !errors.Is(rErr, io.EOF) && n == 0 {
		return nil, rErr
	}
	return append([]byte(nil), buf[:n]...), nil
}

func readCgroupFrozenState(hostCgroupFD int, eventsRel string) (bool, error) {
	data, err := readCgroupControlFileAtFD(hostCgroupFD, eventsRel)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	if len(data) == 0 {
		return false, nil
	}
	return IsCgroupEventsFrozen(data), nil
}

// KillContainerCgroupAtFD writes "1" to <targetCgRel>/cgroup.kill relative to
// hostCgroupFD after validating that targetCgRel is a non-self container leaf
// cgroup under kubepods.
func KillContainerCgroupAtFD(hostCgroupFD int, targetCgRel string) error {
	relCg, err := ValidateContainerLeafCgroupForKill(targetCgRel)
	if err != nil {
		return err
	}
	killRel := filepath.Join(relCg, "cgroup.kill")
	if err := writeCgroupControlFileAtFD(hostCgroupFD, killRel, "1"); err != nil {
		return fmt.Errorf("write cgroup.kill for %s: %w", relCg, err)
	}
	return nil
}

// KillContainerCgroup opens hostCgroupRoot safely and writes "1" to
// <targetCgRel>/cgroup.kill after validating that targetCgRel is a non-self
// container leaf cgroup under kubepods.
func KillContainerCgroup(hostCgroupRoot, targetCgRel string) error {
	if _, err := ValidateContainerLeafCgroupForKill(targetCgRel); err != nil {
		return err
	}
	base := strings.TrimSpace(hostCgroupRoot)
	if base == "" {
		base = HostCgroupPath
	}
	dirFD, err := unix.Open(base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open host cgroup root %s: %w", base, err)
	}
	defer unix.Close(dirFD)
	return KillContainerCgroupAtFD(dirFD, targetCgRel)
}

// IsCgroupEventsFrozen reports whether a cgroup v2 cgroup.events payload
// contains an exact "frozen 1" state line.
func IsCgroupEventsFrozen(data []byte) bool {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 2 && fields[0] == "frozen" && fields[1] == "1" {
			return true
		}
	}
	return false
}

func waitCgroupEventsFrozenAtFD(
	ctx context.Context,
	hostCgroupFD int,
	eventsRel string,
	timeout time.Duration,
) error {
	if timeout <= 0 {
		timeout = DefaultCgroupFreezeTimeout
	}
	deadline := time.Now().Add(timeout)
	for {
		frozen, rErr := readCgroupFrozenState(hostCgroupFD, eventsRel)
		if rErr != nil {
			return fmt.Errorf("read %s while awaiting frozen=1: %w", eventsRel, rErr)
		}
		if frozen {
			return nil
		}
		if ctx != nil {
			if cErr := ctx.Err(); cErr != nil {
				return fmt.Errorf("context canceled before %s reached frozen=1: %w", eventsRel, cErr)
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting for %s to report frozen 1", timeout, eventsRel)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// FreezeCgroupAndWaitAtFD writes "1" to <targetCgRel>/cgroup.freeze relative to
// hostCgroupFD (after asserting targetCgRel is a safe non-self container leaf
// cgroup) and polls <targetCgRel>/cgroup.events until "frozen 1" is observed.
func FreezeCgroupAndWaitAtFD(
	ctx context.Context,
	hostCgroupFD int,
	targetCgRel string,
	timeout time.Duration,
) (func() error, error) {
	relCg, err := ValidateContainerLeafCgroupForKill(targetCgRel)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = DefaultCgroupFreezeTimeout
	}
	freezeRel := filepath.Join(relCg, "cgroup.freeze")
	eventsRel := filepath.Join(relCg, "cgroup.events")

	if err := writeCgroupControlFileAtFD(hostCgroupFD, freezeRel, "1\n"); err != nil {
		return nil, fmt.Errorf("write cgroup.freeze=1 for %s: %w", relCg, err)
	}

	var unfreezeOnce sync.Once
	var unfreezeErr error
	unfreeze := func() error {
		unfreezeOnce.Do(func() {
			if wErr := writeCgroupControlFileAtFD(hostCgroupFD, freezeRel, "0\n"); wErr != nil && !errors.Is(wErr, unix.ENOENT) {
				unfreezeErr = fmt.Errorf("write cgroup.freeze=0 for %s: %w", relCg, wErr)
			}
		})
		return unfreezeErr
	}

	if err := waitCgroupEventsFrozenAtFD(ctx, hostCgroupFD, eventsRel, timeout); err != nil {
		return unfreeze, err
	}
	return unfreeze, nil
}

// FreezeCgroupAndWait opens hostCgroupRoot and freezes targetCgRel synchronously
// until cgroup.events reports "frozen 1".
func FreezeCgroupAndWait(
	ctx context.Context,
	hostCgroupRoot string,
	targetCgRel string,
	timeout time.Duration,
) (func() error, error) {
	if _, err := ValidateContainerLeafCgroupForKill(targetCgRel); err != nil {
		return nil, err
	}
	base := strings.TrimSpace(hostCgroupRoot)
	if base == "" {
		base = HostCgroupPath
	}
	dirFD, err := unix.Open(base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open host cgroup root %s: %w", base, err)
	}
	unfreezeFD, fErr := FreezeCgroupAndWaitAtFD(ctx, dirFD, targetCgRel, timeout)
	if unfreezeFD == nil {
		_ = unix.Close(dirFD)
		return nil, fErr
	}
	var closeOnce sync.Once
	var combinedErr error
	wrappedUnfreeze := func() error {
		closeOnce.Do(func() {
			combinedErr = unfreezeFD()
			_ = unix.Close(dirFD)
		})
		return combinedErr
	}
	return wrappedUnfreeze, fErr
}

const maxPodSliceSiblingScanDepth = 4

const maxPodSliceFreezeConvergencePasses = 5

func hasCgroupControlFileAtFD(hostCgroupFD int, relPath string) bool {
	fd, err := unix.Openat2(hostCgroupFD, relPath, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return false
	}
	var st unix.Stat_t
	stErr := unix.Fstat(fd, &st)
	_ = unix.Close(fd)
	return stErr == nil && (st.Mode&unix.S_IFMT) == unix.S_IFREG
}

func cgroupProcsContainsAnyPIDAtFD(hostCgroupFD int, procsRel string, pids ...int) bool {
	data, err := readCgroupControlFileAtFD(hostCgroupFD, procsRel)
	if err != nil || len(data) == 0 {
		return false
	}
	for field := range strings.FieldsSeq(string(data)) {
		pid, convErr := strconv.Atoi(field)
		if convErr != nil || pid <= 0 {
			continue
		}
		if slices.Contains(pids, pid) {
			return true
		}
	}
	return false
}

// DiscoverSiblingPodLeafCgroupsAtFD enumerates all sibling and ephemeral
// container leaf cgroups beneath the pod .slice directory containing
// targetCgRel (excluding targetCgRel itself, cgroups literally matching
// isPauseSandboxCgroup, and any cgroup that fails CheckFreezeCgroupSafe).
// Note that on GKE containerd, the Pod sandbox scope (cri-containerd-<64hex>.scope)
// is included here so it is safely frozen during the ~2-5ms /proc remount window
// and thawed alongside sibling/ephemeral container scopes. Only directories
// containing both cgroup.freeze and cgroup.procs are returned.
func DiscoverSiblingPodLeafCgroupsAtFD(hostCgroupFD int, targetCgRel string) ([]string, error) {
	if hostCgroupFD < 0 {
		return nil, errors.New("invalid host cgroup directory fd")
	}
	relTarget, err := ValidateContainerLeafCgroupForKill(targetCgRel)
	if err != nil {
		return nil, err
	}
	cleanTarget := "/" + relTarget
	podSlicePath, _, ok := ParsePodCgroupSlice(cleanTarget)
	if !ok {
		return nil, fmt.Errorf("%w: %q is not beneath a kubepods pod slice", ErrRefuseContainerCgroupKill, cleanTarget)
	}
	podSliceRel := strings.TrimPrefix(podSlicePath, "/")

	var discovered []string
	var scanDir func(relDir string, depth int) error
	scanDir = func(relDir string, depth int) error {
		if depth > maxPodSliceSiblingScanDepth {
			return nil
		}
		dirFD, openErr := unix.Openat2(hostCgroupFD, relDir, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
		if openErr != nil {
			if errors.Is(openErr, unix.ENOENT) {
				return nil
			}
			return fmt.Errorf("open cgroup directory %s: %w", relDir, openErr)
		}
		dirFile := os.NewFile(uintptr(dirFD), relDir)
		entries, readErr := dirFile.ReadDir(-1)
		_ = dirFile.Close()
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) || errors.Is(readErr, unix.ENOENT) {
				return nil
			}
			return fmt.Errorf("read cgroup directory %s: %w", relDir, readErr)
		}
		slices.SortFunc(entries, func(a, b os.DirEntry) int {
			return strings.Compare(a.Name(), b.Name())
		})
		for _, entry := range entries {
			if !entry.IsDir() || (entry.Type()&os.ModeSymlink) != 0 {
				continue
			}
			name := entry.Name()
			if name == "" || name == "." || name == ".." {
				continue
			}
			childRel := filepath.Join(relDir, name)
			childAbs := "/" + childRel
			if err := scanDir(childRel, depth+1); err != nil {
				return err
			}
			if childAbs == cleanTarget {
				continue
			}
			if err := CheckFreezeCgroupSafe(childAbs); err != nil {
				continue
			}
			if _, vErr := ValidateContainerLeafCgroupForKill(childAbs); vErr != nil {
				continue
			}
			if !hasCgroupControlFileAtFD(hostCgroupFD, filepath.Join(childRel, "cgroup.freeze")) {
				continue
			}
			procsRel := filepath.Join(childRel, "cgroup.procs")
			if !hasCgroupControlFileAtFD(hostCgroupFD, procsRel) {
				continue
			}
			if cgroupProcsContainsAnyPIDAtFD(hostCgroupFD, procsRel, os.Getpid(), os.Getppid()) {
				continue
			}
			discovered = append(discovered, childAbs)
		}
		return nil
	}

	if err := scanDir(podSliceRel, 0); err != nil {
		return nil, err
	}
	slices.Sort(discovered)
	return discovered, nil
}

// DiscoverSiblingPodLeafCgroups opens hostCgroupRoot safely and returns all
// sibling and ephemeral container leaf cgroups under targetCgRel's pod slice.
func DiscoverSiblingPodLeafCgroups(hostCgroupRoot, targetCgRel string) ([]string, error) {
	base := strings.TrimSpace(hostCgroupRoot)
	if base == "" {
		base = HostCgroupPath
	}
	dirFD, err := unix.Open(base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open host cgroup root %s: %w", base, err)
	}
	defer unix.Close(dirFD)
	return DiscoverSiblingPodLeafCgroupsAtFD(dirFD, targetCgRel)
}

// SnapshotPreFrozenSiblingPodLeafCgroupsAtFD inspects all sibling leaf cgroups
// beneath targetCgRel's pod .slice directory and returns the set of cleaned
// absolute cgroup paths whose cgroup.freeze already equals "1".
func SnapshotPreFrozenSiblingPodLeafCgroupsAtFD(hostCgroupFD int, targetCgRel string) (map[string]bool, error) {
	siblings, err := DiscoverSiblingPodLeafCgroupsAtFD(hostCgroupFD, targetCgRel)
	if err != nil {
		return nil, err
	}
	preFrozen := make(map[string]bool)
	for _, sibCg := range siblings {
		cleanSib := filepath.Clean(sibCg)
		relSib := strings.TrimPrefix(cleanSib, "/")
		raw, rErr := readCgroupControlFileAtFD(hostCgroupFD, filepath.Join(relSib, "cgroup.freeze"))
		if rErr != nil {
			if errors.Is(rErr, unix.ENOENT) || errors.Is(rErr, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("read cgroup.freeze for sibling pod leaf cgroup %s: %w", cleanSib, rErr)
		}
		if strings.TrimSpace(string(raw)) == "1" {
			preFrozen[cleanSib] = true
		}
	}
	return preFrozen, nil
}

// ThawPodSliceLeafCgroupsAtFD unconditionally writes "0\n" to cgroup.freeze on
// every non-pre-frozen sibling leaf cgroup beneath targetCgRel's pod .slice
// directory and on targetCgRel itself so a crashed or SIGKILLed child helper
// can never leave any Pod container or containerd sandbox scope wedged in
// frozen=1.
func ThawPodSliceLeafCgroupsAtFD(
	hostCgroupFD int,
	targetCgRel string,
	preFrozenSiblings map[string]bool,
) error {
	relTarget, err := ValidateContainerLeafCgroupForKill(targetCgRel)
	if err != nil {
		return err
	}
	var errs error
	siblings, sibErr := DiscoverSiblingPodLeafCgroupsAtFD(hostCgroupFD, targetCgRel)
	if sibErr != nil {
		errs = errors.Join(errs, sibErr)
	}
	for _, sibCg := range siblings {
		cleanSib := filepath.Clean(sibCg)
		if preFrozenSiblings[cleanSib] {
			continue
		}
		freezeRel := filepath.Join(strings.TrimPrefix(cleanSib, "/"), "cgroup.freeze")
		if wErr := writeCgroupControlFileAtFD(hostCgroupFD, freezeRel, "0\n"); wErr != nil &&
			!errors.Is(wErr, unix.ENOENT) && !errors.Is(wErr, os.ErrNotExist) {
			errs = errors.Join(errs, fmt.Errorf("thaw sibling pod leaf cgroup %s: %w", cleanSib, wErr))
		}
	}
	targetFreezeRel := filepath.Join(relTarget, "cgroup.freeze")
	if wErr := writeCgroupControlFileAtFD(hostCgroupFD, targetFreezeRel, "0\n"); wErr != nil &&
		!errors.Is(wErr, unix.ENOENT) && !errors.Is(wErr, os.ErrNotExist) {
		errs = errors.Join(errs, fmt.Errorf("thaw target container cgroup %s: %w", "/"+relTarget, wErr))
	}
	return errs
}

// SiblingPodSliceRescanHookForTest runs after each convergence pass in
// FreezeSiblingPodLeafCgroupsAtFD so unit tests can inject a newly created
// ephemeral container.scope directory mid-scan.
var SiblingPodSliceRescanHookForTest func(pass int)

// FreezeSiblingPodLeafCgroupsAtFD discovers and freezes all sibling and
// ephemeral container leaf cgroups under targetCgRel's pod .slice directory,
// polling each cgroup.events until "frozen 1" within timeout across up to
// maxPodSliceFreezeConvergencePasses convergence rescans until a rescan
// discovers zero new unfrozen sibling leaf cgroups. Any sibling
// leaf cgroup whose cgroup.freeze was already "1" beforehand still waits for
// cgroup.events "frozen 1" without registering a "0\n" unfreezer callback so
// pre-frozen siblings remain frozen on exit. If a sibling ephemeral container
// cgroup disappears concurrently (ENOENT), it is skipped. On any error, all
// newly frozen sibling cgroups are thawed before returning.
func FreezeSiblingPodLeafCgroupsAtFD(
	ctx context.Context,
	hostCgroupFD int,
	targetCgRel string,
	timeout time.Duration,
) (func() error, error) {
	var unfreezers []func() error
	var thawOnce sync.Once
	var thawErr error
	thawAll := func() error {
		thawOnce.Do(func() {
			for i := len(unfreezers) - 1; i >= 0; i-- {
				if uErr := unfreezers[i](); uErr != nil {
					thawErr = errors.Join(thawErr, uErr)
				}
			}
		})
		return thawErr
	}

	handled := make(map[string]bool)
	for pass := 0; pass < maxPodSliceFreezeConvergencePasses; pass++ {
		siblings, err := DiscoverSiblingPodLeafCgroupsAtFD(hostCgroupFD, targetCgRel)
		if err != nil {
			_ = thawAll()
			return nil, err
		}
		if pass == 0 && len(siblings) == 0 && SiblingPodSliceRescanHookForTest == nil {
			return func() error { return nil }, nil
		}

		newlyHandled := 0
		for _, sibCg := range siblings {
			cleanSib := filepath.Clean(sibCg)
			relSib, vErr := ValidateContainerLeafCgroupForKill(cleanSib)
			if vErr != nil {
				_ = thawAll()
				return nil, fmt.Errorf("validate sibling pod leaf cgroup %s: %w", cleanSib, vErr)
			}
			rawFreeze, rErr := readCgroupControlFileAtFD(hostCgroupFD, filepath.Join(relSib, "cgroup.freeze"))
			if rErr != nil {
				if errors.Is(rErr, unix.ENOENT) || errors.Is(rErr, os.ErrNotExist) {
					continue
				}
				_ = thawAll()
				return nil, fmt.Errorf("read cgroup.freeze for sibling pod leaf cgroup %s: %w", cleanSib, rErr)
			}
			alreadyFrozen := strings.TrimSpace(string(rawFreeze)) == "1"
			if handled[cleanSib] && alreadyFrozen {
				continue
			}
			newlyHandled++
			if alreadyFrozen {
				// Sibling was already frozen before /proc alignment started: still enforce
				// the cgroup.events frozen=1 barrier without registering an unfreezer.
				wErr := waitCgroupEventsFrozenAtFD(ctx, hostCgroupFD, filepath.Join(relSib, "cgroup.events"), timeout)
				if wErr != nil {
					if errors.Is(wErr, unix.ENOENT) || errors.Is(wErr, os.ErrNotExist) {
						continue
					}
					_ = thawAll()
					return nil, fmt.Errorf("wait pre-frozen sibling pod leaf cgroup %s: %w", cleanSib, wErr)
				}
				handled[cleanSib] = true
				continue
			}

			uFn, fErr := FreezeCgroupAndWaitAtFD(ctx, hostCgroupFD, cleanSib, timeout)
			if uFn != nil && !handled[cleanSib] {
				unfreezers = append(unfreezers, uFn)
			}
			if fErr != nil {
				if errors.Is(fErr, unix.ENOENT) || errors.Is(fErr, os.ErrNotExist) {
					continue
				}
				_ = thawAll()
				return nil, fmt.Errorf("freeze sibling pod leaf cgroup %s: %w", cleanSib, fErr)
			}
			handled[cleanSib] = true
		}

		if SiblingPodSliceRescanHookForTest != nil {
			SiblingPodSliceRescanHookForTest(pass)
		}
		if pass >= 1 && newlyHandled == 0 {
			return thawAll, nil
		}
		if SiblingPodSliceRescanHookForTest == nil && newlyHandled == 0 {
			return thawAll, nil
		}
	}

	// Final verification pass: if no new unfrozen sibling scopes exist after the
	// last pass, convergence succeeded; otherwise fail closed and thaw all.
	finalSiblings, err := DiscoverSiblingPodLeafCgroupsAtFD(hostCgroupFD, targetCgRel)
	if err != nil {
		_ = thawAll()
		return nil, err
	}
	for _, sibCg := range finalSiblings {
		cleanSib := filepath.Clean(sibCg)
		if !handled[cleanSib] {
			_ = thawAll()
			return nil, fmt.Errorf("pod slice sibling cgroups did not converge within %d freeze passes (new scope %s)", maxPodSliceFreezeConvergencePasses, cleanSib)
		}
	}
	return thawAll, nil
}

// FreezeSiblingPodLeafCgroups opens hostCgroupRoot and freezes all sibling and
// ephemeral container leaf cgroups under targetCgRel's pod .slice directory.
func FreezeSiblingPodLeafCgroups(
	ctx context.Context,
	hostCgroupRoot string,
	targetCgRel string,
	timeout time.Duration,
) (func() error, error) {
	if _, err := ValidateContainerLeafCgroupForKill(targetCgRel); err != nil {
		return nil, err
	}
	base := strings.TrimSpace(hostCgroupRoot)
	if base == "" {
		base = HostCgroupPath
	}
	dirFD, err := unix.Open(base, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open host cgroup root %s: %w", base, err)
	}
	thawFD, fErr := FreezeSiblingPodLeafCgroupsAtFD(ctx, dirFD, targetCgRel, timeout)
	if thawFD == nil {
		_ = unix.Close(dirFD)
		return nil, fErr
	}
	var closeOnce sync.Once
	var combinedErr error
	wrappedThaw := func() error {
		closeOnce.Do(func() {
			combinedErr = thawFD()
			_ = unix.Close(dirFD)
		})
		return combinedErr
	}
	return wrappedThaw, fErr
}
