// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/moby/sys/mountinfo"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

// ReadMountInfo reads and parses mountinfo for a container process via /host/proc.
func ReadMountInfo(pid int) ([]types.MountInfo, error) {
	mountinfoPath := fmt.Sprintf("%s/%d/mountinfo", HostProcPath, pid)
	f, err := os.Open(mountinfoPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open mountinfo: %w", err)
	}
	defer f.Close()
	return parseMountInfo(f)
}

func parseMountInfo(r io.Reader) ([]types.MountInfo, error) {
	infos, err := mountinfo.GetMountsFromReader(r, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to parse mountinfo: %w", err)
	}

	mounts := make([]types.MountInfo, 0, len(infos))
	for _, info := range infos {
		mounts = append(mounts, types.MountInfo{
			MountPoint: info.Mountpoint,
			Root:       info.Root,
			Source:     info.Source,
			FSType:     info.FSType,
			VFSOptions: info.VFSOptions,
			ReadOnly:   slices.Contains(strings.Split(info.Options, ","), "ro"),
		})
	}
	return mounts, nil
}

// ClassifyMounts sets IsOCIManaged on each mount by matching against the
// container's OCI spec (mounts, masked paths, readonly paths).
// Handles /run/ ↔ /var/run/ aliasing since some images symlink one to the other.
func ClassifyMounts(mounts []types.MountInfo, ociSpec *specs.Spec, rootFS string) []types.MountInfo {
	ociSet := collectOCIManagedPaths(ociSpec, rootFS)

	for i := range mounts {
		mp := mounts[i].MountPoint
		if _, ok := ociSet[mp]; ok {
			mounts[i].IsOCIManaged = true
			continue
		}
		// /run/ ↔ /var/run/ aliasing
		if strings.HasPrefix(mp, "/run/") {
			if _, ok := ociSet["/var"+mp]; ok {
				mounts[i].IsOCIManaged = true
				continue
			}
		}
		if strings.HasPrefix(mp, "/var/run/") {
			if _, ok := ociSet[strings.TrimPrefix(mp, "/var")]; ok {
				mounts[i].IsOCIManaged = true
			}
		}
	}

	return mounts
}

// BuildMountPolicy classifies mounts and masked paths for CRIU dump.
// Mounts must already have IsOCIManaged set by ClassifyMounts.
//
// Policy (evaluated top to bottom):
//  1. Skip: non-OCI /proc/*, /sys/*, /run/* submounts (virtual/runtime, not in placeholder)
//  2. Skip: stale /dev/nvidia[0-9]+ mounts not present in activeGPUDevicePaths (when non-empty)
//  3. Native: /dev/shm tmpfs (CRIU saves and restores content)
//  4. Masked: OCI masked non-directory paths that exist under rootFS -> /dev/null
//  5. Externalize: everything else (OCI mounts the runtime recreates in placeholder)
func BuildMountPolicy(mounts []types.MountInfo, rootFS string, maskedPaths []string) (map[string]string, []string) {
	return BuildMountPolicyWithActiveGPUs(mounts, rootFS, maskedPaths, nil)
}

// BuildMountPolicyWithActiveGPUs classifies mounts and masked paths for CRIU dump,
// skipping stale physical /dev/nvidia[0-9]+ alias mounts left over from an earlier
// cross-GPU-index restore when activeGPUDevicePaths is non-empty.
func BuildMountPolicyWithActiveGPUs(
	mounts []types.MountInfo,
	rootFS string,
	maskedPaths []string,
	activeGPUDevicePaths map[string]string,
) (map[string]string, []string) {
	extMap := make(map[string]string, len(mounts))
	var skipped []string

	var activeGPUSet map[string]bool
	if len(activeGPUDevicePaths) > 0 {
		activeGPUSet = make(map[string]bool, len(activeGPUDevicePaths))
		for _, p := range activeGPUDevicePaths {
			cleanP := filepath.Clean(strings.TrimSpace(p))
			if cleanP != "" && cleanP != "." {
				activeGPUSet[cleanP] = true
			}
		}
	}

	for _, m := range mounts {
		if m.MountPoint == "" {
			continue
		}

		// Skip non-OCI virtual/runtime mounts - these won't exist in the placeholder,
		// unless backed by a dataset/network CSI filesystem (FUSE/GCS FUSE, NFS, Lustre).
		if !m.IsOCIManaged && !isDatasetFilesystem(m.FSType) &&
			(strings.HasPrefix(m.MountPoint, "/proc/") || strings.HasPrefix(m.MountPoint, "/sys/") || strings.HasPrefix(m.MountPoint, "/run/")) {
			skipped = append(skipped, m.MountPoint)
			continue
		}

		// Skip stale physical /dev/nvidia[0-9]+ alias mounts that are not among
		// the container's active CUDA device paths.
		if len(activeGPUSet) > 0 && isPhysicalNVIDIADeviceMountPoint(m.MountPoint) && !activeGPUSet[filepath.Clean(m.MountPoint)] {
			skipped = append(skipped, m.MountPoint)
			continue
		}

		// Let CRIU handle /dev/shm content natively - don't externalize it.
		if m.MountPoint == "/dev/shm" && m.FSType == "tmpfs" {
			continue
		}

		extMap[m.MountPoint] = m.MountPoint
	}

	// Masked paths map to /dev/null. Only non-directory paths that exist under rootFS.
	for _, p := range maskedPaths {
		hostPath := filepath.Join(rootFS, p)
		info, err := os.Lstat(hostPath)
		if err != nil || info.IsDir() {
			continue
		}
		extMap[p] = "/dev/null"
	}

	return extMap, skipped
}

func isPhysicalNVIDIADeviceMountPoint(mp string) bool {
	clean := filepath.Clean(mp)
	if mp != clean || filepath.Dir(clean) != "/dev" {
		return false
	}
	suffix, ok := strings.CutPrefix(filepath.Base(clean), "nvidia")
	if !ok || suffix == "" {
		return false
	}
	for i := 0; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return false
		}
	}
	return true
}

func isDatasetFilesystem(fsType string) bool {
	fsType = strings.ToLower(strings.TrimSpace(fsType))
	return fsType == "fuse" ||
		strings.HasPrefix(fsType, "fuse.") ||
		fsType == "nfs" ||
		fsType == "nfs4" ||
		fsType == "lustre"
}

// IsPodLocalEmptyDirMount reports whether an OCI spec mount is a writable Pod-local
// Kubernetes emptyDir volume whose contents must be carried across node migration
// so open DataLoader/scratch file descriptors can be reopened by CRIU on the
// replacement node. Internal control mounts and /dev/shm are excluded.
func IsPodLocalEmptyDirMount(m specs.Mount) bool {
	dest := filepath.Clean(strings.TrimSpace(m.Destination))
	if dest == "" || dest == "/" || dest == "/dev/shm" || dest == "/hibernaut-gang" || dest == "/snapshot-control" || dest == "/spot-bin" || dest == "/tmp/snapshot-cuda" || dest == "/var/criu-work" {
		return false
	}
	if slices.Contains(m.Options, "ro") {
		return false
	}
	return strings.Contains(m.Source, "kubernetes.io~empty-dir")
}

// shouldRemountProcSys reports whether /proc/sys is an explicit read-only mount
// point that must be remounted rw before CRIU restore. Unconfined or privileged
// containers mount /proc rw without a /proc/sys submount, so
// MS_REMOUNT on /proc/sys would fail with EINVAL.
func shouldRemountProcSys(mounts []types.MountInfo) bool {
	remount := false
	for _, m := range mounts {
		if m.MountPoint == "/proc/sys" {
			remount = m.ReadOnly
		}
	}
	return remount
}

// AllowedCRIUProcSysRelPaths lists the exact container-namespaced /proc/sys
// sysctl files restored by upstream CRIU snapshot f3c21d70 (post-v4.2.1; PID, SysV IPC shm/msg/sem, UTS, POSIX mqueue).
// Non-namespaced host sysctls (such as kernel/core_pattern, kernel/modprobe,
// kernel/hotplug, and vm/panic_on_oom) are never made writable.
var AllowedCRIUProcSysRelPaths = []string{
	"kernel/ns_last_pid",
	"kernel/shmmax",
	"kernel/shmall",
	"kernel/shmmni",
	"kernel/shm_rmid_forced",
	"kernel/shm_next_id",
	"kernel/msgmax",
	"kernel/msgmni",
	"kernel/msgmnb",
	"kernel/auto_msgmni",
	"kernel/msg_next_id",
	"kernel/sem",
	"kernel/sem_next_id",
	"kernel/hostname",
	"kernel/domainname",
	"fs/mqueue/queues_max",
	"fs/mqueue/msg_max",
	"fs/mqueue/msgsize_max",
	"fs/mqueue/msg_default",
	"fs/mqueue/msgsize_default",
}

var unmountProcSysBindFunc = func(target string, flags int) error {
	return unix.Unmount(target, flags)
}

func statfsPreserveMountFlags(target string) (uintptr, error) {
	var sfs unix.Statfs_t
	if err := unix.Statfs(target, &sfs); err != nil {
		return 0, err
	}
	const preserveMask = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC |
		unix.MS_NOATIME | unix.MS_NODIRATIME | unix.MS_RELATIME
	return uintptr(sfs.Flags) & preserveMask, nil
}

func hasMountPointAt(mounts []types.MountInfo, mountPoint string) bool {
	cleanMP := filepath.Clean(mountPoint)
	for _, m := range mounts {
		if filepath.Clean(m.MountPoint) == cleanMP {
			return true
		}
	}
	return false
}

// PrepareProcSysReadWrite keeps /proc/sys permanently mounted read-only with
// MS_RDONLY|MS_NOSUID|MS_NODEV|MS_NOEXEC and temporarily bind-mounts read-write
// ONLY the container-namespaced sysctl files in AllowedCRIUProcSysRelPaths
// (rejecting any symlink or magiclink component via RESOLVE_IN_ROOT|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS).
// The returned idempotent cleanup function detaches every temporary file bind via
// MNT_DETACH|UMOUNT_NOFOLLOW and verifies post-detach open(..., O_WRONLY) returns EROFS.
func PrepareProcSysReadWrite() (func() error, error) {
	mountinfoPath := "/proc/thread-self/mountinfo"
	if _, err := os.Stat(mountinfoPath); err != nil {
		mountinfoPath = "/proc/self/mountinfo"
	}
	return prepareProcSysReadWriteAt("/proc/sys", mountinfoPath)
}

func prepareProcSysReadWriteAt(procSysRoot, mountinfoPath string) (func() error, error) {
	cleanRoot := filepath.Clean(procSysRoot)
	var rootLstat unix.Stat_t
	if err := unix.Lstat(cleanRoot, &rootLstat); err != nil {
		return nil, fmt.Errorf("lstat %s: %w", cleanRoot, err)
	}
	if rootLstat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return nil, fmt.Errorf("refusing non-directory /proc/sys root %s (mode=%#o)", cleanRoot, rootLstat.Mode)
	}

	f, err := os.Open(mountinfoPath)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", mountinfoPath, err)
	}
	mounts, parseErr := parseMountInfo(f)
	_ = f.Close()
	if parseErr != nil {
		return nil, parseErr
	}

	preserveFlags, err := statfsPreserveMountFlags(cleanRoot)
	if err != nil {
		return nil, fmt.Errorf("statfs %s: %w", cleanRoot, err)
	}
	const requiredRoSecFlags = uintptr(unix.MS_RDONLY | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)

	// Ensure cleanRoot itself is an explicit mount with MS_RDONLY|MS_NOSUID|MS_NODEV|MS_NOEXEC
	// at all times; never remount the /proc/sys directory tree read-write.
	if !hasMountPointAt(mounts, cleanRoot) {
		if bErr := unix.Mount(cleanRoot, cleanRoot, "", unix.MS_BIND|unix.MS_REC, ""); bErr != nil {
			return nil, fmt.Errorf("bind %s to enforce read-only base mount: %w", cleanRoot, bErr)
		}
	}
	var curSfs unix.Statfs_t
	if err := unix.Statfs(cleanRoot, &curSfs); err != nil {
		return nil, fmt.Errorf("statfs %s before allowlist bind: %w", cleanRoot, err)
	}
	if !shouldRemountProcSysAt(mounts, cleanRoot) || (uintptr(curSfs.Flags)&requiredRoSecFlags) != requiredRoSecFlags {
		roRootFlags := uintptr(unix.MS_BIND|unix.MS_REMOUNT) | requiredRoSecFlags | preserveFlags
		if rErr := unix.Mount("", cleanRoot, "", roRootFlags, ""); rErr != nil {
			return nil, fmt.Errorf("enforce read-only base mount on %s: %w", cleanRoot, rErr)
		}
	}

	rootFD, err := unix.Open(cleanRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s directory fd: %w", cleanRoot, err)
	}
	defer unix.Close(rootFD)

	type boundSysctl struct {
		rel    string
		target string
	}
	var boundTargets []boundSysctl
	detachBinds := func() error {
		var uErr error
		for i := len(boundTargets) - 1; i >= 0; i-- {
			b := boundTargets[i]
			if err := unmountProcSysBindFunc(b.target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil {
				uErr = errors.Join(uErr, fmt.Errorf("unmount temporary rw sysctl bind %s: %w", b.target, err))
			}
		}
		return uErr
	}

	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	const requiredRwSecFlags = uintptr(unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)

	for _, rel := range AllowedCRIUProcSysRelPaths {
		fd, openErr := unix.Openat2(rootFD, rel, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if openErr != nil {
			if errors.Is(openErr, unix.ENOENT) {
				continue
			}
			_ = detachBinds()
			return nil, fmt.Errorf("resolve allowlisted sysctl %s inside %s: %w", rel, cleanRoot, openErr)
		}
		var st unix.Stat_t
		fstatErr := unix.Fstat(fd, &st)
		_ = unix.Close(fd)
		if fstatErr != nil {
			_ = detachBinds()
			return nil, fmt.Errorf("fstat allowlisted sysctl %s: %w", rel, fstatErr)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			_ = detachBinds()
			return nil, fmt.Errorf("refusing non-regular allowlisted sysctl %s (mode=%#o)", rel, st.Mode)
		}

		target := filepath.Join(cleanRoot, rel)
		var lst unix.Stat_t
		if lErr := unix.Lstat(target, &lst); lErr != nil {
			_ = detachBinds()
			return nil, fmt.Errorf("lstat allowlisted sysctl %s: %w", target, lErr)
		}
		if lst.Mode&unix.S_IFMT != unix.S_IFREG || lst.Dev != st.Dev || lst.Ino != st.Ino {
			_ = detachBinds()
			return nil, fmt.Errorf("allowlisted sysctl %s failed symlink/inode verification before bind mount", target)
		}

		if mErr := unix.Mount(target, target, "", unix.MS_BIND, ""); mErr != nil {
			_ = detachBinds()
			return nil, fmt.Errorf("bind-mount allowlisted sysctl %s: %w", target, mErr)
		}
		targetPreserve, sfErr := statfsPreserveMountFlags(target)
		if sfErr != nil {
			_ = unmountProcSysBindFunc(target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			_ = detachBinds()
			return nil, fmt.Errorf("statfs bound sysctl %s: %w", target, sfErr)
		}
		rwFlags := uintptr(unix.MS_BIND|unix.MS_REMOUNT) | requiredRwSecFlags | targetPreserve
		if rErr := unix.Mount("", target, "", rwFlags, ""); rErr != nil {
			_ = unmountProcSysBindFunc(target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			_ = detachBinds()
			return nil, fmt.Errorf("remount allowlisted sysctl %s rw: %w", target, rErr)
		}
		boundTargets = append(boundTargets, boundSysctl{rel: rel, target: target})
	}

	var once sync.Once
	var restoreErr error
	return func() error {
		once.Do(func() {
			restoreErr = errors.Join(restoreErr, detachBinds())

			verifyRootFD, oErr := unix.Open(cleanRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if oErr != nil {
				restoreErr = errors.Join(restoreErr, fmt.Errorf("open %s for post-detach EROFS verification: %w", cleanRoot, oErr))
				boundTargets = nil
				return
			}
			defer unix.Close(verifyRootFD)

			for _, b := range boundTargets {
				wfd, wErr := unix.Openat2(verifyRootFD, b.rel, &unix.OpenHow{
					Flags:   unix.O_WRONLY | unix.O_CLOEXEC,
					Resolve: strictResolve,
				})
				if wErr == nil {
					_ = unix.Close(wfd)
					restoreErr = errors.Join(restoreErr, fmt.Errorf("post-detach /proc/sys verification failed: %s remained writable", b.target))
					continue
				}
				if !errors.Is(wErr, unix.EROFS) {
					restoreErr = errors.Join(restoreErr, fmt.Errorf("post-detach /proc/sys verification failed for %s: open(O_WRONLY) returned %w, want EROFS", b.target, wErr))
				}
			}

			var postSfs unix.Statfs_t
			if sfErr := unix.Statfs(cleanRoot, &postSfs); sfErr != nil {
				restoreErr = errors.Join(restoreErr, fmt.Errorf("statfs %s after sysctl detach: %w", cleanRoot, sfErr))
			} else if (uintptr(postSfs.Flags) & requiredRoSecFlags) != requiredRoSecFlags {
				restoreErr = errors.Join(restoreErr, fmt.Errorf("%s lost required MS_RDONLY|MS_NOSUID|MS_NODEV|MS_NOEXEC flags (flags=%#x)", cleanRoot, postSfs.Flags))
			}
			boundTargets = nil
		})
		return restoreErr
	}, nil
}

func shouldRemountProcSysAt(mounts []types.MountInfo, mountPoint string) bool {
	remount := false
	for _, m := range mounts {
		if m.MountPoint == mountPoint {
			remount = m.ReadOnly
		}
	}
	return remount
}

// RemountProcSys enforces read-only mount flags on /proc/sys and refuses any
// whole-tree read-write remount request.
func RemountProcSys(rw bool) error {
	if rw {
		return errors.New("refuse to remount /proc/sys read-write: whole-tree rw remount is prohibited; use PrepareProcSysReadWrite allowlist")
	}
	preserveFlags, err := statfsPreserveMountFlags("/proc/sys")
	if err != nil {
		return fmt.Errorf("statfs /proc/sys: %w", err)
	}
	flags := uintptr(unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC) | preserveFlags
	if err := unix.Mount("proc", "/proc/sys", "", flags, ""); err != nil {
		return fmt.Errorf("failed to remount /proc/sys ro: %w", err)
	}
	return nil
}
