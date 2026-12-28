// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"debug/elf"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	criulib "github.com/checkpoint-restore/go-criu/v8"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

// RestoreLogFilename is the CRIU restore log filename (also used by executor/restore.go).
const RestoreLogFilename = "restore.log"

// RestoreMntNsFDEnvVar instructs patched CRIU (cr_restore_tasks) to switch into
// the pre-prepared target container staging mount namespace FD right before
// restore_root_task(root_item) after agent-side cgroup and plugin setup finish.
const RestoreMntNsFDEnvVar = "HIBERNAUT_RESTORE_MNTNS_FD"

// TmpfsHelperFDEnvVar passes a pinned read-only regular-file FD for static
// nsrestore into patched CRIU so tmpfs_restore extracts tmpfs-dev-*.tar.gz.img
// via fexecve(nsrestore --extract-criu-tmpfs-fd=3) with openat2 confinement.
const TmpfsHelperFDEnvVar = "HIBERNAUT_TMPFS_HELPER_FD"

const (
	netNsPath                    = "/proc/1/ns/net"
	placeholderFDDir             = "/proc/1/fd"
	restoreScratchTempDirPattern = "criu-restore-*"
)

// ExecuteRestoreOptions configures optional agent-rooted mount-namespace
// handoff for ExecuteRestoreWithOptions.
type ExecuteRestoreOptions struct {
	StagingMntNS *os.File
}

var (
	physicalNVIDIADeviceName      = regexp.MustCompile(`^nvidia[0-9]+$`)
	procMeminfoPath               = "/proc/meminfo"
	prepareWritablePageImagesFunc = prepareWritablePageImagesForAutoDedup
)

// ExecuteRestore opens the image/work directory FDs, configures inherited
// resources, and calls go-criu Restore. Returns the namespace-relative PID.
// preRestore, if set, runs once CRIU has checked its options and before it
// creates any process or mount; an error from it aborts the restore.
func ExecuteRestore(
	criuOpts *criurpc.CriuOpts,
	m *types.CheckpointManifest,
	checkpointPath string,
	bundleDir string,
	preRestore func() error,
	log logr.Logger,
) (int32, func() error, time.Duration, time.Duration, error) {
	return ExecuteRestoreWithOptions(criuOpts, m, checkpointPath, bundleDir, preRestore, ExecuteRestoreOptions{}, log)
}

// ExecuteRestoreWithOptions opens image/work directory FDs, configures inherited
// resources (including optional HIBERNAUT_RESTORE_MNTNS_FD staging mountns
// handoff), and calls go-criu Restore.
func ExecuteRestoreWithOptions(
	criuOpts *criurpc.CriuOpts,
	m *types.CheckpointManifest,
	checkpointPath string,
	bundleDir string,
	preRestore func() error,
	opts ExecuteRestoreOptions,
	log logr.Logger,
) (int32, func() error, time.Duration, time.Duration, error) {
	settings := m.CRIUDump.CRIU
	var prepare, restore time.Duration

	// Return the FD closers as cleanup() rather than deferring them here, so the
	// caller can run them after cuda unlock instead of between the CRIU restore
	// and unlock. That keeps the window where the restored process runs with CUDA
	// still locked as short as possible. cleanup is called on the error paths below.
	var openFiles, inheritedFiles []*os.File
	effectiveWorkDir := settings.WorkDir
	var removeScratch func()
	var scratchDir string
	var err error
	if opts.StagingMntNS != nil && settings.WorkDir != "" {
		if mkErr := os.MkdirAll(settings.WorkDir, 0755); mkErr != nil {
			return 0, nil, 0, 0, fmt.Errorf("failed to create CRIU work directory: %w", mkErr)
		}
		perRestoreDir, tmpErr := os.MkdirTemp(settings.WorkDir, "criu-restore-work-*")
		if tmpErr != nil {
			return 0, nil, 0, 0, fmt.Errorf("failed to create per-restore CRIU work directory: %w", tmpErr)
		}
		effectiveWorkDir = perRestoreDir
		scratchDir = perRestoreDir
		removeScratch = func() { _ = os.RemoveAll(perRestoreDir) }
	} else {
		scratchDir, removeScratch, err = restoreScratchDir(settings.WorkDir)
		if err != nil {
			return 0, nil, 0, 0, err
		}
	}
	prepareStart := time.Now()
	var imageDirPath string
	var removeImageDir func() error
	gangFilter, err := GangSocketFilterFromManifest(m)
	if err != nil {
		prepare = time.Since(prepareStart)
		removeScratch()
		return 0, nil, prepare, 0, fmt.Errorf("failed to build gang socket filter: %w", err)
	}
	if opts.StagingMntNS != nil {
		var nsStat unix.Stat_t
		if stErr := unix.Fstat(int(opts.StagingMntNS.Fd()), &nsStat); stErr != nil {
			prepare = time.Since(prepareStart)
			removeScratch()
			return 0, nil, prepare, 0, fmt.Errorf("failed to stat staging mount namespace: %w", stErr)
		}
		imageDirPath, removeImageDir, err = prepareRestoreImageDirForRestoreIDGang(checkpointPath, nsStat.Ino, scratchDir, gangFilter)
	} else {
		imageDirPath, removeImageDir, err = prepareRestoreImageDirGang(checkpointPath, scratchDir, gangFilter)
	}
	if err != nil {
		prepare = time.Since(prepareStart)
		removeScratch()
		return 0, nil, prepare, 0, fmt.Errorf("failed to prepare CRIU image directory: %w", err)
	}
	var (
		removeWritableCarriers func() error
		removeWritablePages    func() error
	)
	cleanup := func() error {
		closeFiles(inheritedFiles)
		closeFiles(openFiles)
		var writableCleanupErr error
		if removeWritableCarriers != nil {
			writableCleanupErr = errors.Join(writableCleanupErr, removeWritableCarriers())
		}
		if removeWritablePages != nil {
			writableCleanupErr = errors.Join(writableCleanupErr, removeWritablePages())
		}
		cleanupErr := errors.Join(writableCleanupErr, removeImageDir())
		removeScratch()
		return cleanupErr
	}
	cleanupAfterError := func() {
		if err := cleanup(); err != nil {
			log.Error(err, "failed to clean CRIU restore resources")
		}
	}

	var carriersErr error
	removeWritableCarriers, carriersErr = prepareWritableCarriersDir(imageDirPath)
	if carriersErr != nil {
		log.Info("Could not remount carriers/ writable for sidecar hole-punching; continuing read-only", "reason", carriersErr)
		removeWritableCarriers = nil
	} else if removeWritableCarriers != nil {
		log.Info("Mounted sidecar carriers/ directory writable for streaming HtoD hole-punching")
	}
	if criuOpts.GetAutoDedup() {
		var autoDedupErr error
		removeWritablePages, autoDedupErr = prepareWritablePageImagesFunc(imageDirPath)
		if autoDedupErr != nil {
			if headroomErr := checkAutoDedupFallbackHeadroom(imageDirPath, procMeminfoPath, autoDedupErr); headroomErr != nil {
				prepare = time.Since(prepareStart)
				cleanupAfterError()
				return 0, nil, prepare, 0, headroomErr
			}
			log.Info("Could not remount pages-*.img writable for CRIU auto-dedup; continuing without auto-dedup", "reason", autoDedupErr)
			criuOpts.AutoDedup = proto.Bool(false)
			removeWritablePages = nil
		} else {
			log.Info("Enabled CRIU --auto-dedup with writable pages-*.img mounts")
		}
	}
	prepare = time.Since(prepareStart)

	// Open image dir FD
	imageDir, imageDirFD, err := openPathForCRIU(imageDirPath)
	if err != nil {
		cleanupAfterError()
		return 0, nil, prepare, 0, fmt.Errorf("failed to open image directory: %w", err)
	}
	openFiles = append(openFiles, imageDir)
	criuOpts.ImagesDirFd = proto.Int32(imageDirFD)

	// Open work dir FD
	if effectiveWorkDir != "" {
		workDirFile, workDirFD, err := openPathForCRIU(effectiveWorkDir)
		if err != nil {
			cleanupAfterError()
			return 0, nil, prepare, 0, fmt.Errorf("failed to open CRIU work directory: %w", err)
		}
		openFiles = append(openFiles, workDirFile)
		criuOpts.WorkDirFd = proto.Int32(workDirFD)
	}

	confMemfd, err := createRestoreCRIUConfMemfd(&settings, bundleDir)
	if err != nil {
		cleanupAfterError()
		return 0, nil, prepare, 0, err
	}
	openFiles = append(openFiles, confMemfd)

	pinnedExec, fallbackCriuBin, err := openPinnedCRIURestoreFiles(bundleDir)
	if err != nil {
		cleanupAfterError()
		return 0, nil, prepare, 0, err
	}
	if pinnedExec != nil {
		openFiles = append(openFiles, pinnedExec.wrapper, pinnedExec.loader, pinnedExec.criuBin)
	}
	var tmpfsHelperFile *os.File
	if opts.StagingMntNS != nil {
		tmpfsHelperFile, err = openPinnedTmpfsHelper(bundleDir)
		if err != nil {
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
		if tmpfsHelperFile != nil {
			openFiles = append(openFiles, tmpfsHelperFile)
		}
	}
	c := criulib.MakeCriu()

	netNsFile, err := os.Open(netNsPath)
	if err != nil {
		cleanupAfterError()
		return 0, nil, prepare, 0, fmt.Errorf("failed to open net NS at %s: %w", netNsPath, err)
	}
	openFiles = append(openFiles, netNsFile)

	rpcInheritFiles := map[string]*os.File{
		"extNetNs": netNsFile,
	}
	inheritedFiles = collectStdioInheritFDs(rpcInheritFiles, m.K8s.StdioFDs, log)

	wrapperChildPath, inetChildPath, restoreMntNsChildFD, tmpfsHelperChildFD, totalExtraFiles := attachCRIUExtraFilesForRestore(
		c,
		criuOpts,
		rpcInheritFiles,
		confMemfd,
		currentInetRemapMemfd(),
		pinnedExec,
		opts.StagingMntNS,
		tmpfsHelperFile,
	)
	if wrapperChildPath != "" {
		c.SetCriuPath(wrapperChildPath)
	} else {
		c.SetCriuPath(fallbackCriuBin)
	}
	var envRestorers []func()
	unwindEnv := func() {
		for i := len(envRestorers) - 1; i >= 0; i-- {
			envRestorers[i]()
		}
	}
	setTempEnv := func(key, val string) error {
		prevVal, hadVal := os.LookupEnv(key)
		if sErr := os.Setenv(key, val); sErr != nil {
			return fmt.Errorf("set child %s: %w", key, sErr)
		}
		envRestorers = append(envRestorers, func() {
			if hadVal {
				_ = os.Setenv(key, prevVal)
			} else {
				_ = os.Unsetenv(key)
			}
		})
		return nil
	}
	unsetTempEnv := func(key string) error {
		prevVal, hadVal := os.LookupEnv(key)
		if uErr := os.Unsetenv(key); uErr != nil {
			return fmt.Errorf("unset child %s: %w", key, uErr)
		}
		envRestorers = append(envRestorers, func() {
			if hadVal {
				_ = os.Setenv(key, prevVal)
			}
		})
		return nil
	}

	if inetChildPath != "" {
		if err := setTempEnv(InetRemapEnvVar, inetChildPath); err != nil {
			unwindEnv()
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
	}
	if restoreMntNsChildFD != "" {
		if err := setTempEnv(RestoreMntNsFDEnvVar, restoreMntNsChildFD); err != nil {
			unwindEnv()
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
	}
	if tmpfsHelperChildFD != "" {
		if err := setTempEnv(TmpfsHelperFDEnvVar, tmpfsHelperChildFD); err != nil {
			unwindEnv()
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
	}
	if opts.StagingMntNS != nil {
		if err := setTempEnv("PATH", "/nonexistent"); err != nil {
			unwindEnv()
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
		if err := unsetTempEnv("LD_LIBRARY_PATH"); err != nil {
			unwindEnv()
			cleanupAfterError()
			return 0, nil, prepare, 0, err
		}
	}

	notify := &restoreNotify{log: log, preRestore: preRestore}
	log.V(1).Info("Executing go-criu Restore call")
	reservedLowFDs := reserveLowFDsForGoCRIU(3 + totalExtraFiles)
	restoreStart := time.Now()
	err = c.Restore(criuOpts, notify)
	closeFiles(reservedLowFDs)
	unwindEnv()
	if err != nil {
		restore = time.Since(restoreStart)
		log.Error(err, "go-criu Restore returned error")
		logging.LogRestoreErrors(imageDirPath, effectiveWorkDir, log)
		// Read before cleanup: without a work dir the log lives in the image dir.
		lastErr := logging.LastRestoreError(imageDirPath, effectiveWorkDir)
		mirrorRestoreLogOnFailure(effectiveWorkDir, settings.WorkDir, opts.StagingMntNS)
		cleanupAfterError()
		if lastErr != "" {
			// The RPC error carries CRIU's first logged error, which can be an
			// earlier non-fatal one; the last one names what stopped restore.
			return 0, nil, prepare, restore, fmt.Errorf("CRIU restore failed: %s", lastErr)
		}
		return 0, nil, prepare, restore, fmt.Errorf("CRIU restore failed: %w", err)
	}
	restore = time.Since(restoreStart)

	return notify.restoredPID, cleanup, prepare, restore, nil
}

// BuildRestoreOpts assembles CriuOpts for a CRIU restore from the checkpoint manifest.
// ImagesDirFd and WorkDirFd are left unset - ExecuteRestore opens them at restore time.
func BuildRestoreOpts(m *types.CheckpointManifest, cgroupRoot, lsmProfile string, log logr.Logger) (*criurpc.CriuOpts, error) {
	extMounts, err := buildRestoreExtMounts(m)
	if err != nil {
		return nil, err
	}
	log.V(1).Info("Generated external mount map set", "ext_mount_count", len(extMounts))

	settings := m.CRIUDump.CRIU
	criuOpts := &criurpc.CriuOpts{
		LogFile: proto.String(RestoreLogFilename),
		Root:    proto.String("/"),
		ExtMnt:  extMounts,
	}
	if err := applyCommonSettings(criuOpts, &settings); err != nil {
		return nil, err
	}

	// Restore-only options
	criuOpts.RstSibling = proto.Bool(settings.RstSibling)
	criuOpts.MntnsCompatMode = proto.Bool(settings.MntnsCompatMode)
	criuOpts.EvasiveDevices = proto.Bool(settings.EvasiveDevices)
	criuOpts.ForceIrmap = proto.Bool(settings.ForceIrmap)

	// Skip network locking on restore. CRIU only locks the network on this
	// path via unlock_connection_info (criu/sk-tcp.c) and, under --empty-ns
	// net, network_lock_internal (criu/cr-restore.c:2176) - neither applies
	// here: the net namespace is external (see dump.go) and the restore target
	// is a fresh placeholder netns with no dump-time DROP rules in it. SKIP is
	// therefore inert, and it keeps criu from forking iptables-restore, which
	// the injected bundle does not carry.
	//
	// Do NOT mirror this into BuildDumpOpts. Dump is where lock_connection
	// actually protects the C/R window for tcpEstablished connections.
	criuOpts.NetworkLock = criurpc.CriuNetworkLockMethod_SKIP.Enum()

	// When the workload spans sibling pod-slice sub-cgroups outside the CRI
	// scope, let CRIU leave
	// restored processes in the placeholder cgroup so RestorePodSliceCgroups can
	// place them directly under the replacement pod's Kubelet slice.
	if len(m.K8s.ProcessCgroups) > 0 {
		criuOpts.ManageCgroupsMode = criurpc.CriuCgMode_IGNORE.Enum()
	}

	if cgroupRoot != "" && shouldSetCgroupRoot(criuOpts.GetManageCgroupsMode()) {
		criuOpts.CgRoot = []*criurpc.CgroupRoot{
			{Path: proto.String(cgroupRoot)},
		}
	}

	// The restore target's own security label, for every restored process.
	// Signals between the container's processes depend on it too. The labels
	// recorded at dump time are not kept, child or stacked AppArmor profiles
	// included, as in runc's restore.
	if lsmProfile != "" {
		criuOpts.LsmProfile = proto.String(lsmProfile)
	}

	// For CUDA + CuInterpose checkpoints, instruct CRIU to send SIGSTOP to every
	// restored task on rt_sigreturn before detaching ptrace (LeaveStopped = true).
	// That guarantees zero user-space instructions execute after CRIU restore before
	// QuiesceRestoredProcessTreeForCuInterpose seizes all application threads,
	// preventing un-hooked busy CUDA compute threads from re-entering libcuda.so.1
	// while CUDA is still in CHECKPOINTED state.
	if !m.CUDA.IsEmpty() && m.CuInterpose.UsesCoordinator() {
		criuOpts.LeaveStopped = proto.Bool(true)
	}

	return criuOpts, nil
}

func buildRestoreExtMounts(m *types.CheckpointManifest) ([]*criurpc.ExtMountMap, error) {
	if len(m.CRIUDump.ExtMnt) == 0 {
		return nil, fmt.Errorf("checkpoint manifest is missing criuDump.extMnt")
	}

	restoreMap := map[string]string{"/": "."}
	for _, val := range m.CRIUDump.ExtMnt {
		if val == "" || val == "/" {
			continue
		}
		restoreMap[val] = val
	}
	return toExtMountMaps(restoreMap), nil
}

// GPUDeviceMounts keeps the allocated devices pinned across CRIU's mount replay.
type GPUDeviceMounts struct {
	devices    map[string]*os.File
	aliases    []gpuMountAlias
	restoredNS map[uint64]bool
}

type gpuMountAlias struct {
	path    string
	created bool
}

// Close releases the pinned devices and, unless committed, unwinds the aliases.
func (m *GPUDeviceMounts) Close(committed bool) error {
	var errs []error
	if !committed {
		// Unwind completed setup steps in reverse order, including partial
		// failures. Detach aliases before removing their mountpoint files.
		for _, alias := range slices.Backward(m.aliases) {
			if err := unix.Unmount(alias.path, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil {
				errs = append(errs, err)
				continue
			}
			if alias.created {
				errs = append(errs, os.Remove(alias.path))
			}
		}
	}
	m.aliases = nil
	for _, f := range m.devices {
		errs = append(errs, f.Close())
	}
	m.devices = nil
	m.restoredNS = nil
	return errors.Join(errs...)
}

// PrepareGPUDeviceMounts applies the inspected physical mount aliases.
// Pin every destination before modifying paths: mappings can overlap or cycle.
func PrepareGPUDeviceMounts(aliases map[string]string, log logr.Logger) (_ *GPUDeviceMounts, retErr error) {
	m := &GPUDeviceMounts{devices: make(map[string]*os.File)}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, m.Close(false))
		}
	}()
	for path, target := range aliases {
		if !isPhysicalNVIDIADevicePath(path) || !isPhysicalNVIDIADevicePath(target) {
			return nil, fmt.Errorf("invalid GPU mount alias %q -> %q", path, target)
		}
		if m.devices[target] != nil {
			continue
		}
		f, err := os.OpenFile(target, unix.O_PATH|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("pin destination device %s: %w", target, err)
		}
		m.devices[target] = f
		info, err := f.Stat()
		if err != nil {
			return nil, fmt.Errorf("stat destination GPU path %s: %w", target, err)
		}
		if info.Mode()&os.ModeCharDevice == 0 {
			return nil, fmt.Errorf("destination GPU path %s is not a character device", target)
		}
	}
	for path, target := range aliases {
		created := false
		if info, err := os.Lstat(path); os.IsNotExist(err) {
			f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
			if err != nil {
				return nil, err
			}
			_ = f.Close()
			created = true
		} else if err != nil {
			return nil, err
		} else if info.Mode()&os.ModeCharDevice == 0 {
			return nil, fmt.Errorf("checkpoint GPU path %s is not a character device", path)
		}
		source := fmt.Sprintf("/proc/self/fd/%d", m.devices[target].Fd())
		if err := unix.Mount(source, path, "", unix.MS_BIND, ""); err != nil {
			if created {
				err = errors.Join(err, os.Remove(path))
			}
			return nil, err
		}
		m.aliases = append(m.aliases, gpuMountAlias{path: path, created: created})
		log.Info("Aliased GPU device mount", "checkpoint_device", path, "restore_device", target)
	}
	return m, nil
}

// RestoreNativePaths puts allocated devices at their native paths before CUDA
// restore. CRIU replays checkpoint mounts, which can hide destination-only paths
// under a new /dev. Native paths also take precedence over temporary aliases in
// overlapping mappings once CRIU has consumed those aliases.
func (m *GPUDeviceMounts) RestoreNativePaths(pid int) error {
	if len(m.devices) == 0 {
		return nil
	}
	ns, err := os.Open(fmt.Sprintf("/proc/%d/ns/mnt", pid))
	if err != nil {
		return err
	}
	defer ns.Close()
	var nsStat unix.Stat_t
	if err := unix.Fstat(int(ns.Fd()), &nsStat); err != nil {
		return err
	}
	// CUDA processes can share a mount namespace. Install each set of mounts once.
	if m.restoredNS[nsStat.Ino] {
		return nil
	}
	root, err := os.Open(fmt.Sprintf("/proc/%d/root", pid))
	if err != nil {
		return err
	}
	defer root.Close()
	devFD, err := unix.Openat(int(root.Fd()), "dev", unix.O_PATH|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open restored /dev for pid %d: %w", pid, err)
	}
	defer unix.Close(devFD)

	// Detached mounts can cross namespaces; ordinary bind mounts from the
	// placeholder namespace cannot. Clone from the pins, never the aliased paths.
	mounts := make(map[string]int)
	defer func() {
		for _, fd := range mounts {
			_ = unix.Close(fd)
		}
	}()
	for path, f := range m.devices {
		fd, err := unix.OpenTree(int(f.Fd()), "", unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
		if err != nil {
			return fmt.Errorf("clone GPU mount %s: %w", path, err)
		}
		mounts[path] = fd
	}
	done := make(chan error, 1)
	go func() {
		// Mount-namespace setns requires private filesystem state. Do not unlock:
		// Go terminates this thread on return rather than reusing its namespace.
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_FS); err != nil {
			done <- err
			return
		}
		if err := unix.Setns(int(ns.Fd()), unix.CLONE_NEWNS); err != nil {
			done <- err
			return
		}
		for path, fd := range mounts {
			if err := installGPUDeviceMount(devFD, filepath.Base(path), fd); err != nil {
				done <- fmt.Errorf("restore native GPU path %s for pid %d: %w", path, pid, err)
				return
			}
		}
		done <- nil
	}()
	if err := <-done; err != nil {
		return err
	}
	if m.restoredNS == nil {
		m.restoredNS = make(map[uint64]bool)
	}
	m.restoredNS[nsStat.Ino] = true
	return nil
}

// RestoreNativePathsInMountNS installs the pinned destination GPU device mounts
// at their native /dev/nvidiaX paths inside an open mount namespace descriptor
// (for example, placeholder PID 1's MntNS_0 for).
func (m *GPUDeviceMounts) RestoreNativePathsInMountNS(mntNS *os.File) error {
	if m == nil || len(m.devices) == 0 || mntNS == nil {
		return nil
	}
	var nsStat unix.Stat_t
	if err := unix.Fstat(int(mntNS.Fd()), &nsStat); err != nil {
		return err
	}
	if m.restoredNS[nsStat.Ino] {
		return nil
	}

	mounts := make(map[string]int, len(m.devices))
	defer func() {
		for _, fd := range mounts {
			_ = unix.Close(fd)
		}
	}()
	for path, f := range m.devices {
		fd, err := unix.OpenTree(int(f.Fd()), "", unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
		if err != nil {
			return fmt.Errorf("clone GPU mount %s for placeholder mntns: %w", path, err)
		}
		mounts[path] = fd
	}

	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_FS); err != nil {
			done <- err
			return
		}
		if err := unix.Setns(int(mntNS.Fd()), unix.CLONE_NEWNS); err != nil {
			done <- err
			return
		}
		devFD, err := unix.Openat2(unix.AT_FDCWD, "/dev", &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
		if err != nil {
			done <- fmt.Errorf("open placeholder /dev: %w", err)
			return
		}
		defer unix.Close(devFD)
		for path, fd := range mounts {
			if err := installGPUDeviceMount(devFD, filepath.Base(path), fd); err != nil {
				done <- fmt.Errorf("restore native GPU path %s in placeholder mntns: %w", path, err)
				return
			}
		}
		done <- nil
	}()
	if err := <-done; err != nil {
		return err
	}
	if m.restoredNS == nil {
		m.restoredNS = make(map[uint64]bool)
	}
	m.restoredNS[nsStat.Ino] = true
	return nil
}

// DetachUnusedNonNativeAliases detaches temporary GPU alias mounts whose path
// is not an active destination GPU path (m.devices[alias.path] == nil) once
// CUDA restore/unlock has completed, provided no open descriptor in procRoot
// for restoredPIDs or extraCheckPIDs still points to that alias path.
// Call inside the staging mount namespace (MntNS_1) so both MntNS_2 and MntNS_1
// are cleaned up.
func (m *GPUDeviceMounts) DetachUnusedNonNativeAliases(
	procRoot string,
	restoredPIDs []int,
	extraCheckPIDs []int,
	log logr.Logger,
) error {
	if m == nil || len(m.aliases) == 0 {
		return nil
	}
	if procRoot == "" {
		procRoot = "/proc"
	}

	referenced := make(map[string]bool)
	scanPIDFDs := func(pid int) {
		if pid <= 0 {
			return
		}
		fdDir := filepath.Join(procRoot, strconv.Itoa(pid), "fd")
		entries, err := os.ReadDir(fdDir)
		if err != nil {
			return
		}
		for _, entry := range entries {
			if target, lErr := os.Readlink(filepath.Join(fdDir, entry.Name())); lErr == nil && target != "" {
				referenced[filepath.Clean(target)] = true
			}
		}
	}
	for _, pid := range restoredPIDs {
		scanPIDFDs(pid)
	}
	for _, pid := range extraCheckPIDs {
		scanPIDFDs(pid)
	}

	var detachable []gpuMountAlias
	var remaining []gpuMountAlias
	for _, alias := range m.aliases {
		if m.devices[alias.path] != nil {
			remaining = append(remaining, alias)
			continue
		}
		if referenced[alias.path] {
			log.V(1).Info("Retaining temporary GPU alias mount referenced by open descriptor", "alias", alias.path)
			remaining = append(remaining, alias)
			continue
		}
		detachable = append(detachable, alias)
	}
	if len(detachable) == 0 {
		return nil
	}

	// Detach inside each unique restored workload mount namespace (MntNS_2).
	seenNS := make(map[uint64]bool)
	var errs []error
	for _, pid := range restoredPIDs {
		if pid <= 0 {
			continue
		}
		nsFile, err := os.Open(filepath.Join(procRoot, strconv.Itoa(pid), "ns", "mnt"))
		if err != nil {
			continue
		}
		var nsSt unix.Stat_t
		if stErr := unix.Fstat(int(nsFile.Fd()), &nsSt); stErr != nil || seenNS[nsSt.Ino] {
			_ = nsFile.Close()
			continue
		}
		seenNS[nsSt.Ino] = true

		done := make(chan error, 1)
		go func(ns *os.File, targetPID int) {
			runtime.LockOSThread()
			if uErr := unix.Unshare(unix.CLONE_FS); uErr != nil {
				done <- uErr
				return
			}
			if sErr := unix.Setns(int(ns.Fd()), unix.CLONE_NEWNS); sErr != nil {
				done <- sErr
				return
			}
			devFD, _ := unix.Openat2(unix.AT_FDCWD, "/dev", &unix.OpenHow{
				Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
				Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
			})
			var nsErr error
			for _, alias := range slices.Backward(detachable) {
				if umErr := unix.Unmount(alias.path, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); umErr != nil &&
					!errors.Is(umErr, unix.EINVAL) && !errors.Is(umErr, unix.ENOENT) {
					nsErr = errors.Join(nsErr, fmt.Errorf("detach non-native GPU alias %s for pid %d: %w", alias.path, targetPID, umErr))
					continue
				}
				if alias.created && devFD >= 0 {
					base := filepath.Base(alias.path)
					var st unix.Stat_t
					if unix.Fstatat(devFD, base, &st, unix.AT_SYMLINK_NOFOLLOW) == nil &&
						st.Mode&unix.S_IFMT == unix.S_IFREG && st.Size == 0 {
						_ = unix.Unlinkat(devFD, base, 0)
					}
				}
			}
			if devFD >= 0 {
				_ = unix.Close(devFD)
			}
			done <- nsErr
		}(nsFile, pid)
		err = <-done
		_ = nsFile.Close()
		if err != nil {
			errs = append(errs, err)
		}
	}

	// Also detach in the caller's staging mount namespace (MntNS_1).
	for _, alias := range slices.Backward(detachable) {
		if umErr := unix.Unmount(alias.path, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); umErr != nil &&
			!errors.Is(umErr, unix.EINVAL) && !errors.Is(umErr, unix.ENOENT) {
			errs = append(errs, fmt.Errorf("detach staging GPU alias %s: %w", alias.path, umErr))
			remaining = append(remaining, alias)
			continue
		}
		if alias.created {
			if rmErr := os.Remove(alias.path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
			}
		}
		log.Info("Detached non-native temporary GPU alias mount after CUDA restore", "alias", alias.path)
	}
	m.aliases = remaining
	return errors.Join(errs...)
}

func installGPUDeviceMount(devFD int, name string, mountFD int) error {
	if err := unix.Mknodat(devFD, name, unix.S_IFREG|0o600, 0); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	targetFD, err := unix.Openat(devFD, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(targetFD)
	var st unix.Stat_t
	if err := unix.Fstat(targetFD, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG && st.Mode&unix.S_IFMT != unix.S_IFCHR {
		return fmt.Errorf("GPU mountpoint is not a regular file or character device")
	}
	return unix.MoveMount(mountFD, "", targetFD, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH)
}

// GPUMountAliases derives the path mapping once for compatibility inspection and
// mount preparation. Checkpoints without UUID/path metadata keep their old behavior.
func GPUMountAliases(m *types.CheckpointManifest, deviceMap string, targets map[string]string) (map[string]string, error) {
	if len(m.CUDA.DevicePaths) == 0 {
		return nil, nil
	}
	mapping := map[string]string{}
	for _, uuid := range m.CUDA.SourceGPUUUIDs {
		mapping[uuid] = uuid
	}
	if deviceMap != "" {
		for _, pair := range strings.Split(deviceMap, ",") {
			source, target, ok := strings.Cut(pair, "=")
			_, knownSource := mapping[source]
			if !ok || !knownSource || target == "" {
				return nil, fmt.Errorf("invalid CUDA device mapping %q", pair)
			}
			mapping[source] = target
		}
	}
	aliases := map[string]string{}
	seenSource := map[string]bool{}
	seenTarget := map[string]bool{}
	var fallbackTargetPath string
	for _, uuid := range m.CUDA.SourceGPUUUIDs {
		if tp := targets[mapping[uuid]]; isPhysicalNVIDIADevicePath(tp) {
			fallbackTargetPath = tp
			break
		}
	}
	for sourceUUID, sourcePath := range m.CUDA.DevicePaths {
		if !isPhysicalNVIDIADevicePath(sourcePath) {
			return nil, fmt.Errorf("invalid source GPU device path %q", sourcePath)
		}
		targetPath := targets[mapping[sourceUUID]]
		if !isPhysicalNVIDIADevicePath(targetPath) {
			return nil, fmt.Errorf("missing destination device path for source GPU %s", sourceUUID)
		}
		if fallbackTargetPath == "" {
			fallbackTargetPath = targetPath
		}
		if seenSource[sourcePath] || seenTarget[targetPath] {
			return nil, fmt.Errorf("GPU mount mapping is not one-to-one at %s", sourcePath)
		}
		seenSource[sourcePath], seenTarget[targetPath] = true, true
		if _, external := m.CRIUDump.ExtMnt[sourcePath]; external && sourcePath != targetPath {
			aliases[sourcePath] = targetPath
		}
	}
	for path := range m.CRIUDump.ExtMnt {
		if !isPhysicalNVIDIADevicePath(path) {
			continue
		}
		found := false
		for _, sourcePath := range m.CUDA.DevicePaths {
			found = found || sourcePath == path
		}
		if !found {
			// If an older checkpoint recorded a stale /dev/nvidia[0-9]+
			// alias in ExtMnt that is not in active CUDA.DevicePaths, satisfy its
			// external mount requirement via fallbackTargetPath when needed rather
			// than aborting multi-hop restore.
			if fallbackTargetPath != "" && path != fallbackTargetPath {
				aliases[path] = fallbackTargetPath
			}
		}
	}
	return aliases, nil
}

func isPhysicalNVIDIADevicePath(path string) bool {
	return path == filepath.Clean(path) && filepath.Dir(path) == "/dev" && physicalNVIDIADeviceName.MatchString(filepath.Base(path))
}

func collectStdioInheritFDs(rpcInheritFiles map[string]*os.File, stdioFDs []string, log logr.Logger) []*os.File {
	if len(stdioFDs) == 0 {
		log.V(1).Info("No stdio FD descriptors in manifest, skipping inherit-fd setup")
		return nil
	}

	var openFiles []*os.File
	for i, target := range stdioFDs {
		if !strings.HasPrefix(target, "pipe:[") {
			continue
		}
		// stdin (fd 0) is a read-end pipe; stdout/stderr (fd 1, 2) are write-end
		openMode := os.O_WRONLY
		if i == 0 {
			openMode = os.O_RDONLY
		}
		fdPath := fmt.Sprintf("%s/%d", placeholderFDDir, i)
		f, err := os.OpenFile(fdPath, openMode, 0)
		if err != nil {
			log.V(1).Info("Failed to open placeholder stdio FD, skipping", "fd", i, "target", target, "error", err)
			continue
		}
		openFiles = append(openFiles, f)
		rpcInheritFiles[target] = f
	}

	log.V(1).Info("Registered inherited stdio pipes", "count", len(openFiles))
	return openFiles
}

const (
	extraFilesPinnedWrapperKey = "\x01hibernaut_00_criu_wrapper"
	extraFilesPinnedLoaderKey  = "\x01hibernaut_01_criu_loader"
	extraFilesPinnedCriuBinKey = "\x01hibernaut_02_criu_bin"
	extraFilesCriuConfKey      = "__hibernaut_criu_restore_conf"
	extraFilesInetRemapKey     = "__hibernaut_criu_inet_remap"
	extraFilesRestoreMntNsKey  = "__hibernaut_criu_restore_mntns"
	extraFilesTmpfsHelperKey   = "__hibernaut_criu_tmpfs_helper"
)

type pinnedCRIUExecFiles struct {
	wrapper *os.File
	loader  *os.File
	criuBin *os.File
}

func (p *pinnedCRIUExecFiles) closeAll() {
	if p == nil {
		return
	}
	closeFiles([]*os.File{p.wrapper, p.loader, p.criuBin})
}

func openRegularInBundle(bundleFD int, relPath string) (*os.File, error) {
	fd, err := unix.Openat2(bundleFD, relPath, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if stErr := unix.Fstat(fd, &st); stErr != nil {
		_ = unix.Close(fd)
		return nil, stErr
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("%s is not a regular file (mode=%#o)", relPath, st.Mode)
	}
	return os.NewFile(uintptr(fd), relPath), nil
}

func hasDynamicELFInterpreter(f *os.File) bool {
	if f == nil {
		return false
	}
	ef, err := elf.NewFile(f)
	if err != nil {
		return false
	}
	defer ef.Close()
	for _, prog := range ef.Progs {
		if prog.Type == elf.PT_INTERP {
			return true
		}
	}
	return false
}

// openPinnedCRIURestoreFiles opens /tmp/snapshot-binaries/{criu-pinned-exec,libc/<loader>,criu}
// strictly beneath bundleDir via openat2 (no symlinks, no magiclinks) before CRIU
// runs. Unit tests using a mock criu script or a temporary bundle directory
// without criu-pinned-exec / bundled ld-linux fall back cleanly to criuBinPath.
func openPinnedCRIURestoreFiles(bundleDir string) (*pinnedCRIUExecFiles, string, error) {
	criuBinPath, err := bundledCRIUPath(bundleDir)
	if err != nil {
		return nil, "", err
	}
	cleanBundle := filepath.Clean(bundleDir)
	isProdBundle := !testing.Testing() && (cleanBundle == nsmount.SnapshotBinDst || cleanBundle == nsmount.SnapshotBinSrc)

	bundleFD, err := unix.Open(bundleDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, "", fmt.Errorf("open bundle directory %s for pinned CRIU execution: %w", bundleDir, err)
	}
	defer unix.Close(bundleFD)

	criuFile, err := openRegularInBundle(bundleFD, "criu")
	if err != nil {
		return nil, "", fmt.Errorf("open bundled criu in %s: %w", bundleDir, err)
	}
	if !hasDynamicELFInterpreter(criuFile) {
		_ = criuFile.Close()
		if isProdBundle {
			return nil, "", fmt.Errorf("bundled criu at %s is missing ELF PT_INTERP", criuBinPath)
		}
		return nil, criuBinPath, nil
	}

	wrapperFile, wErr := openRegularInBundle(bundleFD, "criu-pinned-exec")
	if wErr != nil {
		_ = criuFile.Close()
		if errors.Is(wErr, unix.ENOENT) && !isProdBundle {
			return nil, criuBinPath, nil
		}
		return nil, "", fmt.Errorf("open criu-pinned-exec in %s: %w", bundleDir, wErr)
	}

	loaderRel := filepath.Join(nsmount.BundleLibcDir, nsmount.BundleLoader)
	loaderFile, lErr := openRegularInBundle(bundleFD, loaderRel)
	if lErr != nil {
		_ = wrapperFile.Close()
		_ = criuFile.Close()
		if errors.Is(lErr, unix.ENOENT) && !isProdBundle {
			return nil, criuBinPath, nil
		}
		return nil, "", fmt.Errorf("open bundled loader %s in %s: %w", loaderRel, bundleDir, lErr)
	}

	return &pinnedCRIUExecFiles{
		wrapper: wrapperFile,
		loader:  loaderFile,
		criuBin: criuFile,
	}, "", nil
}

// openPinnedTmpfsHelper opens static nsrestore strictly beneath bundleDir via
// openat2 (RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS) and
// verifies it is a static ELF executable without PT_INTERP. Non-production unit
// tests whose mock bundleDir omits nsrestore fall back cleanly to (nil, nil).
func openPinnedTmpfsHelper(bundleDir string) (*os.File, error) {
	cleanBundle := filepath.Clean(bundleDir)
	isProdBundle := !testing.Testing() && (cleanBundle == nsmount.SnapshotBinDst || cleanBundle == nsmount.SnapshotBinSrc)

	bundleFD, err := unix.Open(bundleDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if !isProdBundle && errors.Is(err, unix.ENOENT) {
			return nil, nil
		}
		return nil, fmt.Errorf("open bundle directory %s for pinned tmpfs helper: %w", bundleDir, err)
	}
	defer unix.Close(bundleFD)

	helperFile, err := openRegularInBundle(bundleFD, "nsrestore")
	if err != nil {
		if errors.Is(err, unix.ENOENT) && !isProdBundle {
			return nil, nil
		}
		return nil, fmt.Errorf("open bundled nsrestore in %s: %w", bundleDir, err)
	}

	ef, elfErr := elf.NewFile(helperFile)
	if elfErr != nil {
		if !isProdBundle {
			var magic [2]byte
			if n, rErr := helperFile.ReadAt(magic[:], 0); rErr == nil && n == 2 && magic[0] == '#' && magic[1] == '!' {
				return helperFile, nil
			}
		}
		_ = helperFile.Close()
		return nil, fmt.Errorf("bundled nsrestore in %s is not a valid static ELF: %w", bundleDir, elfErr)
	}
	hasInterp := false
	for _, prog := range ef.Progs {
		if prog.Type == elf.PT_INTERP {
			hasInterp = true
			break
		}
	}
	_ = ef.Close()
	if hasInterp {
		_ = helperFile.Close()
		return nil, fmt.Errorf("bundled nsrestore in %s must be statically linked (found ELF PT_INTERP)", bundleDir)
	}
	return helperFile, nil
}

func reserveLowFDsForGoCRIU(minFD int) []*os.File {
	var reserved []*os.File
	for range max(0, minFD) {
		f, err := os.Open("/dev/null")
		if err != nil {
			break
		}
		if int(f.Fd()) >= minFD {
			_ = f.Close()
			break
		}
		reserved = append(reserved, f)
	}
	return reserved
}

// attachCRIUExtraFilesAndConfigMemfds attaches all CRIU RPC inherit-fds plus
// sealed config memfds (criu-restore.conf and optional inet-remap) onto go-criu's
// cmd.ExtraFiles (/proc/self/fd/<3+i>) while populating criuOpts.InheritFd with
// ONLY the actual CRIU RPC inherit-fds so CRIU does not treat config memfds as
// unclaimed --inherit-fd targets.
func attachCRIUExtraFilesAndConfigMemfds(
	c *criulib.Criu,
	criuOpts *criurpc.CriuOpts,
	rpcInheritFiles map[string]*os.File,
	confMemfd *os.File,
	inetRemapMemfd *os.File,
) (inetChildFDPath string) {
	_, inetChildFDPath, _ = attachCRIUExtraFilesAndPinnedExec(
		c,
		criuOpts,
		rpcInheritFiles,
		confMemfd,
		inetRemapMemfd,
		nil,
	)
	return inetChildFDPath
}

func attachCRIUExtraFilesAndPinnedExec(
	c *criulib.Criu,
	criuOpts *criurpc.CriuOpts,
	rpcInheritFiles map[string]*os.File,
	confMemfd *os.File,
	inetRemapMemfd *os.File,
	pinned *pinnedCRIUExecFiles,
) (wrapperChildFDPath string, inetChildFDPath string, totalExtraFiles int) {
	wrapperChildFDPath, inetChildFDPath, _, totalExtraFiles = attachCRIUExtraFilesWithStagingMntNs(
		c,
		criuOpts,
		rpcInheritFiles,
		confMemfd,
		inetRemapMemfd,
		pinned,
		nil,
	)
	return wrapperChildFDPath, inetChildFDPath, totalExtraFiles
}

func attachCRIUExtraFilesWithStagingMntNs(
	c *criulib.Criu,
	criuOpts *criurpc.CriuOpts,
	rpcInheritFiles map[string]*os.File,
	confMemfd *os.File,
	inetRemapMemfd *os.File,
	pinned *pinnedCRIUExecFiles,
	stagingMntNS *os.File,
) (wrapperChildFDPath string, inetChildFDPath string, restoreMntNsChildFD string, totalExtraFiles int) {
	wrapperChildFDPath, inetChildFDPath, restoreMntNsChildFD, _, totalExtraFiles = attachCRIUExtraFilesForRestore(
		c,
		criuOpts,
		rpcInheritFiles,
		confMemfd,
		inetRemapMemfd,
		pinned,
		stagingMntNS,
		nil,
	)
	return wrapperChildFDPath, inetChildFDPath, restoreMntNsChildFD, totalExtraFiles
}

func attachCRIUExtraFilesForRestore(
	c *criulib.Criu,
	criuOpts *criurpc.CriuOpts,
	rpcInheritFiles map[string]*os.File,
	confMemfd *os.File,
	inetRemapMemfd *os.File,
	pinned *pinnedCRIUExecFiles,
	stagingMntNS *os.File,
	tmpfsHelper *os.File,
) (wrapperChildFDPath string, inetChildFDPath string, restoreMntNsChildFD string, tmpfsHelperChildFD string, totalExtraFiles int) {
	allFiles := make(map[string]*os.File, len(rpcInheritFiles)+7)
	for k, f := range rpcInheritFiles {
		if f != nil {
			allFiles[k] = f
		}
	}
	if pinned != nil && pinned.wrapper != nil && pinned.loader != nil && pinned.criuBin != nil {
		allFiles[extraFilesPinnedWrapperKey] = pinned.wrapper
		allFiles[extraFilesPinnedLoaderKey] = pinned.loader
		allFiles[extraFilesPinnedCriuBinKey] = pinned.criuBin
	}
	if confMemfd != nil {
		allFiles[extraFilesCriuConfKey] = confMemfd
	}
	if inetRemapMemfd != nil {
		allFiles[extraFilesInetRemapKey] = inetRemapMemfd
	}
	if stagingMntNS != nil {
		allFiles[extraFilesRestoreMntNsKey] = stagingMntNS
	}
	if tmpfsHelper != nil {
		allFiles[extraFilesTmpfsHelperKey] = tmpfsHelper
	}

	keys := make([]string, 0, len(allFiles))
	for k := range allFiles {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	criuOpts.InheritFd = nil
	for i, k := range keys {
		f := allFiles[k]
		if c != nil {
			c.AddInheritFd(k, f)
		}
		childFD := int32(3 + i)
		childPath := fmt.Sprintf("/proc/self/fd/%d", childFD)
		if _, isRPC := rpcInheritFiles[k]; isRPC {
			criuOpts.InheritFd = append(criuOpts.InheritFd, &criurpc.InheritFd{
				Key: proto.String(k),
				Fd:  proto.Int32(childFD),
			})
		}
		switch k {
		case extraFilesPinnedWrapperKey:
			wrapperChildFDPath = childPath
		case extraFilesCriuConfKey:
			criuOpts.ConfigFile = proto.String(childPath)
		case extraFilesInetRemapKey:
			inetChildFDPath = childPath
		case extraFilesRestoreMntNsKey:
			restoreMntNsChildFD = strconv.Itoa(int(childFD))
		case extraFilesTmpfsHelperKey:
			tmpfsHelperChildFD = strconv.Itoa(int(childFD))
		}
	}
	return wrapperChildFDPath, inetChildFDPath, restoreMntNsChildFD, tmpfsHelperChildFD, len(keys)
}

func mirrorRestoreLogOnFailure(effectiveWorkDir, configuredWorkDir string, stagingMntNS *os.File) {
	if effectiveWorkDir == "" {
		return
	}
	logBytes, err := os.ReadFile(filepath.Join(effectiveWorkDir, RestoreLogFilename))
	if err != nil || len(logBytes) == 0 {
		return
	}
	if stagingMntNS != nil && configuredWorkDir != "" {
		done := make(chan struct{})
		go func() {
			defer close(done)
			runtime.LockOSThread()
			if unix.Unshare(unix.CLONE_FS) != nil {
				return
			}
			if unix.Setns(int(stagingMntNS.Fd()), unix.CLONE_NEWNS) != nil {
				return
			}
			rootFD, rErr := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
			if rErr != nil {
				return
			}
			defer unix.Close(rootFD)
			relLog := strings.TrimPrefix(filepath.Join(filepath.Clean(configuredWorkDir), RestoreLogFilename), "/")
			if relLog == "" || strings.HasPrefix(relLog, "..") {
				return
			}
			logFD, lErr := unix.Openat2(rootFD, relLog, &unix.OpenHow{
				Flags:   unix.O_WRONLY | unix.O_CREAT | unix.O_TRUNC | unix.O_CLOEXEC,
				Mode:    0o600,
				Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
			})
			if lErr != nil {
				return
			}
			lf := os.NewFile(uintptr(logFD), relLog)
			_, _ = lf.Write(logBytes)
			_ = lf.Close()
		}()
		<-done
	}
}

// restoreScratchDir is the local parent for per-restore rewritten CRIU image
// overlays (criu-restore-images-*) that must not live on the checkpoint PVC.
func restoreScratchDir(workDir string) (string, func(), error) {
	if workDir != "" {
		if err := os.MkdirAll(workDir, 0755); err != nil {
			return "", nil, fmt.Errorf("failed to create CRIU work directory: %w", err)
		}
		return workDir, func() {}, nil
	}
	dir, err := os.MkdirTemp("", restoreScratchTempDirPattern)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create CRIU restore scratch directory: %w", err)
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

// createRestoreCRIUConfMemfd creates a sealed read-only memfd carrying the CRIU
// config for a restore, for options that cannot be passed via RPC, without
// writing any file into container-writable /var/criu-work.
func createRestoreCRIUConfMemfd(settings *types.CRIUSettings, criuBundleDir string) (*os.File, error) {
	if settings == nil {
		return nil, fmt.Errorf("CRIU restore settings are nil")
	}
	conf := overrideLibDir(buildCRIUConf(settings), filepath.Join(criuBundleDir, "criu-plugins"))
	return createSealedConfigMemfd("criu-restore.conf", conf)
}

func checkAutoDedupFallbackHeadroom(imageDirPath, meminfoPath string, remountErr error) error {
	pageBytes, err := totalPageImagesBytes(imageDirPath)
	if err != nil {
		return fmt.Errorf("inspect pages-*.img size after auto-dedup remount failure (%v): %w", remountErr, err)
	}
	if pageBytes == 0 {
		return nil
	}
	memAvailableBytes, ok, err := readMemAvailableBytes(meminfoPath)
	if err != nil {
		return fmt.Errorf(
			"cannot continue CRIU restore without --auto-dedup after writable page-image remount failed (%w): failed to read %s: %v",
			remountErr,
			meminfoPath,
			err,
		)
	}
	if !ok {
		return fmt.Errorf(
			"cannot continue CRIU restore without --auto-dedup after writable page-image remount failed (%w): MemAvailable missing in %s",
			remountErr,
			meminfoPath,
		)
	}
	const maxSafetyMarginBytes = uint64(2) << 30 // 2 GiB cap
	safetyMarginBytes := min(pageBytes/4, maxSafetyMarginBytes)
	requiredBytes := pageBytes + safetyMarginBytes
	if memAvailableBytes < requiredBytes {
		return fmt.Errorf(
			"cannot continue CRIU restore without --auto-dedup after writable page-image remount failed (%w): MemAvailable (%d bytes) is below required headroom (%d bytes for %d bytes pages-*.img) and would risk host OOM",
			remountErr,
			memAvailableBytes,
			requiredBytes,
			pageBytes,
		)
	}
	return nil
}

func totalPageImagesBytes(imageDirPath string) (uint64, error) {
	entries, err := os.ReadDir(imageDirPath)
	if err != nil {
		return 0, err
	}
	var total uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "pages-") || !strings.HasSuffix(name, ".img") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return 0, err
		}
		if info.Mode().IsRegular() && info.Size() > 0 {
			total += uint64(info.Size())
		}
	}
	return total, nil
}

func readMemAvailableBytes(meminfoPath string) (uint64, bool, error) {
	raw, err := os.ReadFile(meminfoPath)
	if err != nil {
		return 0, false, err
	}
	for line := range strings.Lines(string(raw)) {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "MemAvailable:" {
			continue
		}
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, false, err
		}
		if len(fields) >= 3 && strings.EqualFold(fields[2], "b") {
			return val, true, nil
		}
		return val * 1024, true, nil
	}
	return 0, false, nil
}

// bundledCRIUPath returns the path to the criu binary inside bundleDir.
// BinaryPath in the checkpoint manifest refers to the agent filesystem and is
// unusable inside the placeholder namespace; criu must always come from the injected bundle.
func bundledCRIUPath(bundleDir string) (string, error) {
	path := filepath.Join(bundleDir, "criu")
	if _, err := os.Stat(path); err != nil {
		return "", fmt.Errorf("criu binary not found in injected bundle at %s: %w", path, err)
	}
	return path, nil
}

func overrideLibDir(conf, libDir string) string {
	lines := strings.Split(conf, "\n")
	replaced := false
	for i, line := range lines {
		if isLibDirLine(line) {
			lines[i] = "libdir " + libDir
			replaced = true
		}
	}
	if !replaced {
		lines = append(lines, "libdir "+libDir)
	}
	return strings.Join(lines, "\n")
}

func isLibDirLine(line string) bool {
	// CRIU's config parser (criu/config.c) accepts both space and tab as the
	// key/value separator, so match both to avoid a duplicate libdir directive.
	trimmed := strings.TrimSpace(line)
	return strings.HasPrefix(trimmed, "libdir ") || strings.HasPrefix(trimmed, "libdir\t")
}

func closeFiles(files []*os.File) {
	for _, file := range files {
		if file != nil {
			file.Close()
		}
	}
}

type restoreNotify struct {
	criulib.NoNotify
	restoredPID int32
	preRestore  func() error
	log         logr.Logger
}

// PreRestore runs after CRIU detected the kernel's features and checked its
// options, and before it creates any process or mount.
func (n *restoreNotify) PreRestore() error {
	n.log.V(1).Info("CRIU pre-restore")
	if n.preRestore != nil {
		return n.preRestore()
	}
	return nil
}

func (n *restoreNotify) PostRestore(pid int32) error {
	n.restoredPID = pid
	n.log.Info("CRIU post-restore: process restored", "pid", pid)
	return nil
}
