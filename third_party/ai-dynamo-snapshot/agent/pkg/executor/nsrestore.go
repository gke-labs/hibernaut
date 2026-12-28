// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/moby/sys/mountinfo"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

type devInoPair struct {
	dev uint64
	ino uint64
}

var hostLibCUDAPath = "/usr/local/nvidia/lib64/libcuda.so.1"

func formatDevIno(p devInoPair) string {
	return fmt.Sprintf("%d:%d", p.dev, p.ino)
}

func parseExpectedDevIno(raw string) (devInoPair, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return devInoPair{}, fmt.Errorf("empty <dev>:<ino> value")
	}
	devStr, inoStr, ok := strings.Cut(trimmed, ":")
	if !ok || devStr == "" || inoStr == "" {
		return devInoPair{}, fmt.Errorf("malformed <dev>:<ino> value %q", raw)
	}
	dev, err := strconv.ParseUint(devStr, 10, 64)
	if err != nil {
		return devInoPair{}, fmt.Errorf("invalid dev in %q: %w", raw, err)
	}
	ino, err := strconv.ParseUint(inoStr, 10, 64)
	if err != nil || ino == 0 {
		return devInoPair{}, fmt.Errorf("invalid ino in %q", raw)
	}
	return devInoPair{dev: dev, ino: ino}, nil
}

func statDevIno(path string) (devInoPair, error) {
	info, err := os.Stat(path)
	if err != nil {
		return devInoPair{}, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return devInoPair{}, fmt.Errorf("missing syscall.Stat_t for %s", path)
	}
	return devInoPair{dev: uint64(st.Dev), ino: st.Ino}, nil
}

func statRegularDevIno(path string) (devInoPair, error) {
	info, err := os.Stat(path)
	if err != nil {
		return devInoPair{}, err
	}
	if !info.Mode().IsRegular() {
		return devInoPair{}, fmt.Errorf("%s is not a regular file (mode=%s)", path, info.Mode())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return devInoPair{}, fmt.Errorf("missing syscall.Stat_t for %s", path)
	}
	return devInoPair{dev: uint64(st.Dev), ino: st.Ino}, nil
}

func captureTrustedRestoreHelperMounts(bundleDir string, includeCUDA bool, expectedLibCUDADevIno string) (map[string]devInoPair, error) {
	cleanBundle := filepath.Clean(bundleDir)
	paths := []string{
		filepath.Dir(cleanBundle),
		cleanBundle,
		filepath.Join(cleanBundle, "libc", nsmount.BundleLoader),
		filepath.Join(cleanBundle, nsmount.BundleLibDir),
		filepath.Join(cleanBundle, "criu-plugins"),
		filepath.Join(cleanBundle, "criu-plugins", "snapshot_inet_remap.so"),
	}
	recorded := make(map[string]devInoPair, len(paths)+1)
	for _, p := range paths {
		pair, err := statDevIno(p)
		if err != nil {
			return nil, fmt.Errorf("stat trusted restore helper dependency %s before CRIU restore: %w", p, err)
		}
		recorded[p] = pair
	}
	if includeCUDA {
		wantCUDA, err := parseExpectedDevIno(expectedLibCUDADevIno)
		if err != nil {
			return nil, fmt.Errorf("missing or invalid --expected-libcuda-dev-ino for CUDA restore: %w", err)
		}
		gotCUDA, err := statRegularDevIno(hostLibCUDAPath)
		if err != nil {
			return nil, fmt.Errorf("stat trusted CUDA driver library %s before CRIU restore: %w", hostLibCUDAPath, err)
		}
		if gotCUDA != wantCUDA {
			return nil, fmt.Errorf(
				"trusted CUDA driver library %s (dev=%d, ino=%d) does not match expected host provenance (%d, %d)",
				hostLibCUDAPath, gotCUDA.dev, gotCUDA.ino, wantCUDA.dev, wantCUDA.ino,
			)
		}
		recorded[hostLibCUDAPath] = wantCUDA
	}
	return recorded, nil
}

func isDirFDMountRoot(parentFD, dirFD int) (bool, error) {
	var stxDir unix.Statx_t
	if err := unix.Statx(
		dirFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&stxDir,
	); err != nil {
		return false, err
	}
	if stxDir.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		return stxDir.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0, nil
	}
	var stxParent unix.Statx_t
	if err := unix.Statx(
		parentFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&stxParent,
	); err != nil {
		return false, err
	}
	if stxDir.Mask&unix.STATX_MNT_ID != 0 && stxParent.Mask&unix.STATX_MNT_ID != 0 {
		return stxDir.Mnt_id != stxParent.Mnt_id, nil
	}
	return stxDir.Dev_major != stxParent.Dev_major || stxDir.Dev_minor != stxParent.Dev_minor, nil
}

func verifyMountRootInRoot(rootDir, relDir string, allowENOENT bool) error {
	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open root %s for mount-root verification: %w", rootDir, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open root fd %s for mount-root verification: %w", rootDir, err)
	}
	defer rootFile.Close()
	rootFD := int(rootFile.Fd())

	cleanRel := strings.TrimPrefix(filepath.Clean("/"+relDir), "/")
	parentFD := rootFD
	if parentRel := path.Dir(cleanRel); parentRel != "." && parentRel != "" {
		pfd, pErr := unix.Openat2(rootFD, parentRel, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if pErr != nil {
			return fmt.Errorf("resolve parent %s inside %s: %w", parentRel, rootDir, pErr)
		}
		defer unix.Close(pfd)
		parentFD = pfd
	}

	dirFD, openErr := unix.Openat2(rootFD, cleanRel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: strictResolve,
	})
	if openErr != nil {
		if allowENOENT && errors.Is(openErr, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("resolve %s inside %s for mount-root verification: %w", cleanRel, rootDir, openErr)
	}
	defer unix.Close(dirFD)

	isRoot, err := isDirFDMountRoot(parentFD, dirFD)
	if err != nil {
		return fmt.Errorf("statx %s inside %s: %w", cleanRel, rootDir, err)
	}
	if !isRoot {
		return fmt.Errorf("%s inside %s is not an active mount root", cleanRel, rootDir)
	}
	return nil
}

func statStrictDevInoInRoot(rootDir, absOrRelPath string) (devInoPair, error) {
	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return devInoPair{}, err
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return devInoPair{}, err
	}
	defer rootFile.Close()
	rel := strings.TrimPrefix(filepath.Clean(absOrRelPath), "/")
	if rel == "" {
		rel = "."
	}
	fd, err := unix.Openat2(int(rootFile.Fd()), rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Resolve: strictResolve,
	})
	if err != nil {
		return devInoPair{}, err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return devInoPair{}, err
	}
	return devInoPair{dev: uint64(st.Dev), ino: st.Ino}, nil
}

func verifyTrustedRestoreHelperMounts(recorded map[string]devInoPair) error {
	_, enforceContainerMountRoots := recorded[nsmount.SnapshotBinDst]
	for p, want := range recorded {
		var (
			got devInoPair
			err error
		)
		if p == hostLibCUDAPath {
			got, err = statRegularDevIno(p)
		} else if enforceContainerMountRoots {
			got, err = statStrictDevInoInRoot("/", p)
		} else {
			got, err = statDevIno(p)
		}
		if err != nil {
			return fmt.Errorf("re-stat trusted restore helper dependency %s after CRIU restore: %w", p, err)
		}
		if got != want {
			return fmt.Errorf("trusted restore helper dependency %s changed (dev, ino) across CRIU restore: got (%d, %d), want (%d, %d)", p, got.dev, got.ino, want.dev, want.ino)
		}
	}
	if enforceContainerMountRoots {
		if err := verifyMountRootInRoot("/", "tmp", false); err != nil {
			return fmt.Errorf("verify /tmp mount-root lock across CRIU restore: %w", err)
		}
		if err := verifyMountRootInRoot("/", strings.TrimPrefix(nsmount.SnapshotBinDst, "/"), false); err != nil {
			return fmt.Errorf("verify %s mount-root across CRIU restore: %w", nsmount.SnapshotBinDst, err)
		}
		if err := verifyMountRootInRoot("/", "etc", true); err != nil {
			return fmt.Errorf("verify /etc mount-root lock across CRIU restore: %w", err)
		}
	}
	return nil
}

var loaderConfigRelPaths = []string{
	"etc/ld.so.preload",
	"etc/ld.so.cache",
}

// PostCRIUSecurityFailureMarker tags any post-CRIU /proc/sys teardown, /proc
// alignment, or loader-mask verification failure so the host agent can enforce
// its host-side container-scoped cgroup.kill backstop even across JSON IPC.
const PostCRIUSecurityFailureMarker = "post-CRIU security cleanup failed"

// IsPostCRIUSecurityFailure reports whether err represents a post-CRIU cleanup
// or security invariant failure after restored tasks were created.
func IsPostCRIUSecurityFailure(err error) bool {
	if err == nil {
		return false
	}
	var rcErr *RestoreCleanupError
	if errors.As(err, &rcErr) {
		return true
	}
	return strings.Contains(err.Error(), PostCRIUSecurityFailureMarker)
}

var openLoaderConfigMountInfoFunc = func() (io.ReadCloser, error) {
	return os.Open("/proc/self/mountinfo")
}

func isSeparateEtcOrLoaderMountPoint(relMP string) bool {
	clean := filepath.Clean("/" + strings.TrimPrefix(relMP, "/"))
	switch clean {
	case "/etc", "/etc/ld.so.preload", "/etc/ld.so.cache", "/etc/ld.so.conf", "/etc/ld.so.conf.d":
		return true
	default:
		return strings.HasPrefix(clean, "/etc/ld.so.") || strings.HasPrefix(clean, "/etc/ld.so.conf.d/")
	}
}

func verifySafeReadOnlyRootOnLoaderEROFS(rootDir string, selfMaskedMountPoints map[string]bool) error {
	r, err := openLoaderConfigMountInfoFunc()
	if err != nil {
		return fmt.Errorf("open mountinfo after loader-config EROFS: %w", err)
	}
	infos, parseErr := mountinfo.GetMountsFromReader(r, nil)
	_ = r.Close()
	if parseErr != nil {
		return fmt.Errorf("parse mountinfo after loader-config EROFS: %w", parseErr)
	}

	cleanRoot := filepath.Clean(strings.TrimSpace(rootDir))
	if cleanRoot == "" || cleanRoot == "." {
		cleanRoot = "/"
	}

	var rootMount *mountinfo.Info
	bestLen := -1
	for _, info := range infos {
		if info == nil || strings.TrimSpace(info.Mountpoint) == "" {
			continue
		}
		mp := filepath.Clean(info.Mountpoint)
		if !isCoveringMountPoint(mp, cleanRoot) {
			continue
		}
		l := len(mp)
		if mp == "/" {
			l = 0
		}
		if l >= bestLen {
			rootMount = info
			bestLen = l
		}
	}
	if rootMount == nil {
		return fmt.Errorf("no covering root mount for %q in mountinfo", cleanRoot)
	}
	if !isMountInfoReadOnly(rootMount) {
		return fmt.Errorf("root mount %q covering %q is writable (options=%q)", rootMount.Mountpoint, cleanRoot, rootMount.Options)
	}

	for _, info := range infos {
		if info == nil || strings.TrimSpace(info.Mountpoint) == "" {
			continue
		}
		mp := filepath.Clean(info.Mountpoint)
		var relMP string
		if cleanRoot == "/" {
			if mp == "/" {
				continue
			}
			relMP = mp
		} else {
			if mp == cleanRoot || !strings.HasPrefix(mp, cleanRoot+"/") {
				continue
			}
			relMP = "/" + strings.TrimPrefix(mp, cleanRoot+"/")
		}
		if selfMaskedMountPoints[mp] || selfMaskedMountPoints[relMP] {
			continue
		}
		if isSeparateEtcOrLoaderMountPoint(relMP) {
			return fmt.Errorf("separate mount %q detected under %q in mountinfo", relMP, cleanRoot)
		}
	}
	return nil
}

func statZeroByteEmptyPreload(emptyPreloadPath string) (devInoPair, bool, error) {
	if strings.TrimSpace(emptyPreloadPath) == "" {
		return devInoPair{}, false, nil
	}
	info, err := os.Stat(emptyPreloadPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return devInoPair{}, false, nil
		}
		return devInoPair{}, false, err
	}
	if !info.Mode().IsRegular() || info.Size() != 0 {
		return devInoPair{}, false, fmt.Errorf("empty-preload sentinel %s must be a 0-byte regular file (mode=%s size=%d)", emptyPreloadPath, info.Mode(), info.Size())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return devInoPair{}, false, fmt.Errorf("missing syscall.Stat_t for %s", emptyPreloadPath)
	}
	return devInoPair{dev: uint64(st.Dev), ino: st.Ino}, true, nil
}

func remountReadOnlyBind(targetPath string) error {
	var sfs unix.Statfs_t
	if err := unix.Statfs(targetPath, &sfs); err != nil {
		return err
	}
	const preserveMask = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC | unix.MS_NOATIME | unix.MS_NODIRATIME | unix.MS_RELATIME
	preserve := uintptr(sfs.Flags) & preserveMask
	return unix.Mount("", targetPath, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|preserve, "")
}

// verifyLoaderConfigFilesMaskedInRoot verifies via RESOLVE_IN_ROOT that etc is
// a locked mount root (when present) and neither etc/ld.so.preload nor
// etc/ld.so.cache inside rootDir resolves to workload-controlled bytes: opening
// each path must either fail with ENOENT or resolve to the 0-byte emptyPreloadPath inode.
func verifyLoaderConfigFilesMaskedInRoot(rootDir, emptyPreloadPath string) error {
	emptyPair, hasEmpty, err := statZeroByteEmptyPreload(emptyPreloadPath)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open root %s for loader-config verification: %w", rootDir, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open root fd %s for loader-config verification: %w", rootDir, err)
	}
	defer rootFile.Close()
	rootFD := int(rootFile.Fd())

	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	etcFD, etcErr := unix.Openat2(rootFD, "etc", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: strictResolve,
	})
	if etcErr != nil {
		if errors.Is(etcErr, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("resolve etc inside %s for loader-config verification: %w", rootDir, etcErr)
	}
	etcIsMountRoot, mrErr := isDirFDMountRoot(rootFD, etcFD)
	_ = unix.Close(etcFD)

	for _, relPath := range loaderConfigRelPaths {
		fd, openErr := unix.Openat2(rootFD, relPath, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if openErr != nil {
			if errors.Is(openErr, unix.ENOENT) {
				continue
			}
			return fmt.Errorf("loader config %s failed fail-closed verification open: %w", relPath, openErr)
		}
		var st unix.Stat_t
		fstatErr := unix.Fstat(fd, &st)
		_ = unix.Close(fd)
		if fstatErr != nil {
			return fmt.Errorf("fstat masked loader config %s: %w", relPath, fstatErr)
		}
		if !hasEmpty {
			return fmt.Errorf("loader config %s remains readable without a verified empty-preload bind mount", relPath)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Size != 0 || uint64(st.Dev) != emptyPair.dev || st.Ino != emptyPair.ino {
			return fmt.Errorf(
				"loader config %s failed fail-closed mask verification: got (dev=%d ino=%d size=%d mode=%#o), want empty-preload (dev=%d ino=%d size=0)",
				relPath, uint64(st.Dev), st.Ino, st.Size, st.Mode, emptyPair.dev, emptyPair.ino,
			)
		}
	}
	if mrErr != nil {
		return fmt.Errorf("statx etc inside %s for mount-root verification: %w", rootDir, mrErr)
	}
	if !etcIsMountRoot {
		return fmt.Errorf("etc inside %s is not an active mount root", rootDir)
	}
	return nil
}

// Loader-config sentinel teardown seams, overridden in tests to observe the sentinel
// through an independent descriptor at each teardown step.
var (
	unmountLoaderMaskFunc    = unix.Unmount
	unlinkLoaderSentinelFunc = unix.Unlinkat
)

// discardCreatedLoaderSentinel removes a 0400 loader-config sentinel created by
// maskLoaderConfigFilesInRoot in a fixed order: truncate it to 0 bytes through the
// still-open O_WRONLY creation descriptor, unmount the empty-preload mask at mountPoint
// (when non-empty), unlink the sentinel from dirFD, then close the creation descriptor.
// Container root (CAP_DAC_OVERRIDE) can write-open the sentinel between its creation and
// the bind mount; truncating before the mask comes off guarantees such bytes are gone
// before the sentinel is reachable by path again. The descriptor is always closed, and
// the sentinel stays in place only when its mask cannot be removed.
func discardCreatedLoaderSentinel(sentinelFD, dirFD int, baseName, mountPoint, relPath string) error {
	defer unix.Close(sentinelFD)
	var errs error
	if err := unix.Ftruncate(sentinelFD, 0); err != nil {
		errs = fmt.Errorf("truncate created loader-config sentinel %s: %w", relPath, err)
	}
	if mountPoint != "" {
		if err := unmountLoaderMaskFunc(mountPoint, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil {
			return errors.Join(errs, fmt.Errorf("unmount empty-preload mask on %s (%s): %w", relPath, mountPoint, err))
		}
	}
	if err := unlinkLoaderSentinelFunc(dirFD, baseName, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		errs = errors.Join(errs, fmt.Errorf("unlink created loader-config sentinel %s: %w", relPath, err))
	}
	return errs
}

// maskLoaderConfigFilesInRoot locks etc as a private mount root (creating etc
// if missing on writable rootfs) and masks both etc/ld.so.preload and
// etc/ld.so.cache inside rootDir using os.OpenRoot +
// openat2(RESOLVE_IN_ROOT|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS).
// Missing files on writable mounts get a 0400 empty sentinel file created first,
// and every loader config target is bind-mounted read-only with emptyPreloadPath
// (0 bytes) so kernel d_mountpoint blocks concurrent unlink/rename of both /etc
// and /etc/ld.so.* with EBUSY, followed by immediate fail-closed verification.
// A created sentinel keeps its O_WRONLY creation descriptor open until unmask (or
// unwind), which truncates it to 0 bytes before unmounting the mask and unlinking it.
func maskLoaderConfigFilesInRoot(rootDir, emptyPreloadPath string, log logr.Logger) (unmask func() error, retErr error) {
	_, hasEmpty, err := statZeroByteEmptyPreload(emptyPreloadPath)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return nil, fmt.Errorf("open root %s for loader-config masking: %w", rootDir, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return nil, fmt.Errorf("open root fd %s for loader-config masking: %w", rootDir, err)
	}
	defer rootFile.Close()
	rootFD := int(rootFile.Fd())

	var undoSteps []func() error
	runUndo := func() error {
		var undoErr error
		for i := len(undoSteps) - 1; i >= 0; i-- {
			undoErr = errors.Join(undoErr, undoSteps[i]())
		}
		undoSteps = nil
		return undoErr
	}
	defer func() {
		if retErr != nil {
			_ = runUndo()
		}
	}()

	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	selfMaskedMountPoints := make(map[string]bool, len(loaderConfigRelPaths)*2+2)

	strictDirHow := &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: strictResolve,
	}
	initEtcFD, etcOpenErr := unix.Openat2(rootFD, "etc", strictDirHow)
	if etcOpenErr != nil {
		if !errors.Is(etcOpenErr, unix.ENOENT) {
			return nil, fmt.Errorf("resolve etc inside %s: %w", rootDir, etcOpenErr)
		}
		if mkErr := unix.Mkdirat(rootFD, "etc", 0o755); mkErr != nil {
			if errors.Is(mkErr, unix.EROFS) {
				if mErr := verifySafeReadOnlyRootOnLoaderEROFS(rootDir, selfMaskedMountPoints); mErr != nil {
					return nil, fmt.Errorf("refuse unmasked missing etc on EROFS: %w", mErr)
				}
				return func() error { return nil }, nil
			}
			return nil, fmt.Errorf("mkdirat etc inside %s: %w", rootDir, mkErr)
		}
		reopenedEtcFD, reErr := unix.Openat2(rootFD, "etc", strictDirHow)
		if reErr != nil {
			_ = unix.Unlinkat(rootFD, "etc", unix.AT_REMOVEDIR)
			return nil, fmt.Errorf("re-open created etc inside %s: %w", rootDir, reErr)
		}
		dupRootFD, dupErr := unix.Dup(rootFD)
		if dupErr != nil {
			_ = unix.Close(reopenedEtcFD)
			_ = unix.Unlinkat(rootFD, "etc", unix.AT_REMOVEDIR)
			return nil, fmt.Errorf("dup root fd for created etc cleanup: %w", dupErr)
		}
		unix.CloseOnExec(dupRootFD)
		undoSteps = append(undoSteps, func() error {
			defer unix.Close(dupRootFD)
			if uErr := unix.Unlinkat(dupRootFD, "etc", unix.AT_REMOVEDIR); uErr != nil &&
				!errors.Is(uErr, unix.ENOENT) &&
				!errors.Is(uErr, unix.ENOTEMPTY) &&
				!errors.Is(uErr, unix.EEXIST) &&
				!errors.Is(uErr, unix.EBUSY) &&
				!errors.Is(uErr, unix.EROFS) {
				return fmt.Errorf("rmdir created etc inside %s: %w", rootDir, uErr)
			}
			return nil
		})
		initEtcFD = reopenedEtcFD
	}

	alreadyMountRoot, mrErr := isDirFDMountRoot(rootFD, initEtcFD)
	if mrErr != nil {
		_ = unix.Close(initEtcFD)
		return nil, fmt.Errorf("statx etc inside %s: %w", rootDir, mrErr)
	}
	if !alreadyMountRoot {
		var origEtcStat unix.Stat_t
		if stErr := unix.Fstat(initEtcFD, &origEtcStat); stErr != nil {
			_ = unix.Close(initEtcFD)
			return nil, fmt.Errorf("fstat etc before self-bind lock inside %s: %w", rootDir, stErr)
		}
		etcFDPath := fmt.Sprintf("/proc/self/fd/%d", initEtcFD)
		etcMountPointPath, rlErr := os.Readlink(etcFDPath)
		if rlErr != nil {
			_ = unix.Close(initEtcFD)
			return nil, fmt.Errorf("resolve canonical mount target for etc inside %s: %w", rootDir, rlErr)
		}
		bindErr := unix.Mount(etcFDPath, etcFDPath, "", unix.MS_BIND|unix.MS_REC, "")
		_ = unix.Close(initEtcFD)
		if bindErr != nil {
			return nil, fmt.Errorf("self-bind lock etc inside %s: %w", rootDir, bindErr)
		}

		lockedEtcFD, lockOpenErr := unix.Openat2(rootFD, "etc", strictDirHow)
		if lockOpenErr != nil {
			_ = unix.Unmount(etcMountPointPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			return nil, fmt.Errorf("re-open self-bound etc inside %s: %w", rootDir, lockOpenErr)
		}
		var lockedEtcStat unix.Stat_t
		lockedIsRoot, lockedMRErr := isDirFDMountRoot(rootFD, lockedEtcFD)
		fstatErr := unix.Fstat(lockedEtcFD, &lockedEtcStat)
		if lockedMRErr != nil || !lockedIsRoot || fstatErr != nil ||
			lockedEtcStat.Dev != origEtcStat.Dev || lockedEtcStat.Ino != origEtcStat.Ino {
			_ = unix.Close(lockedEtcFD)
			_ = unix.Unmount(etcMountPointPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			if lockedMRErr != nil {
				return nil, fmt.Errorf("verify self-bound etc mount root inside %s: %w", rootDir, lockedMRErr)
			}
			return nil, fmt.Errorf("concurrent etc rename detected during self-bind lock inside %s", rootDir)
		}

		newEtcFDPath := fmt.Sprintf("/proc/self/fd/%d", lockedEtcFD)
		privErr := unix.Mount("", newEtcFDPath, "", unix.MS_REC|unix.MS_PRIVATE, "")
		_ = unix.Close(lockedEtcFD)
		if privErr != nil {
			_ = unix.Unmount(etcMountPointPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			return nil, fmt.Errorf("mark self-bound etc MS_PRIVATE inside %s: %w", rootDir, privErr)
		}

		cleanEtcMP := filepath.Clean(etcMountPointPath)
		selfMaskedMountPoints[cleanEtcMP] = true
		selfMaskedMountPoints["/etc"] = true
		undoSteps = append(undoSteps, func() error {
			if uErr := unix.Unmount(etcMountPointPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); uErr != nil &&
				!errors.Is(uErr, unix.EINVAL) && !errors.Is(uErr, unix.ENOENT) {
				return fmt.Errorf("unmount etc self-bind lock (%s): %w", etcMountPointPath, uErr)
			}
			return nil
		})
	} else {
		_ = unix.Close(initEtcFD)
	}

	for _, relPath := range loaderConfigRelPaths {
		dirRel := path.Dir(relPath)
		baseName := path.Base(relPath)

		etcFD, dErr := unix.Openat2(rootFD, dirRel, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if dErr != nil {
			if errors.Is(dErr, unix.ENOENT) {
				continue
			}
			return nil, fmt.Errorf("resolve %s inside %s: %w", dirRel, rootDir, dErr)
		}
		etcFile := os.NewFile(uintptr(etcFD), dirRel)

		// sentinelFD is the O_WRONLY creation descriptor of a 0400 sentinel created below
		// for a missing loader config (-1 when the loader config already existed). It stays
		// open until the sentinel is discarded so the sentinel can be truncated to 0 bytes
		// before its empty-preload mask is removed and it is unlinked.
		sentinelFD := -1
		// abandon unwinds this iteration on an error path: it discards a created sentinel
		// (truncate, unmount mountPoint when non-empty, unlink, close) or removes the mask
		// from a pre-existing loader config, and closes etcFile.
		abandon := func(mountPoint string) {
			if sentinelFD >= 0 {
				_ = discardCreatedLoaderSentinel(sentinelFD, int(etcFile.Fd()), baseName, mountPoint, relPath)
				sentinelFD = -1
			} else if mountPoint != "" {
				_ = unix.Unmount(mountPoint, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			}
			_ = etcFile.Close()
		}

		targetFD, oErr := unix.Openat2(rootFD, relPath, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if oErr != nil {
			if !errors.Is(oErr, unix.ENOENT) {
				_ = etcFile.Close()
				return nil, fmt.Errorf("open %s for read-only empty-preload bind mask: %w", relPath, oErr)
			}
			createFD, cErr := unix.Openat2(rootFD, relPath, &unix.OpenHow{
				Flags:   unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_CLOEXEC,
				Mode:    0o400,
				Resolve: strictResolve,
			})
			if cErr != nil {
				_ = etcFile.Close()
				if errors.Is(cErr, unix.EROFS) {
					if mErr := verifySafeReadOnlyRootOnLoaderEROFS(rootDir, selfMaskedMountPoints); mErr != nil {
						return nil, fmt.Errorf("refuse unmasked loader-config %s on EROFS: %w", relPath, mErr)
					}
					continue
				}
				return nil, fmt.Errorf("create 0400 loader-config sentinel %s: %w", relPath, cErr)
			}
			// Container root (CAP_DAC_OVERRIDE) can write-open the sentinel in the
			// create-to-bind window, so keep this descriptor to truncate it before removal.
			sentinelFD = createFD

			targetFD, oErr = unix.Openat2(rootFD, relPath, &unix.OpenHow{
				Flags:   unix.O_PATH | unix.O_CLOEXEC,
				Resolve: strictResolve,
			})
			if oErr != nil {
				abandon("")
				return nil, fmt.Errorf("re-open created sentinel %s for bind mask: %w", relPath, oErr)
			}
		}

		var st unix.Stat_t
		if stErr := unix.Fstat(targetFD, &st); stErr != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
			_ = unix.Close(targetFD)
			abandon("")
			if stErr != nil {
				return nil, fmt.Errorf("fstat %s for bind mask: %w", relPath, stErr)
			}
			return nil, fmt.Errorf("refusing to bind-mask non-regular loader config %s (mode=%#o)", relPath, st.Mode)
		}

		if !hasEmpty {
			_ = unix.Close(targetFD)
			abandon("")
			return nil, fmt.Errorf("cannot bind-mask %s: verified 0-byte empty-preload sentinel missing at %q", relPath, emptyPreloadPath)
		}
		fdPath := fmt.Sprintf("/proc/self/fd/%d", targetFD)
		mountPointPath, rlErr := os.Readlink(fdPath)
		if rlErr != nil {
			_ = unix.Close(targetFD)
			abandon("")
			return nil, fmt.Errorf("resolve canonical mount target for %s: %w", relPath, rlErr)
		}
		mErr := unix.Mount(emptyPreloadPath, fdPath, "", unix.MS_BIND, "")
		_ = unix.Close(targetFD)
		if mErr != nil {
			abandon("")
			return nil, fmt.Errorf("bind-mount empty-preload over %s: %w", relPath, mErr)
		}

		roFD, roOpenErr := unix.Openat2(rootFD, relPath, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_CLOEXEC,
			Resolve: strictResolve,
		})
		if roOpenErr != nil {
			abandon(mountPointPath)
			return nil, fmt.Errorf("re-open bind-masked %s for MS_RDONLY remount: %w", relPath, roOpenErr)
		}
		remountErr := remountReadOnlyBind(fmt.Sprintf("/proc/self/fd/%d", roFD))
		_ = unix.Close(roFD)
		if remountErr != nil {
			abandon(mountPointPath)
			return nil, fmt.Errorf("remount bind-masked %s read-only: %w", relPath, remountErr)
		}

		mp := mountPointPath
		rPath := relPath
		selfMaskedMountPoints[filepath.Clean(mp)] = true
		selfMaskedMountPoints["/"+strings.TrimPrefix(rPath, "/")] = true
		createdSentinel := sentinelFD >= 0
		if createdSentinel {
			createdFD, sentinelDir, bName := sentinelFD, etcFile, baseName
			undoSteps = append(undoSteps, func() error {
				defer sentinelDir.Close()
				return discardCreatedLoaderSentinel(createdFD, int(sentinelDir.Fd()), bName, mp, rPath)
			})
		} else {
			_ = etcFile.Close()
			undoSteps = append(undoSteps, func() error {
				if err := unix.Unmount(mp, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil {
					return fmt.Errorf("unmount empty-preload mask on %s (%s): %w", rPath, mp, err)
				}
				return nil
			})
		}
		log.V(1).Info("Masked container loader config via read-only empty-preload bind mount",
			"path", relPath,
			"mountpoint", mountPointPath,
			"created_sentinel", createdSentinel,
		)
	}

	if err := verifyLoaderConfigFilesMaskedInRoot(rootDir, emptyPreloadPath); err != nil {
		return nil, err
	}

	var once sync.Once
	var finalErr error
	return func() error {
		once.Do(func() {
			finalErr = runUndo()
		})
		return finalErr
	}, nil
}

// RestoreOptions holds configuration for an in-namespace restore.
type RestoreOptions struct {
	CustomStorageExecution *pagebroker.CustomStorageExecution
	HostProc               *os.File // Host proc remains accessible after CRIU changes mounts.
	HostCgroup             *os.File // Host /sys/fs/cgroup directory FD for container-scoped cgroup.kill.
	HostCgroupDir          string
	StagingMntNS           *os.File // Unshared staging clone of target container mount namespace.
	PlaceholderMntNS       *os.File // Placeholder PID 1 mount namespace (MntNS_0) for post-restore /dev/shm and GPU sync.
	HostCUDAIPC            *HostCUDARestoreClient
	CheckpointPath         string
	CUDADeviceMap          string
	ExpectedLibCUDADevIno  string
	GPUMountAliases        map[string]string
	VerifiedEmptyDirMounts []types.VerifiedEmptyDirMount
	CgroupRoot             string
	LSMProfile             string
	TargetPodIP            string
	TargetPodIPs           []string
	// BundleDir is the path where the agent's binary bundle resides in this namespace.
	BundleDir string
	// AutoDedup enables CRIU --auto-dedup so tmpfs pages-*.img blocks are hole-punched as pages are restored.
	AutoDedup bool
	// DeferredResume keeps restored tasks in TASK_STOPPED instead of sending SIGCONT when restore finishes.
	DeferredResume bool
	// BeforeCUDARestore, when non-nil and the checkpoint includes CUDA state, runs
	// immediately after CRIU restore completes and before CUDA restore / CuInterpose
	// HtoD load begins, returning a release callback invoked once CUDA restore finishes.
	BeforeCUDARestore func(ctx context.Context) func()
}

const (
	cudaPhaseOpRestore    = "cuda_restore"
	cudaPhaseOpBeforeCUDA = "before_cuda"
	cudaPhaseOpRelease    = "release"
)

type cudaPhaseIPCRequest struct {
	Op                 string `json:"op"`
	RestoredPID        int    `json:"restored_pid,omitempty"`
	RestorePIDs        []int  `json:"restore_pids,omitempty"`
	StoppedSubtreePIDs []int  `json:"stopped_subtree_pids,omitempty"`
	UsesCoordinator    bool   `json:"uses_coordinator,omitempty"`
	OK                 bool   `json:"ok,omitempty"`
}

type cudaPhaseIPCResponse struct {
	OK             bool   `json:"ok"`
	Error          string `json:"error,omitempty"`
	CUDADurationNs int64  `json:"cuda_duration_ns,omitempty"`
}

// HostCUDARestoreRequest carries placeholder-PID-namespace process identifiers
// from nsrestore to hibernaut-agent so CUDA quiesce, restore, and unlock run
// inside hibernaut-agent's own read-only rootfs and mount namespace.
type HostCUDARestoreRequest struct {
	RestoredPID        int
	RestorePIDs        []int
	StoppedSubtreePIDs []int
	UsesCoordinator    bool
}

// HostCUDARestoreClient coordinates host-rootfs CUDA restore and phase hooks
// over an inherited bidirectional pipe pair between nsrestore and hibernaut-agent.
type HostCUDARestoreClient struct {
	mu     sync.Mutex
	notify *os.File
	ack    *os.File
	enc    *json.Encoder
	dec    *json.Decoder
}

// NewHostCUDARestoreClient wraps an inherited notify/ack pipe pair for host CUDA IPC.
func NewHostCUDARestoreClient(notifyFile, ackFile *os.File) *HostCUDARestoreClient {
	return &HostCUDARestoreClient{
		notify: notifyFile,
		ack:    ackFile,
		enc:    json.NewEncoder(notifyFile),
		dec:    json.NewDecoder(ackFile),
	}
}

func (c *HostCUDARestoreClient) sendReleaseAndAwaitAck(ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.enc.Encode(cudaPhaseIPCRequest{Op: cudaPhaseOpRelease, OK: ok}); err != nil {
		return
	}
	if c.ack == nil {
		return
	}
	if dlErr := c.ack.SetReadDeadline(time.Now().Add(5 * time.Second)); dlErr == nil {
		defer func() {
			_ = c.ack.SetReadDeadline(time.Time{})
		}()
		var ackResp cudaPhaseIPCResponse
		_ = c.dec.Decode(&ackResp)
		return
	}
	ackDone := make(chan struct{})
	go func() {
		defer close(ackDone)
		var ackResp cudaPhaseIPCResponse
		_ = c.dec.Decode(&ackResp)
	}()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ackDone:
	case <-timer.C:
	}
}

// BeforeCUDAOnHost triggers req.BeforeCUDARestore on hibernaut-agent for
// CustomStorage restores and returns an idempotent release callback.
func (c *HostCUDARestoreClient) BeforeCUDAOnHost(_ context.Context) (func(ok bool), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.enc.Encode(cudaPhaseIPCRequest{Op: cudaPhaseOpBeforeCUDA}); err != nil {
		return nil, fmt.Errorf("send host before_cuda IPC request: %w", err)
	}
	var resp cudaPhaseIPCResponse
	if err := c.dec.Decode(&resp); err != nil {
		return nil, fmt.Errorf("read host before_cuda IPC response: %w", err)
	}
	if !resp.OK {
		if resp.Error != "" {
			return nil, fmt.Errorf("host before_cuda hook failed: %s", resp.Error)
		}
		return nil, errors.New("host before_cuda hook failed")
	}
	var releaseOnce sync.Once
	return func(ok bool) {
		releaseOnce.Do(func() {
			c.sendReleaseAndAwaitAck(ok)
		})
	}, nil
}

// RestoreCUDAOnHost requests hibernaut-agent to run QuiesceRestoredProcessTreeForCuInterpose
// and RestoreAndUnlockProcessTree inside hibernaut-agent's own read-only rootfs
// and mount namespace while holding application threads in TASK_TRACED until
// the returned release callback is invoked.
func (c *HostCUDARestoreClient) RestoreCUDAOnHost(_ context.Context, req HostCUDARestoreRequest) (time.Duration, func(ok bool), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ipcReq := cudaPhaseIPCRequest{
		Op:                 cudaPhaseOpRestore,
		RestoredPID:        req.RestoredPID,
		RestorePIDs:        req.RestorePIDs,
		StoppedSubtreePIDs: req.StoppedSubtreePIDs,
		UsesCoordinator:    req.UsesCoordinator,
	}
	if err := c.enc.Encode(ipcReq); err != nil {
		return 0, nil, fmt.Errorf("send host CUDA restore IPC request: %w", err)
	}
	var resp cudaPhaseIPCResponse
	if err := c.dec.Decode(&resp); err != nil {
		return 0, nil, fmt.Errorf("read host CUDA restore IPC response: %w", err)
	}
	if !resp.OK {
		if resp.Error != "" {
			return 0, nil, errors.New(resp.Error)
		}
		return 0, nil, errors.New("host CUDA restore failed")
	}
	var releaseOnce sync.Once
	releaseFn := func(ok bool) {
		releaseOnce.Do(func() {
			c.sendReleaseAndAwaitAck(ok)
		})
	}
	return time.Duration(resp.CUDADurationNs), releaseFn, nil
}

type RestoreInNamespaceResult struct {
	RestoredPID            int           `json:"restoredPID"`
	CleanupError           *CleanupError `json:"cleanupError,omitempty"`
	OverlayCaptureDuration time.Duration `json:"overlayCaptureDuration"`
	CRIUPrepareDuration    time.Duration `json:"criuPrepareDuration"`
	CRIURestoreDuration    time.Duration `json:"criuRestoreDuration"`
	CUDARestoreDuration    time.Duration `json:"cudaRestoreDuration"`
	// Error is set, with every other field empty, when nsrestore exits non-zero.
	Error string `json:"error,omitempty"`
	// Incompatible preserves a structured *compat.IncompatibleError across the
	// nsrestore subprocess boundary so callers do not flatten it to a plain error.
	Incompatible *compat.IncompatibleError `json:"incompatible,omitempty"`
}

// CleanupError is the wire representation of a successful restore whose
// in-namespace cleanup did not fully complete.
type CleanupError struct {
	Action  string `json:"action"`
	Message string `json:"message"`
}

func (e *CleanupError) Error() string {
	return fmt.Sprintf("%s: %s", e.Action, e.Message)
}

// RestoreInNamespace performs a full restore from inside the target container's namespaces.
func RestoreInNamespace(ctx context.Context, opts RestoreOptions, log logr.Logger) (*RestoreInNamespaceResult, error) {
	log.Info("Starting nsrestore workflow",
		"checkpoint_path", opts.CheckpointPath,
		"has_cuda_map", opts.CUDADeviceMap != "",
		"cgroup_root", opts.CgroupRoot,
		"lsm_profile", opts.LSMProfile,
		"target_pod_ip_present", opts.TargetPodIP != "" || len(opts.TargetPodIPs) > 0,
	)
	m, err := types.ReadManifest(opts.CheckpointPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read manifest: %w", err)
	}
	if m.CUDA.CustomStorage && opts.CustomStorageExecution == nil {
		return nil, fmt.Errorf("CustomStorage checkpoint requires PageBroker execution")
	}
	if !m.CUDA.CustomStorage && opts.CustomStorageExecution != nil {
		return nil, fmt.Errorf("checkpoint does not use CustomStorage but PageBroker execution was supplied")
	}
	if opts.CustomStorageExecution != nil {
		if opts.CustomStorageExecution.SocketDirectory == nil || opts.CustomStorageExecution.Socket == nil || opts.HostProc == nil || opts.CustomStorageExecution.GPUContext == nil || opts.CustomStorageExecution.TransactionID == "" {
			return nil, fmt.Errorf("invalid PageBroker CustomStorage execution context")
		}
	}
	log.V(1).Info("Loaded checkpoint manifest",
		"ext_mounts", len(m.CRIUDump.ExtMnt),
		"criu_log_level", m.CRIUDump.CRIU.LogLevel,
		"manage_cgroups_mode", m.CRIUDump.CRIU.ManageCgroupsMode,
		"checkpoint_has_cuda", !m.CUDA.IsEmpty(),
	)
	cudaJobFile := ""
	if !m.CUDA.IsEmpty() && !m.CUDA.CustomStorage {
		cudaJobFile, err = cuda.JobFileFromCheckpoint(opts.CheckpointPath)
		if err != nil {
			return nil, err
		}
		if err := cuda.CheckJobFile(cudaJobFile, len(m.CUDA.SourceGPUUUIDs), m.CuInterpose.UsesCoordinator()); err != nil {
			return nil, err
		}
	}

	if err := criu.ConfigureInetRemapForIPs(m, opts.TargetPodIP, opts.TargetPodIPs, log); err != nil {
		return nil, err
	}
	defer func() {
		if err := criu.CleanupInetRemap(); err != nil {
			log.Error(err, "Failed to clean up CRIU INET remap file")
		}
	}()
	if m.LSMLabels != nil {
		if err := criu.CheckManifestLSMLabels(m.LSMLabels, opts.LSMProfile); err != nil {
			return nil, err
		}
	} else if err := criu.CheckRecordedLSMLabels(opts.CheckpointPath, opts.LSMProfile); err != nil {
		return nil, err
	}
	criuOpts, err := criu.BuildRestoreOpts(m, opts.CgroupRoot, opts.LSMProfile, log)
	if err != nil {
		return nil, err
	}
	if opts.AutoDedup {
		v := true
		criuOpts.AutoDedup = &v
	}

	executeTimings, restoredPID, cleanupErr, err := executeRestore(ctx, criuOpts, m, opts, cudaJobFile, log)
	if err != nil {
		return nil, err
	}

	result := &RestoreInNamespaceResult{
		RestoredPID:            restoredPID,
		OverlayCaptureDuration: executeTimings.overlayCaptureDuration,
		CRIUPrepareDuration:    executeTimings.criuPrepareDuration,
		CRIURestoreDuration:    executeTimings.criuRestoreDuration,
		CUDARestoreDuration:    executeTimings.cudaRestoreDuration,
	}
	if cleanupErr != nil {
		result.CleanupError = &CleanupError{
			Action:  "clean CRIU restore resources",
			Message: cleanupErr.Error(),
		}
	}
	return result, nil
}

type nsrestorePhaseTimings struct {
	overlayCaptureDuration time.Duration
	criuPrepareDuration    time.Duration
	criuRestoreDuration    time.Duration
	cudaRestoreDuration    time.Duration
}

var killRestoredPIDFunc = func(pid int) {
	if pid <= 1 || pid == os.Getpid() || pid == os.Getppid() {
		return
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
}

var (
	nsRestoreRootDir                  = "/"
	runInMountNamespaceFunc           = runInMountNamespace
	verifyTrustedHelperMountsFunc     = verifyTrustedRestoreHelperMounts
	unmountDevShmBeforeRestoreFunc    = func() error { return unix.Unmount("/dev/shm", unix.UMOUNT_NOFOLLOW) }
	prepareProcSysReadWriteFunc       = snapshotruntime.PrepareProcSysReadWrite
	removeControlSentinelFunc         = snapshotruntime.RemoveControlSentinel
	removeKdatCacheFunc               = criu.RemoveKdatCache
	executeCRIURestoreWithOptionsFunc = criu.ExecuteRestoreWithOptions
	restoreCuInterposeInTargetFunc    = restoreCuInterposeInRestoredNS
)

const defaultAgentCoordinatorBinaryPath = "/usr/local/bin/" + cuda.CoordinatorBinaryName

func runInMountNamespace(mntNS *os.File, fn func() error) error {
	if mntNS == nil {
		return fn()
	}
	errCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		// Never call runtime.UnlockOSThread(): Go terminates this OS thread on
		// return rather than returning a thread with mutated CLONE_FS / mntns
		// state to the runtime pool.
		if err := unix.Unshare(unix.CLONE_FS); err != nil {
			errCh <- fmt.Errorf("unshare CLONE_FS for staging mntns: %w", err)
			return
		}
		if err := unix.Setns(int(mntNS.Fd()), unix.CLONE_NEWNS); err != nil {
			errCh <- fmt.Errorf("setns staging mntns: %w", err)
			return
		}
		errCh <- fn()
	}()
	return <-errCh
}

func verifyCuInterposeMountInRoot(rootDir string, wantDevIno devInoPair) error {
	relCu := strings.TrimPrefix(nsmount.CuInterposeDst, "/")
	if err := verifyMountRootInRoot(rootDir, relCu, false); err != nil {
		return fmt.Errorf("verify %s mount-root in %s: %w", nsmount.CuInterposeDst, rootDir, err)
	}
	got, err := statStrictDevInoInRoot(rootDir, nsmount.CuInterposeDst)
	if err != nil {
		return fmt.Errorf("stat %s in %s: %w", nsmount.CuInterposeDst, rootDir, err)
	}
	if got != wantDevIno {
		return fmt.Errorf(
			"%s in %s changed (dev, ino): got (%d, %d), want (%d, %d)",
			nsmount.CuInterposeDst, rootDir, got.dev, got.ino, wantDevIno.dev, wantDevIno.ino,
		)
	}
	return nil
}

func chownLiveJobFileInRoot(rootDir, relJobPath string, uid, gid int) error {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open root %s for CUDA job file ownership: %w", rootDir, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open root fd %s for CUDA job file ownership: %w", rootDir, err)
	}
	defer rootFile.Close()

	cleanRel := strings.TrimPrefix(filepath.Clean("/"+relJobPath), "/")
	fd, err := unix.Openat2(int(rootFile.Fd()), cleanRel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return fmt.Errorf("open live CUDA job file %s inside %s: %w", cleanRel, rootDir, err)
	}
	defer unix.Close(fd)

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("fstat live CUDA job file %s inside %s: %w", cleanRel, rootDir, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("live CUDA job file %s inside %s is not a regular file", cleanRel, rootDir)
	}
	if err := unix.Fchown(fd, uid, gid); err != nil {
		return fmt.Errorf("fchown live CUDA job file %s inside %s to %d:%d: %w", cleanRel, rootDir, uid, gid, err)
	}
	return nil
}

func restoreCuInterposeInRestoredNS(
	ctx context.Context,
	restoredPID int,
	checkpointPath string,
	cuInterposePIDs []int,
	coordinatorBinaryPath string,
) error {
	return cuda.RestoreCuInterposeInTarget(ctx, cuda.CuInterposeTarget{
		ProcRoot:      "/proc",
		HostPID:       restoredPID,
		NamespacePIDs: cuInterposePIDs,
		Binary:        coordinatorBinaryPath,
	}, checkpointPath)
}

func killRestoredProcessSubtree(restoredPID int, stoppedSubtreePIDs []int, extraPIDs ...int) {
	seen := make(map[int]struct{}, 4+len(stoppedSubtreePIDs)+len(extraPIDs))
	var targets []int
	add := func(pid int) {
		if pid <= 1 || pid == os.Getpid() || pid == os.Getppid() {
			return
		}
		if _, ok := seen[pid]; ok {
			return
		}
		seen[pid] = struct{}{}
		targets = append(targets, pid)
	}
	for _, pid := range stoppedSubtreePIDs {
		add(pid)
	}
	for _, pid := range extraPIDs {
		add(pid)
	}
	if freshProcs, err := snapshotruntime.ReadProcessTable("/proc"); err == nil && restoredPID > 1 {
		for _, pid := range snapshotruntime.CollectSubtreeObservedPIDs(freshProcs, restoredPID) {
			add(pid)
		}
	}
	add(restoredPID)
	for _, pid := range targets {
		killRestoredPIDFunc(pid)
	}
}

// ensureLegacyTmpExtMountInRoot self-binds /tmp as a private mount root inside
// rootDir (strictly within StagingMntNS and never PlaceholderMntNS) when
// restoring an rc.14 post-ColdRestart checkpoint that recorded extMnt["/tmp"].
func ensureLegacyTmpExtMountInRoot(rootDir string) error {
	const strictResolve = unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return fmt.Errorf("open root %s for legacy /tmp extMnt setup: %w", rootDir, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open root fd %s for legacy /tmp extMnt setup: %w", rootDir, err)
	}
	defer rootFile.Close()
	rootFD := int(rootFile.Fd())

	how := &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: strictResolve,
	}
	tmpFD, err := unix.Openat2(rootFD, "tmp", how)
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			return fmt.Errorf("open /tmp inside %s for legacy extMnt setup: %w", rootDir, err)
		}
		created := false
		if mkErr := unix.Mkdirat(rootFD, "tmp", 0o1777); mkErr == nil {
			created = true
		} else if !errors.Is(mkErr, unix.EEXIST) {
			return fmt.Errorf("mkdir /tmp inside %s for legacy extMnt setup: %w", rootDir, mkErr)
		}
		tmpFD, err = unix.Openat2(rootFD, "tmp", how)
		if err != nil {
			return fmt.Errorf("re-open /tmp inside %s after mkdir: %w", rootDir, err)
		}
		if created {
			_ = unix.Fchmod(tmpFD, 0o1777)
		}
	}

	alreadyRoot, mrErr := isDirFDMountRoot(rootFD, tmpFD)
	if mrErr != nil {
		_ = unix.Close(tmpFD)
		return fmt.Errorf("statx /tmp inside %s: %w", rootDir, mrErr)
	}
	if alreadyRoot {
		_ = unix.Close(tmpFD)
		return nil
	}

	tmpFDPath := fmt.Sprintf("/proc/self/fd/%d", tmpFD)
	mountTargetPath, rlErr := os.Readlink(tmpFDPath)
	if rlErr != nil {
		_ = unix.Close(tmpFD)
		return fmt.Errorf("resolve /tmp mount target inside %s: %w", rootDir, rlErr)
	}
	bindErr := unix.Mount(tmpFDPath, tmpFDPath, "", unix.MS_BIND|unix.MS_REC, "")
	_ = unix.Close(tmpFD)
	if bindErr != nil {
		return fmt.Errorf("self-bind /tmp in staging mntns (%s): %w", rootDir, bindErr)
	}

	lockedTmpFD, openErr := unix.Openat2(rootFD, "tmp", how)
	if openErr != nil {
		_ = unix.Unmount(mountTargetPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
		return fmt.Errorf("re-open self-bound /tmp in staging mntns: %w", openErr)
	}
	lockedIsRoot, lmrErr := isDirFDMountRoot(rootFD, lockedTmpFD)
	if lmrErr != nil || !lockedIsRoot {
		_ = unix.Close(lockedTmpFD)
		_ = unix.Unmount(mountTargetPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
		if lmrErr != nil {
			return fmt.Errorf("verify self-bound /tmp mount root: %w", lmrErr)
		}
		return fmt.Errorf("self-bound /tmp in %s is not an active mount root", rootDir)
	}
	lockedFDPath := fmt.Sprintf("/proc/self/fd/%d", lockedTmpFD)
	privErr := unix.Mount("", lockedFDPath, "", unix.MS_REC|unix.MS_PRIVATE, "")
	_ = unix.Close(lockedTmpFD)
	if privErr != nil {
		_ = unix.Unmount(mountTargetPath, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
		return fmt.Errorf("mark self-bound /tmp MS_PRIVATE in staging mntns: %w", privErr)
	}
	return nil
}

func executeRestore(
	ctx context.Context,
	criuOpts *criurpc.CriuOpts,
	m *types.CheckpointManifest,
	opts RestoreOptions,
	cudaJobFile string,
	log logr.Logger,
) (timings *nsrestorePhaseTimings, restoredPID int, cleanupErr error, retErr error) {
	if opts.StagingMntNS == nil {
		return nil, 0, nil, errors.New("refusing restore without staging mount namespace descriptor (--staging-mntns-fd)")
	}
	timings = &nsrestorePhaseTimings{}

	checkpointDirFile, openErr := os.Open(opts.CheckpointPath)
	if openErr != nil {
		return nil, 0, nil, fmt.Errorf("open checkpoint directory %s: %w", opts.CheckpointPath, openErr)
	}
	defer checkpointDirFile.Close()
	checkpointPathForContainer := fmt.Sprintf("/proc/self/fd/%d", checkpointDirFile.Fd())

	var stagedJobFDPath string
	if cudaJobFile != "" {
		jf, jErr := os.Open(cudaJobFile)
		if jErr != nil {
			return nil, 0, nil, fmt.Errorf("open staged CUDA checkpoint job file: %w", jErr)
		}
		defer jf.Close()
		stagedJobFDPath = fmt.Sprintf("/proc/self/fd/%d", jf.Fd())
	}

	var wantCuInterposeDevIno devInoPair
	var checkCuInterposeMount bool
	if m != nil && m.CuInterpose != nil {
		cuSrc := filepath.Join(opts.BundleDir, "snapshot-cuda")
		pair, err := statDevIno(cuSrc)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("stat agent CuInterpose bundle %s before restore: %w", cuSrc, err)
		}
		wantCuInterposeDevIno = pair
		checkCuInterposeMount = true
	}

	overlayStart := time.Now()
	if err := runInMountNamespaceFunc(opts.StagingMntNS, func() error {
		return snapshotruntime.ApplyRootfsDiffWithVerifiedEmptyDirs(
			checkpointPathForContainer,
			nsRestoreRootDir,
			opts.BundleDir,
			nil,
			opts.VerifiedEmptyDirMounts,
			log,
		)
	}); err != nil {
		return nil, 0, nil, fmt.Errorf("rootfs diff failed: %w", err)
	}
	timings.overlayCaptureDuration = time.Since(overlayStart)

	var (
		cudaRestoreJobFile string
		gpuMounts          *criu.GPUDeviceMounts
		rawRestoreProcSys  func() error
	)
	if err := runInMountNamespaceFunc(opts.StagingMntNS, func() error {
		if m != nil && m.CRIUDump.ExtMnt["/tmp"] != "" {
			if tErr := ensureLegacyTmpExtMountInRoot(nsRestoreRootDir); tErr != nil {
				return fmt.Errorf("prepare legacy /tmp extMnt in staging mntns: %w", tErr)
			}
		}
		if checkCuInterposeMount {
			if cErr := verifyCuInterposeMountInRoot(nsRestoreRootDir, wantCuInterposeDevIno); cErr != nil {
				return cErr
			}
		}
		if stagedJobFDPath != "" {
			liveJobFile, jErr := cuda.PrepareLiveJobFile(stagedJobFDPath)
			if jErr != nil {
				return fmt.Errorf("prepare CUDA checkpoint job file: %w", jErr)
			}
			cudaRestoreJobFile = liveJobFile
		}
		var mErr error
		gpuMounts, mErr = criu.PrepareGPUDeviceMounts(opts.GPUMountAliases, log)
		if mErr != nil {
			return fmt.Errorf("prepare GPU device mounts: %w", mErr)
		}
		if uErr := unmountDevShmBeforeRestoreFunc(); uErr != nil {
			_ = gpuMounts.Close(false)
			gpuMounts = nil
			return fmt.Errorf("failed to unmount /dev/shm before restore: %w", uErr)
		}
		var pErr error
		rawRestoreProcSys, pErr = prepareProcSysReadWriteFunc()
		if pErr != nil {
			_ = gpuMounts.Close(false)
			gpuMounts = nil
			return fmt.Errorf("failed to prepare /proc/sys read-write for restore: %w", pErr)
		}
		for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile, podcontract.CheckpointInProgressFile} {
			if sErr := removeControlSentinelFunc(podcontract.SnapshotControlMountPath, name); sErr != nil {
				_ = rawRestoreProcSys()
				_ = gpuMounts.Close(false)
				gpuMounts = nil
				return fmt.Errorf("remove stale %s sentinel: %w", name, sErr)
			}
		}
		if kErr := removeKdatCacheFunc(nsRestoreRootDir); kErr != nil {
			_ = rawRestoreProcSys()
			_ = gpuMounts.Close(false)
			gpuMounts = nil
			return fmt.Errorf("remove CRIU's kernel cache from the restore target: %w", kErr)
		}
		return nil
	}); err != nil {
		return nil, 0, nil, err
	}

	gpuMountsCommitted := false
	defer func() {
		if gpuMounts == nil {
			return
		}
		var closeErr error
		if !gpuMountsCommitted {
			closeErr = runInMountNamespaceFunc(opts.StagingMntNS, func() error {
				return gpuMounts.Close(false)
			})
		} else {
			closeErr = gpuMounts.Close(gpuMountsCommitted)
		}
		if closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("clean GPU device mounts: %w", closeErr))
		}
	}()

	restoreProcSys := func() error {
		if rawRestoreProcSys == nil {
			return nil
		}
		return runInMountNamespaceFunc(opts.StagingMntNS, rawRestoreProcSys)
	}
	defer func() {
		if err := restoreProcSys(); err != nil {
			log.Error(err, "Failed to restore /proc/sys read-only after restore")
		}
	}()

	trustedHelperMounts, err := captureTrustedRestoreHelperMounts(opts.BundleDir, !m.CUDA.IsEmpty(), opts.ExpectedLibCUDADevIno)
	if err != nil {
		return nil, 0, nil, err
	}

	var coordinatorFdPath string
	if m.CuInterpose.UsesCoordinator() {
		coordCandidate := filepath.Join(opts.BundleDir, cuda.CoordinatorBinaryName)
		if _, stErr := os.Stat(coordCandidate); stErr != nil {
			coordCandidate = defaultAgentCoordinatorBinaryPath
		}
		coordinator, cErr := os.Open(coordCandidate)
		if cErr != nil {
			return nil, 0, nil, fmt.Errorf("failed to open cuinterpose-coordinator before CRIU restore: %w", cErr)
		}
		defer coordinator.Close()
		coordinatorFdPath = fmt.Sprintf("/proc/self/fd/%d", coordinator.Fd())
		if vErr := cuda.ValidatePinnedHelperFDPath(coordinatorFdPath); vErr != nil {
			return nil, 0, nil, fmt.Errorf("validate pinned cuinterpose-coordinator descriptor: %w", vErr)
		}
	}

	_ = criu.RemoveKdatCache("/")
	unmountSecurityFS, err := mountSecurityFSForCRIU(securityFSPath, opts.LSMProfile, log)
	if err != nil {
		return nil, 0, nil, err
	}
	defer func() {
		if err := unmountSecurityFS(); err != nil {
			log.Error(err, "failed to unmount securityfs")
		}
	}()
	leaveStopped := true
	criuOpts.LeaveStopped = &leaveStopped

	criuPID, cleanup, prepare, restore, err := executeCRIURestoreWithOptionsFunc(
		criuOpts,
		m,
		opts.CheckpointPath,
		opts.BundleDir,
		unmountSecurityFS,
		criu.ExecuteRestoreOptions{StagingMntNS: opts.StagingMntNS},
		log,
	)
	if err != nil {
		return nil, 0, nil, err
	}
	restoredPID = int(criuPID)
	// Cleanup runs after CUDA unlock. A cleanup-only failure is returned
	// separately so the host controller can warn without killing the workload.
	defer func() {
		if err := cleanup(); err != nil {
			log.Error(err, "failed to clean CRIU restore resources")
			if retErr == nil {
				cleanupErr = err
			}
		}
	}()
	var stoppedSubtreePIDs []int
	var restorePIDs []int
	killedRestoredSubtree := false
	killContainerCgroupOnFailure := func() {
		if strings.TrimSpace(opts.CgroupRoot) == "" {
			return
		}
		var cgErr error
		switch {
		case opts.HostCgroup != nil:
			cgErr = snapshotruntime.KillContainerCgroupAtFD(int(opts.HostCgroup.Fd()), opts.CgroupRoot)
		case strings.TrimSpace(opts.HostCgroupDir) != "":
			cgErr = snapshotruntime.KillContainerCgroup(opts.HostCgroupDir, opts.CgroupRoot)
		}
		if cgErr != nil {
			log.Error(cgErr, "Failed to write container leaf cgroup.kill during fail-closed restore abort", "cgroup_root", opts.CgroupRoot)
		}
	}
	killOnFailedRestore := func() {
		if killedRestoredSubtree {
			return
		}
		killedRestoredSubtree = true
		killContainerCgroupOnFailure()
		killRestoredProcessSubtree(restoredPID, stoppedSubtreePIDs, restorePIDs...)
	}
	defer func() {
		if retErr != nil {
			killOnFailedRestore()
		}
	}()
	timings.criuPrepareDuration = prepare
	timings.criuRestoreDuration = restore

	// Immediately detach temporary allowlisted /proc/sys file binds and verify
	// EROFS while all restored tasks remain frozen in TASK_STOPPED, before any
	// CUDA restore or thread wakeup.
	if err := restoreProcSys(); err != nil {
		killOnFailedRestore()
		return nil, 0, nil, fmt.Errorf("%s: restore /proc/sys read-only after CRIU restore: %w", PostCRIUSecurityFailureMarker, err)
	}

	if err := verifyTrustedHelperMountsFunc(trustedHelperMounts); err != nil {
		killOnFailedRestore()
		return nil, 0, nil, fmt.Errorf("%s: %w", PostCRIUSecurityFailureMarker, err)
	}
	if checkCuInterposeMount {
		restoredRoot := filepath.Join("/proc", strconv.Itoa(restoredPID), "root")
		if _, stErr := os.Stat(restoredRoot); stErr == nil {
			if cErr := verifyCuInterposeMountInRoot(restoredRoot, wantCuInterposeDevIno); cErr != nil {
				killOnFailedRestore()
				return nil, 0, nil, fmt.Errorf("%s: %w", PostCRIUSecurityFailureMarker, cErr)
			}
		}
	}

	if cudaRestoreJobFile != "" {
		uid, gid, err := snapshotruntime.ReadProcessFilesystemIDs("/proc", restoredPID)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("read restored process credentials: %w", err)
		}
		restoredRoot := filepath.Join("/proc", strconv.Itoa(restoredPID), "root")
		var chownErr error
		if _, stErr := os.Stat(restoredRoot); stErr == nil {
			chownErr = chownLiveJobFileInRoot(restoredRoot, cudaRestoreJobFile, uid, gid)
		} else {
			chownErr = runInMountNamespaceFunc(opts.StagingMntNS, func() error {
				return cuda.SetLiveJobFileOwner(cudaRestoreJobFile, uid, gid)
			})
		}
		if chownErr != nil {
			return nil, 0, nil, fmt.Errorf("set CUDA checkpoint job file ownership: %w", chownErr)
		}
	}

	processes, err := snapshotruntime.ReadProcessTable("/proc")
	if err != nil {
		return nil, 0, nil, fmt.Errorf("failed to read restored process table: %w", err)
	}
	stoppedSubtreePIDs = snapshotruntime.CollectSubtreeObservedPIDs(processes, restoredPID)
	log.V(1).Info("Restored process table snapshot",
		"proc_root", "/proc",
		"criu_callback_pid", restoredPID,
		"process_count", len(processes),
		"manifest_cuda_pids", m.CUDA.PIDs,
	)
	for _, process := range processes {
		log.V(1).Info("Restored process entry",
			"observed_pid", process.ObservedPID,
			"parent_pid", process.ParentPID,
			"outermost_pid", process.OutermostPID,
			"innermost_pid", process.InnermostPID,
			"namespace_pids", process.NamespacePIDs,
			"cmdline", process.Cmdline,
		)
	}

	// CUDA restore - remap checkpoint-time innermost namespace PIDs onto the
	// current visible restored PIDs, install native GPU device paths, and delegate
	// all cuda-checkpoint-helper execution to hibernaut-agent on the host rootfs.
	var releaseHostCUDA func(bool)
	defer func() {
		if retErr != nil && releaseHostCUDA != nil {
			releaseFn := releaseHostCUDA
			releaseHostCUDA = nil
			releaseFn(false)
		}
	}()
	if !m.CUDA.IsEmpty() {
		restorePIDs, err = snapshotruntime.ResolveManifestPIDsToObservedPIDs(processes, restoredPID, m.CUDA.PIDs)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("failed to resolve restored CUDA PIDs: %w", err)
		}
		log.V(1).Info("Resolved manifest CUDA PIDs to current restore PIDs",
			"manifest_cuda_pids", m.CUDA.PIDs,
			"restored_cuda_pids", restorePIDs,
			"criu_callback_pid", restoredPID,
		)
		cudaStart := time.Now()
		if err := runInMountNamespaceFunc(opts.StagingMntNS, func() error {
			for _, pid := range restorePIDs {
				if err := gpuMounts.RestoreNativePaths(pid); err != nil {
					return fmt.Errorf("restore GPU device mounts: %w", err)
				}
			}
			return nil
		}); err != nil {
			return nil, 0, nil, err
		}
		if err := verifyTrustedHelperMountsFunc(trustedHelperMounts); err != nil {
			return nil, 0, nil, err
		}
		log.Info("Verified trusted restore helper mounts across CRIU restore", "verifiedPaths", len(trustedHelperMounts))

		if m.CUDA.CustomStorage {
			var releaseHostBeforeCUDA func(bool)
			var releaseLocalHook func()
			if opts.HostCUDAIPC != nil {
				relFn, bErr := opts.HostCUDAIPC.BeforeCUDAOnHost(ctx)
				if bErr != nil {
					return nil, 0, nil, bErr
				}
				releaseHostBeforeCUDA = relFn
			} else if opts.BeforeCUDARestore != nil {
				rawRelease := opts.BeforeCUDARestore(ctx)
				var releaseOnce sync.Once
				releaseLocalHook = func() {
					releaseOnce.Do(func() {
						if rawRelease != nil {
							rawRelease()
						}
					})
				}
			}
			err = restoreCustomStorage(ctx, opts, m.CUDA.PIDs, restorePIDs, log)
			timings.cudaRestoreDuration = time.Since(cudaStart)
			if releaseHostBeforeCUDA != nil {
				releaseHostBeforeCUDA(err == nil)
			}
			if releaseLocalHook != nil {
				releaseLocalHook()
			}
			if err != nil {
				return nil, 0, nil, fmt.Errorf("CUDA restore failed: %w", err)
			}
		} else {
			if opts.HostCUDAIPC == nil {
				return nil, 0, nil, errors.New("refusing CUDA restore inside nsrestore without host CUDA restore IPC channel")
			}
			var hostDur time.Duration
			var hErr error
			hostDur, releaseHostCUDA, hErr = opts.HostCUDAIPC.RestoreCUDAOnHost(ctx, HostCUDARestoreRequest{
				RestoredPID:        restoredPID,
				RestorePIDs:        restorePIDs,
				StoppedSubtreePIDs: stoppedSubtreePIDs,
				UsesCoordinator:    m.CuInterpose.UsesCoordinator(),
			})
			if hErr != nil {
				timings.cudaRestoreDuration = time.Since(cudaStart)
				return nil, 0, nil, fmt.Errorf("CUDA restore failed: %w", hErr)
			}

			if m.CuInterpose.UsesCoordinator() {
				if err := cuda.ValidatePinnedHelperFDPath(coordinatorFdPath); err != nil {
					return nil, 0, nil, fmt.Errorf("validate pinned cuinterpose-coordinator descriptor: %w", err)
				}
				if cuErr := restoreCuInterposeInTargetFunc(ctx, restoredPID, opts.CheckpointPath, m.CuInterpose.PIDs, coordinatorFdPath); cuErr != nil {
					timings.cudaRestoreDuration = max(hostDur, time.Since(cudaStart))
					if releaseHostCUDA != nil {
						releaseFn := releaseHostCUDA
						releaseHostCUDA = nil
						releaseFn(false)
					}
					return nil, 0, nil, fmt.Errorf("restore cuinterpose: %w", cuErr)
				}
			}

			timings.cudaRestoreDuration = max(hostDur, time.Since(cudaStart))
		}
	}

	// Retain native GPU mounts once CUDA restore and unlock have succeeded, and
	// detach any unused non-native temporary GPU alias mounts.
	gpuMountsCommitted = true
	if gpuMounts != nil && len(restorePIDs) > 0 {
		if detachErr := runInMountNamespaceFunc(opts.StagingMntNS, func() error {
			return gpuMounts.DetachUnusedNonNativeAliases("/proc", restorePIDs, stoppedSubtreePIDs, log)
		}); detachErr != nil {
			log.Error(detachErr, "Failed to detach temporary non-native GPU alias mounts after CUDA restore")
		}
	}

	// Synchronize restored /dev/shm superblock and destination /dev/nvidiaX mounts
	// into placeholder PID 1's mount namespace (MntNS_0) so kubectl exec and
	// kubelet exec probes observe live workload IPC and GPU devices.
	if opts.PlaceholderMntNS != nil {
		if shmErr := syncPlaceholderDevShm("/proc", restoredPID, opts.PlaceholderMntNS); shmErr != nil {
			log.Error(shmErr, "Failed to synchronize restored /dev/shm into placeholder mount namespace")
		}
		if gpuMounts != nil && !m.CUDA.IsEmpty() {
			if gpuSyncErr := runInMountNamespaceFunc(opts.StagingMntNS, func() error {
				return gpuMounts.RestoreNativePathsInMountNS(opts.PlaceholderMntNS)
			}); gpuSyncErr != nil {
				log.Error(gpuSyncErr, "Failed to synchronize destination GPU mounts into placeholder mount namespace")
			}
		}
	}

	if releaseHostCUDA != nil {
		releaseFn := releaseHostCUDA
		releaseHostCUDA = nil
		releaseFn(true)
	}

	if !m.CuInterpose.UsesCoordinator() && !opts.DeferredResume {
		cgProcsDir := ""
		if opts.CgroupRoot != "" && opts.HostCgroupDir != "" {
			cgProcsDir = filepath.Join(opts.HostCgroupDir, opts.CgroupRoot)
		} else if opts.HostCgroup == nil {
			cgProcsDir = "/sys/fs/cgroup"
		}
		resumeStoppedProcessTreeWithHostCgroup("/proc", cgProcsDir, opts.HostCgroup, opts.CgroupRoot, restoredPID, stoppedSubtreePIDs, log)
	}
	return timings, restoredPID, nil, nil
}

func readCgroupProcsBeneathFD(hostCgroup *os.File, cgroupRelRoot string) ([]byte, error) {
	if hostCgroup == nil || strings.TrimSpace(cgroupRelRoot) == "" {
		return nil, os.ErrNotExist
	}
	trimmed := strings.TrimPrefix(strings.TrimSpace(cgroupRelRoot), "/")
	relProcs := "cgroup.procs"
	if trimmed != "" && trimmed != "." {
		relProcs = strings.TrimSuffix(trimmed, "/") + "/cgroup.procs"
	}
	fd, err := unix.Openat2(int(hostCgroup.Fd()), relProcs, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), relProcs)
	defer f.Close()
	return io.ReadAll(f)
}

// resumeStoppedProcessTree sends SIGCONT across the restored task tree (process
// group, observed /proc subtree, and cgroup.procs tasks) once /proc/sys is ro,
// GPU mounts are restored, and CUDA restore/unlock have completed.
func resumeStoppedProcessTree(procRoot, cgroupRoot string, restoredPID int, initialSubtreePIDs []int, log logr.Logger) {
	resumeStoppedProcessTreeWithHostCgroup(procRoot, cgroupRoot, nil, "", restoredPID, initialSubtreePIDs, log)
}

func resumeStoppedProcessTreeWithHostCgroup(
	procRoot string,
	cgroupRoot string,
	hostCgroup *os.File,
	cgroupRelRoot string,
	restoredPID int,
	initialSubtreePIDs []int,
	log logr.Logger,
) {
	selfPID := os.Getpid()
	selfPGID, _ := unix.Getpgid(selfPID)
	seen := make(map[int]bool, len(initialSubtreePIDs)+8)
	var targets []int
	addPID := func(pid int) {
		if pid <= 1 || pid == selfPID || seen[pid] {
			return
		}
		seen[pid] = true
		targets = append(targets, pid)
	}
	addPID(restoredPID)
	for _, pid := range initialSubtreePIDs {
		addPID(pid)
	}
	if freshProcs, err := snapshotruntime.ReadProcessTable(procRoot); err == nil {
		for _, pid := range snapshotruntime.CollectSubtreeObservedPIDs(freshProcs, restoredPID) {
			addPID(pid)
		}
	}
	if hostCgroup != nil && strings.TrimSpace(cgroupRelRoot) != "" {
		if raw, err := readCgroupProcsBeneathFD(hostCgroup, cgroupRelRoot); err == nil {
			for field := range strings.FieldsSeq(string(raw)) {
				if pid, convErr := strconv.Atoi(field); convErr == nil {
					addPID(pid)
				}
			}
		}
	} else if cgroupRoot != "" {
		if raw, err := os.ReadFile(filepath.Join(cgroupRoot, "cgroup.procs")); err == nil {
			for field := range strings.FieldsSeq(string(raw)) {
				if pid, convErr := strconv.Atoi(field); convErr == nil {
					addPID(pid)
				}
			}
		}
	}

	if restoredPID > 1 {
		if pgid, err := unix.Getpgid(restoredPID); err == nil && pgid > 1 && pgid != selfPGID {
			_ = unix.Kill(-pgid, unix.SIGCONT)
		}
	}
	resumed := 0
	for _, pid := range targets {
		if err := unix.Kill(pid, unix.SIGCONT); err == nil {
			resumed++
		}
	}
	log.V(1).Info("Resumed stopped restored process tree", "root_pid", restoredPID, "signaled_pids", resumed)
}

// syncPlaceholderDevShm clones the restored workload's /dev/shm mount from
// MntNS_2 (/proc/<restoredPID>/ns/mnt) via open_tree(OPEN_TREE_CLONE) and
// move-mounts it onto /dev/shm inside placeholderMntNS (MntNS_0) so kubectl
// exec and kubelet exec probes share the restored /dev/shm superblock.
func syncPlaceholderDevShm(procRoot string, restoredPID int, placeholderMntNS *os.File) error {
	if placeholderMntNS == nil || restoredPID <= 0 {
		return nil
	}
	if procRoot == "" {
		procRoot = "/proc"
	}
	restoredMntNS, err := os.Open(filepath.Join(procRoot, strconv.Itoa(restoredPID), "ns", "mnt"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open restored mntns for /dev/shm sync: %w", err)
	}
	defer restoredMntNS.Close()

	var restoredSt, placeholderSt unix.Stat_t
	if err := unix.Fstat(int(restoredMntNS.Fd()), &restoredSt); err != nil {
		return err
	}
	if err := unix.Fstat(int(placeholderMntNS.Fd()), &placeholderSt); err != nil {
		return err
	}
	if restoredSt.Ino == placeholderSt.Ino {
		return nil
	}

	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_FS); err != nil {
			done <- err
			return
		}
		if err := unix.Setns(int(restoredMntNS.Fd()), unix.CLONE_NEWNS); err != nil {
			done <- fmt.Errorf("setns restored mntns: %w", err)
			return
		}
		srcShmFD, err := unix.Openat2(unix.AT_FDCWD, "/dev/shm", &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
		if err != nil {
			if errors.Is(err, unix.ENOENT) {
				done <- nil
				return
			}
			done <- fmt.Errorf("open restored /dev/shm: %w", err)
			return
		}
		shmCloneFD, cloneErr := unix.OpenTree(srcShmFD, "", unix.AT_EMPTY_PATH|unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC)
		_ = unix.Close(srcShmFD)
		if cloneErr != nil {
			done <- fmt.Errorf("open_tree clone restored /dev/shm: %w", cloneErr)
			return
		}
		defer unix.Close(shmCloneFD)

		if err := unix.Setns(int(placeholderMntNS.Fd()), unix.CLONE_NEWNS); err != nil {
			done <- fmt.Errorf("setns placeholder mntns: %w", err)
			return
		}
		devFD, err := unix.Openat2(unix.AT_FDCWD, "/dev", &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
		if err != nil {
			done <- fmt.Errorf("open placeholder /dev: %w", err)
			return
		}
		defer unix.Close(devFD)

		_ = unix.Unmount("/dev/shm", unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
		if mkErr := unix.Mkdirat(devFD, "shm", 0o1777); mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
			done <- fmt.Errorf("mkdir placeholder /dev/shm: %w", mkErr)
			return
		}
		dstShmFD, err := unix.Openat2(devFD, "shm", &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
		if err != nil {
			done <- fmt.Errorf("open placeholder /dev/shm target: %w", err)
			return
		}
		defer unix.Close(dstShmFD)

		if mvErr := unix.MoveMount(shmCloneFD, "", dstShmFD, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH); mvErr != nil {
			done <- fmt.Errorf("move_mount /dev/shm into placeholder mntns: %w", mvErr)
			return
		}
		done <- nil
	}()
	return <-done
}

func restoreCustomStorage(ctx context.Context, opts RestoreOptions, capturedPIDs, restorePIDs []int, log logr.Logger) error {
	// These PIDs are visible in nsrestore's namespace. Host PIDs are not valid
	// inputs to pidfd_open after namespace entry.
	pidfds, err := snapshotruntime.OpenProcessHandles(restorePIDs)
	if err != nil {
		return err
	}
	defer func() {
		for _, file := range pidfds {
			file.Close()
		}
	}()
	hostProcRoot := fmt.Sprintf("/proc/self/fd/%d", opts.HostProc.Fd())
	hostPIDs, err := snapshotruntime.ResolveHostPIDs(hostProcRoot, "/proc", restorePIDs)
	if err != nil {
		return fmt.Errorf("resolve restored GPU host PIDs: %w", err)
	}
	if err := snapshotruntime.CheckProcessHandles(pidfds); err != nil {
		return err
	}
	result, err := opts.CustomStorageExecution.Restore(ctx, capturedPIDs, hostPIDs, pidfds)
	if err != nil {
		return err
	}
	logGPUResult(log, result)
	return nil
}

const (
	// securityFSPath is where securityfs is mounted, and where CRIU looks for
	// AppArmor before it applies an apparmor lsm_profile.
	securityFSPath = "/sys/kernel/security"

	// securityFSUnmountTimeout bounds the securityfs unmount. CRIU waits for
	// it, and a timeout aborts the restore.
	securityFSUnmountTimeout = 10 * time.Second
)

// mountSecurityFSForCRIU mounts securityfs read-only where it is missing, so
// CRIU can detect AppArmor, including for "none:" restores on AppArmor hosts.
// The returned unmount detaches it from the caller's mount namespace, within
// securityFSUnmountTimeout. It is safe to call more than once.
func mountSecurityFSForCRIU(path, lsmProfile string, log logr.Logger) (unmount func() error, err error) {
	noop := func() error { return nil }
	if !strings.HasPrefix(lsmProfile, "apparmor:") && lsmProfile != criu.LSMProfileNone {
		return noop, nil
	}
	if _, err := os.Stat(filepath.Join(path, "apparmor")); err == nil {
		return noop, nil
	}
	if err := unix.Mount("securityfs", path, "securityfs",
		unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
		return nil, fmt.Errorf("mount securityfs at %s for lsm_profile %q: %w", path, lsmProfile, err)
	}
	log.V(1).Info("Mounted securityfs for CRIU", "path", path)
	var once sync.Once
	var unmountErr error
	return func() error {
		once.Do(func() {
			err := within(securityFSUnmountTimeout, func() error { return unix.Unmount(path, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW) })
			if err != nil {
				unmountErr = fmt.Errorf("unmount securityfs at %s: %w", path, err)
				return
			}
			log.V(1).Info("Unmounted securityfs", "path", path)
		})
		return unmountErr
	}, nil
}

// within runs fn, and returns an error if it takes longer than timeout. fn
// keeps running after that, and its result is dropped.
func within(timeout time.Duration, fn func() error) error {
	errC := make(chan error, 1)
	go func() { errC <- fn() }()
	select {
	case err := <-errC:
		return err
	case <-time.After(timeout):
		return fmt.Errorf("no answer in %s", timeout)
	}
}
