// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"golang.org/x/sys/unix"
)

// JobFileEnv is the CUDA launch-job environment variable consumed by the driver.
const JobFileEnv = "CUDA_CHECKPOINT_JOB_FILE"

// maxCUDAJobFileBytes caps CUDA launch-job files staged from container roots.
const maxCUDAJobFileBytes = 1 << 20

// StageJobFile resolves snapshot-control/cuda-checkpoint-job inside the source
// container root via openat2(RESOLVE_IN_ROOT|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS),
// copies the pinned regular file (<= 1 MiB) into checkpointDir on the host, and
// returns the host-staged copy path (or "" when the source Pod has no job file).
// Host capture helpers never receive a /host/proc/<pid>/root/... path.
func StageJobFile(sourceRootPath, checkpointDir string) (stagedPath string, err error) {
	if strings.TrimSpace(sourceRootPath) == "" {
		return "", nil
	}
	rootFD, err := unix.Open(sourceRootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) || os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("stage CUDA checkpoint job file: open source root %q: %w", sourceRootPath, err)
	}
	defer func() { _ = unix.Close(rootFD) }()

	relJobPath := strings.TrimPrefix(podcontract.CUDAJobFilePath, "/")
	fd, err := unix.Openat2(rootFD, relJobPath, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		if errors.Is(err, unix.ENOENT) || os.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("stage CUDA checkpoint job file: open %q in %q: %w", relJobPath, sourceRootPath, err)
	}
	source := os.NewFile(uintptr(fd), relJobPath)
	defer func() {
		if closeErr := source.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("stage CUDA checkpoint job file: close source %q: %w", relJobPath, closeErr)
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(int(source.Fd()), &st); err != nil {
		return "", fmt.Errorf("stage CUDA checkpoint job file: fstat %q: %w", relJobPath, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return "", fmt.Errorf("stage CUDA checkpoint job file: %q is not a regular file", relJobPath)
	}
	if st.Size < 0 || st.Size > maxCUDAJobFileBytes {
		return "", fmt.Errorf("stage CUDA checkpoint job file: %q size %d exceeds %d byte limit", relJobPath, st.Size, maxCUDAJobFileBytes)
	}

	destinationPath := filepath.Join(checkpointDir, podcontract.CUDAJobFileName)
	if err := writePinnedJobFileToDestination(source, destinationPath, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL); err != nil {
		return "", fmt.Errorf("stage CUDA checkpoint job file: %w", err)
	}
	return destinationPath, nil
}

// CheckJobFile applies the same launch-job rule at capture and restore. Native
// multi-GPU restore with independent per-rank GPU contexts (e.g. PyTorch DDP with
// NCCL over /dev/shm) does not require a launch-job file on driver 570/580.
func CheckJobFile(_ string, _ int, _ bool) error {
	return nil
}

// refreshJobFileArtifact captures the job state after every CUDA process has
// reached CHECKPOINTED. When liveJobFile is already the host-staged copy inside
// checkpointDir, it validates and syncs the file in place without self-truncation.
func refreshJobFileArtifact(liveJobFile, checkpointDir string) error {
	if liveJobFile == "" {
		return nil
	}
	destinationPath := filepath.Join(checkpointDir, podcontract.CUDAJobFileName)
	same, err := isSameRegularJobFile(liveJobFile, destinationPath)
	if err != nil {
		return fmt.Errorf("refresh CUDA checkpoint job file: %w", err)
	}
	if same {
		return syncBoundedRegularJobFile(destinationPath)
	}
	if err := prepareLiveJobFile(liveJobFile, destinationPath); err != nil {
		return fmt.Errorf("refresh CUDA checkpoint job file: %w", err)
	}
	return nil
}

func isSameRegularJobFile(a, b string) (bool, error) {
	if filepath.Clean(a) == filepath.Clean(b) {
		return true, nil
	}
	var stA, stB unix.Stat_t
	if err := unix.Lstat(a, &stA); err != nil {
		return false, err
	}
	if stA.Mode&unix.S_IFMT != unix.S_IFREG {
		return false, fmt.Errorf("source %q is not a regular file", a)
	}
	if err := unix.Lstat(b, &stB); err != nil {
		if errors.Is(err, unix.ENOENT) || os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	return stA.Dev == stB.Dev && stA.Ino == stB.Ino, nil
}

func syncBoundedRegularJobFile(path string) error {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%q is not a regular file", path)
	}
	if st.Size < 0 || st.Size > maxCUDAJobFileBytes {
		return fmt.Errorf("%q size %d exceeds %d byte limit", path, st.Size, maxCUDAJobFileBytes)
	}
	return f.Sync()
}

// PrepareLiveJobFile materializes the immutable capture-time launch-job state
// at the fixed launch-job path. It runs
// inside the restore container's namespaces before CRIU recreates processes.
// The returned path is the per-restore working copy that CUDA helpers must use;
// the staged artifact remains immutable so it can seed later restores.
func PrepareLiveJobFile(stagedJobFile string) (string, error) {
	if err := prepareLiveJobFile(stagedJobFile, podcontract.CUDAJobFilePath); err != nil {
		return "", err
	}
	return podcontract.CUDAJobFilePath, nil
}

// PrepareHostRestoreJobFile copies a staged checkpoint job file into a private
// per-restore temporary file on the host so host-rooted cuda-checkpoint-helper
// invocations never mutate the immutable checkpoint artifact across retries or
// multi-pod restores.
func PrepareHostRestoreJobFile(stagedJobFile string) (string, func(), error) {
	if strings.TrimSpace(stagedJobFile) == "" {
		return "", func() {}, nil
	}
	tmpFile, err := os.CreateTemp("", "hibernaut-cuda-restore-job-*")
	if err != nil {
		return "", nil, fmt.Errorf("create host CUDA restore job file: %w", err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	if err := prepareLiveJobFile(stagedJobFile, tmpPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", nil, fmt.Errorf("copy host CUDA restore job file: %w", err)
	}
	cleanup := func() {
		_ = os.Remove(tmpPath)
	}
	return tmpPath, cleanup, nil
}

// JobFileFromCheckpoint returns the staged job file when an artifact contains one.
func JobFileFromCheckpoint(checkpointDir string) (string, error) {
	jobFile := filepath.Join(checkpointDir, podcontract.CUDAJobFileName)
	info, err := os.Lstat(jobFile)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("stat CUDA checkpoint job file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("CUDA checkpoint job file %q is not a regular file", jobFile)
	}
	if info.Size() > maxCUDAJobFileBytes {
		return "", fmt.Errorf("CUDA checkpoint job file %q size %d exceeds %d byte limit", jobFile, info.Size(), maxCUDAJobFileBytes)
	}
	return jobFile, nil
}

func copyJobFile(sourcePath, destinationPath string) error {
	return copyRegularFile(sourcePath, destinationPath, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL)
}

func prepareLiveJobFile(sourcePath, destinationPath string) error {
	return copyRegularFile(sourcePath, destinationPath, unix.O_WRONLY|unix.O_CREAT|unix.O_TRUNC)
}

func copyRegularFile(sourcePath, destinationPath string, destinationFlags int) (err error) {
	fd, err := unix.Open(sourcePath, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	source := os.NewFile(uintptr(fd), sourcePath)
	defer func() {
		if closeErr := source.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("close source %q: %w", sourcePath, closeErr)
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(int(source.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("source %q is not a regular file", sourcePath)
	}
	if st.Size < 0 || st.Size > maxCUDAJobFileBytes {
		return fmt.Errorf("source %q size %d exceeds %d byte limit", sourcePath, st.Size, maxCUDAJobFileBytes)
	}

	return writePinnedJobFileToDestination(source, destinationPath, destinationFlags)
}

func writePinnedJobFileToDestination(source *os.File, destinationPath string, destinationFlags int) (err error) {
	createdNew := (destinationFlags & unix.O_EXCL) != 0
	destinationFD, err := unix.Open(destinationPath, destinationFlags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	destination := os.NewFile(uintptr(destinationFD), destinationPath)
	defer func() {
		closeErr := destination.Close()
		if err == nil && closeErr != nil {
			err = fmt.Errorf("close destination %q: %w", destinationPath, closeErr)
		}
		if err != nil && createdNew {
			_ = os.Remove(destinationPath)
		}
	}()

	if err := destination.Chmod(0600); err != nil {
		return err
	}
	written, err := io.Copy(destination, io.LimitReader(source, maxCUDAJobFileBytes+1))
	if err != nil {
		return err
	}
	if written > maxCUDAJobFileBytes {
		return fmt.Errorf("source job file exceeds %d byte limit", maxCUDAJobFileBytes)
	}
	return destination.Sync()
}

// SetLiveJobFileOwner makes the restore-time working copy accessible to the
// restored workload without following a replacement symlink.
func SetLiveJobFileOwner(jobFile string, uid, gid int) error {
	fd, err := unix.Open(jobFile, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("open live CUDA checkpoint job file %q: %w", jobFile, err)
	}

	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		_ = unix.Close(fd)
		return fmt.Errorf("stat live CUDA checkpoint job file %q: %w", jobFile, err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = unix.Close(fd)
		return fmt.Errorf("live CUDA checkpoint job file %q is not a regular file", jobFile)
	}
	if err := unix.Fchown(fd, uid, gid); err != nil {
		_ = unix.Close(fd)
		return fmt.Errorf("set live CUDA checkpoint job file %q owner to %d:%d: %w", jobFile, uid, gid, err)
	}
	if err := unix.Close(fd); err != nil {
		return fmt.Errorf("close live CUDA checkpoint job file %q: %w", jobFile, err)
	}
	return nil
}
