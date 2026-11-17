// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// WriteControlSentinel writes a sentinel file into the workload container's
// snapshot-control volume at SnapshotControlMountPath/<name>, accessed through
// the agent's /host/proc/<pid>/root view of the container's mount namespace.
//
// hostPID must be a PID inside the container's mount namespace (the container
// task PID is the canonical choice). The sentinel is observed by the workload
// via inotify on the control directory; it replaces the SIGUSR1/SIGCONT
// agent-to-workload signals that previously required the workload to run as
// PID 1.
//
// It writes through a handle on the control directory
// (openContainerControlDir), with WriteFileInDir.
func WriteControlSentinel(hostPID int, name string, contents []byte) error {
	return writeControlSentinel(HostProcPath, hostPID, name, contents)
}

func writeControlSentinel(procRoot string, hostPID int, name string, contents []byte) error {
	dir, err := openContainerControlDir(procRoot, hostPID)
	if err != nil {
		return fmt.Errorf("control sentinel %q: %w", name, err)
	}
	defer dir.Close()
	return WriteFileInDir(dir, name, 0o644, func(w io.Writer) error {
		_, err := w.Write(contents)
		return err
	})
}

// openContainerControlDir opens the snapshot-control directory of the
// container that hostPID runs in, through procRoot/<pid>/root, resolving the
// path inside the container's root (RESOLVE_IN_ROOT).
func openContainerControlDir(procRoot string, hostPID int) (*os.File, error) {
	if hostPID <= 0 {
		return nil, fmt.Errorf("invalid host PID %d", hostPID)
	}
	rootPath := filepath.Join(procRoot, strconv.Itoa(hostPID), "root")
	rootFD, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open container root %s: %w", rootPath, err)
	}
	defer unix.Close(rootFD)
	rel := strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/")
	fd, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s in container root %s: %w", podcontract.SnapshotControlMountPath, rootPath, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(rootPath, rel)), nil
}

// KubeletPodsDir is kubelet's per-Pod directory, seen through the node's root
// filesystem: the agent runs with hostPID, so /host/proc/1 is the node's init.
// Unlike a hostPath mount it is not rewritten by vCluster, and it sees
// emptyDirs that kubelet mounts after the agent started, such as
// medium: Memory.
const KubeletPodsDir = HostProcPath + "/1/root/var/lib/kubelet/pods"

// podControlVolumeDir is the Pod's snapshot-control emptyDir under podsDir. It
// also checks containerName, which callers open inside it.
func podControlVolumeDir(podsDir, podUID, containerName string) (string, error) {
	for _, part := range []string{podUID, containerName} {
		if part == "" || part != filepath.Base(part) || part == ".." {
			return "", fmt.Errorf("invalid control directory part %q", part)
		}
	}
	return filepath.Join(podsDir, podUID, "volumes", "kubernetes.io~empty-dir",
		podcontract.SnapshotControlVolumeName), nil
}

// OpenPodControlDir opens a container's snapshot-control directory as seen
// from the node: the container's subPath directory inside the Pod's control
// emptyDir, created if kubelet has not. Unlike the /host/proc/<pid>/root view,
// it needs no process in the container, so it works before the container
// starts and after its process is gone. Write into it with WriteFileInDir.
//
// The volume directory belongs to kubelet, but everything inside it can be
// changed by the Pod. So the container's directory is opened without
// following symlinks, and files are created relative to it, never by path.
func OpenPodControlDir(podUID, containerName string) (*os.File, error) {
	return openPodControlDir(KubeletPodsDir, podUID, containerName)
}

func openPodControlDir(podsDir, podUID, containerName string) (*os.File, error) {
	volumePath, err := podControlVolumeDir(podsDir, podUID, containerName)
	if err != nil {
		return nil, err
	}
	volume, err := os.OpenFile(volumePath, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer volume.Close()
	vfd := int(volume.Fd())
	if err := unix.Mkdirat(vfd, containerName, 0o755); err != nil && !errors.Is(err, unix.EEXIST) {
		return nil, fmt.Errorf("create control directory %s/%s: %w", volumePath, containerName, err)
	}
	fd, err := unix.Openat(vfd, containerName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open control directory %s/%s: %w", volumePath, containerName, err)
	}
	return os.NewFile(uintptr(fd), filepath.Join(volumePath, containerName)), nil
}

// WriteFileInDir writes name in dir: write fills a new file under a random
// name, which is then renamed over name. Readers never see a partial file, and
// the rename replaces whatever name was, without following it.
func WriteFileInDir(dir *os.File, name string, perm os.FileMode, write func(io.Writer) error) (retErr error) {
	if name == "" || name != filepath.Base(name) || name == ".." {
		return fmt.Errorf("invalid file name %q", name)
	}
	dfd := int(dir.Fd())
	var tmp string
	var fd int
	for {
		tmp = "." + name + "." + rand.Text()
		var err error
		fd, err = unix.Openat(dfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, uint32(perm))
		if err == nil {
			break
		}
		if !errors.Is(err, unix.EEXIST) {
			return fmt.Errorf("create %s in %s: %w", tmp, dir.Name(), err)
		}
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), tmp))
	defer func() {
		if retErr != nil {
			_ = unix.Unlinkat(dfd, tmp, 0)
		}
	}()
	if err := write(f); err != nil {
		_ = f.Close()
		return err
	}
	// The umask may have narrowed perm at creation.
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := unix.Renameat(dfd, tmp, dfd, name); err != nil {
		return fmt.Errorf("rename %s to %s in %s: %w", tmp, name, dir.Name(), err)
	}
	return nil
}

// WritePodControlSentinel writes a sentinel into OpenPodControlDir.
func WritePodControlSentinel(podUID, containerName, name string, contents []byte) error {
	dir, err := OpenPodControlDir(podUID, containerName)
	if err != nil {
		return err
	}
	defer dir.Close()
	return WriteFileInDir(dir, name, 0o644, func(w io.Writer) error {
		_, err := w.Write(contents)
		return err
	})
}

// ControlSentinelExists reports whether a sentinel exists in the workload
// container's snapshot-control volume. It returns an error when the container's
// control mount cannot be inspected, so callers do not mistake an inaccessible
// volume for a missing sentinel. Only a regular file counts; anything else
// under the name is an error.
func ControlSentinelExists(hostPID int, name string) (bool, error) {
	return controlSentinelExists(HostProcPath, hostPID, name)
}

func controlSentinelExists(procRoot string, hostPID int, name string) (bool, error) {
	if name == "" || name != filepath.Base(name) || name == ".." {
		return false, fmt.Errorf("invalid control sentinel name %q", name)
	}
	dir, err := openContainerControlDir(procRoot, hostPID)
	if err != nil {
		return false, fmt.Errorf("control sentinel %q: %w", name, err)
	}
	defer dir.Close()
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, fmt.Errorf("stat control sentinel %s in %s: %w", name, dir.Name(), err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return false, fmt.Errorf("control sentinel %s in %s is not a regular file", name, dir.Name())
	}
	return true, nil
}

// RemoveControlSentinel removes a sentinel from the snapshot-control mount at
// dir. The directory must exist: a missing file is already removed, but a
// missing mount is an error so callers do not confuse "cannot see the volume"
// with "volume is clean".
func RemoveControlSentinel(dir, name string) error {
	return removeSentinelInDir(dir, name)
}

// RemoveContainerControlSentinel removes a sentinel from the workload
// container's snapshot-control volume at SnapshotControlMountPath/<name>,
// accessed through HostProcPath/<hostPID>/root with RESOLVE_IN_ROOT.
func RemoveContainerControlSentinel(hostPID int, name string) error {
	return RemoveContainerControlSentinelAt(HostProcPath, hostPID, name)
}

// RemoveContainerControlSentinelAt removes a sentinel from the workload
// container's snapshot-control volume through procRoot/<hostPID>/root.
func RemoveContainerControlSentinelAt(procRoot string, hostPID int, name string) error {
	if name == "" || name != filepath.Base(name) || name == "." || name == ".." {
		return fmt.Errorf("invalid control sentinel name %q", name)
	}
	dir, err := openContainerControlDir(procRoot, hostPID)
	if err != nil {
		return fmt.Errorf("control sentinel %q: %w", name, err)
	}
	defer dir.Close()
	if err := unix.Unlinkat(int(dir.Fd()), name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("remove control sentinel %s in %s: %w", name, dir.Name(), err)
	}
	return nil
}

func removeSentinelInDir(dir, name string) error {
	if name == "" || name != filepath.Base(name) || name == "." || name == ".." {
		return fmt.Errorf("invalid control sentinel name %q", name)
	}
	dirFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("control sentinel dir %s: %w", dir, err)
	}
	defer unix.Close(dirFD)
	if err := unix.Unlinkat(dirFD, name, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("remove control sentinel %s/%s: %w", dir, name, err)
	}
	return nil
}

// ReadControlSentinelInDir reads up to maxBytes from a regular sentinel file in
// dir using O_RDONLY|O_NOFOLLOW|O_NONBLOCK so a FIFO or symlink placed in a
// container-writable control volume can never block or escape the directory.
func ReadControlSentinelInDir(dir, name string, maxBytes int64) ([]byte, error) {
	if name == "" || name != filepath.Base(name) || name == "." || name == ".." {
		return nil, fmt.Errorf("invalid control sentinel name %q", name)
	}
	dirFD, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("control sentinel dir %s: %w", dir, err)
	}
	defer unix.Close(dirFD)
	return readRegularFileFromDirFD(dirFD, dir, name, maxBytes)
}

// ReadControlSentinelInRoot reads up to maxBytes from SnapshotControlMountPath/<name>
// confined inside rootFS via RESOLVE_IN_ROOT without blocking on FIFOs or following
// a symlink on the sentinel leaf.
func ReadControlSentinelInRoot(rootFS, name string, maxBytes int64) ([]byte, error) {
	if name == "" || name != filepath.Base(name) || name == "." || name == ".." {
		return nil, fmt.Errorf("invalid control sentinel name %q", name)
	}
	rootFD, err := unix.Open(rootFS, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open container root %s: %w", rootFS, err)
	}
	defer unix.Close(rootFD)
	relDir := strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/")
	dirFD, err := unix.Openat2(rootFD, relDir, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, fmt.Errorf("open %s in container root %s: %w", podcontract.SnapshotControlMountPath, rootFS, err)
	}
	defer unix.Close(dirFD)
	return readRegularFileFromDirFD(dirFD, filepath.Join(rootFS, relDir), name, maxBytes)
}

func readRegularFileFromDirFD(dirFD int, dirLabel, name string, maxBytes int64) ([]byte, error) {
	fd, err := unix.Openat(dirFD, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("open control sentinel %s in %s: %w", name, dirLabel, err)
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dirLabel, name))
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat control sentinel %s in %s: %w", name, dirLabel, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("control sentinel %s in %s is not a regular file", name, dirLabel)
	}
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("control sentinel %s in %s exceeds %d bytes", name, dirLabel, maxBytes)
	}
	return io.ReadAll(io.LimitReader(f, maxBytes))
}
