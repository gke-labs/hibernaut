// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// GetNetNSInode returns the network namespace inode for a container process via /host/proc.
func GetNetNSInode(pid int) (uint64, error) {
	nsPath := fmt.Sprintf("%s/%d/ns/net", HostProcPath, pid)
	var stat unix.Stat_t
	if err := unix.Stat(nsPath, &stat); err != nil {
		return 0, fmt.Errorf("failed to stat %s: %w", nsPath, err)
	}
	return stat.Ino, nil
}

const namespaceCommandWaitDelay = 2 * time.Second

// CommandInNamespaces runs a host binary in the container's namespaces and root.
// mountNS keeps the mount namespace available if its original process exits, but the
// other namespaces still use pid and require that process to stay alive until entry.
// The caller retains ownership of mountNS and must call closeFiles after the command
// finishes to release the binary and root descriptors opened here.
func CommandInNamespaces(ctx context.Context, pid int, mountNS *os.File, rootPath, binaryPath string) (*exec.Cmd, func(), error) {
	if mountNS == nil {
		return nil, nil, fmt.Errorf("mount namespace fd is required")
	}
	binary, err := os.Open(binaryPath)
	if err != nil {
		return nil, nil, fmt.Errorf("agent binary: %w", err)
	}
	root, err := os.Open(rootPath)
	if err != nil {
		binary.Close()
		return nil, nil, fmt.Errorf("container root: %w", err)
	}
	closeFiles := func() {
		binary.Close()
		root.Close()
	}
	cmd := exec.CommandContext(ctx, "nsenter")
	SetProcessGroupCancellation(cmd, namespaceCommandWaitDelay)
	mountFdPath := InheritFile(cmd, mountNS)
	// Using the binary's inherited descriptor lets it execute after nsenter changes the
	// mount namespace and root, where its original host path may not exist.
	binaryFdPath := InheritFile(cmd, binary)
	rootFdPath := InheritFile(cmd, root)
	cmd.Args = append(cmd.Args,
		"--mount="+mountFdPath, "-t", strconv.Itoa(pid), "-u", "-i", "-n", "-p",
		// CRIU needs the host cgroup namespace. Enter the container root as well
		// as its mount namespace so workload paths resolve inside the container.
		"--root="+rootFdPath, "--wd="+rootFdPath, "--", binaryFdPath,
	)
	return cmd, closeFiles, nil
}

// DefaultCRIUAgentNsenterPath is the installed path of criu-agent-nsenter
// inside hibernaut-agent's read-only root filesystem.
const DefaultCRIUAgentNsenterPath = "/usr/local/libexec/criu-agent-nsenter"

// ConfinedNsenterHelperPath locates criu-agent-nsenter for CommandConfinedInNamespaces.
// Overridable in sandbox tests.
var ConfinedNsenterHelperPath = DefaultCRIUAgentNsenterPath

// AllowUnconfinedNsenterFallbackForTest permits CommandConfinedInNamespaces to fall
// back to CommandInNamespaces only in unit tests that mock nsenter on PATH without
// compiling criu-agent-nsenter. Production callers never set this flag and fail closed.
var AllowUnconfinedNsenterFallbackForTest = false

// CommandConfinedInNamespaces enters the target container's UTS, IPC, network,
// PID, and mount namespaces plus container root via pre-opened descriptors,
// drops all dangerous host capabilities (retaining only CAP_DAC_OVERRIDE),
// and sets PR_SET_NO_NEW_PRIVS=1 before execveat/fexecve of binaryPath.
// Fails closed if ConfinedNsenterHelperPath is missing unless
// AllowUnconfinedNsenterFallbackForTest is explicitly enabled by a unit test.
func CommandConfinedInNamespaces(
	ctx context.Context,
	procRoot string,
	pid int,
	mountNS *os.File,
	rootPath string,
	binaryPath string,
) (*exec.Cmd, func(), error) {
	return commandConfinedInNamespaces(ctx, procRoot, pid, mountNS, rootPath, binaryPath, false)
}

// CommandConfinedInNamespacesWithGuardCap behaves like CommandConfinedInNamespaces
// and additionally retains CAP_SYS_PTRACE across execveat/fexecve so kernel
// ptrace_may_access denies container-root inspection during the post-execve
// dumpable=1 window before the target binary calls prctl(PR_SET_DUMPABLE, 0)
// and drops CAP_SYS_PTRACE itself.
func CommandConfinedInNamespacesWithGuardCap(
	ctx context.Context,
	procRoot string,
	pid int,
	mountNS *os.File,
	rootPath string,
	binaryPath string,
) (*exec.Cmd, func(), error) {
	return commandConfinedInNamespaces(ctx, procRoot, pid, mountNS, rootPath, binaryPath, true)
}

func commandConfinedInNamespaces(
	ctx context.Context,
	procRoot string,
	pid int,
	mountNS *os.File,
	rootPath string,
	binaryPath string,
	keepGuardCapUntilPrctl bool,
) (*exec.Cmd, func(), error) {
	if mountNS == nil {
		return nil, nil, fmt.Errorf("mount namespace fd is required")
	}
	helperPath := ConfinedNsenterHelperPath
	if helperPath == "" {
		helperPath = DefaultCRIUAgentNsenterPath
	}
	if _, err := os.Stat(helperPath); err != nil {
		if AllowUnconfinedNsenterFallbackForTest {
			return CommandInNamespaces(ctx, pid, mountNS, rootPath, binaryPath)
		}
		return nil, nil, fmt.Errorf("confined nsenter helper %s is unavailable (refusing unconfined nsenter fallback): %w", helperPath, err)
	}
	if procRoot == "" {
		procRoot = HostProcPath
	}

	var opened []*os.File
	closeOpened := func() {
		for _, f := range opened {
			_ = f.Close()
		}
	}

	binary, err := os.Open(binaryPath)
	if err != nil {
		return nil, nil, fmt.Errorf("agent binary: %w", err)
	}
	opened = append(opened, binary)

	root, err := os.Open(rootPath)
	if err != nil {
		closeOpened()
		return nil, nil, fmt.Errorf("container root: %w", err)
	}
	opened = append(opened, root)

	nsDir := filepath.Join(procRoot, strconv.Itoa(pid), "ns")
	openNS := func(name string) (*os.File, error) {
		f, oErr := os.Open(filepath.Join(nsDir, name))
		if oErr != nil {
			return nil, fmt.Errorf("open target %s namespace (%s/%s): %w", name, nsDir, name, oErr)
		}
		opened = append(opened, f)
		return f, nil
	}

	pidNS, err := openNS("pid")
	if err != nil {
		closeOpened()
		return nil, nil, err
	}
	utsNS, err := openNS("uts")
	if err != nil {
		closeOpened()
		return nil, nil, err
	}
	ipcNS, err := openNS("ipc")
	if err != nil {
		closeOpened()
		return nil, nil, err
	}
	netNS, err := openNS("net")
	if err != nil {
		closeOpened()
		return nil, nil, err
	}

	cmd := exec.CommandContext(ctx, helperPath)
	SetProcessGroupCancellation(cmd, namespaceCommandWaitDelay)

	pidFD := InheritFileFD(cmd, pidNS)
	utsFD := InheritFileFD(cmd, utsNS)
	ipcFD := InheritFileFD(cmd, ipcNS)
	netFD := InheritFileFD(cmd, netNS)
	mntFD := InheritFileFD(cmd, mountNS)
	rootFD := InheritFileFD(cmd, root)
	execFD := InheritFileFD(cmd, binary)

	args := []string{
		"--pid-ns-fd", strconv.Itoa(pidFD),
		"--uts-ns-fd", strconv.Itoa(utsFD),
		"--ipc-ns-fd", strconv.Itoa(ipcFD),
		"--net-ns-fd", strconv.Itoa(netFD),
		"--mnt-ns-fd", strconv.Itoa(mntFD),
		"--root-fd", strconv.Itoa(rootFD),
		"--drop-caps",
	}
	if keepGuardCapUntilPrctl {
		args = append(args, "--keep-guard-cap-until-prctl")
	}
	args = append(args, "--exec-fd", strconv.Itoa(execFD), "--", binaryPath)
	cmd.Args = append(cmd.Args, args...)
	return cmd, closeOpened, nil
}

// CommandAgentRootedInNamespaces pre-opens the target process's pid, uts, ipc,
// net, and (when pinnedMountNS is nil) mnt namespace descriptors from
// <procRoot>/<pid>/ns/* before exec so there is zero PID reuse race, and
// invokes nsenterHelperPath (criu-agent-nsenter) to enter uts/ipc/net/pid while
// keeping hibernaut-agent's read-only "/" inside a private MS_SLAVE mount
// namespace clone. criu-agent-nsenter replaces stagingMntNsChildFD in place
// with an unshared staging clone before fexecve-ing binaryPath.
func CommandAgentRootedInNamespaces(
	ctx context.Context,
	procRoot string,
	pid int,
	pinnedMountNS *os.File,
	nsenterHelperPath string,
	binaryPath string,
) (*exec.Cmd, int, func(), error) {
	if pid <= 0 {
		return nil, -1, nil, fmt.Errorf("invalid target pid %d", pid)
	}
	if procRoot == "" {
		procRoot = HostProcPath
	}
	if nsenterHelperPath == "" {
		nsenterHelperPath = DefaultCRIUAgentNsenterPath
	}

	var opened []*os.File
	closeOpened := func() {
		for _, f := range opened {
			_ = f.Close()
		}
	}

	binary, err := os.Open(binaryPath)
	if err != nil {
		return nil, -1, nil, fmt.Errorf("agent binary: %w", err)
	}
	opened = append(opened, binary)

	nsDir := filepath.Join(procRoot, strconv.Itoa(pid), "ns")
	openNS := func(name string) (*os.File, error) {
		f, oErr := os.Open(filepath.Join(nsDir, name))
		if oErr != nil {
			return nil, fmt.Errorf("open target %s namespace (%s/%s): %w", name, nsDir, name, oErr)
		}
		opened = append(opened, f)
		return f, nil
	}

	pidNS, err := openNS("pid")
	if err != nil {
		closeOpened()
		return nil, -1, nil, err
	}
	utsNS, err := openNS("uts")
	if err != nil {
		closeOpened()
		return nil, -1, nil, err
	}
	ipcNS, err := openNS("ipc")
	if err != nil {
		closeOpened()
		return nil, -1, nil, err
	}
	netNS, err := openNS("net")
	if err != nil {
		closeOpened()
		return nil, -1, nil, err
	}
	targetMntNS := pinnedMountNS
	if targetMntNS == nil {
		targetMntNS, err = openNS("mnt")
		if err != nil {
			closeOpened()
			return nil, -1, nil, err
		}
	}

	cmd := exec.CommandContext(ctx, nsenterHelperPath)
	SetProcessGroupCancellation(cmd, namespaceCommandWaitDelay)

	pidFD := InheritFileFD(cmd, pidNS)
	utsFD := InheritFileFD(cmd, utsNS)
	ipcFD := InheritFileFD(cmd, ipcNS)
	netFD := InheritFileFD(cmd, netNS)
	mntFD := InheritFileFD(cmd, targetMntNS)
	execFD := InheritFileFD(cmd, binary)

	cmd.Args = append(cmd.Args,
		"--pid-ns-fd", strconv.Itoa(pidFD),
		"--uts-ns-fd", strconv.Itoa(utsFD),
		"--ipc-ns-fd", strconv.Itoa(ipcFD),
		"--net-ns-fd", strconv.Itoa(netFD),
		"--target-mnt-ns-fd", strconv.Itoa(mntFD),
		"--exec-fd", strconv.Itoa(execFD),
		"--", binaryPath,
	)
	return cmd, mntFD, closeOpened, nil
}

// InheritFile passes file to cmd's child as an extra descriptor and returns the
// /proc/self/fd path that refers to it there. The caller retains file ownership.
func InheritFile(cmd *exec.Cmd, file *os.File) string {
	return fmt.Sprintf("/proc/self/fd/%d", InheritFileFD(cmd, file))
}

// InheritFileFD passes file to cmd's child as an extra descriptor and returns
// its numeric descriptor in the child process. The caller retains file ownership.
func InheritFileFD(cmd *exec.Cmd, file *os.File) int {
	fd := 3 + len(cmd.ExtraFiles)
	cmd.ExtraFiles = append(cmd.ExtraFiles, file)
	return fd
}
