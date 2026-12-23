// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

func TestCustomStorageBrokerOutsidePIDNamespace(t *testing.T) {
	if os.Getenv("SNAPSHOT_TEST_BROKER_NAMESPACE") == "child" {
		if err := unix.PidfdSendSignal(3, 0, nil, 0); !errors.Is(err, unix.EINVAL) {
			t.Fatalf("signal ancestor namespace broker: %v, want EINVAL", err)
		}
		input := customStorageFlags{
			brokerProcessFD: 3, pageBrokerSocketDirectoryFD: 4, hostProcFD: 4,
			executionFD: 5, cancelFD: 6,
			pageBrokerSocketName: "broker.sock", pageBrokerTransactionID: "restore",
			gpuContext: `{"captured_pids":[12],"visible_devices":["GPU-target"]}`,
		}
		execution, _, err := parseCustomStorageOptions(customStorageTestFlags(t, "--pagebroker-transaction=restore"), input)
		if err != nil {
			t.Fatal(err)
		}
		defer execution.Close()
		poll := []unix.PollFd{{Fd: 3, Events: unix.POLLIN}}
		if n, err := unix.Poll(poll, 0); err != nil || n != 0 {
			t.Fatalf("cannot observe live broker outside namespace: %v, %v", poll, err)
		}
		return
	}
	pidfd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	broker := os.NewFile(uintptr(pidfd), "broker")
	defer broker.Close()
	directory, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	socketFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	socket := os.NewFile(uintptr(socketFD), "execution")
	defer socket.Close()
	cancelRead, cancelWrite, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer cancelRead.Close()
	defer cancelWrite.Close()
	child := exec.Command(os.Args[0], "-test.run=^TestCustomStorageBrokerOutsidePIDNamespace$")
	child.Env = append(os.Environ(), "SNAPSHOT_TEST_BROKER_NAMESPACE=child")
	child.ExtraFiles = []*os.File{broker, directory, socket, cancelRead}
	child.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWPID,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	output, err := child.CombinedOutput()
	if errors.Is(err, syscall.EPERM) {
		t.Skip("user/PID namespace creation is unavailable")
	}
	if err != nil {
		t.Fatalf("inherited broker in child PID namespace: %v\n%s", err, output)
	}
}

var customStorageFlagNames = []string{
	"pagebroker-socket-directory-fd",
	"host-proc-fd",
	"pagebroker-execution-fd",
	"cancel-fd",
	"pagebroker-process-fd",
	"pagebroker-socket-name",
	"gpu-context",
	"pagebroker-transaction",
}

func customStorageTestFlags(t *testing.T, supplied ...string) *flag.FlagSet {
	t.Helper()
	flags := flag.NewFlagSet("nsrestore", flag.ContinueOnError)
	for _, name := range customStorageFlagNames {
		flags.String(name, "", "")
	}
	if err := flags.Parse(supplied); err != nil {
		t.Fatal(err)
	}
	return flags
}

func TestCustomStorageOptionsRequireAllFlags(t *testing.T) {
	input := customStorageFlags{pageBrokerSocketDirectoryFD: -1, hostProcFD: -1}
	execution, hostProc, err := parseCustomStorageOptions(customStorageTestFlags(t), input)
	if err != nil || execution != nil || hostProc != nil {
		t.Fatalf("omitted CustomStorage options = %v, %v, %v", execution, hostProc, err)
	}
	for _, name := range customStorageFlagNames {
		t.Run(name, func(t *testing.T) {
			flags := customStorageTestFlags(t, "--"+name+"=")
			if _, _, err := parseCustomStorageOptions(flags, input); err == nil || !strings.Contains(err.Error(), "CustomStorage requires") {
				t.Fatalf("incomplete options with --%s: %v", name, err)
			}
		})
	}
}

func TestCustomStorageOptionsValidateDescriptors(t *testing.T) {
	directory, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	file, err := os.Create(filepath.Join(t.TempDir(), "file"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	for _, kind := range []string{"directory", "closed", "socket-file", "host-proc-file", "execution-file", "cancel-file", "broker-file", "malformed-context"} {
		t.Run(kind, func(t *testing.T) {
			socketSource, procSource := directory, directory
			if kind == "socket-file" {
				socketSource = file
			}
			if kind == "host-proc-file" {
				procSource = file
			}
			socketFD, err := unix.Dup(int(socketSource.Fd()))
			if err != nil {
				t.Fatal(err)
			}
			procFD, err := unix.Dup(int(procSource.Fd()))
			if err != nil {
				unix.Close(socketFD)
				t.Fatal(err)
			}
			executionFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			cancelRead, cancelWrite, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer cancelRead.Close()
			defer cancelWrite.Close()
			brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
			if err != nil {
				t.Fatal(err)
			}
			input := customStorageFlags{
				pageBrokerSocketDirectoryFD: socketFD,
				hostProcFD:                  procFD,
				executionFD:                 executionFD,
				cancelFD:                    int(cancelRead.Fd()),
				brokerProcessFD:             brokerFD,
				pageBrokerSocketName:        "broker.sock",
				pageBrokerTransactionID:     "restore",
				gpuContext:                  `{"captured_pids":[12],"visible_devices":["GPU-target"]}`,
			}
			if kind == "malformed-context" {
				input.gpuContext = "{"
			}
			if kind == "execution-file" {
				input.executionFD = int(file.Fd())
			}
			if kind == "broker-file" {
				input.brokerProcessFD = int(file.Fd())
			}
			if kind == "cancel-file" {
				input.cancelFD = int(file.Fd())
			}
			if kind == "closed" {
				unix.Close(socketFD)
			}
			flags := customStorageTestFlags(t, "--pagebroker-transaction=restore")
			execution, hostProc, err := parseCustomStorageOptions(flags, input)
			if err != nil {
				unix.Close(brokerFD)
				if kind != "closed" {
					unix.Close(socketFD)
				}
				unix.Close(procFD)
				unix.Close(executionFD)
				switch kind {
				case "closed":
					if !errors.Is(err, unix.EBADF) {
						t.Fatalf("closed descriptor: %v, want EBADF", err)
					}
				case "socket-file", "host-proc-file", "execution-file", "cancel-file":
					if !strings.Contains(err.Error(), "descriptor type") {
						t.Fatalf("regular-file descriptor: %v", err)
					}
				case "broker-file":
					if !errors.Is(err, unix.EBADF) {
						t.Fatalf("broker descriptor: %v", err)
					}
				case "malformed-context":
					var syntaxErr *json.SyntaxError
					if !errors.As(err, &syntaxErr) {
						t.Fatalf("malformed GPU context: %v", err)
					}
				default:
					t.Fatal(err)
				}
				return
			}
			defer execution.Close()
			defer hostProc.Close()
			if kind != "directory" {
				t.Fatalf("accepted %s", kind)
			}
			for _, descriptor := range []int{socketFD, procFD, executionFD, int(cancelRead.Fd()), brokerFD} {
				flags, err := unix.FcntlInt(uintptr(descriptor), unix.F_GETFD, 0)
				if err != nil || flags&unix.FD_CLOEXEC == 0 {
					t.Fatalf("descriptor %d is not close-on-exec: %v", descriptor, err)
				}
			}
		})
	}
}

func TestRestoreRequiresStagingMntNsFDFlag(t *testing.T) {
	if rawArgs := os.Getenv("SNAPSHOT_TEST_NSRESTORE_STAGING_REQ"); rawArgs != "" {
		os.Args = append([]string{"nsrestore"}, strings.Split(rawArgs, "|")...)
		main()
		return
	}

	ckptDir := t.TempDir()
	for _, tc := range []struct {
		name string
		args string
		want string
	}{
		{
			name: "missing_staging_mntns_fd",
			args: "--checkpoint-path=" + ckptDir,
			want: "--staging-mntns-fd (>= 3) is required for restore",
		},
		{
			name: "low_staging_mntns_fd",
			args: "--checkpoint-path=" + ckptDir + "|--staging-mntns-fd=2",
			want: "--staging-mntns-fd must be >= 3",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreRequiresStagingMntNsFDFlag$")
			cmd.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_STAGING_REQ="+tc.args)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("expected %s to fail closed, succeeded:\n%s", tc.name, out)
			}
			if !strings.Contains(string(out), tc.want) {
				t.Fatalf("output %q missing expected refusal %q", string(out), tc.want)
			}
		})
	}
}

func TestNSRestoreSignalAndCancelFDContext(t *testing.T) {
	if os.Getenv("SNAPSHOT_TEST_NSRESTORE_SIGTERM") == "child" {
		cgBase := os.Getenv("SNAPSHOT_TEST_CG_BASE")
		targetLeaf := os.Getenv("SNAPSHOT_TEST_TARGET_LEAF")
		procRoot := os.Getenv("SNAPSHOT_TEST_PROC_ROOT")

		sigCtx, stopSignals := nsrestoreSignalContext()
		defer stopSignals()

		cancelRead, cancelWrite, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer cancelWrite.Close()
		mergedCtx, stopCancel := cancellationContext(sigCtx, cancelRead)
		defer stopCancel()

		fmt.Println("READY_FOR_SIGTERM")
		// FixupRestoredProcWithOptions freezes targetLeaf (whose cgroup.events stays
		// frozen 0) and blocks until mergedCtx is canceled by SIGTERM, then runs its
		// defer cleanup (cgroup.kill=1 and cgroup.freeze=0).
		_ = snapshotruntime.FixupRestoredProcWithOptions(mergedCtx, snapshotruntime.FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: 30 * time.Second,
			ProcRoot:      procRoot,
		}, logr.Discard())
		fmt.Println("DEFER_RAN")
		return
	}

	t.Run("cancelFD triggers cancellation while signal context remains active", func(t *testing.T) {
		parentCtx, cancelParent := context.WithCancel(context.Background())
		defer cancelParent()

		cancelRead, cancelWrite, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := cancellationContext(parentCtx, cancelRead)
		defer stop()

		if err := cancelWrite.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for cancelFD EOF to cancel context")
		}
	})

	t.Run("parent signal context cancels merged cancelFD context cleanly", func(t *testing.T) {
		parentCtx, cancelParent := context.WithCancel(context.Background())
		cancelRead, cancelWrite, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer cancelWrite.Close()

		ctx, stop := cancellationContext(parentCtx, cancelRead)
		defer stop()

		cancelParent()
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for parent context cancellation to propagate")
		}
	})

	t.Run("SIGTERM cancels nsrestoreSignalContext and runs FixupRestoredProcWithOptions defers", func(t *testing.T) {
		cgBase := t.TempDir()
		targetLeaf := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podsig.slice/cri-containerd-app.scope"
		leafDir := filepath.Join(cgBase, targetLeaf)
		if err := os.MkdirAll(leafDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.kill"), []byte("0"), 0o644); err != nil {
			t.Fatal(err)
		}
		// Keep frozen 0 so FixupRestoredProcWithOptions blocks until SIGTERM arrives.
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Provide a synthetic misaligned procfs so FixupRestoredProcWithOptions
		// never short-circuits when tests run as UID 0 in a container PID namespace
		// where /proc/1/ns/pid is readable and matches /proc/self/ns/pid.
		procRoot := t.TempDir()
		for _, sub := range []string{"self/ns", "1/ns"} {
			if err := os.MkdirAll(filepath.Join(procRoot, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/ns/pid"), []byte("self"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "1/ns/pid"), []byte("init"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/mountinfo"), nil, 0o644); err != nil {
			t.Fatal(err)
		}

		child := exec.Command(os.Args[0], "-test.run=^TestNSRestoreSignalAndCancelFDContext$")
		child.Env = append(os.Environ(),
			"SNAPSHOT_TEST_NSRESTORE_SIGTERM=child",
			"SNAPSHOT_TEST_CG_BASE="+cgBase,
			"SNAPSHOT_TEST_TARGET_LEAF="+targetLeaf,
			"SNAPSHOT_TEST_PROC_ROOT="+procRoot,
		)
		stdout, err := child.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		var stderrBuf strings.Builder
		child.Stderr = &stderrBuf
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}

		// Wait until child has registered SIGTERM and written cgroup.freeze=1.
		deadline := time.Now().Add(5 * time.Second)
		sawFreeze := false
		for time.Now().Before(deadline) {
			raw, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
			if strings.TrimSpace(string(raw)) == "1" {
				sawFreeze = true
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !sawFreeze {
			_ = child.Process.Kill()
			_ = child.Wait()
			t.Fatalf("child never set cgroup.freeze=1; stderr=%s", stderrBuf.String())
		}

		if err := child.Process.Signal(syscall.SIGTERM); err != nil {
			_ = child.Process.Kill()
			_ = child.Wait()
			t.Fatalf("send SIGTERM to child: %v", err)
		}

		outBytes := make([]byte, 256)
		var out strings.Builder
		for {
			n, rErr := stdout.Read(outBytes)
			if n > 0 {
				out.Write(outBytes[:n])
			}
			if rErr != nil {
				break
			}
		}
		if err := child.Wait(); err != nil {
			t.Fatalf("child exited with error after graceful SIGTERM: %v\nstdout=%s\nstderr=%s", err, out.String(), stderrBuf.String())
		}
		if !strings.Contains(out.String(), "DEFER_RAN") {
			t.Fatalf("child did not run graceful unwind after SIGTERM; stdout=%s", out.String())
		}
		gotKill, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.kill"))
		if strings.TrimSpace(string(gotKill)) != "1" {
			t.Fatalf("expected cgroup.kill=1 after SIGTERM unwind, got %q", string(gotKill))
		}
		gotFreeze, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
		if strings.TrimSpace(string(gotFreeze)) != "0" {
			t.Fatalf("expected cgroup.freeze=0 after SIGTERM unwind, got %q", string(gotFreeze))
		}
	})
}

func TestExtractCRIUTmpfsFDFlag(t *testing.T) {
	if mode := os.Getenv("SNAPSHOT_TEST_NSRESTORE_TMPFS_HELPER"); mode != "" {
		os.Args = []string{"nsrestore", mode}
		main()
		return
	}

	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "shm/nested",
		Typeflag: tar.TypeDir,
		Mode:     0o755,
	}); err != nil {
		t.Fatal(err)
	}
	payload := []byte("criu-tmpfs-flag-payload\n")
	if err := tw.WriteHeader(&tar.Header{
		Name:     "shm/nested/data.bin",
		Typeflag: tar.TypeReg,
		Mode:     0o640,
		Size:     int64(len(payload)),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatal(err)
	}

	targetDir := t.TempDir()
	dirFile, err := os.Open(targetDir)
	if err != nil {
		t.Fatal(err)
	}
	defer dirFile.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestExtractCRIUTmpfsFDFlag$")
	cmd.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_TMPFS_HELPER=--extract-criu-tmpfs-fd=3")
	cmd.Stdin = bytes.NewReader(buf.Bytes())
	cmd.ExtraFiles = []*os.File{dirFile}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("nsrestore --extract-criu-tmpfs-fd=3 failed: %v\n%s", err, out)
	}
	got, err := os.ReadFile(filepath.Join(targetDir, "shm/nested/data.bin"))
	if err != nil {
		t.Fatalf("read extracted file: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("extracted payload = %q, want %q", got, payload)
	}

	// Descriptor < 3 must fail closed.
	badLow := exec.Command(os.Args[0], "-test.run=^TestExtractCRIUTmpfsFDFlag$")
	badLow.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_TMPFS_HELPER=--extract-criu-tmpfs-fd=2")
	if out, err := badLow.CombinedOutput(); err == nil {
		t.Fatalf("expected --extract-criu-tmpfs-fd=2 to fail, succeeded: %s", out)
	}

	// Non-directory FD must fail closed.
	regPath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(regPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	regFile, err := os.Open(regPath)
	if err != nil {
		t.Fatal(err)
	}
	defer regFile.Close()
	badFile := exec.Command(os.Args[0], "-test.run=^TestExtractCRIUTmpfsFDFlag$")
	badFile.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_TMPFS_HELPER=--extract-criu-tmpfs-fd=3")
	badFile.Stdin = bytes.NewReader(buf.Bytes())
	badFile.ExtraFiles = []*os.File{regFile}
	if out, err := badFile.CombinedOutput(); err == nil {
		t.Fatalf("expected non-directory FD to fail closed, succeeded: %s", out)
	}
}

func TestHostCgroupFDValidation(t *testing.T) {
	if rawArgs := os.Getenv("SNAPSHOT_TEST_NSRESTORE_HOST_CGROUP_FD"); rawArgs != "" {
		os.Args = append([]string{"nsrestore"}, strings.Split(rawArgs, "|")...)
		main()
		return
	}

	ckptDir := t.TempDir()
	lowCmd := exec.Command(os.Args[0], "-test.run=^TestHostCgroupFDValidation$")
	lowCmd.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_HOST_CGROUP_FD=--checkpoint-path="+ckptDir+"|--host-cgroup-fd=2")
	if out, err := lowCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "--host-cgroup-fd must be >= 3") {
		t.Fatalf("expected --host-cgroup-fd=2 to fail closed, err=%v out=%s", err, out)
	}

	regPath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(regPath, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	regFile, err := os.Open(regPath)
	if err != nil {
		t.Fatal(err)
	}
	defer regFile.Close()

	nonDirCmd := exec.Command(os.Args[0], "-test.run=^TestHostCgroupFDValidation$")
	nonDirCmd.Env = append(os.Environ(), "SNAPSHOT_TEST_NSRESTORE_HOST_CGROUP_FD=--checkpoint-path="+ckptDir+"|--host-cgroup-fd=3")
	nonDirCmd.ExtraFiles = []*os.File{regFile}
	if out, err := nonDirCmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "--host-cgroup-fd 3 is not a directory") {
		t.Fatalf("expected regular-file --host-cgroup-fd=3 to fail closed, err=%v out=%s", err, out)
	}
}

func TestRunFixupRestoredProcExitCodes(t *testing.T) {
	t.Run("ErrRestoredProcGone returns ExitCodeRestoredProcGone", func(t *testing.T) {
		origFn := fixupRestoredProcFunc
		t.Cleanup(func() { fixupRestoredProcFunc = origFn })
		fixupRestoredProcFunc = func(context.Context, snapshotruntime.FixupRestoredProcOptions, logr.Logger) error {
			return fmt.Errorf("%w: stat /proc/1/ns/pid after remount: %w", snapshotruntime.ErrRestoredProcGone, unix.ENOENT)
		}

		code := runFixupRestoredProc(context.Background(), snapshotruntime.FixupRestoredProcOptions{
			CgroupRoot: "/kubepods.slice/pod1/cri-containerd-app.scope",
		}, logr.Discard())
		if code != snapshotruntime.ExitCodeRestoredProcGone {
			t.Fatalf("exit code = %d, want ExitCodeRestoredProcGone (%d)", code, snapshotruntime.ExitCodeRestoredProcGone)
		}
	})

	t.Run("ENOENT on /proc/self/mountinfo stays a hard error returning exit code 1", func(t *testing.T) {
		procRoot := t.TempDir()
		// Populate misaligned ns/pid so isAlreadyAligned returns false, but leave
		// self/mountinfo missing; /proc/self/* errors must remain hard errors (exit 1).
		for _, sub := range []string{"self/ns", "1/ns"} {
			if err := os.MkdirAll(filepath.Join(procRoot, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/ns/pid"), []byte("self"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "1/ns/pid"), []byte("init"), 0o644); err != nil {
			t.Fatal(err)
		}

		code := runFixupRestoredProc(context.Background(), snapshotruntime.FixupRestoredProcOptions{
			CgroupRoot: "/kubepods.slice/pod1/cri-containerd-app.scope",
			ProcRoot:   procRoot,
		}, logr.Discard())
		if code != 1 {
			t.Fatalf("exit code = %d, want 1 for /proc/self/mountinfo ENOENT", code)
		}
	})

	t.Run("non-ENOENT error returns exit code 1", func(t *testing.T) {
		procRoot := t.TempDir()
		for _, sub := range []string{"self/ns", "1/ns"} {
			if err := os.MkdirAll(filepath.Join(procRoot, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/ns/pid"), []byte("self"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "1/ns/pid"), []byte("init"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(procRoot, "self/mountinfo"), nil, 0o644); err != nil {
			t.Fatal(err)
		}

		// Empty CgroupRoot triggers a hard validation refusal (not ENOENT/ESRCH).
		code := runFixupRestoredProc(context.Background(), snapshotruntime.FixupRestoredProcOptions{
			CgroupRoot: "",
			ProcRoot:   procRoot,
		}, logr.Discard())
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
	})

	t.Run("already aligned proc returns exit code 0", func(t *testing.T) {
		procRoot := t.TempDir()
		for _, sub := range []string{"self/ns", "1/ns"} {
			if err := os.MkdirAll(filepath.Join(procRoot, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		nsFile := filepath.Join(procRoot, "self/ns/pid")
		if err := os.WriteFile(nsFile, []byte("same"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(nsFile, filepath.Join(procRoot, "1/ns/pid")); err != nil {
			t.Fatal(err)
		}

		code := runFixupRestoredProc(context.Background(), snapshotruntime.FixupRestoredProcOptions{
			ProcRoot: procRoot,
		}, logr.Discard())
		if code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
	})
}

func TestParseCSVPodIPs(t *testing.T) {
	if got := parseCSVPodIPs(""); got != nil {
		t.Fatalf("empty = %v, want nil", got)
	}
	if got := parseCSVPodIPs(" , "); got != nil {
		t.Fatalf("blank = %v, want nil", got)
	}
	got := parseCSVPodIPs(" 10.0.0.1 , fd00::1 ,, ")
	if len(got) != 2 || got[0] != "10.0.0.1" || got[1] != "fd00::1" {
		t.Fatalf("got = %v, want [10.0.0.1 fd00::1]", got)
	}
}
