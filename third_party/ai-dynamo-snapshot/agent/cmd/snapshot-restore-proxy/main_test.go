// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const proxyTestHelperEnv = "SNAPSHOT_RESTORE_PROXY_TEST_HELPER"

func TestMainHelperProcess(t *testing.T) {
	if os.Getenv(proxyTestHelperEnv) != "1" {
		return
	}
	main()
}

func runProxyMainSubprocess(t *testing.T, controlDir string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMainHelperProcess$")
	env := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, podcontract.SnapshotControlDirEnv+"=") ||
			strings.HasPrefix(kv, podcontract.ColdRestartCommandEnv+"=") ||
			strings.HasPrefix(kv, proxyTestHelperEnv+"=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env,
		proxyTestHelperEnv+"=1",
		podcontract.SnapshotControlDirEnv+"="+controlDir,
	)
	cmd.Env = env
	return cmd
}

func exitCodeFromWaitErr(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected *exec.ExitError, got %T: %v", err, err)
	}
	return exitErr.ExitCode()
}

func TestSnapshotRestoreProxyMainSpentRestoreExitsNotRepeatable(t *testing.T) {
	controlDir := t.TempDir()
	failedPath := filepath.Join(controlDir, podcontract.RestoreFailedFile)
	if err := os.WriteFile(failedPath, []byte("restore failed\n"), 0o644); err != nil {
		t.Fatalf("write restore-failed sentinel: %v", err)
	}

	cmd := runProxyMainSubprocess(t, controlDir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	code := exitCodeFromWaitErr(t, cmd.Run())
	if code != podcontract.RestoreNotRepeatableExitCode {
		t.Fatalf("exit code = %d, want %d (stderr=%s)", code, podcontract.RestoreNotRepeatableExitCode, stderr.String())
	}
	if !strings.Contains(stderr.String(), "restore_already_spent") {
		t.Fatalf("expected restore_already_spent log in stderr, got: %s", stderr.String())
	}
}

func TestSnapshotRestoreProxyMainInvalidControlDirExitsError(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("file"), 0o644); err != nil {
		t.Fatalf("write regular file: %v", err)
	}

	cmd := runProxyMainSubprocess(t, notADir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	code := exitCodeFromWaitErr(t, cmd.Run())
	if code != podcontract.RestoreProxyErrorExitCode {
		t.Fatalf("exit code = %d, want %d (stderr=%s)", code, podcontract.RestoreProxyErrorExitCode, stderr.String())
	}
}

func TestSnapshotRestoreProxyMainHandlesForwardedSIGTERMWhileWaiting(t *testing.T) {
	controlDir := t.TempDir()
	cmd := runProxyMainSubprocess(t, controlDir)
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		t.Fatalf("StderrPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	ready := make(chan string, 1)
	go func() {
		buf := make([]byte, 4096)
		var out strings.Builder
		for {
			n, rerr := stderrPipe.Read(buf)
			if n > 0 {
				out.Write(buf[:n])
				if strings.Contains(out.String(), "Waiting for restore") {
					select {
					case ready <- out.String():
					default:
					}
				}
			}
			if rerr != nil {
				select {
				case ready <- out.String():
				default:
				}
				return
			}
		}
	}()

	select {
	case out := <-ready:
		if !strings.Contains(out, "Waiting for restore") {
			t.Fatalf("helper exited before waiting log: %s", out)
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for snapshot-restore-proxy startup log")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("Signal(SIGTERM): %v", err)
	}

	waitDone := make(chan error, 1)
	go func() { waitDone <- cmd.Wait() }()

	select {
	case waitErr := <-waitDone:
		code := exitCodeFromWaitErr(t, waitErr)
		want := 128 + int(syscall.SIGTERM)
		if code != want {
			t.Fatalf("exit code on SIGTERM = %d, want %d", code, want)
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("timed out waiting for snapshot-restore-proxy to exit after SIGTERM")
	}
}
