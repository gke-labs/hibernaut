// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestRunActionInheritsJobFileEnvironment(t *testing.T) {
	trace := filepath.Join(t.TempDir(), "trace")
	installFakeCUDAHelper(t, "printf '%s' \"$CUDA_CHECKPOINT_JOB_FILE\" > \""+trace+"\"\n")
	t.Setenv(JobFileEnv, podcontract.CUDAJobFilePath)

	if err := restoreProcess(context.Background(), 11, "", cudaCheckpointHelperBinary, logr.Discard()); err != nil {
		t.Fatalf("restoreProcess() error = %v", err)
	}
	content, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(content), podcontract.CUDAJobFilePath; got != want {
		t.Fatalf("helper environment = %q, want %q", got, want)
	}
}

func TestRunActionWithJobFileUsesPinnedHelperFDAndNeverContainerFallback(t *testing.T) {
	tempDir := t.TempDir()
	poisonMarker := filepath.Join(tempDir, "poison-executed")
	poisonHelper := filepath.Join(tempDir, "container-cuda-checkpoint-helper")
	poisonScript := "#!/bin/sh\necho POISON > \"" + poisonMarker + "\"\nexit 42\n"
	if err := os.WriteFile(poisonHelper, []byte(poisonScript), 0o700); err != nil {
		t.Fatal(err)
	}
	origDefault := cudaCheckpointHelperBinary
	cudaCheckpointHelperBinary = poisonHelper
	t.Cleanup(func() { cudaCheckpointHelperBinary = origDefault })

	traceFile := filepath.Join(tempDir, "pinned-args.txt")
	pinnedHelper := filepath.Join(tempDir, "pinned-helper")
	pinnedScript := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"" + traceFile + "\"\nexit 0\n"
	if err := os.WriteFile(pinnedHelper, []byte(pinnedScript), 0o700); err != nil {
		t.Fatal(err)
	}
	pinnedFile, err := os.Open(pinnedHelper)
	if err != nil {
		t.Fatal(err)
	}
	defer pinnedFile.Close()
	pinnedFDPath := fmt.Sprintf("/proc/self/fd/%d", pinnedFile.Fd())

	if err := ValidatePinnedHelperFDPath(pinnedFDPath); err != nil {
		t.Fatalf("ValidatePinnedHelperFDPath(%q) unexpected error: %v", pinnedFDPath, err)
	}
	for _, bad := range []string{"", "/usr/local/bin/cuda-checkpoint-helper", "/proc/self/fd/", "/proc/self/fd/not-an-int", "/proc/self/fd/999999"} {
		if err := ValidatePinnedHelperFDPath(bad); err == nil {
			t.Fatalf("ValidatePinnedHelperFDPath(%q) succeeded, want error", bad)
		}
	}

	// Empty helper path must fail closed instead of falling back to poisonHelper.
	if err := restoreWithJobFile(context.Background(), 55, "/snapshot-control/cuda-checkpoint-job", "", logr.Discard()); err == nil {
		t.Fatal("restoreWithJobFile with empty helperBinaryPath succeeded, want fail-closed error")
	}
	if err := unlockWithJobFile(context.Background(), 55, "/snapshot-control/cuda-checkpoint-job", "", logr.Discard()); err == nil {
		t.Fatal("unlockWithJobFile with empty helperBinaryPath succeeded, want fail-closed error")
	}
	if err := runActionWithJobFile(context.Background(), 55, actionRestore, "/snapshot-control/cuda-checkpoint-job", "", logr.Discard()); err == nil {
		t.Fatal("runActionWithJobFile with empty helperBinaryPath succeeded, want fail-closed error")
	}

	// Pinned /proc/self/fd/<N> helper must execute via ExtraFiles with --job-file and never touch poisonHelper.
	if err := restoreWithJobFile(context.Background(), 55, "/snapshot-control/cuda-checkpoint-job", pinnedFDPath, logr.Discard()); err != nil {
		t.Fatalf("restoreWithJobFile(pinnedFD): %v", err)
	}
	if err := unlockWithJobFile(context.Background(), 55, "/snapshot-control/cuda-checkpoint-job", pinnedFDPath, logr.Discard()); err != nil {
		t.Fatalf("unlockWithJobFile(pinnedFD): %v", err)
	}
	if _, statErr := os.Stat(poisonMarker); !os.IsNotExist(statErr) {
		t.Fatalf("container fallback helper was executed! statErr=%v", statErr)
	}
	gotTrace, err := os.ReadFile(traceFile)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(gotTrace)), "\n")
	if len(lines) != 2 ||
		!strings.Contains(lines[0], "--action restore --pid 55 --job-file /snapshot-control/cuda-checkpoint-job") ||
		!strings.Contains(lines[1], "--action unlock --pid 55 --job-file /snapshot-control/cuda-checkpoint-job") {
		t.Fatalf("unexpected pinned helper invocations: %q", lines)
	}
}
