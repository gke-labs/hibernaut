// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

func lockWithJobFile(ctx context.Context, pid int, jobFile string, log logr.Logger) error {
	_, err := lockWithJobFileTimed(ctx, pid, jobFile, log)
	return err
}

func lockWithJobFileTimed(ctx context.Context, pid int, jobFile string, log logr.Logger) (time.Duration, error) {
	if jobFile == "" {
		return lockTimed(ctx, pid, log)
	}
	return runActionWithJobFileTimed(ctx, pid, actionLock, jobFile, cudaCheckpointHelperBinary, log)
}

func checkpointWithJobFile(ctx context.Context, pid int, jobFile string, log logr.Logger) error {
	_, err := checkpointWithJobFileTimed(ctx, pid, jobFile, log)
	return err
}

func checkpointWithJobFileTimed(ctx context.Context, pid int, jobFile string, log logr.Logger) (time.Duration, error) {
	if jobFile == "" {
		return checkpointTimed(ctx, pid, log)
	}
	return runActionWithJobFileTimed(ctx, pid, actionCheckpoint, jobFile, cudaCheckpointHelperBinary, log)
}

func restoreWithJobFile(ctx context.Context, pid int, jobFile, helperBinaryPath string, log logr.Logger) error {
	if strings.TrimSpace(helperBinaryPath) == "" {
		return fmt.Errorf("cuda-checkpoint-helper binary path is required for %s", actionRestore)
	}
	if jobFile == "" {
		return runAction(ctx, pid, actionRestore, "", helperBinaryPath, !isProcSelfFDPath(helperBinaryPath), log)
	}
	return runActionWithJobFile(ctx, pid, actionRestore, jobFile, helperBinaryPath, log)
}

func unlockWithJobFile(ctx context.Context, pid int, jobFile, helperBinaryPath string, log logr.Logger) error {
	if strings.TrimSpace(helperBinaryPath) == "" {
		return fmt.Errorf("cuda-checkpoint-helper binary path is required for %s", actionUnlock)
	}
	if jobFile == "" {
		return runAction(ctx, pid, actionUnlock, "", helperBinaryPath, !isProcSelfFDPath(helperBinaryPath), log)
	}
	return runActionWithJobFile(ctx, pid, actionUnlock, jobFile, helperBinaryPath, log)
}

func runActionWithJobFile(ctx context.Context, pid int, action, jobFile, helperBinaryPath string, log logr.Logger) error {
	_, err := runActionWithJobFileTimed(ctx, pid, action, jobFile, helperBinaryPath, log)
	return err
}

func runActionWithJobFileTimed(ctx context.Context, pid int, action, jobFile, helperBinaryPath string, log logr.Logger) (time.Duration, error) {
	if strings.TrimSpace(helperBinaryPath) == "" {
		return 0, fmt.Errorf("cuda-checkpoint-helper binary path is required for action %s", action)
	}
	args := []string{"--action", action, "--pid", strconv.Itoa(pid)}
	if action == actionLock {
		args = append(args, "--timeout", strconv.Itoa(lockTimeoutMs(ctx)))
	}
	args = append(args, "--job-file", jobFile)
	cmd, closeCmd := CommandWithLoaderInhibitCache(ctx, helperBinaryPath, args...)
	defer closeCmd()
	cmd.Env = scrubbedCUDAHelperEnvWithContext(ctx, jobFile)
	if !isProcSelfFDPath(helperBinaryPath) {
		snapshotruntime.SetProcessGroupCancellation(cmd, helperWaitDelay)
	}
	details := snapshotruntime.ProcessDetails{
		ObservedPID:   pid,
		OutermostPID:  pid,
		InnermostPID:  pid,
		NamespacePIDs: []int{pid},
	}
	if process, err := snapshotruntime.ReadProcessDetails("/proc", pid); err == nil {
		details = process
	}
	start := time.Now()
	output, err := cmd.CombinedOutput()
	duration := time.Since(start)
	out := strings.TrimSpace(string(output))
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		log.Error(err, "cuda-checkpoint-helper command failed",
			"pid", pid,
			"outermost_pid", details.OutermostPID,
			"innermost_pid", details.InnermostPID,
			"cmdline", details.Cmdline,
			"action", action,
			"duration", duration,
			"elapsed_ms", duration.Milliseconds(),
			"output", out,
		)
		return duration, fmt.Errorf("cuda-checkpoint-helper %v failed for pid %d after %s: %w (output: %s)", args, pid, duration, err, out)
	}
	log.V(1).Info("cuda-checkpoint-helper command succeeded",
		"pid", pid,
		"outermost_pid", details.OutermostPID,
		"innermost_pid", details.InnermostPID,
		"cmdline", details.Cmdline,
		"action", action,
		"duration", duration,
		"elapsed_ms", duration.Milliseconds(),
		"output", out,
	)
	return duration, nil
}
