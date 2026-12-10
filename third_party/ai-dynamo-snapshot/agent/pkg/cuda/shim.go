// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"debug/elf"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

const (
	scrubbedHelperPathEnv      = "PATH=/usr/local/bin:/snapshot-binaries:/tmp/snapshot-binaries:/usr/sbin:/usr/bin:/sbin:/bin"
	scrubbedHelperLDLibPathEnv = "LD_LIBRARY_PATH=/usr/local/nvidia/lib64"
	bundledLoaderAbsPath       = "/tmp/snapshot-binaries/libc/ld-linux-x86-64.so.2"
	bundledLoaderLibraryPath   = "/snapshot-binaries/libc:/snapshot-binaries/lib:/tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib:/usr/local/nvidia/lib64"
)

type jobFileContextKey struct{}

// WithJobFile returns a derived context carrying a per-operation CUDA
// checkpoint launch-job file path for cuda-checkpoint-helper without mutating
// process-global environment variables.
func WithJobFile(ctx context.Context, jobFile string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(jobFile) == "" {
		return ctx
	}
	return context.WithValue(ctx, jobFileContextKey{}, jobFile)
}

func jobFileFromContextOrEnv(ctx context.Context) string {
	if ctx != nil {
		if jf, ok := ctx.Value(jobFileContextKey{}).(string); ok && strings.TrimSpace(jf) != "" {
			return jf
		}
	}
	if jf, ok := os.LookupEnv(JobFileEnv); ok && jf != "" {
		return jf
	}
	return ""
}

var (
	pinnedLoaderMu     sync.RWMutex
	pinnedLoaderFDPath string
)

// SetPinnedLoaderFDPath registers an open /proc/self/fd/<N> descriptor for the
// bundled ld-linux-x86-64.so.2 interpreter before CRIU restore runs so helper
// invocations afterwards remain pinned to that exact loader inode with
// --inhibit-cache. The returned function clears the registration.
func SetPinnedLoaderFDPath(fdPath string) func() {
	pinnedLoaderMu.Lock()
	prev := pinnedLoaderFDPath
	pinnedLoaderFDPath = fdPath
	pinnedLoaderMu.Unlock()
	return func() {
		pinnedLoaderMu.Lock()
		pinnedLoaderFDPath = prev
		pinnedLoaderMu.Unlock()
	}
}

func getPinnedLoaderFDPath() string {
	pinnedLoaderMu.RLock()
	defer pinnedLoaderMu.RUnlock()
	return pinnedLoaderFDPath
}

// CommandWithLoaderInhibitCache inspects binaryPath and, when it is a dynamically
// linked ELF executable using a glibc ld-linux interpreter, invokes that loader
// directly with --inhibit-cache so /etc/ld.so.cache is never consulted even as
// defense-in-depth behind mount-namespace masking. When loaderPath or binaryPath
// is an O_CLOEXEC /proc/self/fd/<N> descriptor opened before CRIU restore, the
// descriptor is duplicated into cmd.ExtraFiles so it survives execve into
// user-space ld-linux without FD collisions; the returned cleanup function
// closes any duplicated parent descriptors after the command finishes.
func CommandWithLoaderInhibitCache(ctx context.Context, binaryPath string, args ...string) (*exec.Cmd, func()) {
	noop := func() {}
	if interp, ok := elfGlibcInterpreter(binaryPath); ok {
		loaderPath := interp
		if pinned := getPinnedLoaderFDPath(); pinned != "" && interp == bundledLoaderAbsPath {
			if _, err := os.Stat(pinned); err == nil {
				loaderPath = pinned
			}
		}
		if _, err := os.Stat(loaderPath); err == nil {
			var opened []*os.File
			closeOpened := func() {
				for _, f := range opened {
					_ = f.Close()
				}
			}
			cmd := exec.CommandContext(ctx, loaderPath)
			childLoaderPath := loaderPath
			if isProcSelfFDPath(loaderPath) {
				lf, err := os.Open(loaderPath)
				if err != nil {
					closeOpened()
					return exec.CommandContext(ctx, binaryPath, args...), noop
				}
				opened = append(opened, lf)
				childLoaderPath = snapshotruntime.InheritFile(cmd, lf)
				cmd.Path = childLoaderPath
			}
			childBinaryPath := binaryPath
			if isProcSelfFDPath(binaryPath) {
				bf, err := os.Open(binaryPath)
				if err != nil {
					closeOpened()
					return exec.CommandContext(ctx, binaryPath, args...), noop
				}
				opened = append(opened, bf)
				childBinaryPath = snapshotruntime.InheritFile(cmd, bf)
			}
			var fullArgs []string
			if interp == bundledLoaderAbsPath {
				fullArgs = make([]string, 0, 7+len(args))
				fullArgs = append(
					fullArgs,
					childLoaderPath,
					"--inhibit-cache",
					"--inhibit-rpath", "",
					"--library-path", bundledLoaderLibraryPath,
					childBinaryPath,
				)
			} else {
				fullArgs = make([]string, 0, 3+len(args))
				fullArgs = append(fullArgs, childLoaderPath, "--inhibit-cache", childBinaryPath)
			}
			fullArgs = append(fullArgs, args...)
			cmd.Args = fullArgs
			return cmd, closeOpened
		}
	}
	if isProcSelfFDPath(binaryPath) {
		if bf, err := os.Open(binaryPath); err == nil {
			cmd := exec.CommandContext(ctx, binaryPath)
			childBin := snapshotruntime.InheritFile(cmd, bf)
			cmd.Path = childBin
			fullArgs := make([]string, 0, 1+len(args))
			fullArgs = append(fullArgs, childBin)
			fullArgs = append(fullArgs, args...)
			cmd.Args = fullArgs
			return cmd, func() { _ = bf.Close() }
		}
	}
	return exec.CommandContext(ctx, binaryPath, args...), noop
}

func isProcSelfFDPath(p string) bool {
	return strings.HasPrefix(p, "/proc/self/fd/") || strings.HasPrefix(p, "/dev/fd/")
}

// ValidatePinnedHelperFDPath verifies that helperBinaryPath is a pinned
// /proc/self/fd/<N> descriptor referring to an open regular file, failing
// closed so chrooted nsrestore invocations never fall back to a container path.
func ValidatePinnedHelperFDPath(helperBinaryPath string) error {
	trimmed := strings.TrimSpace(helperBinaryPath)
	const prefix = "/proc/self/fd/"
	if !strings.HasPrefix(trimmed, prefix) {
		return fmt.Errorf("pinned helper binary path %q must be a %s<fd> descriptor", helperBinaryPath, prefix)
	}
	fdStr := strings.TrimPrefix(trimmed, prefix)
	if fdStr == "" || strings.ContainsRune(fdStr, '/') {
		return fmt.Errorf("invalid pinned helper descriptor path %q", helperBinaryPath)
	}
	fdNum, err := strconv.Atoi(fdStr)
	if err != nil || fdNum < 0 {
		return fmt.Errorf("invalid pinned helper descriptor number in %q", helperBinaryPath)
	}
	info, err := os.Stat(trimmed)
	if err != nil {
		return fmt.Errorf("stat pinned helper descriptor %s: %w", trimmed, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("pinned helper descriptor %s is not a regular file", trimmed)
	}
	return nil
}

func elfGlibcInterpreter(binaryPath string) (string, bool) {
	ef, err := elf.Open(binaryPath)
	if err != nil {
		return "", false
	}
	defer ef.Close()
	for _, prog := range ef.Progs {
		if prog.Type != elf.PT_INTERP {
			continue
		}
		raw, rErr := io.ReadAll(io.LimitReader(prog.Open(), 4096))
		if rErr != nil {
			return "", false
		}
		interp := strings.TrimSpace(strings.TrimRight(string(raw), "\x00"))
		if interp == "" || !filepath.IsAbs(interp) {
			return "", false
		}
		if strings.HasPrefix(filepath.Base(interp), "ld-linux") {
			return interp, true
		}
		return "", false
	}
	return "", false
}

func scrubbedCUDAHelperEnv() []string {
	return scrubbedCUDAHelperEnvWithContext(nil, "")
}

func scrubbedCUDAHelperEnvWithContext(ctx context.Context, explicitJobFile string) []string {
	env := scrubbedCoordinatorBaseEnv()
	env = append(env, scrubbedHelperLDLibPathEnv)
	jobFile := explicitJobFile
	if jobFile == "" {
		jobFile = jobFileFromContextOrEnv(ctx)
	}
	if jobFile != "" {
		env = append(env, JobFileEnv+"="+jobFile)
	}
	return env
}

func scrubbedCoordinatorBaseEnv() []string {
	env := make([]string, 0, 4)
	env = append(env, scrubbedHelperPathEnv)
	if testing.Testing() {
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "TEST_") || strings.HasPrefix(kv, "DYNAMO_TEST_") || strings.HasPrefix(kv, "SNAPSHOT_TEST_") {
				env = append(env, kv)
			}
		}
	}
	return env
}

const (
	helperWaitDelay     = 2 * time.Second
	stateProbeWaitDelay = 200 * time.Millisecond

	actionLock       = "lock"
	actionCheckpoint = "checkpoint"
	actionRestore    = "restore"
	actionUnlock     = "unlock"

	defaultLockTimeoutMs     = 30000
	minLockTimeoutMs         = 1000
	minExplicitLockTimeoutMs = 100
	maxLockTimeoutMs         = 60000
)

type lockTimeoutContextKey struct{}

func withLockTimeoutMs(ctx context.Context, timeoutMs int) context.Context {
	return context.WithValue(ctx, lockTimeoutContextKey{}, timeoutMs)
}

func clampLockTimeoutMs(ms int) int {
	if ms < minLockTimeoutMs {
		return minLockTimeoutMs
	}
	if ms > maxLockTimeoutMs {
		return maxLockTimeoutMs
	}
	return ms
}

// lockTimeoutMs derives the bounded --timeout <ms> flag passed to
// cuda-checkpoint-helper --action lock. An explicit per-attempt override via
// withLockTimeoutMs takes precedence (clamped to [100, 60000]); otherwise
// ctx.Deadline() remaining milliseconds are clamped to [1000, 60000],
// defaulting to 30000 when ctx has no deadline.
func lockTimeoutMs(ctx context.Context) int {
	if ctx != nil {
		if override, ok := ctx.Value(lockTimeoutContextKey{}).(int); ok && override > 0 {
			if override < minExplicitLockTimeoutMs {
				return minExplicitLockTimeoutMs
			}
			if override > maxLockTimeoutMs {
				return maxLockTimeoutMs
			}
			return override
		}
		if deadline, ok := ctx.Deadline(); ok {
			return clampLockTimeoutMs(int(time.Until(deadline).Milliseconds()))
		}
	}
	return defaultLockTimeoutMs
}

var cudaCheckpointHelperBinary = DefaultHelperBinaryPath

func lock(ctx context.Context, pid int, log logr.Logger) error {
	_, err := lockTimed(ctx, pid, log)
	return err
}

func lockTimed(ctx context.Context, pid int, log logr.Logger) (time.Duration, error) {
	return runActionTimed(ctx, pid, actionLock, "", cudaCheckpointHelperBinary, true, log)
}

func checkpoint(ctx context.Context, pid int, log logr.Logger) error {
	_, err := checkpointTimed(ctx, pid, log)
	return err
}

func checkpointTimed(ctx context.Context, pid int, log logr.Logger) (time.Duration, error) {
	return runActionTimed(ctx, pid, actionCheckpoint, "", cudaCheckpointHelperBinary, true, log)
}

func restoreProcess(ctx context.Context, pid int, deviceMap, helperBinaryPath string, log logr.Logger) error {
	_, err := restoreProcessTimed(ctx, pid, deviceMap, helperBinaryPath, log)
	return err
}

func restoreProcessTimed(ctx context.Context, pid int, deviceMap, helperBinaryPath string, log logr.Logger) (time.Duration, error) {
	return runActionTimed(ctx, pid, actionRestore, deviceMap, helperBinaryPath, false, log)
}

func unlock(ctx context.Context, pid int, helperBinaryPath string, log logr.Logger) error {
	_, err := unlockTimed(ctx, pid, helperBinaryPath, log)
	return err
}

func unlockTimed(ctx context.Context, pid int, helperBinaryPath string, log logr.Logger) (time.Duration, error) {
	return runActionTimed(ctx, pid, actionUnlock, "", helperBinaryPath, false, log)
}

func buildPerPIDDurationMap(pids []int, durations []time.Duration) map[int]time.Duration {
	if len(pids) == 0 || len(durations) == 0 {
		return nil
	}
	out := make(map[int]time.Duration, len(pids))
	for i, pid := range pids {
		if i < len(durations) {
			out[pid] = durations[i]
		}
	}
	return out
}

func summarizeActionPIDTimings(log logr.Logger, action string, wall time.Duration, pids []int, pidDurations []time.Duration, concurrencyLimit int) {
	if len(pidDurations) == 0 {
		return
	}
	minDur := pidDurations[0]
	maxDur := pidDurations[0]
	for _, d := range pidDurations[1:] {
		if d < minDur {
			minDur = d
		}
		if d > maxDur {
			maxDur = d
		}
	}
	perPIDMs := make(map[string]int64, len(pidDurations))
	for i, d := range pidDurations {
		if i < len(pids) {
			perPIDMs[strconv.Itoa(pids[i])] = d.Milliseconds()
		}
	}
	log.Info("CUDA helper action completed across process tree",
		"action", action,
		"pids", len(pidDurations),
		"concurrency_limit", concurrencyLimit,
		"wall_ms", wall.Milliseconds(),
		"max_pid_ms", maxDur.Milliseconds(),
		"min_pid_ms", minDur.Milliseconds(),
		"per_pid_ms", perPIDMs,
	)
}

func getState(ctx context.Context, pid int, helperBinaryPath string) (string, error) {
	return getStateWithJobFile(ctx, pid, "", helperBinaryPath)
}

func getStateWithJobFile(ctx context.Context, pid int, jobFile, helperBinaryPath string) (string, error) {
	if helperBinaryPath == "" {
		helperBinaryPath = cudaCheckpointHelperBinary
	}
	if jobFile == "" {
		jobFile = jobFileFromContextOrEnv(ctx)
	}
	args := []string{"--get-state", "--pid", strconv.Itoa(pid)}
	if jobFile != "" {
		args = append(args, "--job-file", jobFile)
	}
	cmd, closeCmd := CommandWithLoaderInhibitCache(ctx, helperBinaryPath, args...)
	defer closeCmd()
	cmd.Env = scrubbedCUDAHelperEnvWithContext(ctx, jobFile)
	if !isProcSelfFDPath(helperBinaryPath) {
		snapshotruntime.SetProcessGroupCancellation(cmd, stateProbeWaitDelay)
	}
	output, err := cmd.CombinedOutput()
	state := strings.TrimSpace(string(output))
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return "", fmt.Errorf("cuda-checkpoint-helper --get-state failed for pid %d: %w (output: %s)", pid, err, state)
	}
	if state == "" {
		return "", fmt.Errorf("cuda-checkpoint-helper --get-state returned empty state for pid %d", pid)
	}
	return state, nil
}

func getRestoreTID(ctx context.Context, pid int, jobFile, helperBinaryPath string) (int, error) {
	if helperBinaryPath == "" {
		helperBinaryPath = cudaCheckpointHelperBinary
	}
	if jobFile == "" {
		jobFile = jobFileFromContextOrEnv(ctx)
	}
	args := []string{"--get-restore-tid", "--pid", strconv.Itoa(pid)}
	if jobFile != "" {
		args = append(args, "--job-file", jobFile)
	}
	cmd, closeCmd := CommandWithLoaderInhibitCache(ctx, helperBinaryPath, args...)
	defer closeCmd()
	cmd.Env = scrubbedCUDAHelperEnvWithContext(ctx, jobFile)
	output, err := cmd.CombinedOutput()
	raw := strings.TrimSpace(string(output))
	if err != nil {
		return 0, fmt.Errorf("cuda-checkpoint-helper --get-restore-tid failed for pid %d: %w (output: %s)", pid, err, raw)
	}
	tid, err := strconv.Atoi(raw)
	if err != nil || tid <= 0 {
		return 0, fmt.Errorf("cuda-checkpoint-helper --get-restore-tid returned invalid tid %q for pid %d", raw, pid)
	}
	return tid, nil
}

func runAction(ctx context.Context, pid int, action, deviceMap, helperBinaryPath string, ownProcessGroup bool, log logr.Logger) error {
	_, err := runActionTimed(ctx, pid, action, deviceMap, helperBinaryPath, ownProcessGroup, log)
	return err
}

func runActionTimed(ctx context.Context, pid int, action, deviceMap, helperBinaryPath string, ownProcessGroup bool, log logr.Logger) (time.Duration, error) {
	if strings.TrimSpace(helperBinaryPath) == "" {
		return 0, fmt.Errorf("cuda-checkpoint-helper binary path is required for action %s", action)
	}
	jobFile := jobFileFromContextOrEnv(ctx)
	args := []string{"--action", action, "--pid", strconv.Itoa(pid)}
	if action == actionLock {
		args = append(args, "--timeout", strconv.Itoa(lockTimeoutMs(ctx)))
	}
	if action == actionRestore && deviceMap != "" {
		args = append(args, "--device-map", deviceMap)
	}
	if (action == actionRestore || action == actionUnlock) && jobFile != "" {
		args = append(args, "--job-file", jobFile)
	}
	cmd, closeCmd := CommandWithLoaderInhibitCache(ctx, helperBinaryPath, args...)
	defer closeCmd()
	cmd.Env = scrubbedCUDAHelperEnvWithContext(ctx, jobFile)
	// Host-rooted helper invocations get their own process group so context
	// cancellation terminates any child processes cleanly.
	if ownProcessGroup || helperBinaryPath == DefaultHelperBinaryPath {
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
