// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// Package restoreproxy is the PID 1 of a restore destination container. It
// waits for the agent to finish the restore, then follows the restored process
// and exits with its status, so the container's lifecycle is the workload's.
package restoreproxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// ForwardedSignals are passed on to the restored process. SIGKILL and SIGSTOP
// cannot be caught, so kubelet's final SIGKILL takes the whole container down.
var ForwardedSignals = []os.Signal{
	syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP,
	syscall.SIGQUIT, syscall.SIGUSR1, syscall.SIGUSR2,
}

// DefaultPollInterval backs up inotify. It only matters when a watch event is
// lost, so it is slow.
const DefaultPollInterval = 5 * time.Second

const (
	// RestoreWaitTimeoutSecondsEnv configures the maximum wait duration (in seconds)
	// before snapshot-restore-proxy fails closed when no restore sentinel arrives.
	// Unset or invalid values default to 900s; only explicit "0" disables the timeout.
	RestoreWaitTimeoutSecondsEnv = "SNAPSHOT_RESTORE_WAIT_TIMEOUT_SECONDS"
	DefaultRestoreWaitTimeout    = 900 * time.Second

	RestoreQueueTimeoutSecondsEnv = "SNAPSHOT_RESTORE_QUEUE_TIMEOUT_SECONDS"
	MaxRestoreTimeoutSecondsEnv   = "SNAPSHOT_MAX_RESTORE_TIMEOUT_SECONDS"

	DefaultQueueWaitTimeout         = 1800 * time.Second
	DefaultMaxRestoreTimeout        = 1800 * time.Second
	MinHardRestoreWaitCeiling       = 3600 * time.Second
	MaxHardRestoreWaitCeiling       = 4 * time.Hour
	DefaultRestoreHeartbeatMaxAge   = 30 * time.Second
	DefaultHeartbeatExtensionWindow = 30 * time.Second
	DefaultColdRestartPrepTimeout   = 5 * time.Second
)

// ComputeMaxRestoreWaitCeiling returns max(3600s, queueTimeout + 2 * maxRestoreTimeout).
func ComputeMaxRestoreWaitCeiling(queueTimeout, maxRestoreTimeout time.Duration) time.Duration {
	if queueTimeout < 0 {
		queueTimeout = 0
	}
	if maxRestoreTimeout < 0 {
		maxRestoreTimeout = 0
	}
	computed := queueTimeout + 2*maxRestoreTimeout
	if computed < MinHardRestoreWaitCeiling {
		return MinHardRestoreWaitCeiling
	}
	return computed
}

func positiveSecondsEnvOrDefault(envKey string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return fallback
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		return fallback
	}
	return time.Duration(secs) * time.Second
}

// RestoreWaitTimeoutFromEnv resolves SNAPSHOT_RESTORE_WAIT_TIMEOUT_SECONDS.
// Unset or invalid values return DefaultRestoreWaitTimeout (900s); only explicit
// "0" returns 0 to disable the wait timeout.
func RestoreWaitTimeoutFromEnv() time.Duration {
	raw, ok := os.LookupEnv(RestoreWaitTimeoutSecondsEnv)
	if !ok {
		return DefaultRestoreWaitTimeout
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "0" {
		return 0
	}
	secs, err := strconv.Atoi(trimmed)
	if err != nil || secs <= 0 {
		return DefaultRestoreWaitTimeout
	}
	return time.Duration(secs) * time.Second
}

// Config is what Run needs from the process around it.
type Config struct {
	// ControlDir holds RestoreCompleteFile and RestoreFailedFile.
	ControlDir string
	// ProcRoot is normally /proc. The restored PID is read relative to it.
	ProcRoot string
	// Signals delivers the ForwardedSignals the caller subscribed to.
	Signals <-chan os.Signal
	// PollInterval backs up inotify while waiting for the restore.
	PollInterval time.Duration
	// WaitTimeout overrides RestoreWaitTimeoutFromEnv when positive (used in tests).
	WaitTimeout time.Duration
	// QueueTimeout overrides SNAPSHOT_RESTORE_QUEUE_TIMEOUT_SECONDS when positive.
	QueueTimeout time.Duration
	// MaxRestoreTimeout overrides SNAPSHOT_MAX_RESTORE_TIMEOUT_SECONDS when positive.
	MaxRestoreTimeout time.Duration
	// MaxWaitCeiling overrides ComputeMaxRestoreWaitCeiling when positive (used in tests).
	MaxWaitCeiling time.Duration
	// HeartbeatMaxAge overrides DefaultRestoreHeartbeatMaxAge (30s) when positive.
	HeartbeatMaxAge time.Duration
	// HeartbeatExtensionStep overrides DefaultHeartbeatExtensionWindow (30s) when positive.
	HeartbeatExtensionStep time.Duration
	// ColdRestartPrepTimeout overrides DefaultColdRestartPrepTimeout (5s) when positive.
	ColdRestartPrepTimeout time.Duration
	// PreExecSetup is an optional hook run inside the bounded pre-execve ColdRestart
	// timeout window (used in unit tests).
	PreExecSetup func(ctx context.Context) error
	Log          logr.Logger
	// Exec overrides syscall.Exec in tests when ColdRestart fallback runs.
	Exec func(argv0 string, argv []string, envv []string) error
}

// ControlDirFromEnv resolves the control directory the restore Pod contract
// mounts into the container.
func ControlDirFromEnv() string {
	if dir := os.Getenv(podcontract.SnapshotControlDirEnv); dir != "" {
		return dir
	}
	return podcontract.SnapshotControlMountPath
}

func readSentinelNonBlocking(path string) ([]byte, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("sentinel %s is not a regular file", path)
	}
	return io.ReadAll(io.LimitReader(f, 64*1024))
}

func isColdRestartSentinel(dir string) bool {
	failedPath := filepath.Join(dir, podcontract.RestoreFailedFile)
	data, err := readSentinelNonBlocking(failedPath)
	if err != nil {
		return false
	}
	return strings.HasPrefix(strings.TrimSpace(string(data)), podcontract.ColdRestartSentinelPrefix) &&
		strings.TrimSpace(os.Getenv(podcontract.ColdRestartCommandEnv)) != ""
}

func execColdRestart(cfg Config) int {
	log := cfg.Log
	rawCmd := strings.TrimSpace(os.Getenv(podcontract.ColdRestartCommandEnv))
	var cmdSlice []string
	if err := json.Unmarshal([]byte(rawCmd), &cmdSlice); err != nil || len(cmdSlice) == 0 || strings.TrimSpace(cmdSlice[0]) == "" {
		log.Error(err, "Invalid cold restart command in environment", "env", podcontract.ColdRestartCommandEnv, "exit_reason", "invalid_cold_restart_command")
		return podcontract.RestoreProxyErrorExitCode
	}

	prepTimeout := cfg.ColdRestartPrepTimeout
	if prepTimeout <= 0 {
		prepTimeout = DefaultColdRestartPrepTimeout
	}
	prepCtx, cancelPrep := context.WithTimeout(context.Background(), prepTimeout)
	defer cancelPrep()

	type prepResult struct {
		argv0 string
		err   error
	}
	prepDone := make(chan prepResult, 1)
	go func() {
		if cfg.PreExecSetup != nil {
			if err := cfg.PreExecSetup(prepCtx); err != nil {
				prepDone <- prepResult{err: err}
				return
			}
		}
		resolved := cmdSlice[0]
		if lookedUp, err := exec.LookPath(cmdSlice[0]); err == nil {
			resolved = lookedUp
		}
		prepDone <- prepResult{argv0: resolved}
	}()

	var argv0 string
	select {
	case res := <-prepDone:
		if res.err != nil {
			log.Error(res.err, "ColdRestart pre-execve setup failed", "exit_reason", "cold_restart_prep_error")
			return podcontract.RestoreProxyErrorExitCode
		}
		argv0 = res.argv0
	case <-prepCtx.Done():
		log.Error(prepCtx.Err(), "Timed out during ColdRestart pre-execve setup/cleanup",
			"timeout", prepTimeout.String(),
			"exit_reason", "cold_restart_prep_timeout",
		)
		return podcontract.RestoreProxyErrorExitCode
	}

	failedPath := filepath.Join(cfg.ControlDir, podcontract.RestoreFailedFile)
	heartbeatPath := filepath.Join(cfg.ControlDir, podcontract.RestoreHeartbeatFile)
	completePath := filepath.Join(cfg.ControlDir, podcontract.RestoreCompleteFile)
	_ = os.Remove(failedPath)
	_ = os.Remove(heartbeatPath)
	_ = os.WriteFile(completePath, podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 1}), 0o644)

	log.Info("fallbackPolicy=ColdRestart triggered; executing original workload command from step 0",
		"command", cmdSlice,
		"exit_reason", "cold_restart_exec",
	)
	signal.Reset(ForwardedSignals...)
	execFn := cfg.Exec
	if execFn == nil {
		execFn = syscall.Exec
	}
	if err := execFn(argv0, cmdSlice, os.Environ()); err != nil {
		log.Error(err, "Failed to exec cold restart command", "argv0", argv0, "exit_reason", "cold_restart_exec_failed")
		return podcontract.RestoreProxyErrorExitCode
	}
	return 0
}

// Run waits for the restore and follows the restored process. It returns the
// container's exit code. It never deletes the control files: an emptyDir
// survives a container restart, and a file left by an earlier container is
// how a restarted proxy knows the Pod's one restore is spent.
func Run(cfg Config) int {
	log := cfg.Log
	if prior, done, err := checkRestore(cfg.ControlDir); err != nil {
		log.Error(err, "Cannot inspect control directory", "exit_reason", "control_dir_inspect_error")
		return podcontract.RestoreProxyErrorExitCode
	} else if done {
		if prior.failed && isColdRestartSentinel(cfg.ControlDir) {
			return execColdRestart(cfg)
		}
		log.Info("Restore already used by an earlier container; restores are not repeatable",
			"restore_failed", prior.failed,
			"exit_reason", "restore_already_spent",
		)
		return podcontract.RestoreNotRepeatableExitCode
	}

	log.Info("Waiting for restore", "control_dir", cfg.ControlDir)
	outcome, err := waitForRestore(cfg)
	if err != nil {
		log.Error(err, "Failed waiting for restore", "exit_reason", outcome.timeoutReason)
		return podcontract.RestoreProxyErrorExitCode
	}
	if outcome.complete == nil {
		if outcome.failed {
			if isColdRestartSentinel(cfg.ControlDir) {
				return execColdRestart(cfg)
			}
			// Normally the agent kills this container first. If it could not,
			// the marker is the only way out.
			log.Info("Restore failed; this Pod's restore is spent", "exit_reason", "restore_failed_sentinel")
			return podcontract.RestoreNotRepeatableExitCode
		}
		// Nothing to forward to yet. The runtime kills anything CRIU left.
		log.Info("Signal before restore completed; exiting",
			"signal", outcome.signal.String(),
			"exit_reason", "signal_before_restore",
		)
		return 128 + int(outcome.signal)
	}

	complete, err := podcontract.ParseRestoreComplete(outcome.complete)
	if err != nil {
		log.Error(err, "Invalid restore-complete file", "exit_reason", "invalid_restore_complete")
		return podcontract.RestoreProxyErrorExitCode
	}
	pid := complete.PID
	log.Info("Restore complete", "pid", pid, "cmdline", readCmdline(cfg.ProcRoot, pid))
	if outcome.signal != 0 {
		// It arrived as the restore landed; the workload is running, so it
		// gets the signal.
		forwardSignal(log, cfg.ControlDir, pid, outcome.signal)
	}

	waited := make(chan waitResult, 1)
	go func() { waited <- waitForPid(pid) }()
	for {
		select {
		case s := <-cfg.Signals:
			if sig, ok := s.(syscall.Signal); ok {
				forwardSignal(log, cfg.ControlDir, pid, sig)
			}
		case r := <-waited:
			if r.err != nil {
				log.Error(r.err, "Cannot wait for restored process", "pid", pid, "exit_reason", "wait4_error")
				return podcontract.RestoreProxyErrorExitCode
			}
			code := exitCode(r.status)
			log.Info("Restored process exited", "pid", pid, "exit_code", code, "exit_reason", "restored_process_exited")
			return code
		}
	}
}

const maxCheckpointInProgressAge = 5 * time.Minute

var (
	checkpointInProgressRaceWait = 250 * time.Millisecond
	checkpointInProgressRacePoll = 25 * time.Millisecond
)

func hasActiveCheckpointInProgress(controlDir string) bool {
	if controlDir == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(controlDir, podcontract.CheckpointInProgressFile))
	if err != nil {
		return false
	}
	if age := time.Since(info.ModTime()); age > maxCheckpointInProgressAge {
		return false
	}
	return true
}

// forwardSignal passes sig on to the restored process. It logs before
// sending, so the container log shows every signal the proxy received,
// whatever the workload does with it. SIGTERM is absorbed only while an
// active (non-stale) /snapshot-control/checkpoint-in-progress sentinel exists,
// with a brief race re-check when HIBERNAUT_ABSORB_SIGTERM=1 so Kubelet node
// shutdown does not kill the workload before /prestop writes the sentinel,
// while normal pod deletion still forwards SIGTERM cleanly.
func forwardSignal(log logr.Logger, controlDir string, pid int, sig syscall.Signal) {
	if sig == syscall.SIGTERM {
		if hasActiveCheckpointInProgress(controlDir) {
			log.Info("Absorbing SIGTERM during active checkpoint-in-progress", "pid", pid)
			return
		}
		if (os.Getenv("HIBERNAUT_ABSORB_SIGTERM") == "1" || os.Getenv("SPOT_ABSORB_SIGTERM") == "1") &&
			controlDir != "" && checkpointInProgressRaceWait > 0 {
			deadline := time.Now().Add(checkpointInProgressRaceWait)
			poll := checkpointInProgressRacePoll
			if poll <= 0 {
				poll = 25 * time.Millisecond
			}
			for time.Now().Before(deadline) {
				time.Sleep(min(poll, time.Until(deadline)))
				if hasActiveCheckpointInProgress(controlDir) {
					log.Info("Absorbing SIGTERM after checkpoint-in-progress sentinel appeared", "pid", pid)
					return
				}
			}
		}
	}
	log.Info("Forwarding signal", "pid", pid, "signal", sig.String())
	// ESRCH means the process just exited; waitForPid reports it.
	if err := unix.Kill(pid, sig); err != nil && !errors.Is(err, unix.ESRCH) {
		log.Error(err, "Failed to forward signal", "pid", pid, "signal", sig.String())
	}
}

// restoreOutcome is how the wait for the restore ended.
type restoreOutcome struct {
	// complete holds RestoreCompleteFile once it exists.
	complete []byte
	// failed means RestoreFailedFile appeared instead.
	failed bool
	// signal is a SIGTERM or SIGINT that ended the wait. When complete is
	// also set, it still has to be forwarded to the restored process.
	signal syscall.Signal
	// timeoutReason records the exact final timeout classification when err != nil.
	timeoutReason string
}

func parseRestoreHeartbeatCeiling(data []byte) time.Duration {
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		val, ok := strings.CutPrefix(line, "ceiling_seconds=")
		if !ok {
			continue
		}
		secs, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64)
		if err != nil || secs <= 0 {
			continue
		}
		if secs >= int64(MaxHardRestoreWaitCeiling/time.Second) {
			return MaxHardRestoreWaitCeiling
		}
		return time.Duration(secs) * time.Second
	}
	return 0
}

func effectiveRestoreWaitCeiling(localCeiling, agentCeiling time.Duration) time.Duration {
	merged := max(localCeiling, agentCeiling)
	if merged > MaxHardRestoreWaitCeiling {
		return MaxHardRestoreWaitCeiling
	}
	return merged
}

func inspectRestoreHeartbeat(controlDir string, maxAge time.Duration) (fresh bool, present bool, age time.Duration, agentCeiling time.Duration) {
	if controlDir == "" {
		return false, false, 0, 0
	}
	hbPath := filepath.Join(controlDir, podcontract.RestoreHeartbeatFile)
	info, err := os.Lstat(hbPath)
	if err != nil || !info.Mode().IsRegular() {
		return false, false, 0, 0
	}
	age = max(time.Duration(0), time.Since(info.ModTime()))
	fresh = age <= maxAge
	if fresh {
		if data, rErr := readSentinelNonBlocking(hbPath); rErr == nil {
			agentCeiling = parseRestoreHeartbeatCeiling(data)
		}
	}
	return fresh, true, age, agentCeiling
}

func resolveMaxRestoreWaitCeiling(cfg Config, baseWaitTimeout time.Duration) time.Duration {
	if cfg.MaxWaitCeiling > 0 {
		return min(cfg.MaxWaitCeiling, MaxHardRestoreWaitCeiling)
	}
	queueTimeout := cfg.QueueTimeout
	if queueTimeout <= 0 {
		queueTimeout = positiveSecondsEnvOrDefault(RestoreQueueTimeoutSecondsEnv, DefaultQueueWaitTimeout)
	}
	maxRestoreTimeout := cfg.MaxRestoreTimeout
	if maxRestoreTimeout <= 0 {
		maxRestoreTimeout = positiveSecondsEnvOrDefault(MaxRestoreTimeoutSecondsEnv, max(DefaultMaxRestoreTimeout, baseWaitTimeout))
	}
	return min(ComputeMaxRestoreWaitCeiling(queueTimeout, maxRestoreTimeout), MaxHardRestoreWaitCeiling)
}

// waitForRestore waits until RestoreCompleteFile or RestoreFailedFile exists,
// or SIGTERM or SIGINT arrives. Other signals are ignored until there is a
// process to forward them to.
//
// On a restore error the agent normally writes RestoreFailedFile and kills
// this container, but it cannot kill it when it fails to find the container,
// so the marker is honored here too.
func waitForRestore(cfg Config) (restoreOutcome, error) {
	changed, stop := watchDirFn(cfg.ControlDir, cfg.Log)
	defer stop()
	interval := cfg.PollInterval
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	waitStart := time.Now()
	waitTimeout := cfg.WaitTimeout
	if waitTimeout == 0 {
		waitTimeout = RestoreWaitTimeoutFromEnv()
	}
	heartbeatMaxAge := cfg.HeartbeatMaxAge
	if heartbeatMaxAge <= 0 {
		heartbeatMaxAge = DefaultRestoreHeartbeatMaxAge
	}
	extensionStep := cfg.HeartbeatExtensionStep
	if extensionStep <= 0 {
		extensionStep = min(DefaultHeartbeatExtensionWindow, waitTimeout)
		if extensionStep <= 0 {
			extensionStep = DefaultHeartbeatExtensionWindow
		}
	}
	localCeiling := resolveMaxRestoreWaitCeiling(cfg, waitTimeout)
	ceiling := localCeiling
	if freshInitHB, _, _, initHBCeiling := inspectRestoreHeartbeat(cfg.ControlDir, heartbeatMaxAge); freshInitHB && initHBCeiling > 0 {
		ceiling = effectiveRestoreWaitCeiling(localCeiling, initHBCeiling)
	}
	hardDeadline := waitStart.Add(ceiling)

	var waitTimer *time.Timer
	var timeoutC <-chan time.Time
	if waitTimeout > 0 {
		initialDur := waitTimeout
		if ceiling > 0 && initialDur > ceiling {
			initialDur = ceiling
		}
		waitTimer = time.NewTimer(initialDur)
		defer waitTimer.Stop()
		timeoutC = waitTimer.C
	}

	// The watch is in place before the first check, so a file that appears
	// in between still produces an event.
	for {
		outcome, done, err := checkRestore(cfg.ControlDir)
		if err != nil || done {
			return outcome, err
		}
		select {
		case s := <-cfg.Signals:
			sig, ok := s.(syscall.Signal)
			if !ok || (sig != syscall.SIGTERM && sig != syscall.SIGINT) {
				continue
			}
			// The restore may have landed or failed in the same instant. Run
			// decides with its usual order: complete, then failed, then the
			// signal. If the directory cannot be read, the signal still wins:
			// the container is being stopped either way.
			next, _, err := checkRestore(cfg.ControlDir)
			if err != nil {
				cfg.Log.Error(err, "Cannot recheck control directory after signal")
			}
			next.signal = sig
			return next, nil
		case <-timeoutC:
			if next, done, err := checkRestore(cfg.ControlDir); err != nil || done {
				return next, err
			}
			now := time.Now()
			elapsed := now.Sub(waitStart)
			freshHB, hasHB, hbAge, hbCeiling := inspectRestoreHeartbeat(cfg.ControlDir, heartbeatMaxAge)
			if freshHB && hbCeiling > 0 {
				ceiling = effectiveRestoreWaitCeiling(localCeiling, hbCeiling)
				hardDeadline = waitStart.Add(ceiling)
			}
			remaining := hardDeadline.Sub(now)
			if freshHB && remaining > 0 {
				nextDur := min(extensionStep, remaining)
				cfg.Log.Info("Extending restore wait deadline due to active progress heartbeat",
					"elapsed", elapsed.String(),
					"ceiling", ceiling.String(),
					"heartbeat_age", hbAge.String(),
					"extension", nextDur.String(),
				)
				waitTimer.Reset(nextDur)
				continue
			}
			reason := "restore_wait_timeout_no_heartbeat"
			if remaining <= 0 {
				reason = "restore_wait_ceiling_exceeded"
			} else if hasHB {
				reason = "restore_wait_timeout_stale_heartbeat"
			}
			return restoreOutcome{timeoutReason: reason}, fmt.Errorf(
				"timed out waiting for restore sentinel in %s (%s): reason=%s elapsed=%s base_timeout=%s ceiling=%s heartbeat_present=%t heartbeat_age=%s",
				cfg.ControlDir,
				RestoreWaitTimeoutSecondsEnv,
				reason,
				elapsed.Round(time.Millisecond),
				waitTimeout,
				ceiling,
				hasHB,
				hbAge.Round(time.Millisecond),
			)
		case <-changed:
		case <-ticker.C:
		}
	}
}

// checkRestore reports whether the agent has published a restore result.
func checkRestore(dir string) (restoreOutcome, bool, error) {
	data, err := readSentinelNonBlocking(filepath.Join(dir, podcontract.RestoreCompleteFile))
	if err == nil {
		return restoreOutcome{complete: data}, true, nil
	}
	if !os.IsNotExist(err) {
		return restoreOutcome{}, false, err
	}
	failed, err := fileExists(filepath.Join(dir, podcontract.RestoreFailedFile))
	return restoreOutcome{failed: failed}, failed, err
}

// watchDirFn is watchDir; tests replace it to take inotify out of a race.
var watchDirFn = watchDir

// watchDir signals on the returned channel whenever an entry in dir is
// created or renamed into place, which is how the agent publishes sentinels.
// If inotify is unavailable the channel never fires and polling takes over.
func watchDir(dir string, log logr.Logger) (<-chan struct{}, func()) {
	changed := make(chan struct{}, 1)
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		log.Error(err, "inotify unavailable; polling for restore")
		return changed, func() {}
	}
	if _, err := unix.InotifyAddWatch(fd, dir, unix.IN_CREATE|unix.IN_MOVED_TO|unix.IN_CLOSE_WRITE); err != nil {
		_ = unix.Close(fd)
		log.Error(err, "inotify watch failed; polling for restore", "dir", dir)
		return changed, func() {}
	}
	// Through os.File the read goes via the runtime poller, so Close
	// unblocks it.
	f := os.NewFile(uintptr(fd), "inotify")
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := f.Read(buf); err != nil {
				return
			}
			select {
			case changed <- struct{}{}:
			default:
			}
		}
	}()
	return changed, func() { _ = f.Close() }
}

type waitResult struct {
	status unix.WaitStatus
	err    error
}

// waitForPid blocks until pid exits and returns its status. As PID 1 the proxy
// inherits orphans from the container's PID namespace, such as background
// children left by `kubectl exec` or exec probes. Waiting on pid alone would
// leave them as zombies for the workload's lifetime, slowly using up the Pod's
// PID limit, so it waits on any child and cleans up the others, the way tini
// does. It checks the PID of every child that exits, so the restored process's
// status is never lost. A pid that is not a child fails at once with ECHILD
// instead of hanging.
func waitForPid(pid int) waitResult {
	var status unix.WaitStatus
	got, err := wait4(pid, &status, unix.WNOHANG)
	if err != nil {
		return waitResult{err: fmt.Errorf("pid %d is not a child of the proxy: %w", pid, err)}
	}
	for got != pid {
		if got, err = wait4(-1, &status, 0); err != nil {
			return waitResult{err: err}
		}
	}
	return waitResult{status: status}
}

func wait4(pid int, status *unix.WaitStatus, options int) (int, error) {
	for {
		got, err := unix.Wait4(pid, status, options, nil)
		if !errors.Is(err, unix.EINTR) {
			return got, err
		}
	}
}

// exitCode mirrors the workload: its own code on a normal exit, and 128 plus
// the signal number when a signal killed it, the way a shell reports it. That
// keeps kubelet's Error and OOMKilled reporting intact.
func exitCode(status unix.WaitStatus) int {
	switch {
	case status.Exited():
		return status.ExitStatus()
	case status.Signaled():
		return 128 + int(status.Signal())
	default:
		return podcontract.RestoreProxyErrorExitCode
	}
}

// readCmdline returns the restored process's command line for the container
// log, so `kubectl logs` shows what is actually running.
func readCmdline(procRoot string, pid int) string {
	data, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "cmdline"))
	if err != nil {
		return fmt.Sprintf("<unreadable: %v>", err)
	}
	return strings.TrimSpace(strings.ReplaceAll(string(data), "\x00", " "))
}

func fileExists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}
