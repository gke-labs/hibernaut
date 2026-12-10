// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package restoreproxy

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// These tests are not parallel: the proxy waits on any child of the process,
// so two tests running at once could collect each other's children.

type proxyRun struct {
	dir     string
	signals chan os.Signal
	exit    chan int
}

func startProxyWithLogger(t *testing.T, pollInterval time.Duration, log logr.Logger) *proxyRun {
	t.Helper()
	r := &proxyRun{dir: t.TempDir(), signals: make(chan os.Signal, 4), exit: make(chan int, 1)}
	cfg := Config{
		ControlDir:   r.dir,
		ProcRoot:     "/proc",
		Signals:      r.signals,
		PollInterval: pollInterval,
		Log:          log,
	}
	go func() { r.exit <- Run(cfg) }()
	return r
}

func startProxy(t *testing.T, pollInterval time.Duration) *proxyRun {
	t.Helper()
	return startProxyWithLogger(t, pollInterval, testr.New(t))
}

func (r *proxyRun) complete(t *testing.T, contents string) {
	t.Helper()
	// Publish the way the agent does: write a temp file, then rename it.
	tmp := filepath.Join(r.dir, ".restore-complete.tmp")
	require.NoError(t, os.WriteFile(tmp, []byte(contents), 0o644))
	require.NoError(t, os.Rename(tmp, filepath.Join(r.dir, podcontract.RestoreCompleteFile)))
}

func (r *proxyRun) exitCode(t *testing.T) int {
	t.Helper()
	select {
	case code := <-r.exit:
		return code
	case <-time.After(10 * time.Second):
		t.Fatal("proxy did not exit")
		return 0
	}
}

func (r *proxyRun) assertRunning(t *testing.T) {
	t.Helper()
	select {
	case code := <-r.exit:
		t.Fatalf("proxy exited early with %d", code)
	case <-time.After(200 * time.Millisecond):
	}
}

// startChild starts a shell script as a child of the test process, which
// stands in for the restored process the proxy inherits.
func startChild(t *testing.T, script string) int {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	return cmd.Process.Pid
}

func pidFile(pid int) string {
	return string(podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: pid}))
}

func TestRunRefusesSpentRestore(t *testing.T) {
	for _, name := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			require.NoError(t, os.WriteFile(path, []byte("pid=1\n"), 0o644))

			code := Run(Config{ControlDir: dir, ProcRoot: "/proc", Log: testr.New(t)})

			assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, code)
			assert.FileExists(t, path, "the proxy must never delete a control file")
		})
	}
}

func TestRunMirrorsWorkloadExit(t *testing.T) {
	r := startProxy(t, time.Hour)
	pid := startChild(t, "sleep 0.2; exit 7")
	r.assertRunning(t)

	r.complete(t, pidFile(pid))

	assert.Equal(t, 7, r.exitCode(t))
	assert.FileExists(t, filepath.Join(r.dir, podcontract.RestoreCompleteFile))
}

func TestRunWakesOnInotify(t *testing.T) {
	// An hour-long poll means only the inotify watch can wake the proxy.
	r := startProxy(t, time.Hour)
	pid := startChild(t, "exit 0")
	r.assertRunning(t)

	r.complete(t, pidFile(pid))

	assert.Equal(t, 0, r.exitCode(t))
}

// The agent normally kills the container on a failed restore. When it cannot,
// restore-failed is the proxy's only way to learn that no restore is coming.
func TestRunExitsWhenRestoreFailsWhileWaiting(t *testing.T) {
	r := startProxy(t, time.Hour)
	r.assertRunning(t)

	path := filepath.Join(r.dir, podcontract.RestoreFailedFile)
	require.NoError(t, os.WriteFile(path, []byte("failed\n"), 0o644))

	assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, r.exitCode(t))
	assert.FileExists(t, path, "the proxy must never delete a control file")
}

func TestRunSignalBeforeRestore(t *testing.T) {
	r := startProxy(t, time.Hour)
	r.signals <- syscall.SIGUSR1
	r.assertRunning(t)

	r.signals <- syscall.SIGINT

	assert.Equal(t, 128+int(syscall.SIGINT), r.exitCode(t))
}

func TestRunForwardsSignals(t *testing.T) {
	t.Run("workload handles the signal", func(t *testing.T) {
		ready := filepath.Join(t.TempDir(), "ready")
		pid := startChild(t, `trap 'exit 42' TERM; touch `+ready+`; while :; do sleep 0.05; done`)
		require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, 5*time.Second, 10*time.Millisecond)
		r := startProxy(t, time.Hour)
		r.assertRunning(t)
		r.complete(t, pidFile(pid))
		r.assertRunning(t)

		r.signals <- syscall.SIGTERM

		assert.Equal(t, 42, r.exitCode(t))
	})

	t.Run("workload has no handler", func(t *testing.T) {
		pid := startChild(t, "exec sleep 30")
		r := startProxy(t, time.Hour)
		r.assertRunning(t)
		r.complete(t, pidFile(pid))
		r.assertRunning(t)

		r.signals <- syscall.SIGTERM

		assert.Equal(t, 128+int(syscall.SIGTERM), r.exitCode(t))
	})
}

// A signal and restore-complete can arrive together. If the signal wins the
// wake-up, the proxy must still follow the restored workload and pass the
// signal on, not exit and leave the workload running.
func TestRunForwardsSignalThatRacesRestore(t *testing.T) {
	// No inotify and an hour-long poll: only the signal can wake the wait, so
	// it always finds restore-complete already on disk.
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) { return nil, func() {} }
	t.Cleanup(func() { watchDirFn = watchDir })

	ready := filepath.Join(t.TempDir(), "ready")
	pid := startChild(t, `trap 'exit 42' TERM; touch `+ready+`; while :; do sleep 0.05; done`)
	require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, 5*time.Second, 10*time.Millisecond)
	r := startProxy(t, time.Hour)
	r.assertRunning(t)
	r.complete(t, pidFile(pid))

	r.signals <- syscall.SIGTERM

	assert.Equal(t, 42, r.exitCode(t), "the proxy must forward the signal, not exit with 143")
}

func TestRunPrefersRestoreFailedOverSignal(t *testing.T) {
	// As above: only the signal can wake the wait, so it finds restore-failed.
	watchDirFn = func(string, logr.Logger) (<-chan struct{}, func()) { return nil, func() {} }
	t.Cleanup(func() { watchDirFn = watchDir })

	r := startProxy(t, time.Hour)
	r.assertRunning(t)
	require.NoError(t, os.WriteFile(filepath.Join(r.dir, podcontract.RestoreFailedFile), []byte("failed\n"), 0o644))

	r.signals <- syscall.SIGTERM

	assert.Equal(t, podcontract.RestoreNotRepeatableExitCode, r.exitCode(t), "restore-failed must win over the signal, not exit with 143")
}

func TestRunProxyErrors(t *testing.T) {
	for name, contents := range map[string]string{
		"malformed":   "done\n",
		"missing pid": "future=1\n",
		"not a child": pidFile(os.Getppid()),
	} {
		t.Run(name, func(t *testing.T) {
			r := startProxy(t, time.Hour)
			r.assertRunning(t)
			r.complete(t, contents)
			assert.Equal(t, podcontract.RestoreProxyErrorExitCode, r.exitCode(t))
		})
	}
}

func TestWaitForPidCleansUpOtherChildren(t *testing.T) {
	other := startChild(t, "exit 3")
	target := startChild(t, "sleep 0.3; exit 5")

	r := waitForPid(target)

	require.NoError(t, r.err)
	assert.Equal(t, 5, exitCode(r.status))
	var status unix.WaitStatus
	_, err := unix.Wait4(other, &status, unix.WNOHANG, nil)
	assert.ErrorIs(t, err, unix.ECHILD, "the other child should already be cleaned up")
}

func TestExitCode(t *testing.T) {
	for name, tc := range map[string]struct {
		status unix.WaitStatus
		want   int
	}{
		"success":   {status: 0, want: 0},
		"exit 1":    {status: 1 << 8, want: 1},
		"exit 255":  {status: 255 << 8, want: 255},
		"SIGKILL":   {status: unix.WaitStatus(syscall.SIGKILL), want: 137},
		"SIGTERM":   {status: unix.WaitStatus(syscall.SIGTERM), want: 143},
		"stopped":   {status: unix.WaitStatus(syscall.SIGSTOP)<<8 | 0x7f, want: podcontract.RestoreProxyErrorExitCode},
		"core dump": {status: unix.WaitStatus(syscall.SIGSEGV) | 0x80, want: 128 + int(syscall.SIGSEGV)},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, exitCode(tc.status))
		})
	}
}

func TestControlDirFromEnv(t *testing.T) {
	t.Setenv(podcontract.SnapshotControlDirEnv, "")
	assert.Equal(t, podcontract.SnapshotControlMountPath, ControlDirFromEnv())

	t.Setenv(podcontract.SnapshotControlDirEnv, "/custom")
	assert.Equal(t, "/custom", ControlDirFromEnv())
}

func TestReadCmdline(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "42"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "42", "cmdline"), []byte("python\x00-m\x00server\x00"), 0o644))

	assert.Equal(t, "python -m server", readCmdline(root, 42))
	assert.Contains(t, readCmdline(root, 7), "unreadable")
}

func TestRunColdRestartFallback(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(podcontract.ColdRestartCommandEnv, `["/bin/sh","-c","echo cold-restart"]`)

	var execArgv0 string
	var execArgv []string
	exit := make(chan int, 1)
	go func() {
		exit <- Run(Config{
			ControlDir:   dir,
			ProcRoot:     "/proc",
			PollInterval: 20 * time.Millisecond,
			Log:          testr.New(t),
			Exec: func(argv0 string, argv []string, _ []string) error {
				execArgv0 = argv0
				execArgv = argv
				return nil
			},
		})
	}()

	time.Sleep(50 * time.Millisecond)
	failedPath := filepath.Join(dir, podcontract.RestoreFailedFile)
	require.NoError(t, os.WriteFile(failedPath, []byte("COLD_RESTART: driver-version mismatch\n"), 0o644))

	select {
	case code := <-exit:
		assert.Equal(t, 0, code)
	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not execute cold restart fallback")
	}

	assert.NotEmpty(t, execArgv0)
	assert.Equal(t, []string{"/bin/sh", "-c", "echo cold-restart"}, execArgv)
	assert.NoFileExists(t, failedPath)
	assert.FileExists(t, filepath.Join(dir, podcontract.RestoreCompleteFile))
}

func TestForwardSignalSIGTERMRequiresActiveCheckpointInProgress(t *testing.T) {
	origWait := checkpointInProgressRaceWait
	origPoll := checkpointInProgressRacePoll
	t.Cleanup(func() {
		checkpointInProgressRaceWait = origWait
		checkpointInProgressRacePoll = origPoll
	})
	checkpointInProgressRaceWait = 120 * time.Millisecond
	checkpointInProgressRacePoll = 15 * time.Millisecond

	waitForLog := func(t *testing.T, getLogs func() string, needle string) {
		t.Helper()
		require.Eventually(t, func() bool {
			return strings.Contains(getLogs(), needle)
		}, 5*time.Second, 5*time.Millisecond, "timed out waiting for log containing %q; logs:\n%s", needle, getLogs())
	}

	t.Run("HIBERNAUT_ABSORB_SIGTERM without sentinel forwards SIGTERM promptly", func(t *testing.T) {
		t.Setenv("HIBERNAUT_ABSORB_SIGTERM", "1")
		logger, getLogs := newCapturingLogger()
		r := startProxyWithLogger(t, 20*time.Millisecond, logger)
		child := startChild(t, "exec sleep 30")
		r.complete(t, pidFile(child))
		waitForLog(t, getLogs, "Restore complete")

		start := time.Now()
		r.signals <- syscall.SIGTERM
		assert.Equal(t, 128+int(syscall.SIGTERM), r.exitCode(t))
		assert.Less(t, time.Since(start), 5*time.Second)
	})

	t.Run("HIBERNAUT_ABSORB_SIGTERM with fresh checkpoint-in-progress absorbs SIGTERM", func(t *testing.T) {
		t.Setenv("HIBERNAUT_ABSORB_SIGTERM", "1")
		logger, getLogs := newCapturingLogger()
		r := startProxyWithLogger(t, 20*time.Millisecond, logger)
		require.NoError(t, os.WriteFile(filepath.Join(r.dir, podcontract.CheckpointInProgressFile), []byte("1\n"), 0o644))
		stopFile := filepath.Join(t.TempDir(), "stop-child")
		child := startChild(t, `while [ ! -f "`+stopFile+`" ]; do sleep 0.02; done; exit 0`)
		r.complete(t, pidFile(child))
		waitForLog(t, getLogs, "Restore complete")

		r.signals <- syscall.SIGTERM
		waitForLog(t, getLogs, "Absorbing SIGTERM during active checkpoint-in-progress")
		require.NoError(t, os.WriteFile(stopFile, []byte("done\n"), 0o644))
		assert.Equal(t, 0, r.exitCode(t), "active checkpoint-in-progress must absorb SIGTERM")
	})

	t.Run("stale checkpoint-in-progress forwards SIGTERM", func(t *testing.T) {
		t.Setenv("HIBERNAUT_ABSORB_SIGTERM", "1")
		logger, getLogs := newCapturingLogger()
		r := startProxyWithLogger(t, 20*time.Millisecond, logger)
		sentinel := filepath.Join(r.dir, podcontract.CheckpointInProgressFile)
		require.NoError(t, os.WriteFile(sentinel, []byte("1\n"), 0o644))
		staleTime := time.Now().Add(-10 * time.Minute)
		require.NoError(t, os.Chtimes(sentinel, staleTime, staleTime))

		child := startChild(t, "exec sleep 30")
		r.complete(t, pidFile(child))
		waitForLog(t, getLogs, "Restore complete")

		r.signals <- syscall.SIGTERM
		assert.Equal(t, 128+int(syscall.SIGTERM), r.exitCode(t), "stale checkpoint-in-progress must not absorb SIGTERM")
	})

	t.Run("sentinel appearing during prestop race window absorbs SIGTERM", func(t *testing.T) {
		t.Setenv("HIBERNAUT_ABSORB_SIGTERM", "1")
		checkpointInProgressRaceWait = 500 * time.Millisecond
		checkpointInProgressRacePoll = 15 * time.Millisecond
		logger, getLogs := newCapturingLogger()
		r := startProxyWithLogger(t, 20*time.Millisecond, logger)
		stopFile := filepath.Join(t.TempDir(), "stop-child-race")
		child := startChild(t, `while [ ! -f "`+stopFile+`" ]; do sleep 0.02; done; exit 0`)
		r.complete(t, pidFile(child))
		waitForLog(t, getLogs, "Restore complete")

		r.signals <- syscall.SIGTERM
		require.Eventually(t, func() bool {
			return len(r.signals) == 0
		}, 5*time.Second, 5*time.Millisecond, "proxy did not dequeue SIGTERM")
		time.Sleep(30 * time.Millisecond)
		require.NoError(t, os.WriteFile(filepath.Join(r.dir, podcontract.CheckpointInProgressFile), []byte("1\n"), 0o644))

		waitForLog(t, getLogs, "Absorbing SIGTERM")
		require.NoError(t, os.WriteFile(stopFile, []byte("done\n"), 0o644))
		assert.Equal(t, 0, r.exitCode(t), "sentinel written within race window must absorb SIGTERM")
	})
}

func TestRestoreWaitTimeoutEnvAndFailFastExit(t *testing.T) {
	t.Run("RestoreWaitTimeoutFromEnv defaults to 900s and disables only on explicit 0", func(t *testing.T) {
		_ = os.Unsetenv(RestoreWaitTimeoutSecondsEnv)
		assert.Equal(t, 900*time.Second, RestoreWaitTimeoutFromEnv())

		for _, invalid := range []string{"", "   ", "not-a-number", "-10"} {
			t.Setenv(RestoreWaitTimeoutSecondsEnv, invalid)
			assert.Equal(t, 900*time.Second, RestoreWaitTimeoutFromEnv(), "env=%q", invalid)
		}

		t.Setenv(RestoreWaitTimeoutSecondsEnv, "0")
		assert.Equal(t, time.Duration(0), RestoreWaitTimeoutFromEnv())

		t.Setenv(RestoreWaitTimeoutSecondsEnv, "45")
		assert.Equal(t, 45*time.Second, RestoreWaitTimeoutFromEnv())
	})

	t.Run("exits non-zero when restore sentinel does not arrive within timeout", func(t *testing.T) {
		dir := t.TempDir()
		code := Run(Config{
			ControlDir:   dir,
			ProcRoot:     "/proc",
			PollInterval: 20 * time.Millisecond,
			WaitTimeout:  60 * time.Millisecond,
			Log:          testr.New(t),
		})
		assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
		assert.NotZero(t, code)
	})

	t.Run("exits non-zero via SNAPSHOT_RESTORE_WAIT_TIMEOUT_SECONDS=1", func(t *testing.T) {
		t.Setenv(RestoreWaitTimeoutSecondsEnv, "1")
		start := time.Now()
		code := Run(Config{
			ControlDir:   t.TempDir(),
			ProcRoot:     "/proc",
			PollInterval: 50 * time.Millisecond,
			Log:          testr.New(t),
		})
		assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
		assert.Less(t, time.Since(start), 3*time.Second)
	})
}

func newCapturingLogger() (logr.Logger, func() string) {
	var mu sync.Mutex
	var buf bytes.Buffer
	logger := funcr.New(func(prefix, args string) {
		mu.Lock()
		defer mu.Unlock()
		if prefix != "" {
			buf.WriteString(prefix)
			buf.WriteByte(' ')
		}
		buf.WriteString(args)
		buf.WriteByte('\n')
	}, funcr.Options{Verbosity: 1})
	return logger, func() string {
		mu.Lock()
		defer mu.Unlock()
		return buf.String()
	}
}

func TestProgressHeartbeatExtensionAndHardCeiling(t *testing.T) {
	t.Run("ComputeMaxRestoreWaitCeiling enforces max(3600s, queueTimeout + 2*maxRestoreTimeout)", func(t *testing.T) {
		assert.Equal(t, 1800*time.Second, DefaultQueueWaitTimeout)
		assert.Equal(t, 5400*time.Second, resolveMaxRestoreWaitCeiling(Config{}, 900*time.Second))
		assert.Equal(t, 3600*time.Second, ComputeMaxRestoreWaitCeiling(300*time.Second, 600*time.Second))
		assert.Equal(t, 4500*time.Second, ComputeMaxRestoreWaitCeiling(900*time.Second, 1800*time.Second))
		assert.Equal(t, 5400*time.Second, ComputeMaxRestoreWaitCeiling(1800*time.Second, 1800*time.Second))
	})

	t.Run("ceiling_seconds in .restore-heartbeat extends localCeiling up to 4h upper bound", func(t *testing.T) {
		assert.Equal(t, 7800*time.Second, parseRestoreHeartbeatCeiling([]byte("ts=1\nstage=restore_active\nceiling_seconds=7800\n")))
		assert.Equal(t, 4*time.Hour, parseRestoreHeartbeatCeiling([]byte("ts=1\nceiling_seconds=999999\n")))
		assert.Equal(t, 4*time.Hour, effectiveRestoreWaitCeiling(5400*time.Second, 999999*time.Second))
		assert.Equal(t, 5400*time.Second, effectiveRestoreWaitCeiling(5400*time.Second, 3600*time.Second))

		dir := t.TempDir()
		hbPath := filepath.Join(dir, podcontract.RestoreHeartbeatFile)
		// Agent advertises ceiling_seconds=1 (1000ms), higher than localCeiling=80ms.
		require.NoError(t, os.WriteFile(hbPath, []byte("ts=1\nstage=restore_active\nceiling_seconds=1\n"), 0o644))

		stopHB := make(chan struct{})
		go func() {
			tk := time.NewTicker(20 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stopHB:
					return
				case <-tk.C:
					_ = os.WriteFile(hbPath, []byte("ts=refresh\nstage=restore_active\nceiling_seconds=1\n"), 0o644)
				}
			}
		}()
		defer close(stopHB)

		child := startChild(t, "sleep 0.1; exit 0")
		go func() {
			// Deliver restore-complete at 180ms (> 80ms localCeiling, < 1000ms agent ceiling_seconds=1).
			time.Sleep(180 * time.Millisecond)
			tmp := filepath.Join(dir, ".restore-complete.tmp")
			_ = os.WriteFile(tmp, []byte(pidFile(child)), 0o644)
			_ = os.Rename(tmp, filepath.Join(dir, podcontract.RestoreCompleteFile))
		}()

		code := Run(Config{
			ControlDir:             dir,
			ProcRoot:               "/proc",
			PollInterval:           20 * time.Millisecond,
			WaitTimeout:            35 * time.Millisecond,
			HeartbeatMaxAge:        400 * time.Millisecond,
			HeartbeatExtensionStep: 35 * time.Millisecond,
			MaxWaitCeiling:         80 * time.Millisecond,
			Log:                    testr.New(t),
		})
		assert.Equal(t, 0, code)
	})

	t.Run("fresh .restore-heartbeat extends wait deadline and logs elapsed, ceiling, heartbeat_age", func(t *testing.T) {
		dir := t.TempDir()
		hbPath := filepath.Join(dir, podcontract.RestoreHeartbeatFile)
		require.NoError(t, os.WriteFile(hbPath, []byte("ts=1\n"), 0o644))

		stopHB := make(chan struct{})
		go func() {
			tk := time.NewTicker(20 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stopHB:
					return
				case <-tk.C:
					_ = os.WriteFile(hbPath, []byte("ts=refresh\n"), 0o644)
				}
			}
		}()
		defer close(stopHB)

		logger, getLogs := newCapturingLogger()
		child := startChild(t, "exit 0")
		go func() {
			// Wait until the proxy actually extends the wait deadline via heartbeat, then complete.
			deadline := time.Now().Add(4 * time.Second)
			for time.Now().Before(deadline) {
				if strings.Contains(getLogs(), "Extending restore wait deadline due to active progress heartbeat") {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			tmp := filepath.Join(dir, ".restore-complete.tmp")
			_ = os.WriteFile(tmp, []byte(pidFile(child)), 0o644)
			_ = os.Rename(tmp, filepath.Join(dir, podcontract.RestoreCompleteFile))
		}()

		code := Run(Config{
			ControlDir:             dir,
			ProcRoot:               "/proc",
			PollInterval:           20 * time.Millisecond,
			WaitTimeout:            50 * time.Millisecond,
			HeartbeatMaxAge:        400 * time.Millisecond,
			HeartbeatExtensionStep: 100 * time.Millisecond,
			MaxWaitCeiling:         3 * time.Second,
			Log:                    logger,
		})
		assert.Equal(t, 0, code)
		logs := getLogs()
		assert.Contains(t, logs, "Extending restore wait deadline due to active progress heartbeat")
		assert.Contains(t, logs, `"elapsed"=`)
		assert.Contains(t, logs, `"ceiling"=`)
		assert.Contains(t, logs, `"heartbeat_age"=`)
		assert.Contains(t, logs, `"exit_reason"="restored_process_exited"`)
	})

	t.Run("hard ceiling terminates wait even when .restore-heartbeat remains fresh", func(t *testing.T) {
		dir := t.TempDir()
		hbPath := filepath.Join(dir, podcontract.RestoreHeartbeatFile)
		require.NoError(t, os.WriteFile(hbPath, []byte("ts=1\n"), 0o644))

		stopHB := make(chan struct{})
		go func() {
			tk := time.NewTicker(15 * time.Millisecond)
			defer tk.Stop()
			for {
				select {
				case <-stopHB:
					return
				case <-tk.C:
					_ = os.WriteFile(hbPath, []byte("ts=alive\n"), 0o644)
				}
			}
		}()
		defer close(stopHB)

		logger, getLogs := newCapturingLogger()
		start := time.Now()
		code := Run(Config{
			ControlDir:             dir,
			ProcRoot:               "/proc",
			PollInterval:           20 * time.Millisecond,
			WaitTimeout:            45 * time.Millisecond,
			HeartbeatMaxAge:        200 * time.Millisecond,
			HeartbeatExtensionStep: 45 * time.Millisecond,
			MaxWaitCeiling:         150 * time.Millisecond,
			Log:                    logger,
		})
		elapsed := time.Since(start)
		assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
		assert.GreaterOrEqual(t, elapsed, 130*time.Millisecond)
		assert.Less(t, elapsed, 1500*time.Millisecond)
		logs := getLogs()
		assert.Contains(t, logs, "restore_wait_ceiling_exceeded")
	})

	t.Run("stale .restore-heartbeat (age > maxAge) does not extend wait deadline", func(t *testing.T) {
		dir := t.TempDir()
		hbPath := filepath.Join(dir, podcontract.RestoreHeartbeatFile)
		require.NoError(t, os.WriteFile(hbPath, []byte("ts=old\n"), 0o644))
		stale := time.Now().Add(-2 * time.Minute)
		require.NoError(t, os.Chtimes(hbPath, stale, stale))

		logger, getLogs := newCapturingLogger()
		start := time.Now()
		code := Run(Config{
			ControlDir:      dir,
			ProcRoot:        "/proc",
			PollInterval:    20 * time.Millisecond,
			WaitTimeout:     50 * time.Millisecond,
			HeartbeatMaxAge: 30 * time.Second,
			MaxWaitCeiling:  10 * time.Second,
			Log:             logger,
		})
		assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
		assert.Less(t, time.Since(start), time.Second)
		assert.Contains(t, getLogs(), "restore_wait_timeout_stale_heartbeat")
	})
}

func TestColdRestartBoundedPreExecTimeout(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(podcontract.ColdRestartCommandEnv, `["/bin/sh","-c","echo hi"]`)
	failedPath := filepath.Join(dir, podcontract.RestoreFailedFile)
	hbPath := filepath.Join(dir, podcontract.RestoreHeartbeatFile)
	completePath := filepath.Join(dir, podcontract.RestoreCompleteFile)
	require.NoError(t, os.WriteFile(failedPath, []byte("COLD_RESTART: test\n"), 0o644))
	require.NoError(t, os.WriteFile(hbPath, []byte("ts=1\n"), 0o644))

	logger, getLogs := newCapturingLogger()
	execCalled := false
	lateDone := make(chan struct{})
	start := time.Now()
	code := Run(Config{
		ControlDir:             dir,
		ProcRoot:               "/proc",
		ColdRestartPrepTimeout: 60 * time.Millisecond,
		PreExecSetup: func(ctx context.Context) error {
			defer close(lateDone)
			<-ctx.Done()
			time.Sleep(80 * time.Millisecond)
			// Return nil after timeout to prove the background goroutine never mutates control files.
			return nil
		},
		Exec: func(string, []string, []string) error {
			execCalled = true
			return nil
		},
		Log: logger,
	})
	elapsed := time.Since(start)
	assert.Equal(t, podcontract.RestoreProxyErrorExitCode, code)
	assert.False(t, execCalled)
	assert.Less(t, elapsed, 3*time.Second)
	assert.Contains(t, getLogs(), "cold_restart_prep_timeout")

	<-lateDone
	time.Sleep(20 * time.Millisecond)
	assert.FileExists(t, failedPath, "timed-out PreExecSetup goroutine must not delete restore-failed")
	assert.FileExists(t, hbPath, "timed-out PreExecSetup goroutine must not delete .restore-heartbeat")
	assert.NoFileExists(t, completePath, "timed-out PreExecSetup goroutine must not write restore-complete")
}

func TestColdRestartSentinelSupersedesPriorRestoreComplete(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(podcontract.ColdRestartCommandEnv, `["/bin/sh","-c","echo step0"]`)
	completePath := filepath.Join(dir, podcontract.RestoreCompleteFile)
	failedPath := filepath.Join(dir, podcontract.RestoreFailedFile)
	require.NoError(t, os.WriteFile(completePath, podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42}), 0o644))
	require.NoError(t, os.WriteFile(failedPath, []byte("COLD_RESTART: repeated post-restore exits\n"), 0o644))

	execCalled := false
	var gotArgv []string
	code := Run(Config{
		ControlDir: dir,
		ProcRoot:   "/proc",
		Exec: func(_ string, argv []string, _ []string) error {
			execCalled = true
			gotArgv = append([]string(nil), argv...)
			return nil
		},
		Log: testr.New(t),
	})
	assert.Equal(t, 0, code)
	assert.True(t, execCalled, "expected COLD_RESTART sentinel to trigger execColdRestart even when prior restore-complete exists")
	assert.Equal(t, []string{"/bin/sh", "-c", "echo step0"}, gotArgv)
	assert.NoFileExists(t, failedPath, "execColdRestart must clear restore-failed sentinel before execve")
}
