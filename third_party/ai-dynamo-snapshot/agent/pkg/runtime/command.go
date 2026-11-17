// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// SetProcessGroupCancellation makes cancellation kill a helper and its children,
// including children that keep the command's output pipes open. After the kill, Wait
// returns once waitDelay passes even if descendants still hold those pipes.
func SetProcessGroupCancellation(cmd *exec.Cmd, waitDelay time.Duration) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		return normalizeProcessGroupKillError(syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL))
	}
	cmd.WaitDelay = waitDelay
}

// SetGracefulProcessGroupCancellation sends SIGTERM to the command's process group
// upon context cancellation and allows waitDelay for graceful teardown before
// escalating to SIGKILL on the entire process group and closing pipes.
//
// The returned didEscalate function reports whether waitDelay elapsed without the
// command exiting cleanly after SIGTERM; stop must be deferred by the caller after
// cmd.Run / cmd.Wait returns to release any pending escalation timer.
func SetGracefulProcessGroupCancellation(cmd *exec.Cmd, waitDelay time.Duration) (didEscalate func() bool, stop func()) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	var (
		mu        sync.Mutex
		timer     *time.Timer
		stopped   bool
		escalated atomic.Bool
	)

	cmd.Cancel = func() error {
		pid := cmd.Process.Pid
		err := normalizeProcessGroupKillError(syscall.Kill(-pid, syscall.SIGTERM))
		if errors.Is(err, os.ErrProcessDone) {
			return err
		}
		mu.Lock()
		if !stopped && timer == nil {
			timer = time.AfterFunc(waitDelay, func() {
				escalated.Store(true)
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			})
		}
		mu.Unlock()
		return err
	}
	// Give our process-group SIGKILL slightly earlier firing than exec.Cmd's
	// pipe-close deadline so SIGKILL-able children exit cleanly and unkillable
	// D-state/pipe-holding children still unblock Wait promptly with ErrWaitDelay.
	cmd.WaitDelay = waitDelay + 100*time.Millisecond

	didEscalate = func() bool {
		return escalated.Load()
	}
	stop = func() {
		mu.Lock()
		stopped = true
		if timer != nil {
			timer.Stop()
		}
		mu.Unlock()
	}
	return didEscalate, stop
}

// SetCooperativeProcessGroupCancellation triggers cooperativeCancel immediately
// upon context cancellation, sends SIGTERM to the command's process group if it
// is still running halfway through waitDelay, and escalates to SIGKILL on the
// process group (plus WaitDelay pipe closure) once waitDelay elapses.
func SetCooperativeProcessGroupCancellation(
	cmd *exec.Cmd,
	cooperativeCancel func() error,
	waitDelay time.Duration,
) (didEscalate func() bool, stop func()) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	var (
		mu        sync.Mutex
		termTimer *time.Timer
		killTimer *time.Timer
		stopped   bool
		escalated atomic.Bool
	)

	cmd.Cancel = func() error {
		var coopErr error
		if cooperativeCancel != nil {
			coopErr = cooperativeCancel()
		}
		pid := cmd.Process.Pid
		if err := normalizeProcessGroupKillError(syscall.Kill(-pid, 0)); errors.Is(err, os.ErrProcessDone) {
			return os.ErrProcessDone
		}
		termDelay := max(waitDelay/2, time.Millisecond)
		mu.Lock()
		if !stopped && killTimer == nil {
			termTimer = time.AfterFunc(termDelay, func() {
				_ = syscall.Kill(-pid, syscall.SIGTERM)
			})
			killTimer = time.AfterFunc(waitDelay, func() {
				escalated.Store(true)
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			})
		}
		mu.Unlock()
		return coopErr
	}
	cmd.WaitDelay = waitDelay + 100*time.Millisecond

	didEscalate = func() bool {
		return escalated.Load()
	}
	stop = func() {
		mu.Lock()
		stopped = true
		if termTimer != nil {
			termTimer.Stop()
		}
		if killTimer != nil {
			killTimer.Stop()
		}
		mu.Unlock()
	}
	return didEscalate, stop
}

func normalizeProcessGroupKillError(err error) error {
	if errors.Is(err, syscall.ESRCH) {
		return os.ErrProcessDone
	}
	return err
}
