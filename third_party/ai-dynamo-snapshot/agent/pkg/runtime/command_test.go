// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSetGracefulProcessGroupCancellation(t *testing.T) {
	t.Run("graceful SIGTERM exit does not escalate to SIGKILL", func(t *testing.T) {
		marker := filepath.Join(t.TempDir(), "sigterm-received")
		script := filepath.Join(t.TempDir(), "graceful.sh")
		if err := os.WriteFile(script, []byte("#!/bin/sh\ntrap 'echo term > "+marker+"; exit 0' TERM\nwhile :; do sleep 0.02; done\n"), 0o700); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		cmd := exec.CommandContext(ctx, script)
		didEscalate, stop := SetGracefulProcessGroupCancellation(cmd, 2*time.Second)
		defer stop()

		_ = cmd.Run()
		stop()

		if didEscalate() {
			t.Fatal("expected graceful exit before waitDelay without SIGKILL escalation")
		}
		data, err := os.ReadFile(marker)
		if err != nil || strings.TrimSpace(string(data)) != "term" {
			t.Fatalf("expected SIGTERM trap marker, got %q (%v)", data, err)
		}
	})

	t.Run("process ignoring SIGTERM escalates after waitDelay", func(t *testing.T) {
		script := filepath.Join(t.TempDir(), "stuck.sh")
		if err := os.WriteFile(script, []byte("#!/bin/sh\ntrap '' TERM\nwhile :; do sleep 0.05; done\n"), 0o700); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		cmd := exec.CommandContext(ctx, script)
		didEscalate, stop := SetGracefulProcessGroupCancellation(cmd, 120*time.Millisecond)
		defer stop()

		err := cmd.Run()
		stop()

		if err == nil {
			t.Fatal("expected non-nil error when stuck command is killed after waitDelay")
		}
		if !didEscalate() {
			t.Fatal("expected didEscalate() == true after waitDelay elapsed")
		}
	})
}

func TestUnfreezeCgroup(t *testing.T) {
	if err := UnfreezeCgroup(""); err != nil {
		t.Fatalf("UnfreezeCgroup(empty): %v", err)
	}
	if err := UnfreezeCgroup(filepath.Join(t.TempDir(), "missing")); err != nil {
		t.Fatalf("UnfreezeCgroup(missing): %v", err)
	}

	cgDir := t.TempDir()
	freezePath := filepath.Join(cgDir, "cgroup.freeze")
	if err := os.WriteFile(freezePath, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := UnfreezeCgroup(cgDir); err != nil {
		t.Fatalf("UnfreezeCgroup(frozen): %v", err)
	}
	got, err := os.ReadFile(freezePath)
	if err != nil || strings.TrimSpace(string(got)) != "0" {
		t.Fatalf("cgroup.freeze = %q (%v), want 0", got, err)
	}
}
