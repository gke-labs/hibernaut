// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

func installFakeCUDAHelper(t *testing.T, script string) {
	t.Helper()
	helper := filepath.Join(t.TempDir(), "cuda-checkpoint-helper")
	if err := os.WriteFile(helper, []byte("#!/bin/sh\n"+script), 0700); err != nil {
		t.Fatal(err)
	}
	originalHelper := cudaCheckpointHelperBinary
	cudaCheckpointHelperBinary = helper
	t.Cleanup(func() { cudaCheckpointHelperBinary = originalHelper })
}

func TestRunActionCancellationIsBounded(t *testing.T) {
	installFakeCUDAHelper(t, "sleep 300 &\nwait\n")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	started := time.Now()
	err := runAction(ctx, 11, actionCheckpoint, "", cudaCheckpointHelperBinary, true, logr.Discard())
	duration := time.Since(started)
	if err == nil || !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) {
		t.Fatalf("runAction() error = %v", err)
	}
	if duration > helperWaitDelay+time.Second {
		t.Fatalf("runAction() took %s after cancellation", duration)
	}
}

type recordedLogEntry struct {
	msg string
	kv  []any
}

type recordingLogSink struct {
	mu      sync.Mutex
	entries []recordedLogEntry
}

func (s *recordingLogSink) Init(logr.RuntimeInfo) {}
func (s *recordingLogSink) Enabled(int) bool      { return true }
func (s *recordingLogSink) Info(_ int, msg string, keysAndValues ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, recordedLogEntry{msg: msg, kv: append([]any(nil), keysAndValues...)})
}
func (s *recordingLogSink) Error(_ error, msg string, keysAndValues ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, recordedLogEntry{msg: msg, kv: append([]any(nil), keysAndValues...)})
}
func (s *recordingLogSink) WithValues(...any) logr.LogSink { return s }
func (s *recordingLogSink) WithName(string) logr.LogSink   { return s }

func TestProcessTreeActionSummariesRecordPerPIDTimings(t *testing.T) {
	installFakeCUDAHelper(t, "sleep 0.01\nexit 0\n")
	sink := &recordingLogSink{}
	log := logr.New(sink)
	ctx := context.Background()

	ckptTimings, err := CheckpointProcessTree(ctx, []int{101, 102}, "", t.TempDir(), log)
	if err != nil {
		t.Fatalf("CheckpointProcessTree() error = %v", err)
	}
	if ckptTimings.LockDuration <= 0 || ckptTimings.CheckpointDuration <= 0 || ckptTimings.TotalDuration <= 0 {
		t.Fatalf("expected positive checkpoint sub-durations, got %+v", ckptTimings)
	}

	resTimings, err := RestoreAndUnlockProcessTree(ctx, []int{101, 102}, "", cudaCheckpointHelperBinary, log)
	if err != nil {
		t.Fatalf("RestoreAndUnlockProcessTree() error = %v", err)
	}
	if resTimings.RestoreDuration <= 0 || resTimings.UnlockDuration <= 0 || resTimings.TotalDuration <= 0 {
		t.Fatalf("expected positive restore sub-durations, got %+v", resTimings)
	}

	seenActions := map[string]bool{}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	for _, entry := range sink.entries {
		if entry.msg != "CUDA helper action completed across process tree" {
			continue
		}
		kvMap := map[string]any{}
		for i := 0; i+1 < len(entry.kv); i += 2 {
			if k, ok := entry.kv[i].(string); ok {
				kvMap[k] = entry.kv[i+1]
			}
		}
		act, _ := kvMap["action"].(string)
		seenActions[act] = true
		if gotPIDs, _ := kvMap["pids"].(int); gotPIDs != 2 {
			t.Fatalf("action %q pids = %v, want 2", act, kvMap["pids"])
		}
		for _, reqKey := range []string{"concurrency_limit", "wall_ms", "max_pid_ms", "min_pid_ms", "per_pid_ms"} {
			if _, ok := kvMap[reqKey]; !ok {
				t.Fatalf("action %q summary missing key %q: %v", act, reqKey, kvMap)
			}
		}
		perPID, ok := kvMap["per_pid_ms"].(map[string]int64)
		if !ok || len(perPID) != 2 {
			t.Fatalf("action %q per_pid_ms = %#v, want 2 entries", act, kvMap["per_pid_ms"])
		}
	}
	for _, wantAction := range []string{actionLock, actionCheckpoint, actionRestore, actionUnlock} {
		if !seenActions[wantAction] {
			t.Fatalf("missing action summary for %q; seen=%v", wantAction, seenActions)
		}
	}
}

func TestLockPassesBoundedTimeoutAndOtherActionsOmitTimeout(t *testing.T) {
	argvLog := filepath.Join(t.TempDir(), "argv.log")
	installFakeCUDAHelper(t,
		"printf '%s\\n' \"$*\" >> "+argvLog+"\n"+
			"case \"$*\" in\n"+
			"  *--get-state*) echo running ;;\n"+
			"  *--get-restore-tid*) echo 999 ;;\n"+
			"esac\n"+
			"exit 0\n",
	)

	readLastArgs := func() []string {
		t.Helper()
		raw, err := os.ReadFile(argvLog)
		if err != nil {
			t.Fatalf("read argv log: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		return strings.Fields(lines[len(lines)-1])
	}

	extractTimeout := func(args []string) (int, bool) {
		for i := 0; i < len(args); i++ {
			if args[i] == "--timeout" && i+1 < len(args) {
				v, err := strconv.Atoi(args[i+1])
				if err != nil {
					t.Fatalf("invalid --timeout value %q in %v", args[i+1], args)
				}
				return v, true
			}
		}
		return 0, false
	}

	// 1. No context deadline -> default 30000ms.
	if err := lock(context.Background(), 42, logr.Discard()); err != nil {
		t.Fatalf("lock(no deadline): %v", err)
	}
	if got, ok := extractTimeout(readLastArgs()); !ok || got != 30000 {
		t.Fatalf("lock(no deadline) timeout = (%d, %v), want (30000, true)", got, ok)
	}

	// 2. Short deadline (< 1000ms) -> clamped to 1000ms.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer shortCancel()
	if err := lock(shortCtx, 42, logr.Discard()); err != nil {
		t.Fatalf("lock(short deadline): %v", err)
	}
	if got, ok := extractTimeout(readLastArgs()); !ok || got != 1000 {
		t.Fatalf("lock(short deadline) timeout = (%d, %v), want (1000, true)", got, ok)
	}

	// 3. Long deadline (> 60000ms) -> clamped to 60000ms.
	longCtx, longCancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer longCancel()
	if err := lock(longCtx, 42, logr.Discard()); err != nil {
		t.Fatalf("lock(long deadline): %v", err)
	}
	if got, ok := extractTimeout(readLastArgs()); !ok || got != 60000 {
		t.Fatalf("lock(long deadline) timeout = (%d, %v), want (60000, true)", got, ok)
	}

	// 4. Mid-range deadline with --job-file -> derived from ctx.Deadline() and preserves --job-file.
	midCtx, midCancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer midCancel()
	if err := lockWithJobFile(midCtx, 42, "/tmp/cuda-job.dat", logr.Discard()); err != nil {
		t.Fatalf("lockWithJobFile(mid deadline): %v", err)
	}
	midArgs := readLastArgs()
	if got, ok := extractTimeout(midArgs); !ok || got < 10000 || got > 12000 {
		t.Fatalf("lockWithJobFile(mid deadline) timeout = (%d, %v), want in [10000, 12000]; args=%v", got, ok, midArgs)
	}
	if !strings.Contains(strings.Join(midArgs, " "), "--job-file /tmp/cuda-job.dat") {
		t.Fatalf("lockWithJobFile missing --job-file in args %v", midArgs)
	}

	// 5. checkpoint, restore, unlock, getState, and getRestoreTID must NOT pass --timeout
	// because cuda-checkpoint-helper rejects --timeout for non-lock actions.
	if err := checkpoint(midCtx, 42, logr.Discard()); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("checkpoint unexpectedly passed --timeout: %v", readLastArgs())
	}

	if err := checkpointWithJobFile(midCtx, 42, "/tmp/cuda-job.dat", logr.Discard()); err != nil {
		t.Fatalf("checkpointWithJobFile: %v", err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("checkpointWithJobFile unexpectedly passed --timeout: %v", readLastArgs())
	}

	if err := restoreProcess(midCtx, 42, "", cudaCheckpointHelperBinary, logr.Discard()); err != nil {
		t.Fatalf("restoreProcess: %v", err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("restoreProcess unexpectedly passed --timeout: %v", readLastArgs())
	}

	if err := unlockWithJobFile(midCtx, 42, "/tmp/cuda-job.dat", cudaCheckpointHelperBinary, logr.Discard()); err != nil {
		t.Fatalf("unlockWithJobFile: %v", err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("unlockWithJobFile unexpectedly passed --timeout: %v", readLastArgs())
	}

	if state, err := getStateWithJobFile(midCtx, 42, "/tmp/cuda-job.dat", cudaCheckpointHelperBinary); err != nil || state != "running" {
		t.Fatalf("getStateWithJobFile = (%q, %v), want (\"running\", nil)", state, err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("getStateWithJobFile unexpectedly passed --timeout: %v", readLastArgs())
	}

	if tid, err := getRestoreTID(midCtx, 42, "/tmp/cuda-job.dat", cudaCheckpointHelperBinary); err != nil || tid != 999 {
		t.Fatalf("getRestoreTID = (%d, %v), want (999, nil)", tid, err)
	}
	if _, ok := extractTimeout(readLastArgs()); ok {
		t.Fatalf("getRestoreTID unexpectedly passed --timeout: %v", readLastArgs())
	}
}

func TestCommandWithLoaderInhibitCacheBundledLoaderPassesInhibitRpathAndLibraryPath(t *testing.T) {
	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skipf("gcc unavailable: %v", err)
	}
	dir := t.TempDir()
	src := filepath.Join(dir, "probe.c")
	if err := os.WriteFile(src, []byte("int main(void) { return 0; }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	nativeBin := filepath.Join(dir, "native")
	if out, err := exec.Command(gccPath, "-O2", "-o", nativeBin, src).CombinedOutput(); err != nil {
		t.Fatalf("compile native: %v\n%s", err, out)
	}
	lddOut, err := exec.Command("ldd", nativeBin).CombinedOutput()
	if err != nil {
		t.Fatalf("ldd: %v\n%s", err, lddOut)
	}
	var hostLoader string
	for field := range strings.FieldsSeq(string(lddOut)) {
		if strings.HasPrefix(field, "/") && strings.Contains(filepath.Base(field), "ld-linux") {
			if _, stErr := os.Stat(field); stErr == nil {
				hostLoader = field
				break
			}
		}
	}
	if hostLoader == "" {
		t.Fatalf("could not locate host ld-linux in ldd output:\n%s", lddOut)
	}

	bundledBin := filepath.Join(dir, "bundled")
	if out, err := exec.Command(
		gccPath, "-O2",
		"-Wl,--dynamic-linker,"+bundledLoaderAbsPath,
		"-Wl,--enable-new-dtags,-rpath,/tmp/snapshot-binaries/libc:/tmp/snapshot-binaries/lib",
		"-o", bundledBin, src,
	).CombinedOutput(); err != nil {
		t.Fatalf("compile bundled: %v\n%s", err, out)
	}

	lf, err := os.Open(hostLoader)
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	clearPinned := SetPinnedLoaderFDPath(fmt.Sprintf("/proc/self/fd/%d", lf.Fd()))
	defer clearPinned()

	bf, err := os.Open(bundledBin)
	if err != nil {
		t.Fatal(err)
	}
	defer bf.Close()

	cmd, closeCmd := CommandWithLoaderInhibitCache(
		context.Background(),
		fmt.Sprintf("/proc/self/fd/%d", bf.Fd()),
		"--action", "restore",
	)
	defer closeCmd()

	wantArgs := []string{
		"/proc/self/fd/3",
		"--inhibit-cache",
		"--inhibit-rpath", "",
		"--library-path", bundledLoaderLibraryPath,
		"/proc/self/fd/4",
		"--action", "restore",
	}
	if !reflect.DeepEqual(cmd.Args, wantArgs) {
		t.Fatalf("cmd.Args = %#v, want %#v", cmd.Args, wantArgs)
	}
	if out, runErr := cmd.CombinedOutput(); runErr != nil {
		t.Fatalf("pinned bundled loader execution failed: %v\n%s", runErr, out)
	}
}
