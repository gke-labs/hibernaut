// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestPostDumpRefreezeHoldsSeizeBarrierThawCgroupsFrozenThroughOverlayCapture(t *testing.T) {
	fakeCgRoot := t.TempDir()
	relSlice := "/kubepods.slice/kubepods-pod-hop2.slice/cri-containerd-trainer.scope"
	cgDir := filepath.Join(fakeCgRoot, relSlice)
	if err := os.MkdirAll(cgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	freezeFile := filepath.Join(cgDir, "cgroup.freeze")
	eventsFile := filepath.Join(cgDir, "cgroup.events")
	if err := os.WriteFile(freezeFile, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(eventsFile, []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	upperDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(upperDir, "step.txt"), []byte("hop2-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	checkpointDir := t.TempDir()
	markerDir := t.TempDir()

	origCgRoot := hostCgroupRoot
	origSafeFn := checkFreezeHostCgroupDirSafeFunc
	origPollInterval := cgroupFreezePollInterval
	origMarkerDir := snapshotruntime.FrozenPodSlicesMarkerDir
	origGPU := captureGPUFunc
	origCaptureOverlay := captureOverlayFunc
	origDumpOpts := executeCRIUDumpWithOptsFunc
	origDump := executeCRIUDumpFunc
	t.Cleanup(func() {
		hostCgroupRoot = origCgRoot
		checkFreezeHostCgroupDirSafeFunc = origSafeFn
		cgroupFreezePollInterval = origPollInterval
		snapshotruntime.FrozenPodSlicesMarkerDir = origMarkerDir
		captureGPUFunc = origGPU
		captureOverlayFunc = origCaptureOverlay
		executeCRIUDumpWithOptsFunc = origDumpOpts
		executeCRIUDumpFunc = origDump
	})

	hostCgroupRoot = fakeCgRoot
	cgroupFreezePollInterval = 500 * time.Microsecond
	snapshotruntime.FrozenPodSlicesMarkerDir = markerDir
	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}
	executeCRIUDumpFunc = nil
	// Simulate SeizeBarrierThawOptions mid-dump thaw (cgroup.freeze=0 and frozen=0),
	// then deterministically verify captureCheckpointWithRunOptions re-writes
	// cgroup.freeze=1, waits for frozen=1 BEFORE captureOverlay runs, and holds
	// cgroup.freeze == 1 throughout captureOverlay execution.
	var sawMidDumpZero atomic.Bool
	var sawPostDumpRefreeze atomic.Bool
	var sawFrozenInsideOverlay atomic.Bool
	refreezeReqCh := make(chan struct{}, 1)
	doneWatch := make(chan struct{})
	defer close(doneWatch)

	checkFreezeHostCgroupDirSafeFunc = func(_, _ string) error {
		if sawMidDumpZero.Load() {
			select {
			case refreezeReqCh <- struct{}{}:
			default:
			}
		}
		return nil
	}

	go func() {
		select {
		case <-doneWatch:
			return
		case <-refreezeReqCh:
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			select {
			case <-doneWatch:
				return
			default:
			}
			raw, _ := os.ReadFile(freezeFile)
			if strings.TrimSpace(string(raw)) == "1" {
				if err := os.WriteFile(eventsFile, []byte("populated 1\nfrozen 1\n"), 0o644); err == nil {
					sawPostDumpRefreeze.Store(true)
				}
				return
			}
			runtime.Gosched()
			time.Sleep(250 * time.Microsecond)
		}
	}()

	executeCRIUDumpWithOptsFunc = func(_ context.Context, _ *rpc.CriuOpts, dumpDir string, _ *types.CRIUSettings, runOpts *criu.DumpRunOptions, _ logr.Logger) (time.Duration, error) {
		if runOpts == nil || runOpts.SeizeThaw == nil || len(runOpts.SeizeThaw.FrozenCgroupDirs) == 0 {
			t.Fatal("expected SeizeBarrierThawOptions to be armed for AgentFreezeCgroupPaths")
		}
		rawBefore, _ := os.ReadFile(freezeFile)
		if strings.TrimSpace(string(rawBefore)) != "1" {
			t.Fatalf("expected cgroup.freeze == 1 before dump, got %q", string(rawBefore))
		}
		writeOverlayTestDump(t, dumpDir)
		// Simulate SeizeBarrierThawOptions mid-dump thaw: set cgroup.freeze=0 and frozen=0.
		if err := os.WriteFile(eventsFile, []byte("populated 1\nfrozen 0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(freezeFile, []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		sawMidDumpZero.Store(true)
		return time.Millisecond, nil
	}

	captureOverlayFunc = func(uDir string, ov types.OverlayManifest, ckptDir string, l logr.Logger) error {
		rawFreeze, fErr := os.ReadFile(freezeFile)
		if fErr != nil {
			return fErr
		}
		rawEvents, eErr := os.ReadFile(eventsFile)
		if eErr != nil {
			return eErr
		}
		if strings.TrimSpace(string(rawFreeze)) != "1" || !hasCgroupEventsFrozen(rawEvents) {
			t.Fatalf("expected cgroup to remain frozen (freeze=%q, events=%q) while captureOverlay executes", string(rawFreeze), string(rawEvents))
		}
		sawFrozenInsideOverlay.Store(true)
		return captureOverlay(uDir, ov, ckptDir, l)
	}

	state := &types.CheckpointContainerSnapshot{
		PID:                    os.Getpid(),
		UpperDir:               upperDir,
		AgentFreezeCgroupPaths: []string{relSlice},
	}
	data := &types.CheckpointManifest{}
	_, err := captureCheckpointWithRunOptions(
		context.Background(),
		&rpc.CriuOpts{},
		&types.CRIUSettings{},
		data,
		state,
		checkpointDir,
		"",
		logr.Discard(),
		nil,
		nil,
		nil,
		nil,
		false,
	)
	if err != nil {
		t.Fatalf("captureCheckpointWithRunOptions failed: %v", err)
	}
	if !sawPostDumpRefreeze.Load() || !sawFrozenInsideOverlay.Load() {
		t.Fatalf("expected post-dump re-freeze (%t) and frozen cgroup inside captureOverlay (%t)", sawPostDumpRefreeze.Load(), sawFrozenInsideOverlay.Load())
	}
	finalFreeze, err := os.ReadFile(freezeFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(finalFreeze)) != "0" {
		t.Fatalf("expected cgroup.freeze == 0 after captureOverlay completes, got %q", string(finalFreeze))
	}
	markers, _ := os.ReadDir(markerDir)
	if len(markers) != 0 {
		t.Fatalf("expected 0 leftover freeze markers after capture, got %d", len(markers))
	}
}

func TestReleaseAckPreventsPrematureNotifyCloseAndCgroupKill(t *testing.T) {
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)

	origResolve := resolveHostPIDsForCUDAFunc
	origQuiesce := quiesceHostCUDAProcessTreeFunc
	origRestore := restoreAndUnlockHostCUDAFunc
	origKillCg := killHostContainerCgroupFunc
	origKillPID := killRestoreHostPIDFunc
	origLibCUDA := agentDriverLibCUDAPath
	t.Cleanup(func() {
		resolveHostPIDsForCUDAFunc = origResolve
		quiesceHostCUDAProcessTreeFunc = origQuiesce
		restoreAndUnlockHostCUDAFunc = origRestore
		killHostContainerCgroupFunc = origKillCg
		killRestoreHostPIDFunc = origKillPID
		agentDriverLibCUDAPath = origLibCUDA
	})

	fakeLib := filepath.Join(t.TempDir(), "libcuda.so.1")
	if err := os.WriteFile(fakeLib, []byte("cuda"), 0o644); err != nil {
		t.Fatal(err)
	}
	devIno, err := statRegularDevIno(fakeLib)
	if err != nil {
		t.Fatal(err)
	}
	agentDriverLibCUDAPath = fakeLib

	var killedCount atomic.Int32
	killHostContainerCgroupFunc = func(_, _ string) error {
		killedCount.Add(1)
		return nil
	}
	killRestoreHostPIDFunc = func(_ int) {
		killedCount.Add(1)
	}
	resolveHostPIDsForCUDAFunc = func(_, _ string, pids []int) ([]int, error) {
		return []int{99991}, nil
	}
	restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
		return cuda.RestorePhaseTimings{RestoreDuration: time.Millisecond}, nil
	}

	targetRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(targetRoot, "proc"), 0o755); err != nil {
		t.Fatal(err)
	}
	snap := &types.RestoreContainerSnapshot{
		TargetRoot:            targetRoot,
		CgroupRoot:            "/kubepods.slice/pod-m04/trainer.scope",
		ExpectedLibCUDADevIno: formatDevIno(devIno),
	}

	for iter := range 30 {
		var quiescedDetached atomic.Bool
		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			return func() {
				time.Sleep(2 * time.Millisecond)
				quiescedDetached.Store(true)
			}, nil
		}

		dummyCmd := exec.Command("true")
		hostIPC, err := attachHostCUDARestoreIPC(context.Background(), logr.Discard(), dummyCmd, RestoreRequest{}, snap, "")
		if err != nil {
			t.Fatalf("iter %d attachHostCUDARestoreIPC: %v", iter, err)
		}
		if len(dummyCmd.ExtraFiles) != 2 {
			t.Fatalf("expected 2 ExtraFiles, got %d", len(dummyCmd.ExtraFiles))
		}
		// Duplicate child ends before hostIPC.CloseChildFDs() closes dummyCmd.ExtraFiles in parent.
		childNotify, err := dupOSFileForTest(dummyCmd.ExtraFiles[0])
		if err != nil {
			t.Fatal(err)
		}
		childAck, err := dupOSFileForTest(dummyCmd.ExtraFiles[1])
		if err != nil {
			_ = childNotify.Close()
			t.Fatal(err)
		}
		hostIPC.CloseChildFDs()

		client := NewHostCUDARestoreClient(childNotify, childAck)
		_, releaseFn, err := client.RestoreCUDAOnHost(context.Background(), HostCUDARestoreRequest{
			RestoredPID:     10,
			RestorePIDs:     []int{10},
			UsesCoordinator: false,
		})
		if err != nil {
			_ = childNotify.Close()
			_ = childAck.Close()
			hostIPC.Finish()
			t.Fatalf("iter %d RestoreCUDAOnHost: %v", iter, err)
		}

		releaseFn(true)
		if !quiescedDetached.Load() {
			t.Fatalf("iter %d: releaseFn(true) returned before host ptrace detach (releaseQuiesced) completed", iter)
		}
		_ = childNotify.Close()
		_ = childAck.Close()
		hostIPC.Finish()

		if got := killedCount.Load(); got != 0 {
			t.Fatalf("iter %d: restored GPU tasks were spuriously killed (%d kills) after clean releaseFn(true)", iter, got)
		}
	}

	// Verify agent-side finishFn() waits for the watcher goroutine before closing
	// notifyRead/ackWrite even if the child exits right after sending release without
	// waiting for ack (catches premature notifyRead.Close() before dec.Decode(&relMsg)).
	t.Run("agent_finishFn_waits_for_watcher_before_closing_notifyRead", func(t *testing.T) {
		killedCount.Store(0)
		restoreEntered := make(chan struct{})
		allowRestoreReturn := make(chan struct{})
		var quiescedDetached atomic.Bool

		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			return func() {
				quiescedDetached.Store(true)
			}, nil
		}
		restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
			close(restoreEntered)
			<-allowRestoreReturn
			return cuda.RestorePhaseTimings{RestoreDuration: time.Millisecond}, nil
		}

		dummyCmd := exec.Command("true")
		hostIPC, err := attachHostCUDARestoreIPC(context.Background(), logr.Discard(), dummyCmd, RestoreRequest{}, snap, "")
		if err != nil {
			t.Fatalf("attachHostCUDARestoreIPC: %v", err)
		}
		childNotify, err := dupOSFileForTest(dummyCmd.ExtraFiles[0])
		if err != nil {
			t.Fatal(err)
		}
		childAck, err := dupOSFileForTest(dummyCmd.ExtraFiles[1])
		if err != nil {
			_ = childNotify.Close()
			t.Fatal(err)
		}
		hostIPC.CloseChildFDs()

		// Send cuda_restore first and wait until restoreAndUnlockHostCUDAFunc is entered so
		// json.Decoder/bufio.Reader has NOT yet read the release frame from notifyRead.
		if _, err := childNotify.WriteString("{\"op\":\"cuda_restore\",\"restored_pid\":10,\"restore_pids\":[10]}\n"); err != nil {
			t.Fatal(err)
		}
		go func() {
			buf := make([]byte, 512)
			for {
				if _, rErr := childAck.Read(buf); rErr != nil {
					return
				}
			}
		}()

		<-restoreEntered
		// Queue clean release in the kernel pipe buffer (still unread by watcher) and close
		// childNotify as if the child exited without waiting for the release ack.
		if _, err := childNotify.WriteString("{\"op\":\"release\",\"ok\":true}\n"); err != nil {
			t.Fatal(err)
		}
		_ = childNotify.Close()

		finishDone := make(chan struct{})
		go func() {
			hostIPC.Finish()
			close(finishDone)
		}()
		// Give finishFn() time to enter its wait path while watcher is still inside restoreAndUnlockHostCUDAFunc.
		time.Sleep(15 * time.Millisecond)
		close(allowRestoreReturn)
		<-finishDone
		_ = childAck.Close()

		if !quiescedDetached.Load() {
			t.Fatal("expected finishFn() to wait for watcher releaseQuiesced completion")
		}
		if got := killedCount.Load(); got != 0 {
			t.Fatalf("premature notifyRead close in finishFn() caused %d spurious cgroup/task kills", got)
		}
	})
}

func dupOSFileForTest(f *os.File) (*os.File, error) {
	dupFD, err := unix.Dup(int(f.Fd()))
	if err != nil {
		return nil, err
	}
	unix.CloseOnExec(dupFD)
	return os.NewFile(uintptr(dupFD), f.Name()), nil
}
