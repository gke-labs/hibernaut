// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

type rc13FakeRuntime struct {
	restoreFakeRuntime
}

type rc13RecordingMountPoint struct {
	name   string
	nsFile *os.File
	events *[]string
	mu     *sync.Mutex
}

func (m *rc13RecordingMountPoint) record(ev string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	*m.events = append(*m.events, ev)
}

func (m *rc13RecordingMountPoint) Unmount(context.Context) error {
	m.record("unmount:" + m.name)
	return nil
}

func (m *rc13RecordingMountPoint) Release() error {
	m.record("release:" + m.name)
	return nil
}

func (m *rc13RecordingMountPoint) NsFd() *os.File {
	return m.nsFile
}

type rc13RecordingMounter struct {
	mu     sync.Mutex
	events []string
	nsFile *os.File
}

func (m *rc13RecordingMounter) record(ev string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, ev)
}

func (m *rc13RecordingMounter) snapshotEvents() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.events))
	copy(out, m.events)
	return out
}

func (m *rc13RecordingMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	m.record("MountBundle")
	return nil, errors.New("MountBundle must never be called during restore")
}

func (m *rc13RecordingMounter) MountBundleForCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	m.record("MountBundleForCuInterpose")
	return nil, errors.New("MountBundleForCuInterpose must never be called during restore")
}

func (m *rc13RecordingMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	m.record("MountArtifact")
	return nil, errors.New("MountArtifact must never be called during restore")
}

func (m *rc13RecordingMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	m.record("MountPageBroker")
	return nil, errors.New("MountPageBroker must never be called during restore")
}

func (m *rc13RecordingMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	m.record("MountCuInterpose")
	return &rc13RecordingMountPoint{name: "snapshot-cuda", nsFile: m.nsFile, events: &m.events, mu: &m.mu}, nil
}

func (m *rc13RecordingMounter) MountCuInterposePID(_ context.Context, pid int) (nsmount.MountPoint, error) {
	m.record(fmt.Sprintf("MountCuInterposePID:%d", pid))
	return &rc13RecordingMountPoint{name: "snapshot-cuda", nsFile: m.nsFile, events: &m.events, mu: &m.mu}, nil
}

// TestZeroSnapshotBinariesContainerMountsOnRestore verifies
// Restore() never mounts /tmp/snapshot-binaries (MountBundle / MountBundleForCuInterpose),
// /tmp/checkpoint (MountArtifact), or /tmp/pagebroker (MountPageBroker) into workload
// containers. Non-CuInterpose CPU/GPU restores perform 0 container mounts, and
// CuInterpose restores mount only /tmp/snapshot-cuda (keepOnSuccess: true).
func TestZeroSnapshotBinariesContainerMountsOnRestore(t *testing.T) {
	setupFakeCuInterposeBundle := func(t *testing.T) (bundleDir string, cuManifest *types.CuInterposeManifest) {
		t.Helper()
		bundleDir = t.TempDir()
		feBytes := []byte("fake-libcuinterpose-frontend-rc13")
		coreBytes := []byte("fake-libcuinterpose-core-rc13")
		if err := os.WriteFile(filepath.Join(bundleDir, types.CuInterposeFrontend), feBytes, 0o444); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bundleDir, types.CuInterposeCore), coreBytes, 0o444); err != nil {
			t.Fatal(err)
		}
		feSum := sha256.Sum256(feBytes)
		coreSum := sha256.Sum256(coreBytes)
		return bundleDir, &types.CuInterposeManifest{
			Libraries: map[string]types.CuInterposeLibraryIdentity{
				types.CuInterposeFrontend: {SHA256: hex.EncodeToString(feSum[:])},
				types.CuInterposeCore:     {SHA256: hex.EncodeToString(coreSum[:])},
			},
			PIDs: []int{42},
		}
	}

	t.Run("non-cuinterpose CPU and driver GPU restores invoke zero container mounts", func(t *testing.T) {
		for _, isGPU := range []bool{false, true} {
			mode := "cpu"
			if isGPU {
				mode = "driver_gpu_no_cuinterpose"
			}
			t.Run(mode, func(t *testing.T) {
				origInspect := inspectRestoreFunc
				origExec := execNSRestoreFunc
				origValidate := validateRestoredProcessFunc
				origCgroups := restorePodSliceCgroupsFunc
				origAlign := alignRestoredProcFunc
				t.Cleanup(func() {
					inspectRestoreFunc = origInspect
					execNSRestoreFunc = origExec
					validateRestoredProcessFunc = origValidate
					restorePodSliceCgroupsFunc = origCgroups
					alignRestoredProcFunc = origAlign
				})

				base := t.TempDir()
				uid := "zero-mounts-" + mode
				artifactDir, err := nsmount.ResolveArtifactPath(base, uid, "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(artifactDir, 0o700); err != nil {
					t.Fatal(err)
				}
				manifest := types.NewCheckpointManifest(
					uid,
					"main",
					types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
					types.SourcePodManifest{},
					types.OverlayManifest{},
					types.HostManifest{},
				)
				if isGPU {
					manifest.CUDA = types.CUDAManifest{
						PIDs:           []int{42},
						SourceGPUUUIDs: []string{"GPU-src-0"},
					}
				}
				if err := types.WriteManifest(artifactDir, manifest); err != nil {
					t.Fatal(err)
				}

				inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
					return &types.RestoreContainerSnapshot{
						PlaceholderPID: 777,
						TargetRoot:     t.TempDir(),
					}, 0, nil
				}

				var gotCkptPath string
				var gotMountPoint nsmount.MountPoint
				execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot, mp nsmount.MountPoint, ckptPath string, _ *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
					gotCkptPath = ckptPath
					gotMountPoint = mp
					return &RestoreInNamespaceResult{RestoredPID: 88}, nil
				}
				validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }
				restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
				alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error { return nil }

				mounter := &rc13RecordingMounter{}
				res, err := Restore(context.Background(), &rc13FakeRuntime{}, testr.New(t), RestoreRequest{
					BasePath:                 base,
					ContentUID:               uid,
					ArtifactContainerName:    "main",
					DestinationContainerName: "main",
					ContainerID:              "containerd://rc13-" + mode,
					SkipCompatCheck:          true,
				}, mounter)
				if err != nil {
					t.Fatalf("Restore(%s) unexpected error: %v", mode, err)
				}
				if res.RestoredPID != 88 || res.PlaceholderHostPID != 777 {
					t.Fatalf("RestoreResult = %+v, want RestoredPID=88 PlaceholderHostPID=777", res)
				}
				if got := mounter.snapshotEvents(); len(got) != 0 {
					t.Fatalf("expected 0 container mount events for %s restore, got %v", mode, got)
				}
				if gotMountPoint != nil {
					t.Fatalf("expected nil targetMountPoint for %s restore, got %v", mode, gotMountPoint)
				}
				if gotCkptPath != artifactDir {
					t.Fatalf("execNSRestore checkpointPath = %q, want host artifactDir %q", gotCkptPath, artifactDir)
				}
			})
		}
	})

	t.Run("cuinterpose restore mounts only /tmp/snapshot-cuda and never mounts /tmp/snapshot-binaries", func(t *testing.T) {
		bundleDir, cuManifest := setupFakeCuInterposeBundle(t)

		for _, failExec := range []bool{false, true} {
			caseName := "success_releases_mount_fd"
			if failExec {
				caseName = "failure_unmounts_snapshot_cuda"
			}
			t.Run(caseName, func(t *testing.T) {
				origBundle := cuInterposeBundlePath
				origInspect := inspectRestoreFunc
				origExec := execNSRestoreFunc
				origValidate := validateRestoredProcessFunc
				origCgroups := restorePodSliceCgroupsFunc
				origAlign := alignRestoredProcFunc
				t.Cleanup(func() {
					cuInterposeBundlePath = origBundle
					inspectRestoreFunc = origInspect
					execNSRestoreFunc = origExec
					validateRestoredProcessFunc = origValidate
					restorePodSliceCgroupsFunc = origCgroups
					alignRestoredProcFunc = origAlign
				})
				cuInterposeBundlePath = bundleDir

				base := t.TempDir()
				uid := "cu-mount-" + caseName
				artifactDir, err := nsmount.ResolveArtifactPath(base, uid, "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(artifactDir, 0o700); err != nil {
					t.Fatal(err)
				}
				manifest := types.NewCheckpointManifest(
					uid,
					"main",
					types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
					types.SourcePodManifest{},
					types.OverlayManifest{},
					types.HostManifest{},
				)
				manifest.CUDA = types.CUDAManifest{
					PIDs:           []int{42},
					SourceGPUUUIDs: []string{"GPU-src-0"},
				}
				manifest.CuInterpose = cuManifest
				if err := types.WriteManifest(artifactDir, manifest); err != nil {
					t.Fatal(err)
				}

				inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
					return &types.RestoreContainerSnapshot{
						PlaceholderPID: 901,
						TargetRoot:     t.TempDir(),
					}, 0, nil
				}
				var gotCkptPath string
				var gotMountPoint nsmount.MountPoint
				execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot, mp nsmount.MountPoint, ckptPath string, _ *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
					gotCkptPath = ckptPath
					gotMountPoint = mp
					if failExec {
						return nil, errors.New("simulated nsrestore failure")
					}
					return &RestoreInNamespaceResult{RestoredPID: 109}, nil
				}
				validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }
				restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
				alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error { return nil }

				mounter := &rc13RecordingMounter{}
				_, err = Restore(context.Background(), &rc13FakeRuntime{}, testr.New(t), RestoreRequest{
					BasePath:                 base,
					ContentUID:               uid,
					ArtifactContainerName:    "main",
					DestinationContainerName: "main",
					ContainerID:              "containerd://rc13-" + caseName,
					SkipCompatCheck:          true,
				}, mounter)

				if gotMountPoint == nil {
					t.Fatal("expected non-nil CuInterpose mount point passed to execNSRestore")
				}
				if gotCkptPath != artifactDir {
					t.Fatalf("execNSRestore checkpointPath = %q, want %q", gotCkptPath, artifactDir)
				}

				var wantEvents []string
				if failExec {
					if err == nil {
						t.Fatal("expected Restore error when execNSRestore fails")
					}
					wantEvents = []string{"MountCuInterposePID:901", "unmount:snapshot-cuda"}
				} else {
					if err != nil {
						t.Fatalf("Restore unexpected error: %v", err)
					}
					wantEvents = []string{"MountCuInterposePID:901", "release:snapshot-cuda"}
				}
				if got := mounter.snapshotEvents(); !reflect.DeepEqual(got, wantEvents) {
					t.Fatalf("mount events = %v, want %v", got, wantEvents)
				}
			})
		}
	})
}

// TestHostCUDARestoreIPCProtocolAndKillBeforeUnquiesce verifies
//   - QuiesceRestoredProcessTreeForCuInterpose and RestoreAndUnlockProcessTree execute
//     on the host side (hibernaut-agent) with resolved host PIDs and per-command
//     CUDA_CHECKPOINT_JOB_FILE isolation (zero process-global os.Setenv mutation).
//   - Failures in RestoreAndUnlockProcessTree propagate over IPC to nsrestore and kill
//     the container cgroup + host PIDs before releasing ptrace-quiesced threads.
//   - Failures in RestoreCuInterpose (release(false)) or premature child exit (EOF)
//     invoke KillContainerCgroup and SIGKILL on resolved host PIDs strictly BEFORE
//     calling releaseQuiesced().
func TestHostCUDARestoreIPCProtocolAndKillBeforeUnquiesce(t *testing.T) {
	setupFakeAgentLibCUDA := func(t *testing.T) (libPath string, devIno string) {
		t.Helper()
		libPath = filepath.Join(t.TempDir(), "libcuda.so.1")
		if err := os.WriteFile(libPath, []byte("fake-host-libcuda"), 0o644); err != nil {
			t.Fatal(err)
		}
		pair, err := statRegularDevIno(libPath)
		if err != nil {
			t.Fatal(err)
		}
		return libPath, formatDevIno(pair)
	}

	startDirectIPC := func(
		t *testing.T,
		ctx context.Context,
		req RestoreRequest,
		snap *types.RestoreContainerSnapshot,
		hostCheckpointPath string,
	) (client *HostCUDARestoreClient, closeClientPipe func(), finish func()) {
		t.Helper()
		cmd := &exec.Cmd{}
		hostIPC, err := attachHostCUDARestoreIPC(ctx, testr.New(t), cmd, req, snap, hostCheckpointPath)
		if err != nil {
			t.Fatalf("attachHostCUDARestoreIPC: %v", err)
		}
		finishFn := hostIPC.Finish
		if len(cmd.ExtraFiles) != 2 {
			finishFn()
			t.Fatalf("ExtraFiles len = %d, want 2", len(cmd.ExtraFiles))
		}
		notifyDupFD, err := unix.Dup(int(cmd.ExtraFiles[0].Fd()))
		if err != nil {
			finishFn()
			t.Fatalf("dup notifyWrite: %v", err)
		}
		ackDupFD, err := unix.Dup(int(cmd.ExtraFiles[1].Fd()))
		if err != nil {
			_ = unix.Close(notifyDupFD)
			finishFn()
			t.Fatalf("dup ackRead: %v", err)
		}
		hostIPC.CloseChildFDs()

		notifyFile := os.NewFile(uintptr(notifyDupFD), "client-notify-write")
		ackFile := os.NewFile(uintptr(ackDupFD), "client-ack-read")
		var closeOnce sync.Once
		closeClient := func() {
			closeOnce.Do(func() {
				_ = notifyFile.Close()
				_ = ackFile.Close()
			})
		}
		return NewHostCUDARestoreClient(notifyFile, ackFile), closeClient, finishFn
	}

	t.Run("happy path executes host cuda-checkpoint-helper with context-isolated CUDA_CHECKPOINT_JOB_FILE", func(t *testing.T) {
		origLibPath := agentDriverLibCUDAPath
		origResolve := resolveHostPIDsForCUDAFunc
		origQuiesce := quiesceHostCUDAProcessTreeFunc
		origRestore := restoreAndUnlockHostCUDAFunc
		origKillCg := killHostContainerCgroupFunc
		origKillPID := killRestoreHostPIDFunc
		origHelper := hostCUDAHelperBinaryPath
		t.Cleanup(func() {
			agentDriverLibCUDAPath = origLibPath
			resolveHostPIDsForCUDAFunc = origResolve
			quiesceHostCUDAProcessTreeFunc = origQuiesce
			restoreAndUnlockHostCUDAFunc = origRestore
			killHostContainerCgroupFunc = origKillCg
			killRestoreHostPIDFunc = origKillPID
			hostCUDAHelperBinaryPath = origHelper
		})

		_ = os.Unsetenv(cuda.JobFileEnv)
		libPath, expectedDevIno := setupFakeAgentLibCUDA(t)
		agentDriverLibCUDAPath = libPath

		ckptDir := t.TempDir()
		stagedJobPath := filepath.Join(ckptDir, podcontract.CUDAJobFileName)
		const stagedJobContents = "launch-job-token=rc13\n"
		if err := os.WriteFile(stagedJobPath, []byte(stagedJobContents), 0o600); err != nil {
			t.Fatal(err)
		}
		workerTIDs := map[int]map[int]bool{7101: {7109: true}}
		workerJSON, err := json.Marshal(workerTIDs)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ckptDir, cuda.CuInterposeWorkerTIDsFilename), workerJSON, 0o600); err != nil {
			t.Fatal(err)
		}

		helperLogFile := filepath.Join(t.TempDir(), "helper-invocations.log")
		mockHelper := filepath.Join(t.TempDir(), "mock-cuda-checkpoint-helper.sh")
		helperScript := fmt.Sprintf(`#!/bin/sh
set -eu
printf 'ARGS=%%s|ENV_JOB=%%s|CONTENT=%%s\n' "$*" "${CUDA_CHECKPOINT_JOB_FILE:-}" "$(cat "${CUDA_CHECKPOINT_JOB_FILE}")" >> %q
echo "mutated-by-driver" > "${CUDA_CHECKPOINT_JOB_FILE}"
`, helperLogFile)
		if err := os.WriteFile(mockHelper, []byte(helperScript), 0o755); err != nil {
			t.Fatal(err)
		}
		hostCUDAHelperBinaryPath = mockHelper
		restoreAndUnlockHostCUDAFunc = cuda.RestoreAndUnlockProcessTree

		var mu sync.Mutex
		var events []string
		rec := func(ev string) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, ev)
		}

		resolveHostPIDsForCUDAFunc = func(_ string, _ string, nsPIDs []int) ([]int, error) {
			if reflect.DeepEqual(nsPIDs, []int{42}) {
				return []int{7101}, nil
			}
			if reflect.DeepEqual(nsPIDs, []int{42, 43}) {
				return []int{7101, 7102}, nil
			}
			return nil, fmt.Errorf("unexpected nsPIDs %v", nsPIDs)
		}
		var workingJobDuringQuiesce string
		quiesceHostCUDAProcessTreeFunc = func(qCtx context.Context, rPIDs, wPIDs []int, helperBin string, _ logr.Logger) (func(), error) {
			if !reflect.DeepEqual(rPIDs, []int{7101}) || !reflect.DeepEqual(wPIDs, []int{7101, 7102}) {
				return nil, fmt.Errorf("unexpected quiesce PIDs restore=%v wake=%v", rPIDs, wPIDs)
			}
			if helperBin != mockHelper {
				return nil, fmt.Errorf("helperBin = %q, want %q", helperBin, mockHelper)
			}
			rec("quiesce")
			_ = qCtx
			return func() { rec("release_quiesced") }, nil
		}
		killHostContainerCgroupFunc = func(string, string) error {
			rec("kill_cgroup")
			return nil
		}
		killRestoreHostPIDFunc = func(pid int) {
			rec(fmt.Sprintf("kill_pid:%d", pid))
		}

		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        500,
			TargetRoot:            t.TempDir(),
			CgroupRoot:            "/kubepods.slice/pod-rc13.slice/cri-containerd-app.scope",
			CUDADeviceMap:         "GPU-src=GPU-dst",
			ExpectedLibCUDADevIno: expectedDevIno,
		}
		req := RestoreRequest{
			BeforeCUDARestore: func(context.Context) func() {
				rec("before_cuda")
				return func() { rec("release_before") }
			},
		}

		client, closeClient, finish := startDirectIPC(t, context.Background(), req, snap, ckptDir)
		defer finish()
		defer closeClient()

		dur, releaseFn, err := client.RestoreCUDAOnHost(context.Background(), HostCUDARestoreRequest{
			RestoredPID:        42,
			RestorePIDs:        []int{42},
			StoppedSubtreePIDs: []int{42, 43},
			UsesCoordinator:    true,
		})
		if err != nil {
			t.Fatalf("RestoreCUDAOnHost failed: %v", err)
		}
		if dur <= 0 {
			t.Fatalf("expected positive CUDA duration, got %v", dur)
		}

		// Verify process-global environment was NOT mutated by host CUDA restore!
		if gotGlobal := os.Getenv(cuda.JobFileEnv); gotGlobal != "" {
			t.Fatalf("process-global %s was mutated to %q, want empty", cuda.JobFileEnv, gotGlobal)
		}

		// While RestoreCuInterpose is still running (before releaseFn), neither
		// release_quiesced nor release_before nor kill_cgroup may have fired.
		mu.Lock()
		midEvents := append([]string(nil), events...)
		mu.Unlock()
		if !reflect.DeepEqual(midEvents, []string{"before_cuda", "quiesce"}) {
			t.Fatalf("events while CuInterpose in-flight = %v, want [before_cuda quiesce]", midEvents)
		}

		releaseFn(true)
		closeClient()
		finish()

		mu.Lock()
		finalEvents := append([]string(nil), events...)
		mu.Unlock()
		wantFinal := []string{"before_cuda", "quiesce", "release_quiesced", "release_before"}
		if !reflect.DeepEqual(finalEvents, wantFinal) {
			t.Fatalf("final events = %v, want %v", finalEvents, wantFinal)
		}

		// Verify staged job file in checkpoint directory was NOT mutated by driver writes!
		stagedAfter, err := os.ReadFile(stagedJobPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(stagedAfter) != stagedJobContents {
			t.Fatalf("staged job file mutated: got %q, want %q", string(stagedAfter), stagedJobContents)
		}

		// Verify mock cuda-checkpoint-helper ran both --action restore and --action unlock
		// with the isolated host working copy in CUDA_CHECKPOINT_JOB_FILE, and that working
		// copy was cleaned up on finish().
		rawHelperLog, err := os.ReadFile(helperLogFile)
		if err != nil {
			t.Fatalf("read helper log: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(rawHelperLog)), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 helper invocations (restore + unlock), got %d:\n%s", len(lines), string(rawHelperLog))
		}
		if !strings.Contains(lines[0], "--action restore --pid 7101 --device-map GPU-src=GPU-dst --job-file ") {
			t.Fatalf("unexpected restore invocation line: %s", lines[0])
		}
		if !strings.Contains(lines[1], "--action unlock --pid 7101 --job-file ") {
			t.Fatalf("unexpected unlock invocation line: %s", lines[1])
		}
		for _, part := range strings.Split(lines[0], "|") {
			if after, ok := strings.CutPrefix(part, "ENV_JOB="); ok {
				workingJobDuringQuiesce = after
			}
		}
		if workingJobDuringQuiesce == "" || workingJobDuringQuiesce == stagedJobPath {
			t.Fatalf("working job file = %q, want distinct host temp path != %q", workingJobDuringQuiesce, stagedJobPath)
		}
		if _, stErr := os.Stat(workingJobDuringQuiesce); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("expected temporary working job file %s to be removed on finish, stat err=%v", workingJobDuringQuiesce, stErr)
		}
	})

	for _, failureCase := range []string{
		"unlock_error",
		"cuinterpose_release_false",
		"cuinterpose_pipe_eof",
	} {
		t.Run("fail_closed_kills_before_release_quiesced_"+failureCase, func(t *testing.T) {
			origLibPath := agentDriverLibCUDAPath
			origResolve := resolveHostPIDsForCUDAFunc
			origQuiesce := quiesceHostCUDAProcessTreeFunc
			origRestore := restoreAndUnlockHostCUDAFunc
			origKillCg := killHostContainerCgroupFunc
			origKillPID := killRestoreHostPIDFunc
			t.Cleanup(func() {
				agentDriverLibCUDAPath = origLibPath
				resolveHostPIDsForCUDAFunc = origResolve
				quiesceHostCUDAProcessTreeFunc = origQuiesce
				restoreAndUnlockHostCUDAFunc = origRestore
				killHostContainerCgroupFunc = origKillCg
				killRestoreHostPIDFunc = origKillPID
			})

			libPath, expectedDevIno := setupFakeAgentLibCUDA(t)
			agentDriverLibCUDAPath = libPath

			var mu sync.Mutex
			var events []string
			rec := func(ev string) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, ev)
			}

			resolveHostPIDsForCUDAFunc = func(_ string, _ string, nsPIDs []int) ([]int, error) {
				if len(nsPIDs) == 1 {
					return []int{8201}, nil
				}
				return []int{8201, 8202}, nil
			}
			quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
				rec("quiesce")
				return func() { rec("release_quiesced") }, nil
			}
			restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
				rec("restore_unlock")
				if failureCase == "unlock_error" {
					return cuda.RestorePhaseTimings{}, errors.New("simulated host RestoreAndUnlockProcessTree failure")
				}
				return cuda.RestorePhaseTimings{}, nil
			}
			killHostContainerCgroupFunc = func(_ string, cgRel string) error {
				rec("kill_cgroup:" + filepath.Base(cgRel))
				return nil
			}
			killRestoreHostPIDFunc = func(pid int) {
				rec(fmt.Sprintf("kill_pid:%d", pid))
			}

			snap := &types.RestoreContainerSnapshot{
				PlaceholderPID:        500,
				TargetRoot:            t.TempDir(),
				CgroupRoot:            "/kubepods.slice/pod-rc13.slice/cri-containerd-fail.scope",
				CUDADeviceMap:         "GPU-a=GPU-b",
				ExpectedLibCUDADevIno: expectedDevIno,
			}
			req := RestoreRequest{
				BeforeCUDARestore: func(context.Context) func() {
					rec("before_cuda")
					return func() { rec("release_before") }
				},
			}

			client, closeClient, finish := startDirectIPC(t, context.Background(), req, snap, "")
			defer finish()
			defer closeClient()

			_, releaseFn, err := client.RestoreCUDAOnHost(context.Background(), HostCUDARestoreRequest{
				RestoredPID:        10,
				RestorePIDs:        []int{10},
				StoppedSubtreePIDs: []int{10, 11},
				UsesCoordinator:    true,
			})
			if failureCase == "unlock_error" {
				if err == nil || !strings.Contains(err.Error(), "simulated host RestoreAndUnlockProcessTree failure") {
					t.Fatalf("expected RestoreAndUnlockProcessTree error, got %v", err)
				}
			} else {
				if err != nil {
					t.Fatalf("RestoreCUDAOnHost unexpected error: %v", err)
				}
				if failureCase == "cuinterpose_release_false" {
					releaseFn(false)
				} else {
					// Simulate nsrestore crashing before sending release JSON.
					closeClient()
				}
			}

			closeClient()
			finish()

			mu.Lock()
			gotEvents := append([]string(nil), events...)
			mu.Unlock()

			wantOrder := []string{
				"before_cuda",
				"quiesce",
				"restore_unlock",
				"kill_cgroup:cri-containerd-fail.scope",
				"kill_pid:8201",
				"kill_pid:8202",
				"kill_pid:8201",
				"release_quiesced",
				"release_before",
			}
			if !reflect.DeepEqual(gotEvents, wantOrder) {
				t.Fatalf("failureCase=%s events = %v, want %v", failureCase, gotEvents, wantOrder)
			}
		})
	}
}

const rc13UsernsHelperModeEnv = "SNAPSHOT_CONFINEMENT_TEST_USERNS_MODE"

// TestCRIUAgentNsenterAndStagingMntNsSandbox compiles cmd/criu-agent-nsenter
// and exercises CommandAgentRootedInNamespaces inside an unprivileged user + mount
// + PID + UTS + IPC namespace sandbox.
func TestCRIUAgentNsenterAndStagingMntNsSandbox(t *testing.T) {
	if os.Getenv(rc13UsernsHelperModeEnv) == "outer" {
		runUsernsOuterSandbox(t)
		return
	}

	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skipf("gcc unavailable: %v", err)
	}

	binDir := t.TempDir()
	nsenterSrc := filepath.Join("..", "..", "cmd", "criu-agent-nsenter", "main.c")
	nsenterBin := filepath.Join(binDir, "criu-agent-nsenter")
	if out, err := exec.Command(
		gccPath, "-static", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror",
		"-o", nsenterBin, nsenterSrc,
	).CombinedOutput(); err != nil {
		t.Fatalf("compile criu-agent-nsenter: %v\n%s", err, out)
	}

	placeholderC := filepath.Join(binDir, "placeholder_init.c")
	placeholderSrc := `#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

int main(int argc, char **argv) {
  if (argc < 2) return 2;
  const char *new_root = argv[1];
  if (sethostname("placeholder-uts", strlen("placeholder-uts")) < 0) {
    perror("sethostname");
    return 3;
  }
  if (chdir(new_root) < 0) {
    perror("chdir new_root");
    return 4;
  }
  if (mount("proc", "proc", "proc", MS_NOSUID | MS_NODEV | MS_NOEXEC, NULL) < 0) {
    perror("mount proc");
    return 8;
  }
  if (syscall(SYS_pivot_root, ".", ".oldroot") < 0) {
    perror("pivot_root");
    return 5;
  }
  if (chdir("/") < 0) {
    perror("chdir /");
    return 6;
  }
  if (umount2("/.oldroot", MNT_DETACH) < 0) {
    perror("umount2 oldroot");
    return 7;
  }
  (void)rmdir("/.oldroot");
  if (write(STDOUT_FILENO, "READY\n", 6) != 6) {
    return 9;
  }
  (void)close(STDOUT_FILENO);
  for (;;) {
    pause();
  }
  return 0;
}
`
	if err := os.WriteFile(placeholderC, []byte(placeholderSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	placeholderBin := filepath.Join(binDir, "placeholder-init")
	if out, err := exec.Command(
		gccPath, "-static", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror",
		"-o", placeholderBin, placeholderC,
	).CombinedOutput(); err != nil {
		t.Fatalf("compile placeholder-init: %v\n%s", err, out)
	}

	probeC := filepath.Join(binDir, "probe_nsrestore.c")
	probeSrc := `#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static volatile sig_atomic_t got_term = 0;
static void on_term(int sig) { (void)sig; got_term = 1; }

static int dump_file_contains(const char *path, const char *needle) {
  int fd = open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) return -1;
  char buf[16384];
  ssize_t total = 0;
  for (;;) {
    ssize_t n = read(fd, buf + total, sizeof(buf) - 1 - (size_t)total);
    if (n <= 0) break;
    total += n;
    if ((size_t)total >= sizeof(buf) - 1) break;
  }
  (void)close(fd);
  buf[total] = '\0';
  return strstr(buf, needle) != NULL ? 1 : 0;
}

int main(int argc, char **argv) {
  if (argc >= 2 && strcmp(argv[1], "--wait-sigterm") == 0) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_term;
    if (sigaction(SIGTERM, &sa, NULL) < 0) return 2;
    if (write(STDOUT_FILENO, "WAITING\n", 8) != 8) return 3;
    while (!got_term) {
      pause();
    }
    if (write(STDOUT_FILENO, "GOT_SIGTERM\n", 12) != 12) return 4;
    return 0;
  }

  if (argc < 4) {
    fprintf(stderr, "usage: probe <staging-fd> <agent-sentinel> <agent-shared-sub>\n");
    return 2;
  }
  int staging_fd = atoi(argv[1]);
  const char *agent_sentinel = argv[2];
  const char *agent_shared_sub = argv[3];

  /* 1. Verify we are still in hibernaut-agent "/" (NOT container "/"). */
  if (access(agent_sentinel, F_OK) != 0) {
    fprintf(stderr, "missing agent sentinel %s\n", agent_sentinel);
    return 10;
  }
  if (access("/container-sentinel", F_OK) == 0) {
    fprintf(stderr, "unexpected /container-sentinel in agent rootfs\n");
    return 11;
  }

  /* 2. Verify MS_SLAVE: mount inside child agent mntns must not propagate to parent. */
  if (mount("tmpfs", agent_shared_sub, "tmpfs", MS_NOSUID | MS_NODEV, "size=64k") < 0) {
    perror("mount tmpfs on agent_shared_sub");
    return 12;
  }
  char leaked_marker[512];
  snprintf(leaked_marker, sizeof(leaked_marker), "%s/child-only", agent_shared_sub);
  int mfd = open(leaked_marker, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  if (mfd < 0) {
    perror("create child-only marker");
    return 13;
  }
  (void)close(mfd);

  /* 3. Verify UTS namespace and /proc alignment with placeholder PID namespace. */
  char hostbuf[128];
  memset(hostbuf, 0, sizeof(hostbuf));
  if (gethostname(hostbuf, sizeof(hostbuf) - 1) < 0 || strcmp(hostbuf, "placeholder-uts") != 0) {
    fprintf(stderr, "unexpected hostname %s\n", hostbuf);
    return 14;
  }
  struct stat self_pidns, pid1_pidns;
  if (stat("/proc/self/ns/pid", &self_pidns) < 0 || stat("/proc/1/ns/pid", &pid1_pidns) < 0) {
    perror("stat pidns");
    return 15;
  }
  if (self_pidns.st_dev != pid1_pidns.st_dev || self_pidns.st_ino != pid1_pidns.st_ino) {
    fprintf(stderr, "proc /proc/1 pidns mismatch\n");
    return 16;
  }
  if (dump_file_contains("/proc/1/cmdline", "placeholder-init") != 1) {
    fprintf(stderr, "/proc/1/cmdline is not placeholder-init\n");
    return 17;
  }

  /* 4. Enter stagingMntNsFD in a forked worker (mirroring CRIU / runInMountNamespace). */
  pid_t c = fork();
  if (c < 0) return 18;
  if (c == 0) {
    if (setns(staging_fd, CLONE_NEWNS) < 0) {
      perror("setns staging_fd");
      _exit(20);
    }
    if (access("/container-sentinel", F_OK) != 0) {
      fprintf(stderr, "missing /container-sentinel in staging mntns\n");
      _exit(21);
    }
    if (access(agent_sentinel, F_OK) == 0) {
      fprintf(stderr, "agent sentinel visible inside staging mntns\n");
      _exit(22);
    }
    if (dump_file_contains("/proc/thread-self/mountinfo", "/tmp/snapshot-binaries") != 0) {
      fprintf(stderr, "unexpected /tmp/snapshot-binaries in staging mountinfo\n");
      _exit(23);
    }
    /* External mount /external-vol must preserve shared: peer-group metadata! */
    int fd = open("/proc/thread-self/mountinfo", O_RDONLY | O_CLOEXEC);
    if (fd < 0) _exit(24);
    char mbuf[16384];
    ssize_t n = read(fd, mbuf, sizeof(mbuf) - 1);
    (void)close(fd);
    if (n <= 0) _exit(25);
    mbuf[n] = '\0';
    int found_shared_ext = 0;
    char *save = NULL;
    for (char *line = strtok_r(mbuf, "\n", &save); line != NULL; line = strtok_r(NULL, "\n", &save)) {
      if (strstr(line, " /external-vol ") != NULL && strstr(line, " shared:") != NULL) {
        found_shared_ext = 1;
        break;
      }
    }
    if (!found_shared_ext) {
      fprintf(stderr, "missing shared: peer group on /external-vol in staging mntns\n");
      _exit(26);
    }
    /* Mount on /var/criu-work inside staging mntns must NOT touch placeholder PID 1 mntns! */
    if (mount("tmpfs", "/var/criu-work", "tmpfs", MS_NOSUID | MS_NODEV, "size=64k") < 0) {
      perror("mount staging /var/criu-work");
      _exit(27);
    }
    int sfd = open("/var/criu-work/staged-only", O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (sfd < 0) _exit(28);
    (void)close(sfd);
    _exit(0);
  }
  int st = 0;
  if (waitpid(c, &st, 0) < 0 || !WIFEXITED(st) || WEXITSTATUS(st) != 0) {
    fprintf(stderr, "staging worker failed: status=%d\n", st);
    return 19;
  }
  printf("PROBE_OK\n");
  return 0;
}
`
	if err := os.WriteFile(probeC, []byte(probeSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	probeBin := filepath.Join(binDir, "probe-nsrestore")
	if out, err := exec.Command(
		gccPath, "-static", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror",
		"-o", probeBin, probeC,
	).CombinedOutput(); err != nil {
		t.Fatalf("compile probe-nsrestore: %v\n%s", err, out)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestCRIUAgentNsenterAndStagingMntNsSandbox$", "-test.v")
	cmd.Env = append(os.Environ(),
		rc13UsernsHelperModeEnv+"=outer",
		"CONFINEMENT_TEST_NSENTER_BIN="+nsenterBin,
		"CONFINEMENT_TEST_PLACEHOLDER_BIN="+placeholderBin,
		"CONFINEMENT_TEST_PROBE_BIN="+probeBin,
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: unix.CLONE_NEWUSER | unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWUTS | unix.CLONE_NEWIPC | unix.CLONE_NEWNET,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: os.Getuid(), Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: os.Getgid(), Size: 1},
		},
	}
	beforeSandboxEntries, _ := filepath.Glob("/tmp/criu-sandbox-*")
	beforeSet := make(map[string]struct{}, len(beforeSandboxEntries))
	for _, p := range beforeSandboxEntries {
		beforeSet[p] = struct{}{}
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		var errno syscall.Errno
		if errors.As(err, &errno) && (errno == unix.EPERM || errno == unix.EACCES || errno == unix.ENOSPC) {
			t.Skipf("unprivileged userns unavailable in this environment: %v", err)
		}
		t.Fatalf("outer userns sandbox failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "CONFINEMENT_TEST_USERNS_SANDBOX_OK") {
		t.Fatalf("missing CONFINEMENT_TEST_USERNS_SANDBOX_OK marker in sandbox output:\n%s", out)
	}
	afterSandboxEntries, _ := filepath.Glob("/tmp/criu-sandbox-*")
	var leaked []string
	for _, p := range afterSandboxEntries {
		if _, existed := beforeSet[p]; !existed {
			leaked = append(leaked, p)
		}
	}
	if len(leaked) > 0 {
		t.Fatalf("leaked /tmp/criu-sandbox-* directories: %v", leaked)
	}
}

func runUsernsOuterSandbox(t *testing.T) {
	t.Helper()
	must := func(step string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}

	nsenterBin := os.Getenv("CONFINEMENT_TEST_NSENTER_BIN")
	placeholderBin := os.Getenv("CONFINEMENT_TEST_PLACEHOLDER_BIN")
	probeBin := os.Getenv("CONFINEMENT_TEST_PROBE_BIN")

	must("make / private", unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	must("mount fresh outer /proc", unix.Mount("proc", "/proc", "proc", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""))

	workDir, err := os.MkdirTemp("/tmp", "criu-sandbox-*")
	must("mkdirtemp workDir", err)
	defer func() {
		_ = unix.Unmount(workDir, unix.MNT_DETACH)
		_ = os.RemoveAll(workDir)
	}()
	must("mount workDir tmpfs", unix.Mount("tmpfs", workDir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=16m"))

	// Create a shared mount on agentSharedDir so we can prove criu-agent-nsenter's
	// MS_REC|MS_SLAVE blocks child->parent mount propagation.
	agentSharedDir := filepath.Join(workDir, "agent-shared")
	must("mkdir agentSharedDir", os.MkdirAll(agentSharedDir, 0o755))
	must("mount agentSharedDir tmpfs", unix.Mount("tmpfs", agentSharedDir, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=1m"))
	must("make agentSharedDir MS_SHARED", unix.Mount("", agentSharedDir, "", unix.MS_SHARED, ""))
	agentSharedSub := filepath.Join(agentSharedDir, "submount")
	must("mkdir agentSharedSub", os.MkdirAll(agentSharedSub, 0o755))

	agentSentinel := filepath.Join(workDir, "agent-sentinel")
	must("write agentSentinel", os.WriteFile(agentSentinel, []byte("agent-root\n"), 0o644))

	// Create a shared backing volume for container /external-vol so we can prove
	// stagingMntNsFD preserves containerd shared: peer-group metadata.
	extBacking := filepath.Join(workDir, "ext-backing")
	must("mkdir extBacking", os.MkdirAll(extBacking, 0o755))
	must("mount extBacking tmpfs", unix.Mount("tmpfs", extBacking, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=1m"))
	must("make extBacking MS_SHARED", unix.Mount("", extBacking, "", unix.MS_SHARED, ""))

	containerRoot := filepath.Join(workDir, "container-root")
	must("mkdir containerRoot", os.MkdirAll(containerRoot, 0o755))
	must("mount containerRoot tmpfs", unix.Mount("tmpfs", containerRoot, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV, "size=4m"))
	for _, sub := range []string{"proc", "tmp", "var/criu-work", "external-vol", ".oldroot"} {
		must("mkdir "+sub, os.MkdirAll(filepath.Join(containerRoot, sub), 0o755))
	}
	must("write container-sentinel", os.WriteFile(filepath.Join(containerRoot, "container-sentinel"), []byte("ctr\n"), 0o644))
	must("bind external-vol", unix.Mount(extBacking, filepath.Join(containerRoot, "external-vol"), "", unix.MS_BIND, ""))

	placeholderCmd := exec.Command(placeholderBin, containerRoot)
	placeholderCmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWUTS | unix.CLONE_NEWIPC | unix.CLONE_NEWNET,
	}
	stdoutPipe, err := placeholderCmd.StdoutPipe()
	must("placeholder stdout pipe", err)
	placeholderCmd.Stderr = os.Stderr
	must("start placeholder-init", placeholderCmd.Start())
	defer func() {
		_ = placeholderCmd.Process.Kill()
		_ = placeholderCmd.Wait()
	}()

	readyBuf := make([]byte, 6)
	if _, rErr := stdoutPipe.Read(readyBuf); rErr != nil || string(readyBuf) != "READY\n" {
		t.Fatalf("placeholder-init did not report READY: got %q err=%v", string(readyBuf), rErr)
	}
	placeholderPID := placeholderCmd.Process.Pid

	// 1. Run probe-nsrestore via CommandAgentRootedInNamespaces!
	probeCmd, stagingMntNsFD, closeProbeFiles, err := snapshotruntime.CommandAgentRootedInNamespaces(
		context.Background(),
		"/proc",
		placeholderPID,
		nil,
		nsenterBin,
		probeBin,
	)
	must("CommandAgentRootedInNamespaces", err)
	probeCmd.Args = append(probeCmd.Args, strconv.Itoa(stagingMntNsFD), agentSentinel, agentSharedSub)
	probeOut, probeErr := probeCmd.CombinedOutput()
	closeProbeFiles()
	if probeErr != nil || !strings.Contains(string(probeOut), "PROBE_OK") {
		t.Fatalf("probe-nsrestore failed: err=%v\noutput:\n%s", probeErr, probeOut)
	}

	// Verify child mount on agentSharedSub did NOT propagate back into hibernaut-agent's mntns!
	if _, stErr := os.Stat(filepath.Join(agentSharedSub, "child-only")); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("child mount inside agent mntns propagated back to hibernaut-agent mntns: err=%v", stErr)
	}

	// Verify outer /proc/1 is still our outer userns test runner, NOT placeholder-init!
	outerPID1Cmdline, err := os.ReadFile("/proc/1/cmdline")
	must("read outer /proc/1/cmdline", err)
	if strings.Contains(string(outerPID1Cmdline), "placeholder-init") {
		t.Fatalf("outer /proc was clobbered by child /proc mount: %q", string(outerPID1Cmdline))
	}

	// Verify placeholder PID 1's mount namespace was NOT modified by stagingMntNsFD mounts!
	placeholderStagedFile := filepath.Join("/proc", strconv.Itoa(placeholderPID), "root", "var", "criu-work", "staged-only")
	if _, stErr := os.Stat(placeholderStagedFile); !errors.Is(stErr, os.ErrNotExist) {
		t.Fatalf("mount inside stagingMntNsFD leaked into placeholder PID 1 mntns: err=%v", stErr)
	}
	placeholderMountInfo, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(placeholderPID), "mountinfo"))
	must("read placeholder mountinfo", err)
	if strings.Contains(string(placeholderMountInfo), "/tmp/snapshot-binaries") {
		t.Fatalf("unexpected /tmp/snapshot-binaries in placeholder mountinfo:\n%s", string(placeholderMountInfo))
	}

	// 2. Verify criu-agent-nsenter forwards SIGTERM cleanly to child inside target PID namespace.
	sigCmd, _, closeSigFiles, err := snapshotruntime.CommandAgentRootedInNamespaces(
		context.Background(),
		"/proc",
		placeholderPID,
		nil,
		nsenterBin,
		probeBin,
	)
	must("CommandAgentRootedInNamespaces(sigterm)", err)
	sigCmd.Args = append(sigCmd.Args, "--wait-sigterm")
	defer closeSigFiles()
	sigStdout, err := sigCmd.StdoutPipe()
	must("sigStdout", err)
	must("start sigCmd", sigCmd.Start())

	waitBuf := make([]byte, 8)
	if _, wErr := sigStdout.Read(waitBuf); wErr != nil || string(waitBuf) != "WAITING\n" {
		_ = sigCmd.Process.Kill()
		_ = sigCmd.Wait()
		t.Fatalf("probe --wait-sigterm did not print WAITING: got %q err=%v", string(waitBuf), wErr)
	}
	must("send SIGTERM to criu-agent-nsenter", sigCmd.Process.Signal(syscall.SIGTERM))

	termBuf := make([]byte, 12)
	if _, tErr := sigStdout.Read(termBuf); tErr != nil || string(termBuf) != "GOT_SIGTERM\n" {
		_ = sigCmd.Process.Kill()
		_ = sigCmd.Wait()
		t.Fatalf("probe did not receive forwarded SIGTERM: got %q err=%v", string(termBuf), tErr)
	}
	must("wait sigCmd exit 0", sigCmd.Wait())

	fmt.Println("CONFINEMENT_TEST_USERNS_SANDBOX_OK")
}

// TestCRIUPatchIntegrityAndRestoreMntNsHandoff verifies that
// third_party/criu/criu-gke-hibernaut.patch enforces
//  1. Captures HIBERNAUT_TMPFS_HELPER_FD and HIBERNAUT_RESTORE_MNTNS_FD into fdstore
//     and scrubs PATH=/nonexistent + unsets LD_LIBRARY_PATH in the agent mntns.
//  2. Runs crtools_prepare_shared(), prepare_cgroup(), criu_signals_setup(), and
//     prepare_lazy_pages_socket() BEFORE switching into HIBERNAUT_RESTORE_MNTNS_FD.
//  3. Calls only chdir("/") inside the container mntns (never /var/criu-work), and
//     restores agent mntns + agent work cwd BEFORE fini_cgroup().
//  4. Fails closed on cr_system_userns inside container mntns, uses fexecve on
//     nsrestore --extract-criu-tmpfs-fd=3, and hardens create_mnt_roots (0700 + O_NOFOLLOW).
func TestCRIUPatchIntegrityAndRestoreMntNsHandoff(t *testing.T) {
	repoRoot := filepath.Join("..", "..", "..", "..", "..")
	patchPath := filepath.Join(repoRoot, "third_party", "criu", "criu-gke-hibernaut.patch")
	rawPatch, err := os.ReadFile(patchPath)
	if err != nil {
		t.Fatalf("read %s: %v", patchPath, err)
	}
	patchText := string(rawPatch)

	idxFile := strings.Index(patchText, "--- a/criu/cr-restore.c")
	if idxFile < 0 {
		t.Fatalf("criu-gke-hibernaut.patch is missing criu/cr-restore.c hunk")
	}
	nextDiff := strings.Index(patchText[idxFile+1:], "diff --git ")
	crRestoreSection := patchText[idxFile:]
	if nextDiff > 0 {
		crRestoreSection = patchText[idxFile : idxFile+1+nextDiff]
	}

	var postPatchLines []string
	for _, line := range strings.Split(crRestoreSection, "\n") {
		if strings.HasPrefix(line, "-") && !strings.HasPrefix(line, "--- ") {
			continue
		}
		postPatchLines = append(postPatchLines, line)
	}
	postPatchCRRestore := strings.Join(postPatchLines, "\n")

	if strings.Contains(postPatchCRRestore, "/var/criu-work") {
		t.Fatal("criu/cr-restore.c must not reference container-controlled /var/criu-work")
	}

	orderedTokens := []string{
		"if (inherit_fd_move_to_fdstore())",
		`getenv("HIBERNAUT_TMPFS_HELPER_FD")`,
		`getenv("HIBERNAUT_RESTORE_MNTNS_FD")`,
		"opts.network_lock_method != NETWORK_LOCK_SKIP",
		`unsetenv("HIBERNAUT_RESTORE_MNTNS_FD")`,
		`setenv("PATH", "/nonexistent", 1)`,
		`unsetenv("LD_LIBRARY_PATH")`,
		"if (crtools_prepare_shared() < 0)",
		"if (prepare_cgroup())",
		"if (criu_signals_setup() < 0)",
		"if (prepare_lazy_pages_socket() < 0)",
		"setns(target_mnt_fd, CLONE_NEWNS)",
		"hibernaut_in_container_mntns = true;",
		`chdir("/")`,
		"ret = restore_root_task(root_item);",
		"setns(orig_mnt_fd, CLONE_NEWNS)",
		"fchdir(orig_cwd_fd)",
		"hibernaut_in_container_mntns = false;",
		"fini_cgroup();",
	}
	prevIdx := -1
	for _, tok := range orderedTokens {
		idx := strings.Index(postPatchCRRestore, tok)
		if idx < 0 {
			t.Fatalf("missing %q in criu/cr-restore.c patch section", tok)
		}
		if idx <= prevIdx {
			t.Fatalf("out-of-order token %q at %d (previous token at %d) in criu/cr-restore.c", tok, idx, prevIdx)
		}
		prevIdx = idx
	}

	for _, requiredSnippet := range []string{
		`Refusing unconfined cr_system(%s) inside container mount namespace`,
		`"--extract-criu-tmpfs-fd=3"`,
		`"/.criu.mntns.XXXXXX"`,
		`chmod(mnt_roots, hibernaut_in_container_mntns ? 0700 : 0777)`,
		`getenv("HIBERNAUT_SKIP_ORPHAN_EPOLL")`,
		`skipping orphaned target pid %d efd %d tfd %d toff %u (not open in owner)`,
	} {
		if !strings.Contains(patchText, requiredSnippet) {
			t.Fatalf("missing required confinement snippet %q in criu-gke-hibernaut.patch", requiredSnippet)
		}
	}

	if pyPath, lookErr := exec.LookPath("python3"); lookErr == nil {
		absRepoRoot, absErr := filepath.Abs(repoRoot)
		if absErr != nil {
			t.Fatalf("abs repoRoot: %v", absErr)
		}
		mountsGo := filepath.Join(absRepoRoot, "third_party", "ai-dynamo-snapshot", "agent", "pkg", "runtime", "mounts.go")
		cmd := exec.Command(pyPath, filepath.Join(absRepoRoot, "hack", "verify-criu-sysctls.py"), "--check-go", mountsGo)
		cmd.Dir = absRepoRoot
		if out, runErr := cmd.CombinedOutput(); runErr != nil {
			t.Fatalf("verify-criu-sysctls.py failed: %v\n%s", runErr, out)
		}
	}
}

// TestSiblingPodLeafCgroupFreezeIntegration verifies discovery
// and freeze/thaw semantics across sibling and ephemeral scopes under a pod .slice.
func TestSiblingPodLeafCgroupFreezeIntegration(t *testing.T) {
	cgBase := t.TempDir()
	podSlice := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podrc13.slice"
	targetRel := filepath.Join(podSlice, "cri-containerd-workload.scope")
	sidecarRel := filepath.Join(podSlice, "cri-containerd-sidecar.scope")
	ephemeralRel := filepath.Join(podSlice, "cri-containerd-ephemeral-debug.scope")
	pauseRel := filepath.Join(podSlice, "cri-containerd-pause-infra.scope")
	selfRel := filepath.Join(podSlice, "cri-containerd-self.scope")

	makeScope := func(rel, procs string) string {
		dir := filepath.Join(cgBase, rel)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(procs), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	_ = makeScope(targetRel, "90001\n")
	sidecarDir := makeScope(sidecarRel, "90002\n")
	ephemeralDir := makeScope(ephemeralRel, "90003\n")
	pauseDir := makeScope(pauseRel, "90004\n")
	selfDir := makeScope(selfRel, strconv.Itoa(os.Getpid())+"\n")

	gotSiblings, err := snapshotruntime.DiscoverSiblingPodLeafCgroups(cgBase, targetRel)
	if err != nil {
		t.Fatalf("DiscoverSiblingPodLeafCgroups: %v", err)
	}
	wantSiblings := []string{ephemeralRel, sidecarRel}
	if !reflect.DeepEqual(gotSiblings, wantSiblings) {
		t.Fatalf("discovered siblings = %v, want %v", gotSiblings, wantSiblings)
	}

	unfreeze, err := snapshotruntime.FreezeSiblingPodLeafCgroups(context.Background(), cgBase, targetRel, time.Second)
	if err != nil {
		t.Fatalf("FreezeSiblingPodLeafCgroups: %v", err)
	}
	for name, dir := range map[string]string{"sidecar": sidecarDir, "ephemeral": ephemeralDir} {
		raw, rErr := os.ReadFile(filepath.Join(dir, "cgroup.freeze"))
		if rErr != nil || strings.TrimSpace(string(raw)) != "1" {
			t.Fatalf("%s cgroup.freeze = %q (err=%v), want 1", name, string(raw), rErr)
		}
	}
	for name, dir := range map[string]string{"pause": pauseDir, "self": selfDir} {
		raw, rErr := os.ReadFile(filepath.Join(dir, "cgroup.freeze"))
		if rErr != nil || strings.TrimSpace(string(raw)) != "0" {
			t.Fatalf("%s cgroup.freeze = %q (err=%v), want 0", name, string(raw), rErr)
		}
	}

	// Simulate an ephemeral debug container exiting and its scope vanishing before thaw.
	if err := os.RemoveAll(ephemeralDir); err != nil {
		t.Fatal(err)
	}
	if err := unfreeze(); err != nil {
		t.Fatalf("unfreeze after ephemeral scope exit returned unexpected error: %v", err)
	}
	rawSidecar, err := os.ReadFile(filepath.Join(sidecarDir, "cgroup.freeze"))
	if err != nil || strings.TrimSpace(string(rawSidecar)) != "0" {
		t.Fatalf("sidecar cgroup.freeze after thaw = %q (err=%v), want 0", string(rawSidecar), err)
	}
}

const rc13GPUMountNsTestEnv = "SNAPSHOT_CONFINEMENT_TEST_GPU_MOUNTNS_MODE"

// TestGPUDeviceMountsStagingMntNsOpenTreeClone verifies in a real unshared
// CLONE_NEWUSER | CLONE_NEWNS sandbox that when the main nsrestore goroutine
// remains in the outer agent mount namespace, running PrepareGPUDeviceMounts,
// RestoreNativePaths, and rollback Close(false) via runInMountNamespace(StagingMntNS, ...)
// succeeds with 0 EINVAL errors on open_tree(OPEN_TREE_CLONE) across a separate
// restored container mount namespace.
func TestGPUDeviceMountsStagingMntNsOpenTreeClone(t *testing.T) {
	if os.Getenv(rc13GPUMountNsTestEnv) == "sandbox" {
		runGPUMountNsSandbox(t)
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestGPUDeviceMountsStagingMntNsOpenTreeClone$", "-test.v")
	cmd.Env = append(os.Environ(), rc13GPUMountNsTestEnv+"=sandbox")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: unix.CLONE_NEWUSER | unix.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: os.Getuid(), Size: 1},
		},
		GidMappings: []syscall.SysProcIDMap{
			{ContainerID: 0, HostID: os.Getgid(), Size: 1},
		},
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		var errno syscall.Errno
		if errors.As(err, &errno) && (errno == unix.EPERM || errno == unix.EACCES || errno == unix.ENOSPC) {
			t.Skipf("unprivileged userns unavailable in this environment: %v", err)
		}
		t.Fatalf("GPU mountns sandbox failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "GPU_MOUNTNS_TEST_OK") {
		t.Fatalf("missing GPU_MOUNTNS_TEST_OK marker in output:\n%s", out)
	}
}

func runGPUMountNsSandbox(t *testing.T) {
	t.Helper()
	must := func(step string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}

	// Main goroutine stays in the outer agent mount namespace.
	must("make outer / private", unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))

	var nullSt, zeroSt unix.Stat_t
	must("stat /dev/null", unix.Stat("/dev/null", &nullSt))
	must("stat /dev/zero", unix.Stat("/dev/zero", &zeroSt))
	if nullSt.Rdev == zeroSt.Rdev {
		t.Fatalf("expected distinct rdevs for /dev/null and /dev/zero, both %d", nullSt.Rdev)
	}

	// Create an isolated staging mount namespace containing /dev/nvidia1 (1:3)
	// and /dev/nvidia2 (1:5) on a private tmpfs /dev, while the outer agent mntns
	// has neither /dev/nvidia1 nor /dev/nvidia2.
	var stagingMntNS *os.File
	initErrCh := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if uErr := unix.Unshare(unix.CLONE_FS | unix.CLONE_NEWNS); uErr != nil {
			initErrCh <- fmt.Errorf("unshare staging mntns: %w", uErr)
			return
		}
		if mErr := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); mErr != nil {
			initErrCh <- fmt.Errorf("make staging / private: %w", mErr)
			return
		}
		// Open /dev/null and /dev/zero inside stagingMntNS before mounting tmpfs over /dev
		// so their struct mount belongs to stagingMntNS.
		nullPin, nErr := os.OpenFile("/dev/null", unix.O_PATH|unix.O_CLOEXEC, 0)
		if nErr != nil {
			initErrCh <- fmt.Errorf("open /dev/null in staging mntns: %w", nErr)
			return
		}
		defer nullPin.Close()
		zeroPin, zErr := os.OpenFile("/dev/zero", unix.O_PATH|unix.O_CLOEXEC, 0)
		if zErr != nil {
			initErrCh <- fmt.Errorf("open /dev/zero in staging mntns: %w", zErr)
			return
		}
		defer zeroPin.Close()

		if mErr := unix.Mount("tmpfs", "/dev", "tmpfs", unix.MS_NOSUID, "size=1m"); mErr != nil {
			initErrCh <- fmt.Errorf("mount staging tmpfs /dev: %w", mErr)
			return
		}
		for dst, pin := range map[string]*os.File{
			"/dev/null":    nullPin,
			"/dev/nvidia1": nullPin,
			"/dev/nvidia2": zeroPin,
		} {
			if wErr := os.WriteFile(dst, nil, 0o600); wErr != nil {
				initErrCh <- fmt.Errorf("create %s mountpoint: %w", dst, wErr)
				return
			}
			src := fmt.Sprintf("/proc/self/fd/%d", pin.Fd())
			if bErr := unix.Mount(src, dst, "", unix.MS_BIND, ""); bErr != nil {
				initErrCh <- fmt.Errorf("bind %s: %w", dst, bErr)
				return
			}
		}
		nsF, oErr := os.Open(fmt.Sprintf("/proc/%d/task/%d/ns/mnt", os.Getpid(), unix.Gettid()))
		if oErr != nil {
			initErrCh <- fmt.Errorf("open staging mntns fd: %w", oErr)
			return
		}
		stagingMntNS = nsF
		initErrCh <- nil
	}()
	must("setup stagingMntNS", <-initErrCh)
	defer stagingMntNS.Close()

	// Confirm outer agent mntns does NOT contain /dev/nvidia1 or /dev/nvidia2.
	for _, p := range []string{"/dev/nvidia0", "/dev/nvidia1", "/dev/nvidia2"} {
		if _, stErr := os.Stat(p); !errors.Is(stErr, os.ErrNotExist) {
			t.Skipf("host already exposes %s in outer mntns (err=%v)", p, stErr)
		}
	}

	aliases := map[string]string{
		"/dev/nvidia0": "/dev/nvidia1", // newly created alias path
		"/dev/nvidia1": "/dev/nvidia2", // overlapping destination/source path
	}
	wantNativeRdev := map[string]uint64{
		"/dev/nvidia1": nullSt.Rdev,
		"/dev/nvidia2": zeroSt.Rdev,
	}

	// 1. Verify PrepareGPUDeviceMounts + rollback Close(false) via runInMountNamespace(stagingMntNS).
	var rollbackMounts *criu.GPUDeviceMounts
	must("PrepareGPUDeviceMounts for rollback", runInMountNamespace(stagingMntNS, func() error {
		var pErr error
		rollbackMounts, pErr = criu.PrepareGPUDeviceMounts(aliases, logr.Discard())
		return pErr
	}))
	must("Close(false) rollback in stagingMntNS", runInMountNamespace(stagingMntNS, func() error {
		return rollbackMounts.Close(false)
	}))
	must("verify rollback state in stagingMntNS", runInMountNamespace(stagingMntNS, func() error {
		if _, sErr := os.Stat("/dev/nvidia0"); !errors.Is(sErr, os.ErrNotExist) {
			return fmt.Errorf("created alias /dev/nvidia0 was not removed on Close(false): err=%v", sErr)
		}
		var st1, st2 unix.Stat_t
		if sErr := unix.Stat("/dev/nvidia1", &st1); sErr != nil || st1.Rdev != nullSt.Rdev {
			return fmt.Errorf("/dev/nvidia1 after rollback rdev=%d err=%v, want %d", st1.Rdev, sErr, nullSt.Rdev)
		}
		if sErr := unix.Stat("/dev/nvidia2", &st2); sErr != nil || st2.Rdev != zeroSt.Rdev {
			return fmt.Errorf("/dev/nvidia2 after rollback rdev=%d err=%v, want %d", st2.Rdev, sErr, zeroSt.Rdev)
		}
		return nil
	}))

	// 2. PrepareGPUDeviceMounts in stagingMntNS and spawn a simulated restored process
	// in its own separate restored mount namespace with a fresh /dev tmpfs hiding native devices.
	var gpuMounts *criu.GPUDeviceMounts
	must("PrepareGPUDeviceMounts for restore", runInMountNamespace(stagingMntNS, func() error {
		var pErr error
		gpuMounts, pErr = criu.PrepareGPUDeviceMounts(aliases, logr.Discard())
		return pErr
	}))

	var restoredCmd *exec.Cmd
	must("spawn restored process in separate mntns", runInMountNamespace(stagingMntNS, func() error {
		cmd := exec.Command("sh", "-c", "mount -t tmpfs -o size=1m tmpfs /dev && echo READY && exec sleep 60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS, Setpgid: true}
		stdout, pErr := cmd.StdoutPipe()
		if pErr != nil {
			return pErr
		}
		if sErr := cmd.Start(); sErr != nil {
			return sErr
		}
		restoredCmd = cmd
		buf := make([]byte, 6)
		if _, rErr := stdout.Read(buf); rErr != nil || string(buf) != "READY\n" {
			return fmt.Errorf("restored child did not report READY: %q err=%v", string(buf), rErr)
		}
		return nil
	}))
	defer func() {
		if restoredCmd != nil && restoredCmd.Process != nil {
			_ = unix.Kill(-restoredCmd.Process.Pid, unix.SIGKILL)
			_ = restoredCmd.Wait()
		}
	}()
	restoredPID := restoredCmd.Process.Pid

	// Prove kernel invariant: calling RestoreNativePaths directly from the outer
	// agent mntns fails with EINVAL in open_tree(OPEN_TREE_CLONE) because m.devices
	// were opened inside stagingMntNS!
	if crossErr := gpuMounts.RestoreNativePaths(restoredPID); !errors.Is(crossErr, unix.EINVAL) {
		t.Fatalf("direct cross-mntns RestoreNativePaths returned %v, expected EINVAL", crossErr)
	}

	// Now run RestoreNativePaths inside runInMountNamespace(stagingMntNS, ...) as
	// executeRestore does: must succeed with 0 EINVAL errors!
	must("RestoreNativePaths inside stagingMntNS", runInMountNamespace(stagingMntNS, func() error {
		return gpuMounts.RestoreNativePaths(restoredPID)
	}))

	for nativePath, wantRdev := range wantNativeRdev {
		restoredPath := fmt.Sprintf("/proc/%d/root%s", restoredPID, nativePath)
		var st unix.Stat_t
		must("stat restored "+nativePath, unix.Stat(restoredPath, &st))
		if (st.Mode&unix.S_IFMT) != unix.S_IFCHR || st.Rdev != wantRdev {
			t.Fatalf("restored %s mode=%#o rdev=%d, want S_IFCHR rdev=%d", nativePath, st.Mode, st.Rdev, wantRdev)
		}
	}
	// Outer agent mntns must remain completely untouched.
	for _, p := range []string{"/dev/nvidia0", "/dev/nvidia1", "/dev/nvidia2"} {
		if _, stErr := os.Stat(p); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("outer agent mntns unexpectedly gained %s: err=%v", p, stErr)
		}
	}

	must("Close(true) committed", gpuMounts.Close(true))
	fmt.Println("GPU_MOUNTNS_TEST_OK")
}

// TestReleaseHostCUDARunsAfterCuInterposeRestore verifies that on the
// mandatory agent-rooted path (StagingMntNS != nil) with CuInterpose,
// executeRestore completes restoreCuInterposeInTargetFunc strictly BEFORE
// calling releaseHostCUDA(true) (which releases ptrace-quiesced application
// threads on the host), and invokes releaseHostCUDA(false) + killOnFailedRestore()
// if restoreCuInterposeInTargetFunc fails.
func TestReleaseHostCUDARunsAfterCuInterposeRestore(t *testing.T) {
	for _, failCuInterpose := range []bool{false, true} {
		caseName := "success_restores_cuinterpose_before_release_true"
		if failCuInterpose {
			caseName = "cuinterpose_error_sends_release_false_before_unquiesce"
		}
		t.Run(caseName, func(t *testing.T) {
			origRootDir := nsRestoreRootDir
			origRunInMntNS := runInMountNamespaceFunc
			origVerifyHelper := verifyTrustedHelperMountsFunc
			origShm := unmountDevShmBeforeRestoreFunc
			origProcSys := prepareProcSysReadWriteFunc
			origRmSentinel := removeControlSentinelFunc
			origRmKdat := removeKdatCacheFunc
			origExecCRIU := executeCRIURestoreWithOptionsFunc
			origKillPID := killRestoredPIDFunc
			origRestoreCu := restoreCuInterposeInTargetFunc
			origHostLibCUDA := hostLibCUDAPath
			origAgentLibCUDA := agentDriverLibCUDAPath
			origResolve := resolveHostPIDsForCUDAFunc
			origQuiesce := quiesceHostCUDAProcessTreeFunc
			origRestoreHostCUDA := restoreAndUnlockHostCUDAFunc
			origKillHostCg := killHostContainerCgroupFunc
			origKillHostPID := killRestoreHostPIDFunc
			t.Cleanup(func() {
				nsRestoreRootDir = origRootDir
				runInMountNamespaceFunc = origRunInMntNS
				verifyTrustedHelperMountsFunc = origVerifyHelper
				unmountDevShmBeforeRestoreFunc = origShm
				prepareProcSysReadWriteFunc = origProcSys
				removeControlSentinelFunc = origRmSentinel
				removeKdatCacheFunc = origRmKdat
				executeCRIURestoreWithOptionsFunc = origExecCRIU
				killRestoredPIDFunc = origKillPID
				restoreCuInterposeInTargetFunc = origRestoreCu
				hostLibCUDAPath = origHostLibCUDA
				agentDriverLibCUDAPath = origAgentLibCUDA
				resolveHostPIDsForCUDAFunc = origResolve
				quiesceHostCUDAProcessTreeFunc = origQuiesce
				restoreAndUnlockHostCUDAFunc = origRestoreHostCUDA
				killHostContainerCgroupFunc = origKillHostCg
				killRestoreHostPIDFunc = origKillHostPID
			})

			nsRestoreRootDir = t.TempDir()
			runInMountNamespaceFunc = func(_ *os.File, fn func() error) error { return fn() }

			stagingMntNS, err := os.Open("/proc/self/ns/mnt")
			if err != nil {
				t.Fatal(err)
			}
			defer stagingMntNS.Close()

			fakeLibCUDA := filepath.Join(t.TempDir(), "libcuda.so.1")
			if err := os.WriteFile(fakeLibCUDA, []byte("fake-libcuda"), 0o644); err != nil {
				t.Fatal(err)
			}
			pair, err := statRegularDevIno(fakeLibCUDA)
			if err != nil {
				t.Fatal(err)
			}
			expectedDevIno := formatDevIno(pair)
			hostLibCUDAPath = fakeLibCUDA
			agentDriverLibCUDAPath = fakeLibCUDA

			bundleDir := t.TempDir()
			for _, sub := range []string{"libc", nsmount.BundleLibDir, "criu-plugins", "snapshot-cuda"} {
				if err := os.MkdirAll(filepath.Join(bundleDir, sub), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(bundleDir, "libc", nsmount.BundleLoader), []byte("loader"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bundleDir, "criu-plugins", "snapshot_inet_remap.so"), []byte("plugin"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bundleDir, nsmount.BundleEmptyPreload), nil, 0o444); err != nil {
				t.Fatal(err)
			}
			// Static dummy coordinator binary (non-empty regular file without PT_INTERP).
			if err := os.WriteFile(filepath.Join(bundleDir, cuda.CoordinatorBinaryName), []byte("static-coordinator"), 0o755); err != nil {
				t.Fatal(err)
			}

			// Always re-exec inside a dedicated user+mount namespace so bind-mounted
			// /tmp/snapshot-cuda works both as non-root and as unprivileged UID 0
			// (without CAP_SYS_ADMIN) in container CI builds.
			if os.Getenv("HIBERNAUT_TEST_CU_ORDER_USERNS") != "1" {
				child := exec.Command(os.Args[0], "-test.run=^TestReleaseHostCUDARunsAfterCuInterposeRestore/"+caseName+"$")
				child.Env = append(os.Environ(), "HIBERNAUT_TEST_CU_ORDER_USERNS=1")
				child.SysProcAttr = &syscall.SysProcAttr{
					Cloneflags:  unix.CLONE_NEWUSER | unix.CLONE_NEWNS,
					UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
					GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
				}
				out, cErr := child.CombinedOutput()
				if errors.Is(cErr, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") {
					t.Skipf("unprivileged user+mount ns unavailable: %v (%s)", cErr, out)
				}
				if cErr != nil {
					t.Fatalf("userns child failed: %v\n%s", cErr, out)
				}
				return
			}

			cuSrcFile, err := os.Open(filepath.Join(bundleDir, "snapshot-cuda"))
			if err != nil {
				t.Fatal(err)
			}
			defer cuSrcFile.Close()
			bundleFile, err := os.Open(bundleDir)
			if err != nil {
				t.Fatal(err)
			}
			defer bundleFile.Close()
			bundleFDPath := fmt.Sprintf("/proc/self/fd/%d", bundleFile.Fd())
			cuSrcFDPath := fmt.Sprintf("/proc/self/fd/%d", cuSrcFile.Fd())
			ckptDir := t.TempDir()
			ckptFile, err := os.Open(ckptDir)
			if err != nil {
				t.Fatal(err)
			}
			defer ckptFile.Close()
			ckptFDPath := fmt.Sprintf("/proc/self/fd/%d", ckptFile.Fd())
			cgBase, targetLeaf, _ := setupTestHostLeafCgroup(t, "hoist-"+caseName)
			cgBaseFile, err := os.Open(cgBase)
			if err != nil {
				t.Fatal(err)
			}
			defer cgBaseFile.Close()
			cgBaseFDPath := fmt.Sprintf("/proc/self/fd/%d", cgBaseFile.Fd())
			fakeLibCUDAFile, err := os.Open(fakeLibCUDA)
			if err != nil {
				t.Fatal(err)
			}
			defer fakeLibCUDAFile.Close()
			hostLibCUDAPath = fmt.Sprintf("/proc/self/fd/%d", fakeLibCUDAFile.Fd())
			agentDriverLibCUDAPath = hostLibCUDAPath

			if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
				t.Fatalf("make / private: %v", err)
			}
			if err := unix.Mount("tmpfs", "/tmp", "tmpfs", 0, "size=8m,mode=1777"); err != nil {
				t.Fatalf("mount isolated /tmp tmpfs: %v", err)
			}
			defer unix.Unmount("/tmp", unix.MNT_DETACH)
			nsRestoreRootDir = "/"
			bundleDir = bundleFDPath
			ckptDir = ckptFDPath
			cgBase = cgBaseFDPath
			cuDst := "/tmp/snapshot-cuda"
			if err := os.MkdirAll(cuDst, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := unix.Mount(cuSrcFDPath, cuDst, "", unix.MS_BIND, ""); err != nil {
				t.Fatalf("bind snapshot-cuda: %v", err)
			}
			defer unix.Unmount(cuDst, unix.MNT_DETACH)

			sleeper := exec.Command("sleep", "60")
			sleeper.SysProcAttr = &syscall.SysProcAttr{
				Cloneflags: unix.CLONE_NEWPID,
			}
			if err := sleeper.Start(); err != nil {
				var errno syscall.Errno
				if errors.As(err, &errno) && (errno == unix.EPERM || errno == unix.EACCES || errno == unix.ENOSPC) {
					t.Skipf("PID namespace unavailable: %v", err)
				}
				t.Fatal(err)
			}
			defer func() {
				_ = sleeper.Process.Kill()
				_ = sleeper.Wait()
			}()
			childPID := sleeper.Process.Pid

			var mu sync.Mutex
			var events []string
			rec := func(ev string) {
				mu.Lock()
				defer mu.Unlock()
				events = append(events, ev)
			}

			verifyTrustedHelperMountsFunc = func(map[string]devInoPair) error { return nil }
			unmountDevShmBeforeRestoreFunc = func() error { return nil }
			prepareProcSysReadWriteFunc = func() (func() error, error) {
				return func() error { return nil }, nil
			}
			removeControlSentinelFunc = func(string, string) error { return nil }
			removeKdatCacheFunc = func(string) error { return nil }
			executeCRIURestoreWithOptionsFunc = func(*criurpc.CriuOpts, *types.CheckpointManifest, string, string, func() error, criu.ExecuteRestoreOptions, logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
				return int32(childPID), func() error { return nil }, time.Millisecond, time.Millisecond, nil
			}
			killRestoredPIDFunc = func(pid int) {
				rec(fmt.Sprintf("nsrestore_kill_pid:%d", pid))
			}
			restoreCuInterposeInTargetFunc = func(context.Context, int, string, []int, string) error {
				rec("restore_cuinterpose")
				if failCuInterpose {
					return errors.New("simulated cuinterpose restore failure")
				}
				return nil
			}

			resolveHostPIDsForCUDAFunc = func(_ string, _ string, _ []int) ([]int, error) {
				return []int{9101}, nil
			}
			quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
				rec("host_quiesce")
				return func() { rec("host_release_quiesced") }, nil
			}
			restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
				rec("host_restore_unlock")
				return cuda.RestorePhaseTimings{}, nil
			}
			killHostContainerCgroupFunc = func(_ string, cgRel string) error {
				rec("host_kill_cgroup:" + filepath.Base(cgRel))
				return nil
			}
			killRestoreHostPIDFunc = func(pid int) {
				rec(fmt.Sprintf("host_kill_pid:%d", pid))
			}

			snap := &types.RestoreContainerSnapshot{
				PlaceholderPID:        500,
				TargetRoot:            "/tmp",
				CgroupRoot:            targetLeaf,
				CUDADeviceMap:         "GPU-0=GPU-0",
				ExpectedLibCUDADevIno: expectedDevIno,
			}
			req := RestoreRequest{
				BeforeCUDARestore: func(context.Context) func() {
					rec("host_before_cuda")
					return func() { rec("host_release_before") }
				},
			}

			cmd := &exec.Cmd{}
			hostIPC, err := attachHostCUDARestoreIPC(context.Background(), testr.New(t), cmd, req, snap, ckptDir)
			if err != nil {
				t.Fatalf("attachHostCUDARestoreIPC: %v", err)
			}
			finishIPC := hostIPC.Finish
			notifyDup, err := unix.Dup(int(cmd.ExtraFiles[0].Fd()))
			if err != nil {
				finishIPC()
				t.Fatal(err)
			}
			ackDup, err := unix.Dup(int(cmd.ExtraFiles[1].Fd()))
			if err != nil {
				_ = unix.Close(notifyDup)
				finishIPC()
				t.Fatal(err)
			}
			hostIPC.CloseChildFDs()
			notifyFile := os.NewFile(uintptr(notifyDup), "notify")
			ackFile := os.NewFile(uintptr(ackDup), "ack")
			ipcClient := NewHostCUDARestoreClient(notifyFile, ackFile)

			manifest := types.NewCheckpointManifest(
				"hoist-mount-uid",
				"main",
				types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
				types.SourcePodManifest{},
				types.OverlayManifest{},
				types.HostManifest{},
			)
			manifest.CUDA = types.CUDAManifest{
				PIDs:           []int{1},
				SourceGPUUUIDs: []string{"GPU-0"},
			}
			manifest.CuInterpose = &types.CuInterposeManifest{
				PIDs: []int{1},
			}

			_, _, _, execErr := executeRestore(
				context.Background(),
				&criurpc.CriuOpts{},
				manifest,
				RestoreOptions{
					StagingMntNS:          stagingMntNS,
					CheckpointPath:        ckptDir,
					BundleDir:             bundleDir,
					ExpectedLibCUDADevIno: expectedDevIno,
					CgroupRoot:            targetLeaf,
					HostCgroupDir:         cgBase,
					HostCUDAIPC:           ipcClient,
				},
				"",
				testr.New(t),
			)
			_ = notifyFile.Close()
			_ = ackFile.Close()
			finishIPC()

			mu.Lock()
			gotEvents := append([]string(nil), events...)
			mu.Unlock()

			idxOf := func(ev string) int {
				for i, item := range gotEvents {
					if item == ev {
						return i
					}
				}
				return -1
			}

			if !failCuInterpose {
				if execErr != nil {
					t.Fatalf("executeRestore unexpected error: %v", execErr)
				}
				wantOrder := []string{
					"host_before_cuda",
					"host_quiesce",
					"host_restore_unlock",
					"restore_cuinterpose",
					"host_release_quiesced",
					"host_release_before",
				}
				if !reflect.DeepEqual(gotEvents, wantOrder) {
					t.Fatalf("events = %v, want %v", gotEvents, wantOrder)
				}
			} else {
				if execErr == nil {
					t.Fatal("expected error when restoreCuInterposeInTargetFunc fails")
				}
				idxRestoreCu := idxOf("restore_cuinterpose")
				idxHostKill := idxOf("host_kill_cgroup:" + filepath.Base(targetLeaf))
				idxReleaseQuiesced := idxOf("host_release_quiesced")
				if idxRestoreCu < 0 || idxHostKill < 0 || idxReleaseQuiesced < 0 {
					t.Fatalf("missing expected failure events in %v", gotEvents)
				}
				if !(idxRestoreCu < idxHostKill && idxHostKill < idxReleaseQuiesced) {
					t.Fatalf("cuinterpose failure did not trigger host kill before release_quiesced: %v", gotEvents)
				}
			}
		})
	}
}
