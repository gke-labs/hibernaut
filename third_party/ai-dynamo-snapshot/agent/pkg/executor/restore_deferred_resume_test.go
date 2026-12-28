// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestExecNSRestoreDeferredResumeCoordinatorBehavior(t *testing.T) {
	origDelay := nsRestoreTerminationWaitDelay
	origBinary := nsRestoreBinaryPath
	origNsenter := criuAgentNsenterBinaryPath
	origHostProc := nsRestoreHostProcPath
	origHostCgroup := nsRestoreHostCgroupPath
	origLibPath := agentDriverLibCUDAPath
	origResolve := resolveHostPIDsForCUDAFunc
	origQuiesce := quiesceHostCUDAProcessTreeFunc
	origRestore := restoreAndUnlockHostCUDAFunc
	origStop := stopHostRestoredTasksFunc
	t.Cleanup(func() {
		nsRestoreTerminationWaitDelay = origDelay
		nsRestoreBinaryPath = origBinary
		criuAgentNsenterBinaryPath = origNsenter
		nsRestoreHostProcPath = origHostProc
		nsRestoreHostCgroupPath = origHostCgroup
		agentDriverLibCUDAPath = origLibPath
		resolveHostPIDsForCUDAFunc = origResolve
		quiesceHostCUDAProcessTreeFunc = origQuiesce
		restoreAndUnlockHostCUDAFunc = origRestore
		stopHostRestoredTasksFunc = origStop
	})

	runCase := func(t *testing.T, deferred bool) (sawFlag bool, wakePIDs []int, events []string) {
		t.Helper()
		nsRestoreTerminationWaitDelay = 5 * time.Second
		nsRestoreHostProcPath = t.TempDir()
		nsRestoreHostCgroupPath = t.TempDir()
		fakeNsDir := filepath.Join(nsRestoreHostProcPath, strconv.Itoa(os.Getpid()), "ns")
		if err := os.MkdirAll(fakeNsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, nsName := range []string{"pid", "uts", "ipc", "net", "mnt"} {
			if err := os.WriteFile(filepath.Join(fakeNsDir, nsName), []byte(nsName), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		dummyBin := filepath.Join(t.TempDir(), "nsrestore-dummy")
		if err := os.WriteFile(dummyBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		nsRestoreBinaryPath = dummyBin

		fakeLib := filepath.Join(t.TempDir(), "libcuda.so.1")
		if err := os.WriteFile(fakeLib, []byte("fake-libcuda"), 0o644); err != nil {
			t.Fatal(err)
		}
		pair, err := statRegularDevIno(fakeLib)
		if err != nil {
			t.Fatal(err)
		}
		agentDriverLibCUDAPath = fakeLib

		targetRoot := t.TempDir()
		if err := os.MkdirAll(filepath.Join(targetRoot, "proc"), 0o755); err != nil {
			t.Fatal(err)
		}
		argsFile := filepath.Join(t.TempDir(), "args.txt")
		script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$@" > %q
notify_fd=""
ack_fd=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--cuda-phase-notify-fd" ]; then notify_fd="$2"; shift 2; continue; fi
  if [ "$1" = "--cuda-phase-ack-fd" ]; then ack_fd="$2"; shift 2; continue; fi
  shift
done
printf '{"op":"cuda_restore","restored_pid":42,"restore_pids":[42],"stopped_subtree_pids":[42,99],"uses_coordinator":true}\n' > "/proc/self/fd/$notify_fd"
read -r _ack < "/proc/self/fd/$ack_fd"
printf '{"op":"release","ok":true}\n' > "/proc/self/fd/$notify_fd"
read -r _ack2 < "/proc/self/fd/$ack_fd"
printf '{"restored_pid":42}\n'
exit 0
`, argsFile)
		mockHelper := filepath.Join(t.TempDir(), "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		var mu sync.Mutex
		rec := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
		resolveHostPIDsForCUDAFunc = func(_, _ string, in []int) ([]int, error) {
			out := make([]int, len(in))
			for i, p := range in {
				out[i] = p + 1000
			}
			return out, nil
		}
		quiesceHostCUDAProcessTreeFunc = func(_ context.Context, _ []int, wake []int, _ string, _ logr.Logger) (func(), error) {
			mu.Lock()
			wakePIDs = slices.Clone(wake)
			mu.Unlock()
			rec("quiesce")
			return func() { rec("release_quiesced") }, nil
		}
		restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
			rec("restore_unlock")
			return cuda.RestorePhaseTimings{}, nil
		}
		stopHostRestoredTasksFunc = func(groups ...[]int) int {
			rec("stop_restored")
			return len(groups)
		}

		manifest := types.NewCheckpointManifest(
			"deferred-gpu-restore",
			"ray-worker",
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		manifest.CUDA = types.CUDAManifest{PIDs: []int{42}, SourceGPUUUIDs: []string{"GPU-src"}}
		fd, err := os.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		defer fd.Close()

		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        os.Getpid(),
			TargetRoot:            targetRoot,
			CUDADeviceMap:         "GPU-src=GPU-dst",
			ExpectedLibCUDADevIno: formatDevIno(pair),
		}
		_, _ = execNSRestore(
			withRestoreManifest(context.Background(), manifest),
			testr.New(t),
			RestoreRequest{DeferredResume: deferred},
			snap,
			nsFDTestMount{fd: fd},
			t.TempDir(),
			nil,
		)
		rawArgs, _ := os.ReadFile(argsFile)
		sawFlag = strings.Contains(string(rawArgs), "--deferred-resume")
		return sawFlag, wakePIDs, events
	}

	sawTrue, wakeTrue, evTrue := runCase(t, true)
	if !sawTrue {
		t.Fatalf("expected --deferred-resume passed to nsrestore when DeferredResume=true")
	}
	if !reflect.DeepEqual(wakeTrue, []int{1042}) {
		t.Fatalf("deferred wakePIDs = %v, want [1042] (non-CUDA 1099 must remain stopped)", wakeTrue)
	}
	wantTrue := []string{"quiesce", "restore_unlock", "stop_restored", "release_quiesced"}
	if !reflect.DeepEqual(evTrue, wantTrue) {
		t.Fatalf("deferred event order = %v, want %v", evTrue, wantTrue)
	}

	sawFalse, wakeFalse, evFalse := runCase(t, false)
	if sawFalse {
		t.Fatalf("did not expect --deferred-resume when DeferredResume=false")
	}
	if !reflect.DeepEqual(wakeFalse, []int{1042, 1099}) {
		t.Fatalf("default wakePIDs = %v, want [1042 1099]", wakeFalse)
	}
	wantFalse := []string{"quiesce", "restore_unlock", "release_quiesced"}
	if !reflect.DeepEqual(evFalse, wantFalse) {
		t.Fatalf("default event order = %v, want %v", evFalse, wantFalse)
	}
}
