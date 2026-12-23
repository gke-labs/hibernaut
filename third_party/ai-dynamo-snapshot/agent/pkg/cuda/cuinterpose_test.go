// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

// fakeCoordinator records its argv and, for prepare, the directory its inherited
// checkpoint descriptor refers to. It reports an error only when it fails.
func fakeCoordinator(t *testing.T, exitCode int) (binary, argvFile string) {
	t.Helper()
	dir := t.TempDir()
	argvFile = filepath.Join(dir, "argv")
	binary = filepath.Join(dir, "coordinator.sh")
	script := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" > " + argvFile + "\n" +
		"if [ \"$1\" = --prepare ]; then readlink -f \"$3\" > " + argvFile + ".checkpoint; fi\n" +
		"if [ " + strconv.Itoa(exitCode) + " -ne 0 ]; then echo 'coordinator failed: participant refused' >&2; fi\n" +
		"exit " + strconv.Itoa(exitCode) + "\n"
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return binary, argvFile
}

func fakeNSenter(t *testing.T) {
	t.Helper()
	origAllow := snapshotruntime.AllowUnconfinedNsenterFallbackForTest
	snapshotruntime.AllowUnconfinedNsenterFallbackForTest = true
	t.Cleanup(func() {
		snapshotruntime.AllowUnconfinedNsenterFallbackForTest = origAllow
	})
	dir := t.TempDir()
	binary := filepath.Join(dir, "nsenter")
	script := "#!/bin/sh\n" +
		"while [ \"$1\" != -- ]; do shift; done\n" +
		"shift\n" +
		"exec \"$@\"\n"
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

func TestCoordinatorArgvContract(t *testing.T) {
	binary, argvFile := fakeCoordinator(t, 0)
	fakeNSenter(t)
	checkpointDir := t.TempDir()
	target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{7, 9}, Binary: binary}
	err := PrepareCuInterpose(context.Background(), target, checkpointDir)
	if err != nil {
		t.Fatalf("PrepareCuInterpose() error = %v", err)
	}
	argv, _ := os.ReadFile(argvFile)
	// The coordinator runs inside the container, so it receives the checkpoint
	// directory as an inherited descriptor rather than a host path.
	fields := strings.Split(string(argv), "\n")
	require.Regexp(t, `^/proc/self/fd/[0-9]+$`, fields[2])
	fields[2] = "<checkpoint fd>"
	require.Equal(t, []string{
		"--prepare", "--checkpoint-dir", "<checkpoint fd>",
		"--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, fields)
	resolved, _ := os.ReadFile(argvFile + ".checkpoint")
	wantDir, err := filepath.EvalSymlinks(checkpointDir)
	require.NoError(t, err)
	require.Equal(t, wantDir, strings.TrimSpace(string(resolved)))
	if err := InspectCuInterpose(context.Background(), target); err != nil {
		t.Fatal(err)
	}
	argv, _ = os.ReadFile(argvFile)
	want := strings.Join([]string{
		"--inspect", "--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, "\n")
	if string(argv) != want {
		t.Fatalf("inspect argv:\n%s\nwant:\n%s", argv, want)
	}

	// Restore already runs inside the restored namespaces.
	binary, argvFile = fakeCoordinator(t, 0)
	if err := RestoreCuInterpose(context.Background(), "/tmp/checkpoint", []int{623}, binary); err != nil {
		t.Fatalf("RestoreCuInterpose() error = %v", err)
	}
	argv, _ = os.ReadFile(argvFile)
	want = strings.Join([]string{
		"--restore", "--checkpoint-dir", "/tmp/checkpoint",
		"--socket-dir", cuInterposeSocketDir, "--process", "623", "",
	}, "\n")
	if string(argv) != want {
		t.Fatalf("restore argv:\n%s", argv)
	}

	if err := PauseCuInterposeHooks(context.Background(), target); err != nil {
		t.Fatalf("PauseCuInterposeHooks() error = %v", err)
	}
	argv, _ = os.ReadFile(argvFile)
	// target still uses the first fakeCoordinator binary.
	firstArgv, _ := os.ReadFile(filepath.Join(filepath.Dir(target.Binary), "argv"))
	want = strings.Join([]string{
		"--pause-hooks", "--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, "\n")
	require.Equal(t, want, string(firstArgv))

	if err := ResumeCuInterposeHooks(context.Background(), target); err != nil {
		t.Fatalf("ResumeCuInterposeHooks() error = %v", err)
	}
	firstArgv, _ = os.ReadFile(filepath.Join(filepath.Dir(target.Binary), "argv"))
	want = strings.Join([]string{
		"--resume-hooks", "--socket-dir", cuInterposeSocketDir,
		"--process", "7", "--process", "9", "",
	}, "\n")
	require.Equal(t, want, string(firstArgv))
	_ = argv
}

func TestCoordinatorFailureIncludesStderr(t *testing.T) {
	binary, _ := fakeCoordinator(t, 3)
	fakeNSenter(t)
	target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{1}, Binary: binary}
	for _, err := range []error{
		InspectCuInterpose(context.Background(), target),
		PauseCuInterposeHooks(context.Background(), target),
		ResumeCuInterposeHooks(context.Background(), target),
		PrepareCuInterpose(context.Background(), target, t.TempDir()),
		RestoreCuInterpose(context.Background(), "/checkpoint", []int{1}, binary),
	} {
		if err == nil {
			t.Fatal("expected failure")
		}
		for _, want := range []string{"exit status 3", "coordinator failed: participant refused"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error %q lacks %q", err, want)
			}
		}
	}
}

func TestCoordinatorRollbackFlags(t *testing.T) {
	binary, argvFile := fakeCoordinator(t, 0)
	fakeNSenter(t)
	checkpointDir := t.TempDir()
	target := CuInterposeTarget{ProcRoot: "/proc", HostPID: os.Getpid(), NamespacePIDs: []int{11, 12}, Binary: binary}

	require.NoError(t, RestoreCuInterposeInContainer(context.Background(), target, checkpointDir))
	argv, err := os.ReadFile(argvFile)
	require.NoError(t, err)
	fields := strings.Split(string(argv), "\n")
	require.Regexp(t, `^/proc/self/fd/[0-9]+$`, fields[2])
	fields[2] = "<checkpoint fd>"
	require.Equal(t, []string{
		"--restore", "--checkpoint-dir", "<checkpoint fd>", "--keep-sidecar",
		"--socket-dir", cuInterposeSocketDir,
		"--process", "11", "--process", "12", "",
	}, fields)
}

func TestCoordinatorUploaderReserveMiBPropagation(t *testing.T) {
	binary, argvFile := fakeCoordinator(t, 0)
	fakeNSenter(t)
	checkpointDir := t.TempDir()
	target := CuInterposeTarget{
		ProcRoot:      "/proc",
		HostPID:       os.Getpid(),
		NamespacePIDs: []int{17, 19},
		Binary:        binary,
	}

	ctxWithReserve := WithUploaderReserveMiB(context.Background(), 3686)
	mib, ok := UploaderReserveMiBFromContext(ctxWithReserve)
	require.True(t, ok)
	require.Equal(t, uint64(3686), mib)

	require.NoError(t, PrepareCuInterpose(ctxWithReserve, target, checkpointDir))
	argv, err := os.ReadFile(argvFile)
	require.NoError(t, err)
	fields := strings.Split(string(argv), "\n")
	require.Regexp(t, `^/proc/self/fd/[0-9]+$`, fields[2])
	fields[2] = "<checkpoint fd>"
	require.Equal(t, []string{
		"--prepare",
		"--checkpoint-dir", "<checkpoint fd>",
		"--uploader-reserve-mib", "3686",
		"--socket-dir", cuInterposeSocketDir,
		"--process", "17", "--process", "19", "",
	}, fields)

	// Zero reserve omits the flag for backward compatibility.
	ctxZero := WithUploaderReserveMiB(context.Background(), 0)
	_, okZero := UploaderReserveMiBFromContext(ctxZero)
	require.False(t, okZero)
	require.NoError(t, PrepareCuInterpose(ctxZero, target, checkpointDir))
	argvZero, err := os.ReadFile(argvFile)
	require.NoError(t, err)
	fieldsZero := strings.Split(string(argvZero), "\n")
	fieldsZero[2] = "<checkpoint fd>"
	require.Equal(t, []string{
		"--prepare",
		"--checkpoint-dir", "<checkpoint fd>",
		"--socket-dir", cuInterposeSocketDir,
		"--process", "17", "--process", "19", "",
	}, fieldsZero)

	// Non-prepare coordinator actions must never emit --uploader-reserve-mib.
	require.NoError(t, InspectCuInterpose(ctxWithReserve, target))
	argvInspect, err := os.ReadFile(argvFile)
	require.NoError(t, err)
	require.NotContains(t, string(argvInspect), "--uploader-reserve-mib")

	require.NoError(t, RestoreCuInterposeInContainer(ctxWithReserve, target, checkpointDir))
	argvRollback, err := os.ReadFile(argvFile)
	require.NoError(t, err)
	require.NotContains(t, string(argvRollback), "--uploader-reserve-mib")
}

func TestShouldExcludeQuiesceThread(t *testing.T) {
	restoreTIDs := map[int]bool{504: true}

	// Internal CuInterpose and verified CUDA event-handler thread names match exclusion predicate.
	require.True(t, shouldExcludeQuiesceThread("cuinterpose-con\n", 501, restoreTIDs))
	require.True(t, shouldExcludeQuiesceThread("cuinterpose-pee\n", 502, restoreTIDs))
	require.True(t, shouldExcludeQuiesceThread("cuinterpose-io\n", 503, restoreTIDs))
	require.True(t, shouldExcludeQuiesceThread("cuda-EvtHandlr\n", 505, restoreTIDs))

	// Arbitrary cuda-* comm prefixes must NOT be excluded.
	require.False(t, shouldExcludeQuiesceThread("cuda-ustream\n", 506, restoreTIDs))
	require.False(t, shouldExcludeQuiesceThread("cuda-bg\n", 511, restoreTIDs))

	// Unnamed CUDA driver restore thread inheriting parent comm must be excluded via restoreTIDs.
	require.True(t, shouldExcludeQuiesceThread("python3\n", 504, restoreTIDs))

	// Application main thread, ML workers, NCCL threads, and unnamed user pthreads must NOT be excluded.
	require.False(t, shouldExcludeQuiesceThread("python3\n", 500, restoreTIDs))
	require.False(t, shouldExcludeQuiesceThread("python3\n", 507, restoreTIDs))
	require.False(t, shouldExcludeQuiesceThread("pt_autograd_0\n", 508, restoreTIDs))
	require.False(t, shouldExcludeQuiesceThread("pt_cuda_0\n", 509, restoreTIDs))
	require.False(t, shouldExcludeQuiesceThread("nccl-progress\n", 510, restoreTIDs))
}

const quiesceTargetCSource = `
#define _GNU_SOURCE
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef PR_SET_PTRACER
#define PR_SET_PTRACER 0x59616d61
#endif
#ifndef PR_SET_PTRACER_ANY
#define PR_SET_PTRACER_ANY ((unsigned long)-1)
#endif

static pid_t gettid_compat(void) {
    return (pid_t)syscall(SYS_gettid);
}

extern void cuda_evt_handler_loop(void);

struct thread_spec {
    const char *role;
    const char *comm;
    int busy_spin;
    int pipe_write_fd;
};

static void *worker_fn(void *arg) {
    struct thread_spec *spec = (struct thread_spec *)arg;
    prctl(PR_SET_NAME, spec->comm, 0, 0, 0);
    pid_t tid = gettid_compat();
    dprintf(spec->pipe_write_fd, "TID %s=%d\n", spec->role, (int)tid);
    if (strcmp(spec->role, "cuda-evt") == 0) {
        cuda_evt_handler_loop();
        return NULL;
    }
    if (spec->busy_spin) {
        volatile uint64_t spin = 0;
        for (;;) {
            spin++;
        }
    }
    for (;;) {
        pause();
    }
    return NULL;
}

static void *late_cloned_worker_fn(void *arg) {
    int ack_fd = *(int *)arg;
    prctl(PR_SET_NAME, "late_worker", 0, 0, 0);
    pid_t tid = gettid_compat();
    dprintf(ack_fd, "%d\n", (int)tid);
    volatile uint64_t spin = 0;
    for (;;) {
        spin++;
    }
    return NULL;
}

static void *late_spawner_fn(void *arg) {
    int ready_fd = *(int *)arg;
    prctl(PR_SET_NAME, "cuinterpose-spw", 0, 0, 0);
    pid_t tid = gettid_compat();
    dprintf(ready_fd, "TID cuda-spawner=%d\n", (int)tid);

    char trig = 0;
    if (read(3, &trig, 1) == 1) {
        static int ack_fd = 4;
        pthread_t late_th;
        if (pthread_create(&late_th, NULL, late_cloned_worker_fn, &ack_fd) == 0) {
            pthread_detach(late_th);
        }
    }
    for (;;) {
        pause();
    }
    return NULL;
}

int main(void) {
    prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    prctl(PR_SET_NAME, "python3", 0, 0, 0);

    int ready_pipe[2];
    if (pipe(ready_pipe) != 0) {
        return 2;
    }

    struct thread_spec specs[5] = {
        {"cuinterpose-con", "cuinterpose-con", 0, ready_pipe[1]},
        {"cuinterpose-io", "cuinterpose-io", 0, ready_pipe[1]},
        {"cuda-evt", "cuda-EvtHandlr", 0, ready_pipe[1]},
        {"restore-tid", "python3", 0, ready_pipe[1]},
        {"pt_autograd_0", "pt_autograd_0", 1, ready_pipe[1]},
    };

    for (int i = 0; i < 5; i++) {
        pthread_t th;
        if (pthread_create(&th, NULL, worker_fn, &specs[i]) != 0) {
            return 3;
        }
        pthread_detach(th);
    }

    int expected_lines = 5;
    const char *want_late = getenv("QUIESCE_ENABLE_LATE_WORKER");
    static int spawner_ready_fd;
    if (want_late != NULL && strcmp(want_late, "1") == 0) {
        spawner_ready_fd = ready_pipe[1];
        pthread_t spawner_th;
        if (pthread_create(&spawner_th, NULL, late_spawner_fn, &spawner_ready_fd) != 0) {
            return 4;
        }
        pthread_detach(spawner_th);
        expected_lines = 6;
    }

    printf("TID main=%d\n", (int)gettid_compat());
    FILE *rf = fdopen(ready_pipe[0], "r");
    char line[128];
    for (int i = 0; i < expected_lines; i++) {
        if (fgets(line, sizeof(line), rf) == NULL) {
            return 5;
        }
        fputs(line, stdout);
    }
    printf("READY\n");
    fflush(stdout);

    volatile uint64_t main_spin = 0;
    for (;;) {
        main_spin++;
    }
}
`

var (
	quiesceTargetBinOnce sync.Once
	quiesceTargetBinPath string
	quiesceTargetBinErr  error
)

func buildQuiesceTargetBinary(t *testing.T) string {
	t.Helper()
	quiesceTargetBinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "quiesce-target-bin-*")
		if err != nil {
			quiesceTargetBinErr = err
			return
		}
		libSrcPath := filepath.Join(dir, "mock_libcuda.c")
		libSOPath := filepath.Join(dir, "libcuda.so.1")
		libSrc := "#include <unistd.h>\n__attribute__((noinline)) void cuda_evt_handler_loop(void) { for (;;) { pause(); } }\n"
		if err := os.WriteFile(libSrcPath, []byte(libSrc), 0o600); err != nil {
			quiesceTargetBinErr = err
			return
		}
		if out, err := exec.Command("cc", "-O2", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-o", libSOPath, libSrcPath).CombinedOutput(); err != nil {
			quiesceTargetBinErr = fmt.Errorf("compile mock_libcuda.c: %w (%s)", err, strings.TrimSpace(string(out)))
			return
		}
		srcPath := filepath.Join(dir, "quiesce_target.c")
		binPath := filepath.Join(dir, "quiesce_target")
		if err := os.WriteFile(srcPath, []byte(quiesceTargetCSource), 0o600); err != nil {
			quiesceTargetBinErr = err
			return
		}
		out, err := exec.Command("cc", "-O2", "-pthread", "-Wl,-rpath,"+dir, "-o", binPath, srcPath, libSOPath).CombinedOutput()
		if err != nil {
			quiesceTargetBinErr = fmt.Errorf("compile quiesce_target.c: %w (%s)", err, strings.TrimSpace(string(out)))
			return
		}
		quiesceTargetBinPath = binPath
	})
	require.NoError(t, quiesceTargetBinErr)
	return quiesceTargetBinPath
}

type quiesceTargetChild struct {
	cmd        *exec.Cmd
	pidsByRole map[string]int
	trigWrite  *os.File
	ackRead    *os.File
}

func startQuiesceTargetChild(t *testing.T, enableLateWorker bool) *quiesceTargetChild {
	t.Helper()
	binPath := buildQuiesceTargetBinary(t)
	cmd := exec.Command(binPath)
	env := os.Environ()
	var trigRead, trigWrite, ackRead, ackWrite *os.File
	if enableLateWorker {
		var err error
		trigRead, trigWrite, err = os.Pipe()
		require.NoError(t, err)
		ackRead, ackWrite, err = os.Pipe()
		require.NoError(t, err)
		cmd.ExtraFiles = []*os.File{trigRead, ackWrite}
		env = append(env, "QUIESCE_ENABLE_LATE_WORKER=1")
	}
	cmd.Env = env
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	if enableLateWorker {
		_ = trigRead.Close()
		_ = ackWrite.Close()
	}

	t.Cleanup(func() {
		if trigWrite != nil {
			_ = trigWrite.Close()
		}
		if ackRead != nil {
			_ = ackRead.Close()
		}
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	roles := make(map[string]int)
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "READY" {
			break
		}
		if rest, ok := strings.CutPrefix(line, "TID "); ok {
			k, v, hasEq := strings.Cut(rest, "=")
			require.True(t, hasEq, "unexpected line %q", line)
			tid, convErr := strconv.Atoi(v)
			require.NoError(t, convErr)
			roles[k] = tid
		}
	}
	require.NoError(t, scanner.Err())
	require.NotZero(t, roles["main"])
	require.NotZero(t, roles["restore-tid"])
	require.NotZero(t, roles["pt_autograd_0"])

	return &quiesceTargetChild{
		cmd:        cmd,
		pidsByRole: roles,
		trigWrite:  trigWrite,
		ackRead:    ackRead,
	}
}

func readTaskKernelState(t *testing.T, pid, tid int) byte {
	t.Helper()
	statPath := filepath.Join("/proc", strconv.Itoa(pid), "task", strconv.Itoa(tid), "stat")
	data, err := os.ReadFile(statPath)
	require.NoError(t, err)
	raw := string(data)
	idx := strings.LastIndexByte(raw, ')')
	require.Greater(t, idx, 0, "unexpected stat format: %q", raw)
	rest := strings.TrimSpace(raw[idx+1:])
	require.NotEmpty(t, rest)
	return rest[0]
}

func TestQuiesceProcessTreeTwoStepLockSeizeUnlockAndRescan(t *testing.T) {
	child := startQuiesceTargetChild(t, true)
	pid := child.cmd.Process.Pid
	restoreTID := child.pidsByRole["restore-tid"]
	autogradTID := child.pidsByRole["pt_autograd_0"]
	lateWorkerTID := 0

	eventsFile := filepath.Join(t.TempDir(), "helper-events.log")
	autogradStateAtLockFile := filepath.Join(t.TempDir(), "autograd-at-lock.state")
	autogradStateAtUnlockFile := filepath.Join(t.TempDir(), "autograd-at-unlock.state")

	// Fake cuda-checkpoint-helper records every invocation and verifies that when
	// --action lock AND --action unlock run, the busy user thread is ALREADY in
	// ptrace stop ('t') because Seize-First stops user threads before locking libcuda.
	installFakeCUDAHelper(t, fmt.Sprintf(`
printf '%%s\n' "$*" >> %q
case "$*" in
  *--get-restore-tid*)
    echo %d
    exit 0
    ;;
  *"--action lock"*)
    awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat > %q
    exit 0
    ;;
  *"--action unlock"*)
    awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat > %q
    exit 0
    ;;
  *--get-state*)
    echo running
    exit 0
    ;;
esac
exit 1
`, eventsFile, restoreTID, pid, autogradTID, autogradStateAtLockFile, pid, autogradTID, autogradStateAtUnlockFile))

	origHook := quiesceAfterScanPassHook
	triggered := false
	quiesceAfterScanPassHook = func(pass int) {
		if pass == 0 && !triggered {
			triggered = true
			_, err := child.trigWrite.Write([]byte{'G'})
			require.NoError(t, err)
			ackReader := bufio.NewReader(child.ackRead)
			tidLine, err := ackReader.ReadString('\n')
			require.NoError(t, err)
			lateWorkerTID, err = strconv.Atoi(strings.TrimSpace(tidLine))
			require.NoError(t, err)
			require.Greater(t, lateWorkerTID, 0)
		}
	}
	t.Cleanup(func() { quiesceAfterScanPassHook = origHook })

	releaseQuiesced, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid}, "", logr.Discard())
	require.NoError(t, err)
	require.NotNil(t, releaseQuiesced)
	t.Cleanup(releaseQuiesced)

	// 1. Verify helper call sequence: get-restore-tid -> lock (with --timeout 500 on attempt 1) -> unlock.
	eventsRaw, err := os.ReadFile(eventsFile)
	require.NoError(t, err)
	events := strings.Split(strings.TrimSpace(string(eventsRaw)), "\n")
	require.Len(t, events, 3, "unexpected helper invocations: %v", events)
	require.Contains(t, events[0], "--get-restore-tid")
	require.Contains(t, events[1], "--action lock")
	require.Contains(t, events[1], "--timeout 500")
	require.Contains(t, events[2], "--action unlock")

	// 2. Verify pt_autograd_0 was ALREADY stopped ('t') BEFORE --action lock AND --action unlock ran.
	stateAtLock, err := os.ReadFile(autogradStateAtLockFile)
	require.NoError(t, err)
	require.Equal(t, "t", strings.TrimSpace(string(stateAtLock)))
	stateAtUnlock, err := os.ReadFile(autogradStateAtUnlockFile)
	require.NoError(t, err)
	require.Equal(t, "t", strings.TrimSpace(string(stateAtUnlock)))

	// 3. While quiesced (with CUDA already unlocked!), main, pt_autograd_0, and
	// late_worker (caught by pass-1 re-scan) must all be in ptrace-stop ('t').
	require.Equal(t, byte('t'), readTaskKernelState(t, pid, child.pidsByRole["main"]))
	require.Equal(t, byte('t'), readTaskKernelState(t, pid, autogradTID))
	require.Equal(t, byte('t'), readTaskKernelState(t, pid, lateWorkerTID))

	// 4. Excluded threads (cuinterpose-con, cuinterpose-io, cuda-EvtHandlr, and
	// the unnamed restore-tid thread) must NOT be stopped.
	for _, excludedRole := range []string{"cuinterpose-con", "cuinterpose-io", "cuda-evt", "restore-tid"} {
		st := readTaskKernelState(t, pid, child.pidsByRole[excludedRole])
		require.NotEqual(t, byte('t'), st, "excluded thread %s (tid %d) must not be ptrace-stopped", excludedRole, child.pidsByRole[excludedRole])
		require.NotEqual(t, byte('T'), st, "excluded thread %s (tid %d) must not be stopped", excludedRole, child.pidsByRole[excludedRole])
	}

	// 5. Release must detach on the owning OS thread and be idempotent via sync.Once.
	releaseQuiesced()
	releaseQuiesced()

	require.Eventually(t, func() bool {
		return readTaskKernelState(t, pid, child.pidsByRole["main"]) != 't' &&
			readTaskKernelState(t, pid, autogradTID) != 't' &&
			readTaskKernelState(t, pid, lateWorkerTID) != 't'
	}, 2*time.Second, 10*time.Millisecond)
}

func TestQuiesceProcessTreeRetriesTransientLockAndFailsClosedOnTimeoutOrError(t *testing.T) {
	t.Run("retries transient lock failure and unlocks partially locked ranks", func(t *testing.T) {
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid

		stateDir := t.TempDir()
		eventsFile := filepath.Join(stateDir, "events.log")
		failMarker := filepath.Join(stateDir, "pid2-failed-once")

		installFakeCUDAHelper(t, fmt.Sprintf(`
printf '%%s\n' "$*" >> %q
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  if [ -f "%s/locked-$pid" ]; then echo locked; else echo running; fi
  exit 0
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ] && [ ! -f %q ]; then
    touch %q
    echo "CUDA_ERROR_TIMEOUT: busy stream" >&2
    exit 1
  fi
  touch "%s/locked-$pid"
  exit 0
fi
if [ "$action" = "unlock" ]; then
  rm -f "%s/locked-$pid"
  exit 0
fi
exit 1
`, eventsFile, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], stateDir, pid2, failMarker, failMarker, stateDir, stateDir))

		// Use jobFile so sequential lock order deterministically locks pid1 before pid2 fails on attempt 1.
		jobFile := filepath.Join(stateDir, "job.dat")
		require.NoError(t, os.WriteFile(jobFile, []byte("job"), 0o600))

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, jobFile, logr.Discard())
		require.NoError(t, err)
		defer release()

		// Neither PID should remain locked after quiesce succeeds.
		_, err1 := os.Stat(filepath.Join(stateDir, fmt.Sprintf("locked-%d", pid1)))
		require.True(t, os.IsNotExist(err1))
		_, err2 := os.Stat(filepath.Join(stateDir, fmt.Sprintf("locked-%d", pid2)))
		require.True(t, os.IsNotExist(err2))

		// Both processes' application threads are stopped while unlocked.
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, child1.pidsByRole["pt_autograd_0"]))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, child2.pidsByRole["pt_autograd_0"]))
	})

	t.Run("fails closed on lock timeout and unlocks partially locked ranks", func(t *testing.T) {
		t.Setenv(QuiesceTimeoutEnv, "200")
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid

		stateDir := t.TempDir()
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  if [ -f "%s/locked-$pid" ]; then echo locked; else echo running; fi
  exit 0
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then
    echo "CUDA_ERROR_TIMEOUT: kernel never finished" >&2
    exit 1
  fi
  touch "%s/locked-$pid"
  exit 0
fi
if [ "$action" = "unlock" ]; then
  rm -f "%s/locked-$pid"
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], stateDir, pid2, stateDir, stateDir))

		jobFile := filepath.Join(stateDir, "job.dat")
		require.NoError(t, os.WriteFile(jobFile, []byte("job"), 0o600))

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, jobFile, logr.Discard())
		require.Error(t, err)
		require.Nil(t, release)

		// Fail-closed cleanup must have unlocked pid1 and left no threads stopped.
		_, statErr := os.Stat(filepath.Join(stateDir, fmt.Sprintf("locked-%d", pid1)))
		require.True(t, os.IsNotExist(statErr), "pid1 must be unlocked on quiesce timeout")
		require.NotEqual(t, byte('t'), readTaskKernelState(t, pid1, child1.pidsByRole["pt_autograd_0"]))
		require.NotEqual(t, byte('t'), readTaskKernelState(t, pid2, child2.pidsByRole["pt_autograd_0"]))
	})

	t.Run("fails closed and unlocks all ranks if ptrace seize fails while locked", func(t *testing.T) {
		stateDir := t.TempDir()
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then echo 9999; exit 0; fi
if [ "$action" = "lock" ]; then touch "%s/locked-$pid"; exit 0; fi
if [ "$action" = "unlock" ]; then rm -f "%s/locked-$pid"; exit 0; fi
exit 0
`, stateDir, stateDir))

		origProc := quiesceProcRoot
		quiesceProcRoot = t.TempDir()
		t.Cleanup(func() { quiesceProcRoot = origProc })

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{701, 702}, "", logr.Discard())
		require.Error(t, err)
		require.Nil(t, release)

		_, statErr1 := os.Stat(filepath.Join(stateDir, "locked-701"))
		require.True(t, os.IsNotExist(statErr1), "pid 701 must be unlocked on seize failure")
		_, statErr2 := os.Stat(filepath.Join(stateDir, "locked-702"))
		require.True(t, os.IsNotExist(statErr2), "pid 702 must be unlocked on seize failure")
	})
}

func TestQuiesceRestoredProcessTreeForCuInterpose(t *testing.T) {
	child := startQuiesceTargetChild(t, false)
	pid := child.cmd.Process.Pid
	restoreTID := child.pidsByRole["restore-tid"]
	autogradTID := child.pidsByRole["pt_autograd_0"]

	eventsFile := filepath.Join(t.TempDir(), "restore-events.log")
	installFakeCUDAHelper(t, fmt.Sprintf(`
printf '%%s\n' "$*" >> %q
case "$*" in
  *--get-restore-tid*)
    echo %d
    exit 0
    ;;
esac
exit 1
`, eventsFile, restoreTID))

	release, err := QuiesceRestoredProcessTreeForCuInterpose(context.Background(), []int{pid}, nil, cudaCheckpointHelperBinary, logr.Discard())
	require.NoError(t, err)
	require.NotNil(t, release)
	t.Cleanup(release)

	require.Equal(t, byte('t'), readTaskKernelState(t, pid, child.pidsByRole["main"]))
	require.Equal(t, byte('t'), readTaskKernelState(t, pid, autogradTID))
	require.NotEqual(t, byte('t'), readTaskKernelState(t, pid, restoreTID))
	require.NotEqual(t, byte('t'), readTaskKernelState(t, pid, child.pidsByRole["cuinterpose-con"]))

	release()
	release()

	require.Eventually(t, func() bool {
		return readTaskKernelState(t, pid, autogradTID) != 't'
	}, 2*time.Second, 10*time.Millisecond)
}

func TestQuiesceRestoredProcessTreeLeaveStoppedZeroInstructions(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "leavestopped_target.c")
	binPath := filepath.Join(dir, "leavestopped_target")
	shmPath := filepath.Join(dir, "counters.bin")
	require.NoError(t, os.WriteFile(shmPath, make([]byte, 64), 0o600))

	const cSrc = `
#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef PR_SET_PTRACER
#define PR_SET_PTRACER 0x59616d61
#endif
#ifndef PR_SET_PTRACER_ANY
#define PR_SET_PTRACER_ANY ((unsigned long)-1)
#endif

static uint64_t *counters;
// counters[0] = gate (0 during startup, 1 right before CRIU-like SIGSTOP)
// counters[1] = application thread post-restore instructions
// counters[2] = cuinterpose-con thread post-restore iterations
// counters[3] = restoreTID thread post-restore iterations

static void *app_worker(void *arg) {
    int idx = *(int *)arg;
    char name[32];
    snprintf(name, sizeof(name), "torch_bg_%d", idx);
    prctl(PR_SET_NAME, name, 0, 0, 0);
    for (;;) {
        if (__atomic_load_n(&counters[0], __ATOMIC_ACQUIRE) == 1) {
            __atomic_fetch_add(&counters[1], 1, __ATOMIC_RELAXED);
        }
    }
    return NULL;
}

static void *ctrl_worker(void *arg) {
    int ready_fd = *(int *)arg;
    prctl(PR_SET_NAME, "cuinterpose-con", 0, 0, 0);
    pid_t tid = (pid_t)syscall(SYS_gettid);
    dprintf(ready_fd, "CTRL_TID=%d\n", (int)tid);
    for (;;) {
        if (__atomic_load_n(&counters[0], __ATOMIC_ACQUIRE) == 1) {
            __atomic_fetch_add(&counters[2], 1, __ATOMIC_RELAXED);
        }
        usleep(200);
    }
    return NULL;
}

static void *restore_worker(void *arg) {
    int ready_fd = *(int *)arg;
    prctl(PR_SET_NAME, "python3", 0, 0, 0);
    pid_t tid = (pid_t)syscall(SYS_gettid);
    dprintf(ready_fd, "RESTORE_TID=%d\n", (int)tid);
    for (;;) {
        if (__atomic_load_n(&counters[0], __ATOMIC_ACQUIRE) == 1) {
            __atomic_fetch_add(&counters[3], 1, __ATOMIC_RELAXED);
        }
        usleep(200);
    }
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 2) return 2;
    prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    prctl(PR_SET_NAME, "python3", 0, 0, 0);
    int fd = open(argv[1], O_RDWR);
    if (fd < 0) return 3;
    counters = (uint64_t *)mmap(NULL, 64, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (counters == MAP_FAILED) return 4;

    int pipe_fd[2];
    if (pipe(pipe_fd) != 0) return 5;
    static int rfd;
    rfd = pipe_fd[1];

    pthread_t cth, rth;
    if (pthread_create(&cth, NULL, ctrl_worker, &rfd) != 0) return 6;
    pthread_detach(cth);
    if (pthread_create(&rth, NULL, restore_worker, &rfd) != 0) return 7;
    pthread_detach(rth);

    static int ids[3] = {0, 1, 2};
    for (int i = 0; i < 3; i++) {
        pthread_t th;
        if (pthread_create(&th, NULL, app_worker, &ids[i]) != 0) return 8;
        pthread_detach(th);
    }

    FILE *rf = fdopen(pipe_fd[0], "r");
    char line[64];
    for (int i = 0; i < 2; i++) {
        if (fgets(line, sizeof(line), rf) == NULL) return 9;
        fputs(line, stdout);
    }
    printf("READY\n");
    fflush(stdout);

    for (;;) {
        if (__atomic_load_n(&counters[0], __ATOMIC_ACQUIRE) == 1) {
            __atomic_fetch_add(&counters[1], 1, __ATOMIC_RELAXED);
        }
    }
}
`
	require.NoError(t, os.WriteFile(srcPath, []byte(cSrc), 0o600))
	out, err := exec.Command("cc", "-O2", "-pthread", "-o", binPath, srcPath).CombinedOutput()
	require.NoError(t, err, "compile leavestopped_target.c: %s", string(out))

	shmFile, err := os.OpenFile(shmPath, os.O_RDWR, 0)
	require.NoError(t, err)
	defer shmFile.Close()
	mem, err := unix.Mmap(int(shmFile.Fd()), 0, 64, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	require.NoError(t, err)
	defer func() { _ = unix.Munmap(mem) }()
	readU64 := func(idx int) uint64 {
		off := idx * 8
		return uint64(mem[off]) |
			uint64(mem[off+1])<<8 |
			uint64(mem[off+2])<<16 |
			uint64(mem[off+3])<<24 |
			uint64(mem[off+4])<<32 |
			uint64(mem[off+5])<<40 |
			uint64(mem[off+6])<<48 |
			uint64(mem[off+7])<<56
	}
	writeGateOne := func() {
		mem[0] = 1
	}

	// Also launch a stopped parent/launcher process (simulating torchrun in LeaveStopped).
	launcher := exec.Command("sleep", "60")
	require.NoError(t, launcher.Start())
	t.Cleanup(func() {
		if launcher.Process != nil {
			_ = launcher.Process.Kill()
			_, _ = launcher.Process.Wait()
		}
	})
	launcherPID := launcher.Process.Pid

	cmd := exec.Command(binPath, shmPath)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	pid := cmd.Process.Pid

	restoreTID := 0
	ctrlTID := 0
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "READY" {
			break
		}
		if v, ok := strings.CutPrefix(line, "RESTORE_TID="); ok {
			restoreTID, err = strconv.Atoi(v)
			require.NoError(t, err)
		}
		if v, ok := strings.CutPrefix(line, "CTRL_TID="); ok {
			ctrlTID, err = strconv.Atoi(v)
			require.NoError(t, err)
		}
	}
	require.NotZero(t, restoreTID)
	require.NotZero(t, ctrlTID)

	// Simulate CRIU LeaveStopped = true: stop both launcher and CUDA rank process,
	// wait until every task enters 'T' (TASK_STOPPED), then arm the post-restore counter.
	require.NoError(t, unix.Kill(launcherPID, unix.SIGSTOP))
	require.NoError(t, unix.Kill(pid, unix.SIGSTOP))
	require.Eventually(t, func() bool {
		if readTaskKernelState(t, launcherPID, launcherPID) != 'T' {
			return false
		}
		tids, tErr := listProcessTaskTIDs("/proc", pid)
		if tErr != nil || len(tids) < 6 {
			return false
		}
		for _, tid := range tids {
			if readTaskKernelState(t, pid, tid) != 'T' {
				return false
			}
		}
		return true
	}, 2*time.Second, 2*time.Millisecond)

	// Zero application counters while tasks are stopped, then open gate=1 so ANY
	// user-space instruction executed by an application thread increments counters[1].
	for i := 0; i < 32; i++ {
		mem[i] = 0
	}
	writeGateOne()

	installFakeCUDAHelper(t, fmt.Sprintf(`
case "$*" in
  *--get-restore-tid*)
    echo %d
    exit 0
    ;;
esac
exit 1
`, restoreTID))

	release, err := QuiesceRestoredProcessTreeForCuInterpose(
		context.Background(),
		[]int{pid},
		[]int{launcherPID, pid},
		cudaCheckpointHelperBinary,
		logr.Discard(),
	)
	require.NoError(t, err)
	require.NotNil(t, release)
	t.Cleanup(release)

	// Wait for cuinterpose-con and restoreTID to execute post-SIGCONT user-space work,
	// and hold for 40ms to prove application threads execute strictly ZERO instructions.
	require.Eventually(t, func() bool {
		return readU64(2) > 5 && readU64(3) > 5 && readTaskKernelState(t, launcherPID, launcherPID) != 'T'
	}, 2*time.Second, 2*time.Millisecond)
	time.Sleep(40 * time.Millisecond)

	require.Equal(t, uint64(0), readU64(1), "application threads executed instructions before RestoreCuInterpose completed")
	tids, err := listProcessTaskTIDs("/proc", pid)
	require.NoError(t, err)
	for _, tid := range tids {
		if tid == restoreTID || tid == ctrlTID {
			require.NotEqual(t, byte('t'), readTaskKernelState(t, pid, tid))
			continue
		}
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tid))
	}

	release()
	require.Eventually(t, func() bool {
		return readU64(1) > 1000
	}, 2*time.Second, 2*time.Millisecond)
}

func TestCoordinatorCarrierTimeoutFromContextDeadline(t *testing.T) {
	outFile := filepath.Join(t.TempDir(), "carrier-timeout.txt")
	fakeCoord := filepath.Join(t.TempDir(), "fake-coordinator")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s' \"$%s\" > %q\n", carrierTimeoutSecondsEnv, outFile)
	require.NoError(t, os.WriteFile(fakeCoord, []byte(script), 0o755))

	t.Run("derives SNAPSHOT_CARRIER_TIMEOUT_SECONDS from context deadline when unset", func(t *testing.T) {
		_ = os.Unsetenv(carrierTimeoutSecondsEnv)
		ctx, cancel := context.WithTimeout(context.Background(), 42*time.Second)
		defer cancel()

		require.NoError(t, RestoreCuInterpose(ctx, "/tmp/ckpt", []int{1}, fakeCoord))
		raw, err := os.ReadFile(outFile)
		require.NoError(t, err)
		secs, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		require.NoError(t, err)
		require.GreaterOrEqual(t, secs, 38)
		require.LessOrEqual(t, secs, 42)
	})

	t.Run("clamps short deadline to minimum 5 seconds", func(t *testing.T) {
		_ = os.Unsetenv(carrierTimeoutSecondsEnv)
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		// Configure directly without forking /bin/sh so heavy -race scheduling cannot expire the 500ms deadline.
		cmd := exec.CommandContext(ctx, fakeCoord)
		configureCoordinatorCommand(ctx, cmd)
		require.Contains(t, cmd.Env, carrierTimeoutSecondsEnv+"=5")
	})

	t.Run("preserves explicit SNAPSHOT_CARRIER_TIMEOUT_SECONDS in environment", func(t *testing.T) {
		t.Setenv(carrierTimeoutSecondsEnv, "99")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		require.NoError(t, RestoreCuInterpose(ctx, "/tmp/ckpt", []int{1}, fakeCoord))
		raw, err := os.ReadFile(outFile)
		require.NoError(t, err)
		require.Equal(t, "99", strings.TrimSpace(string(raw)))
	})
}

func TestCollectRestoreTIDsParallelNonJobFile(t *testing.T) {
	helper := filepath.Join(t.TempDir(), "fake-helper")
	script := `#!/bin/sh
pid=""
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    *) shift ;;
  esac
done
sleep 0.08
echo $((pid + 1000))
`
	require.NoError(t, os.WriteFile(helper, []byte(script), 0o755))

	pids := []int{101, 102, 103, 104, 105, 106, 107, 108}
	start := time.Now()
	got, err := collectRestoreTIDs(context.Background(), pids, "", helper)
	elapsed := time.Since(start)
	require.NoError(t, err)
	// Serial execution of 8 * 80ms would take >= 640ms; parallel should finish well under 450ms.
	require.Less(t, elapsed, 450*time.Millisecond, "collectRestoreTIDs should inspect PIDs in parallel when jobFile is empty")
	for _, pid := range pids {
		require.True(t, got[pid+1000], "missing restore TID for pid %d", pid)
	}
}

func TestQuiesceHookGatePauseResumeAndPtraceStopTimeoutRetry(t *testing.T) {
	t.Run("readTaskStopDiagnostics extracts kernel state and wchan", func(t *testing.T) {
		procRoot := t.TempDir()
		taskDir := filepath.Join(procRoot, "42", "task", "43")
		require.NoError(t, os.MkdirAll(taskDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(taskDir, "stat"), []byte("43 (pt_cuda (worker)) D 1 42 42 0 -1\n"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(taskDir, "wchan"), []byte("nvidia_frontend_unlocked_ioctl\n"), 0o644))

		state, wchan := readTaskStopDiagnostics(procRoot, 42, 43)
		require.Equal(t, "D", state)
		require.Equal(t, "nvidia_frontend_unlocked_ioctl", wchan)

		timeoutErr := &ptraceStopTimeoutError{PID: 42, TID: 43, TaskState: state, Wchan: wchan}
		require.Contains(t, timeoutErr.Error(), "state=D")
		require.Contains(t, timeoutErr.Error(), "wchan=nvidia_frontend_unlocked_ioctl")
	})

	t.Run("pauses hooks before lock, resumes hooks and unlocks on transient ptrace stop timeout, and retries cleanly", func(t *testing.T) {
		fakeNSenter(t)
		child := startQuiesceTargetChild(t, false)
		pid := child.cmd.Process.Pid
		restoreTID := child.pidsByRole["restore-tid"]
		autogradTID := child.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "ordered-events.log")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		coordScript := fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$1\" >> %q\nexit 0\n", eventsFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		installFakeCUDAHelper(t, fmt.Sprintf(`
case "$*" in
  *--get-restore-tid*)
    echo %d
    exit 0
    ;;
  *"--action lock"*)
    printf 'helper:lock\n' >> %q
    exit 0
    ;;
  *"--action unlock"*)
    printf 'helper:unlock\n' >> %q
    exit 0
    ;;
  *--get-state*)
    echo running
    exit 0
    ;;
esac
exit 1
`, restoreTID, eventsFile, eventsFile))

		origTimeoutHook := quiesceForceStopTimeoutHook
		forcedOnce := false
		quiesceForceStopTimeoutHook = func(gotPID, gotTID int) bool {
			if gotPID == pid && gotTID == autogradTID && !forcedOnce {
				forcedOnce = true
				return true
			}
			return false
		}
		t.Cleanup(func() { quiesceForceStopTimeoutHook = origTimeoutHook })

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid,
			NamespacePIDs: []int{pid},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		require.True(t, forcedOnce, "expected transient ptrace stop timeout hook to fire on attempt 1")
		raw, err := os.ReadFile(eventsFile)
		require.NoError(t, err)
		gotEvents := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{
			"coord:--pause-hooks",
			"coord:--resume-hooks",
			"coord:--pause-hooks",
			"helper:lock",
			"helper:unlock",
		}, gotEvents)
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, autogradTID))
	})

	t.Run("detaches seized threads, resumes hooks, and escalates lock timeout when lock fails on attempt 1", func(t *testing.T) {
		fakeNSenter(t)
		child := startQuiesceTargetChild(t, false)
		pid := child.cmd.Process.Pid
		restoreTID := child.pidsByRole["restore-tid"]
		autogradTID := child.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "lock-retry-events.log")
		failOnceFile := filepath.Join(dir, "lock-failed-once")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		// Record autogradTID state at --resume-hooks to prove worker.detachAll() already detached it!
		coordScript := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--resume-hooks" ]; then
  st=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
  printf 'coord:%%s:state=%%s\n' "$1" "$st" >> %q
else
  printf 'coord:%%s\n' "$1" >> %q
fi
exit 0
`, pid, autogradTID, eventsFile, eventsFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		installFakeCUDAHelper(t, fmt.Sprintf(`
timeout_val=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --get-restore-tid) get_tid=1; shift ;;
    --action) action="$2"; shift 2 ;;
    --timeout) timeout_val="$2"; shift 2 ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then echo %d; exit 0; fi
if [ "$action" = "lock" ]; then
  st=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
  printf 'helper:lock:timeout=%%s:state=%%s\n' "$timeout_val" "$st" >> %q
  if [ ! -f %q ]; then
    touch %q
    echo "CUDA_ERROR_TIMEOUT: split collective" >&2
    exit 1
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  printf 'helper:unlock\n' >> %q
  exit 0
fi
exit 1
`, restoreTID, pid, autogradTID, eventsFile, failOnceFile, failOnceFile, eventsFile))

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid,
			NamespacePIDs: []int{pid},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		raw, err := os.ReadFile(eventsFile)
		require.NoError(t, err)
		gotEvents := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{
			"coord:--pause-hooks",
			"helper:lock:timeout=500:state=t",
			"coord:--resume-hooks:state=R",
			"coord:--pause-hooks",
			"helper:lock:timeout=1500:state=t",
			"helper:unlock",
		}, gotEvents)
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, autogradTID))
	})
}

func TestParseCriticalMapsAndActiveLibcSyscallClassifier(t *testing.T) {
	procRoot := t.TempDir()
	pidDir := filepath.Join(procRoot, "1234")
	require.NoError(t, os.MkdirAll(pidDir, 0o755))
	mapsContent := strings.Join([]string{
		"7f0000100000-7f0000104000 r--p 00000000 08:01 10 /usr/lib/x86_64-linux-gnu/libcuda.so.570.133.20",
		"7f0000104000-7f0000900000 r-xp 00004000 08:01 10 /usr/lib/x86_64-linux-gnu/libcuda.so.570.133.20",
		"7f0001000000-7f0001080000 r-xp 00000000 08:01 11 /usr/local/cuda/lib64/libcudart.so.12.8.90",
		"7f0001500000-7f0001590000 r-xp 00000000 08:01 14 /var/run/nvidia/snapshot/cuinterpose/libcuinterpose_core.so",
		"7f0002000000-7f0002190000 r-xp 00028000 08:01 12 /lib/x86_64-linux-gnu/libc.so.6",
		"7f0003000000-7f0003030000 r-xp 00001000 08:01 13 /lib64/ld-linux-x86-64.so.2",
		"7ffd10000000-7ffd10021000 rw-p 00000000 00:00 0 [stack]",
		"7ffd10099000-7ffd1009b000 r-xp 00000000 00:00 0 [vdso]",
	}, "\n")
	require.NoError(t, os.WriteFile(filepath.Join(pidDir, "maps"), []byte(mapsContent), 0o644))

	maps := parseProcessCriticalMaps(procRoot, 1234)
	require.False(t, containsAddr(maps.driverExec, 0x7f0000101000), "read-only header must not be marked executable")
	require.True(t, containsAddr(maps.driverExec, 0x7f0000500000), "libcuda.so .text must be in driverExec")
	require.True(t, containsAddr(maps.driverExec, 0x7f0001010000), "libcudart.so .text must be in driverExec")
	require.True(t, containsAddr(maps.driverExec, 0x7f0001520000), "libcuinterpose_core.so .text must be in driverExec")
	require.True(t, containsAddr(maps.driverExec, 0x7f0003010000), "ld-linux .text must be in driverExec")
	require.True(t, containsAddr(maps.libcExec, 0x7f0002050000), "libc.so.6 .text must be in libcExec")
	require.True(t, containsAddr(maps.vdsoExec, 0x7ffd10099500), "[vdso] must be in vdsoExec")
	require.True(t, containsAddr(maps.writableRanges, 0x7ffd10010000), "[stack] must be in writableRanges")

	require.True(t, isActiveCriticalLibcSyscall("running\n"))
	require.True(t, isActiveCriticalLibcSyscall(fmt.Sprintf("%d 0x0 0x1000 0x3 0x22 0xffffffffffffffff 0x0\n", int(9))))
	// FUTEX_WAIT_PRIVATE (0x80) is a passive sleeper -> false; FUTEX_WAKE_PRIVATE (0x81) -> true.
	require.False(t, isActiveCriticalLibcSyscall("202 0x7f0012340000 0x80 0x2 0x0 0x0 0x0\n"))
	require.False(t, isActiveCriticalLibcSyscall("202 0x7f0012340000 0x189 0x0 0x0 0x0 0xffffffff\n"))
	require.True(t, isActiveCriticalLibcSyscall("202 0x7f0012340000 0x81 0x1 0x0 0x0 0x0\n"))
	require.False(t, isActiveCriticalLibcSyscall("34 0x0 0x0 0x0 0x0 0x0 0x0\n")) // pause
}

func TestQuiesceCriticalSectionMicroDrainExitsMockDriverAndMalloc(t *testing.T) {
	dir := t.TempDir()
	libSrc := filepath.Join(dir, "mock_cuda.c")
	libOut := filepath.Join(dir, "libcuda.so.1")
	binSrc := filepath.Join(dir, "busy_driver_malloc.c")
	binOut := filepath.Join(dir, "busy_driver_malloc")

	mockCUDASource := `
#include <stdint.h>
__attribute__((noinline)) uint64_t mock_cu_launch_kernel(uint64_t seed) {
    volatile uint64_t acc = seed;
    for (int i = 0; i < 400; i++) {
        acc = (acc * 1315423911ULL) ^ (uint64_t)i;
    }
    return acc;
}
`
	busyBinSource := `
#define _GNU_SOURCE
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef PR_SET_PTRACER
#define PR_SET_PTRACER 0x59616d61
#endif
#ifndef PR_SET_PTRACER_ANY
#define PR_SET_PTRACER_ANY ((unsigned long)-1)
#endif

extern uint64_t mock_cu_launch_kernel(uint64_t seed);

static void *cuda_malloc_churn_worker(void *arg) {
    int id = *(int *)arg;
    char name[32];
    snprintf(name, sizeof(name), "bg_cuda_%d", id);
    prctl(PR_SET_NAME, name, 0, 0, 0);
    volatile uint64_t user_work = (uint64_t)(id + 1);
    for (;;) {
        user_work ^= mock_cu_launch_kernel(user_work);
        void *p = malloc(128 + (user_work & 255));
        if (p != NULL) {
            memset(p, (int)(user_work & 0xff), 64);
            free(p);
        }
        for (int k = 0; k < 1200; k++) {
            user_work = user_work * 33ULL + (uint64_t)k;
        }
    }
    return NULL;
}

static void *restore_thread_fn(void *arg) {
    int ready_fd = *(int *)arg;
    pid_t tid = (pid_t)syscall(SYS_gettid);
    dprintf(ready_fd, "%d\n", (int)tid);
    for (;;) {
        pause();
    }
    return NULL;
}

int main(void) {
    prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    int pipe_fd[2];
    if (pipe(pipe_fd) != 0) return 2;
    static int rfd;
    rfd = pipe_fd[1];
    pthread_t rth;
    if (pthread_create(&rth, NULL, restore_thread_fn, &rfd) != 0) return 3;
    pthread_detach(rth);

    static int ids[4] = {0, 1, 2, 3};
    for (int i = 0; i < 4; i++) {
        pthread_t th;
        if (pthread_create(&th, NULL, cuda_malloc_churn_worker, &ids[i]) != 0) return 4;
        pthread_detach(th);
    }

    char buf[64];
    FILE *rf = fdopen(pipe_fd[0], "r");
    if (fgets(buf, sizeof(buf), rf) == NULL) return 5;
    printf("RESTORE_TID=%s", buf);
    printf("READY\n");
    fflush(stdout);

    for (;;) {
        pause();
    }
}
`
	require.NoError(t, os.WriteFile(libSrc, []byte(mockCUDASource), 0o600))
	require.NoError(t, os.WriteFile(binSrc, []byte(busyBinSource), 0o600))

	out, err := exec.Command("cc", "-O2", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-o", libOut, libSrc).CombinedOutput()
	require.NoError(t, err, "compile mock libcuda.so.1: %s", string(out))
	out, err = exec.Command("cc", "-O2", "-pthread", "-o", binOut, binSrc, libOut, "-Wl,-rpath,"+dir).CombinedOutput()
	require.NoError(t, err, "compile busy_driver_malloc: %s", string(out))

	cmd := exec.Command(binOut)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	restoreTID := 0
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "READY" {
			break
		}
		if v, ok := strings.CutPrefix(line, "RESTORE_TID="); ok {
			restoreTID, err = strconv.Atoi(v)
			require.NoError(t, err)
		}
	}
	require.NotZero(t, restoreTID)

	pid := cmd.Process.Pid
	maps := parseProcessCriticalMaps("/proc", pid)
	require.NotEmpty(t, maps.driverExec, "expected mock libcuda.so.1 executable mapping in child")
	require.NotEmpty(t, maps.libcExec, "expected libc.so executable mapping in child")

	installFakeCUDAHelper(t, fmt.Sprintf(`
case "$*" in
  *--get-restore-tid*) echo %d; exit 0 ;;
  *"--action lock"*) exit 0 ;;
  *"--action unlock"*) exit 0 ;;
  *--get-state*) echo running; exit 0 ;;
esac
exit 1
`, restoreTID))

	for cycle := 0; cycle < 5; cycle++ {
		release, qErr := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid}, "", logr.Discard())
		require.NoError(t, qErr, "cycle %d", cycle)
		tids, tErr := listProcessTaskTIDs("/proc", pid)
		require.NoError(t, tErr)
		for _, tid := range tids {
			if tid == restoreTID {
				continue
			}
			require.Equal(t, byte('t'), readTaskKernelState(t, pid, tid), "cycle %d tid %d", cycle, tid)
		}
		release()
		time.Sleep(5 * time.Millisecond)
	}
}

func TestQuiescePreArmsResumeHooksOnPauseFailureAndSurgicallyRecoversSplitCollective(t *testing.T) {
	t.Run("partial pause-hooks failure still triggers resume-hooks cleanup", func(t *testing.T) {
		fakeNSenter(t)
		child := startQuiesceTargetChild(t, false)
		pid := child.cmd.Process.Pid
		restoreTID := child.pidsByRole["restore-tid"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "pause-fail.log")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		coordScript := fmt.Sprintf(`#!/bin/sh
printf 'coord:%%s\n' "$1" >> %q
if [ "$1" = "--pause-hooks" ]; then
  echo "rank 1 pause failed after rank 0 paused" >&2
  exit 1
fi
exit 0
`, eventsFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		installFakeCUDAHelper(t, fmt.Sprintf(`
if [ "$1" = "--get-restore-tid" ]; then echo %d; exit 0; fi
exit 0
`, restoreTID))

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid,
			NamespacePIDs: []int{pid},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid}, "", logr.Discard())
		require.Error(t, err)
		require.Nil(t, release)

		raw, rErr := os.ReadFile(eventsFile)
		require.NoError(t, rErr)
		got := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{"coord:--pause-hooks", "coord:--resume-hooks"}, got)
	})

	t.Run("split multi-rank lock advances only lagging rank while holding busy rank traced", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "split-events.log")
		splitOnce := filepath.Join(dir, "split-once")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		coordScript := fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$1\" >> %q\nexit 0\n", eventsFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		// On the first lock round: pid1 succeeds (lagging rank stopped before collective)
		// while pid2 fails with CUDA_ERROR_TIMEOUT (busy rank waiting at collective).
		// During unlock of pid1 right before surgical detach, both tid1 and tid2 are still 't'.
		// On the second lock sub-round, both tid1 and tid2 must be 't' and --resume-hooks
		// must NOT have been called in between!
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$action" = "lock" ]; then
  st2=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
  if [ "$pid" = "%d" ] && [ ! -f %q ]; then
    touch %q
    printf 'split-busy-tid2-state=%%s\n' "$st2" >> %q
    echo "CUDA_ERROR_TIMEOUT: waiting on peer rank" >&2
    exit 1
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid2, tid2, pid2, splitOnce, splitOnce, eventsFile))

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid1, pid2}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		raw, rErr := os.ReadFile(eventsFile)
		require.NoError(t, rErr)
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{
			"coord:--pause-hooks",
			"split-busy-tid2-state=t",
		}, lines, "split collective recovery must converge without reopening hooks via --resume-hooks")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
	})
}

func TestQuiesceTaintedPtraceWorkerRetirementAndKernelExitPtrace(t *testing.T) {
	origStopHook := quiesceForceStopTimeoutHook
	origDetachHook := quiesceForceDetachFailHook
	t.Cleanup(func() {
		quiesceForceStopTimeoutHook = origStopHook
		quiesceForceDetachFailHook = origDetachHook
	})

	t.Run("killable-sleep stop timeout retires tainted worker via kernel exit_ptrace across full and subset seize", func(t *testing.T) {
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
exit 0
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"]))

		// Verify recordLingering preserves earlier lingering TIDs without overwriting.
		w := newPtraceWorker()
		w.recordLingering("/proc", map[int]int{101: 100})
		w.recordLingering("/proc", map[int]int{202: 200})
		_, lingering := w.lingeringState()
		require.Equal(t, map[int]int{101: 100, 202: 200}, lingering)
		w.release()

		// Simulate tid1 stuck in killable sleep during attempt 1 so both waitForPtraceStop
		// and detachSeizedTID fail while the kernel PTRACE_SEIZE attachment remains live.
		var failOnce sync.Once
		forceDetachFail := true
		var mu sync.Mutex
		quiesceForceStopTimeoutHook = func(pid, tid int) bool {
			if pid == pid1 && tid == tid1 {
				fired := false
				failOnce.Do(func() { fired = true })
				return fired
			}
			return false
		}
		quiesceForceDetachFailHook = func(pid, tid int) bool {
			mu.Lock()
			defer mu.Unlock()
			return forceDetachFail && pid == pid1 && tid == tid1
		}

		// Clear forceDetachFail right after attempt 1 taints worker 0; the kernel
		// PTRACE_SEIZE attachment from attempt 1 was never PtraceDetach'd in userspace,
		// so attempt 2 can only succeed without EPERM if worker 0 exited its locked OS
		// thread without UnlockOSThread and waitTracerDetached waited for TracerPid == 0.
		go func() {
			time.Sleep(15 * time.Millisecond)
			mu.Lock()
			forceDetachFail = false
			mu.Unlock()
		}()

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
		release()

		// Also verify restore quiesce handles a tainted stop timeout and succeeds cleanly.
		var restoreFailOnce sync.Once
		mu.Lock()
		forceDetachFail = true
		mu.Unlock()
		quiesceForceStopTimeoutHook = func(pid, tid int) bool {
			if pid == pid2 && tid == tid2 {
				fired := false
				restoreFailOnce.Do(func() { fired = true })
				return fired
			}
			return false
		}
		quiesceForceDetachFailHook = func(pid, tid int) bool {
			mu.Lock()
			defer mu.Unlock()
			return forceDetachFail && pid == pid2 && tid == tid2
		}
		go func() {
			time.Sleep(15 * time.Millisecond)
			mu.Lock()
			forceDetachFail = false
			mu.Unlock()
		}()

		restoreRelease, rErr := QuiesceRestoredProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, nil, "", logr.Discard())
		require.NoError(t, rErr)
		require.NotNil(t, restoreRelease)
		restoreRelease()
	})
}

func TestQuiesceScheduleSplitClampPauseTimeoutAndEnvScrub(t *testing.T) {
	require.Equal(t, 500, quiesceAttemptLockTimeoutMs(1))
	require.Equal(t, 1500, quiesceAttemptLockTimeoutMs(2))
	require.Equal(t, 3000, quiesceAttemptLockTimeoutMs(3))
	require.Equal(t, 4000, quiesceAttemptLockTimeoutMs(4))
	require.Equal(t, 4000, quiesceAttemptLockTimeoutMs(7))

	t.Run("deadline clamp subtracts 200ms safety reserve and caps split-collective sub-rounds at 1000ms", func(t *testing.T) {
		ms, ok := clampAttemptLockTimeoutMs(2, 1200, true)
		require.True(t, ok)
		require.Equal(t, 1000, ms, "1200ms remaining minus 200ms safety reserve must clamp 1500ms attempt to 1000ms")

		ms, ok = clampAttemptLockTimeoutMs(2, 250, true)
		require.False(t, ok, "attempt > 1 with < 100ms left after 200ms safety reserve must abort cleanly")

		ms, ok = clampAttemptLockTimeoutMs(1, 200, true)
		require.True(t, ok)
		require.Equal(t, minExplicitLockTimeoutMs, ms, "attempt 1 still runs with minExplicitLockTimeoutMs")

		roundMs, ok := clampSplitRoundLockTimeoutMs(4000, 1, 5000, true)
		require.True(t, ok)
		require.Equal(t, 1000, roundMs, "split-collective sub-round > 0 must cap at 1000ms")

		roundMs, ok = clampSplitRoundLockTimeoutMs(4000, 1, 950, true)
		require.True(t, ok)
		require.Equal(t, 750, roundMs, "split-collective sub-round must subtract 200ms safety reserve from remaining deadline")

		_, ok = clampSplitRoundLockTimeoutMs(4000, 1, 280, true)
		require.False(t, ok, "split-collective sub-round > 0 must break when remaining budget minus 200ms reserve is < 100ms")
	})

	t.Run("waitTracerDetached handles nil or mid-wait canceled context until TracerPid reaches zero", func(t *testing.T) {
		fakeProc := t.TempDir()
		statusFile := filepath.Join(fakeProc, "42", "task", "42", "status")
		require.NoError(t, os.MkdirAll(filepath.Dir(statusFile), 0o755))
		require.NoError(t, os.WriteFile(statusFile, []byte("Name:\tworker\nTracerPid:\t9999\n"), 0o644))

		// Verify nil context does not panic and honors maxWait.
		waitTracerDetached(nil, fakeProc, map[int]int{42: 42}, 12*time.Millisecond)

		// Verify mid-wait context cancellation still waits for kernel exit_ptrace (TracerPid == 0).
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(5 * time.Millisecond)
			cancel()
			time.Sleep(20 * time.Millisecond)
			_ = os.WriteFile(statusFile, []byte("Name:\tworker\nTracerPid:\t0\n"), 0o644)
		}()
		start := time.Now()
		waitTracerDetached(ctx, fakeProc, map[int]int{42: 42}, 300*time.Millisecond)
		require.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
		tracerPID, exists := readTaskTracerPID(fakeProc, 42, 42)
		require.True(t, exists)
		require.Equal(t, 0, tracerPID)
	})

	t.Run("LeaveStopped restore quiesce re-stops tainted rank before retiring worker", func(t *testing.T) {
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]
		restoreTID1 := child1.pidsByRole["restore-tid"]
		restoreTID2 := child2.pidsByRole["restore-tid"]

		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    *) shift ;;
  esac
done
if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
exit 1
`, pid1, restoreTID1, pid2, restoreTID2))

		// Simulate CRIU LeaveStopped = true (both processes stopped in TASK_STOPPED).
		require.NoError(t, unix.Kill(pid1, unix.SIGSTOP))
		require.NoError(t, unix.Kill(pid2, unix.SIGSTOP))
		require.Eventually(t, func() bool {
			return readTaskKernelState(t, pid1, tid1) == 'T' && readTaskKernelState(t, pid2, tid2) == 'T'
		}, 2*time.Second, 5*time.Millisecond)

		origDetachHook := quiesceForceDetachFailHook
		t.Cleanup(func() {
			quiesceForceDetachFailHook = origDetachHook
			_ = unix.Kill(pid1, unix.SIGCONT)
			_ = unix.Kill(pid2, unix.SIGCONT)
		})

		var failOnce sync.Once
		quiesceForceDetachFailHook = func(pid, tid int) bool {
			if pid == pid1 && tid == restoreTID1 {
				fired := false
				failOnce.Do(func() { fired = true })
				return fired
			}
			return false
		}

		release, err := QuiesceRestoredProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, []int{pid1, pid2}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
		require.Eventually(t, func() bool {
			st1 := readTaskKernelState(t, pid1, restoreTID1)
			st2 := readTaskKernelState(t, pid2, restoreTID2)
			return st1 != 't' && st1 != 'T' && st2 != 't' && st2 != 'T'
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("helper and coordinator environments scrub secrets and LD_PRELOAD", func(t *testing.T) {
		t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/var/secrets/gcp.json")
		t.Setenv("LD_PRELOAD", "/malicious/libcuda.so.1")
		t.Setenv("GLIBC_TUNABLES", "glibc.rtld.dynamic_sort=2")
		t.Setenv(JobFileEnv, "/tmp/job.json")

		helperEnv := scrubbedCUDAHelperEnv()
		require.Contains(t, helperEnv, scrubbedHelperPathEnv)
		require.Contains(t, helperEnv, scrubbedHelperLDLibPathEnv)
		require.Contains(t, helperEnv, JobFileEnv+"=/tmp/job.json")
		for _, kv := range helperEnv {
			require.False(t, strings.HasPrefix(kv, "GOOGLE_APPLICATION_CREDENTIALS="))
			require.False(t, strings.HasPrefix(kv, "LD_PRELOAD="))
			require.False(t, strings.HasPrefix(kv, "GLIBC_TUNABLES="))
		}

		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/bin/true")
		configureCoordinatorCommand(ctx, cmd)
		require.Contains(t, cmd.Env, scrubbedHelperPathEnv)
		require.NotContains(t, cmd.Env, scrubbedHelperLDLibPathEnv)
		for _, kv := range cmd.Env {
			require.False(t, strings.HasPrefix(kv, "GOOGLE_APPLICATION_CREDENTIALS="))
			require.False(t, strings.HasPrefix(kv, "LD_PRELOAD="))
			require.False(t, strings.HasPrefix(kv, "GLIBC_TUNABLES="))
			require.False(t, strings.HasPrefix(kv, "LD_LIBRARY_PATH="))
		}
	})

	t.Run("pauseCtx deadline exceeded is retried instead of aborting on attempt 1", func(t *testing.T) {
		fakeNSenter(t)
		child := startQuiesceTargetChild(t, false)
		pid := child.cmd.Process.Pid
		restoreTID := child.pidsByRole["restore-tid"]

		dir := t.TempDir()
		onceFile := filepath.Join(dir, "pause-timeout-once")
		eventsFile := filepath.Join(dir, "pause-timeout.log")
		coordBin := filepath.Join(dir, "fake-coord.sh")
		coordScript := fmt.Sprintf(`#!/bin/sh
printf 'coord:%%s\n' "$1" >> %q
if [ "$1" = "--pause-hooks" ] && [ ! -f %q ]; then
  touch %q
  sleep 4
  exit 1
fi
exit 0
`, eventsFile, onceFile, onceFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		installFakeCUDAHelper(t, fmt.Sprintf(`
if [ "$1" = "--get-restore-tid" ]; then echo %d; exit 0; fi
exit 0
`, restoreTID))

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid,
			NamespacePIDs: []int{pid},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		release()
	})
}

func TestQuiesceRestoredLeaveStoppedErrorPathExecutesZeroInstructions(t *testing.T) {
	dir := t.TempDir()
	shmFile := filepath.Join(dir, "shm.bin")
	binSrc := filepath.Join(dir, "spin_counter.c")
	binOut := filepath.Join(dir, "spin_counter")

	require.NoError(t, os.WriteFile(shmFile, make([]byte, 64), 0o600))
	shmFD, err := os.OpenFile(shmFile, os.O_RDWR, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = shmFD.Close() })

	mapped, err := unix.Mmap(int(shmFD.Fd()), 0, 64, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Munmap(mapped) })

	cSrc := `
#define _GNU_SOURCE
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/mman.h>
#include <unistd.h>

struct shared_state {
    uint64_t armed;
    uint64_t counter;
};

static struct shared_state *g_shm = NULL;

static void *spin_worker(void *arg) {
    (void)arg;
    for (;;) {
        if (__atomic_load_n(&g_shm->armed, __ATOMIC_ACQUIRE) != 0) {
            __atomic_fetch_add(&g_shm->counter, 1, __ATOMIC_RELAXED);
        }
    }
    return NULL;
}

int main(int argc, char **argv) {
    if (argc < 2) return 2;
    int fd = open(argv[1], O_RDWR);
    if (fd < 0) return 3;
    g_shm = mmap(NULL, 64, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (g_shm == MAP_FAILED) return 4;

    for (int i = 0; i < 2; i++) {
        pthread_t th;
        if (pthread_create(&th, NULL, spin_worker, NULL) != 0) return 5;
        pthread_detach(th);
    }
    printf("READY\n");
    fflush(stdout);
    spin_worker(NULL);
    return 0;
}
`
	require.NoError(t, os.WriteFile(binSrc, []byte(cSrc), 0o600))
	out, err := exec.Command("cc", "-O2", "-pthread", "-o", binOut, binSrc).CombinedOutput()
	require.NoError(t, err, "compile spin_counter: %s", string(out))

	cmd := exec.Command(binOut, shmFile)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	pid := cmd.Process.Pid
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "READY" {
			break
		}
	}

	// Simulate CRIU LeaveStopped=true: stop all threads before arming the counter.
	require.NoError(t, unix.Kill(pid, unix.SIGSTOP))
	require.Eventually(t, func() bool {
		tids, tErr := listProcessTaskTIDs("/proc", pid)
		if tErr != nil || len(tids) < 3 {
			return false
		}
		for _, tid := range tids {
			if readTaskKernelState(t, pid, tid) != 'T' {
				return false
			}
		}
		return true
	}, 2*time.Second, 5*time.Millisecond)

	readCounter := func() uint64 {
		return atomic.LoadUint64((*uint64)(unsafe.Pointer(&mapped[8])))
	}
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&mapped[8])), 0)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&mapped[0])), 1)

	// Path 1: Failure during seizeAll (cancelled context before wakeStoppedProcessGroup).
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	rel, qErr := QuiesceRestoredProcessTreeForCuInterpose(cancelledCtx, []int{pid}, []int{pid}, "/nonexistent-helper", logr.Discard())
	require.Error(t, qErr)
	require.Nil(t, rel)
	time.Sleep(40 * time.Millisecond)
	require.Zero(t, readCounter(), "LeaveStopped error before wake must execute zero user-space instructions")

	// Path 2: Failure after seizeAll + wakeStoppedProcessGroup (collectRestoreTIDs fails).
	rel, qErr = QuiesceRestoredProcessTreeForCuInterpose(context.Background(), []int{pid}, []int{pid}, filepath.Join(dir, "missing-helper"), logr.Discard())
	require.Error(t, qErr)
	require.Nil(t, rel)
	time.Sleep(40 * time.Millisecond)
	require.Zero(t, readCounter(), "LeaveStopped error after wakeStoppedProcessGroup must re-stop before ptrace detach with zero instructions")
	tids, err := listProcessTaskTIDs("/proc", pid)
	require.NoError(t, err)
	for _, tid := range tids {
		require.Equal(t, byte('T'), readTaskKernelState(t, pid, tid), "tid %d must remain TASK_STOPPED", tid)
	}

	// Positive control: waking the process immediately increments the shared counter.
	require.NoError(t, unix.Kill(pid, unix.SIGCONT))
	require.Eventually(t, func() bool {
		return readCounter() > 0
	}, 2*time.Second, 5*time.Millisecond)
}

func TestCoordinatorWorkerTIDVerificationSeizesSpoofedCuInterposeComm(t *testing.T) {
	restoreTIDs := map[int]bool{504: true}
	verified := map[int]bool{501: true}

	// Genuine coordinator worker TID is still excluded, while spoofed TID 999 with comm "cuinterpose-evil" is NOT excluded.
	require.True(t, shouldExcludeQuiesceThreadWithVerified("cuinterpose-con\n", 501, 501, restoreTIDs, verified, true))
	require.False(t, shouldExcludeQuiesceThreadWithVerified("cuinterpose-evil\n", 999, 999, restoreTIDs, verified, true))
	require.False(t, shouldExcludeQuiesceThreadWithVerified("cuinterpose-con\n", 502, 502, restoreTIDs, verified, true))

	// Real ptrace seize integration: child has two "cuinterpose-*" threads ("cuinterpose-con" and "cuinterpose-io").
	// When coordinator reports ONLY cuinterpose-con's TID, the unverified "cuinterpose-io" thread MUST be seized into 't'!
	fakeNSenter(t)
	child := startQuiesceTargetChild(t, false)
	pid := child.cmd.Process.Pid
	restoreTID := child.pidsByRole["restore-tid"]
	legitCtrlTID := child.pidsByRole["cuinterpose-con"]
	spoofedCommTID := child.pidsByRole["cuinterpose-io"]

	coordBin := filepath.Join(t.TempDir(), "coord-with-tids.sh")
	coordScript := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = \"--pause-hooks\" ]; then\n  printf '{\"worker_tids\":{\"%d\":[%d]}}\\n'\nfi\nexit 0\n", pid, legitCtrlTID)
	require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

	installFakeCUDAHelper(t, fmt.Sprintf(`
case "$*" in
  *--get-restore-tid*) echo %d; exit 0 ;;
  *"--action lock"*) exit 0 ;;
  *"--action unlock"*) exit 0 ;;
  *--get-state*) echo running; exit 0 ;;
esac
exit 1
`, restoreTID))

	target := CuInterposeTarget{
		ProcRoot:      "/proc",
		HostPID:       pid,
		NamespacePIDs: []int{pid},
		Binary:        coordBin,
	}
	ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
	release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid}, "", logr.Discard())
	require.NoError(t, err)
	defer release()

	require.NotEqual(t, byte('t'), readTaskKernelState(t, pid, legitCtrlTID), "verified coordinator worker TID must remain running")
	require.Equal(t, byte('t'), readTaskKernelState(t, pid, spoofedCommTID), "unverified thread spoofing cuinterpose-* comm must be seized")

	// Also verify checkpoint directory JSON loader for restore path.
	ckptDir := t.TempDir()
	require.NoError(t, os.WriteFile(
		filepath.Join(ckptDir, CuInterposeWorkerTIDsFilename),
		fmt.Appendf(nil, "{\"worker_tids\":{\"%d\":[%d]}}\n", pid, legitCtrlTID),
		0o600,
	))
	loaded, ok := ReadCheckpointCuInterposeWorkerTIDs(ckptDir)
	require.True(t, ok)
	require.True(t, loaded[pid][legitCtrlTID])
	require.False(t, loaded[pid][spoofedCommTID])
}

func TestSpoofedCudaThreadCommIsSeized(t *testing.T) {
	if _, err := exec.LookPath("gcc"); err != nil {
		t.Skip("gcc not available")
	}
	dir := t.TempDir()

	// Build a mock libcuda.so.1 exporting cuda_evt_handler_loop, plus a target binary
	// that spawns:
	//  - legit_evt: comm="cuda-EvtHandlr" executing inside libcuda.so.1
	//  - spoof_evt: comm="cuda-EvtHandlr" executing in main binary (NOT in libcuda.so.1)
	//  - spoof_bg:  comm="cuda-bg" executing inside libcuda.so.1 (wrong comm)
	libSrc := filepath.Join(dir, "libcuda_indsec1.c")
	libOut := filepath.Join(dir, "libcuda.so.1")
	const libCode = `
#include <unistd.h>
__attribute__((noinline)) void cuda_legit_evt_loop(void) {
    for (;;) { pause(); }
}
__attribute__((noinline)) void cuda_bg_worker_loop(void) {
    for (;;) { pause(); }
}
`
	require.NoError(t, os.WriteFile(libSrc, []byte(libCode), 0o600))
	out, err := exec.Command("gcc", "-O2", "-shared", "-fPIC", "-Wl,-soname,libcuda.so.1", "-o", libOut, libSrc).CombinedOutput()
	require.NoError(t, err, "build mock libcuda.so.1: %s", string(out))

	appSrc := filepath.Join(dir, "spoof_app.c")
	const appCode = `
#define _GNU_SOURCE
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef PR_SET_PTRACER
#define PR_SET_PTRACER 0x59616d61
#endif
#ifndef PR_SET_PTRACER_ANY
#define PR_SET_PTRACER_ANY ((unsigned long)-1)
#endif

#ifdef WITH_LIBCUDA
extern void cuda_legit_evt_loop(void);
extern void cuda_bg_worker_loop(void);
#endif

struct spec {
    const char *role;
    const char *comm;
    int mode;
    int wfd;
};

__attribute__((noinline)) static void user_spoof_loop(void) {
    for (;;) { pause(); }
}

static void *thread_main(void *arg) {
    struct spec *s = (struct spec *)arg;
    prctl(PR_SET_NAME, s->comm, 0, 0, 0);
    int tid = (int)syscall(SYS_gettid);
    dprintf(s->wfd, "%s=%d\n", s->role, tid);
#ifdef WITH_LIBCUDA
    if (s->mode == 1) {
        cuda_legit_evt_loop();
        return NULL;
    }
    if (s->mode == 2) {
        cuda_bg_worker_loop();
        return NULL;
    }
#endif
    user_spoof_loop();
    return NULL;
}

int main(void) {
    prctl(PR_SET_PTRACER, PR_SET_PTRACER_ANY, 0, 0, 0);
    prctl(PR_SET_NAME, "python3", 0, 0, 0);
    int pfd[2];
    if (pipe(pfd) != 0) return 2;
    static struct spec specs[3];
    specs[0] = (struct spec){"legit_or_plain_evt", "cuda-EvtHandlr", 1, pfd[1]};
    specs[1] = (struct spec){"spoof_evt", "cuda-EvtHandlr", 0, pfd[1]};
    specs[2] = (struct spec){"spoof_bg", "cuda-bg", 2, pfd[1]};
    for (int i = 0; i < 3; i++) {
        pthread_t th;
        if (pthread_create(&th, NULL, thread_main, &specs[i]) != 0) return 3;
        pthread_detach(th);
    }
    char line[64];
    FILE *rf = fdopen(pfd[0], "r");
    for (int i = 0; i < 3; i++) {
        if (!fgets(line, sizeof(line), rf)) return 4;
        fputs(line, stdout);
    }
    printf("main=%d\n", (int)syscall(SYS_gettid));
    fflush(stdout);
    for (;;) { pause(); }
}
`
	require.NoError(t, os.WriteFile(appSrc, []byte(appCode), 0o600))

	withCudaBin := filepath.Join(dir, "spoof_with_cuda")
	out, err = exec.Command("gcc", "-O2", "-DWITH_LIBCUDA", "-pthread", fmt.Sprintf("-Wl,-rpath,%s", dir), "-o", withCudaBin, appSrc, libOut).CombinedOutput()
	require.NoError(t, err, "build spoof_with_cuda: %s", string(out))

	noCudaBin := filepath.Join(dir, "spoof_no_cuda")
	out, err = exec.Command("gcc", "-O2", "-pthread", "-o", noCudaBin, appSrc).CombinedOutput()
	require.NoError(t, err, "build spoof_no_cuda: %s", string(out))

	installFakeCUDAHelper(t, `
case "$*" in
  *--get-restore-tid*) echo 99999999; exit 0 ;;
  *"--action lock"*) exit 0 ;;
  *"--action unlock"*) exit 0 ;;
  *--get-state*) echo running; exit 0 ;;
esac
exit 1
`)

	startAndParseTIDs := func(t *testing.T, bin string) (int, map[string]int) {
		t.Helper()
		cmd := exec.Command(bin)
		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)
		require.NoError(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		tids := make(map[string]int, 4)
		sc := bufio.NewScanner(stdout)
		for len(tids) < 4 && sc.Scan() {
			k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
			require.True(t, ok)
			tid, convErr := strconv.Atoi(v)
			require.NoError(t, convErr)
			tids[k] = tid
		}
		require.Len(t, tids, 4)
		return cmd.Process.Pid, tids
	}

	t.Run("non-CUDA process spoofing cuda-EvtHandlr is seized", func(t *testing.T) {
		pid, tids := startAndParseTIDs(t, noCudaBin)
		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid}, "", logr.Discard())
		require.NoError(t, err)
		defer release()

		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["main"]))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["legit_or_plain_evt"]), "cuda-EvtHandlr without libcuda.so mapped must be seized")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["spoof_evt"]), "spoofed cuda-EvtHandlr must be seized")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["spoof_bg"]), "cuda-bg must be seized")
	})

	t.Run("CUDA process spoofing cuda-EvtHandlr outside libcuda VMA is seized while real handler stays unseized", func(t *testing.T) {
		pid, tids := startAndParseTIDs(t, withCudaBin)
		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid}, "", logr.Discard())
		require.NoError(t, err)
		defer release()

		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["main"]))
		require.NotEqual(t, byte('t'), readTaskKernelState(t, pid, tids["legit_or_plain_evt"]), "genuine libcuda.so cuda-EvtHandlr thread must remain unseized")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["spoof_evt"]), "user thread spoofing cuda-EvtHandlr outside libcuda.so VMA must be seized")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid, tids["spoof_bg"]), "thread inside libcuda.so with comm cuda-bg must be seized")
	})
}

func TestCommandConfinedInNamespacesDropsCapsAndSetsNoNewPrivs(t *testing.T) {
	if os.Getenv("HIBERNAUT_INDSEC2_CHILD") == "1" {
		nsenterBin := os.Getenv("HIBERNAUT_INDSEC2_NSENTER")
		probeBin := os.Getenv("HIBERNAUT_INDSEC2_PROBE")

		if err := unix.Mount("proc", "/proc", "proc", 0, ""); err != nil {
			t.Fatalf("mount child procfs: %v", err)
		}

		containerRoot := filepath.Join(os.TempDir(), fmt.Sprintf("indsec2-root-%d", os.Getpid()))
		if err := os.MkdirAll(containerRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(containerRoot)
		if err := unix.Mount("tmpfs", containerRoot, "tmpfs", 0, "size=1m,mode=0755"); err != nil {
			t.Fatal(err)
		}
		defer unix.Unmount(containerRoot, unix.MNT_DETACH)
		if err := os.WriteFile(filepath.Join(containerRoot, "container-marker"), []byte("ok\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		// Mount /proc and create /dev/fd -> /proc/self/fd inside the synthetic
		// container rootfs (matching OCI runtimes) so execveat(AT_EMPTY_PATH),
		// which synthesizes /dev/fd/<fd> as bprm->filename, passes TOMOYO
		// pathname checks on kernels prior to Linux commit ada1986d0797.
		if err := os.MkdirAll(filepath.Join(containerRoot, "proc"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("proc", filepath.Join(containerRoot, "proc"), "proc", 0, ""); err != nil {
			t.Fatal(err)
		}
		defer unix.Unmount(filepath.Join(containerRoot, "proc"), unix.MNT_DETACH)
		if err := os.MkdirAll(filepath.Join(containerRoot, "dev"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/proc/self/fd", filepath.Join(containerRoot, "dev", "fd")); err != nil {
			t.Fatal(err)
		}

		origHelper := snapshotruntime.ConfinedNsenterHelperPath
		snapshotruntime.ConfinedNsenterHelperPath = nsenterBin
		defer func() { snapshotruntime.ConfinedNsenterHelperPath = origHelper }()

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       os.Getpid(),
			NamespacePIDs: []int{1},
			Binary:        probeBin,
		}
		if err := InspectCuInterpose(context.Background(), target); err == nil {
			// Note: runCuInterposeInContainerOutput resolves /proc/<HostPID>/root by default.
		}
		// Invoke CommandConfinedInNamespaces directly with containerRoot to verify chroot + caps + NNP!
		mntNS, err := os.Open("/proc/self/ns/mnt")
		if err != nil {
			t.Fatal(err)
		}
		defer mntNS.Close()
		cmd, closeFn, err := snapshotruntime.CommandConfinedInNamespaces(
			context.Background(),
			"/proc",
			os.Getpid(),
			mntNS,
			containerRoot,
			probeBin,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer closeFn()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("CommandConfinedInNamespaces failed: %v\n%s", err, out)
		}
		report := string(out)
		for _, want := range []string{
			"ROOT_MARKER=ok",
			"CapPrm:\t0000000000000002",
			"CapEff:\t0000000000000002",
			"CapBnd:\t0000000000000002",
			"NoNewPrivs:\t1",
		} {
			if !strings.Contains(report, want) {
				t.Fatalf("confined coordinator status missing %q:\n%s", want, report)
			}
		}
		return
	}

	if _, err := exec.LookPath("gcc"); err != nil {
		t.Skip("gcc not available")
	}
	dir := t.TempDir()
	nsenterBin := filepath.Join(dir, "criu-agent-nsenter")
	nsenterSrc := filepath.Clean("../../cmd/criu-agent-nsenter/main.c")
	if out, err := exec.Command("gcc", "-static", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror", "-o", nsenterBin, nsenterSrc).CombinedOutput(); err != nil {
		t.Skipf("gcc -static unavailable: %v (%s)", err, out)
	}

	probeSrc := filepath.Join(dir, "probe.c")
	probeBin := filepath.Join(dir, "probe")
	const probeCode = `
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <unistd.h>

struct cap_hdr { uint32_t version; int pid; };
struct cap_dat { uint32_t effective; uint32_t permitted; uint32_t inheritable; };

int main(void) {
    char buf[16] = {0};
    int mfd = open("/container-marker", O_RDONLY);
    if (mfd >= 0) {
        ssize_t n = read(mfd, buf, sizeof(buf) - 1);
        close(mfd);
        if (n > 0) {
            for (ssize_t i = 0; i < n; i++) {
                if (buf[i] == '\n') buf[i] = '\0';
            }
            printf("ROOT_MARKER=%s\n", buf);
        }
    }
    struct cap_hdr hdr = { 0x20080522U, 0 };
    struct cap_dat dat[2] = {{0, 0, 0}, {0, 0, 0}};
    if (syscall(SYS_capget, &hdr, dat) != 0) return 2;
    uint64_t prm = ((uint64_t)dat[1].permitted << 32) | dat[0].permitted;
    uint64_t eff = ((uint64_t)dat[1].effective << 32) | dat[0].effective;
    uint64_t bnd = 0;
    for (int c = 0; c < 64; c++) {
        int r = prctl(PR_CAPBSET_READ, c, 0, 0, 0);
        if (r == 1) bnd |= (1ULL << c);
    }
    int nnp = prctl(PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0);
    printf("CapPrm:\t%016llx\n", (unsigned long long)prm);
    printf("CapEff:\t%016llx\n", (unsigned long long)eff);
    printf("CapBnd:\t%016llx\n", (unsigned long long)bnd);
    printf("NoNewPrivs:\t%d\n", nnp);
    return 0;
}
`
	require.NoError(t, os.WriteFile(probeSrc, []byte(probeCode), 0o600))
	out, err := exec.Command("gcc", "-static", "-O2", "-Wall", "-Werror", "-o", probeBin, probeSrc).CombinedOutput()
	require.NoError(t, err, "compile probe: %s", string(out))

	child := exec.Command(os.Args[0], "-test.run=^TestCommandConfinedInNamespacesDropsCapsAndSetsNoNewPrivs$", "-test.v")
	child.Env = append(os.Environ(),
		"HIBERNAUT_INDSEC2_CHILD=1",
		"HIBERNAUT_INDSEC2_NSENTER="+nsenterBin,
		"HIBERNAUT_INDSEC2_PROBE="+probeBin,
	)
	child.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID | syscall.CLONE_NEWUTS | syscall.CLONE_NEWIPC | syscall.CLONE_NEWNET,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	childOut, err := child.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || (strings.Contains(string(childOut), "operation not permitted") && strings.Contains(string(childOut), "fork/exec")) {
		t.Skipf("unprivileged namespaces unavailable: %v (%s)", err, childOut)
	}
	require.NoError(t, err, "child failed:\n%s", string(childOut))
}

func TestCoordinatorGuardCapAcrossExecAndPostPrctlDrop(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_CU_ENV_CHILD") == "1" {
		nsenterBin := os.Getenv("HIBERNAUT_TEST_CU_ENV_NSENTER")
		probeBin := os.Getenv("HIBERNAUT_TEST_CU_ENV_PROBE")

		if err := unix.Mount("proc", "/proc", "proc", 0, ""); err != nil {
			t.Fatalf("mount child procfs: %v", err)
		}
		containerRoot := filepath.Join(os.TempDir(), fmt.Sprintf("cuinterpose-test-root-%d", os.Getpid()))
		if err := os.MkdirAll(containerRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(containerRoot)
		if err := unix.Mount("tmpfs", containerRoot, "tmpfs", 0, "size=2m,mode=0755"); err != nil {
			t.Fatal(err)
		}
		defer unix.Unmount(containerRoot, unix.MNT_DETACH)
		if err := os.MkdirAll(filepath.Join(containerRoot, "proc"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("proc", filepath.Join(containerRoot, "proc"), "proc", 0, ""); err != nil {
			t.Fatal(err)
		}
		defer unix.Unmount(filepath.Join(containerRoot, "proc"), unix.MNT_DETACH)
		// Create /dev/fd -> /proc/self/fd inside the synthetic container rootfs
		// (matching OCI runtimes) so execveat(AT_EMPTY_PATH) passes TOMOYO
		// pathname checks on kernels prior to Linux commit ada1986d0797.
		if err := os.MkdirAll(filepath.Join(containerRoot, "dev"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/proc/self/fd", filepath.Join(containerRoot, "dev", "fd")); err != nil {
			t.Fatal(err)
		}

		origHelper := snapshotruntime.ConfinedNsenterHelperPath
		snapshotruntime.ConfinedNsenterHelperPath = nsenterBin
		defer func() { snapshotruntime.ConfinedNsenterHelperPath = origHelper }()

		mntNS, err := os.Open("/proc/self/ns/mnt")
		if err != nil {
			t.Fatal(err)
		}
		defer mntNS.Close()

		cmd, closeFn, err := snapshotruntime.CommandConfinedInNamespacesWithGuardCap(
			context.Background(),
			"/proc",
			os.Getpid(),
			mntNS,
			containerRoot,
			probeBin,
		)
		if err != nil {
			t.Fatal(err)
		}
		defer closeFn()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("CommandConfinedInNamespacesWithGuardCap failed: %v\n%s", err, out)
		}
		report := string(out)
		for _, want := range []string{
			"PRE_PRCTL_CAP_PRM=0000000000080002",
			"PRE_PRCTL_CAP_EFF=0000000000080002",
			"PRE_PRCTL_ATTACK_DENIED=1",
			"POST_PRCTL_DUMPABLE=0",
			"POST_PRCTL_CAP_PRM=0000000000000002",
			"POST_PRCTL_CAP_EFF=0000000000000002",
			"POST_PRCTL_ATTACK_DENIED=1",
		} {
			if !strings.Contains(report, want) {
				t.Fatalf(" coordinator guard capability report missing %q:\n%s", want, report)
			}
		}
		return
	}

	if _, err := exec.LookPath("gcc"); err != nil {
		t.Skip("gcc not available")
	}
	dir := t.TempDir()
	nsenterBin := filepath.Join(dir, "criu-agent-nsenter")
	nsenterSrc := filepath.Clean("../../cmd/criu-agent-nsenter/main.c")
	if out, err := exec.Command("gcc", "-static", "-O2", "-D_FORTIFY_SOURCE=3", "-Wall", "-Wextra", "-Werror", "-o", nsenterBin, nsenterSrc).CombinedOutput(); err != nil {
		t.Skipf("gcc -static unavailable: %v (%s)", err, out)
	}

	probeSrc := filepath.Join(dir, "m05_probe.c")
	probeBin := filepath.Join(dir, "m05_probe")
	const probeCode = `
#include <errno.h>
#include <fcntl.h>
#include <linux/capability.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/prctl.h>
#include <sys/ptrace.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

struct cap_hdr { uint32_t version; int pid; };
struct cap_dat { uint32_t effective; uint32_t permitted; uint32_t inheritable; };

static int container_root_attack_denied(pid_t target_pid) {
    pid_t attacker = fork();
    if (attacker < 0) return 0;
    if (attacker == 0) {
        /* Simulate default container root: holds CAP_DAC_OVERRIDE (bit 1) without CAP_SYS_PTRACE (bit 19). */
        struct cap_hdr hdr = { 0x20080522U, 0 };
        struct cap_dat dat[2] = {{ (1U << 1), (1U << 1), 0 }, { 0, 0, 0 }};
        if (syscall(SYS_capset, &hdr, dat) != 0) _exit(10);
        char path[64];
        snprintf(path, sizeof(path), "/proc/%d/mem", (int)target_pid);
        int fd = open(path, O_RDONLY);
        if (fd >= 0) { close(fd); _exit(11); }
        if (ptrace(PTRACE_ATTACH, target_pid, NULL, NULL) == 0) _exit(12);
        _exit(0);
    }
    int status = 0;
    if (waitpid(attacker, &status, 0) != attacker) return 0;
    return WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

int main(void) {
    struct cap_hdr hdr = { 0x20080522U, 0 };
    struct cap_dat dat[2] = {{0, 0, 0}, {0, 0, 0}};
    if (syscall(SYS_capget, &hdr, dat) != 0) return 2;
    uint64_t pre_prm = ((uint64_t)dat[1].permitted << 32) | dat[0].permitted;
    uint64_t pre_eff = ((uint64_t)dat[1].effective << 32) | dat[0].effective;
    printf("PRE_PRCTL_CAP_PRM=%016llx\n", (unsigned long long)pre_prm);
    printf("PRE_PRCTL_CAP_EFF=%016llx\n", (unsigned long long)pre_eff);
    printf("PRE_PRCTL_ATTACK_DENIED=%d\n", container_root_attack_denied(getpid()));

    if (prctl(PR_SET_DUMPABLE, 0, 0, 0, 0) < 0) return 3;
    dat[0].permitted &= (1U << 1);
    dat[0].effective &= (1U << 1);
    dat[0].inheritable = 0;
    dat[1].permitted = 0;
    dat[1].effective = 0;
    dat[1].inheritable = 0;
    if (syscall(SYS_capset, &hdr, dat) != 0) return 4;

    int dumpable = prctl(PR_GET_DUMPABLE, 0, 0, 0, 0);
    struct cap_dat post_dat[2] = {{0, 0, 0}, {0, 0, 0}};
    if (syscall(SYS_capget, &hdr, post_dat) != 0) return 5;
    uint64_t post_prm = ((uint64_t)post_dat[1].permitted << 32) | post_dat[0].permitted;
    uint64_t post_eff = ((uint64_t)post_dat[1].effective << 32) | post_dat[0].effective;
    printf("POST_PRCTL_DUMPABLE=%d\n", dumpable);
    printf("POST_PRCTL_CAP_PRM=%016llx\n", (unsigned long long)post_prm);
    printf("POST_PRCTL_CAP_EFF=%016llx\n", (unsigned long long)post_eff);
    printf("POST_PRCTL_ATTACK_DENIED=%d\n", container_root_attack_denied(getpid()));
    return 0;
}
`
	require.NoError(t, os.WriteFile(probeSrc, []byte(probeCode), 0o600))
	out, err := exec.Command("gcc", "-static", "-O2", "-Wall", "-Werror", "-o", probeBin, probeSrc).CombinedOutput()
	require.NoError(t, err, "compile m05 probe: %s", string(out))

	child := exec.Command(os.Args[0], "-test.run=^TestCoordinatorGuardCapAcrossExecAndPostPrctlDrop$", "-test.v")
	child.Env = append(os.Environ(),
		"HIBERNAUT_TEST_CU_ENV_CHILD=1",
		"HIBERNAUT_TEST_CU_ENV_NSENTER="+nsenterBin,
		"HIBERNAUT_TEST_CU_ENV_PROBE="+probeBin,
	)
	child.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID | syscall.CLONE_NEWUTS | syscall.CLONE_NEWIPC | syscall.CLONE_NEWNET,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	childOut, err := child.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || (strings.Contains(string(childOut), "operation not permitted") && strings.Contains(string(childOut), "fork/exec")) {
		t.Skipf("unprivileged namespaces unavailable: %v (%s)", err, childOut)
	}
	require.NoError(t, err, "confined guard cap child failed:\n%s", string(childOut))
}

func TestCoordinatorLaunchPassesGuardCapFlagToNsenter(t *testing.T) {
	dir := t.TempDir()
	argsOut := filepath.Join(dir, "nsenter-args.txt")
	fakeNsenter := filepath.Join(dir, "fake-nsenter.sh")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"" + argsOut + "\"\nprintf '{}' \n"
	require.NoError(t, os.WriteFile(fakeNsenter, []byte(script), 0o755))

	fakeProc := filepath.Join(dir, "proc")
	const fakePID = 4242
	pidDir := filepath.Join(fakeProc, "4242")
	require.NoError(t, os.MkdirAll(filepath.Join(pidDir, "ns"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(pidDir, "root", "spot-bin"), 0o755))
	fakeCoordinator := filepath.Join(dir, "cuinterpose-coordinator")
	require.NoError(t, os.WriteFile(fakeCoordinator, []byte("bin"), 0o755))
	for _, nsName := range []string{"mnt", "pid", "ipc", "uts", "net"} {
		require.NoError(t, os.WriteFile(filepath.Join(pidDir, "ns", nsName), []byte("ns"), 0o644))
	}

	origHelper := snapshotruntime.ConfinedNsenterHelperPath
	snapshotruntime.ConfinedNsenterHelperPath = fakeNsenter
	t.Cleanup(func() { snapshotruntime.ConfinedNsenterHelperPath = origHelper })

	err := InspectCuInterpose(context.Background(), CuInterposeTarget{
		ProcRoot:      fakeProc,
		HostPID:       fakePID,
		NamespacePIDs: []int{1},
		Binary:        fakeCoordinator,
	})
	require.NoError(t, err)

	rawArgs, err := os.ReadFile(argsOut)
	require.NoError(t, err)
	argsList := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	require.Contains(t, argsList, "--keep-guard-cap-until-prctl", "coordinator launch must invoke CommandConfinedInNamespacesWithGuardCap")
}

func TestSplitCollectiveLaggingHookGateResumeRepauseAndUnlockFailClosed(t *testing.T) {
	t.Run("split round >= 1 resumes and re-pauses only lagging rank hooks before reseize on attempt 1", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsFile := filepath.Join(dir, "split-hook-gate.log")
		splitRoundFile := filepath.Join(dir, "split-round-count")
		coordBin := filepath.Join(dir, "fake-coord-gate.sh")
		coordScript := fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$*\" >> %q\nexit 0\n", eventsFile)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		// Fail pid2 twice (splitRound 0 and splitRound 1) so splitRound 1 exercises
		// per-rank --resume-hooks -> catchup -> --pause-hooks while holding pid2 traced,
		// then succeed on splitRound 2 within Attempt 1.
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then
    cnt=0
    if [ -f %q ]; then cnt=$(cat %q); fi
    if [ "$cnt" -lt 2 ]; then
      echo $((cnt + 1)) > %q
      echo "CUDA_ERROR_NOT_READY" >&2
      exit 1
    fi
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid2, splitRoundFile, splitRoundFile, splitRoundFile))

		t.Setenv(QuiesceCatchupR1Env, "5")
		t.Setenv(QuiesceCatchupR2Env, "10")

		target := CuInterposeTarget{
			ProcRoot:      "/proc",
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		ctx := WithQuiesceCuInterposeTarget(context.Background(), target)
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid1, pid2}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		raw, rErr := os.ReadFile(eventsFile)
		require.NoError(t, rErr)
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{
			fmt.Sprintf("coord:--pause-hooks --socket-dir /tmp --process %d --process %d", pid1, pid2),
			fmt.Sprintf("coord:--resume-hooks --socket-dir /tmp --process %d", pid1),
			fmt.Sprintf("coord:--pause-hooks --socket-dir /tmp --process %d", pid1),
		}, lines, "split round 2 must surgically resume and re-pause only lagging pid1 without reopening busy pid2")
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
	})

	t.Run("lockAllForQuiesceDetailed zeroes lockedCount when partial unlock fails and Quiesce aborts fail-closed on attempt 1", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		unlockLog := filepath.Join(dir, "unlock-states.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo locked; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then exit 0; fi
  echo "CUDA_ERROR_NOT_READY" >&2
  exit 1
fi
if [ "$action" = "unlock" ]; then
  st1=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
  printf 'unlock-tid1-state=%%s\n' "$st1" >> %q
  echo "simulated unlock failure" >&2
  exit 1
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid1, pid1, tid1, unlockLog))

		_, _, lockedCount, err := lockAllForQuiesceDetailed(context.Background(), 100, []int{pid1, pid2}, "", logr.Discard())
		require.Error(t, err)
		var pUnlockErr *partialQuiesceUnlockError
		require.ErrorAs(t, err, &pUnlockErr)
		require.Equal(t, 0, lockedCount, "failed partial unlock must zero lockedCount so splitRound never detaches ptrace on a locked rank")

		// Full QuiesceProcessTreeForCuInterpose must retry unlock while tid1 is still 't'
		// and abort fail-closed on attempt 1 without looping to attempt 2.
		_ = os.Remove(unlockLog)
		_, qErr := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, "", logr.Discard())
		require.Error(t, qErr)
		require.Contains(t, qErr.Error(), "aborted fail-closed after partial unlock error on attempt 1")
		rawStates, rErr := os.ReadFile(unlockLog)
		require.NoError(t, rErr)
		for _, ln := range strings.Split(strings.TrimSpace(string(rawStates)), "\n") {
			require.Equal(t, "unlock-tid1-state=t", ln, "every emergency unlock retry must run while tracee remains TASK_TRACED")
		}
	})

	t.Run("custom ProcRoot maps libcuinterpose on splitRound 0, busy-rank watch exits early, and 16-rank subset scales cleanly", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid

		dir := t.TempDir()
		customProc := filepath.Join(dir, "proc")
		for _, p := range []int{pid1, pid2} {
			pDir := filepath.Join(customProc, strconv.Itoa(p))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "ns"), 0o755))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "root", "spot-bin"), 0o755))
			for _, nsName := range []string{"mnt", "pid", "ipc", "uts", "net"} {
				require.NoError(t, os.WriteFile(filepath.Join(pDir, "ns", nsName), []byte("ns"), 0o644))
			}
			require.NoError(t, os.WriteFile(filepath.Join(pDir, "maps"), []byte("7f0000000000-7f0000010000 r-xp 00000000 00:01 1 /var/lib/hibernaut/bin/libcuinterpose.so\n"), 0o644))
		}

		eventsFile := filepath.Join(dir, "early-drain.log")
		coordBin := filepath.Join(dir, "fake-coord-early.sh")
		require.NoError(t, os.WriteFile(coordBin, []byte(fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$*\" >> %q\nexit 0\n", eventsFile)), 0o700))

		busyFlag := filepath.Join(dir, "busy-once")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) echo running; exit 0 ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ] && [ ! -f %q ]; then
    touch %q
    echo "CUDA_ERROR_NOT_READY" >&2
    exit 1
  fi
  sleep 0.015
  exit 0
fi
if [ "$action" = "unlock" ]; then
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid2, busyFlag, busyFlag))

		// Set R1 ceiling to 1200ms: busy-rank watch must exit early in < 400ms instead of sleeping 1200ms!
		t.Setenv(QuiesceCatchupR1Env, "1200")
		target := CuInterposeTarget{
			ProcRoot:      customProc,
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		t0 := time.Now()
		release, err := QuiesceProcessTreeForCuInterpose(WithQuiesceCuInterposeTarget(context.Background(), target), []int{pid1, pid2}, "", logr.Discard())
		elapsed := time.Since(t0)
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()
		require.Less(t, elapsed, 700*time.Millisecond, "busy-rank collective drain watch must exit early without sleeping full 1200ms R1 ceiling")

		raw, rErr := os.ReadFile(eventsFile)
		require.NoError(t, rErr)
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		require.Equal(t, []string{
			fmt.Sprintf("coord:--pause-hooks --socket-dir /tmp --process %d --process %d", pid1, pid2),
			fmt.Sprintf("coord:--resume-hooks --socket-dir /tmp --process %d", pid1),
			fmt.Sprintf("coord:--pause-hooks --socket-dir /tmp --process %d", pid1),
		}, lines, "splitRound 0 must honor hookTarget.ProcRoot when detecting libcuinterpose.so")

		// Verify 16-rank subsetQuiesceHookTarget mapping.
		ns16 := make([]int, 16)
		for i := range ns16 {
			ns16[i] = 1000 + i
		}
		sub16 := subsetQuiesceHookTarget(CuInterposeTarget{ProcRoot: customProc, HostPID: 1000, NamespacePIDs: ns16}, []int{1015, 1002, 1009})
		require.Equal(t, []int{1002, 1009, 1015}, sub16.NamespacePIDs)
	})

	t.Run("extended 6-round split catchup caps sub-round lock probes at 200ms, honors R5/R6 envs, and scales on persistent split retry", func(t *testing.T) {
		ctxLong, cancelLong := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancelLong()
		require.Equal(t, 300*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 1, 4, false))
		require.Equal(t, 650*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 1, 5, false))
		require.Equal(t, 600*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 2, 4, true))
		require.Equal(t, 800*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 2, 5, true))

		t.Setenv(QuiesceCatchupR5Env, "420")
		t.Setenv(QuiesceCatchupR6Env, "710")
		require.Equal(t, 420*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 1, 4, false))
		require.Equal(t, 710*time.Millisecond, quiesceSplitCatchupForAttempt(ctxLong, 1, 5, false))

		ctxTight, cancelTight := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancelTight()
		clamped := quiesceSplitCatchupForAttempt(ctxTight, 2, 5, true)
		require.LessOrEqual(t, clamped, 160*time.Millisecond, "catchup must reserve >=350ms before quiesceCtx deadline for final re-seize and lock probe")
	})
}

func TestStatefulSplitCollectiveOrderingBusyUnlockAndEnvBounds(t *testing.T) {
	t.Run("stateful 4-round split collective enforces busy-rank unlock, resume-before-detach, and reseize-before-pause", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		stateDir := filepath.Join(dir, "cuda-state")
		require.NoError(t, os.MkdirAll(stateDir, 0o755))
		customProc := filepath.Join(dir, "proc")
		for _, p := range []int{pid1, pid2} {
			pDir := filepath.Join(customProc, strconv.Itoa(p))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "ns"), 0o755))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "root", "spot-bin"), 0o755))
			for _, nsName := range []string{"mnt", "pid", "ipc", "uts", "net"} {
				require.NoError(t, os.WriteFile(filepath.Join(pDir, "ns", nsName), []byte("ns"), 0o644))
			}
			require.NoError(t, os.WriteFile(filepath.Join(pDir, "maps"), []byte("7f0000000000-7f0000010000 r-xp 00000000 00:01 1 /var/lib/hibernaut/bin/libcuinterpose.so\n"), 0o644))
		}

		eventsLog := filepath.Join(dir, "stateful-events.log")
		coordBin := filepath.Join(dir, "stateful-coord.sh")
		coordScript := fmt.Sprintf(`#!/bin/sh
set -eu
mode=""
procs=""
args="$*"
while [ $# -gt 0 ]; do
  case "$1" in
    --pause-hooks) mode="pause"; shift ;;
    --resume-hooks) mode="resume"; shift ;;
    --process) procs="${procs:+$procs,}$2"; shift 2 ;;
    *) shift ;;
  esac
done
st1=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
st2=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
printf 'coord:%%s:procs=%%s:tid1=%%s:tid2=%%s\n' "$mode" "$procs" "$st1" "$st2" >> %q
exit 0
`, pid1, tid1, pid2, tid2, eventsLog)
		require.NoError(t, os.WriteFile(coordBin, []byte(coordScript), 0o700))

		pid2LockCallsFile := filepath.Join(dir, "pid2-locks.cnt")
		installFakeCUDAHelper(t, fmt.Sprintf(`
set -eu
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
lock_file=%q/"$pid.locked"
if [ "$get_state" -eq 1 ]; then
  if [ -f "$lock_file" ]; then echo locked; else echo running; fi
  exit 0
fi
st1=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
st2=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
if [ "$action" = "lock" ]; then
  if [ -f "$lock_file" ]; then
    printf 'helper:double-lock-error:pid=%%s:tid1=%%s:tid2=%%s\n' "$pid" "$st1" "$st2" >> %q
    echo "CUDA_ERROR_INVALID_VALUE: process already locked" >&2
    exit 1
  fi
  if [ "$pid" = "%d" ]; then
    n=0
    if [ -f %q ]; then n=$(cat %q); fi
    n=$((n + 1))
    echo "$n" > %q
    # Calls 1..2: subRound 0 & 1 initial lock probes fail; CatchupR1/R2 < 25ms skip busy-watch.
    # Call 3: subRound 2 initial lock probe fails; Call 4 (waitForBusyRankDrain on CatchupR3=80ms) SUCCEEDS and locks pid2!
    # Call 5: subRound 3 (4th round) initial lock probe SUCCEEDS ONLY if call 4's busy-watch lock was unlocked!
    if [ "$n" -lt 4 ]; then
      echo "CUDA_ERROR_NOT_READY" >&2
      exit 1
    fi
  fi
  touch "$lock_file"
  printf 'helper:lock-ok:pid=%%s:tid1=%%s:tid2=%%s\n' "$pid" "$st1" "$st2" >> %q
  exit 0
fi
if [ "$action" = "unlock" ]; then
  if [ ! -f "$lock_file" ]; then
    printf 'helper:double-unlock-error:pid=%%s\n' "$pid" >> %q
    echo "process not locked" >&2
    exit 1
  fi
  rm -f "$lock_file"
  printf 'helper:unlock-ok:pid=%%s:tid1=%%s:tid2=%%s\n' "$pid" "$st1" "$st2" >> %q
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"],
			stateDir, pid1, tid1, pid2, tid2, eventsLog,
			pid2, pid2LockCallsFile, pid2LockCallsFile, pid2LockCallsFile,
			eventsLog, eventsLog, eventsLog))

		t.Setenv(QuiesceCatchupR1Env, "8")
		t.Setenv(QuiesceCatchupR2Env, "8")
		t.Setenv(QuiesceCatchupR3Env, "150")
		t.Setenv(QuiesceCatchupR4Env, "40")

		target := CuInterposeTarget{
			ProcRoot:      customProc,
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		release, err := QuiesceProcessTreeForCuInterpose(WithQuiesceCuInterposeTarget(context.Background(), target), []int{pid1, pid2}, "", logr.Discard())
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		// Both ranks must remain ptrace-stopped ('t') while CUDA driver lock files are cleanly unlocked.
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))
		_, statErr1 := os.Stat(filepath.Join(stateDir, fmt.Sprintf("%d.locked", pid1)))
		_, statErr2 := os.Stat(filepath.Join(stateDir, fmt.Sprintf("%d.locked", pid2)))
		require.True(t, os.IsNotExist(statErr1), "pid1 must be unlocked after quiesce")
		require.True(t, os.IsNotExist(statErr2), "pid2 must be unlocked after quiesce")

		rawLog, rErr := os.ReadFile(eventsLog)
		require.NoError(t, rErr)
		logStr := string(rawLog)
		require.NotContains(t, logStr, "double-lock-error", "busy rank locked by waitForBusyRankDrain must be unlocked before next sub-round")
		require.NotContains(t, logStr, "double-unlock-error")

		var lagResumes, lagRepauses, busyUnlocks int
		for _, ln := range strings.Split(strings.TrimSpace(logStr), "\n") {
			if strings.HasPrefix(ln, fmt.Sprintf("coord:resume:procs=%d:", pid1)) {
				lagResumes++
				require.Contains(t, ln, ":tid1=t:tid2=t", "lagging hooks MUST be resumed before ptrace detach (while tid1 is still TASK_TRACED)")
			}
			if strings.HasPrefix(ln, fmt.Sprintf("coord:pause:procs=%d:", pid1)) {
				lagRepauses++
				require.Contains(t, ln, ":tid1=t:tid2=t", "lagging threads MUST be re-seized before --pause-hooks subprocess forks")
			}
			if strings.HasPrefix(ln, fmt.Sprintf("helper:unlock-ok:pid=%d:", pid2)) {
				busyUnlocks++
				require.Contains(t, ln, ":tid2=t", "busy rank unlock must execute while tid2 remains TASK_TRACED")
			}
		}
		require.Equal(t, 3, lagResumes, "expected 3 split-collective sub-round hook resumes before round 4 converged")
		require.Equal(t, 3, lagRepauses, "expected 3 split-collective sub-round hook re-pauses before round 4 converged")
		require.GreaterOrEqual(t, busyUnlocks, 2, "expected both waitForBusyRankDrain unlock and final quiesce unlock on pid2")
	})

	t.Run("busy-rank drain unlock failure aborts fail-closed, reopens hooks, and detaches all threads", func(t *testing.T) {
		fakeNSenter(t)
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		stateDir := filepath.Join(dir, "cuda-state-fail")
		require.NoError(t, os.MkdirAll(stateDir, 0o755))
		customProc := filepath.Join(dir, "proc")
		for _, p := range []int{pid1, pid2} {
			pDir := filepath.Join(customProc, strconv.Itoa(p))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "ns"), 0o755))
			require.NoError(t, os.MkdirAll(filepath.Join(pDir, "root", "spot-bin"), 0o755))
			for _, nsName := range []string{"mnt", "pid", "ipc", "uts", "net"} {
				require.NoError(t, os.WriteFile(filepath.Join(pDir, "ns", nsName), []byte("ns"), 0o644))
			}
			require.NoError(t, os.WriteFile(filepath.Join(pDir, "maps"), []byte("7f0000000000-7f0000010000 r-xp 00000000 00:01 1 /var/lib/hibernaut/bin/libcuinterpose.so\n"), 0o644))
		}

		eventsLog := filepath.Join(dir, "busy-fail-events.log")
		coordBin := filepath.Join(dir, "stateful-coord-fail.sh")
		require.NoError(t, os.WriteFile(coordBin, []byte(fmt.Sprintf("#!/bin/sh\nprintf 'coord:%%s\\n' \"$*\" >> %q\nexit 0\n", eventsLog)), 0o700))

		pid2Calls := filepath.Join(dir, "pid2-calls")
		installFakeCUDAHelper(t, fmt.Sprintf(`
set -eu
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
lock_file=%q/"$pid.locked"
if [ "$get_state" -eq 1 ]; then
  if [ -f "$lock_file" ]; then echo locked; else echo running; fi
  exit 0
fi
if [ "$action" = "lock" ]; then
  if [ -f "$lock_file" ]; then
    echo "already locked" >&2
    exit 1
  fi
  if [ "$pid" = "%d" ]; then
    if [ ! -f %q ]; then
      touch %q
      echo "CUDA_ERROR_NOT_READY" >&2
      exit 1
    fi
  fi
  touch "$lock_file"
  exit 0
fi
if [ "$action" = "unlock" ]; then
  if [ "$pid" = "%d" ]; then
    st2=$(awk '{sub(/^.*\)[[:space:]]*/, ""); print substr($0, 1, 1)}' /proc/%d/task/%d/stat)
    printf 'busy-unlock-fail:tid2=%%s\n' "$st2" >> %q
    echo "simulated busy-rank unlock failure" >&2
    exit 1
  fi
  rm -f "$lock_file"
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"],
			stateDir, pid2, pid2Calls, pid2Calls, pid2, pid2, tid2, eventsLog))

		t.Setenv(QuiesceCatchupR1Env, "150")
		target := CuInterposeTarget{
			ProcRoot:      customProc,
			HostPID:       pid1,
			NamespacePIDs: []int{pid1, pid2},
			Binary:        coordBin,
		}
		_, qErr := QuiesceProcessTreeForCuInterpose(WithQuiesceCuInterposeTarget(context.Background(), target), []int{pid1, pid2}, "", logr.Discard())
		require.Error(t, qErr)
		require.Contains(t, qErr.Error(), "aborted fail-closed after partial unlock error on attempt 1")

		// Even when emergency unlock fails, every tracee thread MUST be detached (TracerPid == 0) and hooks resumed.
		tracer1, ok1 := readTaskTracerPID("/proc", pid1, tid1)
		tracer2, ok2 := readTaskTracerPID("/proc", pid2, tid2)
		require.True(t, ok1 && tracer1 == 0, "expected tid1 detached after emergency-unlock failure, got tracer=%d", tracer1)
		require.True(t, ok2 && tracer2 == 0, "expected tid2 detached after emergency-unlock failure, got tracer=%d", tracer2)

		rawLog, rErr := os.ReadFile(eventsLog)
		require.NoError(t, rErr)
		logStr := string(rawLog)
		require.Contains(t, logStr, "busy-unlock-fail:tid2=t")
		require.Contains(t, logStr, fmt.Sprintf("coord:--resume-hooks --socket-dir /tmp --process %d --process %d", pid1, pid2))
	})

	t.Run("quiesce millisecond environment knobs enforce [minMs, 2000ms] bounds", func(t *testing.T) {
		cases := []struct {
			envName  string
			splitRnd int
			defDur   time.Duration
		}{
			{QuiesceCatchupR1Env, 0, quiesceDefaultCatchupR1},
			{QuiesceCatchupR2Env, 1, quiesceDefaultCatchupR2},
			{QuiesceCatchupR3Env, 2, quiesceDefaultCatchupR3},
			{QuiesceCatchupR4Env, 3, quiesceDefaultCatchupR4},
			{QuiesceCatchupR5Env, 4, quiesceDefaultCatchupR5},
			{QuiesceCatchupR6Env, 5, quiesceDefaultCatchupR6},
		}
		for _, tc := range cases {
			t.Setenv(tc.envName, "")
			require.Equal(t, tc.defDur, quiesceSplitCatchupDuration(tc.splitRnd), tc.envName)
			t.Setenv(tc.envName, "0")
			require.Equal(t, tc.defDur, quiesceSplitCatchupDuration(tc.splitRnd), tc.envName)
			t.Setenv(tc.envName, "-50")
			require.Equal(t, tc.defDur, quiesceSplitCatchupDuration(tc.splitRnd), tc.envName)
			t.Setenv(tc.envName, "not-a-number")
			require.Equal(t, tc.defDur, quiesceSplitCatchupDuration(tc.splitRnd), tc.envName)
			t.Setenv(tc.envName, "99999")
			require.Equal(t, 2000*time.Millisecond, quiesceSplitCatchupDuration(tc.splitRnd), tc.envName)
		}

		t.Setenv(QuiesceRetryMinEnv, "99999")
		t.Setenv(QuiesceRetryJitterEnv, "0")
		require.Equal(t, 2000*time.Millisecond, quiesceRetryBackoffDuration(context.Background()))
		t.Setenv(QuiesceRetryMinEnv, "1")
		t.Setenv(QuiesceRetryJitterEnv, "-10")
		backoff := quiesceRetryBackoffDuration(context.Background())
		require.GreaterOrEqual(t, backoff, time.Millisecond)
		require.LessOrEqual(t, backoff, time.Millisecond+quiesceRetryBackoffJitterMax)
	})
}

func TestQuiesceTimeoutScalingFromCaptureBudget(t *testing.T) {
	t.Setenv(QuiesceTimeoutEnv, "")

	t.Run("no deadline preserves default 10s quiesce timeout", func(t *testing.T) {
		require.Equal(t, defaultQuiesceTimeout, quiesceTimeoutForContext(nil))
		require.Equal(t, defaultQuiesceTimeout, quiesceTimeoutForContext(context.Background()))
	})

	t.Run("explicit env override takes precedence over context deadline", func(t *testing.T) {
		t.Setenv(QuiesceTimeoutEnv, "4321")
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Second)
		defer cancel()
		require.Equal(t, 4321*time.Millisecond, quiesceTimeoutForContext(ctx))
	})

	t.Run("scales cleanly from remaining captureBudget with safe floor and ceiling", func(t *testing.T) {
		require.Equal(t, time.Duration(0), scaleQuiesceTimeoutFromRemaining(0))
		require.Equal(t, time.Duration(0), scaleQuiesceTimeoutFromRemaining(-1*time.Second))
		require.Equal(t, 2*time.Second, scaleQuiesceTimeoutFromRemaining(2*time.Second), "sub-floor remaining must never exceed remaining")
		require.Equal(t, minBudgetScaledQuiesceTimeout, scaleQuiesceTimeoutFromRemaining(13*time.Second), "tight 30s Spot captureBudget must hold safe floor")
		require.Equal(t, minBudgetScaledQuiesceTimeout, scaleQuiesceTimeoutFromRemaining(25*time.Second))
		require.Equal(t, 10*time.Second, scaleQuiesceTimeoutFromRemaining(50*time.Second))
		require.Equal(t, 21400*time.Millisecond, scaleQuiesceTimeoutFromRemaining(107*time.Second), "120s Spot GPU captureBudget must allow multi-attempt retries")
		require.Equal(t, maxBudgetScaledQuiesceTimeout, scaleQuiesceTimeoutFromRemaining(150*time.Second))
		require.Equal(t, maxBudgetScaledQuiesceTimeout, scaleQuiesceTimeoutFromRemaining(300*time.Second), "large Kueue captureBudget must clamp at ceiling")

		ctxSpot, cancelSpot := context.WithTimeout(context.Background(), 107*time.Second)
		defer cancelSpot()
		gotSpot := quiesceTimeoutForContext(ctxSpot)
		require.Greater(t, gotSpot, 18*time.Second)
		require.LessOrEqual(t, gotSpot, 22*time.Second)

		ctxKueue, cancelKueue := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancelKueue()
		require.Equal(t, maxBudgetScaledQuiesceTimeout, quiesceTimeoutForContext(ctxKueue))

		ctxTight, cancelTight := context.WithTimeout(context.Background(), 13*time.Second)
		defer cancelTight()
		require.Equal(t, minBudgetScaledQuiesceTimeout, quiesceTimeoutForContext(ctxTight))
	})
}

func TestUnlockLockedQuiescePIDsParallelBoundedProbesAndFailClosed(t *testing.T) {
	require.Greater(t, quiesceDefaultAmbiguousStateProbeLimit, time.Duration(0))
	require.LessOrEqual(t, quiesceDefaultAmbiguousStateProbeLimit, 1*time.Second, "default ambiguous getState probe timeout must stay <= 1s")

	t.Run("parallel unlock and bounded ambiguous getState probes avoid serial 5s burn", func(t *testing.T) {
		dir := t.TempDir()
		unlockedLog := filepath.Join(dir, "unlocked.log")
		probedLog := filepath.Join(dir, "probed.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_state" -eq 1 ]; then
  printf '%%s\n' "$pid" >> %q
  # Simulate two wedged ambiguous PIDs whose --get-state would burn 5s+ each serially.
  sleep 5
  echo running
  exit 0
fi
if [ "$action" = "unlock" ]; then
  sleep 0.15
  printf '%%s\n' "$pid" >> %q
  exit 0
fi
exit 1
`, probedLog, unlockedLog))

		pids := []int{1001, 1002, 1003, 1004}
		locked := []bool{true, false, true, false}
		ambiguous := []bool{false, true, false, true}

		start := time.Now()
		err := unlockLockedQuiescePIDs(pids, locked, ambiguous, "", cudaCheckpointHelperBinary, logr.Discard())
		elapsed := time.Since(start)
		require.NoError(t, err)
		// Serial execution would take 0.15 + 5.0 + 0.15 + 5.0 = 10.3s.
		// Parallel execution with 500ms bounded probe must complete well under 2s.
		require.Less(t, elapsed, 2*time.Second, "parallel unlock + bounded ambiguous getState probes took %s", elapsed)

		rawUnlocked, rErr := os.ReadFile(unlockedLog)
		require.NoError(t, rErr)
		unlockedLines := strings.Fields(string(rawUnlocked))
		slices.Sort(unlockedLines)
		require.Equal(t, []string{"1001", "1003"}, unlockedLines, "all locked PIDs must still be unlocked while ambiguous probes time out")

		rawProbed, pErr := os.ReadFile(probedLog)
		require.NoError(t, pErr)
		probedLines := strings.Fields(string(rawProbed))
		slices.Sort(probedLines)
		require.Equal(t, []string{"1002", "1004"}, probedLines, "both ambiguous PIDs must be probed in parallel")
	})

	t.Run("parallel fail-closed partial unlock aggregates stuck PIDs deterministically without races", func(t *testing.T) {
		dir := t.TempDir()
		unlockedLog := filepath.Join(dir, "partial-unlocked.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_state" -eq 1 ]; then
  case "$pid" in
    2002|2003|2006) echo locked; exit 0 ;;
    *) echo running; exit 0 ;;
  esac
fi
if [ "$action" = "unlock" ]; then
  case "$pid" in
    2002|2003|2006)
      echo "simulated unlock error for pid $pid" >&2
      exit 1
      ;;
    *)
      printf '%%s\n' "$pid" >> %q
      exit 0
      ;;
  esac
fi
exit 1
`, unlockedLog))

		pids := []int{2001, 2002, 2003, 2004, 2005, 2006, 2007, 2008}
		// 2001, 2005, 2007: locked -> unlock succeeds
		// 2002: locked -> unlock fails (stuck)
		// 2003: ambiguous -> getState="locked" -> unlock fails (stuck)
		// 2004: ambiguous -> getState="running" -> skipped cleanly
		// 2006: ambiguous -> getState="locked" -> unlock fails (stuck)
		// 2008: neither locked nor ambiguous -> skipped
		locked := []bool{true, true, false, false, true, false, true, false}
		ambiguous := []bool{false, false, true, true, false, true, false, false}

		err := unlockLockedQuiescePIDs(pids, locked, ambiguous, "", cudaCheckpointHelperBinary, logr.Discard())
		require.Error(t, err)
		var partialErr *partialQuiesceUnlockError
		require.ErrorAs(t, err, &partialErr)
		require.Equal(t, []int{2002, 2003, 2006}, partialErr.pids, "stuck PIDs must be aggregated in deterministic input order")
		require.Contains(t, err.Error(), "unlock pid 2002")
		require.Contains(t, err.Error(), "unlock pid 2003")
		require.Contains(t, err.Error(), "unlock pid 2006")
		require.NotContains(t, err.Error(), "unlock pid 2001")
		require.NotContains(t, err.Error(), "unlock pid 2004")

		rawUnlocked, rErr := os.ReadFile(unlockedLog)
		require.NoError(t, rErr)
		unlockedLines := strings.Fields(string(rawUnlocked))
		slices.Sort(unlockedLines)
		require.Equal(t, []string{"2001", "2005", "2007"}, unlockedLines, "healthy locked siblings must still complete unlock when peers fail")
	})

	t.Run("hung lock with slow ambiguous getState probe recovers on outer quiesce retry", func(t *testing.T) {
		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid1 := child1.pidsByRole["pt_autograd_0"]
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		hungOnceFile := filepath.Join(dir, "pid2-hung-once")
		eventsLog := filepath.Join(dir, "hung-retry-events.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  printf 'get-state:%%s\n' "$pid" >> %q
  # Simulate wedged driver get-state that would block 5s without bounded probe timeout.
  sleep 5
  echo running
  exit 0
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ] && [ ! -f %q ]; then
    touch %q
    printf 'lock-hang:%%s\n' "$pid" >> %q
    # Hang past attemptCtx cmdBudget so pid2 is marked ambiguous.
    sleep 10
    exit 1
  fi
  printf 'lock-ok:%%s\n' "$pid" >> %q
  exit 0
fi
if [ "$action" = "unlock" ]; then
  printf 'unlock-ok:%%s\n' "$pid" >> %q
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"],
			eventsLog, pid2, hungOnceFile, hungOnceFile, eventsLog, eventsLog, eventsLog))

		t.Setenv(QuiesceTimeoutEnv, "")
		t.Setenv(QuiesceRetryMinEnv, "10")
		t.Setenv(QuiesceRetryJitterEnv, "10")
		t.Setenv(QuiesceCatchupR1Env, "10")

		// Use a 107s Spot captureBudget context; quiesce scales to ~21.4s while
		// hung attempt 1 + bounded 500ms getState probe recovers cleanly on retry.
		ctx, cancel := context.WithTimeout(context.Background(), 107*time.Second)
		defer cancel()

		start := time.Now()
		release, err := QuiesceProcessTreeForCuInterpose(ctx, []int{pid1, pid2}, "", logr.Discard())
		elapsed := time.Since(start)
		require.NoError(t, err)
		require.NotNil(t, release)
		defer release()

		// Attempt 1 hang (~2.1s) + bounded getState probe (~0.5s) + retry (~0.05s) must finish far below 5s+ serial probe burn.
		require.Less(t, elapsed, 6*time.Second, "hung lock + bounded ambiguous probe must recover quickly on retry, took %s", elapsed)
		require.Equal(t, byte('t'), readTaskKernelState(t, pid1, tid1))
		require.Equal(t, byte('t'), readTaskKernelState(t, pid2, tid2))

		rawLog, rErr := os.ReadFile(eventsLog)
		require.NoError(t, rErr)
		logStr := string(rawLog)
		require.Contains(t, logStr, fmt.Sprintf("lock-hang:%d", pid2))
		require.Contains(t, logStr, fmt.Sprintf("get-state:%d", pid2))
		require.Contains(t, logStr, fmt.Sprintf("unlock-ok:%d", pid1))
		require.Contains(t, logStr, fmt.Sprintf("lock-ok:%d", pid2))
	})

	t.Run("ambiguous locked PID is unlocked in parallel while all-rank hung lock retries cleanly", func(t *testing.T) {
		dir := t.TempDir()
		unlockedLog := filepath.Join(dir, "ambig-unlocked.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_state" -eq 1 ]; then
  if [ "$pid" = "3002" ] || [ "$pid" = "3004" ]; then
    echo locked
    exit 0
  fi
  echo running
  exit 0
fi
if [ "$action" = "unlock" ]; then
  printf '%%s\n' "$pid" >> %q
  exit 0
fi
exit 1
`, unlockedLog))

		err := unlockLockedQuiescePIDs(
			[]int{3001, 3002, 3003, 3004},
			[]bool{true, false, false, false},
			[]bool{false, true, true, true},
			"",
			cudaCheckpointHelperBinary,
			logr.Discard(),
		)
		require.NoError(t, err)
		rawUnlocked, rErr := os.ReadFile(unlockedLog)
		require.NoError(t, rErr)
		got := strings.Fields(string(rawUnlocked))
		slices.Sort(got)
		require.Equal(t, []string{"3001", "3002", "3004"}, got, "locked and ambiguous-locked PIDs must be unlocked while ambiguous-running 3003 is skipped")
	})

	t.Run("post-unlock confirm getState probe uses remaining quiesceCleanupTimeout instead of 500ms ambiguous limit", func(t *testing.T) {
		origProbeTimeout := quiesceAmbiguousStateProbeTimeout
		origCleanupTimeout := quiesceCleanupTimeout
		t.Cleanup(func() {
			quiesceAmbiguousStateProbeTimeout = origProbeTimeout
			quiesceCleanupTimeout = origCleanupTimeout
		})
		quiesceAmbiguousStateProbeTimeout = 100 * time.Millisecond
		quiesceCleanupTimeout = 2 * time.Second

		installFakeCUDAHelper(t, `
action=""
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --action) action="$2"; shift 2 ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$action" = "unlock" ]; then
  echo "CUDA_ERROR_INVALID_VALUE: process is already running" >&2
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  # Exceeds the 100ms pre-unlock ambiguous probe limit, but stays well within
  # the remaining 2s quiesceCleanupTimeout confirm budget.
  sleep 0.35
  echo running
  exit 0
fi
exit 1
`)

		ctx, cancel := context.WithTimeout(context.Background(), quiesceCleanupTimeout)
		defer cancel()
		err := unlockOneQuiescePID(ctx, 4001, "", cudaCheckpointHelperBinary, logr.Discard())
		require.NoError(t, err, "post-unlock confirm probe must use remaining quiesceCleanupTimeout rather than the 500ms ambiguous probe limit")
	})

	t.Run("terminal abort sweeps uncertain ambiguous PIDs before ptrace release and unlocks cleanly", func(t *testing.T) {
		origProbeTimeout := quiesceAmbiguousStateProbeTimeout
		origCleanupTimeout := quiesceCleanupTimeout
		t.Cleanup(func() {
			quiesceAmbiguousStateProbeTimeout = origProbeTimeout
			quiesceCleanupTimeout = origCleanupTimeout
		})
		quiesceAmbiguousStateProbeTimeout = 150 * time.Millisecond
		quiesceCleanupTimeout = 2 * time.Second

		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid
		tid2 := child2.pidsByRole["pt_autograd_0"]

		dir := t.TempDir()
		eventsLog := filepath.Join(dir, "terminal-sweep-clean.log")
		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  printf 'get-state:%%s\n' "$pid" >> %q
  # Time out the pre-unlock ambiguous probe so pid2 becomes uncertain.
  sleep 2
  echo running
  exit 0
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then
    # Hang past attemptCtx so pid2 is marked ambiguous while pid1 locks.
    sleep 10
    exit 1
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  if [ "$pid" = "%d" ]; then
    stat_state=$(awk '{sub(/^.*\) /, ""); print $1}' "/proc/%d/task/%d/stat" 2>/dev/null || echo missing)
    printf 'unlock-sweep:%%s:state=%%s\n' "$pid" "$stat_state" >> %q
  fi
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"],
			eventsLog, pid2, pid2, pid2, tid2, eventsLog))

		// Tight quiesce budget (2.3s) so attempt 1 hits lock hang (~2.1s), marks pid2
		// uncertain after 150ms probe timeout, and aborts terminally into the defer sweep.
		t.Setenv(QuiesceTimeoutEnv, "2300")
		t.Setenv(QuiesceRetryMinEnv, "10")
		t.Setenv(QuiesceRetryJitterEnv, "0")

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, "", logr.Discard())
		require.Error(t, err)
		require.Nil(t, release)

		var partialUnlockErr *partialQuiesceUnlockError
		require.False(t, errors.As(err, &partialUnlockErr), "clean terminal unlock sweep must not join partialQuiesceUnlockError, got %v", err)

		rawLog, rErr := os.ReadFile(eventsLog)
		require.NoError(t, rErr)
		logStr := string(rawLog)
		require.Contains(t, logStr, fmt.Sprintf("get-state:%d", pid2))
		require.Contains(t, logStr, fmt.Sprintf("unlock-sweep:%d:state=t", pid2),
			"terminal unlock sweep must run on uncertain PID %d while threads are still TASK_TRACED before pool.release(); log:\n%s", pid2, logStr)
	})

	t.Run("terminal abort sweep joins partialQuiesceUnlockError when uncertain ambiguous PID remains unverified", func(t *testing.T) {
		origProbeTimeout := quiesceAmbiguousStateProbeTimeout
		origCleanupTimeout := quiesceCleanupTimeout
		t.Cleanup(func() {
			quiesceAmbiguousStateProbeTimeout = origProbeTimeout
			quiesceCleanupTimeout = origCleanupTimeout
		})
		quiesceAmbiguousStateProbeTimeout = 150 * time.Millisecond
		quiesceCleanupTimeout = 300 * time.Millisecond

		child1 := startQuiesceTargetChild(t, false)
		child2 := startQuiesceTargetChild(t, false)
		pid1 := child1.cmd.Process.Pid
		pid2 := child2.cmd.Process.Pid

		installFakeCUDAHelper(t, fmt.Sprintf(`
pid=""
action=""
get_tid=0
get_state=0
while [ $# -gt 0 ]; do
  case "$1" in
    --pid) pid="$2"; shift 2 ;;
    --action) action="$2"; shift 2 ;;
    --get-restore-tid) get_tid=1; shift ;;
    --get-state) get_state=1; shift ;;
    *) shift ;;
  esac
done
if [ "$get_tid" -eq 1 ]; then
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  if [ "$pid" = "%d" ]; then echo %d; exit 0; fi
  exit 1
fi
if [ "$get_state" -eq 1 ]; then
  # Always fail/timeout so pid2 becomes uncertain and cannot be confirmed running.
  sleep 2
  exit 1
fi
if [ "$action" = "lock" ]; then
  if [ "$pid" = "%d" ]; then
    sleep 10
    exit 1
  fi
  exit 0
fi
if [ "$action" = "unlock" ]; then
  if [ "$pid" = "%d" ]; then
    echo "CUDA_ERROR_UNKNOWN: stuck during terminal sweep" >&2
    exit 1
  fi
  exit 0
fi
exit 1
`, pid1, child1.pidsByRole["restore-tid"], pid2, child2.pidsByRole["restore-tid"], pid2, pid2))

		t.Setenv(QuiesceTimeoutEnv, "2300")
		t.Setenv(QuiesceRetryMinEnv, "10")
		t.Setenv(QuiesceRetryJitterEnv, "0")

		release, err := QuiesceProcessTreeForCuInterpose(context.Background(), []int{pid1, pid2}, "", logr.Discard())
		require.Error(t, err)
		require.Nil(t, release)

		var partialUnlockErr *partialQuiesceUnlockError
		require.ErrorAs(t, err, &partialUnlockErr, "unverified uncertain PID on terminal abort must join partialQuiesceUnlockError")
		require.Equal(t, []int{pid2}, partialUnlockErr.pids)
	})
}
