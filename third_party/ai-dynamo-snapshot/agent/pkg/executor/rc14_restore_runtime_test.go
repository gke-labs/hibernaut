// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func runWorkloadMntNS2Helper() {
	shmToken := os.Getenv("HIBERNAUT_MNTNS2_SHM_TOKEN")
	holdAlias := os.Getenv("HIBERNAUT_MNTNS2_HOLD_ALIAS")

	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		fmt.Fprintf(os.Stderr, "mntns2 ms_private /: %v\n", err)
		os.Exit(2)
	}
	// Simulate CRIU replaying /dev tmpfs (which carries /dev/nvidia0 alias mountpoint
	// and hides destination-only /dev/nvidia1 until RestoreNativePaths installs it)
	// and mounting the restored workload's /dev/shm tmpfs.
	if err := os.MkdirAll("/dev/shm", 0o1777); err != nil {
		fmt.Fprintf(os.Stderr, "mntns2 mkdir /dev/shm: %v\n", err)
		os.Exit(3)
	}
	if err := unix.Mount("tmpfs", "/dev/shm", "tmpfs", 0, "size=1m,mode=1777"); err != nil {
		fmt.Fprintf(os.Stderr, "mntns2 mount /dev/shm: %v\n", err)
		os.Exit(4)
	}
	if err := os.WriteFile("/dev/shm/workload-live-shm", []byte(shmToken), 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "mntns2 write /dev/shm token: %v\n", err)
		os.Exit(5)
	}

	var heldFile *os.File
	if holdAlias != "" {
		f, err := os.Open(holdAlias)
		if err != nil {
			fmt.Fprintf(os.Stderr, "mntns2 open held alias %s: %v\n", holdAlias, err)
			os.Exit(6)
		}
		heldFile = f
	}
	defer func() {
		if heldFile != nil {
			_ = heldFile.Close()
		}
	}()

	fmt.Println("READY")
	for {
		time.Sleep(time.Second)
	}
}

func TestRC14ExecuteRestoreStagingGPUMountsDetachAndPlaceholderSync(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_WORKLOAD_HELPER") == "1" {
		runWorkloadMntNS2Helper()
		return
	}

	if os.Getenv("HIBERNAUT_TEST_SANDBOX_CHILD") == "1" {
		holdOpenAlias := os.Getenv("HIBERNAUT_TEST_HOLD_ALIAS") == "1"

		if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
			t.Fatalf("make / private: %v", err)
		}
		if err := unix.Mount("proc", "/proc", "proc", 0, ""); err != nil {
			t.Fatalf("mount child /proc: %v", err)
		}

		// Bind-mount host /dev/null onto a temp file BEFORE isolating /dev or unsharing
		// child mount namespaces so every child mntns inherits a local char-device mountpoint.
		savedDevNull := filepath.Join(t.TempDir(), "saved-devnull")
		if err := os.WriteFile(savedDevNull, nil, 0o666); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount("/dev/null", savedDevNull, "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind saved-devnull: %v", err)
		}
		t.Cleanup(func() { _ = unix.Unmount(savedDevNull, unix.MNT_DETACH) })
		devNullPinPath := savedDevNull

		// Isolate AgentMntNS /dev so neither /dev/nvidia0 nor /dev/nvidia1 exists in AgentMntNS!
		if err := unix.Mount("tmpfs", "/dev", "tmpfs", 0, "size=1m,mode=0755"); err != nil {
			t.Fatalf("mount agent /dev tmpfs: %v", err)
		}
		if err := os.WriteFile("/dev/null", nil, 0o666); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount(devNullPinPath, "/dev/null", "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind /dev/null in agent /dev: %v", err)
		}
		if err := os.MkdirAll("/dev/shm", 0o1777); err != nil {
			t.Fatal(err)
		}

		// Create PlaceholderMntNS (MntNS_0): has /dev/null and a stale /dev/shm,
		// and deliberately lacks /dev/nvidia1 until RestoreNativePathsInMountNS syncs it!
		type nsSetupResult struct {
			placeholderNS *os.File
			stagingNS     *os.File
			err           error
		}
		resCh := make(chan nsSetupResult, 1)
		go func() {
			runtime.LockOSThread()
			if err := unix.Unshare(unix.CLONE_FS | unix.CLONE_NEWNS); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("unshare placeholder mntns: %w", err)}
				return
			}
			if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("ms_private placeholder /: %w", err)}
				return
			}
			if err := unix.Mount("tmpfs", "/dev", "tmpfs", 0, "size=1m,mode=0755"); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("mount placeholder /dev: %w", err)}
				return
			}
			if err := os.WriteFile("/dev/null", nil, 0o666); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("touch placeholder /dev/null: %w", err)}
				return
			}
			if err := unix.Mount(devNullPinPath, "/dev/null", "", unix.MS_BIND, ""); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("bind placeholder /dev/null: %w", err)}
				return
			}
			if err := os.MkdirAll("/dev/shm", 0o1777); err != nil {
				resCh <- nsSetupResult{err: err}
				return
			}
			if err := unix.Mount("tmpfs", "/dev/shm", "tmpfs", 0, "size=1m,mode=1777"); err != nil {
				resCh <- nsSetupResult{err: fmt.Errorf("mount placeholder /dev/shm: %w", err)}
				return
			}
			if err := os.WriteFile("/dev/shm/placeholder-stale", []byte("stale"), 0o600); err != nil {
				resCh <- nsSetupResult{err: err}
				return
			}
			pNS, err := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/mnt", unix.Gettid()))
			if err != nil {
				resCh <- nsSetupResult{err: err}
				return
			}

			// Clone StagingMntNS (MntNS_1) from PlaceholderMntNS and install destination /dev/nvidia1 char device.
			if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
				_ = pNS.Close()
				resCh <- nsSetupResult{err: fmt.Errorf("unshare staging mntns: %w", err)}
				return
			}
			if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
				_ = pNS.Close()
				resCh <- nsSetupResult{err: fmt.Errorf("ms_private staging /: %w", err)}
				return
			}
			if err := os.WriteFile("/dev/nvidia1", nil, 0o600); err != nil {
				_ = pNS.Close()
				resCh <- nsSetupResult{err: err}
				return
			}
			if err := unix.Mount(devNullPinPath, "/dev/nvidia1", "", unix.MS_BIND, ""); err != nil {
				_ = pNS.Close()
				resCh <- nsSetupResult{err: fmt.Errorf("bind staging /dev/nvidia1: %w", err)}
				return
			}
			sNS, err := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/mnt", unix.Gettid()))
			if err != nil {
				_ = pNS.Close()
				resCh <- nsSetupResult{err: err}
				return
			}
			resCh <- nsSetupResult{placeholderNS: pNS, stagingNS: sNS}
		}()
		setup := <-resCh
		if setup.err != nil {
			if errors.Is(setup.err, unix.ENOSYS) || errors.Is(setup.err, unix.EPERM) {
				t.Skipf("mount namespace setup unsupported: %v", setup.err)
			}
			t.Fatalf("ns setup failed: %v", setup.err)
		}
		placeholderMntNS := setup.placeholderNS
		stagingMntNS := setup.stagingNS
		defer placeholderMntNS.Close()
		defer stagingMntNS.Close()

		// Confirm AgentMntNS has neither /dev/nvidia0 nor /dev/nvidia1, and PlaceholderMntNS lacks /dev/nvidia1.
		if _, err := os.Lstat("/dev/nvidia1"); !os.IsNotExist(err) {
			t.Fatalf("expected /dev/nvidia1 absent in AgentMntNS, got %v", err)
		}

		// Set up minimal bundleDir and fake libcuda.so.1 for captureTrustedRestoreHelperMounts.
		bundleDir := t.TempDir()
		for _, sub := range []string{"libc", nsmount.BundleLibDir, "criu-plugins"} {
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
		helperPath := filepath.Join(bundleDir, "cuda-checkpoint-helper")
		if err := os.WriteFile(helperPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		fakeLibCUDA := filepath.Join(t.TempDir(), "libcuda.so.1")
		if err := os.WriteFile(fakeLibCUDA, []byte("fake-libcuda"), 0o644); err != nil {
			t.Fatal(err)
		}
		pair, err := statRegularDevIno(fakeLibCUDA)
		if err != nil {
			t.Fatal(err)
		}
		expectedDevIno := formatDevIno(pair)

		origHostLibCUDAPath := hostLibCUDAPath
		origAgentDriverLibCUDAPath := agentDriverLibCUDAPath
		origVerifyTrusted := verifyTrustedHelperMountsFunc
		origPrepareProcSys := prepareProcSysReadWriteFunc
		origRemoveSentinel := removeControlSentinelFunc
		origRemoveKdat := removeKdatCacheFunc
		origExecCRIUWithOpts := executeCRIURestoreWithOptionsFunc
		origResolveHostPIDs := resolveHostPIDsForCUDAFunc
		origQuiesceHost := quiesceHostCUDAProcessTreeFunc
		origRestoreHost := restoreAndUnlockHostCUDAFunc
		defer func() {
			hostLibCUDAPath = origHostLibCUDAPath
			agentDriverLibCUDAPath = origAgentDriverLibCUDAPath
			verifyTrustedHelperMountsFunc = origVerifyTrusted
			prepareProcSysReadWriteFunc = origPrepareProcSys
			removeControlSentinelFunc = origRemoveSentinel
			removeKdatCacheFunc = origRemoveKdat
			executeCRIURestoreWithOptionsFunc = origExecCRIUWithOpts
			resolveHostPIDsForCUDAFunc = origResolveHostPIDs
			quiesceHostCUDAProcessTreeFunc = origQuiesceHost
			restoreAndUnlockHostCUDAFunc = origRestoreHost
		}()

		hostLibCUDAPath = fakeLibCUDA
		agentDriverLibCUDAPath = fakeLibCUDA
		verifyTrustedHelperMountsFunc = func(map[string]devInoPair) error { return nil }
		prepareProcSysReadWriteFunc = func() (func() error, error) { return func() error { return nil }, nil }
		removeControlSentinelFunc = func(string, string) error { return nil }
		removeKdatCacheFunc = func(string) error { return nil }

		var workloadCmd *exec.Cmd
		defer func() {
			if workloadCmd != nil && workloadCmd.Process != nil {
				_ = workloadCmd.Process.Kill()
				_ = workloadCmd.Wait()
			}
		}()

		sawCRIURestoreWithStaging := false
		executeCRIURestoreWithOptionsFunc = func(
			_ *criurpc.CriuOpts,
			_ *types.CheckpointManifest,
			_ string,
			_ string,
			preRestore func() error,
			execOpts criu.ExecuteRestoreOptions,
			_ logr.Logger,
		) (int32, func() error, time.Duration, time.Duration, error) {
			if execOpts.StagingMntNS != stagingMntNS {
				return 0, nil, 0, 0, fmt.Errorf("ExecuteRestoreOptions.StagingMntNS = %v, want %v", execOpts.StagingMntNS, stagingMntNS)
			}
			sawCRIURestoreWithStaging = true
			if preRestore != nil {
				if err := preRestore(); err != nil {
					return 0, nil, 0, 0, err
				}
			}

			// Enter StagingMntNS (just like CRIU HIBERNAUT_RESTORE_MNTNS_FD), verify /dev/nvidia0
			// alias was prepared as a character device, and spawn restored workload in MntNS_2.
			var spawnedPID int
			spawnErr := runInMountNamespace(execOpts.StagingMntNS, func() error {
				info, stErr := os.Stat("/dev/nvidia0")
				if stErr != nil {
					return fmt.Errorf("stat /dev/nvidia0 alias in StagingMntNS: %w", stErr)
				}
				if info.Mode()&os.ModeCharDevice == 0 {
					return fmt.Errorf("/dev/nvidia0 in StagingMntNS is not a char device: %v", info.Mode())
				}

				cmd := exec.Command(os.Args[0], "-test.run=^TestRC14ExecuteRestoreStagingGPUMountsDetachAndPlaceholderSync$")
				holdEnv := ""
				if holdOpenAlias {
					holdEnv = "/dev/nvidia0"
				}
				cmd.Env = append(os.Environ(),
					"HIBERNAUT_TEST_WORKLOAD_HELPER=1",
					"HIBERNAUT_MNTNS2_SHM_TOKEN=live-shm-from-mntns2",
					"HIBERNAUT_MNTNS2_HOLD_ALIAS="+holdEnv,
				)
				cmd.SysProcAttr = &syscall.SysProcAttr{
					Cloneflags: syscall.CLONE_NEWNS | syscall.CLONE_NEWPID,
				}
				stdout, pErr := cmd.StdoutPipe()
				if pErr != nil {
					return pErr
				}
				var stderr strings.Builder
				cmd.Stderr = &stderr
				if sErr := cmd.Start(); sErr != nil {
					return sErr
				}
				workloadCmd = cmd
				sc := bufio.NewScanner(stdout)
				if !sc.Scan() || strings.TrimSpace(sc.Text()) != "READY" {
					return fmt.Errorf("workload MntNS_2 helper failed to become READY (stderr=%s)", stderr.String())
				}
				spawnedPID = cmd.Process.Pid
				return nil
			})
			if spawnErr != nil {
				return 0, nil, 0, 0, spawnErr
			}
			return int32(spawnedPID), func() error { return nil }, time.Millisecond, time.Millisecond, nil
		}

		resolveHostPIDsForCUDAFunc = func(_ string, _ string, pids []int) ([]int, error) {
			return pids, nil
		}
		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			return func() {}, nil
		}
		restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
			return cuda.RestorePhaseTimings{}, nil
		}

		cgBase, targetLeaf, _ := setupTestHostLeafCgroup(t, "restore-gpu-sync")
		ckptDir := t.TempDir()
		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        1,
			TargetRoot:            t.TempDir(),
			CgroupRoot:            targetLeaf,
			CUDADeviceMap:         "GPU-A=GPU-B",
			GPUMountAliases:       map[string]string{"/dev/nvidia0": "/dev/nvidia1"},
			ExpectedLibCUDADevIno: expectedDevIno,
		}
		ipcCmd := &exec.Cmd{}
		closeChildFDs, finishIPC, err := attachHostCUDARestoreIPC(context.Background(), testr.New(t), ipcCmd, RestoreRequest{}, snap, ckptDir)
		if err != nil {
			t.Fatalf("attachHostCUDARestoreIPC: %v", err)
		}
		notifyDup, err := unix.Dup(int(ipcCmd.ExtraFiles[0].Fd()))
		if err != nil {
			finishIPC()
			t.Fatal(err)
		}
		ackDup, err := unix.Dup(int(ipcCmd.ExtraFiles[1].Fd()))
		if err != nil {
			_ = unix.Close(notifyDup)
			finishIPC()
			t.Fatal(err)
		}
		closeChildFDs()
		notifyFile := os.NewFile(uintptr(notifyDup), "notify")
		ackFile := os.NewFile(uintptr(ackDup), "ack")
		ipcClient := NewHostCUDARestoreClient(notifyFile, ackFile)

		manifest := types.NewCheckpointManifest(
			"restore-test-uid",
			"main",
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/", "/dev/nvidia0": "/dev/nvidia0"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		manifest.CUDA = types.CUDAManifest{
			PIDs:           []int{1},
			SourceGPUUUIDs: []string{"GPU-A"},
			DevicePaths:    map[string]string{"GPU-A": "/dev/nvidia0"},
		}

		_, restoredPID, cleanupErr, execErr := executeRestore(
			context.Background(),
			&criurpc.CriuOpts{},
			manifest,
			RestoreOptions{
				StagingMntNS:          stagingMntNS,
				PlaceholderMntNS:      placeholderMntNS,
				CheckpointPath:        ckptDir,
				BundleDir:             bundleDir,
				CUDADeviceMap:         "GPU-A=GPU-B",
				GPUMountAliases:       map[string]string{"/dev/nvidia0": "/dev/nvidia1"},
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

		if execErr != nil {
			if strings.Contains(execErr.Error(), "clone GPU mount") && (strings.Contains(execErr.Error(), "operation not permitted") || strings.Contains(execErr.Error(), "function not implemented")) {
				t.Skipf("open_tree(OPEN_TREE_CLONE) unavailable in unprivileged userns: %v", execErr)
			}
			t.Fatalf("executeRestore failed: %v (cleanupErr=%v)", execErr, cleanupErr)
		}
		if !sawCRIURestoreWithStaging {
			t.Fatal("executeCRIURestoreWithOptionsFunc was not invoked with StagingMntNS")
		}

		// 1. Verify MntNS_2 state via /proc/<restoredPID>/root:
		mntns2Root := fmt.Sprintf("/proc/%d/root", restoredPID)
		nv1Info, err := os.Stat(filepath.Join(mntns2Root, "dev/nvidia1"))
		if err != nil || nv1Info.Mode()&os.ModeCharDevice == 0 {
			t.Fatalf("expected /dev/nvidia1 char device in MntNS_2, got info=%v err=%v", nv1Info, err)
		}
		_, nv0Err := os.Lstat(filepath.Join(mntns2Root, "dev/nvidia0"))
		if !holdOpenAlias {
			if !os.IsNotExist(nv0Err) {
				t.Fatalf("expected unused temporary alias /dev/nvidia0 detached and removed in MntNS_2, got err=%v", nv0Err)
			}
			if err := runInMountNamespace(stagingMntNS, func() error {
				if _, stErr := os.Lstat("/dev/nvidia0"); !os.IsNotExist(stErr) {
					return fmt.Errorf("expected /dev/nvidia0 detached and removed in StagingMntNS, got %v", stErr)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		} else {
			if nv0Err != nil {
				t.Fatalf("expected fd-referenced /dev/nvidia0 retained in MntNS_2 while fd is open, got %v", nv0Err)
			}
		}

		// 2. Verify PlaceholderMntNS (MntNS_0) state:
		//    - /dev/shm/workload-live-shm is visible with "live-shm-from-mntns2"
		//    - /dev/shm/placeholder-stale is no longer visible
		//    - /dev/nvidia1 was installed as a character device inside MntNS_0!
		if err := runInMountNamespace(placeholderMntNS, func() error {
			shmBytes, rErr := os.ReadFile("/dev/shm/workload-live-shm")
			if rErr != nil {
				return fmt.Errorf("read /dev/shm/workload-live-shm in PlaceholderMntNS: %w", rErr)
			}
			if string(shmBytes) != "live-shm-from-mntns2" {
				return fmt.Errorf("/dev/shm token = %q, want live-shm-from-mntns2", string(shmBytes))
			}
			if _, stErr := os.Stat("/dev/shm/placeholder-stale"); !os.IsNotExist(stErr) {
				return fmt.Errorf("stale placeholder /dev/shm file still visible: %v", stErr)
			}
			pNv1, nErr := os.Stat("/dev/nvidia1")
			if nErr != nil || pNv1.Mode()&os.ModeCharDevice == 0 {
				return fmt.Errorf("expected /dev/nvidia1 char device synchronized into PlaceholderMntNS, got info=%v err=%v", pNv1, nErr)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return
	}

	for _, tc := range []struct {
		name     string
		holdOpen string
	}{
		{name: "detaches_unused_alias_and_syncs_placeholder_mntns", holdOpen: "0"},
		{name: "retains_fd_referenced_alias_and_syncs_placeholder_mntns", holdOpen: "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := exec.Command(os.Args[0], "-test.run=^TestRC14ExecuteRestoreStagingGPUMountsDetachAndPlaceholderSync$", "-test.v")
			child.Env = append(os.Environ(),
				"HIBERNAUT_TEST_SANDBOX_CHILD=1",
				"HIBERNAUT_TEST_HOLD_ALIAS="+tc.holdOpen,
			)
			child.SysProcAttr = &syscall.SysProcAttr{
				Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID,
				UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
				GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
			}
			out, err := child.CombinedOutput()
			if errors.Is(err, syscall.EPERM) || (strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec")) {
				t.Skipf("unprivileged namespaces unavailable: %v (%s)", err, out)
			}
			if err != nil {
				t.Fatalf("sandbox child (%s) failed: %v\n%s", tc.name, err, out)
			}
		})
	}
}

func TestINDRC145LegacyExtMntTmpSelfBindsOnlyInStagingMntNS(t *testing.T) {
	if os.Geteuid() != 0 && os.Getenv("HIBERNAUT_TEST_LEGACY_TMP_CHILD") != "1" {
		child := exec.Command(os.Args[0], "-test.run=^TestINDRC145LegacyExtMntTmpSelfBindsOnlyInStagingMntNS$", "-test.v")
		child.Env = append(os.Environ(), "HIBERNAUT_TEST_LEGACY_TMP_CHILD=1")
		child.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		out, err := child.CombinedOutput()
		if errors.Is(err, syscall.EPERM) || (strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec")) {
			t.Skipf("unprivileged namespaces unavailable: %v (%s)", err, out)
		}
		if err != nil {
			t.Fatalf("legacy /tmp child failed: %v\n%s", err, out)
		}
		return
	}

	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatalf("make / private: %v", err)
	}

	// Build a private container rootfs tmpfs where /tmp is a plain directory (NOT a mount root).
	ctrRoot := t.TempDir()
	if err := unix.Mount("tmpfs", ctrRoot, "tmpfs", 0, "size=8m,mode=0755"); err != nil {
		t.Fatalf("mount ctrRoot tmpfs: %v", err)
	}
	defer unix.Unmount(ctrRoot, unix.MNT_DETACH)
	if err := os.MkdirAll(filepath.Join(ctrRoot, "tmp"), 0o1777); err != nil {
		t.Fatal(err)
	}

	// Create PlaceholderMntNS (MntNS_0) and StagingMntNS (MntNS_1) sharing ctrRoot view.
	type nsPair struct {
		placeholder *os.File
		staging     *os.File
		err         error
	}
	ch := make(chan nsPair, 1)
	go func() {
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_FS | unix.CLONE_NEWNS); err != nil {
			ch <- nsPair{err: err}
			return
		}
		if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
			ch <- nsPair{err: err}
			return
		}
		pNS, err := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/mnt", unix.Gettid()))
		if err != nil {
			ch <- nsPair{err: err}
			return
		}
		if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
			_ = pNS.Close()
			ch <- nsPair{err: err}
			return
		}
		if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
			_ = pNS.Close()
			ch <- nsPair{err: err}
			return
		}
		sNS, err := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/mnt", unix.Gettid()))
		if err != nil {
			_ = pNS.Close()
			ch <- nsPair{err: err}
			return
		}
		ch <- nsPair{placeholder: pNS, staging: sNS}
	}()
	pair := <-ch
	if pair.err != nil {
		t.Fatalf("setup mntns pair: %v", pair.err)
	}
	defer pair.placeholder.Close()
	defer pair.staging.Close()

	origRootDir := nsRestoreRootDir
	origVerifyTrusted := verifyTrustedHelperMountsFunc
	origUnmountShm := unmountDevShmBeforeRestoreFunc
	origProcSys := prepareProcSysReadWriteFunc
	origRmSentinel := removeControlSentinelFunc
	origRmKdat := removeKdatCacheFunc
	origExecCRIU := executeCRIURestoreWithOptionsFunc
	defer func() {
		nsRestoreRootDir = origRootDir
		verifyTrustedHelperMountsFunc = origVerifyTrusted
		unmountDevShmBeforeRestoreFunc = origUnmountShm
		prepareProcSysReadWriteFunc = origProcSys
		removeControlSentinelFunc = origRmSentinel
		removeKdatCacheFunc = origRmKdat
		executeCRIURestoreWithOptionsFunc = origExecCRIU
	}()

	nsRestoreRootDir = ctrRoot
	verifyTrustedHelperMountsFunc = func(map[string]devInoPair) error { return nil }
	unmountDevShmBeforeRestoreFunc = func() error { return nil }
	prepareProcSysReadWriteFunc = func() (func() error, error) { return func() error { return nil }, nil }
	removeControlSentinelFunc = func(string, string) error { return nil }
	removeKdatCacheFunc = func(string) error { return nil }

	bundleDir := t.TempDir()
	for _, sub := range []string{"libc", nsmount.BundleLibDir, "criu-plugins"} {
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

	sawStagingTmpLocked := false
	executeCRIURestoreWithOptionsFunc = func(
		_ *criurpc.CriuOpts,
		_ *types.CheckpointManifest,
		_ string,
		_ string,
		_ func() error,
		execOpts criu.ExecuteRestoreOptions,
		_ logr.Logger,
	) (int32, func() error, time.Duration, time.Duration, error) {
		// Inside StagingMntNS at CRIU restore time, /tmp MUST be an active mount root!
		if err := runInMountNamespace(execOpts.StagingMntNS, func() error {
			return verifyMountRootInRoot(ctrRoot, "tmp", false)
		}); err != nil {
			return 0, nil, 0, 0, fmt.Errorf("expected /tmp self-bound in StagingMntNS before CRIU: %w", err)
		}
		sawStagingTmpLocked = true
		return 1, func() error { return nil }, time.Millisecond, time.Millisecond, nil
	}

	manifest := types.NewCheckpointManifest(
		"coldrestart-upgrade-uid",
		"main",
		types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/", "/tmp": "/tmp"}},
		types.SourcePodManifest{},
		types.OverlayManifest{},
		types.HostManifest{},
	)
	if _, _, _, err := executeRestore(
		context.Background(),
		&criurpc.CriuOpts{},
		manifest,
		RestoreOptions{
			StagingMntNS:     pair.staging,
			PlaceholderMntNS: pair.placeholder,
			CheckpointPath:   t.TempDir(),
			BundleDir:        bundleDir,
		},
		"",
		testr.New(t),
	); err != nil {
		t.Fatalf("executeRestore with legacy extMnt[/tmp]: %v", err)
	}
	if !sawStagingTmpLocked {
		t.Fatal("executeCRIURestoreWithOptionsFunc did not run")
	}

	// PlaceholderMntNS MUST NOT have self-bound /tmp (0 EXDEV across /tmp -> /)!
	if err := runInMountNamespace(pair.placeholder, func() error {
		if mrErr := verifyMountRootInRoot(ctrRoot, "tmp", false); mrErr == nil {
			return errors.New("PlaceholderMntNS /tmp unexpectedly became a mount root")
		}
		srcFile := filepath.Join(ctrRoot, "tmp", "probe.txt")
		dstFile := filepath.Join(ctrRoot, "probe-moved.txt")
		if wErr := os.WriteFile(srcFile, []byte("ok"), 0o600); wErr != nil {
			return wErr
		}
		if rnErr := os.Rename(srcFile, dstFile); rnErr != nil {
			return fmt.Errorf("cross-/tmp rename in PlaceholderMntNS failed with %w", rnErr)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRC14SEC2SyncPlaceholderDevShmReturnsImmediatelyOnSetnsError(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_MOUNTNS_USERNS") == "1" {
		if err := os.Chdir("/"); err != nil {
			t.Fatalf("chdir /: %v", err)
		}
		// Inside CLONE_NEWUSER|CLONE_NEWNS (ContainerID=0), create two distinct mount
		// namespaces:
		//   1. callerMntNS with a poisoned /dev/shm/caller-secret.txt tmpfs
		//   2. placeholderMntNS with a clean /dev/shm tmpfs
		// When Setns(restoredMntNS) fails, syncPlaceholderDevShm MUST return immediately
		// without falling through to OpenTree("/dev/shm") + MoveMount into placeholderMntNS.
		if err := unix.Mount("tmpfs", "/dev/shm", "tmpfs", 0, "size=4m,mode=1777"); err != nil {
			t.Fatalf("mount caller /dev/shm tmpfs: %v", err)
		}
		if err := os.WriteFile("/dev/shm/caller-secret.txt", []byte("poison"), 0o600); err != nil {
			t.Fatal(err)
		}

		placeholderReady := make(chan *os.File, 1)
		checkReq := make(chan struct{})
		checkRes := make(chan error, 1)
		go func() {
			runtime.LockOSThread()
			if err := unix.Unshare(unix.CLONE_NEWNS); err != nil {
				placeholderReady <- nil
				checkRes <- fmt.Errorf("unshare placeholder mntns: %w", err)
				return
			}
			if err := unix.Mount("tmpfs", "/dev/shm", "tmpfs", 0, "size=4m,mode=1777"); err != nil {
				placeholderReady <- nil
				checkRes <- fmt.Errorf("mount placeholder /dev/shm: %w", err)
				return
			}
			nsFile, oErr := os.Open(fmt.Sprintf("/proc/self/task/%d/ns/mnt", unix.Gettid()))
			if oErr != nil {
				placeholderReady <- nil
				checkRes <- oErr
				return
			}
			placeholderReady <- nsFile
			<-checkReq
			if _, stErr := os.Stat("/dev/shm/caller-secret.txt"); stErr == nil {
				checkRes <- errors.New("caller /dev/shm was move-mounted into placeholderMntNS after failed Setns(restoredMntNS)")
				return
			}
			checkRes <- nil
		}()

		placeholderNS := <-placeholderReady
		if placeholderNS == nil {
			t.Fatal(<-checkRes)
		}
		defer placeholderNS.Close()

		fakeProc := t.TempDir()
		const fakePID = 888
		nsDir := filepath.Join(fakeProc, "888", "ns")
		if err := os.MkdirAll(nsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(nsDir, "mnt"), []byte("not-a-namespace-fd"), 0o600); err != nil {
			t.Fatal(err)
		}

		err := syncPlaceholderDevShm(fakeProc, fakePID, placeholderNS)
		if err == nil || !strings.Contains(err.Error(), "setns restored mntns") {
			close(checkReq)
			t.Fatalf("syncPlaceholderDevShm error = %v, want setns restored mntns error", err)
		}
		// Give a runaway post-error goroutine (if return were omitted) time to run OpenTree + MoveMount.
		time.Sleep(50 * time.Millisecond)
		close(checkReq)
		if leakErr := <-checkRes; leakErr != nil {
			t.Fatal(leakErr)
		}
		fmt.Println("MOUNTNS_USERNS_VERIFIED=1")
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestRC14SEC2SyncPlaceholderDevShmReturnsImmediatelyOnSetnsError$", "-test.v")
	cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_MOUNTNS_USERNS=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	out, err := cmd.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") {
		t.Skipf("unprivileged user+mount ns unavailable: %v (%s)", err, out)
	}
	if err != nil {
		t.Fatalf("userns child failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "MOUNTNS_USERNS_VERIFIED=1") {
		t.Fatalf("userns child exited 0 without verification marker:\n%s", out)
	}
}

func TestINDRC1410aResumeStoppedProcessTreeReadsHostCgroupFDViaOpenat2(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})
	pid := cmd.Process.Pid
	if err := unix.Kill(pid, unix.SIGSTOP); err != nil {
		t.Fatal(err)
	}

	procState := func(target int) byte {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", target))
		if err != nil {
			return 0
		}
		idx := strings.LastIndexByte(string(raw), ')')
		if idx < 0 || idx+2 >= len(raw) {
			return 0
		}
		rest := strings.TrimSpace(string(raw[idx+1:]))
		if rest == "" {
			return 0
		}
		return rest[0]
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && procState(pid) != 'T' {
		time.Sleep(5 * time.Millisecond)
	}
	if procState(pid) != 'T' {
		t.Fatalf("expected stopped pid %d in state T, got %c", pid, procState(pid))
	}

	cgBase := t.TempDir()
	cgRel := "/kubepods.slice/kubepods-pod123.slice/cri-containerd-app.scope"
	leafDir := filepath.Join(cgBase, cgRel)
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), fmt.Appendf(nil, "%d\n", pid), 0o644); err != nil {
		t.Fatal(err)
	}
	hostCgFile, err := os.Open(cgBase)
	if err != nil {
		t.Fatal(err)
	}
	defer hostCgFile.Close()

	// Symlinked cgroup path under hostCgFile must be rejected by RESOLVE_NO_SYMLINKS.
	outsideDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(outsideDir, "cgroup.procs"), fmt.Appendf(nil, "%d\n", pid), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(cgBase, "sym-escape")); err != nil {
		t.Fatal(err)
	}
	if _, symErr := readCgroupProcsBeneathFD(hostCgFile, "/sym-escape"); !errors.Is(symErr, unix.ELOOP) && !errors.Is(symErr, unix.EXDEV) {
		t.Fatalf("readCgroupProcsBeneathFD symlink escape = %v, want ELOOP/EXDEV", symErr)
	}

	// Pass empty cgroupRoot dir string and restoredPID=1 so ONLY hostCgFile + cgRel wakes pid!
	resumeStoppedProcessTreeWithHostCgroup("/nonexistent-proc", "", hostCgFile, cgRel, 1, nil, logr.Discard())

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && procState(pid) == 'T' {
		time.Sleep(5 * time.Millisecond)
	}
	if procState(pid) == 'T' {
		t.Fatalf("pid %d remained in T state; HostCgroup FD cgroup.procs was not read", pid)
	}
}
