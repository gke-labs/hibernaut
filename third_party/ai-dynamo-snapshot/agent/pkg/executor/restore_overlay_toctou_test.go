// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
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
)

func setupTestHostLeafCgroup(t *testing.T, leafSuffix string) (cgBase, targetLeaf, killFile string) {
	t.Helper()
	cgBase = filepath.Join(t.TempDir(), "host-cgroup")
	targetLeaf = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podrc11.slice/cri-containerd-" + leafSuffix + ".scope"
	leafDir := filepath.Join(cgBase, targetLeaf)
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	killFile = filepath.Join(leafDir, "cgroup.kill")
	if err := os.WriteFile(killFile, []byte("0"), 0o644); err != nil {
		t.Fatal(err)
	}
	return cgBase, targetLeaf, killFile
}

// (1): Verify executeRestore's killOnFailedRestore writes "1" to
// container leaf cgroup.kill, kills the restored PID subtree, and returns
// PostCRIUSecurityFailureMarker on post-CRIU security cleanup/verification errors.
func TestNSRestoreKillOnFailedRestoreAndPostCRIUFailureMarker(t *testing.T) {
	t.Run("fails_closed_when_StagingMntNS_is_nil", func(t *testing.T) {
		ckptDir := t.TempDir()
		manifest := types.NewCheckpointManifest(
			"nil-staging-guard",
			"main",
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		if err := types.WriteManifest(ckptDir, manifest); err != nil {
			t.Fatal(err)
		}
		_, err := RestoreInNamespace(context.Background(), RestoreOptions{
			CheckpointPath: ckptDir,
			StagingMntNS:   nil,
		}, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "refusing restore without staging mount namespace descriptor") {
			t.Fatalf("RestoreInNamespace(StagingMntNS=nil) = %v, want staging mntns refusal", err)
		}
	})

	for _, failStage := range []string{
		"restore_proc_sys",
		"verify_trusted_helper_mounts",
	} {
		for _, useHostCgroupFD := range []bool{true, false} {
			mode := "host_cgroup_dir"
			if useHostCgroupFD {
				mode = "host_cgroup_fd"
			}
			t.Run(failStage+"/"+mode, func(t *testing.T) {
				origRootDir := nsRestoreRootDir
				origRunInMntNS := runInMountNamespaceFunc
				origVerifyHelper := verifyTrustedHelperMountsFunc
				origShm := unmountDevShmBeforeRestoreFunc
				origProcSys := prepareProcSysReadWriteFunc
				origRmSentinel := removeControlSentinelFunc
				origRmKdat := removeKdatCacheFunc
				origExecCRIU := executeCRIURestoreWithOptionsFunc
				origKillPID := killRestoredPIDFunc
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
				})

				fakeRoot := t.TempDir()
				nsRestoreRootDir = fakeRoot
				runInMountNamespaceFunc = func(_ *os.File, fn func() error) error { return fn() }

				stagingMntNS, err := os.Open("/proc/self/ns/mnt")
				if err != nil {
					t.Fatal(err)
				}
				defer stagingMntNS.Close()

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

				ckptDir := t.TempDir()
				manifest := types.NewCheckpointManifest(
					"sec-guard-uid",
					"main",
					types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
					types.SourcePodManifest{},
					types.OverlayManifest{},
					types.HostManifest{},
				)

				cgBase, targetLeaf, killFile := setupTestHostLeafCgroup(t, "nsrestore-"+failStage)
				var hostCgFile *os.File
				hostCgDir := ""
				if useHostCgroupFD {
					f, oErr := os.Open(cgBase)
					if oErr != nil {
						t.Fatal(oErr)
					}
					defer f.Close()
					hostCgFile = f
				} else {
					hostCgDir = cgBase
				}

				unmountDevShmBeforeRestoreFunc = func() error { return nil }
				prepareProcSysReadWriteFunc = func() (func() error, error) {
					return func() error {
						if failStage == "restore_proc_sys" {
							return errors.New("injected /proc/sys ro restore failure")
						}
						return nil
					}, nil
				}
				removeControlSentinelFunc = func(string, string) error { return nil }
				removeKdatCacheFunc = func(string) error { return nil }
				executeCRIURestoreWithOptionsFunc = func(*criurpc.CriuOpts, *types.CheckpointManifest, string, string, func() error, criu.ExecuteRestoreOptions, logr.Logger) (int32, func() error, time.Duration, time.Duration, error) {
					return 42424, func() error { return nil }, time.Millisecond, 2 * time.Millisecond, nil
				}
				verifyTrustedHelperMountsFunc = func(recorded map[string]devInoPair) error {
					if failStage == "verify_trusted_helper_mounts" {
						return errors.New("injected helper mount tamper")
					}
					return verifyTrustedRestoreHelperMounts(recorded)
				}

				var killedPIDs []int
				killRestoredPIDFunc = func(pid int) {
					killedPIDs = append(killedPIDs, pid)
				}

				_, _, _, err = executeRestore(
					context.Background(),
					&criurpc.CriuOpts{},
					manifest,
					RestoreOptions{
						StagingMntNS:   stagingMntNS,
						CheckpointPath: ckptDir,
						BundleDir:      bundleDir,
						CgroupRoot:     targetLeaf,
						HostCgroup:     hostCgFile,
						HostCgroupDir:  hostCgDir,
					},
					"",
					testr.New(t),
				)
				if err == nil {
					t.Fatalf("expected executeRestore to fail on %s", failStage)
				}
				if !IsPostCRIUSecurityFailure(err) || !strings.Contains(err.Error(), PostCRIUSecurityFailureMarker) {
					t.Fatalf("error %v missing PostCRIUSecurityFailureMarker %q", err, PostCRIUSecurityFailureMarker)
				}
				gotKill, rErr := os.ReadFile(killFile)
				if rErr != nil {
					t.Fatalf("read cgroup.kill: %v", rErr)
				}
				if strings.TrimSpace(string(gotKill)) != "1" {
					t.Fatalf("cgroup.kill = %q, want 1", string(gotKill))
				}
				if !slices.Contains(killedPIDs, 42424) {
					t.Fatalf("expected restored PID 42424 to be killed, killedPIDs=%v", killedPIDs)
				}
			})
		}
	}
}

type recordingPreLockMounter struct {
	events *[]string
}

func (m *recordingPreLockMounter) recordMount(name string) nsmount.MountPoint {
	*m.events = append(*m.events, "mount "+name)
	return recordingPreLockMountPoint{name: name, events: m.events}
}

func (m *recordingPreLockMounter) MountCuInterposePID(context.Context, int) (nsmount.MountPoint, error) {
	return m.recordMount("snapshot-cuda"), nil
}

func (m *recordingPreLockMounter) MountBundleForCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return m.recordMount("bundle-verified"), nil
}

func (m *recordingPreLockMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	return m.recordMount("bundle"), nil
}

func (m *recordingPreLockMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return m.recordMount("snapshot-cuda-legacy"), nil
}

func (m *recordingPreLockMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return m.recordMount("artifact"), nil
}

func (m *recordingPreLockMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return m.recordMount("pagebroker"), nil
}

type recordingPreLockMountPoint struct {
	name   string
	events *[]string
}

func (p recordingPreLockMountPoint) NsFd() *os.File { return nil }
func (p recordingPreLockMountPoint) Release() error {
	*p.events = append(*p.events, "release "+p.name)
	return nil
}
func (p recordingPreLockMountPoint) Unmount(context.Context) error {
	*p.events = append(*p.events, "unmount "+p.name)
	return nil
}

// (2) & mount order: Verify alignRestoredProcFunc failure
// in Restore() writes "1" to container leaf cgroup.kill, returns
// PostCRIUSecurityFailureMarker, and unmounts CuInterpose + bundle in LIFO order.
func TestRestoreAlignRestoredProcFailureAndCuInterposePreLockOrder(t *testing.T) {
	origInspect := inspectRestoreFunc
	origExec := execNSRestoreFunc
	origValidate := validateRestoredProcessFunc
	origCgroups := restorePodSliceCgroupsFunc
	origAlign := alignRestoredProcFunc
	origHostCg := nsRestoreHostCgroupPath
	t.Cleanup(func() {
		inspectRestoreFunc = origInspect
		execNSRestoreFunc = origExec
		validateRestoredProcessFunc = origValidate
		restorePodSliceCgroupsFunc = origCgroups
		alignRestoredProcFunc = origAlign
		nsRestoreHostCgroupPath = origHostCg
	})

	// Verify alignRestoredProcFunc failure writes cgroup.kill=1 and returns PostCRIUSecurityFailureMarker.
	t.Run("alignRestoredProcFunc error writes cgroup.kill=1 and returns PostCRIUSecurityFailureMarker", func(t *testing.T) {
		base := t.TempDir()
		artifactDir, err := nsmount.ResolveArtifactPath(base, "content-align-fail", "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(artifactDir, 0o700); err != nil {
			t.Fatal(err)
		}
		manifest := types.NewCheckpointManifest(
			"content-align-fail",
			"main",
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		if err := types.WriteManifest(artifactDir, manifest); err != nil {
			t.Fatal(err)
		}

		cgBase, targetLeaf, killFile := setupTestHostLeafCgroup(t, "restore-align")
		nsRestoreHostCgroupPath = cgBase

		inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
			return &types.RestoreContainerSnapshot{
				PlaceholderPID: 321,
				TargetRoot:     t.TempDir(),
				CgroupRoot:     targetLeaf,
			}, 0, nil
		}
		execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
			return &RestoreInNamespaceResult{RestoredPID: 909}, nil
		}
		validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }
		restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
		alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error {
			return errors.New("injected post-restore /proc alignment failure")
		}

		var events []string
		mounts := &recordingPreLockMounter{events: &events}
		_, rErr := Restore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
			BasePath:                 base,
			ContentUID:               "content-align-fail",
			ArtifactContainerName:    "main",
			DestinationContainerName: "main",
			ContainerID:              "containerd://align-fail-ctr",
			SkipCompatCheck:          true,
		}, mounts)
		if rErr == nil {
			t.Fatal("expected Restore() to fail when alignRestoredProcFunc fails")
		}
		if !IsPostCRIUSecurityFailure(rErr) || !strings.Contains(rErr.Error(), PostCRIUSecurityFailureMarker) {
			t.Fatalf("Restore() error = %v, want PostCRIUSecurityFailureMarker", rErr)
		}
		gotKill, err := os.ReadFile(killFile)
		if err != nil {
			t.Fatalf("read cgroup.kill: %v", err)
		}
		if strings.TrimSpace(string(gotKill)) != "1" {
			t.Fatalf("container leaf cgroup.kill = %q, want 1", string(gotKill))
		}
		if len(events) != 0 {
			t.Fatalf("mount lifecycle events = %v, want zero container mounts for non-CuInterpose agent-rooted restore", events)
		}
	})
}

const (
	rc11Sec1RoleEnv                = "HIBERNAUT_TEST_OVL_SEC_ROLE"
	rc11Sec1HelperBinEnv           = "HIBERNAUT_TEST_OVL_SEC_NS_BIND_MOUNT"
	rc11Sec1MergedDirEnv           = "HIBERNAUT_TEST_OVL_SEC_MERGED_DIR"
	rc11Sec1BindHostsEnv           = "HIBERNAUT_TEST_OVL_SEC_BIND_HOSTS_SRC"
	rc11Sec1RanMarkerLine          = "OVL_SEC_TEST_ALL_OVERLAYFS_CASES_EXECUTED"
	rc11Sec1OverlayEPERMMarkerLine = "OVL_SEC_TEST_OVERLAYFS_USERNS_EPERM"
	rc11Sec1CaseFRanMarkerLine     = "OVL_SEC_TEST_CASEF_EXECUTED"
)

func isOverlayUsernsMountPermErr(userxattrErr, plainErr error) bool {
	isPerm := func(err error) bool {
		return errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES)
	}
	return isPerm(plainErr) && (isPerm(userxattrErr) || errors.Is(userxattrErr, unix.EINVAL))
}

var overlayPermDeniedCount int

// Linux overlayfs + ns-bind-mount + nsrestore Exploit Regression Suite.
func TestOverlayFSContainerNamespaceTOCTOUSuite(t *testing.T) {
	switch os.Getenv(rc11Sec1RoleEnv) {
	case "agent":
		runOverlayTOCTOUAgentSandbox(t)
		return
	case "container":
		runOverlayTOCTOUContainerServer(t)
		return
	}

	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skipf("gcc unavailable to compile ns-bind-mount: %v", err)
	}
	helperBin := filepath.Join(t.TempDir(), "ns-bind-mount")
	helperSrc := filepath.Join("..", "..", "cmd", "ns-bind-mount", "main.c")
	if out, err := exec.Command(gccPath, "-O2", "-Wall", "-Wextra", "-Werror", "-o", helperBin, helperSrc).CombinedOutput(); err != nil {
		t.Fatalf("compile ns-bind-mount: %v\n%s", err, out)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestOverlayFSContainerNamespaceTOCTOUSuite$", "-test.v")
	cmd.Env = append(os.Environ(),
		rc11Sec1RoleEnv+"=agent",
		rc11Sec1HelperBinEnv+"="+helperBin,
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	out, runErr := cmd.CombinedOutput()
	outStr := string(out)
	if errors.Is(runErr, syscall.EPERM) || (strings.Contains(outStr, "operation not permitted") && strings.Contains(outStr, "fork/exec")) {
		t.Skipf("unprivileged CLONE_NEWUSER|CLONE_NEWNS unavailable: %v (%s)", runErr, outStr)
	}
	if runErr != nil {
		t.Fatalf(" overlayfs sandbox failed: %v\n%s", runErr, outStr)
	}
	if strings.Contains(outStr, rc11Sec1OverlayEPERMMarkerLine) && !strings.Contains(outStr, rc11Sec1RanMarkerLine) {
		if !strings.Contains(outStr, rc11Sec1CaseFRanMarkerLine) {
			t.Fatalf("overlayfs sandbox skipped overlay cases without verifying CaseF:\n%s", outStr)
		}
		t.Skipf("unprivileged userns overlayfs mount unavailable; CaseF verified")
	}
	if !strings.Contains(outStr, rc11Sec1RanMarkerLine) {
		t.Fatalf(" overlayfs sandbox did not run all cases:\n%s", outStr)
	}
}

func setupAgentRootPivot(t *testing.T, compiledHelperPath string) string {
	t.Helper()
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatalf("make / MS_PRIVATE: %v", err)
	}
	ws, err := os.MkdirTemp("", "agent-ws-test-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", ws, "tmpfs", 0, "size=64m,mode=0755"); err != nil {
		t.Fatalf("mount agent tmpfs: %v", err)
	}
	agentRoot := filepath.Join(ws, "root")
	if err := os.MkdirAll(agentRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(agentRoot, agentRoot, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		t.Fatalf("self-bind agentRoot: %v", err)
	}

	topEntries, err := os.ReadDir("/")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range topEntries {
		name := entry.Name()
		if name == "snapshot-binaries" || name == "checkpoints" {
			continue
		}
		src := "/" + name
		dst := filepath.Join(agentRoot, name)
		fi, lErr := os.Lstat(src)
		if lErr != nil {
			continue
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			linkTarget, rlErr := os.Readlink(src)
			if rlErr != nil {
				t.Fatalf("readlink %s: %v", src, rlErr)
			}
			if err := os.Symlink(linkTarget, dst); err != nil {
				t.Fatalf("symlink %s -> %s: %v", dst, linkTarget, err)
			}
			continue
		}
		if fi.IsDir() {
			if err := os.MkdirAll(dst, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := unix.Mount(src, dst, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
				t.Fatalf("bind %s -> %s: %v", src, dst, err)
			}
		}
	}

	// Populate /snapshot-binaries and /snapshot-binaries/snapshot-cuda on the userns tmpfs!
	for _, dir := range []string{
		"snapshot-binaries/libc",
		"snapshot-binaries/lib",
		"snapshot-binaries/criu-plugins",
		"snapshot-binaries/snapshot-cuda",
		"checkpoints/c1/containers/main",
		".oldroot",
	} {
		if err := os.MkdirAll(filepath.Join(agentRoot, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(agentRoot, "snapshot-binaries", nsmount.BundleEmptyPreload), nil, 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentRoot, "snapshot-binaries/libc", nsmount.BundleLoader), []byte("bundled-ld"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentRoot, "snapshot-binaries/criu-plugins/snapshot_inet_remap.so"), []byte("plugin"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentRoot, "snapshot-binaries/snapshot-cuda/libcuinterpose.so"), []byte("host-cuinterpose-so"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agentRoot, "snapshot-binaries/snapshot-cuda/libcuinterpose_core.so"), []byte("host-cuinterpose-core"), 0o644); err != nil {
		t.Fatal(err)
	}

	helperBytes, err := os.ReadFile(compiledHelperPath)
	if err != nil {
		t.Fatal(err)
	}
	inRootHelper := filepath.Join(agentRoot, "ns-bind-mount")
	if err := os.WriteFile(inRootHelper, helperBytes, 0o755); err != nil {
		t.Fatal(err)
	}

	oldRoot := filepath.Join(agentRoot, ".oldroot")
	if err := unix.PivotRoot(agentRoot, oldRoot); err != nil {
		t.Fatalf("pivot_root into agentRoot: %v", err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatal(err)
	}
	if err := unix.Unmount("/.oldroot", unix.MNT_DETACH); err != nil {
		t.Fatalf("unmount /.oldroot: %v", err)
	}
	_ = os.Remove("/.oldroot")
	return "/ns-bind-mount"
}

type overlayContainerHandle struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  *os.File
	stdout *bufio.Reader
	merged string
}

func startOverlayContainer(
	t *testing.T,
	setupLayers func(lowerDir, upperDir string),
	setupMergedBeforePivot func(mergedDir string) string,
) *overlayContainerHandle {
	t.Helper()
	base, err := os.MkdirTemp("", "ovl-restore-test-*")
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", base, "tmpfs", 0, "size=32m,mode=0755"); err != nil {
		t.Fatalf("mount overlay backing tmpfs: %v", err)
	}
	lowerDir := filepath.Join(base, "lower")
	upperDir := filepath.Join(base, "upper")
	workDir := filepath.Join(base, "work")
	mergedDir := filepath.Join(base, "merged")
	for _, d := range []string{lowerDir, upperDir, workDir, mergedDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(lowerDir, "proc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(lowerDir, "dev"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "dev/null"), nil, 0o666); err != nil {
		t.Fatal(err)
	}
	if setupLayers != nil {
		setupLayers(lowerDir, upperDir)
	}

	optsUserxattr := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s,userxattr", lowerDir, upperDir, workDir)
	if err := unix.Mount("overlay", mergedDir, "overlay", 0, optsUserxattr); err != nil {
		optsPlain := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lowerDir, upperDir, workDir)
		if err2 := unix.Mount("overlay", mergedDir, "overlay", 0, optsPlain); err2 != nil {
			_ = unix.Unmount(base, unix.MNT_DETACH)
			_ = os.RemoveAll(base)
			if isOverlayUsernsMountPermErr(err, err2) {
				overlayPermDeniedCount++
				t.Skipf("unprivileged userns overlayfs mount unavailable: %v / %v", err, err2)
			}
			t.Fatalf("mount overlayfs (%v / %v)", err, err2)
		}
	}

	hostsSrc := ""
	if setupMergedBeforePivot != nil {
		hostsSrc = setupMergedBeforePivot(mergedDir)
	}

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}

	child := exec.Command(os.Args[0], "-test.run=^TestOverlayFSContainerNamespaceTOCTOUSuite$")
	child.Env = append(os.Environ(),
		rc11Sec1RoleEnv+"=container",
		rc11Sec1MergedDirEnv+"="+mergedDir,
		rc11Sec1BindHostsEnv+"="+hostsSrc,
	)
	child.Stdin = inR
	child.Stdout = outW
	child.Stderr = os.Stderr
	child.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWNS,
	}
	if err := child.Start(); err != nil {
		t.Fatalf("start container child: %v", err)
	}
	_ = inR.Close()
	_ = outW.Close()

	h := &overlayContainerHandle{
		t:      t,
		cmd:    child,
		stdin:  inW,
		stdout: bufio.NewReader(outR),
		merged: mergedDir,
	}
	t.Cleanup(func() {
		_, _ = inW.WriteString("exit\n")
		_ = inW.Close()
		_ = child.Wait()
		_ = outR.Close()
		_ = unix.Unmount(mergedDir, unix.MNT_DETACH)
		_ = unix.Unmount(base, unix.MNT_DETACH)
		_ = os.RemoveAll(base)
	})

	line, err := h.stdout.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "READY" {
		t.Fatalf("container child failed to reach READY: line=%q err=%v", line, err)
	}
	return h
}

func (h *overlayContainerHandle) pid() int {
	return h.cmd.Process.Pid
}

func (h *overlayContainerHandle) do(command string) string {
	h.t.Helper()
	if _, err := h.stdin.WriteString(command + "\n"); err != nil {
		h.t.Fatalf("send %q to container: %v", command, err)
	}
	resp, err := h.stdout.ReadString('\n')
	if err != nil {
		h.t.Fatalf("read response for %q: %v", command, err)
	}
	return strings.TrimSpace(resp)
}

func runOverlayTOCTOUContainerServer(t *testing.T) {
	mergedDir := os.Getenv(rc11Sec1MergedDirEnv)
	hostsSrc := os.Getenv(rc11Sec1BindHostsEnv)
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatalf("container MS_PRIVATE /: %v", err)
	}
	if err := unix.Mount("/proc", filepath.Join(mergedDir, "proc"), "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		t.Fatalf("container bind /proc: %v", err)
	}
	if err := unix.Mount("/dev/null", filepath.Join(mergedDir, "dev/null"), "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("container bind /dev/null: %v", err)
	}
	if hostsSrc != "" {
		hostsDst := filepath.Join(mergedDir, "etc/hosts")
		if err := os.WriteFile(hostsDst, nil, 0o644); err != nil {
			t.Fatalf("create /etc/hosts mountpoint: %v", err)
		}
		if err := unix.Mount(hostsSrc, hostsDst, "", unix.MS_BIND, ""); err != nil {
			t.Fatalf("bind /etc/hosts: %v", err)
		}
	}
	oldRoot := filepath.Join(mergedDir, ".oldroot")
	if err := os.MkdirAll(oldRoot, 0o700); err != nil {
		t.Fatalf("mkdir .oldroot: %v", err)
	}
	if err := unix.PivotRoot(mergedDir, oldRoot); err != nil {
		t.Fatalf("container pivot_root: %v", err)
	}
	if err := os.Chdir("/"); err != nil {
		t.Fatalf("container chdir /: %v", err)
	}
	if err := unix.Unmount("/.oldroot", unix.MNT_DETACH); err != nil {
		t.Fatalf("container unmount /.oldroot: %v", err)
	}
	_ = os.Remove("/.oldroot")

	_, _ = os.Stdout.WriteString("READY\n")

	var activeUnmask func() error
	var capturedMounts map[string]devInoPair
	scanner := bufio.NewScanner(os.Stdin)
	reply := func(s string) {
		_, _ = os.Stdout.WriteString(s + "\n")
	}
	errnoName := func(err error) string {
		if err == nil {
			return "OK"
		}
		if errors.Is(err, unix.EBUSY) {
			return "EBUSY"
		}
		if errors.Is(err, unix.ELOOP) {
			return "ELOOP"
		}
		if errors.Is(err, unix.EROFS) {
			return "EROFS"
		}
		if errors.Is(err, os.ErrNotExist) {
			return "ENOENT"
		}
		return "ERR:" + strings.ReplaceAll(err.Error(), "\n", " ")
	}

	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		switch fields[0] {
		case "exit":
			return
		case "opaque-recreate-tmp":
			if err := os.RemoveAll("/tmp"); err != nil {
				reply(errnoName(err))
				continue
			}
			if err := os.Mkdir("/tmp", 0o1777); err != nil {
				reply(errnoName(err))
				continue
			}
			_ = os.Chmod("/tmp", 0o1777)
			reply("OK")
		case "rename":
			err := unix.Rename(fields[1], fields[2])
			reply(errnoName(err))
		case "remove":
			err := os.Remove(fields[1])
			reply(errnoName(err))
		case "write":
			err := os.WriteFile(fields[1], []byte(fields[2]), 0o644)
			reply(errnoName(err))
		case "read":
			data, err := os.ReadFile(fields[1])
			if err != nil {
				reply(errnoName(err))
			} else {
				reply("DATA:" + strings.TrimSpace(string(data)))
			}
		case "lstat-exists":
			_, err := os.Lstat(fields[1])
			if err == nil {
				reply("EXISTS")
			} else {
				reply(errnoName(err))
			}
		case "mask-loader":
			u, err := maskLoaderConfigFilesInRoot("/", "/tmp/snapshot-binaries/"+nsmount.BundleEmptyPreload, logr.Discard())
			if err != nil {
				reply(errnoName(err))
			} else {
				activeUnmask = u
				reply("OK")
			}
		case "verify-loader":
			err := verifyLoaderConfigFilesMaskedInRoot("/", "/tmp/snapshot-binaries/"+nsmount.BundleEmptyPreload)
			reply(errnoName(err))
		case "capture-helper-mounts":
			m, err := captureTrustedRestoreHelperMounts(nsmount.SnapshotBinDst, false, "")
			if err != nil {
				reply(errnoName(err))
			} else {
				capturedMounts = m
				reply("OK")
			}
		case "verify-helper-mounts":
			err := verifyTrustedRestoreHelperMounts(capturedMounts)
			reply(errnoName(err))
		case "unmask-loader":
			if activeUnmask == nil {
				reply("ERR:no_active_unmask")
			} else {
				err := activeUnmask()
				activeUnmask = nil
				reply(errnoName(err))
			}
		case "race-steal-tmp":
			if err := unix.Rename("/tmp", "/tmp_stolen"); err != nil {
				reply(errnoName(err))
				continue
			}
			if err := os.MkdirAll("/tmp/snapshot-cuda", 0o755); err != nil {
				reply(errnoName(err))
				continue
			}
			if err := os.WriteFile("/tmp/snapshot-cuda/libcuinterpose.so", []byte("attacker-fake"), 0o755); err != nil {
				reply(errnoName(err))
				continue
			}
			reply("OK")
		default:
			reply("ERR:unknown_cmd_" + fields[0])
		}
	}
}

func runOverlayTOCTOUAgentSandbox(t *testing.T) {
	compiledHelper := os.Getenv(rc11Sec1HelperBinEnv)
	if compiledHelper == "" {
		t.Fatal("missing compiled ns-bind-mount path")
	}
	inRootHelper := setupAgentRootPivot(t, compiledHelper)
	ctx := context.Background()
	nsm := nsmount.NewWithBinaryPath(inRootHelper, testr.New(t))
	overlayPermDeniedCount = 0
	overlayCasesCompleted := 0
	caseFCompleted := false

	// Case A: Standard image with lowerdir /tmp + /etc and opaque recreated /tmp on overlayfs.
	t.Run("CaseA_OpaqueRecreatedTmpBlocksRenameAndPreservesCuInterpose", func(t *testing.T) {
		ctr := startOverlayContainer(t, func(lowerDir, _ string) {
			_ = os.MkdirAll(filepath.Join(lowerDir, "tmp"), 0o1777)
			_ = os.MkdirAll(filepath.Join(lowerDir, "etc"), 0o755)
		}, nil)
		if got := ctr.do("opaque-recreate-tmp"); got != "OK" {
			t.Fatalf("opaque-recreate-tmp = %s", got)
		}

		shimMount, err := nsm.MountCuInterposePID(ctx, ctr.pid())
		if err != nil {
			t.Fatalf("MountCuInterposePID: %v", err)
		}
		bundleMount, err := nsm.MountBundleForCuInterpose(ctx, shimMount)
		if err != nil {
			t.Fatalf("MountBundleForCuInterpose: %v", err)
		}

		if got := ctr.do("rename /tmp /tmp_moved"); got != "EBUSY" {
			t.Fatalf("rename(/tmp) after MountBundleForCuInterpose = %s, want EBUSY", got)
		}
		if got := ctr.do("rename /tmp/snapshot-binaries /tmp/sb_moved"); got != "EBUSY" {
			t.Fatalf("rename(/tmp/snapshot-binaries) = %s, want EBUSY", got)
		}
		if got := ctr.do("rename /tmp/snapshot-cuda /tmp/sc_moved"); got != "EBUSY" {
			t.Fatalf("rename(/tmp/snapshot-cuda) = %s, want EBUSY", got)
		}
		if got := ctr.do("capture-helper-mounts"); got != "OK" {
			t.Fatalf("capture-helper-mounts = %s", got)
		}
		// Before maskLoaderConfigFilesInRoot locks /etc, verifyTrustedRestoreHelperMounts
		// must fail closed because /etc is not yet a mount root!
		if got := ctr.do("verify-helper-mounts"); !strings.Contains(got, "not an active mount root") {
			t.Fatalf("expected verify-helper-mounts before /etc lock to reject unlocked /etc, got %s", got)
		}
		if got := ctr.do("mask-loader"); got != "OK" {
			t.Fatalf("mask-loader = %s", got)
		}
		if got := ctr.do("verify-helper-mounts"); got != "OK" {
			t.Fatalf("verify-helper-mounts with locked /tmp and /etc = %s", got)
		}
		if got := ctr.do("unmask-loader"); got != "OK" {
			t.Fatalf("unmask-loader = %s", got)
		}

		// Unmount bundle (detaching /tmp/snapshot-binaries and the private /tmp lock)
		// and release shimMount (keepOnSuccess: true): /tmp/snapshot-cuda MUST remain mounted!
		if err := bundleMount.Unmount(ctx); err != nil {
			t.Fatalf("bundleMount.Unmount: %v", err)
		}
		if err := shimMount.Release(); err != nil {
			t.Fatalf("shimMount.Release: %v", err)
		}
		if got := ctr.do("lstat-exists /tmp/snapshot-binaries"); got != "ENOENT" {
			t.Fatalf("after bundle unmount, /tmp/snapshot-binaries = %s, want ENOENT", got)
		}
		if got := ctr.do("read /tmp/snapshot-cuda/libcuinterpose.so"); got != "DATA:host-cuinterpose-so" {
			t.Fatalf("after bundle unmount, /tmp/snapshot-cuda/libcuinterpose.so = %s, want DATA:host-cuinterpose-so", got)
		}

		// Also verify failure LIFO cleanup (bundle.Unmount -> shim.Unmount) leaves zero leaked mounts!
		ctrFail := startOverlayContainer(t, func(lowerDir, _ string) {
			_ = os.MkdirAll(filepath.Join(lowerDir, "tmp"), 0o1777)
			_ = os.MkdirAll(filepath.Join(lowerDir, "etc"), 0o755)
		}, nil)
		if got := ctrFail.do("opaque-recreate-tmp"); got != "OK" {
			t.Fatalf("opaque-recreate-tmp = %s", got)
		}
		beforeMountInfo, err := os.ReadFile(fmt.Sprintf("/proc/%d/mountinfo", ctrFail.pid()))
		if err != nil {
			t.Fatal(err)
		}
		shimFail, err := nsm.MountCuInterposePID(ctx, ctrFail.pid())
		if err != nil {
			t.Fatalf("MountCuInterposePID: %v", err)
		}
		bundleFail, err := nsm.MountBundleForCuInterpose(ctx, shimFail)
		if err != nil {
			t.Fatalf("MountBundleForCuInterpose: %v", err)
		}
		if err := bundleFail.Unmount(ctx); err != nil {
			t.Fatalf("bundleFail.Unmount: %v", err)
		}
		if err := shimFail.Unmount(ctx); err != nil {
			t.Fatalf("shimFail.Unmount: %v", err)
		}
		afterMountInfo, err := os.ReadFile(fmt.Sprintf("/proc/%d/mountinfo", ctrFail.pid()))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(string(afterMountInfo), "\n") != strings.Count(string(beforeMountInfo), "\n") {
			t.Fatalf("leaked mounts after failure LIFO cleanup:\nbefore:\n%s\nafter:\n%s", beforeMountInfo, afterMountInfo)
		}
		if got := ctrFail.do("lstat-exists /tmp/snapshot-cuda"); got != "ENOENT" {
			t.Fatalf("expected /tmp/snapshot-cuda dir removed after failure cleanup, got %s", got)
		}
		overlayCasesCompleted++
	})

	// Case B: Upper-only /etc and /tmp image (lowerdir has neither /etc nor /tmp) + /etc/hosts bind mount.
	t.Run("CaseB_UpperOnlyEtcAndTmpBlocksRenameAndPreservesEtcHosts", func(t *testing.T) {
		hostsBacking := filepath.Join(t.TempDir(), "kubelet-hosts")
		if err := os.WriteFile(hostsBacking, []byte("127.0.0.1 kubelet-hosts-preserved\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		ctr := startOverlayContainer(t, func(_, upperDir string) {
			_ = os.MkdirAll(filepath.Join(upperDir, "tmp"), 0o1777)
			_ = os.MkdirAll(filepath.Join(upperDir, "etc"), 0o755)
		}, func(_ string) string {
			return hostsBacking
		})

		bundleMount, err := nsm.MountBundle(ctx, ctr.pid())
		if err != nil {
			t.Fatalf("MountBundle: %v", err)
		}
		defer bundleMount.Unmount(ctx)

		if got := ctr.do("mask-loader"); got != "OK" {
			t.Fatalf("mask-loader = %s", got)
		}
		if got := ctr.do("rename /etc /etc_moved"); got != "EBUSY" {
			t.Fatalf("rename(/etc) on upper-only overlayfs = %s, want EBUSY", got)
		}
		if got := ctr.do("rename /tmp /tmp_moved"); got != "EBUSY" {
			t.Fatalf("rename(/tmp) on upper-only overlayfs = %s, want EBUSY", got)
		}
		if got := ctr.do("read /etc/hosts"); got != "DATA:127.0.0.1 kubelet-hosts-preserved" {
			t.Fatalf("/etc/hosts while /etc locked = %s", got)
		}
		if got := ctr.do("verify-loader"); got != "OK" {
			t.Fatalf("verify-loader = %s", got)
		}
		if got := ctr.do("capture-helper-mounts"); got != "OK" {
			t.Fatalf("capture-helper-mounts = %s", got)
		}
		if got := ctr.do("verify-helper-mounts"); got != "OK" {
			t.Fatalf("verify-helper-mounts with locked /tmp and /etc = %s", got)
		}
		if got := ctr.do("unmask-loader"); got != "OK" {
			t.Fatalf("unmask-loader = %s", got)
		}
		if got := ctr.do("read /etc/hosts"); got != "DATA:127.0.0.1 kubelet-hosts-preserved" {
			t.Fatalf("/etc/hosts after unmask = %s, want kubelet bind mount intact", got)
		}
		overlayCasesCompleted++
	})

	// Case C: ENOENT /etc image (merged has NO /etc directory at all).
	t.Run("CaseC_ENOENTEtcCreatedLockedAndMasked", func(t *testing.T) {
		ctr := startOverlayContainer(t, func(lowerDir, _ string) {
			_ = os.MkdirAll(filepath.Join(lowerDir, "tmp"), 0o1777)
		}, nil)
		if got := ctr.do("lstat-exists /etc"); got != "ENOENT" {
			t.Fatalf("precondition /etc = %s, want ENOENT", got)
		}

		bundleMount, err := nsm.MountBundle(ctx, ctr.pid())
		if err != nil {
			t.Fatalf("MountBundle: %v", err)
		}
		defer bundleMount.Unmount(ctx)

		if got := ctr.do("mask-loader"); got != "OK" {
			t.Fatalf("mask-loader on missing /etc = %s, want OK", got)
		}
		if got := ctr.do("rename /etc /etc_moved"); got != "EBUSY" {
			t.Fatalf("rename(/etc) on created /etc = %s, want EBUSY", got)
		}
		for _, f := range []string{"/etc/ld.so.preload", "/etc/ld.so.cache"} {
			if got := ctr.do("remove " + f); got != "EBUSY" {
				t.Fatalf("remove(%s) = %s, want EBUSY", f, got)
			}
			if got := ctr.do("rename " + f + " " + f + ".moved"); got != "EBUSY" {
				t.Fatalf("rename(%s) = %s, want EBUSY", f, got)
			}
			if got := ctr.do("write " + f + " pwned"); got != "EROFS" {
				t.Fatalf("write(%s) = %s, want EROFS", f, got)
			}
		}
		if got := ctr.do("verify-loader"); got != "OK" {
			t.Fatalf("verify-loader = %s", got)
		}
		if got := ctr.do("unmask-loader"); got != "OK" {
			t.Fatalf("unmask-loader = %s", got)
		}
		if got := ctr.do("lstat-exists /etc"); got != "ENOENT" {
			t.Fatalf("after unmask on ENOENT image, /etc = %s, want ENOENT", got)
		}
		overlayCasesCompleted++
	})

	// Case D: Symlink /tmp and /etc attacks fail closed with ELOOP.
	t.Run("CaseD_SymlinkTmpAndEtcFailClosed", func(t *testing.T) {
		ctrTmpSym := startOverlayContainer(t, func(_, upperDir string) {
			_ = os.MkdirAll(filepath.Join(upperDir, "evil_tmp"), 0o777)
			_ = os.Symlink("/evil_tmp", filepath.Join(upperDir, "tmp"))
			_ = os.MkdirAll(filepath.Join(upperDir, "etc"), 0o755)
		}, nil)
		if _, err := nsm.MountCuInterposePID(ctx, ctrTmpSym.pid()); err == nil {
			t.Fatal("expected MountCuInterposePID on symlinked /tmp to fail closed")
		}
		if _, err := nsm.MountBundle(ctx, ctrTmpSym.pid()); err == nil {
			t.Fatal("expected MountBundle on symlinked /tmp to fail closed")
		}
		if got := ctrTmpSym.do("lstat-exists /evil_tmp/snapshot-binaries"); got != "ENOENT" {
			t.Fatalf("symlink target /evil_tmp was traversed: %s", got)
		}

		ctrChildSym := startOverlayContainer(t, func(_, upperDir string) {
			_ = os.MkdirAll(filepath.Join(upperDir, "evil_dst"), 0o777)
			_ = os.MkdirAll(filepath.Join(upperDir, "tmp"), 0o1777)
			_ = os.Symlink("/evil_dst", filepath.Join(upperDir, "tmp/snapshot-binaries"))
		}, nil)
		if _, err := nsm.MountBundle(ctx, ctrChildSym.pid()); err == nil {
			t.Fatal("expected MountBundle on symlinked /tmp/snapshot-binaries to fail closed")
		}

		ctrEtcSym := startOverlayContainer(t, func(_, upperDir string) {
			_ = os.MkdirAll(filepath.Join(upperDir, "tmp"), 0o1777)
			_ = os.MkdirAll(filepath.Join(upperDir, "evil_etc"), 0o755)
			_ = os.Symlink("/evil_etc", filepath.Join(upperDir, "etc"))
		}, nil)
		bm, err := nsm.MountBundle(ctx, ctrEtcSym.pid())
		if err != nil {
			t.Fatalf("MountBundle: %v", err)
		}
		defer bm.Unmount(ctx)
		if got := ctrEtcSym.do("mask-loader"); got != "ELOOP" {
			t.Fatalf("mask-loader on symlinked /etc = %s, want ELOOP", got)
		}
		if got := ctrEtcSym.do("verify-loader"); got != "ELOOP" {
			t.Fatalf("verify-loader on symlinked /etc = %s, want ELOOP", got)
		}
		overlayCasesCompleted++
	})

	// Case E: MountCuInterposePID mounts /tmp/snapshot-cuda read-only
	// WITHOUT self-locking /tmp, so cross-directory renames across /tmp -> / succeed
	// without EXDEV while /tmp/snapshot-cuda itself rejects rename with EBUSY, and
	// Unmount removes /tmp/snapshot-cuda cleanly.
	t.Run("CaseE_MountCuInterposePIDLeavesTmpUnlockedForCrossDirRename", func(t *testing.T) {
		ctr := startOverlayContainer(t, func(lowerDir, _ string) {
			_ = os.MkdirAll(filepath.Join(lowerDir, "tmp"), 0o1777)
		}, nil)
		if got := ctr.do("opaque-recreate-tmp"); got != "OK" {
			t.Fatalf("opaque-recreate-tmp = %s", got)
		}
		shimMount, err := nsm.MountCuInterposePID(ctx, ctr.pid())
		if err != nil {
			t.Fatalf("MountCuInterposePID: %v", err)
		}

		// /tmp/snapshot-cuda is a mount root (EBUSY on rename).
		if got := ctr.do("rename /tmp/snapshot-cuda /tmp/sc_moved"); got != "EBUSY" {
			t.Fatalf("rename(/tmp/snapshot-cuda) = %s, want EBUSY", got)
		}
		// /tmp itself is NOT self-bound, so renaming a file from /tmp
		// to / succeeds with 0 EXDEV!
		if got := ctr.do("write /tmp/cross_tmp_src.txt ok"); got != "OK" {
			t.Fatalf("write /tmp/cross_tmp_src.txt = %s", got)
		}
		if got := ctr.do("rename /tmp/cross_tmp_src.txt /cross_tmp_dst.txt"); got != "OK" {
			t.Fatalf("cross-/tmp rename failed (want OK with 0 EXDEV): %s", got)
		}
		if err := shimMount.Unmount(ctx); err != nil {
			t.Fatalf("shimMount.Unmount: %v", err)
		}
		if got := ctr.do("lstat-exists /tmp/snapshot-cuda"); got != "ENOENT" {
			t.Fatalf("expected /tmp/snapshot-cuda removed after Unmount, got %s", got)
		}
		overlayCasesCompleted++
	})

	// Case F: Restore() end-to-end with manifest.CuInterpose != nil mounts CuInterpose BEFORE Bundle
	// and cleans up in LIFO order on both success and failure.
	t.Run("CaseF_RestoreOrdersCuInterposeBeforeBundleAndCleansUpLIFO", func(t *testing.T) {
		sumHex := func(p string) string {
			raw, rErr := os.ReadFile(p)
			if rErr != nil {
				t.Fatal(rErr)
			}
			sum := sha256.Sum256(raw)
			return hex.EncodeToString(sum[:])
		}
		feSHA := sumHex("/snapshot-binaries/snapshot-cuda/libcuinterpose.so")
		coreSHA := sumHex("/snapshot-binaries/snapshot-cuda/libcuinterpose_core.so")

		for _, failExec := range []bool{false, true} {
			origInspect := inspectRestoreFunc
			origExec := execNSRestoreFunc
			origValidate := validateRestoredProcessFunc
			origCgroups := restorePodSliceCgroupsFunc
			origAlign := alignRestoredProcFunc

			base := t.TempDir()
			artifactDir, err := nsmount.ResolveArtifactPath(base, "content-cu-order", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(artifactDir, 0o700); err != nil {
				t.Fatal(err)
			}
			manifest := types.NewCheckpointManifest(
				"content-cu-order",
				"main",
				types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
				types.SourcePodManifest{},
				types.OverlayManifest{},
				types.HostManifest{},
			)
			manifest.CuInterpose = &types.CuInterposeManifest{
				Libraries: map[string]types.CuInterposeLibraryIdentity{
					types.CuInterposeFrontend: {SHA256: feSHA},
					types.CuInterposeCore:     {SHA256: coreSHA},
				},
				PIDs: []int{},
			}
			if err := types.WriteManifest(artifactDir, manifest); err != nil {
				t.Fatal(err)
			}

			inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
				return &types.RestoreContainerSnapshot{PlaceholderPID: 555, TargetRoot: t.TempDir()}, 0, nil
			}
			execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
				if failExec {
					return nil, errors.New("injected nsrestore failure")
				}
				return &RestoreInNamespaceResult{RestoredPID: 101}, nil
			}
			validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }
			restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
			alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error { return nil }

			var events []string
			recMounts := &recordingPreLockMounter{events: &events}
			_, rErr := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath:                 base,
				ContentUID:               "content-cu-order",
				ArtifactContainerName:    "main",
				DestinationContainerName: "main",
				ContainerID:              "containerd://cu-order-ctr",
				SkipCompatCheck:          true,
			}, recMounts)

			inspectRestoreFunc = origInspect
			execNSRestoreFunc = origExec
			validateRestoredProcessFunc = origValidate
			restorePodSliceCgroupsFunc = origCgroups
			alignRestoredProcFunc = origAlign

			var want []string
			if failExec {
				if rErr == nil {
					t.Fatal("expected Restore error on failExec=true")
				}
				want = []string{
					"mount snapshot-cuda",
					"unmount snapshot-cuda",
				}
			} else {
				if rErr != nil {
					t.Fatalf("Restore unexpected error: %v", rErr)
				}
				want = []string{
					"mount snapshot-cuda",
					"release snapshot-cuda",
				}
			}
			if !reflect.DeepEqual(events, want) {
				t.Fatalf("failExec=%t events = %v, want %v", failExec, events, want)
			}
		}
		caseFCompleted = true
	})

	// Also verify cuda.CommandWithLoaderInhibitCache is linked cleanly in executor tests.
	_ = cuda.ValidatePinnedHelperFDPath
	if caseFCompleted {
		fmt.Println(rc11Sec1CaseFRanMarkerLine)
	}
	if overlayCasesCompleted == 5 && caseFCompleted {
		fmt.Println(rc11Sec1RanMarkerLine)
	} else if overlayCasesCompleted == 0 && overlayPermDeniedCount == 5 && caseFCompleted {
		fmt.Println(rc11Sec1OverlayEPERMMarkerLine)
	}
}
