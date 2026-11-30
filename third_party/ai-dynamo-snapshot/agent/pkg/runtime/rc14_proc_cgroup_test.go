// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

func createFakePodLeafScope(t *testing.T, podSliceDir, scopeName, freezeVal, procs string) string {
	t.Helper()
	dir := filepath.Join(podSliceDir, scopeName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte(freezeVal+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(procs+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("0"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func readTrimmedFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return strings.TrimSpace(string(b))
}

func TestRC13RT6FixupRestoredProcWithOptionsHostCgroupFDRevertSensitive(t *testing.T) {
	origHooks := activeProcFixupHooks
	t.Cleanup(func() { activeProcFixupHooks = origHooks })

	cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
	leafDir := filepath.Join(cgBase, targetLeaf)
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), []byte("70001\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	podSliceDir := filepath.Dir(leafDir)
	sidecarDir := createFakePodLeafScope(t, podSliceDir, "cri-containerd-sidecar.scope", "0", "70002")
	preFrozenDir := createFakePodLeafScope(t, podSliceDir, "cri-containerd-prefrozen.scope", "1", "70003")

	hostCgFile, err := os.Open(cgBase)
	if err != nil {
		t.Fatal(err)
	}
	defer hostCgFile.Close()

	const mountInfoDoc = `910 890 0:115 / / rw,relatime - overlay overlay rw
920 910 0:130 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
921 920 0:131 / /proc/acpi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro
922 920 0:132 / /proc/bus ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro
923 920 0:117 /null /proc/kcore ro,nosuid,noexec - tmpfs tmpfs rw
924 920 0:117 /null /proc/keys ro,nosuid,noexec - tmpfs tmpfs rw
925 920 0:117 /null /proc/sched_debug ro,nosuid,noexec - tmpfs tmpfs rw
926 920 0:133 / /proc/scsi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro
927 920 0:130 /sys /proc/sys ro,nosuid,nodev,noexec,relatime - proc proc rw
928 920 0:117 /null /proc/sysrq-trigger ro,nosuid,noexec - tmpfs tmpfs rw
929 920 0:117 /null /proc/timer_list ro,nosuid,noexec - tmpfs tmpfs rw
`

	sawAttach := false
	activeProcFixupHooks = procFixupHooks{
		isAlreadyAligned:       func() bool { return false },
		openMountInfo:          func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(mountInfoDoc)), nil },
		isolateProcPropagation: func() error { return nil },
		tryOffTreeAssemble: func(specs []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
			var p [2]int
			if pErr := unix.Pipe2(p[:], unix.O_CLOEXEC); pErr != nil {
				return -1, nil, pErr
			}
			_ = unix.Close(p[1])
			return p[0], nil, nil
		},
		detachOldProc: func() error {
			if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "1" {
				t.Errorf("sibling sidecar cgroup.freeze during detachOldProc = %q, want 1 (FreezeSiblingPodLeafCgroupsAtFD did not run)", got)
			}
			return nil
		},
		attachOffTreeProc: func(mntFD int) error {
			sawAttach = true
			if got := readTrimmedFile(t, filepath.Join(leafDir, "cgroup.freeze")); got != "1" {
				t.Errorf("target cgroup.freeze during attachOffTreeProc = %q, want 1", got)
			}
			if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "1" {
				t.Errorf("sibling sidecar cgroup.freeze during attachOffTreeProc = %q, want 1", got)
			}
			return nil
		},
		mountFreshProcFallback:  func(int) error { return nil },
		applyFallbackSubmounts:  func([]ProcSubmountSpec) ([]ExpectedProcSubmount, error) { return nil, nil },
		verifyPIDNamespaceMatch: func() error { return nil },
	}

	// Pass HostCgroup != nil and an invalid HostCgroupDir so ONLY the AtFD code path can succeed.
	err = FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
		CgroupRoot:    targetLeaf,
		HostCgroup:    hostCgFile,
		HostCgroupDir: "/nonexistent-host-cgroup-dir",
		FreezeTimeout: 2 * time.Second,
	}, logr.Discard())
	if err != nil {
		t.Fatalf("FixupRestoredProcWithOptions(HostCgroup!=nil) failed: %v", err)
	}
	if !sawAttach {
		t.Fatal("attachOffTreeProc was never called")
	}
	if got := readTrimmedFile(t, filepath.Join(leafDir, "cgroup.freeze")); got != "0" {
		t.Fatalf("target cgroup.freeze after fixup = %q, want 0", got)
	}
	if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
		t.Fatalf("sidecar cgroup.freeze after fixup = %q, want 0", got)
	}
	if got := readTrimmedFile(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
		t.Fatalf("pre-frozen sibling cgroup.freeze after fixup = %q, want 1", got)
	}
}

func TestRC13SEC7SiblingPodSliceFreezeMultiPassConvergence(t *testing.T) {
	t.Run("discovers and freezes ephemeral scope spawned during pass 0 and thaws all on exit", func(t *testing.T) {
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), []byte("80001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		podSliceDir := filepath.Dir(leafDir)
		initialScope := createFakePodLeafScope(t, podSliceDir, "cri-containerd-init.scope", "0", "80002")

		var lateScope string
		origHook := SiblingPodSliceRescanHookForTest
		t.Cleanup(func() { SiblingPodSliceRescanHookForTest = origHook })
		SiblingPodSliceRescanHookForTest = func(pass int) {
			if pass == 0 {
				lateScope = createFakePodLeafScope(t, podSliceDir, "cri-containerd-ephemeral-debug.scope", "0", "80003")
			}
		}

		hostCgFile, err := os.Open(cgBase)
		if err != nil {
			t.Fatal(err)
		}
		defer hostCgFile.Close()

		thaw, err := FreezeSiblingPodLeafCgroupsAtFD(context.Background(), int(hostCgFile.Fd()), targetLeaf, 2*time.Second)
		if err != nil {
			t.Fatalf("FreezeSiblingPodLeafCgroupsAtFD failed: %v", err)
		}
		if lateScope == "" {
			t.Fatal("lateScope was not created by rescan hook")
		}
		if got := readTrimmedFile(t, filepath.Join(initialScope, "cgroup.freeze")); got != "1" {
			t.Fatalf("initialScope cgroup.freeze = %q, want 1", got)
		}
		if got := readTrimmedFile(t, filepath.Join(lateScope, "cgroup.freeze")); got != "1" {
			t.Fatalf("lateScope cgroup.freeze = %q, want 1 (pass 1 convergence failed)", got)
		}
		if err := thaw(); err != nil {
			t.Fatalf("thaw failed: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(initialScope, "cgroup.freeze")); got != "0" {
			t.Fatalf("initialScope cgroup.freeze after thaw = %q, want 0", got)
		}
		if got := readTrimmedFile(t, filepath.Join(lateScope, "cgroup.freeze")); got != "0" {
			t.Fatalf("lateScope cgroup.freeze after thaw = %q, want 0", got)
		}
	})

	t.Run("fails closed and thaws frozen scopes if new scopes spawn on every pass", func(t *testing.T) {
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.procs"), []byte("81001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		podSliceDir := filepath.Dir(leafDir)
		initialScope := createFakePodLeafScope(t, podSliceDir, "cri-containerd-base.scope", "0", "81002")

		var spawned []string
		origHook := SiblingPodSliceRescanHookForTest
		t.Cleanup(func() { SiblingPodSliceRescanHookForTest = origHook })
		SiblingPodSliceRescanHookForTest = func(pass int) {
			name := fmt.Sprintf("cri-containerd-churn-%d.scope", pass)
			spawned = append(spawned, createFakePodLeafScope(t, podSliceDir, name, "0", strconv.Itoa(81010+pass)))
		}

		hostCgFile, err := os.Open(cgBase)
		if err != nil {
			t.Fatal(err)
		}
		defer hostCgFile.Close()

		_, err = FreezeSiblingPodLeafCgroupsAtFD(context.Background(), int(hostCgFile.Fd()), targetLeaf, 2*time.Second)
		if err == nil || !strings.Contains(err.Error(), "did not converge") {
			t.Fatalf("expected non-convergence error, got %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(initialScope, "cgroup.freeze")); got != "0" {
			t.Fatalf("initialScope cgroup.freeze after fail-closed unwind = %q, want 0", got)
		}
		for _, dir := range spawned[:len(spawned)-1] {
			if got := readTrimmedFile(t, filepath.Join(dir, "cgroup.freeze")); got != "0" {
				t.Fatalf("spawned scope %s cgroup.freeze after fail-closed unwind = %q, want 0", dir, got)
			}
		}
	})
}

func TestRC13RT4FrozenPodSliceMarkerAndCrashRecovery(t *testing.T) {
	setupFixture := func(t *testing.T) (procRoot string, workloadPID int, cgBase, markerDir, targetLeaf, targetDir, sidecarDir, preFrozenDir string) {
		t.Helper()
		cgBase, targetLeaf = setupFakeProcFixupCgroup(t)
		targetDir = filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.procs"), []byte("90001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		podSliceDir := filepath.Dir(targetDir)
		sidecarDir = createFakePodLeafScope(t, podSliceDir, "cri-containerd-sidecar.scope", "0", "90002")
		preFrozenDir = createFakePodLeafScope(t, podSliceDir, "cri-containerd-prefrozen.scope", "1", "90003")

		procRoot = filepath.Join(t.TempDir(), "proc")
		workloadPID = 5150
		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		if err := os.MkdirAll(filepath.Join(pidDir, "ns"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(pidDir, "root", "proc", "1", "ns"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "ns", "pid"), []byte("nested-pidns"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "ns", "mnt"), []byte("workload-mntns"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "root", "proc", "1", "ns", "pid"), []byte("outer-pidns"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "cgroup"), []byte("0::"+targetLeaf+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		markerDir = filepath.Join(t.TempDir(), "frozen-pod-slices")
		return procRoot, workloadPID, cgBase, markerDir, targetLeaf, targetDir, sidecarDir, preFrozenDir
	}

	t.Run("writes marker before child freeze and removes marker after thaw succeeds", func(t *testing.T) {
		procRoot, workloadPID, cgBase, markerDir, targetLeaf, _, sidecarDir, preFrozenDir := setupFixture(t)

		origHostCg := hostCgroupRootForProcFixup
		origCmdFn := procFixupCommandInNamespacesFunc
		origMarkerDir := FrozenPodSlicesMarkerDir
		t.Cleanup(func() {
			hostCgroupRootForProcFixup = origHostCg
			procFixupCommandInNamespacesFunc = origCmdFn
			FrozenPodSlicesMarkerDir = origMarkerDir
		})
		hostCgroupRootForProcFixup = cgBase
		FrozenPodSlicesMarkerDir = markerDir

		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		var observedMarker frozenPodSliceMarker
		procFixupCommandInNamespacesFunc = func(cCtx context.Context, _ int, mountNS *os.File, _, _ string) (*exec.Cmd, func(), error) {
			entries, err := os.ReadDir(markerDir)
			if err != nil || len(entries) != 1 {
				return nil, nil, fmt.Errorf("expected 1 marker file in %s before child launch, got %d (%v)", markerDir, len(entries), err)
			}
			raw, err := os.ReadFile(filepath.Join(markerDir, entries[0].Name()))
			if err != nil {
				return nil, nil, err
			}
			if err := json.Unmarshal(raw, &observedMarker); err != nil {
				return nil, nil, err
			}
			script := `set -eu
printf '1\n' > "$SIDECAR_DIR/cgroup.freeze"
rm -f "$PID_DIR/root/proc/1/ns/pid"
ln "$PID_DIR/ns/pid" "$PID_DIR/root/proc/1/ns/pid"
`
			cmd := exec.CommandContext(cCtx, "sh", "-c", script)
			SetProcessGroupCancellation(cmd, 500*time.Millisecond)
			_ = InheritFile(cmd, mountNS)
			cmd.Env = append(os.Environ(), "PID_DIR="+pidDir, "SIDECAR_DIR="+sidecarDir)
			return cmd, func() {}, nil
		}

		if err := EnsureRestoredProcAligned(context.Background(), procRoot, workloadPID, "/bin/sh", logr.Discard()); err != nil {
			t.Fatalf("EnsureRestoredProcAligned failed: %v", err)
		}
		if observedMarker.CgroupRoot != targetLeaf {
			t.Fatalf("marker CgroupRoot = %q, want %q", observedMarker.CgroupRoot, targetLeaf)
		}
		wantPreFrozen := "/" + strings.TrimPrefix(strings.TrimPrefix(preFrozenDir, cgBase), "/")
		if len(observedMarker.PreFrozenSiblings) != 1 || observedMarker.PreFrozenSiblings[0] != wantPreFrozen {
			t.Fatalf("marker PreFrozenSiblings = %v, want [%s]", observedMarker.PreFrozenSiblings, wantPreFrozen)
		}
		if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sidecar cgroup.freeze = %q, want 0", got)
		}
		if got := readTrimmedFile(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
			t.Fatalf("preFrozen cgroup.freeze = %q, want 1", got)
		}
		entries, err := os.ReadDir(markerDir)
		if err != nil || len(entries) != 0 {
			t.Fatalf("expected marker directory empty after successful thaw, got %d (%v)", len(entries), err)
		}
	})

	t.Run("reuses crashed marker preFrozen set on retry and RecoverStrandedFrozenPodCgroups sweeps stranded slices", func(t *testing.T) {
		procRoot, workloadPID, cgBase, markerDir, targetLeaf, targetDir, sidecarDir, preFrozenDir := setupFixture(t)
		wantPreFrozen := "/" + strings.TrimPrefix(strings.TrimPrefix(preFrozenDir, cgBase), "/")

		// Simulate a prior crashed agent run: marker recorded only preFrozenDir,
		// and sidecarDir + targetDir were left wedged at cgroup.freeze=1.
		_, markerPath, err := persistOrReuseFrozenPodSliceMarker(
			markerDir,
			targetLeaf,
			map[string]bool{wantPreFrozen: true},
			logr.Discard(),
		)
		if err != nil {
			t.Fatalf("seed crashed marker: %v", err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sidecarDir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// 1. Verify RecoverStrandedFrozenPodCgroups sweeps stranded slices and preserves genuine preFrozenDir.
		if err := RecoverStrandedFrozenPodCgroups(cgBase, markerDir, logr.Discard()); err != nil {
			t.Fatalf("RecoverStrandedFrozenPodCgroups failed: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("targetDir cgroup.freeze after startup recovery = %q, want 0", got)
		}
		if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sidecarDir cgroup.freeze after startup recovery = %q, want 0", got)
		}
		if got := readTrimmedFile(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
			t.Fatalf("preFrozenDir cgroup.freeze after startup recovery = %q, want 1", got)
		}
		if _, stErr := os.Stat(markerPath); !os.IsNotExist(stErr) {
			t.Fatalf("expected marker %s removed after startup recovery, got %v", markerPath, stErr)
		}

		// 2. Re-seed crashed state and verify EnsureRestoredProcAligned retry reuses marker preFrozen set
		// instead of treating stranded sidecarDir=1 as pre-frozen!
		if _, _, err := persistOrReuseFrozenPodSliceMarker(
			markerDir,
			targetLeaf,
			map[string]bool{wantPreFrozen: true},
			logr.Discard(),
		); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sidecarDir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		origHostCg := hostCgroupRootForProcFixup
		origCmdFn := procFixupCommandInNamespacesFunc
		origMarkerDir := FrozenPodSlicesMarkerDir
		t.Cleanup(func() {
			hostCgroupRootForProcFixup = origHostCg
			procFixupCommandInNamespacesFunc = origCmdFn
			FrozenPodSlicesMarkerDir = origMarkerDir
		})
		hostCgroupRootForProcFixup = cgBase
		FrozenPodSlicesMarkerDir = markerDir

		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		procFixupCommandInNamespacesFunc = func(cCtx context.Context, _ int, mountNS *os.File, _, _ string) (*exec.Cmd, func(), error) {
			script := `set -eu
rm -f "$PID_DIR/root/proc/1/ns/pid"
ln "$PID_DIR/ns/pid" "$PID_DIR/root/proc/1/ns/pid"
`
			cmd := exec.CommandContext(cCtx, "sh", "-c", script)
			SetProcessGroupCancellation(cmd, 500*time.Millisecond)
			_ = InheritFile(cmd, mountNS)
			cmd.Env = append(os.Environ(), "PID_DIR="+pidDir)
			return cmd, func() {}, nil
		}

		if err := EnsureRestoredProcAligned(context.Background(), procRoot, workloadPID, "/bin/sh", logr.Discard()); err != nil {
			t.Fatalf("EnsureRestoredProcAligned retry failed: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("stranded sidecarDir cgroup.freeze after retry = %q, want 0 (reused marker preFrozen set)", got)
		}
		if got := readTrimmedFile(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
			t.Fatalf("genuine preFrozenDir cgroup.freeze after retry = %q, want 1", got)
		}
	})

	t.Run("strips host cgroup prefixes and preFrozen schema while rejecting dotdot", func(t *testing.T) {
		for _, pfx := range []string{
			"/host/sys/fs/cgroup",
			"/host/proc/1/root/sys/fs/cgroup",
			"/sys/fs/cgroup",
		} {
			_, _, cgBase, markerDir, targetLeaf, targetDir, sidecarDir, preFrozenDir := setupFixture(t)
			if err := os.MkdirAll(markerDir, 0o700); err != nil {
				t.Fatal(err)
			}
			relPreFrozen := "/" + strings.TrimPrefix(strings.TrimPrefix(preFrozenDir, cgBase), "/")
			if err := os.WriteFile(filepath.Join(targetDir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(sidecarDir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			rawMarker, err := json.Marshal(map[string]any{
				"cgroupRoot":       pfx + targetLeaf,
				"preFrozen":        []string{pfx + relPreFrozen},
				"recordedAtUnixNs": time.Now().UnixNano(),
			})
			if err != nil {
				t.Fatal(err)
			}
			mPath := filepath.Join(markerDir, "prefixed.json")
			if err := os.WriteFile(mPath, rawMarker, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := RecoverStrandedFrozenPodCgroups(cgBase, markerDir, logr.Discard()); err != nil {
				t.Fatalf("RecoverStrandedFrozenPodCgroups(prefix=%s) failed: %v", pfx, err)
			}
			if got := readTrimmedFile(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
				t.Fatalf("prefix %s: targetDir cgroup.freeze = %q, want 0", pfx, got)
			}
			if got := readTrimmedFile(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
				t.Fatalf("prefix %s: sidecarDir cgroup.freeze = %q, want 0", pfx, got)
			}
			if got := readTrimmedFile(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
				t.Fatalf("prefix %s: preFrozenDir cgroup.freeze = %q, want 1", pfx, got)
			}
			if _, stErr := os.Stat(mPath); !os.IsNotExist(stErr) {
				t.Fatalf("prefix %s: expected marker removed, got %v", pfx, stErr)
			}
		}

		// Explicit ".." traversal in cgroupRoot must still fail closed and keep marker error visible.
		_, _, cgBase, markerDir, _, _, _, _ := setupFixture(t)
		if err := os.MkdirAll(markerDir, 0o700); err != nil {
			t.Fatal(err)
		}
		badRaw := []byte(`{"cgroupRoot":"/host/sys/fs/cgroup/kubepods.slice/../../escape","recordedAtUnixNs":1}`)
		if err := os.WriteFile(filepath.Join(markerDir, "bad.json"), badRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := RecoverStrandedFrozenPodCgroups(cgBase, markerDir, logr.Discard()); err == nil {
			t.Fatal("expected .. traversal cgroupRoot to fail closed")
		}
	})
}
