// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

func TestParseProcSubmounts(t *testing.T) {
	const sampleMountInfo = `910 890 0:115 / / rw,relatime - overlay overlay rw
911 910 0:116 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
912 910 0:117 / /dev rw,nosuid - tmpfs tmpfs rw,size=65536k,mode=755
913 911 0:116 /sys /proc/sys ro,nosuid,nodev,noexec,relatime - proc proc rw
914 911 0:116 /bus /proc/bus ro,nosuid,nodev,noexec,relatime - proc proc rw
915 911 0:117 /null /proc/kcore rw,nosuid - tmpfs tmpfs rw,size=65536k,mode=755
916 911 0:120 / /proc/acpi ro,relatime - tmpfs tmpfs ro
917 913 0:117 /null /proc/sys/kernel/core_pattern ro,nosuid - tmpfs tmpfs rw
`
	specs, err := ParseProcSubmounts(strings.NewReader(sampleMountInfo))
	if err != nil {
		t.Fatalf("ParseProcSubmounts returned error: %v", err)
	}
	if len(specs) != 5 {
		t.Fatalf("got %d submounts, want 5: %+v", len(specs), specs)
	}

	wantOrder := []string{
		"/proc/acpi",
		"/proc/bus",
		"/proc/kcore",
		"/proc/sys",
		"/proc/sys/kernel/core_pattern",
	}
	for i, want := range wantOrder {
		if specs[i].MountPoint != want {
			t.Errorf("specs[%d].MountPoint = %q, want %q", i, specs[i].MountPoint, want)
		}
	}
	if !specs[1].ReadOnly || specs[1].FSType != "proc" {
		t.Errorf("/proc/bus spec = %+v, want ReadOnly=true FSType=proc", specs[1])
	}
	if !specs[0].ReadOnly || specs[0].FSType != "tmpfs" {
		t.Errorf("/proc/acpi spec = %+v, want ReadOnly=true FSType=tmpfs", specs[0])
	}
	if specs[2].Root != "/null" {
		t.Errorf("/proc/kcore spec.Root = %q, want /null", specs[2].Root)
	}
}

func TestIsRestoredProcAligned(t *testing.T) {
	tmp := t.TempDir()

	// Case 1: Matching inode (hardlink to same file).
	pid1Dir := filepath.Join(tmp, "100")
	if err := os.MkdirAll(filepath.Join(pid1Dir, "ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pid1Dir, "root", "proc", "1", "ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	nsA := filepath.Join(pid1Dir, "ns", "pid")
	if err := os.WriteFile(nsA, []byte("pidns-a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(nsA, filepath.Join(pid1Dir, "root", "proc", "1", "ns", "pid")); err != nil {
		t.Fatal(err)
	}

	aligned, err := IsRestoredProcAligned(tmp, 100)
	if err != nil {
		t.Fatalf("IsRestoredProcAligned(100) error: %v", err)
	}
	if !aligned {
		t.Errorf("IsRestoredProcAligned(100) = false, want true")
	}

	// Case 2: Different inode (mismatched placeholder /proc vs nested workload pidns).
	pid2Dir := filepath.Join(tmp, "200")
	if err := os.MkdirAll(filepath.Join(pid2Dir, "ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pid2Dir, "root", "proc", "1", "ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pid2Dir, "ns", "pid"), []byte("pidns-child"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pid2Dir, "root", "proc", "1", "ns", "pid"), []byte("pidns-parent"), 0o644); err != nil {
		t.Fatal(err)
	}

	aligned2, err := IsRestoredProcAligned(tmp, 200)
	if err != nil {
		t.Fatalf("IsRestoredProcAligned(200) error: %v", err)
	}
	if aligned2 {
		t.Errorf("IsRestoredProcAligned(200) = true, want false")
	}
}

func setupFakeProcFixupCgroup(t *testing.T) (cgBase, targetLeaf string) {
	t.Helper()
	origSelf := selfCgroupFilePath
	t.Cleanup(func() { selfCgroupFilePath = origSelf })

	fakeSelf := filepath.Join(t.TempDir(), "self-cgroup")
	const agentCg = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice/cri-containerd-agent.scope"
	if err := os.WriteFile(fakeSelf, []byte("0::"+agentCg+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	selfCgroupFilePath = fakeSelf

	cgBase = filepath.Join(t.TempDir(), "cgroup")
	targetLeaf = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod999.slice/cri-containerd-workload.scope"
	leafDir := filepath.Join(cgBase, targetLeaf)
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "cgroup.kill"), []byte("0"), 0o644); err != nil {
		t.Fatal(err)
	}
	return cgBase, targetLeaf
}

func TestFrozen1BarrierEINVALFallbackAndMaskVerification(t *testing.T) {
	const preMountInfo = `910 890 0:115 / / rw,relatime - overlay overlay rw
911 910 0:116 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
913 911 0:116 /sys /proc/sys ro,nosuid,nodev,noexec,relatime - proc proc rw
914 911 0:116 /bus /proc/bus ro,nosuid,nodev,noexec,relatime - proc proc rw
915 911 0:116 /sysrq-trigger /proc/sysrq-trigger ro,nosuid,nodev,noexec,relatime - proc proc rw
916 911 0:120 / /proc/acpi ro,relatime - tmpfs tmpfs ro
`
	const validPostMountInfo = `910 890 0:115 / / rw,relatime - overlay overlay rw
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

	t.Run("polls cgroup.events until frozen 1 before any mount syscall and falls back cleanly on EINVAL", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)

		var frozenObserved atomic.Bool
		var mountCallCount atomic.Int32
		stopTransition := make(chan struct{})
		defer close(stopTransition)

		// Asynchronously flip cgroup.events from frozen 0 -> frozen 1 25ms after cgroup.freeze becomes "1".
		go func() {
			for {
				select {
				case <-stopTransition:
					return
				default:
				}
				raw, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
				if strings.TrimSpace(string(raw)) == "1" {
					time.Sleep(25 * time.Millisecond)
					if mountCallCount.Load() != 0 {
						return
					}
					tmpEvents := filepath.Join(leafDir, ".cgroup.events.tmp")
					if err := os.WriteFile(tmpEvents, []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
						return
					}
					frozenObserved.Store(true)
					if err := os.Rename(tmpEvents, filepath.Join(leafDir, "cgroup.events")); err != nil {
						frozenObserved.Store(false)
					}
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()

		var mu sync.Mutex
		var timeline []string
		record := func(step string) {
			rawFreeze, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
			mu.Lock()
			timeline = append(timeline, step+":freeze="+strings.TrimSpace(string(rawFreeze)))
			mu.Unlock()
		}

		openIdx := 0
		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				openIdx++
				if openIdx == 1 {
					return io.NopCloser(strings.NewReader(preMountInfo)), nil
				}
				record("post_mountinfo_verify")
				return io.NopCloser(strings.NewReader(validPostMountInfo)), nil
			},
			isolateProcPropagation: func() error {
				mountCallCount.Add(1)
				if !frozenObserved.Load() {
					t.Errorf("isolateProcPropagation ran before cgroup.events reported frozen 1")
				}
				record("isolate")
				return nil
			},
			tryOffTreeAssemble: func(specs []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
				mountCallCount.Add(1)
				if !frozenObserved.Load() {
					t.Errorf("tryOffTreeAssemble ran before cgroup.events reported frozen 1")
				}
				record("offtree_einval")
				return -1, nil, unix.EINVAL
			},
			detachOldProc: func() error {
				mountCallCount.Add(1)
				record("detach_old_proc")
				return nil
			},
			attachOffTreeProc: func(int) error {
				t.Fatal("attachOffTreeProc should not run on EINVAL fallback")
				return nil
			},
			mountFreshProcFallback: func(int) error {
				mountCallCount.Add(1)
				record("mount_fresh_proc")
				return nil
			},
			applyFallbackSubmounts: func(specs []ProcSubmountSpec) ([]ExpectedProcSubmount, error) {
				mountCallCount.Add(1)
				record("apply_fallback_submounts")
				var exp []ExpectedProcSubmount
				for _, s := range specs {
					isDir := s.MountPoint == "/proc/acpi" || s.MountPoint == "/proc/bus" || s.MountPoint == "/proc/scsi" || s.MountPoint == "/proc/sys"
					exp = append(exp, ExpectedProcSubmount{Spec: s, IsDir: isDir})
				}
				return exp, nil
			},
			verifyPIDNamespaceMatch: func() error {
				record("verify_pidns")
				return nil
			},
		}

		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: 2 * time.Second,
		}, logr.Discard())
		if err != nil {
			t.Fatalf("FixupRestoredProcWithOptions failed: %v", err)
		}

		// Every step in timeline MUST have occurred while cgroup.freeze was still "1"!
		mu.Lock()
		gotTimeline := append([]string(nil), timeline...)
		mu.Unlock()
		if len(gotTimeline) < 6 {
			t.Fatalf("unexpectedly short timeline: %v", gotTimeline)
		}
		for _, entry := range gotTimeline {
			if !strings.HasSuffix(entry, ":freeze=1") {
				t.Fatalf("mount/verification step ran while cgroup was unfrozen: %s (timeline=%v)", entry, gotTimeline)
			}
		}

		// After verified completion, cgroup.freeze must be "0" and cgroup.kill untouched ("0").
		afterFreeze, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
		if strings.TrimSpace(string(afterFreeze)) != "0" {
			t.Fatalf("cgroup.freeze after completion = %q, want 0", string(afterFreeze))
		}
		afterKill, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.kill"))
		if strings.TrimSpace(string(afterKill)) != "0" {
			t.Fatalf("cgroup.kill after clean completion = %q, want 0", string(afterKill))
		}
	})

	t.Run("frozen 1 timeout fails closed via container cgroup.kill before any mount syscall", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)

		var anyMountCalled atomic.Bool
		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(preMountInfo)), nil
			},
			isolateProcPropagation: func() error {
				anyMountCalled.Store(true)
				return nil
			},
			tryOffTreeAssemble: func([]ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
				anyMountCalled.Store(true)
				return -1, nil, nil
			},
		}

		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: 35 * time.Millisecond,
		}, logr.Discard())
		if err == nil || !strings.Contains(err.Error(), "frozen 1") {
			t.Fatalf("expected frozen 1 timeout error, got %v", err)
		}
		if anyMountCalled.Load() {
			t.Fatal("mount syscalls must NEVER execute when cgroup.events never reaches frozen 1")
		}
		gotKill, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.kill"))
		if strings.TrimSpace(string(gotKill)) != "1" {
			t.Fatalf("expected leaf cgroup.kill=1 on freeze timeout, got %q", string(gotKill))
		}
	})

	t.Run("post-attach mountinfo mask verification failure triggers leaf cgroup.kill before unfreeze", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// Omit /proc/kcore mask AND mount /proc/sys rw in post-fixup mountinfo!
		const unmaskedPostMountInfo = `910 890 0:115 / / rw,relatime - overlay overlay rw
920 910 0:130 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw
927 920 0:130 /sys /proc/sys rw,nosuid,nodev,noexec,relatime - proc proc rw
`
		openIdx := 0
		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				openIdx++
				if openIdx == 1 {
					return io.NopCloser(strings.NewReader(preMountInfo)), nil
				}
				return io.NopCloser(strings.NewReader(unmaskedPostMountInfo)), nil
			},
			isolateProcPropagation: func() error { return nil },
			tryOffTreeAssemble:     func([]ProcSubmountSpec) (int, []ExpectedProcSubmount, error) { return -1, nil, unix.EINVAL },
			detachOldProc:          func() error { return nil },
			mountFreshProcFallback: func(int) error { return nil },
			applyFallbackSubmounts: func(specs []ProcSubmountSpec) ([]ExpectedProcSubmount, error) {
				return []ExpectedProcSubmount{
					{Spec: ProcSubmountSpec{MountPoint: "/proc/kcore", FSType: "mask", ReadOnly: true}, IsDir: false},
					{Spec: ProcSubmountSpec{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: true}, IsDir: true},
				}, nil
			},
			verifyPIDNamespaceMatch: func() error { return nil },
		}

		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: time.Second,
		}, logr.Discard())
		if err == nil || !strings.Contains(err.Error(), "post-attach /proc mask verification failed") {
			t.Fatalf("expected post-attach /proc mask verification failure, got %v", err)
		}
		gotKill, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.kill"))
		if strings.TrimSpace(string(gotKill)) != "1" {
			t.Fatalf("expected leaf cgroup.kill=1 after mask verification failure, got %q", string(gotKill))
		}
	})

	t.Run("targetCgroup == selfCgroup refuses safely without self-freezing or self-killing", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		origSelf := selfCgroupFilePath
		t.Cleanup(func() {
			activeProcFixupHooks = origHooks
			selfCgroupFilePath = origSelf
		})

		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)

		fakeSelf := filepath.Join(t.TempDir(), "self-same-cgroup")
		if err := os.WriteFile(fakeSelf, []byte("0::"+targetLeaf+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		selfCgroupFilePath = fakeSelf

		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				return io.NopCloser(strings.NewReader(preMountInfo)), nil
			},
		}

		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: 100 * time.Millisecond,
		}, logr.Discard())
		if !errors.Is(err, ErrRefuseSelfCgroupFreeze) && !errors.Is(err, ErrRefuseContainerCgroupKill) {
			t.Fatalf("expected self-cgroup refusal error, got %v", err)
		}
		gotFreeze, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
		if strings.TrimSpace(string(gotFreeze)) != "0" {
			t.Fatalf("self cgroup.freeze was modified to %q", string(gotFreeze))
		}
		gotKill, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.kill"))
		if strings.TrimSpace(string(gotKill)) != "0" {
			t.Fatalf("self cgroup.kill was modified to %q", string(gotKill))
		}
	})

	t.Run("partial off-tree MoveMount followed by EINVAL on /proc/sys closes mntFD and passes -1 to mountFreshProcFallback", func(t *testing.T) {
		const fakeProcMntFD = 701
		closedFDs := make(map[int]int)
		nextFD := 800

		makeOps := func(failFirstBeforeAttach bool) offTreeProcSyscalls {
			return offTreeProcSyscalls{
				fsopen: func(fsName string, _ int) (int, error) {
					nextFD++
					return nextFD, nil
				},
				fsconfigSetString: func(int, string, string) error { return nil },
				fsconfigCreate:    func(int) error { return nil },
				fsmount: func(fsfd int, _ int, _ int) (int, error) {
					if fsfd == 801 {
						return fakeProcMntFD, nil
					}
					nextFD++
					return nextFD, nil
				},
				fstatat: func(_ int, path string, st *unix.Stat_t, _ int) error {
					switch path {
					case "acpi", "sys":
						st.Mode = unix.S_IFDIR | 0o555
					default:
						st.Mode = unix.S_IFREG | 0o444
					}
					return nil
				},
				openTree: func(dfd int, fileName string, _ uint) (int, error) {
					if dfd == fakeProcMntFD && fileName == "sys" {
						return -1, unix.EINVAL
					}
					nextFD++
					return nextFD, nil
				},
				mountSetattr: func(int, string, uint, *unix.MountAttr) error { return nil },
				moveMount: func(_ int, _ string, toDirfd int, toPath string, _ int) error {
					if failFirstBeforeAttach && toDirfd == fakeProcMntFD && toPath == "acpi" {
						return unix.EINVAL
					}
					return nil
				},
				close: func(fd int) error {
					closedFDs[fd]++
					return nil
				},
			}
		}

		// 1. When MoveMount fails BEFORE any submount was attached (attachedAny == false),
		//    mntFD remains open and reusable by mountFreshProcFallback.
		specs := []ProcSubmountSpec{
			{MountPoint: "/proc/acpi", FSType: "tmpfs", ReadOnly: true},
			{MountPoint: "/proc/sys", FSType: "proc", ReadOnly: true},
		}
		gotFD, gotExp, gotErr := tryOffTreeProcAssembleWithOps(specs, makeOps(true))
		if !errors.Is(gotErr, unix.EINVAL) || gotFD != fakeProcMntFD || gotExp != nil {
			t.Fatalf("unpopulated EINVAL: got (%d, %v, %v), want (%d, nil, EINVAL)", gotFD, gotExp, gotErr, fakeProcMntFD)
		}
		if closedFDs[fakeProcMntFD] != 0 {
			t.Fatalf("expected unpopulated mntFD %d to remain open, closed count=%d", fakeProcMntFD, closedFDs[fakeProcMntFD])
		}

		// 2. When /proc/acpi MoveMount succeeded (attachedAny == true) and /proc/sys OpenTree
		//    returns EINVAL, mntFD MUST be closed and -1 returned so fallback mounts a clean procfs!
		closedFDs = make(map[int]int)
		nextFD = 800
		gotFD2, gotExp2, gotErr2 := tryOffTreeProcAssembleWithOps(specs, makeOps(false))
		if !errors.Is(gotErr2, unix.EINVAL) || gotFD2 != -1 || gotExp2 != nil {
			t.Fatalf("partially populated EINVAL: got (%d, %v, %v), want (-1, nil, EINVAL)", gotFD2, gotExp2, gotErr2)
		}
		if closedFDs[fakeProcMntFD] != 1 {
			t.Fatalf("expected partially populated mntFD %d closed exactly once, got %d", fakeProcMntFD, closedFDs[fakeProcMntFD])
		}

		// 3. End-to-end FixupRestoredProcWithOptions check: mountFreshProcFallback receives -1.
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		_ = os.WriteFile(filepath.Join(cgBase, targetLeaf, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644)

		closedFDs = make(map[int]int)
		nextFD = 800
		fallbackFD := -999
		openIdx := 0
		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				openIdx++
				if openIdx == 1 {
					return io.NopCloser(strings.NewReader(preMountInfo)), nil
				}
				return io.NopCloser(strings.NewReader(validPostMountInfo)), nil
			},
			isolateProcPropagation: func() error { return nil },
			tryOffTreeAssemble: func(sp []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
				return tryOffTreeProcAssembleWithOps(sp, makeOps(false))
			},
			detachOldProc: func() error { return nil },
			attachOffTreeProc: func(int) error {
				t.Fatal("attachOffTreeProc must not be called on partial off-tree failure")
				return nil
			},
			mountFreshProcFallback: func(fd int) error {
				fallbackFD = fd
				return nil
			},
			applyFallbackSubmounts: func(sp []ProcSubmountSpec) ([]ExpectedProcSubmount, error) {
				var exp []ExpectedProcSubmount
				for _, s := range sp {
					isDir := s.MountPoint == "/proc/acpi" || s.MountPoint == "/proc/bus" || s.MountPoint == "/proc/scsi" || s.MountPoint == "/proc/sys"
					exp = append(exp, ExpectedProcSubmount{Spec: s, IsDir: isDir})
				}
				return exp, nil
			},
			verifyPIDNamespaceMatch: func() error { return nil },
		}
		if err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: time.Second,
		}, logr.Discard()); err != nil {
			t.Fatalf("FixupRestoredProcWithOptions failed: %v", err)
		}
		if fallbackFD != -1 {
			t.Fatalf("mountFreshProcFallback received mntFD=%d, want -1 after partial MoveMount", fallbackFD)
		}
	})
}

func TestFreezeCgroupAndWaitToleratesZeroByteEventsAndFailsClosedOnTimeout(t *testing.T) {
	t.Run("transient zero-byte cgroup.events retries until frozen 1 arrives", func(t *testing.T) {
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)
		eventsPath := filepath.Join(leafDir, "cgroup.events")
		if err := os.WriteFile(eventsPath, nil, 0o644); err != nil {
			t.Fatal(err)
		}

		stop := make(chan struct{})
		defer close(stop)
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				raw, _ := os.ReadFile(filepath.Join(leafDir, "cgroup.freeze"))
				if strings.TrimSpace(string(raw)) == "1" {
					time.Sleep(12 * time.Millisecond)
					tmp := filepath.Join(leafDir, ".cgroup.events.tmp")
					if err := os.WriteFile(tmp, []byte("populated 1\nfrozen 1\n"), 0o644); err == nil {
						_ = os.Rename(tmp, eventsPath)
					}
					return
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()

		unfreeze, err := FreezeCgroupAndWait(context.Background(), cgBase, targetLeaf, 2*time.Second)
		if err != nil {
			t.Fatalf("FreezeCgroupAndWait failed on transient 0-byte cgroup.events: %v", err)
		}
		if err := unfreeze(); err != nil {
			t.Fatalf("unfreeze failed: %v", err)
		}
	})

	t.Run("persistent zero-byte cgroup.events fails closed on timeout", func(t *testing.T) {
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		leafDir := filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(leafDir, "cgroup.events"), nil, 0o644); err != nil {
			t.Fatal(err)
		}

		unfreeze, err := FreezeCgroupAndWait(context.Background(), cgBase, targetLeaf, 25*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "frozen 1") {
			t.Fatalf("expected timeout waiting for frozen 1 on persistent empty cgroup.events, got %v", err)
		}
		if unfreeze != nil {
			_ = unfreeze()
		}
	})
}

func TestMergeAndVerifyProcSubmountsSysrqTriggerMaskUpgrade(t *testing.T) {
	findSpec := func(specs []ProcSubmountSpec, mp string) (ProcSubmountSpec, bool) {
		for _, s := range specs {
			if s.MountPoint == mp {
				return s, true
			}
		}
		return ProcSubmountSpec{}, false
	}

	// 1. Omitted from captured mountinfo -> injected as ProcSubmountDevNullMask (/null, ro).
	mergedOmitted := MergeBaselineProcSubmounts([]ProcSubmountSpec{
		{MountPoint: "/proc/sys", FSType: "proc", Root: "/sys", ReadOnly: true},
	})
	gotOmitted, ok := findSpec(mergedOmitted, "/proc/sysrq-trigger")
	if !ok {
		t.Fatalf("expected /proc/sysrq-trigger in MergeBaselineProcSubmounts when omitted, got %+v", mergedOmitted)
	}
	if gotOmitted.FSType != ProcSubmountDevNullMask || gotOmitted.Root != "/null" || !gotOmitted.ReadOnly {
		t.Fatalf("/proc/sysrq-trigger spec = %+v, want FSType=%q Root=/null ReadOnly=true", gotOmitted, ProcSubmountDevNullMask)
	}

	// 2. Captured as OCI readonlyPaths proc entry (ro or rw) -> upgraded to ProcSubmountDevNullMask.
	for _, ro := range []bool{false, true} {
		mergedUpgraded := MergeBaselineProcSubmounts([]ProcSubmountSpec{
			{MountPoint: "/proc/sysrq-trigger", FSType: "proc", Root: "/sysrq-trigger", ReadOnly: ro},
		})
		gotUpgraded, found := findSpec(mergedUpgraded, "/proc/sysrq-trigger")
		if !found {
			t.Fatalf("missing /proc/sysrq-trigger for captured ro=%t", ro)
		}
		if gotUpgraded.FSType != ProcSubmountDevNullMask || gotUpgraded.Root != "/null" || !gotUpgraded.ReadOnly {
			t.Fatalf("captured proc /proc/sysrq-trigger (ro=%t) was not upgraded: got %+v", ro, gotUpgraded)
		}
	}

	expected := []ExpectedProcSubmount{
		{Spec: gotOmitted, IsDir: false},
	}

	// 3. VerifyProcSubmounts fails closed when /proc/sysrq-trigger is missing, unmasked procfs, or writable non-/dev/null.
	if err := VerifyProcSubmounts(nil, expected); err == nil || !strings.Contains(err.Error(), "/proc/sysrq-trigger") {
		t.Fatalf("expected missing /proc/sysrq-trigger to fail closed, got %v", err)
	}
	if err := VerifyProcSubmounts([]ProcSubmountSpec{
		{MountPoint: "/proc/sysrq-trigger", FSType: "proc", Root: "/sysrq-trigger", ReadOnly: true},
	}, expected); err == nil || !strings.Contains(err.Error(), "remained an unmasked procfs entry") {
		t.Fatalf("expected unmasked procfs /proc/sysrq-trigger to fail closed, got %v", err)
	}
	if err := VerifyProcSubmounts([]ProcSubmountSpec{
		{MountPoint: "/proc/sysrq-trigger", FSType: "tmpfs", Root: "/writable-file", ReadOnly: false},
	}, expected); err == nil || !strings.Contains(err.Error(), "neither read-only nor backed by /dev/null") {
		t.Fatalf("expected writable non-/dev/null /proc/sysrq-trigger to fail closed, got %v", err)
	}

	// 4. VerifyProcSubmounts succeeds when /proc/sysrq-trigger is masked with /dev/null.
	if err := VerifyProcSubmounts([]ProcSubmountSpec{
		{MountPoint: "/proc/sysrq-trigger", FSType: "tmpfs", Root: "/null", ReadOnly: true},
	}, expected); err != nil {
		t.Fatalf("VerifyProcSubmounts rejected valid /dev/null mask on /proc/sysrq-trigger: %v", err)
	}
}

func TestFixupRestoredProcWithOptionsFreezesSiblingAndEphemeralPodLeafCgroups(t *testing.T) {
	setupPodSlice := func(t *testing.T) (cgBase, targetLeaf, sidecarDir, ephemeralDir, pauseDir, selfDir string) {
		t.Helper()
		cgBase, targetLeaf = setupFakeProcFixupCgroup(t)
		_ = os.WriteFile(filepath.Join(cgBase, targetLeaf, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644)

		podSliceDir := filepath.Dir(filepath.Join(cgBase, targetLeaf))
		makeLeaf := func(name, procs string, frozenEvents bool) string {
			dir := filepath.Join(podSliceDir, name)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(procs), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("0\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			ev := "populated 1\nfrozen 0\n"
			if frozenEvents {
				ev = "populated 1\nfrozen 1\n"
			}
			if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte(ev), 0o644); err != nil {
				t.Fatal(err)
			}
			return dir
		}

		sidecarDir = makeLeaf("cri-containerd-sidecar111.scope", "51001\n", true)
		ephemeralDir = makeLeaf("cri-containerd-ephemeral222.scope", "51002\n", true)
		pauseDir = makeLeaf("cri-containerd-pause-sandbox.scope", "51003\n", false)
		selfDir = makeLeaf("cri-containerd-agent-self.scope", strconv.Itoa(os.Getpid())+"\n", false)
		selfByPathDir := makeLeaf("cri-containerd-agent-self-path.scope", "51004\n", false)
		selfByPathRel := "/" + strings.TrimPrefix(strings.TrimPrefix(selfByPathDir, cgBase), "/")
		fakeSelfCgFile := filepath.Join(t.TempDir(), "self-cgroup")
		if err := os.WriteFile(fakeSelfCgFile, []byte("0::"+selfByPathRel+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		origSelfCgPath := selfCgroupFilePath
		selfCgroupFilePath = fakeSelfCgFile
		t.Cleanup(func() { selfCgroupFilePath = origSelfCgPath })
		return cgBase, targetLeaf, sidecarDir, ephemeralDir, pauseDir, selfDir
	}

	readTrim := func(t *testing.T, path string) string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return strings.TrimSpace(string(b))
	}

	const preMountInfo = "" +
		"910 890 0:115 / / rw,relatime - overlay overlay rw\n" +
		"920 910 0:130 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw\n" +
		"921 920 0:131 / /proc/acpi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"922 920 0:132 / /proc/bus ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"923 920 0:117 /null /proc/kcore ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"924 920 0:117 /null /proc/keys ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"925 920 0:117 /null /proc/sched_debug ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"926 920 0:133 / /proc/scsi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"927 920 0:130 /sys /proc/sys ro,nosuid,nodev,noexec,relatime - proc proc rw\n" +
		"928 920 0:117 /null /proc/sysrq-trigger ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"929 920 0:117 /null /proc/timer_list ro,nosuid,noexec - tmpfs tmpfs rw\n"

	t.Run("freezes sibling and ephemeral leaf cgroups before detach and thaws on success while skipping pause and self", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf, sidecarDir, ephemeralDir, pauseDir, selfDir := setupPodSlice(t)
		targetDir := filepath.Join(cgBase, targetLeaf)

		var sawFrozenDuringDetach bool
		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned:       func() bool { return false },
			openMountInfo:          func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(preMountInfo)), nil },
			isolateProcPropagation: func() error { return nil },
			tryOffTreeAssemble: func(sp []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
				var exp []ExpectedProcSubmount
				for _, s := range sp {
					isDir := s.MountPoint == "/proc/acpi" || s.MountPoint == "/proc/bus" || s.MountPoint == "/proc/fs" ||
						s.MountPoint == "/proc/irq" || s.MountPoint == "/proc/scsi" || s.MountPoint == "/proc/sys"
					exp = append(exp, ExpectedProcSubmount{Spec: s, IsDir: isDir})
				}
				return 99, exp, nil
			},
			detachOldProc: func() error {
				if readTrim(t, filepath.Join(targetDir, "cgroup.freeze")) != "1" {
					t.Fatalf("target cgroup not frozen during detachOldProc")
				}
				if readTrim(t, filepath.Join(sidecarDir, "cgroup.freeze")) != "1" {
					t.Fatalf("sidecar cgroup not frozen during detachOldProc")
				}
				if readTrim(t, filepath.Join(ephemeralDir, "cgroup.freeze")) != "1" {
					t.Fatalf("ephemeral cgroup not frozen during detachOldProc")
				}
				if readTrim(t, filepath.Join(pauseDir, "cgroup.freeze")) != "0" {
					t.Fatalf("pause sandbox cgroup must not be frozen")
				}
				if readTrim(t, filepath.Join(selfDir, "cgroup.freeze")) != "0" {
					t.Fatalf("self cgroup must never be frozen")
				}
				sawFrozenDuringDetach = true
				return nil
			},
			attachOffTreeProc:       func(int) error { return nil },
			verifyPIDNamespaceMatch: func() error { return nil },
		}

		if err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: time.Second,
		}, logr.Discard()); err != nil {
			t.Fatalf("FixupRestoredProcWithOptions failed: %v", err)
		}
		if !sawFrozenDuringDetach {
			t.Fatal("detachOldProc hook did not run")
		}
		for name, dir := range map[string]string{
			"target":    targetDir,
			"sidecar":   sidecarDir,
			"ephemeral": ephemeralDir,
		} {
			if got := readTrim(t, filepath.Join(dir, "cgroup.freeze")); got != "0" {
				t.Fatalf("%s cgroup.freeze after completion = %q, want 0", name, got)
			}
		}
	})

	t.Run("thaws sibling cgroups on failure while writing cgroup.kill only to target workload leaf", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf, sidecarDir, ephemeralDir, _, _ := setupPodSlice(t)
		targetDir := filepath.Join(cgBase, targetLeaf)
		hostCgFD, err := os.Open(cgBase)
		if err != nil {
			t.Fatal(err)
		}
		defer hostCgFD.Close()

		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned:       func() bool { return false },
			openMountInfo:          func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(preMountInfo)), nil },
			isolateProcPropagation: func() error { return nil },
			tryOffTreeAssemble:     func([]ProcSubmountSpec) (int, []ExpectedProcSubmount, error) { return 99, nil, nil },
			detachOldProc:          func() error { return nil },
			attachOffTreeProc:      func(int) error { return errors.New("simulated attach failure") },
		}

		err = FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroup:    hostCgFD,
			FreezeTimeout: time.Second,
		}, logr.Discard())
		if err == nil || !strings.Contains(err.Error(), "simulated attach failure") {
			t.Fatalf("expected simulated attach failure, got %v", err)
		}
		if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
			t.Fatalf("target cgroup.kill = %q, want 1 on failure", got)
		}
		for name, dir := range map[string]string{"sidecar": sidecarDir, "ephemeral": ephemeralDir} {
			if got := readTrim(t, filepath.Join(dir, "cgroup.freeze")); got != "0" {
				t.Fatalf("%s cgroup.freeze after failure = %q, want 0", name, got)
			}
			if got := readTrim(t, filepath.Join(dir, "cgroup.kill")); got != "0" {
				t.Fatalf("%s cgroup.kill = %q, want 0 (must not kill healthy sibling containers)", name, got)
			}
		}
	})
}

func TestEnsureRestoredProcAlignedHostThawRecoveryAndPreFrozenPreservation(t *testing.T) {
	readTrim := func(t *testing.T, path string) string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return strings.TrimSpace(string(b))
	}

	setupHostFixture := func(t *testing.T) (
		procRoot string,
		workloadPID int,
		cgBase string,
		targetDir string,
		sandboxDir string,
		sidecarDir string,
		preFrozenDir string,
	) {
		t.Helper()
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		targetDir = filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.procs"), []byte("60001\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		podSliceDir := filepath.Dir(targetDir)
		makeScope := func(name, freezeVal, procs string) string {
			dir := filepath.Join(podSliceDir, name)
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

		// Real GKE containerd Pod sandbox scope naming (64-hex container ID without "pause" prefix).
		sandboxDir = makeScope("cri-containerd-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.scope", "0", "60002")
		sidecarDir = makeScope("cri-containerd-sidecar.scope", "0", "60003")
		preFrozenDir = makeScope("cri-containerd-prefrozen.scope", "1", "60004")

		procRoot = filepath.Join(t.TempDir(), "proc")
		workloadPID = 4242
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
		return procRoot, workloadPID, cgBase, targetDir, sandboxDir, sidecarDir, preFrozenDir
	}

	t.Run("host thaw recovery thaws target, sidecar, and sandbox scopes on child SIGKILL while preserving pre-frozen sibling", func(t *testing.T) {
		for _, mode := range []string{"self_sigkill", "ctx_cancel_sigkill"} {
			t.Run(mode, func(t *testing.T) {
				procRoot, workloadPID, cgBase, targetDir, sandboxDir, sidecarDir, preFrozenDir := setupHostFixture(t)

				origHostCg := hostCgroupRootForProcFixup
				origCmdFn := procFixupCommandInNamespacesFunc
				t.Cleanup(func() {
					hostCgroupRootForProcFixup = origHostCg
					procFixupCommandInNamespacesFunc = origCmdFn
				})
				hostCgroupRootForProcFixup = cgBase

				readyMarker := filepath.Join(t.TempDir(), "child-froze-scopes")
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				if mode == "ctx_cancel_sigkill" {
					go func() {
						deadline := time.Now().Add(5 * time.Second)
						for time.Now().Before(deadline) {
							if _, err := os.Stat(readyMarker); err == nil {
								cancel()
								return
							}
							time.Sleep(5 * time.Millisecond)
						}
					}()
				}

				procFixupCommandInNamespacesFunc = func(cCtx context.Context, _ int, mountNS *os.File, _, _ string) (*exec.Cmd, func(), error) {
					script := `set -eu
printf '1\n' > "$TARGET_DIR/cgroup.freeze"
printf '1\n' > "$SANDBOX_DIR/cgroup.freeze"
printf '1\n' > "$SIDECAR_DIR/cgroup.freeze"
: > "$READY_MARKER"
if [ "$KILL_MODE" = "self_sigkill" ]; then
  kill -9 $$
fi
sleep 60
`
					cmd := exec.CommandContext(cCtx, "sh", "-c", script)
					SetProcessGroupCancellation(cmd, 500*time.Millisecond)
					_ = InheritFile(cmd, mountNS)
					cmd.Env = append(os.Environ(),
						"TARGET_DIR="+targetDir,
						"SANDBOX_DIR="+sandboxDir,
						"SIDECAR_DIR="+sidecarDir,
						"READY_MARKER="+readyMarker,
						"KILL_MODE="+mode,
					)
					return cmd, func() {}, nil
				}

				err := EnsureRestoredProcAligned(ctx, procRoot, workloadPID, "/bin/sh", logr.Discard())
				if err == nil {
					t.Fatal("expected EnsureRestoredProcAligned error when child helper dies via SIGKILL")
				}
				if _, stErr := os.Stat(readyMarker); stErr != nil {
					t.Fatalf("child helper never froze scopes before exit: %v (err=%v)", stErr, err)
				}

				// Target workload cgroup must have received cgroup.kill=1, and then been thawed to 0!
				if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
					t.Fatalf("target cgroup.kill = %q, want 1", got)
				}
				if got := readTrim(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
					t.Fatalf("target cgroup.freeze = %q, want 0 after host thaw recovery", got)
				}

				// Non-pre-frozen sandbox and sidecar scopes must be thawed (0) and NOT killed (0)!
				for name, dir := range map[string]string{"sandbox": sandboxDir, "sidecar": sidecarDir} {
					if got := readTrim(t, filepath.Join(dir, "cgroup.freeze")); got != "0" {
						t.Fatalf("%s cgroup.freeze = %q, want 0 after host thaw recovery", name, got)
					}
					if got := readTrim(t, filepath.Join(dir, "cgroup.kill")); got != "0" {
						t.Fatalf("%s cgroup.kill = %q, want 0", name, got)
					}
				}

				// Pre-frozen sibling leaf cgroup must remain frozen ("1")!
				if got := readTrim(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
					t.Fatalf("pre-frozen sibling cgroup.freeze = %q, want 1 preserved", got)
				}
				if got := readTrim(t, filepath.Join(preFrozenDir, "cgroup.kill")); got != "0" {
					t.Fatalf("pre-frozen sibling cgroup.kill = %q, want 0", got)
				}
			})
		}
	})

	t.Run("normal completion waits for pre-frozen sibling frozen=1 barrier and preserves cgroup.freeze=1", func(t *testing.T) {
		procRoot, workloadPID, cgBase, targetDir, sandboxDir, sidecarDir, preFrozenDir := setupHostFixture(t)
		targetLeaf := "/" + strings.TrimPrefix(strings.TrimPrefix(targetDir, cgBase), "/")

		// Start preFrozenDir with cgroup.freeze=1 and cgroup.events frozen=0, flipping to
		// frozen=1 asynchronously to prove FreezeSiblingPodLeafCgroupsAtFD still waits!
		if err := os.WriteFile(filepath.Join(preFrozenDir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var preFrozenSettled atomic.Bool
		go func() {
			time.Sleep(25 * time.Millisecond)
			tmp := filepath.Join(preFrozenDir, ".cgroup.events.tmp")
			if err := os.WriteFile(tmp, []byte("populated 1\nfrozen 1\n"), 0o644); err == nil {
				preFrozenSettled.Store(true)
				_ = os.Rename(tmp, filepath.Join(preFrozenDir, "cgroup.events"))
			}
		}()

		thawSibs, err := FreezeSiblingPodLeafCgroups(context.Background(), cgBase, targetLeaf, 2*time.Second)
		if err != nil {
			t.Fatalf("FreezeSiblingPodLeafCgroups failed: %v", err)
		}
		if !preFrozenSettled.Load() {
			t.Fatal("FreezeSiblingPodLeafCgroups returned before pre-frozen sibling reached cgroup.events frozen 1")
		}
		for name, dir := range map[string]string{
			"sandbox":   sandboxDir,
			"sidecar":   sidecarDir,
			"preFrozen": preFrozenDir,
		} {
			if got := readTrim(t, filepath.Join(dir, "cgroup.freeze")); got != "1" {
				t.Fatalf("%s cgroup.freeze while frozen = %q, want 1", name, got)
			}
		}
		if err := thawSibs(); err != nil {
			t.Fatalf("thawSibs failed: %v", err)
		}
		if got := readTrim(t, filepath.Join(sandboxDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sandbox cgroup.freeze after thawSibs = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sidecar cgroup.freeze after thawSibs = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
			t.Fatalf("pre-frozen sibling cgroup.freeze after thawSibs = %q, want 1 preserved", got)
		}

		// Now verify end-to-end EnsureRestoredProcAligned normal completion also preserves preFrozenDir=1!
		origHostCg := hostCgroupRootForProcFixup
		origCmdFn := procFixupCommandInNamespacesFunc
		t.Cleanup(func() {
			hostCgroupRootForProcFixup = origHostCg
			procFixupCommandInNamespacesFunc = origCmdFn
		})
		hostCgroupRootForProcFixup = cgBase

		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		procFixupCommandInNamespacesFunc = func(cCtx context.Context, _ int, mountNS *os.File, _, _ string) (*exec.Cmd, func(), error) {
			// Simulate successful /proc alignment by hardlinking ns/pid onto root/proc/1/ns/pid.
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
			t.Fatalf("EnsureRestoredProcAligned normal completion failed: %v", err)
		}
		if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
			t.Fatalf("target cgroup.kill on normal completion = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("target cgroup.freeze on normal completion = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(sandboxDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sandbox cgroup.freeze on normal completion = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(sidecarDir, "cgroup.freeze")); got != "0" {
			t.Fatalf("sidecar cgroup.freeze on normal completion = %q, want 0", got)
		}
		if got := readTrim(t, filepath.Join(preFrozenDir, "cgroup.freeze")); got != "1" {
			t.Fatalf("pre-frozen sibling cgroup.freeze on normal completion = %q, want 1 preserved", got)
		}
	})
}

func makeTestProcStatLine(pid int, comm, state string, ppid, exitCodeWaitStatus int) string {
	return makeTestProcStatLineFull(pid, comm, state, ppid, 1, exitCodeWaitStatus)
}

func makeTestProcStatLineFull(pid int, comm, state string, ppid, numThreads, exitCodeWaitStatus int, extraTrailingFields ...string) string {
	// Linux /proc/<pid>/stat has 50 space-separated fields after "(comm) ":
	// fields[0]=state, fields[1]=ppid, fields[17]=num_threads (field 20),
	// ..., fields[49]=exit_code (field 52).
	fields := make([]string, 50, 50+len(extraTrailingFields))
	fields[0] = state
	fields[1] = strconv.Itoa(ppid)
	for i := 2; i < 49; i++ {
		fields[i] = "0"
	}
	fields[17] = strconv.Itoa(numThreads)
	fields[49] = strconv.Itoa(exitCodeWaitStatus)
	fields = append(fields, extraTrailingFields...)
	return fmt.Sprintf("%d (%s) %s\n", pid, comm, strings.Join(fields, " "))
}

func TestInspectProcExitStatus(t *testing.T) {
	procRoot := t.TempDir()
	writeStat := func(pid int, content string) {
		t.Helper()
		dir := filepath.Join(procRoot, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeStat(101, makeTestProcStatLine(101, "python3 (worker)", "Z", 500, 0))
	writeStat(102, makeTestProcStatLine(102, "worker", "X", 500, 0))
	writeStat(103, makeTestProcStatLine(103, "worker", "Z", 500, 4<<8))
	writeStat(104, makeTestProcStatLine(104, "worker", "Z", 500, int(syscall.SIGKILL)))
	writeStat(105, makeTestProcStatLine(105, "worker", "Z", 500, int(syscall.SIGSEGV)|0x80))
	writeStat(106, makeTestProcStatLine(106, "worker", "S", 500, 0))
	writeStat(107, "107 (short) Z 500 0 0 0\n")
	writeStat(108, makeTestProcStatLineFull(108, "pthread_leader", "Z", 500, 2, 0))
	writeStat(109, makeTestProcStatLineFull(109, "future_kernel_nonzero", "Z", 500, 1, 1<<8, "0"))
	writeStat(110, makeTestProcStatLineFull(110, "future_kernel_zero", "Z", 500, 1, 0, "999"))

	t.Run("zombie exit 0 with matching PPID is confirmed clean exit 0", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 101, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if !st.ExitedCleanlyZero() || st.State != "Z" || st.NumThreads != 1 {
			t.Fatalf("got %+v, want ExitedCleanlyZero=true state=Z numThreads=1", st)
		}
	})

	t.Run("dead X exit 0 is confirmed clean exit 0", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 102, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if !st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want ExitedCleanlyZero=true", st)
		}
	})

	t.Run("zombie non-zero exit code fails ExitedCleanlyZero", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 103, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if !st.Known || !st.Exited || st.ExitCode != 4 || st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want Known=true Exited=true ExitCode=4 ExitedCleanlyZero=false", st)
		}
	})

	t.Run("zombie SIGKILL fails ExitedCleanlyZero", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 104, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if !st.Known || !st.Signaled || st.Signal != syscall.SIGKILL || st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want Signaled=true SIGKILL ExitedCleanlyZero=false", st)
		}
	})

	t.Run("zombie SIGSEGV with core dump bit fails ExitedCleanlyZero", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 105, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if !st.Known || !st.Signaled || st.Signal != syscall.SIGSEGV || st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want Signaled=true SIGSEGV ExitedCleanlyZero=false", st)
		}
	})

	t.Run("live sleeping process with exit_code 0 returns Known=false", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 106, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if st.Known || st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want Known=false ExitedCleanlyZero=false for live process", st)
		}
	})

	t.Run("zombie exit 0 with mismatched PPID fails PID reuse guard", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 101, 999)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if st.Known || st.ExitedCleanlyZero() {
			t.Fatalf("got %+v, want Known=false when PPID mismatches", st)
		}
	})

	t.Run("truncated stat line returns error", func(t *testing.T) {
		if _, err := InspectProcExitStatus(procRoot, 107, 500); err == nil {
			t.Fatal("expected error for truncated stat line")
		}
	})

	t.Run("zombie with num_threads > 1 (pthread_exit leader) returns Known=false", func(t *testing.T) {
		st, err := InspectProcExitStatus(procRoot, 108, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if st.Known || st.ExitedCleanlyZero() || st.NumThreads != 2 {
			t.Fatalf("got %+v, want Known=false ExitedCleanlyZero=false NumThreads=2 when num_threads > 1", st)
		}
	})

	t.Run("53-field stat line reads fields[49] rather than last field", func(t *testing.T) {
		stNonZero, err := InspectProcExitStatus(procRoot, 109, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus(109): %v", err)
		}
		if !stNonZero.Known || !stNonZero.Exited || stNonZero.ExitCode != 1 || stNonZero.ExitedCleanlyZero() {
			t.Fatalf("53-field non-zero field 52: got %+v, want ExitCode=1 ExitedCleanlyZero=false", stNonZero)
		}
		stZero, err := InspectProcExitStatus(procRoot, 110, 500)
		if err != nil {
			t.Fatalf("InspectProcExitStatus(110): %v", err)
		}
		if !stZero.ExitedCleanlyZero() {
			t.Fatalf("53-field zero field 52: got %+v, want ExitedCleanlyZero=true", stZero)
		}
	})
}

func TestEnsureRestoredProcAlignedCleanExitZeroMatrix(t *testing.T) {
	readTrim := func(t *testing.T, path string) string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		return strings.TrimSpace(string(b))
	}

	const (
		workloadPID    = 4242
		placeholderPID = 4200
	)

	setupFixture := func(t *testing.T) (procRoot, pidDir, cgBase, targetDir, markerDir string) {
		t.Helper()
		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		targetDir = filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.procs"), []byte("4242\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		markerDir = filepath.Join(t.TempDir(), "frozen-markers")
		origHostCg := hostCgroupRootForProcFixup
		origMarkerDir := FrozenPodSlicesMarkerDir
		origCmdFn := procFixupCommandInNamespacesFunc
		t.Cleanup(func() {
			hostCgroupRootForProcFixup = origHostCg
			FrozenPodSlicesMarkerDir = origMarkerDir
			procFixupCommandInNamespacesFunc = origCmdFn
		})
		hostCgroupRootForProcFixup = cgBase
		FrozenPodSlicesMarkerDir = markerDir

		procRoot = filepath.Join(t.TempDir(), "proc")
		pidDir = filepath.Join(procRoot, strconv.Itoa(workloadPID))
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
		return procRoot, pidDir, cgBase, targetDir, markerDir
	}

	setShellCmd := func(script string) {
		procFixupCommandInNamespacesFunc = func(cCtx context.Context, _ int, mountNS *os.File, _, _ string) (*exec.Cmd, func(), error) {
			cmd := exec.CommandContext(cCtx, "sh", "-c", script)
			SetProcessGroupCancellation(cmd, 500*time.Millisecond)
			_ = InheritFile(cmd, mountNS)
			return cmd, func() {}, nil
		}
	}

	// Case 1: ENOENT/ESRCH + verified exit 0 -> PASS without killing cgroup.
	t.Run("case1_ENOENT_and_exit_0_passes", func(t *testing.T) {
		t.Run("pre_check_zombie_root_ENOENT", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			// Real Linux kernel behavior on zombie: ns/pid exists, root returns ENOENT.
			if err := os.RemoveAll(filepath.Join(pidDir, "root")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on pre_check zombie ENOENT, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
		})

		t.Run("open_mnt_ns_ENOENT_zombie_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, markerDir := setupFixture(t)
			if err := os.Remove(filepath.Join(pidDir, "ns", "mnt")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on open ns/mnt ENOENT, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
			if entries, _ := os.ReadDir(markerDir); len(entries) != 0 {
				t.Fatalf("expected freeze marker cleaned up, found %d entries", len(entries))
			}
		})

		t.Run("nsrestore_exit_75_proc_gone_with_zombie_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("exit %d", ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on nsrestore exit %d, got %v", ExitCodeRestoredProcGone, err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
				t.Fatalf("cgroup.freeze = %q, want 0", got)
			}
		})

		t.Run("nsenter_stderr_ENOENT_on_proc_ns_mnt_with_zombie_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("echo 'nsenter: cannot open /host/proc/%d/ns/mnt: No such file or directory' >&2; exit 1", workloadPID))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on nsenter ENOENT, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
		})

		t.Run("nsenter_stderr_ESRCH_reaped_proc_verified_by_CRI_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			// Simulate process being reaped during nsenter invocation.
			setShellCmd(fmt.Sprintf("rm -rf %q; echo 'nsenter: cannot open /proc/%d/ns/pid: No such process' >&2; exit 1", pidDir, workloadPID))
			var criCalled atomic.Bool
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
				VerifyContainerCleanExitZero: func(context.Context) (bool, error) {
					criCalled.Store(true)
					return true, nil
				},
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass via CRI fallback on ESRCH, got %v", err)
			}
			if !criCalled.Load() {
				t.Fatal("expected CRI exit-0 fallback to be consulted after /proc/<pid> disappeared")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
		})

		t.Run("post_check_zombie_ENOENT_with_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			// Simulate workload becoming zombie right as nsrestore finishes: root disappears.
			setShellCmd(fmt.Sprintf("rm -rf %q; exit 0", filepath.Join(pidDir, "root")))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on post_check zombie ENOENT, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0", got)
			}
		})

		t.Run("nsrestore_SIGKILL_window_from_dying_pid_ns_with_verified_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			// Simulate Linux zap_pid_ns_processes() sending SIGKILL to nsrestore
			// after freezing the target cgroup while PID 1 exited cleanly with 0.
			setShellCmd(fmt.Sprintf("printf '1\\n' > %q; kill -9 $$", filepath.Join(targetDir, "cgroup.freeze")))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err != nil {
				t.Fatalf("expected clean exit-0 pass on SIGKILL window with verified exit 0, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "0" {
				t.Fatalf("cgroup.kill = %q, want 0 on verified clean exit-0 SIGKILL window", got)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.freeze")); got != "0" {
				t.Fatalf("cgroup.freeze = %q, want 0 thawed by host recovery guard", got)
			}
		})
	})

	// Case 2: ENOENT/ESRCH + non-zero exit or signal kill -> FAIL CLOSED.
	t.Run("case2_ENOENT_and_nonzero_exit_fails_closed", func(t *testing.T) {
		t.Run("zombie_exit_code_1", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 1<<8)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("exit %d", ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
				// Even if CRI fallback were misconfigured to return true, /proc/<pid>/stat
				// authoritatively reports non-zero exit so CRI must NOT override it.
				VerifyContainerCleanExitZero: func(context.Context) (bool, error) {
					t.Fatal("CRI fallback must not be called when /proc/<pid>/stat is readable")
					return true, nil
				},
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error for non-zero exit code 1")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1 on fail-closed non-zero exit", got)
			}
		})

		t.Run("zombie_killed_by_SIGKILL", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, int(syscall.SIGKILL))), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("exit %d", ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error for SIGKILLed workload")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("reaped_proc_CRI_reports_nonzero_exit", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			setShellCmd(fmt.Sprintf("rm -rf %q; exit %d", pidDir, ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
				VerifyContainerCleanExitZero: func(context.Context) (bool, error) {
					return false, nil
				},
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when CRI reports non-zero exit")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("nsrestore_SIGKILL_with_nonzero_exit_fails_closed", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 2<<8)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd("kill -9 $$")
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when SIGKILLed nsrestore sees non-zero exit")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})
	})

	// Case 3: ENOENT/ESRCH + unknown/unconfirmed exit status -> FAIL CLOSED.
	t.Run("case3_ENOENT_and_unknown_exit_status_fails_closed", func(t *testing.T) {
		t.Run("reaped_proc_without_CRI_verifier", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			setShellCmd(fmt.Sprintf("rm -rf %q; exit %d", pidDir, ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when exit status cannot be verified")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("reaped_proc_CRI_verifier_errors", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			setShellCmd(fmt.Sprintf("rm -rf %q; exit %d", pidDir, ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
				VerifyContainerCleanExitZero: func(context.Context) (bool, error) {
					return false, errors.New("cri unavailable")
				},
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when CRI verifier fails")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("live_process_state_S_never_treated_as_exit_0", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "S", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("exit %d", ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when process is still live (state S)")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("wrong_PPID_blocks_PID_reuse_false_positive", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "reused", "Z", 9999, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("exit %d", ExitCodeRestoredProcGone))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error on PPID mismatch")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("checkpoint_caller_with_AllowCleanExitZero_false_stays_fail_closed", func(t *testing.T) {
			procRoot, pidDir, _, _, _ := setupFixture(t)
			if err := os.Remove(filepath.Join(pidDir, "ns", "mnt")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := EnsureRestoredProcAligned(context.Background(), procRoot, workloadPID, "/bin/sh", logr.Discard()); err == nil {
				t.Fatal("expected EnsureRestoredProcAligned (AllowCleanExitZero=false) to fail closed even on exit-0 zombie")
			}
		})

		t.Run("zombie_pthread_exit_num_threads_gt_1_fails_closed", func(t *testing.T) {
			origTimeout := ProcExitThreadDrainTimeout
			origInterval := ProcExitThreadDrainPollInterval
			t.Cleanup(func() {
				ProcExitThreadDrainTimeout = origTimeout
				ProcExitThreadDrainPollInterval = origInterval
			})
			ProcExitThreadDrainTimeout = 40 * time.Millisecond
			ProcExitThreadDrainPollInterval = 5 * time.Millisecond

			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLineFull(workloadPID, "worker", "Z", placeholderPID, 2, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd("kill -9 $$")
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when zombie leader has num_threads > 1")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("nsrestore_SIGKILL_with_unknown_exit_status_fails_closed", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			setShellCmd(fmt.Sprintf("rm -rf %q; kill -9 $$", pidDir))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error on SIGKILL when exit status is unknown")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})
	})

	// Case 4: Non-ENOENT/ESRCH errors -> FAIL CLOSED even when process exited 0.
	t.Run("case4_non_ENOENT_errors_fail_closed_even_with_exit_0", func(t *testing.T) {
		t.Run("nsrestore_mask_verification_failure", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd("echo 'post-attach /proc mask verification failed: /proc/kcore' >&2; exit 1")
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil || !strings.Contains(err.Error(), "mask verification failed") {
				t.Fatalf("expected fail-closed mask verification error, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("permission_denied_EPERM_on_proc_ns", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd(fmt.Sprintf("echo 'nsenter: cannot open /host/proc/%d/ns/mnt: Permission denied' >&2; exit 1", workloadPID))
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil || !strings.Contains(err.Error(), "Permission denied") {
				t.Fatalf("expected fail-closed permission denied error, got %v", err)
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("missing_binary_ENOENT_outside_target_proc_path", func(t *testing.T) {
			procRoot, pidDir, _, targetDir, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			setShellCmd("echo 'nsenter: failed to execute /proc/self/fd/4: No such file or directory' >&2; exit 1")
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error when nsenter fails to execute /proc/self/fd/4")
			}
			if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
				t.Fatalf("cgroup.kill = %q, want 1", got)
			}
		})

		t.Run("prepare_ns_cmd_missing_nsrestore_binary_fails_closed", func(t *testing.T) {
			procRoot, pidDir, _, _, _ := setupFixture(t)
			if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
				t.Fatal(err)
			}
			procFixupCommandInNamespacesFunc = func(context.Context, int, *os.File, string, string) (*exec.Cmd, func(), error) {
				return nil, nil, &os.PathError{Op: "open", Path: "/usr/local/bin/nsrestore", Err: os.ErrNotExist}
			}
			err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/usr/local/bin/nsrestore", EnsureRestoredProcAlignedOptions{
				AllowCleanExitZero: true,
				ExpectedParentPID:  placeholderPID,
			}, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error for missing nsrestore binary outside /proc/<pid>")
			}
		})

		t.Run("child_non_SIGKILL_signal_fails_closed_even_with_exit_0_zombie", func(t *testing.T) {
			for _, sigName := range []string{"TERM", "ABRT"} {
				t.Run(sigName, func(t *testing.T) {
					procRoot, pidDir, _, targetDir, _ := setupFixture(t)
					if err := os.WriteFile(filepath.Join(pidDir, "stat"), []byte(makeTestProcStatLine(workloadPID, "worker", "Z", placeholderPID, 0)), 0o644); err != nil {
						t.Fatal(err)
					}
					setShellCmd(fmt.Sprintf("kill -%s $$", sigName))
					err := EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
						AllowCleanExitZero: true,
						ExpectedParentPID:  placeholderPID,
					}, logr.Discard())
					if err == nil {
						t.Fatalf("expected fail-closed error when nsrestore helper dies via SIG%s", sigName)
					}
					if got := readTrim(t, filepath.Join(targetDir, "cgroup.kill")); got != "1" {
						t.Fatalf("cgroup.kill = %q, want 1", got)
					}
				})
			}
		})
	})
}

func TestFixupRestoredProcWithOptionsProcGoneHandling(t *testing.T) {
	const validMountInfo = "" +
		"910 890 0:115 / / rw,relatime - overlay overlay rw\n" +
		"920 910 0:130 / /proc rw,nosuid,nodev,noexec,relatime - proc proc rw\n" +
		"921 920 0:131 / /proc/acpi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"922 920 0:132 / /proc/bus ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"923 920 0:117 /null /proc/kcore ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"924 920 0:117 /null /proc/keys ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"925 920 0:117 /null /proc/sched_debug ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"926 920 0:133 / /proc/scsi ro,nosuid,nodev,noexec,relatime - tmpfs tmpfs ro\n" +
		"927 920 0:130 /sys /proc/sys ro,nosuid,nodev,noexec,relatime - proc proc rw\n" +
		"928 920 0:117 /null /proc/sysrq-trigger ro,nosuid,noexec - tmpfs tmpfs rw\n" +
		"929 920 0:117 /null /proc/timer_list ro,nosuid,noexec - tmpfs tmpfs rw\n"

	t.Run("post-mask verifyPIDNamespaceMatch ENOENT returns ErrRestoredProcGone and unfreezes without killing cgroup", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
		targetDir := filepath.Join(cgBase, targetLeaf)
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned:       func() bool { return false },
			openMountInfo:          func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(validMountInfo)), nil },
			isolateProcPropagation: func() error { return nil },
			tryOffTreeAssemble: func(sp []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
				var exp []ExpectedProcSubmount
				for _, s := range sp {
					isDir := s.MountPoint == "/proc/acpi" || s.MountPoint == "/proc/bus" || s.MountPoint == "/proc/scsi" || s.MountPoint == "/proc/sys"
					exp = append(exp, ExpectedProcSubmount{Spec: s, IsDir: isDir})
				}
				return 99, exp, nil
			},
			detachOldProc:     func() error { return nil },
			attachOffTreeProc: func(int) error { return nil },
			verifyPIDNamespaceMatch: func() error {
				return fmt.Errorf("%w: stat /proc/1/ns/pid after remount: %w", ErrRestoredProcGone, unix.ENOENT)
			},
		}

		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot:    targetLeaf,
			HostCgroupDir: cgBase,
			FreezeTimeout: time.Second,
		}, logr.Discard())
		if !errors.Is(err, ErrRestoredProcGone) {
			t.Fatalf("expected ErrRestoredProcGone, got %v", err)
		}
		gotKill, _ := os.ReadFile(filepath.Join(targetDir, "cgroup.kill"))
		if strings.TrimSpace(string(gotKill)) != "0" {
			t.Fatalf("cgroup.kill = %q, want 0 so host can verify exit code 0 before deciding to kill", string(gotKill))
		}
		gotFreeze, _ := os.ReadFile(filepath.Join(targetDir, "cgroup.freeze"))
		if strings.TrimSpace(string(gotFreeze)) != "0" {
			t.Fatalf("cgroup.freeze = %q, want 0 after thaw", string(gotFreeze))
		}
	})

	t.Run("pre-freeze openMountInfo ENOENT on /proc/self stays a hard error", func(t *testing.T) {
		origHooks := activeProcFixupHooks
		t.Cleanup(func() { activeProcFixupHooks = origHooks })

		activeProcFixupHooks = procFixupHooks{
			isAlreadyAligned: func() bool { return false },
			openMountInfo: func() (io.ReadCloser, error) {
				return nil, &os.PathError{Op: "open", Path: "/proc/self/mountinfo", Err: unix.ENOENT}
			},
		}
		err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
			CgroupRoot: "/kubepods.slice/pod1/cri-containerd-app.scope",
		}, logr.Discard())
		if err == nil {
			t.Fatal("expected hard error on /proc/self/mountinfo ENOENT")
		}
		if errors.Is(err, ErrRestoredProcGone) {
			t.Fatalf("/proc/self/mountinfo ENOENT must not map to ErrRestoredProcGone, got %v", err)
		}
	})

	t.Run("post-remount /proc/self/ns/pid ENOENT stays a hard error and kills cgroup while /proc/1/ns/pid ENOENT maps to ErrRestoredProcGone", func(t *testing.T) {
		for _, removeRel := range []string{"self/ns/pid", "1/ns/pid"} {
			t.Run(removeRel, func(t *testing.T) {
				origHooks := activeProcFixupHooks
				t.Cleanup(func() { activeProcFixupHooks = origHooks })

				cgBase, targetLeaf := setupFakeProcFixupCgroup(t)
				targetDir := filepath.Join(cgBase, targetLeaf)
				if err := os.WriteFile(filepath.Join(targetDir, "cgroup.events"), []byte("populated 1\nfrozen 1\n"), 0o644); err != nil {
					t.Fatal(err)
				}

				procRoot := t.TempDir()
				for _, sub := range []string{"self/ns", "1/ns"} {
					if err := os.MkdirAll(filepath.Join(procRoot, sub), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(filepath.Join(procRoot, "self/ns/pid"), []byte("self"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(procRoot, "1/ns/pid"), []byte("init"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(procRoot, "self/mountinfo"), []byte(validMountInfo), 0o644); err != nil {
					t.Fatal(err)
				}

				activeProcFixupHooks = procFixupHooks{
					isolateProcPropagation: func() error { return nil },
					tryOffTreeAssemble: func(sp []ProcSubmountSpec) (int, []ExpectedProcSubmount, error) {
						var exp []ExpectedProcSubmount
						for _, s := range sp {
							isDir := s.MountPoint == "/proc/acpi" || s.MountPoint == "/proc/bus" || s.MountPoint == "/proc/scsi" || s.MountPoint == "/proc/sys"
							exp = append(exp, ExpectedProcSubmount{Spec: s, IsDir: isDir})
						}
						return 99, exp, nil
					},
					detachOldProc: func() error { return nil },
					attachOffTreeProc: func(int) error {
						return os.Remove(filepath.Join(procRoot, removeRel))
					},
				}

				err := FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
					CgroupRoot:    targetLeaf,
					HostCgroupDir: cgBase,
					FreezeTimeout: time.Second,
					ProcRoot:      procRoot,
				}, logr.Discard())
				if err == nil {
					t.Fatalf("expected error when %s disappears", removeRel)
				}
				gotKill, _ := os.ReadFile(filepath.Join(targetDir, "cgroup.kill"))
				if removeRel == "1/ns/pid" {
					if !errors.Is(err, ErrRestoredProcGone) {
						t.Fatalf("1/ns/pid ENOENT must wrap ErrRestoredProcGone, got %v", err)
					}
					if strings.TrimSpace(string(gotKill)) != "0" {
						t.Fatalf("1/ns/pid ENOENT cgroup.kill = %q, want 0", string(gotKill))
					}
				} else {
					if errors.Is(err, ErrRestoredProcGone) {
						t.Fatalf("self/ns/pid ENOENT must NOT wrap ErrRestoredProcGone, got %v", err)
					}
					if strings.TrimSpace(string(gotKill)) != "1" {
						t.Fatalf("self/ns/pid ENOENT cgroup.kill = %q, want 1", string(gotKill))
					}
				}
			})
		}
	})
}

func writeStatAtomic(t *testing.T, pidDir, content string) {
	t.Helper()
	tmpPath := filepath.Join(pidDir, ".stat.tmp")
	if err := os.WriteFile(tmpPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write temp stat: %v", err)
	}
	if err := os.Rename(tmpPath, filepath.Join(pidDir, "stat")); err != nil {
		t.Fatalf("rename temp stat: %v", err)
	}
}

func TestWaitProcCleanExitZeroAndMultiThreadDrain(t *testing.T) {
	withFastDrain := func(t *testing.T, timeout, interval time.Duration) {
		t.Helper()
		origTimeout := ProcExitThreadDrainTimeout
		origInterval := ProcExitThreadDrainPollInterval
		t.Cleanup(func() {
			ProcExitThreadDrainTimeout = origTimeout
			ProcExitThreadDrainPollInterval = origInterval
		})
		ProcExitThreadDrainTimeout = timeout
		ProcExitThreadDrainPollInterval = interval
	}

	const (
		workloadPID    = 14954
		placeholderPID = 14900
	)

	t.Run("multi-thread exit_group(0) drains to num_threads=1 and passes VerifyRestoredProcCleanExitZero and EnsureRestoredProcAlignedWithOptions", func(t *testing.T) {
		withFastDrain(t, 500*time.Millisecond, 5*time.Millisecond)

		procRoot := filepath.Join(t.TempDir(), "proc")
		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		if err := os.MkdirAll(filepath.Join(pidDir, "ns"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "ns", "pid"), []byte("nested-pidns"), 0o644); err != nil {
			t.Fatal(err)
		}
		// Zombie leader releases /proc/<pid>/root (ENOENT) while sibling CUDA
		// threads are still unwinding in kernel do_exit (num_threads=5 -> 2 -> 1).
		writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 5, 0))

		// Single-read InspectProcExitStatus MUST remain fail-closed while num_threads > 1.
		stSingle, err := InspectProcExitStatus(procRoot, workloadPID, placeholderPID)
		if err != nil {
			t.Fatalf("InspectProcExitStatus: %v", err)
		}
		if stSingle.Known || stSingle.ExitedCleanlyZero() || stSingle.NumThreads != 5 {
			t.Fatalf("single-read InspectProcExitStatus = %+v, want Known=false ExitedCleanlyZero=false NumThreads=5", stSingle)
		}

		// Checkpoint caller (AllowCleanExitZero=false) MUST stay fail-closed immediately.
		startCkpt := time.Now()
		if err := EnsureRestoredProcAligned(context.Background(), procRoot, workloadPID, "/bin/sh", logr.Discard()); err == nil {
			t.Fatal("expected EnsureRestoredProcAligned (AllowCleanExitZero=false) to fail closed")
		}
		if elapsed := time.Since(startCkpt); elapsed > 200*time.Millisecond {
			t.Fatalf("checkpoint path waited %v instead of failing closed immediately", elapsed)
		}

		// Simulate sibling threads finishing kernel teardown after ~2 polls.
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(12 * time.Millisecond)
			tmp := filepath.Join(pidDir, ".stat.tmp")
			if wErr := os.WriteFile(tmp, []byte(makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 2, 0)), 0o644); wErr == nil {
				_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
			}
			time.Sleep(12 * time.Millisecond)
			if wErr := os.WriteFile(tmp, []byte(makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 1, 0)), 0o644); wErr == nil {
				_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
			}
		}()
		defer wg.Wait()

		ok, source := VerifyRestoredProcCleanExitZero(
			context.Background(),
			procRoot,
			workloadPID,
			placeholderPID,
			func(context.Context) (bool, error) {
				t.Fatal("CRI verifier must not be called when /proc/<pid>/stat drains to exit 0")
				return false, nil
			},
		)
		if !ok || source != "proc_stat_zombie_exit_0" {
			t.Fatalf("VerifyRestoredProcCleanExitZero = (%t, %q), want (true, proc_stat_zombie_exit_0)", ok, source)
		}
		wg.Wait()

		// Now test Attempt 1 end-to-end through EnsureRestoredProcAlignedWithOptions
		// with /proc/<pid>/root ENOENT and num_threads 2 -> 1 during pre_check.
		writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 2, 0))
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(12 * time.Millisecond)
			tmp := filepath.Join(pidDir, ".stat.tmp")
			if wErr := os.WriteFile(tmp, []byte(makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 1, 0)), 0o644); wErr == nil {
				_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
			}
		}()

		err = EnsureRestoredProcAlignedWithOptions(context.Background(), procRoot, workloadPID, "/bin/sh", EnsureRestoredProcAlignedOptions{
			AllowCleanExitZero: true,
			ExpectedParentPID:  placeholderPID,
		}, logr.Discard())
		if err != nil {
			t.Fatalf("EnsureRestoredProcAlignedWithOptions on draining exit_group(0) zombie failed: %v", err)
		}
	})

	t.Run("pthread_exit(0) attack stays num_threads=2 for entire bounded wait and fails closed", func(t *testing.T) {
		withFastDrain(t, 45*time.Millisecond, 5*time.Millisecond)

		procRoot := filepath.Join(t.TempDir(), "proc")
		pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
		if err := os.MkdirAll(pidDir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "pthread_leader", "Z", placeholderPID, 2, 0))

		start := time.Now()
		ok, source := VerifyRestoredProcCleanExitZero(
			context.Background(),
			procRoot,
			workloadPID,
			placeholderPID,
			func(context.Context) (bool, error) {
				t.Fatal("CRI verifier must not override persistent multi-threaded zombie")
				return true, nil
			},
		)
		elapsed := time.Since(start)
		if ok {
			t.Fatalf("expected fail-closed for pthread_exit(0) attack, got ok=true source=%q", source)
		}
		if !strings.Contains(source, "proc_stat_unconfirmed") || !strings.Contains(source, "threads=2") {
			t.Fatalf("source = %q, want proc_stat_unconfirmed with threads=2", source)
		}
		if elapsed < 35*time.Millisecond {
			t.Fatalf("returned too early (%v) before bounded drain timeout", elapsed)
		}
	})

	t.Run("sibling crash during drain aborts polling immediately and fails closed", func(t *testing.T) {
		cases := []struct {
			name        string
			nextThreads int
			nextExit    int
		}{
			{name: "exit_137_while_multithreaded", nextThreads: 2, nextExit: 137 << 8},
			{name: "exit_137_at_single_thread", nextThreads: 1, nextExit: 137 << 8},
			{name: "SIGSEGV_while_multithreaded", nextThreads: 2, nextExit: int(syscall.SIGSEGV) | 0x80},
			{name: "SIGSEGV_at_single_thread", nextThreads: 1, nextExit: int(syscall.SIGSEGV)},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				// Long timeout (5s) proves polling aborts immediately on non-zero/signal.
				withFastDrain(t, 5*time.Second, 5*time.Millisecond)

				procRoot := filepath.Join(t.TempDir(), "proc")
				pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
				if err := os.MkdirAll(pidDir, 0o755); err != nil {
					t.Fatal(err)
				}
				writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 2, 0))

				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					time.Sleep(12 * time.Millisecond)
					tmp := filepath.Join(pidDir, ".stat.tmp")
					line := makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, tc.nextThreads, tc.nextExit)
					if wErr := os.WriteFile(tmp, []byte(line), 0o644); wErr == nil {
						_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
					}
				}()
				defer wg.Wait()

				start := time.Now()
				ok, source := VerifyRestoredProcCleanExitZero(
					context.Background(),
					procRoot,
					workloadPID,
					placeholderPID,
					func(context.Context) (bool, error) {
						t.Fatal("CRI verifier must not be called when /proc/<pid>/stat reports sibling crash")
						return true, nil
					},
				)
				elapsed := time.Since(start)
				if ok {
					t.Fatalf("expected fail-closed on sibling crash (%s), got ok=true source=%q", tc.name, source)
				}
				if elapsed >= time.Second {
					t.Fatalf("sibling crash (%s) waited %v instead of aborting polling immediately", tc.name, elapsed)
				}
			})
		}
	})

	t.Run("PPID mismatch, non-zombie state, or context cancellation during drain aborts immediately", func(t *testing.T) {
		for _, mode := range []string{"ppid_mismatch", "live_state", "ctx_cancel"} {
			t.Run(mode, func(t *testing.T) {
				withFastDrain(t, 5*time.Second, 5*time.Millisecond)

				procRoot := filepath.Join(t.TempDir(), "proc")
				pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
				if err := os.MkdirAll(pidDir, 0o755); err != nil {
					t.Fatal(err)
				}
				writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 2, 0))

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					time.Sleep(12 * time.Millisecond)
					switch mode {
					case "ppid_mismatch":
						tmp := filepath.Join(pidDir, ".stat.tmp")
						if wErr := os.WriteFile(tmp, []byte(makeTestProcStatLineFull(workloadPID, "reused", "Z", 99999, 1, 0)), 0o644); wErr == nil {
							_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
						}
					case "live_state":
						tmp := filepath.Join(pidDir, ".stat.tmp")
						if wErr := os.WriteFile(tmp, []byte(makeTestProcStatLineFull(workloadPID, "reused", "S", placeholderPID, 1, 0)), 0o644); wErr == nil {
							_ = os.Rename(tmp, filepath.Join(pidDir, "stat"))
						}
					case "ctx_cancel":
						cancel()
					}
				}()
				defer wg.Wait()

				start := time.Now()
				ok, source := VerifyRestoredProcCleanExitZero(ctx, procRoot, workloadPID, placeholderPID, nil)
				elapsed := time.Since(start)
				if ok {
					t.Fatalf("%s: expected fail-closed, got ok=true source=%q", mode, source)
				}
				if elapsed >= time.Second {
					t.Fatalf("%s: waited %v instead of aborting immediately", mode, elapsed)
				}
			})
		}
	})

	t.Run("reaped during drain (ENOENT) falls through to CRI verifier cleanly", func(t *testing.T) {
		cases := []struct {
			name       string
			cri        func(context.Context) (bool, error)
			wantOK     bool
			wantSource string
		}{
			{
				name:       "cri_confirms_exit_0",
				cri:        func(context.Context) (bool, error) { return true, nil },
				wantOK:     true,
				wantSource: "container_status_exit_0",
			},
			{
				name:       "cri_reports_nonzero_or_running",
				cri:        func(context.Context) (bool, error) { return false, nil },
				wantOK:     false,
				wantSource: "container_status_not_exit_0",
			},
			{
				name:       "cri_returns_error",
				cri:        func(context.Context) (bool, error) { return false, errors.New("cri unavailable") },
				wantOK:     false,
				wantSource: "container_status_error(cri unavailable)",
			},
			{
				name:       "cri_verifier_nil",
				cri:        nil,
				wantOK:     false,
				wantSource: "exit_status_unknown",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				withFastDrain(t, 500*time.Millisecond, 5*time.Millisecond)

				procRoot := filepath.Join(t.TempDir(), "proc")
				pidDir := filepath.Join(procRoot, strconv.Itoa(workloadPID))
				if err := os.MkdirAll(pidDir, 0o755); err != nil {
					t.Fatal(err)
				}
				writeStatAtomic(t, pidDir, makeTestProcStatLineFull(workloadPID, "python3", "Z", placeholderPID, 2, 0))

				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					time.Sleep(12 * time.Millisecond)
					_ = os.RemoveAll(pidDir)
				}()
				defer wg.Wait()

				var criCalled atomic.Bool
				var verifier func(context.Context) (bool, error)
				if tc.cri != nil {
					verifier = func(ctx context.Context) (bool, error) {
						criCalled.Store(true)
						return tc.cri(ctx)
					}
				}
				ok, source := VerifyRestoredProcCleanExitZero(context.Background(), procRoot, workloadPID, placeholderPID, verifier)
				if ok != tc.wantOK || source != tc.wantSource {
					t.Fatalf("got (%t, %q), want (%t, %q)", ok, source, tc.wantOK, tc.wantSource)
				}
				if tc.cri != nil && !criCalled.Load() {
					t.Fatal("expected CRI fallback to be consulted after /proc/<pid>/stat disappeared during drain")
				}
			})
		}
	})
}
