// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

func TestRC10SEC3Frozen1BarrierEINVALFallbackAndMaskVerification(t *testing.T) {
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
