// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestParsePodCgroupSlice(t *testing.T) {
	tests := []struct {
		name      string
		in        string
		wantSlice string
		wantRel   string
		wantOK    bool
	}{
		{
			name:      "systemd burstable delegated worker leaf",
			in:        "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podf9b82719_aa5c_4ec1_8a18_465b40844be8.slice/system.slice/worker.scope/s309M5ZT5QYS00/step_batch/supervisor",
			wantSlice: "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podf9b82719_aa5c_4ec1_8a18_465b40844be8.slice",
			wantRel:   "system.slice/worker.scope/s309M5ZT5QYS00/step_batch/supervisor",
			wantOK:    true,
		},
		{
			name:      "systemd guaranteed containerd scope",
			in:        "/kubepods.slice/kubepods-pod1234_5678.slice/cri-containerd-abcdef0123456789.scope",
			wantSlice: "/kubepods.slice/kubepods-pod1234_5678.slice",
			wantRel:   "cri-containerd-abcdef0123456789.scope",
			wantOK:    true,
		},
		{
			name:      "cgroupfs driver pod path",
			in:        "/kubepods/burstable/pod99887766-5544-3322-1100-aabbccddeeff/system.slice/worker.scope/daemon",
			wantSlice: "/kubepods/burstable/pod99887766-5544-3322-1100-aabbccddeeff",
			wantRel:   "system.slice/worker.scope/daemon",
			wantOK:    true,
		},
		{
			name:   "non-pod host slice",
			in:     "/system.slice/containerd.service",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSlice, gotRel, gotOK := ParsePodCgroupSlice(tc.in)
			if gotOK != tc.wantOK || gotSlice != tc.wantSlice || gotRel != tc.wantRel {
				t.Fatalf("ParsePodCgroupSlice(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tc.in, gotSlice, gotRel, gotOK, tc.wantSlice, tc.wantRel, tc.wantOK)
			}
		})
	}
}

func TestIsSiblingPodSubCgroup(t *testing.T) {
	if IsSiblingPodSubCgroup("") {
		t.Fatal("empty relSubPath must not be treated as sibling pod sub-cgroup")
	}
	if IsSiblingPodSubCgroup("cri-containerd-deadbeef.scope") {
		t.Fatal("CRI container scope must not be treated as sibling pod sub-cgroup")
	}
	if !IsSiblingPodSubCgroup("system.slice/worker.scope/daemon") {
		t.Fatal("expected delegated worker scope to be treated as sibling pod sub-cgroup")
	}
	if !IsSiblingPodSubCgroup("system.slice/worker.scope/s309/step_batch/user/task_special") {
		t.Fatal("expected delegated user task cgroup to be treated as sibling pod sub-cgroup")
	}
}

func TestInspectAndReconcilePodSliceCgroupsMultiHop(t *testing.T) {
	procRoot := t.TempDir()
	rootFS := t.TempDir()

	writeFakeProc := func(hostPID, nsPID int, cmd string) {
		dir := filepath.Join(procRoot, itoaTest(hostPID))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		status := "Name:\t" + cmd + "\nPPid:\t1\nNSpid:\t" + itoaTest(hostPID) + "\t" + itoaTest(nsPID) + "\n"
		if err := os.WriteFile(filepath.Join(dir, "status"), []byte(status), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(cmd+"\x00"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeFakeProc(1001, 1, "/usr/local/bin/fakesystemd")
	writeFakeProc(1051, 51, "/usr/sbin/worker-daemon")
	writeFakeProc(1059, 59, "task-supervisor: [24.batch]")
	writeFakeProc(1066, 66, "python3")

	// Carry a hop-0 historical slice inside /snapshot-control/pod-cgroup-slices.
	ctrlDir := filepath.Join(rootFS, strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/"))
	if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hop0Slice := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod0000_hop0.slice"
	if err := os.WriteFile(filepath.Join(ctrlDir, podcontract.PodCgroupSlicesFile), []byte(hop0Slice+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	hop1Slice := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1111_hop1.slice"
	cgMap := map[int]string{
		1001: hop1Slice + "/cri-containerd-aaa.scope",
		1051: hop1Slice + "/system.slice/worker.scope/daemon",
		1059: hop1Slice + "/system.slice/worker.scope/s309/step_batch/supervisor",
		1066: hop1Slice + "/system.slice/worker.scope/s309/step_batch/user/task_special",
	}

	gotSlices, gotProcs := InspectPodSliceCgroups(procRoot, rootFS, []int{1001, 1066, 1051, 1059}, func(pid int) (string, error) {
		return cgMap[pid], nil
	})

	wantSlices := []string{hop0Slice, hop1Slice}
	if !slices.Equal(gotSlices, wantSlices) {
		t.Fatalf("gotSlices = %v, want %v", gotSlices, wantSlices)
	}
	wantProcs := []types.ProcessCgroupManifest{
		{PID: 51, RelPath: "system.slice/worker.scope/daemon"},
		{PID: 59, RelPath: "system.slice/worker.scope/s309/step_batch/supervisor"},
		{PID: 66, RelPath: "system.slice/worker.scope/s309/step_batch/user/task_special"},
	}
	if !slices.Equal(gotProcs, wantProcs) {
		t.Fatalf("gotProcs = %+v, want %+v", gotProcs, wantProcs)
	}

	// Verify standard CRI-only containers produce (nil, nil).
	stdSlices, stdProcs := InspectPodSliceCgroups(procRoot, rootFS, []int{1001}, func(pid int) (string, error) {
		return cgMap[pid], nil
	})
	if stdSlices != nil || stdProcs != nil {
		t.Fatalf("expected (nil, nil) for standard CRI-only container, got (%v, %v)", stdSlices, stdProcs)
	}

	// Verify ReconcileHostPodSliceCgroups creates the target sub-cgroups and
	// writes mapped host PIDs to cgroup.procs.
	cgBase := t.TempDir()
	hop2Slice := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod2222_hop2.slice"
	err := ReconcileHostPodSliceCgroups(cgBase, hop2Slice, gotProcs, map[int]int{
		51: 2051,
		59: 2059,
		66: 2066,
	})
	if err != nil {
		t.Fatalf("ReconcileHostPodSliceCgroups failed: %v", err)
	}
	for _, tc := range []struct {
		rel     string
		wantPID string
	}{
		{"system.slice/worker.scope/daemon", "2051"},
		{"system.slice/worker.scope/s309/step_batch/supervisor", "2059"},
		{"system.slice/worker.scope/s309/step_batch/user/task_special", "2066"},
	} {
		raw, err := os.ReadFile(filepath.Join(cgBase, hop2Slice, tc.rel, "cgroup.procs"))
		if err != nil {
			t.Fatalf("read cgroup.procs for %s: %v", tc.rel, err)
		}
		if strings.TrimSpace(string(raw)) != tc.wantPID {
			t.Fatalf("cgroup.procs for %s = %q, want %q", tc.rel, strings.TrimSpace(string(raw)), tc.wantPID)
		}
	}
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestApplyPodSliceAliasesCrossQoSAncestorDescendant(t *testing.T) {
	copyTree := func(src, dst string) error {
		entries, err := os.ReadDir(dst)
		if err == nil {
			for _, e := range entries {
				if err := os.RemoveAll(filepath.Join(dst, e.Name())); err != nil {
					return err
				}
			}
		}
		return filepath.WalkDir(src, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(src, path)
			if err != nil {
				return err
			}
			if rel == "." {
				return os.MkdirAll(dst, 0o755)
			}
			target := filepath.Join(dst, rel)
			if d.IsDir() {
				return os.MkdirAll(target, 0o755)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, raw, 0o644)
		})
	}

	fakeOps := podSliceMountOps{
		mountPrivate: func(string) error { return nil },
		mountTmpfs:   func(target string) error { return os.MkdirAll(target, 0o755) },
		rbind:        copyTree,
		unmountDetach: func(target string) error {
			entries, err := os.ReadDir(target)
			if err != nil {
				return nil
			}
			for _, e := range entries {
				_ = os.RemoveAll(filepath.Join(target, e.Name()))
			}
			return nil
		},
	}

	const (
		guaranteedOld = "/kubepods.slice/kubepods-pod1111_guar.slice"
		burstableOld  = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod2222_burst.slice"
		bestEffortOld = "/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod3333_best.slice"
		guaranteedNew = "/kubepods.slice/kubepods-pod9999_newguar.slice"
		burstableNew  = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod8888_newburst.slice"
		markerRel     = "system.slice/worker.scope/daemon/cgroup.procs"
	)

	cases := []struct {
		name        string
		newPodSlice string
		oldSlices   []string
	}{
		{
			name:        "Guaranteed to Burstable (oldParent is ancestor of newParent)",
			newPodSlice: burstableNew,
			oldSlices:   []string{guaranteedOld},
		},
		{
			name:        "Burstable to Guaranteed (newParent is ancestor of oldParent)",
			newPodSlice: guaranteedNew,
			oldSlices:   []string{burstableOld},
		},
		{
			name:        "Multi-hop Guaranteed + Burstable + BestEffort to Guaranteed",
			newPodSlice: guaranteedNew,
			oldSlices:   []string{guaranteedOld, burstableOld, bestEffortOld},
		},
		{
			name:        "Multi-hop Guaranteed + Burstable + BestEffort to Burstable",
			newPodSlice: burstableNew,
			oldSlices:   []string{guaranteedOld, burstableOld, bestEffortOld},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cgroupMount := filepath.Join(t.TempDir(), "sys/fs/cgroup")
			tempRoot := filepath.Join(t.TempDir(), "tmp")
			markerPath := filepath.Join(cgroupMount, tc.newPodSlice, markerRel)
			if err := os.MkdirAll(filepath.Dir(markerPath), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(markerPath, []byte("4242\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			if err := applyPodSliceAliasesInRoot(cgroupMount, tempRoot, tc.newPodSlice, tc.oldSlices, fakeOps); err != nil {
				t.Fatalf("applyPodSliceAliasesInRoot failed: %v", err)
			}

			checkSlices := append([]string{tc.newPodSlice}, tc.oldSlices...)
			for _, slicePath := range checkSlices {
				got, err := os.ReadFile(filepath.Join(cgroupMount, slicePath, markerRel))
				if err != nil {
					t.Fatalf("expected aliased marker under %s: %v", slicePath, err)
				}
				if strings.TrimSpace(string(got)) != "4242" {
					t.Fatalf("marker under %s = %q, want 4242", slicePath, got)
				}
			}

			leftovers, err := os.ReadDir(tempRoot)
			if err != nil {
				t.Fatalf("ReadDir(%s): %v", tempRoot, err)
			}
			if len(leftovers) != 0 {
				t.Fatalf("expected staging dirs in %s to be cleaned up via os.Remove, got %v", tempRoot, leftovers)
			}
		})
	}
}

func TestRestorePodSliceCgroupsGatedByDefault(t *testing.T) {
	t.Setenv(PodSliceCgroupStageEnv, "")
	if PodSliceCgroupStageEnabled() {
		t.Fatal("expected PodSliceCgroupStageEnabled() == false by default")
	}
	// Passing an invalid cgroup root proves RestorePodSliceCgroups returns early
	// without touching host cgroups or container mount namespaces when gated off.
	if err := RestorePodSliceCgroups(
		999999,
		"/not-a-kubepods-slice",
		[]string{"/kubepods.slice/kubepods-pod1111.slice"},
		[]types.ProcessCgroupManifest{{PID: 1, RelPath: "system.slice/worker.scope"}},
		logr.Discard(),
	); err != nil {
		t.Fatalf("RestorePodSliceCgroups when gated off returned error: %v", err)
	}

	t.Setenv(PodSliceCgroupStageEnv, "0")
	if PodSliceCgroupStageEnabled() {
		t.Fatal("expected PodSliceCgroupStageEnabled() == false when set to 0")
	}

	t.Setenv(PodSliceCgroupStageEnv, "1")
	if !PodSliceCgroupStageEnabled() {
		t.Fatal("expected PodSliceCgroupStageEnabled() == true when set to 1")
	}
}
