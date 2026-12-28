// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestGPUMountAliases(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deviceMap string
		targets   map[string]string
		want      map[string]string
		wantErr   bool
	}{
		{"overlapping paths", "A=C,B=D", map[string]string{"C": "/dev/nvidia1", "D": "/dev/nvidia2"}, map[string]string{"/dev/nvidia0": "/dev/nvidia1", "/dev/nvidia1": "/dev/nvidia2"}, false},
		{"swap", "A=C,B=D", map[string]string{"C": "/dev/nvidia1", "D": "/dev/nvidia0"}, map[string]string{"/dev/nvidia0": "/dev/nvidia1", "/dev/nvidia1": "/dev/nvidia0"}, false},
		{"identity UUID with changed path", "", map[string]string{"A": "/dev/nvidia2", "B": "/dev/nvidia1"}, map[string]string{"/dev/nvidia0": "/dev/nvidia2"}, false},
		{"missing target", "A=C,B=D", map[string]string{"C": "/dev/nvidia2"}, nil, true},
		{"unknown source", "X=C", map[string]string{"C": "/dev/nvidia2"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &types.CheckpointManifest{
				CUDA:     types.CUDAManifest{SourceGPUUUIDs: []string{"A", "B"}, DevicePaths: map[string]string{"A": "/dev/nvidia0", "B": "/dev/nvidia1"}},
				CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia0": "/dev/nvidia0", "/dev/nvidia1": "/dev/nvidia1"}},
			}
			got, err := GPUMountAliases(m, tc.deviceMap, tc.targets)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error = %v", err)
			}
			if !tc.wantErr && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("aliases = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestGPUMountAliasesLeavesOldCheckpointsUnchanged(t *testing.T) {
	m := &types.CheckpointManifest{
		CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia7": "/dev/nvidia7"}},
	}
	got, err := GPUMountAliases(m, "", nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("old checkpoint aliases = %v, %v", got, err)
	}
}

func TestGPUDeviceMountsWithoutAliases(t *testing.T) {
	m, err := PrepareGPUDeviceMounts(nil, logr.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if err := m.RestoreNativePaths(-1); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(true); err != nil {
		t.Fatal(err)
	}
}

func TestGPUDeviceMountsRejectInvalidPaths(t *testing.T) {
	for _, aliases := range []map[string]string{
		{"/dev/nvidia0": "/dev/null"},
		{"/tmp/nvidia0": "/dev/nvidia1"},
	} {
		if m, err := PrepareGPUDeviceMounts(aliases, logr.Discard()); err == nil {
			_ = m.Close(false)
			t.Fatal("accepted an invalid GPU path")
		}
	}
}

func TestParseManageCgroupsMode(t *testing.T) {
	tests := []struct {
		raw      string
		wantMode criurpc.CriuCgMode
		wantErr  bool
	}{
		{raw: "ignore", wantMode: criurpc.CriuCgMode_IGNORE},
		{raw: "soft", wantMode: criurpc.CriuCgMode_SOFT},
		{raw: "full", wantMode: criurpc.CriuCgMode_FULL},
		{raw: "strict", wantMode: criurpc.CriuCgMode_STRICT},
		// Case insensitive + whitespace trimming
		{raw: "IGNORE", wantMode: criurpc.CriuCgMode_IGNORE},
		{raw: " Soft ", wantMode: criurpc.CriuCgMode_SOFT},
		{raw: "  FULL  ", wantMode: criurpc.CriuCgMode_FULL},
		// Empty string defaults to SOFT (matches Helm default)
		{raw: "", wantMode: criurpc.CriuCgMode_SOFT},
		// Invalid
		{raw: "bogus", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			mode, _, err := parseManageCgroupsMode(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Errorf("expected error for %q, got mode=%v", tc.raw, mode)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if mode != tc.wantMode {
				t.Errorf("mode = %v, want %v", mode, tc.wantMode)
			}
		})
	}
}
func TestReadLogTail(t *testing.T) {
	t.Run("returns whole small log", func(t *testing.T) {
		path := t.TempDir() + "/dump.log"
		if err := os.WriteFile(path, []byte("short log"), 0644); err != nil {
			t.Fatalf("write log: %v", err)
		}

		if got := readLogTail(path); got != "short log" {
			t.Fatalf("readLogTail() = %q, want %q", got, "short log")
		}
	})

	t.Run("truncates large log", func(t *testing.T) {
		path := t.TempDir() + "/dump.log"
		content := "prefix-" + strings.Repeat("x", dumpLogTailMaxSize+1)
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatalf("write log: %v", err)
		}

		got := readLogTail(path)
		if !strings.HasPrefix(got, "...<truncated>...\n") {
			t.Fatalf("readLogTail() missing truncation marker: %q", got[:min(len(got), 32)])
		}
		if !strings.HasSuffix(got, strings.Repeat("x", dumpLogTailMaxSize)) {
			t.Fatal("readLogTail() did not keep the log tail")
		}
	})
}

func TestApplyCommonSettings(t *testing.T) {
	t.Run("valid mode sets all fields", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{
			LogLevel:          4,
			ShellJob:          true,
			TcpEstablished:    true,
			FileLocks:         true,
			ExtUnixSk:         true,
			LinkRemap:         true,
			ManageCgroupsMode: "soft",
		}

		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}

		if opts.GetLogLevel() != 4 {
			t.Errorf("LogLevel = %d", opts.GetLogLevel())
		}
		if !opts.GetShellJob() {
			t.Error("ShellJob should be true")
		}
		if !opts.GetTcpEstablished() {
			t.Error("TcpEstablished should be true")
		}
		if opts.GetTcpClose() {
			t.Error("TcpClose should be false")
		}
		if !opts.GetFileLocks() {
			t.Error("FileLocks should be true")
		}
		if !opts.GetExtUnixSk() {
			t.Error("ExtUnixSk should be true")
		}
		if !opts.GetLinkRemap() {
			t.Error("LinkRemap should be true")
		}
		if !opts.GetManageCgroups() {
			t.Error("ManageCgroups should be true")
		}
		if opts.GetManageCgroupsMode() != criurpc.CriuCgMode_SOFT {
			t.Errorf("ManageCgroupsMode = %v, want SOFT", opts.GetManageCgroupsMode())
		}
	})

	t.Run("imageIoMode direct sets IMAGE_IO_DIRECT", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "direct"}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_DIRECT {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_DIRECT", opts.GetImageIoMode())
		}
	})

	t.Run("imageIoMode empty defaults to IMAGE_IO_DIRECT", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_DIRECT {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_DIRECT", opts.GetImageIoMode())
		}
	})

	t.Run("imageIoMode writeback sets IMAGE_IO_WRITEBACK", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "writeback"}
		if err := applyCommonSettings(opts, settings); err != nil {
			t.Fatalf("applyCommonSettings: %v", err)
		}
		if opts.GetImageIoMode() != criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK {
			t.Errorf("ImageIoMode = %v, want IMAGE_IO_WRITEBACK", opts.GetImageIoMode())
		}
	})

	t.Run("invalid imageIoMode returns error", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ImageIoMode: "bogus"}
		if err := applyCommonSettings(opts, settings); err == nil {
			t.Error("expected error for invalid ImageIoMode")
		}
	})

	t.Run("invalid mode returns error", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{ManageCgroupsMode: "invalid"}
		if err := applyCommonSettings(opts, settings); err == nil {
			t.Error("expected error for invalid ManageCgroupsMode")
		}
	})

	t.Run("conflicting tcp settings return error", func(t *testing.T) {
		opts := &criurpc.CriuOpts{}
		settings := &types.CRIUSettings{
			TcpClose:       true,
			TcpEstablished: true,
		}
		if err := applyCommonSettings(opts, settings); err == nil {
			t.Error("expected error for conflicting tcp settings")
		}
	})
}

func TestOverrideLibDir(t *testing.T) {
	t.Run("replaces existing libdir line", func(t *testing.T) {
		conf := "log-level 4\nlibdir /usr/local/lib/snapshot/criu-plugins\nshell-job\n"
		got := overrideLibDir(conf, "/tmp/snapshot-binaries/criu-plugins")
		if strings.Contains(got, "/usr/local/lib/snapshot/criu-plugins") {
			t.Error("old libdir should have been replaced")
		}
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("new libdir not found in output: %q", got)
		}
	})

	t.Run("appends libdir when absent", func(t *testing.T) {
		conf := "log-level 4\nshell-job\n"
		got := overrideLibDir(conf, "/tmp/snapshot-binaries/criu-plugins")
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("libdir not appended: %q", got)
		}
	})

	t.Run("handles empty config", func(t *testing.T) {
		got := overrideLibDir("", "/tmp/snapshot-binaries/criu-plugins")
		if !strings.Contains(got, "libdir /tmp/snapshot-binaries/criu-plugins") {
			t.Errorf("libdir not appended to empty config: %q", got)
		}
	})
}

func TestBuildRestoreExtMounts(t *testing.T) {
	t.Run("normal manifest with ExtMnt", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{
					"/etc/hostname": "/etc/hostname",
					"/proc/acpi":    "/dev/null",
				},
			},
		}
		mounts, err := buildRestoreExtMounts(m)
		if err != nil {
			t.Fatalf("buildRestoreExtMounts: %v", err)
		}

		// Should contain value→value self-mappings plus "/" → "."
		mountMap := make(map[string]string, len(mounts))
		for _, em := range mounts {
			mountMap[em.GetKey()] = em.GetVal()
		}

		if mountMap["/"] != "." {
			t.Errorf("root mapping: got %q, want %q", mountMap["/"], ".")
		}
		if mountMap["/etc/hostname"] != "/etc/hostname" {
			t.Errorf("/etc/hostname mapping: got %q", mountMap["/etc/hostname"])
		}
		if mountMap["/dev/null"] != "/dev/null" {
			t.Errorf("/dev/null mapping: got %q", mountMap["/dev/null"])
		}
	})

	t.Run("values of / or empty are skipped", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{
					"/root_mount": "/",
					"/empty_val":  "",
					"/good":       "/good",
				},
			},
		}
		mounts, err := buildRestoreExtMounts(m)
		if err != nil {
			t.Fatalf("buildRestoreExtMounts: %v", err)
		}

		mountMap := make(map[string]string, len(mounts))
		for _, em := range mounts {
			mountMap[em.GetKey()] = em.GetVal()
		}

		// "/" and "" values should be skipped from the value→value mapping
		// but "/" → "." root mapping always exists
		if mountMap["/"] != "." {
			t.Errorf("root mapping missing")
		}
		if _, ok := mountMap[""]; ok {
			t.Error("empty string should not be a key in restore map")
		}
		if mountMap["/good"] != "/good" {
			t.Errorf("/good mapping missing")
		}
	})

	t.Run("empty ExtMnt returns error", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{},
		}
		_, err := buildRestoreExtMounts(m)
		if err == nil {
			t.Error("expected error for empty ExtMnt")
		}
	})
}

func TestRestorePreservesManifestImageIoMode(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want criurpc.CriuImageIoMode
	}{
		{"", criurpc.CriuImageIoMode_IMAGE_IO_DIRECT},
		{"direct", criurpc.CriuImageIoMode_IMAGE_IO_DIRECT},
		{"writeback", criurpc.CriuImageIoMode_IMAGE_IO_WRITEBACK},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
				CRIU:   types.CRIUSettings{ImageIoMode: tc.mode},
				ExtMnt: map[string]string{"root": "/"},
			}}
			opts, err := BuildRestoreOpts(manifest, "", "", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if opts.GetImageIoMode() != tc.want {
				t.Fatalf("restore I/O mode = %v, want %v", opts.GetImageIoMode(), tc.want)
			}
		})
	}
}

func TestBuildRestoreOptsLSMProfile(t *testing.T) {
	for _, profile := range []string{"", "apparmor:cri-containerd.apparmor.d"} {
		t.Run(profile, func(t *testing.T) {
			manifest := &types.CheckpointManifest{CRIUDump: types.CRIUDumpManifest{
				ExtMnt: map[string]string{"root": "/"},
			}}
			opts, err := BuildRestoreOpts(manifest, "", profile, logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if got := opts.GetLsmProfile(); got != profile {
				t.Fatalf("lsm_profile = %q, want %q", got, profile)
			}
			if profile == "" && opts.LsmProfile != nil {
				t.Fatal("lsm_profile is set without a profile")
			}
		})
	}
}

func TestBuildRestoreOptsLeaveStoppedForCuInterpose(t *testing.T) {
	baseExt := types.CRIUDumpManifest{ExtMnt: map[string]string{"root": "/"}}

	t.Run("unset without CUDA or coordinator", func(t *testing.T) {
		for _, m := range []*types.CheckpointManifest{
			{CRIUDump: baseExt},
			{CRIUDump: baseExt, CUDA: types.CUDAManifest{PIDs: []int{10}}},
			{CRIUDump: baseExt, CUDA: types.CUDAManifest{PIDs: []int{10}}, CuInterpose: &types.CuInterposeManifest{PIDs: nil}},
		} {
			opts, err := BuildRestoreOpts(m, "", "", logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			if opts.GetLeaveStopped() {
				t.Fatalf("LeaveStopped = true for manifest CUDA=%v CuInterpose=%+v, want false", m.CUDA.PIDs, m.CuInterpose)
			}
		}
	})

	t.Run("enabled when CUDA and CuInterpose coordinator are active", func(t *testing.T) {
		m := &types.CheckpointManifest{
			CRIUDump:    baseExt,
			CUDA:        types.CUDAManifest{PIDs: []int{142, 143}},
			CuInterpose: &types.CuInterposeManifest{PIDs: []int{142, 143}},
		}
		opts, err := BuildRestoreOpts(m, "", "", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		if !opts.GetLeaveStopped() {
			t.Fatal("LeaveStopped = false for CUDA + CuInterpose coordinator manifest, want true")
		}
	})
}

// The hook runs before CRIU creates any process or mount; its error aborts
// the restore.
func TestRestoreNotifyPreRestoreRunsTheHook(t *testing.T) {
	calls := 0
	n := &restoreNotify{log: logr.Discard(), preRestore: func() error { calls++; return nil }}
	if err := n.PreRestore(); err != nil {
		t.Fatal(err)
	}
	if err := n.PostRestore(42); err != nil {
		t.Fatal(err)
	}
	if n.restoredPID != 42 || calls != 1 {
		t.Fatalf("restoredPID = %d, hook calls = %d", n.restoredPID, calls)
	}

	failing := &restoreNotify{log: logr.Discard(), preRestore: func() error { return errors.New("unmount failed") }}
	if err := failing.PreRestore(); err == nil {
		t.Fatal("expected the hook's error")
	}

	if err := (&restoreNotify{log: logr.Discard()}).PreRestore(); err != nil {
		t.Fatalf("no hook: %v", err)
	}
}

// The restore config comes from the manifest's settings, with the bundle's
// libdir. A criu.conf in the checkpoint is not read, so it cannot override the
// options passed via RPC.
func TestCreateRestoreCRIUConfMemfdAndExtraFilesWiring(t *testing.T) {
	settings := &types.CRIUSettings{
		LibDir:       "/usr/local/lib/snapshot/criu-plugins",
		AllowUprobes: true,
		SkipInFlight: true,
	}
	confMemfd, err := createRestoreCRIUConfMemfd(settings, "/tmp/snapshot-binaries")
	if err != nil {
		t.Fatal(err)
	}
	defer confMemfd.Close()

	seals, err := unix.FcntlInt(confMemfd.Fd(), unix.F_GET_SEALS, 0)
	if err != nil {
		t.Fatalf("F_GET_SEALS: %v", err)
	}
	if seals&requiredMemfdSeals != requiredMemfdSeals {
		t.Fatalf("conf memfd seals = %#x, want %#x", seals, requiredMemfdSeals)
	}
	if _, wErr := confMemfd.WriteString("tamper\n"); wErr == nil {
		t.Fatal("expected sealed memfd to reject further writes")
	}

	got, err := os.ReadFile(fmt.Sprintf("/proc/self/fd/%d", confMemfd.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	want := "libdir /tmp/snapshot-binaries/criu-plugins\nallow-uprobes\nskip-in-flight\n"
	if string(got) != want {
		t.Fatalf("restore config = %q, want %q", got, want)
	}

	if _, err := createRestoreCRIUConfMemfd(nil, "/tmp/snapshot-binaries"); err == nil {
		t.Fatal("expected an error for nil settings")
	}

	inetMemfd, err := createSealedConfigMemfd("inet-test", "10.0.0.1 10.0.0.2\n")
	if err != nil {
		t.Fatal(err)
	}
	defer inetMemfd.Close()

	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer rPipe.Close()
	defer wPipe.Close()

	opts := &criurpc.CriuOpts{}
	inetChildPath := attachCRIUExtraFilesAndConfigMemfds(
		nil,
		opts,
		map[string]*os.File{
			"extNetNs":   rPipe,
			"pipe:[123]": wPipe,
		},
		confMemfd,
		inetMemfd,
	)

	// Sorted keys: "__hibernaut_criu_inet_remap" (fd 3), "__hibernaut_criu_restore_conf" (fd 4),
	// "extNetNs" (fd 5), "pipe:[123]" (fd 6).
	if inetChildPath != "/proc/self/fd/3" {
		t.Fatalf("inetChildPath = %q, want /proc/self/fd/3", inetChildPath)
	}
	if opts.GetConfigFile() != "/proc/self/fd/4" {
		t.Fatalf("opts.ConfigFile = %q, want /proc/self/fd/4", opts.GetConfigFile())
	}
	if len(opts.GetInheritFd()) != 2 {
		t.Fatalf("opts.InheritFd = %+v, want only 2 RPC inherit-fds (excluding config memfds)", opts.GetInheritFd())
	}
	if opts.GetInheritFd()[0].GetKey() != "extNetNs" || opts.GetInheritFd()[0].GetFd() != 5 ||
		opts.GetInheritFd()[1].GetKey() != "pipe:[123]" || opts.GetInheritFd()[1].GetFd() != 6 {
		t.Fatalf("unexpected opts.InheritFd mapping: %+v", opts.GetInheritFd())
	}
}

func TestClearCloexecAndExecuteDumpPageServerFD(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer r.Close()
	defer w.Close()

	flagsBefore, err := unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
	if err != nil {
		t.Fatalf("F_GETFD before: %v", err)
	}
	if flagsBefore&unix.FD_CLOEXEC == 0 {
		t.Fatalf("expected O_CLOEXEC on Go pipe fd, got flags %#x", flagsBefore)
	}

	fakeCriu := filepath.Join(t.TempDir(), "fake-criu")
	if err := os.WriteFile(fakeCriu, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatalf("write fake criu: %v", err)
	}
	opts := &criurpc.CriuOpts{
		Ps: &criurpc.CriuPageServerInfo{
			Fd: proto.Int32(int32(w.Fd())),
		},
	}
	_, _ = ExecuteDump(opts, t.TempDir(), &types.CRIUSettings{BinaryPath: fakeCriu}, logr.Discard())

	flagsAfter, err := unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
	if err != nil {
		t.Fatalf("F_GETFD after: %v", err)
	}
	if flagsAfter&unix.FD_CLOEXEC != 0 {
		t.Fatalf("expected FD_CLOEXEC cleared on page-server fd, got flags %#x", flagsAfter)
	}
}

func TestExecuteDumpWithOptionsExtraFilesAndSeizeThawAndCancel(t *testing.T) {
	t.Run("PageServerFile maps to child FD 4 without leaking imageDir and SeizeThaw thaws frozen cgroups on TracerPid", func(t *testing.T) {
		// Reserve several parent FDs so imageDir.Fd() is guaranteed > 5, proving
		// ImagesDirFd uses the parent directory FD (/proc/<peer_pid>/fd/<fd>)
		// rather than a hardcoded child ExtraFiles index.
		var padding []*os.File
		for range 3 {
			pr, pw, err := os.Pipe()
			if err != nil {
				t.Fatalf("padding pipe: %v", err)
			}
			padding = append(padding, pr, pw)
		}
		defer func() {
			for _, f := range padding {
				_ = f.Close()
			}
		}()

		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer r.Close()
		defer w.Close()

		procRoot := t.TempDir()
		statusDir := filepath.Join(procRoot, "4242", "task", "4242")
		if err := os.MkdirAll(statusDir, 0o755); err != nil {
			t.Fatal(err)
		}
		statusFile := filepath.Join(statusDir, "status")
		if err := os.WriteFile(statusFile, []byte("Name:\tpython3\nTracerPid:\t9999\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		cgDir := t.TempDir()
		freezePath := filepath.Join(cgDir, "cgroup.freeze")
		if err := os.WriteFile(freezePath, []byte("1"), 0o644); err != nil {
			t.Fatal(err)
		}

		fakeCriu := filepath.Join(t.TempDir(), "fake-criu")
		script := "#!/bin/sh\nsleep 0.05\ntest -e /proc/$$/fd/3 || exit 41\ntest -e /proc/$$/fd/4 || exit 42\n! test -e /proc/$$/fd/5 || exit 43\nexit 1\n"
		if err := os.WriteFile(fakeCriu, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}

		dumpOpts := &criurpc.CriuOpts{}
		_, err = ExecuteDumpWithOptions(
			t.Context(),
			dumpOpts,
			t.TempDir(),
			&types.CRIUSettings{BinaryPath: fakeCriu},
			&DumpRunOptions{
				PageServerFile: w,
				SeizeThaw: &SeizeBarrierThawOptions{
					HostProcRoot:     procRoot,
					DumpTreeTIDs:     map[int][]int{4242: {4242}},
					FrozenCgroupDirs: []string{cgDir},
					PollInterval:     time.Millisecond,
					MaxFreezeWait:    time.Second,
				},
			},
			logr.Discard(),
		)
		if err == nil || strings.Contains(err.Error(), "exit status 41") || strings.Contains(err.Error(), "exit status 42") || strings.Contains(err.Error(), "exit status 43") {
			t.Fatalf("ExecuteDumpWithOptions child FD check failed: %v", err)
		}
		if dumpOpts.GetImagesDirFd() <= 5 {
			t.Fatalf("expected ImagesDirFd to reflect parent imageDir.Fd() (> 5), got %d", dumpOpts.GetImagesDirFd())
		}

		flagsAfter, err := unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
		if err != nil {
			t.Fatalf("F_GETFD after: %v", err)
		}
		if flagsAfter&unix.FD_CLOEXEC == 0 {
			t.Fatalf("expected FD_CLOEXEC to remain set on parent PageServerFile, got %#x", flagsAfter)
		}

		freezeVal, err := os.ReadFile(freezePath)
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(freezeVal)) != "0" {
			t.Fatalf("cgroup.freeze = %q, want 0", string(freezeVal))
		}
	})
}

func TestExecuteDumpWithOptionsSkipOrphanEpollEnv(t *testing.T) {
	// Pollute parent env to confirm default/false strictly strips it rather than inheriting.
	t.Setenv(SkipOrphanEpollEnvVar, "1")

	cases := []struct {
		name    string
		runOpts *DumpRunOptions
		want    string
	}{
		{name: "nil_runopts_unset", runOpts: nil, want: "UNSET"},
		{name: "false_unset", runOpts: &DumpRunOptions{SkipOrphanEpoll: false}, want: "UNSET"},
		{name: "true_set_1", runOpts: &DumpRunOptions{SkipOrphanEpoll: true}, want: "1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outFile := filepath.Join(t.TempDir(), "env.txt")
			fakeCriu := filepath.Join(t.TempDir(), "fake-criu")
			script := fmt.Sprintf("#!/bin/sh\nif [ \"${%s+x}\" = x ]; then printf '%%s' \"$%s\" > %q; else printf 'UNSET' > %q; fi\nexit 1\n",
				SkipOrphanEpollEnvVar, SkipOrphanEpollEnvVar, outFile, outFile)
			if err := os.WriteFile(fakeCriu, []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
			_, _ = ExecuteDumpWithOptions(t.Context(), &criurpc.CriuOpts{}, t.TempDir(), &types.CRIUSettings{BinaryPath: fakeCriu}, tc.runOpts, logr.Discard())
			got, err := os.ReadFile(outFile)
			if err != nil {
				t.Fatalf("read env capture: %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("%s = %q, want %q", SkipOrphanEpollEnvVar, string(got), tc.want)
			}
		})
	}
}

func TestPinnedCRIUExecWrapperEndToEndAndFallback(t *testing.T) {
	gccPath, err := exec.LookPath("gcc")
	if err != nil {
		t.Skipf("gcc unavailable: %v", err)
	}

	bundleDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(bundleDir, nsmount.BundleLibcDir), 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Unit-test fallback when criu is a mock shell script.
	scriptCriu := filepath.Join(bundleDir, "criu")
	if err := os.WriteFile(scriptCriu, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	pinned, fallbackPath, err := openPinnedCRIURestoreFiles(bundleDir)
	if err != nil {
		t.Fatalf("openPinnedCRIURestoreFiles(script fallback): %v", err)
	}
	if pinned != nil || fallbackPath != scriptCriu {
		t.Fatalf("got (%v, %q), want (nil, %q)", pinned, fallbackPath, scriptCriu)
	}

	// 2. Compile real static criu-pinned-exec and a dynamic mock criu ELF binary.
	wrapperSrc := filepath.Join("..", "..", "cmd", "criu-pinned-exec", "main.c")
	wrapperBin := filepath.Join(bundleDir, "criu-pinned-exec")
	if out, err := exec.Command(gccPath, "-static", "-O2", "-Wall", "-Wextra", "-Werror", "-o", wrapperBin, wrapperSrc).CombinedOutput(); err != nil {
		t.Fatalf("compile static criu-pinned-exec: %v\n%s", err, out)
	}

	mockCriuC := filepath.Join(t.TempDir(), "mock_criu.c")
	mockCriuSrc := `#include <fcntl.h>
#include <stdio.h>
#include <unistd.h>
int main(int argc, char **argv) {
  int fd3_open = (fcntl(3, F_GETFD) >= 0);
  int fd4_open = (fcntl(4, F_GETFD) >= 0);
  int fd5_open = (fcntl(5, F_GETFD) >= 0);
  printf("argc=%d arg1=%s arg2=%s fd3=%d fd4=%d fd5=%d\n",
         argc,
         argc > 1 ? argv[1] : "",
         argc > 2 ? argv[2] : "",
         fd3_open, fd4_open, fd5_open);
  return 0;
}
`
	if err := os.WriteFile(mockCriuC, []byte(mockCriuSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(scriptCriu); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(gccPath, "-O2", "-o", scriptCriu, mockCriuC).CombinedOutput(); err != nil {
		t.Fatalf("compile dynamic mock criu: %v\n%s", err, out)
	}

	lddOut, err := exec.Command("ldd", scriptCriu).CombinedOutput()
	if err != nil {
		t.Fatalf("ldd mock criu: %v\n%s", err, lddOut)
	}
	var hostLoader string
	for field := range strings.FieldsSeq(string(lddOut)) {
		if strings.HasPrefix(field, "/") && strings.Contains(filepath.Base(field), "ld-linux") {
			if _, stErr := os.Stat(field); stErr == nil {
				hostLoader = field
				break
			}
		}
	}
	if hostLoader == "" {
		t.Fatalf("host ld-linux not found in ldd:\n%s", lddOut)
	}
	loaderBytes, err := os.ReadFile(hostLoader)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, nsmount.BundleLibcDir, nsmount.BundleLoader), loaderBytes, 0o755); err != nil {
		t.Fatal(err)
	}

	// 3. Symlinked criu-pinned-exec must fail closed with ELOOP.
	if err := os.Rename(wrapperBin, wrapperBin+".real"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(wrapperBin+".real", wrapperBin); err != nil {
		t.Fatal(err)
	}
	if _, _, sErr := openPinnedCRIURestoreFiles(bundleDir); !errors.Is(sErr, unix.ELOOP) {
		t.Fatalf("expected ELOOP on symlinked criu-pinned-exec, got %v", sErr)
	}
	if err := os.Remove(wrapperBin); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(wrapperBin+".real", wrapperBin); err != nil {
		t.Fatal(err)
	}

	// 4. Open pinned files, verify deterministic FD layout (3, 4, 5), and execute via /proc/self/fd/3!
	pinnedExec, fb, err := openPinnedCRIURestoreFiles(bundleDir)
	if err != nil || pinnedExec == nil || fb != "" {
		t.Fatalf("openPinnedCRIURestoreFiles = (%v, %q, %v), want non-nil pinnedExec", pinnedExec, fb, err)
	}
	defer pinnedExec.closeAll()

	confMemfd, err := createSealedConfigMemfd("conf", "shell-job\n")
	if err != nil {
		t.Fatal(err)
	}
	defer confMemfd.Close()
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer rPipe.Close()
	defer wPipe.Close()

	opts := &criurpc.CriuOpts{}
	wrapperChildPath, _, total := attachCRIUExtraFilesAndPinnedExec(
		nil,
		opts,
		map[string]*os.File{"extNetNs": rPipe},
		confMemfd,
		nil,
		pinnedExec,
	)
	if wrapperChildPath != "/proc/self/fd/3" || total != 5 {
		t.Fatalf("wrapperChildPath=%q total=%d, want /proc/self/fd/3 and 5", wrapperChildPath, total)
	}
	if opts.GetConfigFile() != "/proc/self/fd/6" {
		t.Fatalf("opts.ConfigFile = %q, want /proc/self/fd/6", opts.GetConfigFile())
	}
	if len(opts.GetInheritFd()) != 1 || opts.GetInheritFd()[0].GetKey() != "extNetNs" || opts.GetInheritFd()[0].GetFd() != 7 {
		t.Fatalf("opts.InheritFd = %+v, want [extNetNs -> 7]", opts.GetInheritFd())
	}

	cmd := exec.Command(wrapperChildPath, "swrk", "9")
	cmd.ExtraFiles = []*os.File{
		pinnedExec.wrapper, // fd 3
		pinnedExec.loader,  // fd 4
		pinnedExec.criuBin, // fd 5
	}
	out, runErr := cmd.CombinedOutput()
	if runErr != nil {
		t.Fatalf("exec pinned wrapper via /proc/self/fd/3 failed: %v\n%s", runErr, out)
	}
	if got, want := strings.TrimSpace(string(out)), "argc=3 arg1=swrk arg2=9 fd3=0 fd4=0 fd5=1"; got != want {
		t.Fatalf("pinned criu output = %q, want %q", got, want)
	}
}

func TestAttachCRIUExtraFilesWithStagingMntNs(t *testing.T) {
	confMemfd, err := createSealedConfigMemfd("conf", "shell-job\n")
	if err != nil {
		t.Fatal(err)
	}
	defer confMemfd.Close()

	netR, netW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer netR.Close()
	defer netW.Close()

	mntR, mntW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer mntR.Close()
	defer mntW.Close()

	inetMemfd, err := createSealedConfigMemfd("inet", "10.0.0.1 10.0.0.2\n")
	if err != nil {
		t.Fatal(err)
	}
	defer inetMemfd.Close()

	opts := &criurpc.CriuOpts{}
	wrapperPath, inetPath, restoreMntNsFD, total := attachCRIUExtraFilesWithStagingMntNs(
		nil,
		opts,
		map[string]*os.File{"extNetNs": netR},
		confMemfd,
		inetMemfd,
		nil,
		mntR,
	)
	if wrapperPath != "" {
		t.Fatalf("wrapperPath = %q, want empty when pinned is nil", wrapperPath)
	}
	if total != 4 {
		t.Fatalf("totalExtraFiles = %d, want 4", total)
	}
	// Sorted keys:
	// fd 3: __hibernaut_criu_inet_remap
	// fd 4: __hibernaut_criu_restore_conf
	// fd 5: __hibernaut_criu_restore_mntns
	// fd 6: extNetNs
	if inetPath != "/proc/self/fd/3" {
		t.Fatalf("inetPath = %q, want /proc/self/fd/3", inetPath)
	}
	if opts.GetConfigFile() != "/proc/self/fd/4" {
		t.Fatalf("opts.ConfigFile = %q, want /proc/self/fd/4", opts.GetConfigFile())
	}
	if restoreMntNsFD != "5" {
		t.Fatalf("restoreMntNsFD = %q, want \"5\"", restoreMntNsFD)
	}
	if len(opts.GetInheritFd()) != 1 || opts.GetInheritFd()[0].GetKey() != "extNetNs" || opts.GetInheritFd()[0].GetFd() != 6 {
		t.Fatalf("opts.InheritFd = %+v, want only [extNetNs -> 6] (staging mntns must not be added to CRIU --inherit-fd)", opts.GetInheritFd())
	}
}

func TestOpenPinnedTmpfsHelperAndExtraFiles(t *testing.T) {
	if _, err := exec.LookPath("gcc"); err != nil {
		t.Skip("gcc not available")
	}
	src := filepath.Join(t.TempDir(), "helper.c")
	if err := os.WriteFile(src, []byte("int main(void) { return 0; }\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Static ELF is accepted.
	staticBundle := t.TempDir()
	staticBin := filepath.Join(staticBundle, "nsrestore")
	if out, err := exec.Command("gcc", "-static", "-O2", "-o", staticBin, src).CombinedOutput(); err != nil {
		t.Skipf("gcc -static unavailable: %v (%s)", err, out)
	}
	f, err := openPinnedTmpfsHelper(staticBundle)
	if err != nil || f == nil {
		t.Fatalf("openPinnedTmpfsHelper(static) = %v, %v; want non-nil file", f, err)
	}
	defer f.Close()

	// 2. Dynamic ELF with PT_INTERP is rejected.
	dynBundle := t.TempDir()
	dynBin := filepath.Join(dynBundle, "nsrestore")
	if out, err := exec.Command("gcc", "-O2", "-o", dynBin, src).CombinedOutput(); err != nil {
		t.Fatalf("gcc dynamic build failed: %v (%s)", err, out)
	}
	if bad, err := openPinnedTmpfsHelper(dynBundle); err == nil || !strings.Contains(err.Error(), "statically linked") {
		if bad != nil {
			_ = bad.Close()
		}
		t.Fatalf("openPinnedTmpfsHelper(dynamic) = %v, %v; want statically linked error", bad, err)
	}

	// 3. Symlink nsrestore inside bundleDir is rejected with ELOOP.
	symBundle := t.TempDir()
	if err := os.Symlink(staticBin, filepath.Join(symBundle, "nsrestore")); err != nil {
		t.Fatal(err)
	}
	if bad, err := openPinnedTmpfsHelper(symBundle); !errors.Is(err, unix.ELOOP) {
		if bad != nil {
			_ = bad.Close()
		}
		t.Fatalf("openPinnedTmpfsHelper(symlink) = %v, %v; want ELOOP", bad, err)
	}

	// 4. attachCRIUExtraFilesForRestore wires HIBERNAUT_TMPFS_HELPER_FD without polluting InheritFd.
	confMemfd, err := createSealedConfigMemfd("conf", "shell-job\n")
	if err != nil {
		t.Fatal(err)
	}
	defer confMemfd.Close()
	mntR, mntW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer mntR.Close()
	defer mntW.Close()

	opts := &criurpc.CriuOpts{}
	_, _, restoreMntNsFD, tmpfsHelperFD, total := attachCRIUExtraFilesForRestore(
		nil,
		opts,
		nil,
		confMemfd,
		nil,
		nil,
		mntR,
		f,
	)
	if total != 3 {
		t.Fatalf("total = %d, want 3", total)
	}
	if restoreMntNsFD != "4" || tmpfsHelperFD != "5" {
		t.Fatalf("restoreMntNsFD=%q tmpfsHelperFD=%q, want 4 and 5", restoreMntNsFD, tmpfsHelperFD)
	}
	if len(opts.GetInheritFd()) != 0 {
		t.Fatalf("opts.InheritFd = %+v, want empty", opts.GetInheritFd())
	}
}

func TestGPUMountAliasesHandlesStaleExternalNvidiaMount(t *testing.T) {
	// Case A: rc.14+ dump (BuildMountPolicyWithActiveGPUs skipped stale /dev/nvidia0)
	// only aliases active /dev/nvidia1 -> /dev/nvidia3.
	cleanManifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{
			SourceGPUUUIDs: []string{"GPU-B"},
			DevicePaths:    map[string]string{"GPU-B": "/dev/nvidia1"},
		},
		CRIUDump: types.CRIUDumpManifest{
			ExtMnt: map[string]string{
				"/dev/nvidia1": "/dev/nvidia1",
			},
		},
	}
	gotClean, err := GPUMountAliases(cleanManifest, "GPU-B=GPU-C", map[string]string{"GPU-C": "/dev/nvidia3"})
	if err != nil {
		t.Fatalf("GPUMountAliases(clean) error: %v", err)
	}
	wantClean := map[string]string{"/dev/nvidia1": "/dev/nvidia3"}
	if !reflect.DeepEqual(gotClean, wantClean) {
		t.Fatalf("GPUMountAliases(clean) = %v, want %v", gotClean, wantClean)
	}

	// Case B: pre-rc.14 checkpoint that recorded stale /dev/nvidia0 in ExtMnt
	// satisfies CRIU's external mount via fallbackTargetPath instead of failing.
	staleManifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{
			SourceGPUUUIDs: []string{"GPU-B"},
			DevicePaths:    map[string]string{"GPU-B": "/dev/nvidia1"},
		},
		CRIUDump: types.CRIUDumpManifest{
			ExtMnt: map[string]string{
				"/dev/nvidia0": "/dev/nvidia0",
				"/dev/nvidia1": "/dev/nvidia1",
			},
		},
	}
	gotStale, err := GPUMountAliases(staleManifest, "GPU-B=GPU-C", map[string]string{"GPU-C": "/dev/nvidia3"})
	if err != nil {
		t.Fatalf("GPUMountAliases(stale) error: %v", err)
	}
	wantStale := map[string]string{"/dev/nvidia0": "/dev/nvidia3", "/dev/nvidia1": "/dev/nvidia3"}
	if !reflect.DeepEqual(gotStale, wantStale) {
		t.Fatalf("GPUMountAliases(stale) = %v, want %v", gotStale, wantStale)
	}
}
