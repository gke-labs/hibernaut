// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/creds"
	criu_core "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-core"
	criu_sa "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-sa"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/pstree"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/siginfo"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

func coreEntry(withCreds bool, label string) *criu_core.CoreEntry {
	entry := &criu_core.CoreEntry{Mtype: criu_core.CoreEntry_X86_64.Enum()}
	if !withCreds {
		return entry
	}
	c := &creds.CredsEntry{
		Uid: proto.Uint32(0), Gid: proto.Uint32(0), Euid: proto.Uint32(0), Egid: proto.Uint32(0),
		Suid: proto.Uint32(0), Sgid: proto.Uint32(0), Fsuid: proto.Uint32(0), Fsgid: proto.Uint32(0),
		Secbits: proto.Uint32(0),
	}
	if label != "" {
		c.LsmProfile = proto.String(label)
	}
	entry.ThreadCore = &criu_core.ThreadCoreEntry{
		FutexRla: proto.Uint64(0), FutexRlaLen: proto.Uint32(0), Creds: c,
	}
	return entry
}

func writeCoreImage(t *testing.T, dir, name string, entries ...*criu_core.CoreEntry) {
	t.Helper()
	image := &crit.CriuImage{Magic: coreImageMagic}
	for _, e := range entries {
		image.Entries = append(image.Entries, &crit.CriuEntry{Message: e})
	}
	f, err := os.Create(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := crit.New(nil, f, "", false, false).Encode(image); err != nil {
		t.Fatal(err)
	}
}

func TestCheckRecordedLSMLabels(t *testing.T) {
	const profile = "apparmor:cri-containerd.apparmor.d"
	for name, tc := range map[string]struct {
		images  map[string][]*criu_core.CoreEntry
		profile string
		wantErr string
	}{
		"every process labeled": {
			images: map[string][]*criu_core.CoreEntry{
				"core-1.img": {coreEntry(true, "cri-containerd.apparmor.d")},
				"core-2.img": {coreEntry(true, "cri-containerd.apparmor.d")},
			},
			profile: profile,
		},
		// The target's label replaces it, as it replaces any recorded label.
		"a process in a child profile": {
			images: map[string][]*criu_core.CoreEntry{
				"core-1.img": {coreEntry(true, "cri-containerd.apparmor.d//restricted")},
			},
			profile: profile,
		},
		"a zombie has no credentials": {
			images: map[string][]*criu_core.CoreEntry{
				"core-1.img": {coreEntry(true, "cri-containerd.apparmor.d")},
				"core-2.img": {coreEntry(false, "")},
			},
			profile: profile,
		},
		"one process without a label": {
			images: map[string][]*criu_core.CoreEntry{
				"core-1.img": {coreEntry(true, "cri-containerd.apparmor.d")},
				"core-2.img": {coreEntry(true, "")},
			},
			profile: profile,
			wantErr: "core-2.img",
		},
		"no credentials at all": {
			images:  map[string][]*criu_core.CoreEntry{"core-1.img": {coreEntry(false, "")}},
			profile: profile,
			wantErr: "no CRIU process credentials",
		},
		"no core images": {
			profile: profile,
			wantErr: "no CRIU process credentials",
		},
		"target without a label": {
			images:  map[string][]*criu_core.CoreEntry{"core-1.img": {coreEntry(true, "")}},
			profile: LSMProfileNone,
		},
		"no profile passed": {
			images: map[string][]*criu_core.CoreEntry{"core-1.img": {coreEntry(true, "")}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			for imageName, entries := range tc.images {
				writeCoreImage(t, dir, imageName, entries...)
			}
			err := CheckRecordedLSMLabels(dir, tc.profile)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("CheckRecordedLSMLabels: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("CheckRecordedLSMLabels = %v, want an error with %q", err, tc.wantErr)
			}
		})
	}
}

// A core image that is a symlink could point anywhere; it is refused, not
// followed.
func TestCheckRecordedLSMLabelsRefusesSymlinkedImage(t *testing.T) {
	dir, other := t.TempDir(), t.TempDir()
	writeCoreImage(t, other, "elsewhere.img", coreEntry(true, "cri-containerd.apparmor.d"))
	if err := os.Symlink(filepath.Join(other, "elsewhere.img"), filepath.Join(dir, "core-1.img")); err != nil {
		t.Fatal(err)
	}
	if err := CheckRecordedLSMLabels(dir, "apparmor:cri-containerd.apparmor.d"); err == nil {
		t.Fatal("CheckRecordedLSMLabels followed a symlinked core image")
	}
}

func TestReadRecordedAndCheckManifestLSMLabels(t *testing.T) {
	const profile = "apparmor:cri-containerd.apparmor.d"

	t.Run("all labeled processes deduplicate and pass O(1) manifest check", func(t *testing.T) {
		dir := t.TempDir()
		writeCoreImage(t, dir, "core-1.img", coreEntry(true, "cri-containerd.apparmor.d"))
		writeCoreImage(t, dir, "core-2.img",
			coreEntry(true, "cri-containerd.apparmor.d"),
			coreEntry(true, "cri-containerd.apparmor.d//child"),
			coreEntry(false, ""),
		)
		labels, err := ReadRecordedLSMLabels(dir)
		if err != nil {
			t.Fatalf("ReadRecordedLSMLabels: %v", err)
		}
		want := []string{"cri-containerd.apparmor.d", "cri-containerd.apparmor.d//child"}
		if !slices.Equal(labels, want) {
			t.Fatalf("labels = %q, want %q", labels, want)
		}
		if err := CheckManifestLSMLabels(labels, profile); err != nil {
			t.Fatalf("CheckManifestLSMLabels: %v", err)
		}
	})

	t.Run("mixed labeled and unlabeled processes preserve empty marker and fail confined restore", func(t *testing.T) {
		dir := t.TempDir()
		writeCoreImage(t, dir, "core-1.img", coreEntry(true, "cri-containerd.apparmor.d"))
		writeCoreImage(t, dir, "core-2.img", coreEntry(true, ""))
		labels, err := ReadRecordedLSMLabels(dir)
		if err != nil {
			t.Fatalf("ReadRecordedLSMLabels: %v", err)
		}
		want := []string{"", "cri-containerd.apparmor.d"}
		if !slices.Equal(labels, want) {
			t.Fatalf("labels = %q, want %q", labels, want)
		}
		if err := CheckManifestLSMLabels(labels, profile); err == nil || !strings.Contains(err.Error(), "no security label") {
			t.Fatalf("CheckManifestLSMLabels(confined) = %v, want missing security label error", err)
		}
		if err := CheckManifestLSMLabels(labels, LSMProfileNone); err != nil {
			t.Fatalf("CheckManifestLSMLabels(none) = %v, want nil", err)
		}
		if err := CheckManifestLSMLabels(labels, ""); err != nil {
			t.Fatalf("CheckManifestLSMLabels(empty) = %v, want nil", err)
		}
	})

	t.Run("empty credentials fail confined restore and pass unconfined restore", func(t *testing.T) {
		dir := t.TempDir()
		writeCoreImage(t, dir, "core-1.img", coreEntry(false, ""))
		labels, err := ReadRecordedLSMLabels(dir)
		if err != nil {
			t.Fatalf("ReadRecordedLSMLabels: %v", err)
		}
		if labels == nil || len(labels) != 0 {
			t.Fatalf("labels = %#v, want non-nil empty slice", labels)
		}
		if err := CheckManifestLSMLabels(labels, profile); err == nil || !strings.Contains(err.Error(), "no CRIU process credentials") {
			t.Fatalf("CheckManifestLSMLabels(confined) = %v, want no credentials error", err)
		}
		if err := CheckManifestLSMLabels(labels, LSMProfileNone); err != nil {
			t.Fatalf("CheckManifestLSMLabels(none) = %v", err)
		}
	})
}

func TestRemoveKdatCache(t *testing.T) {
	t.Run("removes the cache", func(t *testing.T) {
		root := t.TempDir()
		mustMkdir(t, filepath.Join(root, "run"))
		mustWrite(t, filepath.Join(root, "run", "criu.kdat"))
		if err := RemoveKdatCache(root); err != nil {
			t.Fatalf("RemoveKdatCache: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(root, "run", "criu.kdat")); !os.IsNotExist(err) {
			t.Fatalf("cache still there: %v", err)
		}
	})
	t.Run("no cache, no /run", func(t *testing.T) {
		root := t.TempDir()
		if err := RemoveKdatCache(root); err != nil {
			t.Fatalf("RemoveKdatCache without /run: %v", err)
		}
		mustMkdir(t, filepath.Join(root, "run"))
		if err := RemoveKdatCache(root); err != nil {
			t.Fatalf("RemoveKdatCache without the cache: %v", err)
		}
	})
	t.Run("removes a symlinked cache, not its target", func(t *testing.T) {
		root, outside := t.TempDir(), t.TempDir()
		target := filepath.Join(outside, "criu.kdat")
		mustWrite(t, target)
		mustMkdir(t, filepath.Join(root, "run"))
		if err := os.Symlink(target, filepath.Join(root, "run", "criu.kdat")); err != nil {
			t.Fatal(err)
		}
		if err := RemoveKdatCache(root); err != nil {
			t.Fatalf("RemoveKdatCache: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(root, "run", "criu.kdat")); !os.IsNotExist(err) {
			t.Fatalf("symlink still there: %v", err)
		}
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("symlink target was touched: %v", err)
		}
	})
	t.Run("/run symlinked outside the root", func(t *testing.T) {
		root, outside := t.TempDir(), t.TempDir()
		target := filepath.Join(outside, "criu.kdat")
		mustWrite(t, target)
		if err := os.Symlink(outside, filepath.Join(root, "run")); err != nil {
			t.Fatal(err)
		}
		if err := RemoveKdatCache(root); err != nil {
			t.Fatalf("RemoveKdatCache: %v", err)
		}
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("file outside the root was removed: %v", err)
		}
	})
}

func TestRemoveKdatCacheReadOnlyRunMount(t *testing.T) {
	if os.Getenv("HIBERNAUT_REMOVE_KDAT_RO_SUBTEST") == "1" {
		mountReadOnlyRun := func(t *testing.T, withPreExistingKdat bool) string {
			t.Helper()
			root := t.TempDir()
			srcRun := t.TempDir()
			if withPreExistingKdat {
				mustWrite(t, filepath.Join(srcRun, "criu.kdat"))
			}
			runDir := filepath.Join(root, "run")
			mustMkdir(t, runDir)
			if err := unix.Mount(srcRun, runDir, "", unix.MS_BIND, ""); err != nil {
				t.Fatalf("bind mount /run: %v", err)
			}
			t.Cleanup(func() { _ = unix.Unmount(runDir, unix.MNT_DETACH) })
			var sfs unix.Statfs_t
			if err := unix.Statfs(runDir, &sfs); err != nil {
				t.Fatalf("statfs /run: %v", err)
			}
			keepFlags := uintptr(sfs.Flags) & (unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC | unix.MS_NOATIME | unix.MS_NODIRATIME | unix.MS_RELATIME)
			if err := unix.Mount("", runDir, "", keepFlags|unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""); err != nil {
				t.Fatalf("remount /run MS_RDONLY: %v", err)
			}
			// Confirm Linux VFS returns EROFS on direct unlink against this MS_RDONLY mount,
			// even when criu.kdat does not exist (mnt_want_write runs before negative dentry lookup).
			if uErr := unix.Unlink(filepath.Join(runDir, "criu.kdat")); !errors.Is(uErr, unix.EROFS) {
				t.Fatalf("expected raw unlink on MS_RDONLY /run to return EROFS, got %v", uErr)
			}
			return root
		}

		// 1. Read-only /run without criu.kdat (primary reproduction).
		roWithoutKdat := mountReadOnlyRun(t, false)
		if err := RemoveKdatCache(roWithoutKdat); err != nil {
			t.Fatalf("RemoveKdatCache on MS_RDONLY /run without criu.kdat returned error: %v", err)
		}

		// 2. Read-only /run with pre-existing criu.kdat baked into image layer.
		roWithKdat := mountReadOnlyRun(t, true)
		if err := RemoveKdatCache(roWithKdat); err != nil {
			t.Fatalf("RemoveKdatCache on MS_RDONLY /run with pre-existing criu.kdat returned error: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(roWithKdat, "run", "criu.kdat")); err != nil {
			t.Fatalf("expected pre-existing criu.kdat on MS_RDONLY /run to remain intact, got %v", err)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestRemoveKdatCacheReadOnlyRunMount$", "-test.v")
	cmd.Env = append(os.Environ(), "HIBERNAUT_REMOVE_KDAT_RO_SUBTEST=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
	}
	out, err := cmd.CombinedOutput()
	if errors.Is(err, syscall.EPERM) || (strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec")) {
		t.Skipf("unprivileged CLONE_NEWUSER|CLONE_NEWNS unavailable: %v (%s)", err, out)
	}
	if err != nil {
		t.Fatalf("read-only /run RemoveKdatCache subtest failed: %v\n%s", err, out)
	}
}

func mustMkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func mustWrite(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("cache"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func makeCRIUSigactions62(ignored map[int]bool) []*criu_sa.SaEntry {
	zero := uint64(0)
	out := make([]*criu_sa.SaEntry, 0, 62)
	for sig := 1; sig <= 64; sig++ {
		if sig == int(unix.SIGKILL) || sig == int(unix.SIGSTOP) {
			continue
		}
		action := uint64(0)
		if ignored[sig] {
			action = linuxSigIgn
		}
		out = append(out, &criu_sa.SaEntry{
			Sigaction: &action,
			Flags:     &zero,
			Restorer:  &zero,
			Mask:      &zero,
		})
	}
	return out
}

func makeSigQueue(signos ...int) *siginfo.SignalQueueEntry {
	entries := make([]*siginfo.SiginfoEntry, 0, len(signos))
	for _, s := range signos {
		raw := make([]byte, 128)
		binary.LittleEndian.PutUint32(raw[:4], uint32(int32(s)))
		entries = append(entries, &siginfo.SiginfoEntry{Siginfo: raw})
	}
	return &siginfo.SignalQueueEntry{Signals: entries}
}

func TestCheckPendingFatalSignals(t *testing.T) {
	t.Run("empty checkpoint dir passes", func(t *testing.T) {
		if err := CheckPendingFatalSignals(t.TempDir()); err != nil {
			t.Fatalf("CheckPendingFatalSignals: %v", err)
		}
	})

	t.Run("pending non-fatal SIGUSR1 passes", func(t *testing.T) {
		dir := t.TempDir()
		entry := coreEntry(true, "cri-containerd.apparmor.d")
		entry.Tc = &criu_core.TaskCoreEntry{
			TaskState:   proto.Uint32(1),
			ExitCode:    proto.Uint32(0),
			Personality: proto.Uint32(0),
			Flags:       proto.Uint32(0),
			BlkSigset:   proto.Uint64(0),
			Comm:        proto.String("python3"),
			SignalsS:    makeSigQueue(int(unix.SIGUSR1)),
			Sigactions:  makeCRIUSigactions62(nil),
		}
		writeCoreImage(t, dir, "core-100.img", entry)
		if err := CheckPendingFatalSignals(dir); err != nil {
			t.Fatalf("CheckPendingFatalSignals(SIGUSR1): %v", err)
		}
	})

	t.Run("pending unignored SIGTERM in SignalsS fails", func(t *testing.T) {
		dir := t.TempDir()
		entry := coreEntry(true, "cri-containerd.apparmor.d")
		entry.Tc = &criu_core.TaskCoreEntry{
			TaskState:   proto.Uint32(1),
			ExitCode:    proto.Uint32(0),
			Personality: proto.Uint32(0),
			Flags:       proto.Uint32(0),
			BlkSigset:   proto.Uint64(0),
			Comm:        proto.String("python3"),
			SignalsS:    makeSigQueue(int(unix.SIGTERM)),
			Sigactions:  makeCRIUSigactions62(nil),
		}
		writeCoreImage(t, dir, "core-100.img", entry)
		err := CheckPendingFatalSignals(dir)
		if err == nil || !strings.Contains(err.Error(), "SIGTERM") {
			t.Fatalf("CheckPendingFatalSignals(SIGTERM) = %v, want SIGTERM rejection", err)
		}
	})

	t.Run("pending SIGTERM ignored via SIG_IGN in 62-entry table passes including worker thread via pstree", func(t *testing.T) {
		dir := t.TempDir()
		leader := coreEntry(true, "cri-containerd.apparmor.d")
		leader.Tc = &criu_core.TaskCoreEntry{
			TaskState:   proto.Uint32(1),
			ExitCode:    proto.Uint32(0),
			Personality: proto.Uint32(0),
			Flags:       proto.Uint32(0),
			BlkSigset:   proto.Uint64(0),
			Comm:        proto.String("python3"),
			SignalsS:    makeSigQueue(int(unix.SIGTERM)),
			Sigactions:  makeCRIUSigactions62(map[int]bool{int(unix.SIGTERM): true}),
		}
		worker := coreEntry(true, "cri-containerd.apparmor.d")
		worker.ThreadCore.SignalsP = makeSigQueue(int(unix.SIGTERM))
		writeCoreImage(t, dir, "core-100.img", leader)
		writeCoreImage(t, dir, "core-101.img", worker)

		psFile, err := os.Create(filepath.Join(dir, pstreeImageName))
		if err != nil {
			t.Fatal(err)
		}
		psImg := &crit.CriuImage{
			Magic: pstreeImageMagic,
			Entries: []*crit.CriuEntry{{
				Message: &pstree.PstreeEntry{
					Pid:     proto.Uint32(100),
					Ppid:    proto.Uint32(1),
					Pgid:    proto.Uint32(100),
					Sid:     proto.Uint32(100),
					Threads: []uint32{100, 101},
				},
			}},
		}
		if err := crit.New(nil, psFile, "", false, false).Encode(psImg); err != nil {
			_ = psFile.Close()
			t.Fatal(err)
		}
		_ = psFile.Close()

		if err := CheckPendingFatalSignals(dir); err != nil {
			t.Fatalf("CheckPendingFatalSignals(SIGTERM SIG_IGN) = %v, want nil", err)
		}
	})

	t.Run("pending unignored SIGINT on worker thread SignalsP fails", func(t *testing.T) {
		dir := t.TempDir()
		worker := coreEntry(true, "cri-containerd.apparmor.d")
		worker.ThreadCore.SignalsP = makeSigQueue(int(unix.SIGINT))
		writeCoreImage(t, dir, "core-101.img", worker)
		err := CheckPendingFatalSignals(dir)
		if err == nil || !strings.Contains(err.Error(), "SIGINT") {
			t.Fatalf("CheckPendingFatalSignals(SIGINT) = %v, want SIGINT rejection", err)
		}
	})
}
