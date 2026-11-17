// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestRC16M01CaptureRootfsDiffSymlinkSwapAndFilteredKeepPaths(t *testing.T) {
	t.Run("symlink swap after tar -cf fails closed with ELOOP and zero host bytes", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		hostSecretDir := t.TempDir()

		const secretContent = "SUPER-SECRET-AGENT-KSA-TOKEN-DO-NOT-ARCHIVE"
		if err := os.WriteFile(filepath.Join(hostSecretDir, "token"), []byte(secretContent), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(upperDir, "app", "excluded-cache"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(upperDir, "app", "keep-normal.txt"), []byte("normal"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(upperDir, "app", "excluded-cache", "token"), []byte("benign-container-file"), 0o600); err != nil {
			t.Fatal(err)
		}

		origHook := testBeforeKeepAppendHook
		t.Cleanup(func() { testBeforeKeepAppendHook = origHook })
		swapped := false
		testBeforeKeepAppendHook = func(uDir, _ string) {
			swapped = true
			victim := filepath.Join(uDir, "app", "excluded-cache")
			_ = os.RemoveAll(victim)
			if sErr := os.Symlink(hostSecretDir, victim); sErr != nil {
				t.Errorf("symlink swap failed: %v", sErr)
			}
		}

		_, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{
			Exclusions: types.OverlaySettings{Exclusions: []string{"/app/excluded-cache"}},
			Keep:       []string{"/app/excluded-cache/token"},
		})
		if !swapped {
			t.Fatal("expected testBeforeKeepAppendHook to fire")
		}
		if !errors.Is(err, ErrKeptFilesMissing) || !errors.Is(err, unix.ELOOP) {
			t.Fatalf("CaptureRootfsDiff symlink-swap error = %v, want ErrKeptFilesMissing + ELOOP", err)
		}
		if _, stErr := os.Stat(filepath.Join(checkpointDir, rootfsDiffFilename)); !os.IsNotExist(stErr) {
			t.Fatalf("expected rootfs-diff.tar not to be published on failed Keep append, got %v", stErr)
		}
		entries, rdErr := os.ReadDir(checkpointDir)
		if rdErr != nil {
			t.Fatal(rdErr)
		}
		for _, ent := range entries {
			raw, _ := os.ReadFile(filepath.Join(checkpointDir, ent.Name()))
			if bytes.Contains(raw, []byte("SUPER-SECRET")) {
				t.Fatalf("checkpoint artifact %s leaked host secret content", ent.Name())
			}
		}
	})

	t.Run("in-process Keep append preserves payload mode mtime and user xattrs while filtering forbidden Keep paths", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		targetRoot := t.TempDir()

		for _, dir := range []string{
			filepath.Join(upperDir, "app", "excluded-open"),
			filepath.Join(upperDir, "var", "criu-work"),
			filepath.Join(upperDir, "mnt", "bind-vol"),
			filepath.Join(upperDir, "tmp"),
		} {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(upperDir, "app", "regular.txt"), []byte("visible"), 0o644); err != nil {
			t.Fatal(err)
		}
		// Include a 1024-byte trailing zero tail to exercise findTarAppendOffset on zero-filled file payloads.
		keptPayload := append([]byte("open-unlinked-model-shard:"), make([]byte, 1024)...)
		keptPath := filepath.Join(upperDir, "app", "excluded-open", "weights.bin")
		if err := os.WriteFile(keptPath, keptPayload, 0o640); err != nil {
			t.Fatal(err)
		}
		wantMtime := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
		if err := os.Chtimes(keptPath, wantMtime, wantMtime); err != nil {
			t.Fatal(err)
		}
		hasUserXattr := unix.Setxattr(keptPath, "user.hibernaut_tag", []byte("kept-v1"), 0) == nil

		// Populate files under forbidden Keep locations; none of them may be kept.
		if err := os.WriteFile(filepath.Join(upperDir, "var", "criu-work", "dump.log"), []byte("criu-internal"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(upperDir, "mnt", "bind-vol", "secret.txt"), []byte("bind-secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(upperDir, "tmp", "cuinterpose-99.sock"), []byte("fake-sock"), 0o600); err != nil {
			t.Fatal(err)
		}

		diff, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{
			Exclusions: types.OverlaySettings{
				Exclusions: []string{"/app/excluded-open", "/tmp/cuinterpose-*.sock"},
			},
			BindMountDests: []string{"/mnt/bind-vol"},
			Keep: []string{
				"/app/excluded-open/weights.bin",
				"/var/criu-work/dump.log",
				"/mnt/bind-vol/secret.txt",
				"/tmp/cuinterpose-99.sock",
			},
		})
		if err != nil {
			t.Fatalf("CaptureRootfsDiff: %v", err)
		}
		if len(diff.Kept) != 1 || diff.Kept[0] != "/app/excluded-open/weights.bin" {
			t.Fatalf("diff.Kept = %v, want [/app/excluded-open/weights.bin]", diff.Kept)
		}

		members, mErr := archiveMembers(diff.Path)
		if mErr != nil {
			t.Fatal(mErr)
		}
		for _, forbidden := range []string{"var/criu-work/dump.log", "mnt/bind-vol/secret.txt", "tmp/cuinterpose-99.sock"} {
			if _, exists := members[forbidden]; exists {
				t.Fatalf("forbidden Keep path %q was archived into rootfs-diff.tar", forbidden)
			}
		}

		if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		restoredKept := filepath.Join(targetRoot, "app", "excluded-open", "weights.bin")
		gotBytes, rErr := os.ReadFile(restoredKept)
		if rErr != nil || !bytes.Equal(gotBytes, keptPayload) {
			t.Fatalf("restored kept file mismatch: err=%v len=%d want=%d", rErr, len(gotBytes), len(keptPayload))
		}
		st, stErr := os.Stat(restoredKept)
		if stErr != nil {
			t.Fatal(stErr)
		}
		if st.Mode().Perm() != 0o640 {
			t.Fatalf("restored kept file perm = %04o, want 0640", st.Mode().Perm())
		}
		if !st.ModTime().Truncate(time.Second).Equal(wantMtime) {
			t.Fatalf("restored kept file mtime = %v, want %v", st.ModTime(), wantMtime)
		}
		if hasUserXattr {
			xbuf := make([]byte, 32)
			n, xErr := unix.Getxattr(restoredKept, "user.hibernaut_tag", xbuf)
			if xErr != nil || string(xbuf[:n]) != "kept-v1" {
				t.Fatalf("restored user xattr = %q (%v), want kept-v1", string(xbuf[:max(n, 0)]), xErr)
			}
		}
	})
}

func TestRC16M02M03OverlayVarRunEmptyDirAndCrossMountConfinement(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_OVERLAY_SEC_USERNS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRC16M02M03OverlayVarRunEmptyDirAndCrossMountConfinement$", "-test.v")
		cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_OVERLAY_SEC_USERNS=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		out, err := cmd.CombinedOutput()
		if errors.Is(err, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") {
			t.Skipf("unprivileged userns unavailable: %v (%s)", err, out)
		}
		if err != nil {
			t.Fatalf("userns child failed: %v\n%s", err, out)
		}
		if !strings.Contains(string(out), "OVERLAY_SEC_USERNS_VERIFIED=1") {
			t.Fatalf("userns child exited 0 without verification marker:\n%s", out)
		}
		return
	}

	// Setup Ubuntu-like container rootfs where /var/run -> /run.
	targetRoot := t.TempDir()
	for _, d := range []string{
		filepath.Join(targetRoot, "var"),
		filepath.Join(targetRoot, "run", "scratch"),
		filepath.Join(targetRoot, "mnt", "pvc"),
		filepath.Join(targetRoot, "snapshot-control"),
	} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../run", filepath.Join(targetRoot, "var", "run")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".", filepath.Join(targetRoot, "preexisting-root-alias")); err != nil {
		t.Fatal(err)
	}

	// 1. Mount real kubernetes.io~empty-dir bind mount at /run/scratch (resolved from /var/run/scratch).
	hostEmptyDirSrc := filepath.Join(t.TempDir(), "pods", "uid-m02", "volumes", "kubernetes.io~empty-dir", "scratch")
	if err := os.MkdirAll(hostEmptyDirSrc, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(hostEmptyDirSrc, filepath.Join(targetRoot, "run", "scratch"), "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount /run/scratch: %v", err)
	}
	defer unix.Unmount(filepath.Join(targetRoot, "run", "scratch"), unix.MNT_DETACH)

	// 2. Mount writable non-emptyDir PVC bind mount at /mnt/pvc and control mount at /snapshot-control.
	hostPVCSrc := filepath.Join(t.TempDir(), "csi-pd-pvc-vol")
	if err := os.MkdirAll(hostPVCSrc, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostPVCSrc, "committed.db"), []byte("intact-pvc"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(hostPVCSrc, filepath.Join(targetRoot, "mnt", "pvc"), "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount /mnt/pvc: %v", err)
	}
	defer unix.Unmount(filepath.Join(targetRoot, "mnt", "pvc"), unix.MNT_DETACH)

	hostCtrlSrc := filepath.Join(t.TempDir(), "snapshot-ctrl-src")
	if err := os.MkdirAll(hostCtrlSrc, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hostCtrlSrc, "sentinel"), []byte("keep-alive"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(hostCtrlSrc, filepath.Join(targetRoot, "snapshot-control"), "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount /snapshot-control: %v", err)
	}
	defer unix.Unmount(filepath.Join(targetRoot, "snapshot-control"), unix.MNT_DETACH)

	// Verify capture-time manifest construction + ResolveEmptyDirDestsInRoot.
	ociSpec := &specs.Spec{
		Mounts: []specs.Mount{
			{
				Destination: "/var/run/scratch",
				Type:        "bind",
				Source:      "/var/lib/kubelet/pods/uid-m02/volumes/kubernetes.io~empty-dir/scratch",
				Options:     []string{"rbind", "rw"},
			},
			{
				Destination: "/mnt/pvc",
				Type:        "bind",
				Source:      "/var/lib/kubelet/pods/uid-m02/volumes/kubernetes.io~csi/pvc-1/mount",
				Options:     []string{"rbind", "rw"},
			},
		},
	}
	ovManifest := types.NewOverlayManifest(types.OverlaySettings{}, "", ociSpec)
	ovManifest.EmptyDirDests = ResolveEmptyDirDestsInRoot(targetRoot, ovManifest.EmptyDirDests)
	wantEmptyDirs := []string{"/var/run/scratch", "/run/scratch"}
	if fmt.Sprint(ovManifest.EmptyDirDests) != fmt.Sprint(wantEmptyDirs) {
		t.Fatalf("EmptyDirDests = %v, want %v", ovManifest.EmptyDirDests, wantEmptyDirs)
	}

	writeCheckpointTar := func(mOverlay types.OverlayManifest, buildFn func(*tar.Writer)) string {
		ckpt := t.TempDir()
		cm := types.NewCheckpointManifest(
			"snap-m02",
			"trainer",
			types.CRIUDumpManifest{},
			types.SourcePodManifest{},
			mOverlay,
			types.HostManifest{},
		)
		if err := types.WriteManifest(ckpt, cm); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(filepath.Join(ckpt, rootfsDiffFilename))
		if err != nil {
			t.Fatal(err)
		}
		tw := tar.NewWriter(f)
		buildFn(tw)
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return ckpt
	}

	// Case (a): /var/run/scratch emptyDir extracts cleanly through /var/run -> ../run with 0 ELOOP!
	ckptVarRun := writeCheckpointTar(ovManifest, func(tw *tar.Writer) {
		payload := []byte("warm-restored-var-run-scratch\n")
		_ = tw.WriteHeader(&tar.Header{Name: "./var/run/scratch", Typeflag: tar.TypeDir, Mode: 0o755})
		_ = tw.WriteHeader(&tar.Header{Name: "./var/run/scratch/sub", Typeflag: tar.TypeDir, Mode: 0o750})
		_ = tw.WriteHeader(&tar.Header{
			Name:     "./var/run/scratch/sub/state.bin",
			Typeflag: tar.TypeReg,
			Size:     int64(len(payload)),
			Mode:     0o640,
		})
		_, _ = tw.Write(payload)
	})
	if err := ApplyRootfsDiffWithMounts(ckptVarRun, targetRoot, testBundle(t), nil, testr.New(t)); err != nil {
		t.Fatalf("Case (a) /var/run/scratch emptyDir restore failed (want 0 ELOOP): %v", err)
	}
	gotScratch, err := os.ReadFile(filepath.Join(hostEmptyDirSrc, "sub", "state.bin"))
	if err != nil || string(gotScratch) != "warm-restored-var-run-scratch\n" {
		t.Fatalf("restored /var/run/scratch content = %q (%v)", gotScratch, err)
	}

	// Case (b): writable non-emptyDir PVC at /mnt/pvc is refused with EXDEV (even if forged into EmptyDirDests!).
	forgedManifest := ovManifest
	forgedManifest.EmptyDirDests = append([]string{"/mnt/pvc"}, ovManifest.EmptyDirDests...)
	ckptPVC := writeCheckpointTar(forgedManifest, func(tw *tar.Writer) {
		p := []byte("overwrite-pvc")
		_ = tw.WriteHeader(&tar.Header{
			Name:     "./mnt/pvc/pwn.txt",
			Typeflag: tar.TypeReg,
			Size:     int64(len(p)),
			Mode:     0o644,
		})
		_, _ = tw.Write(p)
	})
	pvcErr := ApplyRootfsDiffWithMounts(ckptPVC, targetRoot, testBundle(t), nil, testr.New(t))
	if !errors.Is(pvcErr, unix.EXDEV) {
		t.Fatalf("Case (b) writable /mnt/pvc extraction error = %v, want EXDEV", pvcErr)
	}
	if _, stErr := os.Stat(filepath.Join(hostPVCSrc, "pwn.txt")); !os.IsNotExist(stErr) {
		t.Fatalf("pwn.txt written to /mnt/pvc despite EXDEV confinement: %v", stErr)
	}

	// Case (c1): archive-created root-alias -> . followed by root-alias/snapshot-control fails closed with EXDEV.
	ckptRootAlias := writeCheckpointTar(ovManifest, func(tw *tar.Writer) {
		p := []byte("wipe-control")
		_ = tw.WriteHeader(&tar.Header{Name: "./root-alias", Typeflag: tar.TypeSymlink, Linkname: ".", Mode: 0o777})
		_ = tw.WriteHeader(&tar.Header{Name: "./root-alias/snapshot-control", Typeflag: tar.TypeReg, Size: int64(len(p)), Mode: 0o644})
		_, _ = tw.Write(p)
	})
	aliasErr := ApplyRootfsDiffWithMounts(ckptRootAlias, targetRoot, testBundle(t), nil, testr.New(t))
	if !errors.Is(aliasErr, unix.EXDEV) {
		t.Fatalf("Case (c1) archive-created root-alias error = %v, want EXDEV", aliasErr)
	}

	// Case (c2): pre-existing image symlink preexisting-root-alias -> . attempting to wipe or fchmod 0000
	// /snapshot-control or /mnt/pvc leaves sentinel intact and mount mode 0755!
	ckptPreAlias := writeCheckpointTar(ovManifest, func(tw *tar.Writer) {
		p := []byte("attempt-wipe")
		_ = tw.WriteHeader(&tar.Header{Name: "./preexisting-root-alias/snapshot-control", Typeflag: tar.TypeReg, Size: int64(len(p)), Mode: 0o644})
		_, _ = tw.Write(p)
		_ = tw.WriteHeader(&tar.Header{Name: "./preexisting-root-alias/mnt/pvc", Typeflag: tar.TypeDir, Mode: 0o000})
	})
	_ = ApplyRootfsDiffWithMounts(ckptPreAlias, targetRoot, testBundle(t), nil, testr.New(t))
	gotSentinel, sErr := os.ReadFile(filepath.Join(hostCtrlSrc, "sentinel"))
	if sErr != nil || string(gotSentinel) != "keep-alive" {
		t.Fatalf("Case (c2) /snapshot-control/sentinel wiped through alias: %q (%v)", gotSentinel, sErr)
	}
	ctrlInfo, cErr := os.Stat(hostCtrlSrc)
	if cErr != nil || ctrlInfo.Mode().Perm() != 0o755 {
		t.Fatalf("Case (c2) /snapshot-control mode mutated: %v (%v)", ctrlInfo, cErr)
	}
	pvcInfo, pErr := os.Stat(hostPVCSrc)
	if pErr != nil || pvcInfo.Mode().Perm() != 0o755 {
		t.Fatalf("Case (c2) /mnt/pvc mode mutated to 0000 via replayArchivedDirectoryMetadataInRoot: %v (%v)", pvcInfo, pErr)
	}

	fmt.Println("OVERLAY_SEC_USERNS_VERIFIED=1")
}
