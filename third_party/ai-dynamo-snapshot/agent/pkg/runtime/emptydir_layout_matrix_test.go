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
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestCaptureRootfsDiffPassesPinnedFDToTar(t *testing.T) {
	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(upperDir, "hello.txt"), []byte("payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	origHook := testCaptureTarArgsHook
	t.Cleanup(func() { testCaptureTarArgsHook = origHook })

	var observedArgs []string
	testCaptureTarArgsHook = func(tarArgs []string) {
		observedArgs = tarArgs
	}

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}
	if len(observedArgs) == 0 {
		t.Fatal("expected testCaptureTarArgsHook to capture tar invocation args")
	}
	cIdx := slices.Index(observedArgs, "-C")
	if cIdx < 0 || cIdx+1 >= len(observedArgs) {
		t.Fatalf("missing -C flag in tar args: %v", observedArgs)
	}
	dirArg := observedArgs[cIdx+1]
	if !strings.HasPrefix(dirArg, "/proc/self/fd/") {
		t.Fatalf("tar -C argument = %q, want pinned /proc/self/fd/<n> descriptor", dirArg)
	}
	for _, a := range observedArgs {
		if a == upperDir {
			t.Fatalf("tar args leaked raw upperDir path %q instead of pinned FD: %v", upperDir, observedArgs)
		}
	}
}

func TestAppendConfinedKeepMembersToTarNonBlockingOPathRejectsFIFO(t *testing.T) {
	upperDir := t.TempDir()
	tarPath := filepath.Join(t.TempDir(), rootfsDiffFilename)

	f, err := os.Create(tarPath)
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	seed := []byte("seed")
	if err := tw.WriteHeader(&tar.Header{Name: "./seed.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(seed))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(seed); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	fifoPath := filepath.Join(upperDir, "trap.fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	upperFile, err := openConfinedUpperDir(upperDir)
	if err != nil {
		t.Fatal(err)
	}
	defer upperFile.Close()

	done := make(chan error, 1)
	go func() {
		done <- appendConfinedKeepMembersToTar(int(upperFile.Fd()), tarPath, []string{"./trap.fifo"})
	}()

	select {
	case appendErr := <-done:
		if appendErr == nil || !strings.Contains(appendErr.Error(), "refusing non-regular non-directory kept path") {
			t.Fatalf("appendConfinedKeepMembersToTar(FIFO) error = %v, want non-regular rejection", appendErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("appendConfinedKeepMembersToTar blocked on FIFO (expected O_PATH + fstat before reopen)")
	}
}

func TestEmptyDirLayoutMatrix(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_EMPTYDIR_MATRIX_USERNS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestEmptyDirLayoutMatrix$", "-test.v")
		cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_EMPTYDIR_MATRIX_USERNS=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		out, err := cmd.CombinedOutput()
		if errors.Is(err, syscall.EPERM) || (strings.Contains(string(out), "operation not permitted") && strings.Contains(string(out), "fork/exec")) {
			t.Skipf("unprivileged userns unavailable: %v (%s)", err, out)
		}
		if err != nil {
			t.Fatalf("userns child failed: %v\n%s", err, out)
		}
		if !strings.Contains(string(out), "EMPTYDIR_LAYOUT_MATRIX_VERIFIED=1") {
			t.Fatalf("userns child exited 0 without verification marker:\n%s", out)
		}
		return
	}

	fakePodsRoot := filepath.Join(t.TempDir(), "pods")
	origPodsRoot := kubeletPodsRootDir
	kubeletPodsRootDir = fakePodsRoot
	defer func() { kubeletPodsRootDir = origPodsRoot }()

	setupPodTree := func(podUID string) (
		rootFS string,
		ociSpec *specs.Spec,
		podSpecs []types.PodEmptyDirMountSpec,
		paths map[string]string,
		cleanup func(),
	) {
		rootFS = t.TempDir()
		paths = make(map[string]string)
		var unmounts []string
		mustMkdir := func(p string, perm os.FileMode) {
			if err := os.MkdirAll(p, perm); err != nil {
				t.Fatal(err)
			}
		}
		remountROInUserNS := func(dst string) {
			flags, fErr := statfsPreserveMountFlags(dst)
			if fErr != nil {
				t.Fatalf("statfs %s: %v", dst, fErr)
			}
			if err := unix.Mount("", dst, "", uintptr(unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY)|flags, ""); err != nil {
				t.Fatalf("remount ro %s: %v", dst, err)
			}
		}
		bindMount := func(src, dst string, ro bool) {
			mustMkdir(dst, 0o755)
			if err := unix.Mount(src, dst, "", unix.MS_BIND, ""); err != nil {
				t.Fatalf("bind mount %s -> %s: %v", src, dst, err)
			}
			unmounts = append(unmounts, dst)
			if ro {
				remountROInUserNS(dst)
			}
		}
		mountTmpfs := func(dst string) {
			mustMkdir(dst, 0o777)
			if err := unix.Mount("tmpfs", dst, "tmpfs", 0, "size=8m,mode=1777"); err != nil {
				t.Fatalf("mount tmpfs at %s: %v", dst, err)
			}
			unmounts = append(unmounts, dst)
		}

		// Container rootfs with /var/run -> ../run symlink.
		mustMkdir(filepath.Join(rootFS, "var"), 0o755)
		mustMkdir(filepath.Join(rootFS, "run"), 0o755)
		if err := os.Symlink("../run", filepath.Join(rootFS, "var", "run")); err != nil {
			t.Fatal(err)
		}

		// 1. Top-level disk-backed emptyDir (/scratch-disk).
		diskTopSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "scratch-disk")
		mustMkdir(diskTopSrc, 0o777)
		bindMount(diskTopSrc, filepath.Join(rootFS, "scratch-disk"), false)
		paths["diskTop"] = diskTopSrc

		// 2. Top-level RAM-backed emptyDir (/scratch-ram, medium: Memory).
		// Kubelet mounts tmpfs on host and bind-mounts into container -> mountinfo Root="/" Source="tmpfs".
		ramTopSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "scratch-ram")
		mountTmpfs(ramTopSrc)
		bindMount(ramTopSrc, filepath.Join(rootFS, "scratch-ram"), false)
		paths["ramTop"] = ramTopSrc

		// 3. Symlinked parent /var/run -> ../run for both RAM and disk emptyDirs.
		ramVarRunSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "varrun-ram")
		mountTmpfs(ramVarRunSrc)
		bindMount(ramVarRunSrc, filepath.Join(rootFS, "run", "varrun-ram"), false)
		paths["ramVarRun"] = ramVarRunSrc

		diskVarRunSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "varrun-disk")
		mustMkdir(diskVarRunSrc, 0o777)
		bindMount(diskVarRunSrc, filepath.Join(rootFS, "run", "varrun-disk"), false)
		paths["diskVarRun"] = diskVarRunSrc

		// 4. Nested emptyDir /workspace/.cache inside writable RWO PVC at /workspace.
		pvcRwoSrc := filepath.Join(t.TempDir(), "pvc-rwo-"+podUID)
		mustMkdir(filepath.Join(pvcRwoSrc, ".cache"), 0o755)
		if err := os.WriteFile(filepath.Join(pvcRwoSrc, "committed.db"), []byte("rwo-pvc-truth"), 0o644); err != nil {
			t.Fatal(err)
		}
		bindMount(pvcRwoSrc, filepath.Join(rootFS, "workspace"), false)
		nestedRwoCacheSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "ws-cache")
		mustMkdir(nestedRwoCacheSrc, 0o777)
		bindMount(nestedRwoCacheSrc, filepath.Join(rootFS, "workspace", ".cache"), false)
		paths["pvcRwo"] = pvcRwoSrc
		paths["nestedRwoCache"] = nestedRwoCacheSrc

		// 5. Nested emptyDir /ro-parent/.cache under a read-only (excludedMounts) parent volume.
		roParentSrc := filepath.Join(t.TempDir(), "ro-parent-"+podUID)
		mustMkdir(filepath.Join(roParentSrc, ".cache"), 0o755)
		if err := os.WriteFile(filepath.Join(roParentSrc, "immutable.bin"), []byte("ro-dataset"), 0o444); err != nil {
			t.Fatal(err)
		}
		roParentDst := filepath.Join(rootFS, "ro-parent")
		mustMkdir(roParentDst, 0o755)
		if err := unix.Mount(roParentSrc, roParentDst, "", unix.MS_BIND, ""); err != nil {
			t.Fatal(err)
		}
		unmounts = append(unmounts, roParentDst)
		nestedRoCacheSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "ro-cache")
		mountTmpfs(nestedRoCacheSrc)
		bindMount(nestedRoCacheSrc, filepath.Join(roParentDst, ".cache"), false)
		remountROInUserNS(roParentDst)
		paths["roParent"] = roParentSrc
		paths["nestedRoCache"] = nestedRoCacheSrc

		// 6. Kubelet volume-subpaths directory emptyDir mount vs single-file subPath vs ConfigMap subPath.
		subVolRoot := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "sub-vol")
		mustMkdir(filepath.Join(subVolRoot, "hf-dir"), 0o777)
		if err := os.WriteFile(filepath.Join(subVolRoot, "single.cfg"), []byte("file-subpath"), 0o644); err != nil {
			t.Fatal(err)
		}
		subDirBind := filepath.Join(fakePodsRoot, podUID, "volume-subpaths", "sub-vol", "trainer", "0")
		bindMount(filepath.Join(subVolRoot, "hf-dir"), subDirBind, false)
		bindMount(subDirBind, filepath.Join(rootFS, "subpath-cache"), false)
		paths["subDir"] = filepath.Join(subVolRoot, "hf-dir")

		subFileBind := filepath.Join(fakePodsRoot, podUID, "volume-subpaths", "sub-vol", "trainer", "1")
		mustMkdir(filepath.Dir(subFileBind), 0o755)
		if err := os.WriteFile(subFileBind, []byte("file-subpath"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount(filepath.Join(subVolRoot, "single.cfg"), subFileBind, "", unix.MS_BIND, ""); err != nil {
			t.Fatal(err)
		}
		unmounts = append(unmounts, subFileBind)
		dstSingleFile := filepath.Join(rootFS, "etc-single.cfg")
		if err := os.WriteFile(dstSingleFile, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := unix.Mount(subFileBind, dstSingleFile, "", unix.MS_BIND, ""); err != nil {
			t.Fatal(err)
		}
		unmounts = append(unmounts, dstSingleFile)

		cmSubBind := filepath.Join(fakePodsRoot, podUID, "volume-subpaths", "cm-vol", "trainer", "2")
		mustMkdir(cmSubBind, 0o755)
		if err := os.WriteFile(filepath.Join(cmSubBind, "cm.txt"), []byte("configmap"), 0o644); err != nil {
			t.Fatal(err)
		}
		bindMount(cmSubBind, filepath.Join(rootFS, "cm-sub"), true)

		// Internal & non-emptyDir mounts for negative confinement checks (/mnt/pvc, /var/run/secrets, /var/criu-work, /mnt/rogue-tmpfs).
		pvcStandaloneSrc := filepath.Join(t.TempDir(), "pvc-standalone-"+podUID)
		mustMkdir(pvcStandaloneSrc, 0o755)
		bindMount(pvcStandaloneSrc, filepath.Join(rootFS, "mnt", "pvc"), false)
		paths["pvcStandalone"] = pvcStandaloneSrc

		ksaSrc := filepath.Join(t.TempDir(), "ksa-"+podUID)
		mustMkdir(ksaSrc, 0o755)
		if err := os.WriteFile(filepath.Join(ksaSrc, "token"), []byte("ksa-jwt"), 0o444); err != nil {
			t.Fatal(err)
		}
		bindMount(ksaSrc, filepath.Join(rootFS, "run", "secrets", "kubernetes.io", "serviceaccount"), true)
		paths["ksa"] = ksaSrc

		criuWorkSrc := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", "hibernaut-criu-work")
		mustMkdir(criuWorkSrc, 0o777)
		bindMount(criuWorkSrc, filepath.Join(rootFS, "var", "criu-work"), false)
		paths["criuWork"] = criuWorkSrc

		rogueTmpfsDst := filepath.Join(rootFS, "mnt", "rogue-tmpfs")
		mountTmpfs(rogueTmpfsDst)
		paths["rogueTmpfs"] = rogueTmpfsDst

		ociSpec = &specs.Spec{
			Mounts: []specs.Mount{
				{Destination: "/scratch-disk", Type: "bind", Source: diskTopSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/scratch-ram", Type: "bind", Source: ramTopSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/var/run/varrun-ram", Type: "bind", Source: ramVarRunSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/var/run/varrun-disk", Type: "bind", Source: diskVarRunSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/workspace", Type: "bind", Source: pvcRwoSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/workspace/.cache", Type: "bind", Source: nestedRwoCacheSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/ro-parent", Type: "bind", Source: roParentSrc, Options: []string{"rbind", "ro"}},
				{Destination: "/ro-parent/.cache", Type: "bind", Source: nestedRoCacheSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/subpath-cache", Type: "bind", Source: subDirBind, Options: []string{"rbind", "rw"}},
				{Destination: "/etc-single.cfg", Type: "bind", Source: subFileBind, Options: []string{"rbind", "rw"}},
				{Destination: "/cm-sub", Type: "bind", Source: cmSubBind, Options: []string{"rbind", "ro"}},
				{Destination: "/mnt/pvc", Type: "bind", Source: pvcStandaloneSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/var/run/secrets/kubernetes.io/serviceaccount", Type: "bind", Source: ksaSrc, Options: []string{"rbind", "ro"}},
				{Destination: "/var/criu-work", Type: "bind", Source: criuWorkSrc, Options: []string{"rbind", "rw"}},
				{Destination: "/mnt/rogue-tmpfs", Type: "tmpfs", Source: "tmpfs", Options: []string{"rw"}},
			},
		}
		podSpecs = []types.PodEmptyDirMountSpec{
			{Destination: "/scratch-disk", VolumeName: "scratch-disk"},
			{Destination: "/scratch-ram", VolumeName: "scratch-ram"},
			{Destination: "/var/run/varrun-ram", VolumeName: "varrun-ram"},
			{Destination: "/var/run/varrun-disk", VolumeName: "varrun-disk"},
			{Destination: "/workspace/.cache", VolumeName: "ws-cache"},
			{Destination: "/ro-parent/.cache", VolumeName: "ro-cache"},
			{Destination: "/subpath-cache", VolumeName: "sub-vol", SubPath: "hf-dir"},
			{Destination: "/etc-single.cfg", VolumeName: "sub-vol", SubPath: "single.cfg"},
		}
		cleanup = func() {
			for i := len(unmounts) - 1; i >= 0; i-- {
				_ = unix.Unmount(unmounts[i], unix.MNT_DETACH)
			}
		}
		return rootFS, ociSpec, podSpecs, paths, cleanup
	}

	// Source Pod capture across all 6 emptyDir layouts.
	srcRoot, srcOCI, srcPodSpecs, srcPaths, srcCleanup := setupPodTree("pod-src-1")
	defer srcCleanup()

	mustWrite := func(p, content string, perm os.FileMode) {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), perm); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(filepath.Join(srcPaths["diskTop"], "epoch1.bin"), "disk-top-ok", 0o640)
	mustWrite(filepath.Join(srcPaths["ramTop"], "shm-tensor.pt"), "ram-top-ok", 0o600)
	mustWrite(filepath.Join(srcPaths["ramVarRun"], "ipc-state.json"), "varrun-ram-ok", 0o644)
	mustWrite(filepath.Join(srcPaths["diskVarRun"], "sock-meta.txt"), "varrun-disk-ok", 0o644)
	mustWrite(filepath.Join(srcPaths["nestedRwoCache"], "locked-sub", "shard.bin"), "nested-rwo-ok", 0o640)
	if err := os.Chmod(filepath.Join(srcPaths["nestedRwoCache"], "locked-sub"), 0o500); err != nil {
		t.Fatal(err)
	}
	mustWrite(filepath.Join(srcPaths["nestedRwoCache"], "replace-me"), "became-regular-file", 0o644)
	mustWrite(filepath.Join(srcPaths["nestedRoCache"], "hf", "tokenizer.json"), "nested-under-ro-ok", 0o644)
	mustWrite(filepath.Join(srcPaths["subDir"], "weights", "layer0.pt"), "subpath-dir-ok", 0o640)
	mustWrite(filepath.Join(srcPaths["criuWork"], "criu-secret.img"), "must-never-capture", 0o600)

	upperDir := t.TempDir()
	mustWrite(filepath.Join(upperDir, "app", "root-marker.txt"), "rootfs-ok", 0o644)

	ckptDir := t.TempDir()
	ovManifest := types.NewOverlayManifest(types.OverlaySettings{}, upperDir, srcOCI)
	ovManifest.EmptyDirDests = DiscoverCaptureEmptyDirDests(srcRoot, srcOCI, srcPodSpecs, ovManifest.EmptyDirDests)
	for _, forbidden := range []string{"/etc-single.cfg", "/cm-sub", "/var/criu-work", "/mnt/pvc", "/mnt/rogue-tmpfs"} {
		if slices.Contains(ovManifest.EmptyDirDests, forbidden) {
			t.Fatalf("DiscoverCaptureEmptyDirDests unexpectedly included %q in %v", forbidden, ovManifest.EmptyDirDests)
		}
	}
	for _, expected := range []string{
		"/scratch-disk",
		"/scratch-ram",
		"/var/run/varrun-ram",
		"/run/varrun-ram",
		"/var/run/varrun-disk",
		"/run/varrun-disk",
		"/workspace/.cache",
		"/ro-parent/.cache",
		"/subpath-cache",
	} {
		if !slices.Contains(ovManifest.EmptyDirDests, expected) {
			t.Fatalf("DiscoverCaptureEmptyDirDests missing %q in %v", expected, ovManifest.EmptyDirDests)
		}
	}

	if _, err := CaptureRootfsDiff(upperDir, ckptDir, RootfsDiffOptions{BindMountDests: ovManifest.BindMountDests}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}
	if err := CaptureEmptyDirVolumesWithPodSpecs(srcRoot, srcOCI, srcPodSpecs, nil, ckptDir, testr.New(t)); err != nil {
		t.Fatalf("CaptureEmptyDirVolumesWithPodSpecs: %v", err)
	}
	cm := types.NewCheckpointManifest("snap-matrix", "trainer", types.CRIUDumpManifest{}, types.SourcePodManifest{}, ovManifest, types.HostManifest{})
	if err := types.WriteManifest(ckptDir, cm); err != nil {
		t.Fatal(err)
	}

	// Also inject a simulated NFS/FUSE parent mount entry ./ro-parent/should-skip.txt into rootfs-diff.tar
	// to prove longest-covering-mount skips ./ro-parent/* while extracting ./ro-parent/.cache/* with 0 drops.
	if err := appendConfinedTestTarEntry(filepath.Join(ckptDir, rootfsDiffFilename), "./ro-parent/should-skip.txt", []byte("must-skip")); err != nil {
		t.Fatal(err)
	}

	// Replacement Pod restore across all 6 layouts.
	dstRoot, dstOCI, dstPodSpecs, dstPaths, dstCleanup := setupPodTree("pod-dst-1")
	defer dstCleanup()

	// Pre-populate conflicting directory at /workspace/.cache/replace-me and 0500 dir to test conflict & unlock under PVC.
	if err := os.MkdirAll(filepath.Join(dstPaths["nestedRwoCache"], "replace-me", "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dstPaths["nestedRwoCache"], "locked-sub"), 0o500); err != nil {
		t.Fatal(err)
	}

	verifiedMounts, vErr := DiscoverRestoreVerifiedEmptyDirs(dstRoot, dstOCI, dstPodSpecs, ovManifest)
	if vErr != nil {
		t.Fatalf("DiscoverRestoreVerifiedEmptyDirs: %v", vErr)
	}
	if err := ApplyRootfsDiffWithVerifiedEmptyDirs(ckptDir, dstRoot, testBundle(t), nil, verifiedMounts, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiffWithVerifiedEmptyDirs failed across 6-layout matrix: %v", err)
	}

	for pathCheck, want := range map[string]string{
		filepath.Join(dstRoot, "app", "root-marker.txt"):                     "rootfs-ok",
		filepath.Join(dstPaths["diskTop"], "epoch1.bin"):                     "disk-top-ok",
		filepath.Join(dstPaths["ramTop"], "shm-tensor.pt"):                   "ram-top-ok",
		filepath.Join(dstPaths["ramVarRun"], "ipc-state.json"):               "varrun-ram-ok",
		filepath.Join(dstPaths["diskVarRun"], "sock-meta.txt"):               "varrun-disk-ok",
		filepath.Join(dstPaths["nestedRwoCache"], "locked-sub", "shard.bin"): "nested-rwo-ok",
		filepath.Join(dstPaths["nestedRwoCache"], "replace-me"):              "became-regular-file",
		filepath.Join(dstPaths["nestedRoCache"], "hf", "tokenizer.json"):     "nested-under-ro-ok",
		filepath.Join(dstPaths["subDir"], "weights", "layer0.pt"):            "subpath-dir-ok",
		filepath.Join(dstPaths["pvcRwo"], "committed.db"):                    "rwo-pvc-truth",
	} {
		got, rErr := os.ReadFile(pathCheck)
		if rErr != nil || string(got) != want {
			t.Fatalf("restored %s = %q (%v), want %q", pathCheck, got, rErr, want)
		}
	}
	lockedInfo, lErr := os.Stat(filepath.Join(dstPaths["nestedRwoCache"], "locked-sub"))
	if lErr != nil || lockedInfo.Mode().Perm() != 0o500 {
		t.Fatalf("expected 0500 mode restored on /workspace/.cache/locked-sub, got %v (%v)", lockedInfo, lErr)
	}
	if _, stErr := os.Stat(filepath.Join(dstPaths["criuWork"], "criu-secret.img")); !os.IsNotExist(stErr) {
		t.Fatalf("/var/criu-work leaked across restore: %v", stErr)
	}

	// Verify rc.15 -> rc.17 rolling upgrade fallback when HasEmptyDirDests == false.
	dstRootLegacy, dstOCILegacy, dstSpecsLegacy, dstPathsLegacy, legacyCleanup := setupPodTree("pod-dst-legacy")
	defer legacyCleanup()
	legacyManifest := ovManifest
	legacyManifest.HasEmptyDirDests = false
	legacyManifest.EmptyDirDests = nil
	legacyCkpt := t.TempDir()
	legacyCM := types.NewCheckpointManifest("snap-legacy", "trainer", types.CRIUDumpManifest{}, types.SourcePodManifest{}, legacyManifest, types.HostManifest{})
	if err := types.WriteManifest(legacyCkpt, legacyCM); err != nil {
		t.Fatal(err)
	}
	rawTar, err := os.ReadFile(filepath.Join(ckptDir, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyCkpt, rootfsDiffFilename), rawTar, 0o644); err != nil {
		t.Fatal(err)
	}
	legacyVerified, lVErr := DiscoverRestoreVerifiedEmptyDirs(dstRootLegacy, dstOCILegacy, dstSpecsLegacy, legacyManifest)
	if lVErr != nil {
		t.Fatalf("legacy DiscoverRestoreVerifiedEmptyDirs: %v", lVErr)
	}
	if err := ApplyRootfsDiffWithVerifiedEmptyDirs(legacyCkpt, dstRootLegacy, testBundle(t), nil, legacyVerified, testr.New(t)); err != nil {
		t.Fatalf("legacy (!HasEmptyDirDests) restore failed: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(dstPathsLegacy["ramTop"], "shm-tensor.pt")); err != nil || string(got) != "ram-top-ok" {
		t.Fatalf("legacy RAM emptyDir restore = %q (%v)", got, err)
	}

	// Negative Confinement Checks: forged EmptyDirDests targeting PVC, KSA secrets, /var/criu-work,
	// non-emptyDir tmpfs, symlink inside crossed PVC mount, and (dev, ino) mismatch must all fail closed!
	makeSingleTarCkpt := func(mOv types.OverlayManifest, entryName string, data []byte) string {
		dir := t.TempDir()
		m := types.NewCheckpointManifest("snap-neg", "trainer", types.CRIUDumpManifest{}, types.SourcePodManifest{}, mOv, types.HostManifest{})
		if err := types.WriteManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		f, err := os.Create(filepath.Join(dir, rootfsDiffFilename))
		if err != nil {
			t.Fatal(err)
		}
		tw := tar.NewWriter(f)
		_ = tw.WriteHeader(&tar.Header{Name: entryName, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(data))})
		_, _ = tw.Write(data)
		_ = tw.Close()
		_ = f.Close()
		return dir
	}

	for _, neg := range []struct {
		name      string
		forgedDst string
		tarEntry  string
		hostCheck string
	}{
		{
			name:      "forged_writable_pvc",
			forgedDst: "/mnt/pvc",
			tarEntry:  "./mnt/pvc/pwn.txt",
			hostCheck: filepath.Join(dstPaths["pvcStandalone"], "pwn.txt"),
		},
		{
			name:      "forged_rogue_tmpfs",
			forgedDst: "/mnt/rogue-tmpfs",
			tarEntry:  "./mnt/rogue-tmpfs/pwn.txt",
			hostCheck: filepath.Join(dstPaths["rogueTmpfs"], "pwn.txt"),
		},
	} {
		forged := ovManifest
		forged.EmptyDirDests = append(slices.Clone(ovManifest.EmptyDirDests), neg.forgedDst)
		negCkpt := makeSingleTarCkpt(forged, neg.tarEntry, []byte("evil"))
		negVerified, nErr := DiscoverRestoreVerifiedEmptyDirs(dstRoot, dstOCI, dstPodSpecs, forged)
		if nErr != nil {
			t.Fatalf("%s: DiscoverRestoreVerifiedEmptyDirs error: %v", neg.name, nErr)
		}
		err := ApplyRootfsDiffWithVerifiedEmptyDirs(negCkpt, dstRoot, testBundle(t), nil, negVerified, testr.New(t))
		if !errors.Is(err, unix.EXDEV) {
			t.Fatalf("%s: expected EXDEV, got %v", neg.name, err)
		}
		if _, stErr := os.Stat(neg.hostCheck); !os.IsNotExist(stErr) {
			t.Fatalf("%s: payload written despite EXDEV refusal", neg.name)
		}
	}

	// Forged /var/criu-work and /var/run/secrets: builtinContainerMounts are always tarExcluded + hardBlocked
	// (0 bytes written during archive extraction, and openDirInRootWithMounts fails closed with EXDEV).
	for _, builtinNeg := range []struct {
		name      string
		forgedDst string
		relDir    string
		tarEntry  string
		hostCheck string
	}{
		{
			name:      "forged_var_criu_work",
			forgedDst: "/var/criu-work",
			relDir:    "var/criu-work",
			tarEntry:  "./var/criu-work/pwn.txt",
			hostCheck: filepath.Join(dstPaths["criuWork"], "pwn.txt"),
		},
		{
			name:      "forged_ksa_secrets",
			forgedDst: "/var/run/secrets/kubernetes.io/serviceaccount",
			relDir:    "var/run/secrets/kubernetes.io/serviceaccount",
			tarEntry:  "./var/run/secrets/kubernetes.io/serviceaccount/pwn",
			hostCheck: filepath.Join(dstPaths["ksa"], "pwn"),
		},
	} {
		bForged := ovManifest
		bForged.EmptyDirDests = append(slices.Clone(ovManifest.EmptyDirDests), builtinNeg.forgedDst, "/run/secrets/kubernetes.io/serviceaccount")
		bCkpt := makeSingleTarCkpt(bForged, builtinNeg.tarEntry, []byte("evil"))
		bVerified, bErr := DiscoverRestoreVerifiedEmptyDirs(dstRoot, dstOCI, dstPodSpecs, bForged)
		if bErr != nil {
			t.Fatalf("%s: DiscoverRestoreVerifiedEmptyDirs error: %v", builtinNeg.name, bErr)
		}
		for _, v := range bVerified {
			if v.Dest == builtinNeg.forgedDst {
				t.Fatalf("%s: forged builtin mount %q unexpectedly accepted in verified mounts", builtinNeg.name, builtinNeg.forgedDst)
			}
		}
		_ = ApplyRootfsDiffWithVerifiedEmptyDirs(bCkpt, dstRoot, testBundle(t), nil, bVerified, testr.New(t))
		if _, stErr := os.Stat(builtinNeg.hostCheck); !os.IsNotExist(stErr) {
			t.Fatalf("%s: forged builtin mount wrote payload to %s", builtinNeg.name, builtinNeg.hostCheck)
		}
		rFD, oErr := unix.Open(dstRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if oErr != nil {
			t.Fatal(oErr)
		}
		dFile, dErr := openDirInRootWithMounts(rFD, builtinNeg.relDir, nil, map[string]struct{}{builtinNeg.relDir: {}}, nil, nil)
		_ = unix.Close(rFD)
		if dFile != nil {
			_ = dFile.Close()
		}
		if !errors.Is(dErr, unix.EXDEV) {
			t.Fatalf("%s: expected openDirInRootWithMounts(%q) EXDEV, got %v", builtinNeg.name, builtinNeg.relDir, dErr)
		}
	}

	// Symlink inside crossed non-rootfs PVC mount (/workspace/evil-link -> /mnt/pvc) must be refused with ELOOP/EXDEV.
	if err := os.Symlink("/mnt/pvc", filepath.Join(dstPaths["pvcRwo"], "evil-link")); err != nil {
		t.Fatal(err)
	}
	crossSymCkpt := makeSingleTarCkpt(ovManifest, "./workspace/evil-link/sub/pwn.txt", []byte("evil"))
	tamperedSpecs := append(slices.Clone(verifiedMounts), types.VerifiedEmptyDirMount{Dest: "/workspace/evil-link/sub", Dev: 1, Ino: 1})
	symErr := ApplyRootfsDiffWithVerifiedEmptyDirs(crossSymCkpt, dstRoot, testBundle(t), nil, tamperedSpecs, testr.New(t))
	if symErr == nil || (!errors.Is(symErr, unix.ELOOP) && !errors.Is(symErr, unix.EXDEV)) {
		t.Fatalf("expected symlink inside crossed non-rootfs mount to fail with ELOOP/EXDEV, got %v", symErr)
	}

	// Mismatched (st_dev, st_ino) on /scratch-ram must fail closed with EXDEV!
	mismatchCkpt := makeSingleTarCkpt(ovManifest, "./scratch-ram/tampered.bin", []byte("tampered"))
	mismatchMounts := slices.Clone(verifiedMounts)
	for i := range mismatchMounts {
		if mismatchMounts[i].Dest == "/scratch-ram" {
			mismatchMounts[i].Ino++
		}
	}
	mmErr := ApplyRootfsDiffWithVerifiedEmptyDirs(mismatchCkpt, dstRoot, testBundle(t), nil, mismatchMounts, testr.New(t))
	if !errors.Is(mmErr, unix.EXDEV) {
		t.Fatalf("expected mismatched (st_dev, st_ino) on /scratch-ram to fail with EXDEV, got %v", mmErr)
	}

	fmt.Println("EMPTYDIR_LAYOUT_MATRIX_VERIFIED=1")
}

func appendConfinedTestTarEntry(tarPath, name string, payload []byte) error {
	raw, err := os.ReadFile(tarPath)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	tr := tar.NewReader(bytes.NewReader(raw))
	for {
		hdr, rErr := tr.Next()
		if rErr != nil {
			break
		}
		var data bytes.Buffer
		if _, err := data.ReadFrom(tr); err != nil {
			return err
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if data.Len() > 0 {
			if _, err := tw.Write(data.Bytes()); err != nil {
				return err
			}
		}
	}
	if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(payload))}); err != nil {
		return err
	}
	if _, err := tw.Write(payload); err != nil {
		return err
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return os.WriteFile(tarPath, buf.Bytes(), 0o644)
}
