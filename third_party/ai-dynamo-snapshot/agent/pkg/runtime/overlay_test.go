// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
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

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

// testBundle lays out a bundle directory where both the loader and tar are poison
// shims that write a marker file and exit non-zero if executed, proving
// ApplyRootfsDiff extracts archives purely in-process via os.OpenRoot without
// spawning any subprocess or dynamic loader.
func testBundle(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	libcDir := filepath.Join(dir, nsmount.BundleLibcDir)
	if err := os.MkdirAll(libcDir, 0o755); err != nil {
		t.Fatalf("create bundle libc dir: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, nsmount.BundleLibDir), 0o755); err != nil {
		t.Fatalf("create bundle lib dir: %v", err)
	}

	marker := filepath.Join(dir, "unexpected-exec-marker")
	poison := "#!/bin/sh\necho executed > \"" + marker + "\"\nexit 99\n"
	if err := os.WriteFile(filepath.Join(libcDir, nsmount.BundleLoader), []byte(poison), 0o755); err != nil {
		t.Fatalf("write loader trap: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tar"), []byte(poison), 0o755); err != nil {
		t.Fatalf("write tar trap: %v", err)
	}
	t.Cleanup(func() {
		if _, err := os.Stat(marker); err == nil {
			t.Errorf("ApplyRootfsDiff unexpectedly executed bundled loader or tar binary")
		}
	})
	return dir
}

func TestApplyRootfsDiffNeverExecutesBundledTarOrLoader(t *testing.T) {
	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()
	writeUpperFile(t, upperDir, "etc/ld.so.preload", "/tmp/untrusted.so\n")
	writeUpperFile(t, upperDir, "app/hello.txt", "pure-go-ok")

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}
	bundle := testBundle(t)
	if err := ApplyRootfsDiff(checkpointDir, targetRoot, bundle, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiff: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(targetRoot, "app/hello.txt"))
	if err != nil || string(got) != "pure-go-ok" {
		t.Fatalf("app/hello.txt = %q, %v; want pure-go-ok", got, err)
	}
}

func TestCaptureTarArgs(t *testing.T) {
	args := captureTarArgs("/upper", "/out.tar", types.OverlaySettings{Exclusions: []string{"/var/log"}}, []string{"/data"})

	// Load-bearing, not cosmetic - see captureTarArgs.
	if !slices.Contains(args, "--xattrs-exclude=trusted.*") {
		t.Fatalf("args %q must exclude the trusted.* xattr namespace", args)
	}
	if !slices.Contains(args, "--xattrs") {
		t.Fatalf("args %q must archive xattrs", args)
	}
	for _, want := range []string{"--exclude=./var/log", "--exclude=./data"} {
		if !slices.Contains(args, want) {
			t.Fatalf("args %q missing %q", args, want)
		}
	}
	if got, want := args[len(args)-5:], []string{"-C", "/upper", "-cf", "/out.tar", "."}; !slices.Equal(got, want) {
		t.Fatalf("trailing args = %q, want %q", got, want)
	}
}

func TestBuildExclusions(t *testing.T) {
	tests := []struct {
		name     string
		settings types.OverlaySettings
		want     map[string]bool // expected entries (true = must be present)
	}{
		{
			name: "normalizes rooted paths",
			settings: types.OverlaySettings{
				Exclusions: []string{"/proc", "/sys", "/root/.cache", "/tmp"},
			},
			want: map[string]bool{
				"./proc":        true,
				"./sys":         true,
				"./root/.cache": true,
				"./tmp":         true,
			},
		},
		{
			name: "strips leading dot and slash before prepending ./",
			settings: types.OverlaySettings{
				Exclusions: []string{"./proc", "/sys", "tmp"},
			},
			want: map[string]bool{
				"./proc": true,
				"./sys":  true,
				"./tmp":  true,
			},
		},
		{
			name: "glob patterns starting with * are untouched",
			settings: types.OverlaySettings{
				Exclusions: []string{"*/.cache/huggingface", "*.pyc", "*/__pycache__"},
			},
			want: map[string]bool{
				"*/.cache/huggingface": true,
				"*.pyc":                true,
				"*/__pycache__":        true,
			},
		},
		{
			name:     "empty settings produces empty slice",
			settings: types.OverlaySettings{},
			want:     map[string]bool{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildExclusions(tc.settings)
			gotSet := make(map[string]bool, len(got))
			for _, v := range got {
				gotSet[v] = true
			}
			for expected := range tc.want {
				if !gotSet[expected] {
					t.Errorf("expected %q in exclusions, got %v", expected, got)
				}
			}
			if len(got) != len(tc.want) {
				t.Errorf("len(exclusions) = %d, want %d; got %v", len(got), len(tc.want), got)
			}
		})
	}
}

func TestCaptureRootfsDiff(t *testing.T) {
	t.Run("writes valid archive atomically", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(upperDir, "generated.txt"), []byte("runtime data"), 0644); err != nil {
			t.Fatalf("write upperdir file: %v", err)
		}

		got, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{})
		if err != nil {
			t.Fatalf("CaptureRootfsDiff: %v", err)
		}
		want := filepath.Join(checkpointDir, rootfsDiffFilename)
		if got.Path != want {
			t.Fatalf("got path %q, want %q", got.Path, want)
		}
		info, err := os.Stat(want)
		if err != nil {
			t.Fatalf("stat rootfs diff: %v", err)
		}
		if info.Size() == 0 {
			t.Fatal("rootfs diff should not be empty")
		}
		matches, err := filepath.Glob(filepath.Join(checkpointDir, rootfsDiffFilename+".*.tmp"))
		if err != nil {
			t.Fatalf("glob temp files: %v", err)
		}
		if len(matches) != 0 {
			t.Fatalf("temporary rootfs diff files were not cleaned up: %v", matches)
		}

		targetRoot := t.TempDir()
		if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		data, err := os.ReadFile(filepath.Join(targetRoot, "generated.txt"))
		if err != nil {
			t.Fatalf("read extracted file: %v", err)
		}
		if string(data) != "runtime data" {
			t.Fatalf("extracted data = %q, want %q", string(data), "runtime data")
		}
	})

	t.Run("failed capture does not publish partial archive", func(t *testing.T) {
		checkpointDir := t.TempDir()
		missingUpperDir := filepath.Join(t.TempDir(), "missing")

		if _, err := CaptureRootfsDiff(missingUpperDir, checkpointDir, RootfsDiffOptions{}); err == nil {
			t.Fatal("CaptureRootfsDiff should fail for missing upperdir")
		}
		assertNoRootfsDiff(t, checkpointDir)
	})

	t.Run("exclusions keep listed files", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		writeUpperFile(t, upperDir, "root/.triton/cache/K/cuda_utils.so", "mapped launcher")
		writeUpperFile(t, upperDir, "root/.triton/cache/K/kernel.cubin", "cached kernel")
		writeUpperFile(t, upperDir, "root/.cache/vllm/torch_compile_cache/model", "compiled graph")
		writeUpperFile(t, upperDir, "root/.cache/flashinfer/jit.log", "open log")
		writeUpperFile(t, upperDir, "root/kept.txt", "not excluded")
		// Ancestor modes must survive even though the exclusion dropped the directories.
		if err := os.Chmod(filepath.Join(upperDir, "root/.triton/cache/K"), 0o700); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		// An upperdir symlink must never be followed to reach a kept name.
		outside := t.TempDir()
		if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("host file"), 0o600); err != nil {
			t.Fatalf("write outside file: %v", err)
		}
		if err := os.Symlink(outside, filepath.Join(upperDir, "root/.cache/link")); err != nil {
			t.Fatalf("symlink: %v", err)
		}

		diff, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{
			Exclusions: types.OverlaySettings{Exclusions: []string{"*/.triton", "*/.cache/vllm", "*/.cache/flashinfer", "*/.cache/link"}},
			Keep: []string{
				"/root/.triton/cache/K/cuda_utils.so",
				"/root/.cache/flashinfer/jit.log",
				"/root/kept.txt",
				"/root/.cache/link/secret",
				"/usr/lib/x86_64-linux-gnu/libc.so.6", // in the image, not the upperdir
				"/",
			},
		})
		if err != nil {
			t.Fatalf("CaptureRootfsDiff: %v", err)
		}
		wantKept := []string{"/root/.cache/flashinfer/jit.log", "/root/.triton/cache/K/cuda_utils.so"}
		if !slices.Equal(diff.Kept, wantKept) {
			t.Errorf("Kept = %q, want %q", diff.Kept, wantKept)
		}
		if want := int64(len("open log") + len("mapped launcher")); diff.KeptBytes != want {
			t.Errorf("KeptBytes = %d, want %d", diff.KeptBytes, want)
		}

		listing, err := exec.Command("tar", "-tf", diff.Path).Output()
		if err != nil {
			t.Fatalf("list rootfs diff: %v", err)
		}
		counts := make(map[string]int)
		for _, name := range strings.Split(strings.TrimSpace(string(listing)), "\n") {
			counts[name]++
		}
		for name, count := range counts {
			if count != 1 {
				t.Errorf("member %q archived %d times", name, count)
			}
		}

		targetRoot := t.TempDir()
		if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		for rel, want := range map[string]string{
			"root/.triton/cache/K/cuda_utils.so": "mapped launcher",
			"root/.cache/flashinfer/jit.log":     "open log",
			"root/kept.txt":                      "not excluded",
		} {
			data, err := os.ReadFile(filepath.Join(targetRoot, rel))
			if err != nil || string(data) != want {
				t.Errorf("%s = %q, %v; want %q", rel, data, err, want)
			}
		}
		for _, rel := range []string{
			"root/.triton/cache/K/kernel.cubin",
			"root/.cache/vllm",
			"root/.cache/link",
		} {
			if _, err := os.Lstat(filepath.Join(targetRoot, rel)); !os.IsNotExist(err) {
				t.Errorf("%s should not be restored, stat error: %v", rel, err)
			}
		}
		info, err := os.Stat(filepath.Join(targetRoot, "root/.triton/cache/K"))
		if err != nil {
			t.Fatalf("stat restored ancestor: %v", err)
		}
		if got := info.Mode().Perm(); got != 0o700 {
			t.Errorf("restored ancestor mode = %o, want 700", got)
		}
	})

	t.Run("a newline in another name does not hide a kept file", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		writeUpperFile(t, upperDir, "needed.txt", "kept")
		writeUpperFile(t, upperDir, "other\nneeded.txt", "archived")

		diff, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{
			Exclusions: types.OverlaySettings{Exclusions: []string{"/needed.txt"}},
			Keep:       []string{"/needed.txt"},
		})
		if err != nil {
			t.Fatalf("CaptureRootfsDiff: %v", err)
		}
		if want := []string{"/needed.txt"}; !slices.Equal(diff.Kept, want) {
			t.Errorf("Kept = %q, want %q", diff.Kept, want)
		}
		targetRoot := t.TempDir()
		if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		for rel, want := range map[string]string{"needed.txt": "kept", "other\nneeded.txt": "archived"} {
			data, err := os.ReadFile(filepath.Join(targetRoot, rel))
			if err != nil || string(data) != want {
				t.Errorf("%q = %q, %v; want %q", rel, data, err, want)
			}
		}
	})

	t.Run("an unexpected inspection error fails the capture", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		writeUpperFile(t, upperDir, "root/kept.txt", "kept")
		// A component longer than NAME_MAX fails Lstat with ENAMETOOLONG, which
		// is neither "missing" nor a reason to drop the path silently.
		tooLong := "/root/" + strings.Repeat("x", 300)

		_, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{Keep: []string{"/root/kept.txt", tooLong}})
		if !errors.Is(err, unix.ENAMETOOLONG) || !errors.Is(err, ErrKeptFilesMissing) {
			t.Fatalf("CaptureRootfsDiff() error = %v, want ENAMETOOLONG and ErrKeptFilesMissing", err)
		}
		assertNoRootfsDiff(t, checkpointDir)
	})

	// A non-empty directory at the archive's final path fails the publish,
	// after the kept paths were inspected and the archive was written.
	blockPublish := func(t *testing.T, checkpointDir string) {
		t.Helper()
		writeUpperFile(t, checkpointDir, filepath.Join(rootfsDiffFilename, "occupied"), "")
	}

	t.Run("a later failure with a kept file in the upperdir is marked", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		writeUpperFile(t, upperDir, "root/kept.txt", "kept")
		blockPublish(t, checkpointDir)

		_, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{Keep: []string{"/root/kept.txt"}})
		if !errors.Is(err, ErrKeptFilesMissing) || !strings.Contains(err.Error(), "failed to publish rootfs diff") {
			t.Fatalf("CaptureRootfsDiff() error = %v, want a publish failure marked ErrKeptFilesMissing", err)
		}
	})

	t.Run("a failure without kept files in the upperdir is not marked", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		writeUpperFile(t, upperDir, "root/other.txt", "not kept")
		blockPublish(t, checkpointDir)

		// The image provides the file; the upperdir has no copy to lose.
		_, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{Keep: []string{"/usr/lib/x86_64-linux-gnu/libc.so.6"}})
		if err == nil || errors.Is(err, ErrKeptFilesMissing) {
			t.Fatalf("CaptureRootfsDiff() error = %v, want an unmarked publish failure", err)
		}
	})
}

func TestUnarchivedMembers(t *testing.T) {
	archived := map[string]struct{}{"": {}, "root": {}, "root/kept.txt": {}, "usr": {}}
	members, appended := unarchivedMembers([]string{"root/.triton/cache/K/a.so", "root/.triton/cache/K/b.so", "root/kept.txt"}, archived)

	wantMembers := []string{"./root/.triton", "./root/.triton/cache", "./root/.triton/cache/K", "./root/.triton/cache/K/a.so", "./root/.triton/cache/K/b.so"}
	if !slices.Equal(members, wantMembers) {
		t.Errorf("members = %q, want %q", members, wantMembers)
	}
	wantAppended := []string{"root/.triton/cache/K/a.so", "root/.triton/cache/K/b.so"}
	if !slices.Equal(appended, wantAppended) {
		t.Errorf("appended = %q, want %q", appended, wantAppended)
	}
	if _, ok := archived["root/.triton"]; ok {
		t.Error("unarchivedMembers modified the archived set")
	}
}

func writeUpperFile(t *testing.T, upperDir, rel, data string) {
	t.Helper()
	path := filepath.Join(upperDir, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir for %q: %v", rel, err)
	}
	if err := os.WriteFile(path, []byte(data), 0o644); err != nil {
		t.Fatalf("write %q: %v", rel, err)
	}
}

func assertNoRootfsDiff(t *testing.T, checkpointDir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(checkpointDir, rootfsDiffFilename)); !os.IsNotExist(err) {
		t.Fatalf("rootfs diff should not be published after failure, stat error: %v", err)
	}
	matches, err := filepath.Glob(filepath.Join(checkpointDir, rootfsDiffFilename+".*.tmp"))
	if err != nil {
		t.Fatalf("glob temp files: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("temporary rootfs diff files were not cleaned up: %v", matches)
	}
}

func TestApplyRootfsDiff(t *testing.T) {
	t.Run("corrupt archive returns tar header error without subprocess exec", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(checkpointDir, rootfsDiffFilename), []byte("this is not a tar archive"), 0644); err != nil {
			t.Fatalf("write corrupt rootfs diff: %v", err)
		}
		bundle := testBundle(t)
		err := ApplyRootfsDiff(checkpointDir, t.TempDir(), bundle, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "tar extract failed:") {
			t.Fatalf("ApplyRootfsDiff(corrupt) = %v, want tar extract failed error", err)
		}
	})

	t.Run("missing archive is no-op", func(t *testing.T) {
		if err := ApplyRootfsDiff(t.TempDir(), t.TempDir(), testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
	})

	t.Run("empty archive is no-op", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(checkpointDir, rootfsDiffFilename), nil, 0644); err != nil {
			t.Fatalf("write empty rootfs diff: %v", err)
		}
		if err := ApplyRootfsDiff(checkpointDir, t.TempDir(), testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
	})

	t.Run("non-empty invalid archive fails", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(checkpointDir, rootfsDiffFilename), []byte("not a tar archive"), 0644); err != nil {
			t.Fatalf("write invalid rootfs diff: %v", err)
		}
		if err := ApplyRootfsDiff(checkpointDir, t.TempDir(), testBundle(t), testr.New(t)); err == nil {
			t.Fatal("ApplyRootfsDiff should fail for invalid non-empty archive")
		}
	})

	t.Run("non-ENOENT stat error is propagated", func(t *testing.T) {
		// Pass a regular file as checkpointPath so stat of
		// checkpointPath/rootfs-diff.tar returns ENOTDIR, not ENOENT.
		f, err := os.CreateTemp(t.TempDir(), "not-a-dir")
		if err != nil {
			t.Fatalf("create temp file: %v", err)
		}
		f.Close()
		if err := ApplyRootfsDiff(f.Name(), t.TempDir(), testBundle(t), testr.New(t)); err == nil {
			t.Fatal("ApplyRootfsDiff should propagate non-ENOENT stat error")
		}
	})

	t.Run("streams directly via stdin without staging a local temp copy", func(t *testing.T) {
		upperDir := t.TempDir()
		checkpointDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(upperDir, "generated.txt"), []byte("streamed runtime data"), 0644); err != nil {
			t.Fatalf("write upperdir file: %v", err)
		}
		if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
			t.Fatalf("CaptureRootfsDiff: %v", err)
		}

		// Point TMPDIR at a read-only directory to prove ApplyRootfsDiff never stages
		// a duplicate archive copy in /tmp before extracting.
		roTmp := filepath.Join(t.TempDir(), "readonly-tmp")
		if err := os.MkdirAll(roTmp, 0o500); err != nil {
			t.Fatalf("mkdir readonly tmp: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(roTmp, 0o700) })
		t.Setenv("TMPDIR", roTmp)

		targetRoot := t.TempDir()
		if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff with read-only TMPDIR: %v", err)
		}
		got, err := os.ReadFile(filepath.Join(targetRoot, "generated.txt"))
		if err != nil || string(got) != "streamed runtime data" {
			t.Fatalf("extracted generated.txt = %q, %v; want %q", got, err, "streamed runtime data")
		}
	})
}

// capNetRawXattr is a VFS_CAP_REVISION_2 vfs_cap_data blob granting
// CAP_NET_RAW as permitted+effective: magic_etc, then two {permitted,
// inheritable} u32 pairs, little-endian. The kernel validates this on write,
// so it cannot be an arbitrary value.
var capNetRawXattr = []byte{
	0x01, 0x00, 0x00, 0x02, // VFS_CAP_REVISION_2 | VFS_CAP_FLAGS_EFFECTIVE
	0x00, 0x20, 0x00, 0x00, // data[0].permitted   = 1 << CAP_NET_RAW(13)
	0x00, 0x00, 0x00, 0x00, // data[0].inheritable
	0x00, 0x00, 0x00, 0x00, // data[1].permitted
	0x00, 0x00, 0x00, 0x00, // data[1].inheritable
}

// TestRootfsDiffStripsCapabilities verifies ApplyRootfsDiff strips
// security.capability xattrs during confined extraction while preserving benign
// user.* extended attributes.
func TestRootfsDiffStripsCapabilities(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("setting security.capability requires root")
	}

	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()

	binary := filepath.Join(upperDir, "prog")
	if err := os.WriteFile(binary, []byte("payload"), 0o755); err != nil {
		t.Fatalf("write upperdir file: %v", err)
	}
	if err := unix.Lsetxattr(binary, "security.capability", capNetRawXattr, 0); err != nil {
		t.Skipf("filesystem refused security.capability: %v", err)
	}
	if err := unix.Lsetxattr(binary, "user.snapshot.cached", []byte("yes"), 0); err != nil {
		t.Fatalf("set user xattr: %v", err)
	}

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}
	if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiff: %v", err)
	}

	restored := filepath.Join(targetRoot, "prog")
	capBuf := make([]byte, 64)
	if _, err := unix.Lgetxattr(restored, "security.capability", capBuf); !errors.Is(err, unix.ENODATA) {
		t.Fatalf("expected security.capability to be stripped (ENODATA), got err=%v", err)
	}
	got := make([]byte, 64)
	n, err := unix.Lgetxattr(restored, "user.snapshot.cached", got)
	if err != nil {
		t.Fatalf("restored file lost user.snapshot.cached: %v", err)
	}
	if !slices.Equal(got[:n], []byte("yes")) {
		t.Fatalf("user.snapshot.cached = %v, want %v", got[:n], []byte("yes"))
	}
}

type fakeCharDevFileInfo struct {
	name string
	rdev uint64
}

func (f fakeCharDevFileInfo) Name() string       { return f.name }
func (f fakeCharDevFileInfo) Size() int64        { return 0 }
func (f fakeCharDevFileInfo) Mode() fs.FileMode  { return os.ModeDevice | os.ModeCharDevice | 0o600 }
func (f fakeCharDevFileInfo) ModTime() time.Time { return time.Time{} }
func (f fakeCharDevFileInfo) IsDir() bool        { return false }
func (f fakeCharDevFileInfo) Sys() any           { return &syscall.Stat_t{Rdev: f.rdev} }

func TestOverlayWhiteoutsAndOpaqueDirsConfinedRestore(t *testing.T) {
	if !isOverlayCharWhiteoutInfo(fakeCharDevFileInfo{name: "gone", rdev: unix.Mkdev(0, 0)}) {
		t.Fatal("0:0 char device must be recognized as overlay whiteout")
	}
	if isOverlayCharWhiteoutInfo(fakeCharDevFileInfo{name: "null", rdev: unix.Mkdev(1, 3)}) {
		t.Fatal("1:3 char device (/dev/null) must not be treated as overlay whiteout")
	}

	origLstat := lstatOverlayEntryFunc
	origGetxattr := getxattrOverlayFunc
	t.Cleanup(func() {
		lstatOverlayEntryFunc = origLstat
		getxattrOverlayFunc = origGetxattr
	})

	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()
	outsideDir := t.TempDir()

	// Populate upperDir:
	// 1. Simulated 0:0 whiteout marker at upperDir/app/obsolete.txt
	writeUpperFile(t, upperDir, "app/obsolete.txt", "")
	// 2. Opaque directory at upperDir/app/plugins with replacement plugin new.so
	writeUpperFile(t, upperDir, "app/plugins/new.so", "new-plugin")
	// 3. Opaque directory at upperDir/etc (which contains active bind mount etc/resolv.conf in targetRoot)
	writeUpperFile(t, upperDir, "etc/custom.conf", "new-custom")

	obsoleteUpper := filepath.Join(upperDir, "app/obsolete.txt")
	opaquePluginsUpper := filepath.Join(upperDir, "app/plugins")
	opaqueEtcUpper := filepath.Join(upperDir, "etc")

	lstatOverlayEntryFunc = func(path string) (os.FileInfo, error) {
		if path == obsoleteUpper {
			return fakeCharDevFileInfo{name: "obsolete.txt", rdev: unix.Mkdev(0, 0)}, nil
		}
		return os.Lstat(path)
	}
	getxattrOverlayFunc = func(path, attr string, dest []byte) (int, error) {
		if path == opaquePluginsUpper && attr == "trusted.overlay.opaque" {
			return copy(dest, "y"), nil
		}
		if path == opaqueEtcUpper && attr == "user.overlay.opaque" {
			return copy(dest, "y"), nil
		}
		return unix.Getxattr(path, attr, dest)
	}

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}

	// Verify 0:0 whiteout was NOT archived into rootfs-diff.tar, and overlay-whiteouts.json was written.
	members, err := archiveMembers(filepath.Join(checkpointDir, rootfsDiffFilename))
	if err != nil {
		t.Fatalf("archiveMembers: %v", err)
	}
	if _, ok := members["app/obsolete.txt"]; ok {
		t.Fatal("0:0 whiteout entry must be excluded from rootfs-diff.tar")
	}

	rawJSON, err := os.ReadFile(filepath.Join(checkpointDir, overlayWhiteoutsFilename))
	if err != nil {
		t.Fatalf("read overlay-whiteouts.json: %v", err)
	}
	var recorded OverlayWhiteouts
	if err := json.Unmarshal(rawJSON, &recorded); err != nil {
		t.Fatalf("unmarshal overlay-whiteouts.json: %v", err)
	}
	if !slices.Equal(recorded.Whiteouts, []string{"app/obsolete.txt"}) {
		t.Fatalf("recorded.Whiteouts = %v, want [app/obsolete.txt]", recorded.Whiteouts)
	}
	if !slices.Equal(recorded.OpaqueDirs, []string{"app/plugins", "etc"}) {
		t.Fatalf("recorded.OpaqueDirs = %v, want [app/plugins etc]", recorded.OpaqueDirs)
	}

	// Inject hostile entries (symlink escape, mountpoint, descendant across mount boundary)
	// into overlay-whiteouts.json to verify strict os.OpenRoot confinement and mount protection.
	recorded.Whiteouts = append(recorded.Whiteouts,
		"escape/outside-victim.txt",
		"etc/resolv.conf",
		"mnt/secret",
		"mnt/secret/token",
		"../outside",
	)
	recorded.OpaqueDirs = append(recorded.OpaqueDirs, "escape", "mnt/secret")
	tampered, err := json.Marshal(recorded)
	if err != nil {
		t.Fatalf("marshal tampered whiteouts: %v", err)
	}
	if err := os.WriteFile(filepath.Join(checkpointDir, overlayWhiteoutsFilename), tampered, 0o644); err != nil {
		t.Fatalf("write tampered whiteouts: %v", err)
	}

	// Populate targetRoot with base-image files, active mounts, and an external symlink.
	writeUpperFile(t, targetRoot, "app/obsolete.txt", "base-obsolete")
	writeUpperFile(t, targetRoot, "app/keep.txt", "base-keep")
	writeUpperFile(t, targetRoot, "app/plugins/old.so", "stale-base-plugin")
	writeUpperFile(t, targetRoot, "etc/stale.conf", "stale-etc")
	writeUpperFile(t, targetRoot, "etc/resolv.conf", "live-kube-dns")
	writeUpperFile(t, targetRoot, "mnt/secret/token", "mounted-k8s-token")
	writeUpperFile(t, outsideDir, "outside-victim.txt", "host-secret")
	if err := os.Symlink(outsideDir, filepath.Join(targetRoot, "escape")); err != nil {
		t.Fatalf("create escape symlink: %v", err)
	}

	if err := ApplyRootfsDiffWithMounts(
		checkpointDir,
		targetRoot,
		testBundle(t),
		[]string{"/mnt/secret"},
		testr.New(t),
	); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts: %v", err)
	}

	if _, err := os.Lstat(filepath.Join(targetRoot, "app/obsolete.txt")); !os.IsNotExist(err) {
		t.Errorf("app/obsolete.txt should be deleted, got err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(targetRoot, "app/plugins/old.so")); !os.IsNotExist(err) {
		t.Errorf("stale opaque file app/plugins/old.so should be deleted, got err=%v", err)
	}
	if got, err := os.ReadFile(filepath.Join(targetRoot, "app/plugins/new.so")); err != nil || string(got) != "new-plugin" {
		t.Errorf("app/plugins/new.so = %q, %v; want new-plugin", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(targetRoot, "app/keep.txt")); err != nil || string(got) != "base-keep" {
		t.Errorf("app/keep.txt = %q, %v; want base-keep", got, err)
	}
	if _, err := os.Lstat(filepath.Join(targetRoot, "etc/stale.conf")); !os.IsNotExist(err) {
		t.Errorf("etc/stale.conf should be cleared under opaque etc, got err=%v", err)
	}
	if got, err := os.ReadFile(filepath.Join(targetRoot, "etc/custom.conf")); err != nil || string(got) != "new-custom" {
		t.Errorf("etc/custom.conf = %q, %v; want new-custom", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(targetRoot, "etc/resolv.conf")); err != nil || string(got) != "live-kube-dns" {
		t.Errorf("mounted etc/resolv.conf must be preserved, got %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(targetRoot, "mnt/secret/token")); err != nil || string(got) != "mounted-k8s-token" {
		t.Errorf("mounted mnt/secret/token must be preserved, got %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(outsideDir, "outside-victim.txt")); err != nil || string(got) != "host-secret" {
		t.Errorf("outside file behind symlink must never be deleted, got %q, %v", got, err)
	}
}

func TestApplyRootfsDiffOverwritesModifiedBaseImageFilesWithoutTouchingMounts(t *testing.T) {
	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()

	writeUpperFile(t, upperDir, "app/config.yaml", "modified-in-upperdir")
	writeUpperFile(t, upperDir, "etc/resolv.conf", "stale-upper-resolv")
	writeUpperFile(t, upperDir, "mnt/ro-config/settings.ini", "stale-upper-mount")

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}

	writeUpperFile(t, targetRoot, "app/config.yaml", "original-base-image")
	if err := os.Chmod(filepath.Join(targetRoot, "app/config.yaml"), 0o444); err != nil {
		t.Fatalf("chmod base file: %v", err)
	}
	writeUpperFile(t, targetRoot, "etc/resolv.conf", "active-bind-resolv")
	if err := os.Chmod(filepath.Join(targetRoot, "etc/resolv.conf"), 0o444); err != nil {
		t.Fatalf("chmod resolv.conf: %v", err)
	}
	writeUpperFile(t, targetRoot, "mnt/ro-config/settings.ini", "active-mount-content")

	if err := ApplyRootfsDiffWithMounts(
		checkpointDir,
		targetRoot,
		testBundle(t),
		[]string{"/mnt/ro-config"},
		testr.New(t),
	); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts: %v", err)
	}

	gotConfig, err := os.ReadFile(filepath.Join(targetRoot, "app/config.yaml"))
	if err != nil || string(gotConfig) != "modified-in-upperdir" {
		t.Fatalf("app/config.yaml = %q, %v; want modified-in-upperdir", gotConfig, err)
	}
	gotResolv, err := os.ReadFile(filepath.Join(targetRoot, "etc/resolv.conf"))
	if err != nil || string(gotResolv) != "active-bind-resolv" {
		t.Fatalf("etc/resolv.conf = %q, %v; want active-bind-resolv", gotResolv, err)
	}
	gotMount, err := os.ReadFile(filepath.Join(targetRoot, "mnt/ro-config/settings.ini"))
	if err != nil || string(gotMount) != "active-mount-content" {
		t.Fatalf("mnt/ro-config/settings.ini = %q, %v; want active-mount-content", gotMount, err)
	}
}

func setupFakeKubeletEmptyDir(t *testing.T, podUID, volName string) string {
	t.Helper()
	fakePodsRoot := filepath.Join(t.TempDir(), "var/lib/kubelet/pods")
	origRoot := kubeletPodsRootDir
	kubeletPodsRootDir = fakePodsRoot
	t.Cleanup(func() { kubeletPodsRootDir = origRoot })

	volDir := filepath.Join(fakePodsRoot, podUID, "volumes", "kubernetes.io~empty-dir", volName)
	if err := os.MkdirAll(volDir, 0o755); err != nil {
		t.Fatalf("mkdir fake kubelet emptyDir: %v", err)
	}
	return volDir
}

func TestCaptureEmptyDirVolumesPreservesSymlinkTargetsAndHardLinks(t *testing.T) {
	realEmptyDir := setupFakeKubeletEmptyDir(t, "uid-1001", "dataset")
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()

	writeUpperFile(t, realEmptyDir, "sub/data.txt", "dataset-payload")
	if err := os.Symlink("./sub/data.txt", filepath.Join(realEmptyDir, "dot-rel-link")); err != nil {
		t.Fatalf("symlink dot-rel-link: %v", err)
	}
	if err := os.Symlink("sub/data.txt", filepath.Join(realEmptyDir, "plain-rel-link")); err != nil {
		t.Fatalf("symlink plain-rel-link: %v", err)
	}
	if err := os.Link(filepath.Join(realEmptyDir, "sub/data.txt"), filepath.Join(realEmptyDir, "hard-link")); err != nil {
		t.Fatalf("hardlink: %v", err)
	}

	spec := &specs.Spec{
		Mounts: []specs.Mount{
			{
				Destination: "/mnt/dataset",
				Type:        "bind",
				Source:      realEmptyDir,
				Options:     []string{"rbind", "rw"},
			},
		},
	}

	if err := CaptureEmptyDirVolumes("", spec, checkpointDir, testr.New(t)); err != nil {
		t.Fatalf("CaptureEmptyDirVolumes: %v", err)
	}

	if err := os.MkdirAll(filepath.Join(targetRoot, "mnt/dataset"), 0o755); err != nil {
		t.Fatalf("mkdir target emptyDir: %v", err)
	}
	if err := ApplyRootfsDiff(checkpointDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiff: %v", err)
	}

	gotTarget, err := os.Readlink(filepath.Join(targetRoot, "mnt/dataset/dot-rel-link"))
	if err != nil {
		t.Fatalf("readlink dot-rel-link: %v", err)
	}
	if gotTarget != "./sub/data.txt" {
		t.Fatalf("symlink target = %q, want ./sub/data.txt (must not be rewritten by tar --transform)", gotTarget)
	}
	content, err := os.ReadFile(filepath.Join(targetRoot, "mnt/dataset/dot-rel-link"))
	if err != nil || string(content) != "dataset-payload" {
		t.Fatalf("read through dot-rel-link = %q, %v; want dataset-payload", content, err)
	}
	infoA, err := os.Lstat(filepath.Join(targetRoot, "mnt/dataset/sub/data.txt"))
	if err != nil {
		t.Fatalf("lstat data.txt: %v", err)
	}
	infoB, err := os.Lstat(filepath.Join(targetRoot, "mnt/dataset/hard-link"))
	if err != nil {
		t.Fatalf("lstat hard-link: %v", err)
	}
	if !os.SameFile(infoA, infoB) {
		t.Fatal("hard-link inside emptyDir lost hardlink identity across tar --transform")
	}
}

func TestCaptureRootfsDiffExcludesVarCriuWork(t *testing.T) {
	upperDir := t.TempDir()
	checkpointDir := t.TempDir()

	writeUpperFile(t, upperDir, "var/criu-work/restore.log", "stale-criu-restore-log")
	writeUpperFile(t, upperDir, "var/lib/app/state.json", "live-state")

	diff, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{})
	if err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}
	members, err := archiveMembers(diff.Path)
	if err != nil {
		t.Fatalf("archiveMembers: %v", err)
	}
	for member := range members {
		if member == "var/criu-work" || strings.HasPrefix(member, "var/criu-work/") {
			t.Fatalf("stale CRIU work path %q must be excluded from rootfs-diff.tar", member)
		}
	}
	if _, ok := members["var/lib/app/state.json"]; !ok {
		t.Fatal("expected var/lib/app/state.json in rootfs-diff.tar")
	}
}

func TestApplyRootfsDiffTypeReplacementDirMetadataAndWildcardMounts(t *testing.T) {
	upperDir := t.TempDir()
	checkpointDir := t.TempDir()
	targetRoot := t.TempDir()

	// Base image in targetRoot has:
	// - app/was-dir/old.txt (directory replaced by regular file in upperDir)
	// - app/was-file (regular file replaced by directory in upperDir)
	// - app/tight-dir with mode 0755 (tightened to 0700 in upperDir)
	writeUpperFile(t, targetRoot, "app/was-dir/old.txt", "base-dir-child")
	writeUpperFile(t, targetRoot, "app/was-file", "base-regular-file")
	if err := os.MkdirAll(filepath.Join(targetRoot, "app/tight-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(targetRoot, "app/tight-dir"), 0o755); err != nil {
		t.Fatal(err)
	}

	writeUpperFile(t, upperDir, "app/was-dir", "now-a-regular-file")
	writeUpperFile(t, upperDir, "app/was-file/new.txt", "now-a-dir-child")
	writeUpperFile(t, upperDir, "app/tight-dir/inside.txt", "tight-content")
	if err := os.Chmod(filepath.Join(upperDir, "app/tight-dir"), 0o700); err != nil {
		t.Fatal(err)
	}
	// Sibling file next to a mount with '*' in its name must not be skipped by wildcard matching.
	writeUpperFile(t, upperDir, "mnt/star-ab/keep.txt", "must-extract")

	if _, err := CaptureRootfsDiff(upperDir, checkpointDir, RootfsDiffOptions{}); err != nil {
		t.Fatalf("CaptureRootfsDiff: %v", err)
	}

	if err := ApplyRootfsDiffWithMounts(checkpointDir, targetRoot, testBundle(t), []string{"/mnt/star-*"}, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts: %v", err)
	}

	gotWasDir, err := os.ReadFile(filepath.Join(targetRoot, "app/was-dir"))
	if err != nil || string(gotWasDir) != "now-a-regular-file" {
		t.Fatalf("app/was-dir = %q, %v; want regular file now-a-regular-file", gotWasDir, err)
	}
	gotWasFile, err := os.ReadFile(filepath.Join(targetRoot, "app/was-file/new.txt"))
	if err != nil || string(gotWasFile) != "now-a-dir-child" {
		t.Fatalf("app/was-file/new.txt = %q, %v; want now-a-dir-child", gotWasFile, err)
	}
	tightInfo, err := os.Stat(filepath.Join(targetRoot, "app/tight-dir"))
	if err != nil {
		t.Fatalf("stat app/tight-dir: %v", err)
	}
	if gotPerm := tightInfo.Mode().Perm(); gotPerm != 0o700 {
		t.Fatalf("app/tight-dir mode = %04o, want 0700", gotPerm)
	}
	gotStarSibling, err := os.ReadFile(filepath.Join(targetRoot, "mnt/star-ab/keep.txt"))
	if err != nil || string(gotStarSibling) != "must-extract" {
		t.Fatalf("mnt/star-ab/keep.txt = %q, %v; want must-extract (--no-wildcards)", gotStarSibling, err)
	}
}

func TestCaptureEmptyDirVolumesSharedTarExitOneAndFileShrank(t *testing.T) {
	binDir := t.TempDir()
	fakeTar := filepath.Join(binDir, "tar")
	modeFile := filepath.Join(t.TempDir(), "mode")
	envFile := filepath.Join(t.TempDir(), "lc_all")
	argsFile := filepath.Join(t.TempDir(), "tar_args")
	script := "#!/bin/sh\n" +
		"printf '%s' \"${LC_ALL:-}\" > \"" + envFile + "\"\n" +
		"printf '%s\\n' \"$@\" > \"" + argsFile + "\"\n" +
		"mode=$(cat \"" + modeFile + "\")\n" +
		"if [ \"$mode\" = \"changed\" ]; then\n" +
		"  echo \"tar: ./live.log: file changed as we read it\" >&2\n" +
		"  exit 1\n" +
		"fi\n" +
		"if [ \"$mode\" = \"shrank\" ]; then\n" +
		"  echo \"tar: ./live.log: File shrank by 64 bytes; padding with zeros\" >&2\n" +
		"  exit 1\n" +
		"fi\n" +
		"exit 0\n"
	if err := os.WriteFile(fakeTar, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("LC_ALL", "pl_PL.UTF-8")

	sharedDir := setupFakeKubeletEmptyDir(t, "uid-shared", "shared")
	if err := os.WriteFile(filepath.Join(sharedDir, "live.log"), []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	spec := &specs.Spec{
		Mounts: []specs.Mount{
			{
				Destination: "/mnt/shared",
				Source:      sharedDir,
				Options:     []string{"rw", "rbind"},
			},
		},
	}

	if err := os.WriteFile(modeFile, []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Non-shared emptyDir must still fail closed on tar exit 1.
	if err := CaptureEmptyDirVolumesWithShared("", spec, nil, t.TempDir(), testr.New(t)); err == nil {
		t.Fatal("expected non-shared emptyDir to fail closed on tar exit 1")
	}
	gotLC, err := os.ReadFile(envFile)
	if err != nil || string(gotLC) != "C" {
		t.Fatalf("expected LC_ALL=C passed to tar, got %q (%v)", string(gotLC), err)
	}
	gotArgs, err := os.ReadFile(argsFile)
	if err != nil || !strings.Contains(string(gotArgs), "-C\n/proc/self/fd/3\n") {
		t.Fatalf("expected tar -C /proc/self/fd/3 via ExtraFiles, got args:\n%s (%v)", string(gotArgs), err)
	}

	// Shared multi-container emptyDir tolerates exit 1 when output does not report File shrank.
	if err := CaptureEmptyDirVolumesWithShared("", spec, []string{"/mnt/shared"}, t.TempDir(), testr.New(t)); err != nil {
		t.Fatalf("expected shared emptyDir to tolerate tar exit 1 file-changed warning, got %v", err)
	}

	// Shared multi-container emptyDir must STILL fail closed on File shrank!
	if err := os.WriteFile(modeFile, []byte("shrank"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := CaptureEmptyDirVolumesWithShared("", spec, []string{"/mnt/shared"}, t.TempDir(), testr.New(t)); err == nil {
		t.Fatal("expected shared emptyDir to fail closed when tar reports File shrank")
	}
}

func TestSharedEmptyDirPreservesLiveSidecarFIFOInode(t *testing.T) {
	sharedHostDir := setupFakeKubeletEmptyDir(t, "uid-sidecar", "sidecar-logs")
	fifoCapturePath := filepath.Join(sharedHostDir, "metrics.pipe")
	if err := unix.Mkfifo(fifoCapturePath, 0o600); err != nil {
		t.Fatalf("mkfifo capture FIFO: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedHostDir, "step_state.txt"), []byte("persisted-note"), 0o644); err != nil {
		t.Fatal(err)
	}

	spec := &specs.Spec{
		Mounts: []specs.Mount{
			{
				Destination: "/var/log/sidecar",
				Type:        "bind",
				Source:      sharedHostDir,
				Options:     []string{"rbind", "rw"},
			},
		},
	}

	// 1. Capture-side defense: sharedMountPaths excludes named pipes/sockets from rootfs-diff.tar
	// while keeping regular files in the shared emptyDir.
	ckptShared := t.TempDir()
	if err := CaptureEmptyDirVolumesWithShared("", spec, []string{"/var/log/sidecar"}, ckptShared, testr.New(t)); err != nil {
		t.Fatalf("CaptureEmptyDirVolumesWithShared: %v", err)
	}
	sharedMembers, err := archiveMembers(filepath.Join(ckptShared, rootfsDiffFilename))
	if err != nil {
		t.Fatalf("archiveMembers(ckptShared): %v", err)
	}
	if _, hasFIFO := sharedMembers["var/log/sidecar/metrics.pipe"]; hasFIFO {
		t.Fatal("shared emptyDir capture must exclude live named pipe var/log/sidecar/metrics.pipe")
	}
	if _, hasReg := sharedMembers["var/log/sidecar/step_state.txt"]; !hasReg {
		t.Fatal("shared emptyDir capture must still include regular file var/log/sidecar/step_state.txt")
	}

	// 2. Restore-side defense: even when a legacy/non-shared archive contains a TypeFifo
	// entry at var/log/sidecar/metrics.pipe, ApplyRootfsDiffWithMounts must NOT unlink a live
	// FIFO already created by the replacement Pod's sidecar container (preserving st_ino).
	ckptLegacy := t.TempDir()
	if err := CaptureEmptyDirVolumesWithShared("", spec, nil, ckptLegacy, testr.New(t)); err != nil {
		t.Fatalf("CaptureEmptyDirVolumesWithShared(non-shared): %v", err)
	}
	legacyMembers, err := archiveMembers(filepath.Join(ckptLegacy, rootfsDiffFilename))
	if err != nil {
		t.Fatalf("archiveMembers(ckptLegacy): %v", err)
	}
	if _, hasFIFO := legacyMembers["var/log/sidecar/metrics.pipe"]; !hasFIFO {
		t.Fatal("expected non-shared archive fixture to contain var/log/sidecar/metrics.pipe FIFO")
	}

	targetRoot := t.TempDir()
	targetLogDir := filepath.Join(targetRoot, "var/log/sidecar")
	if err := os.MkdirAll(targetLogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	liveSidecarFIFO := filepath.Join(targetLogDir, "metrics.pipe")
	if err := unix.Mkfifo(liveSidecarFIFO, 0o600); err != nil {
		t.Fatalf("mkfifo live sidecar FIFO: %v", err)
	}
	beforeInfo, err := os.Lstat(liveSidecarFIFO)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate sidecar container holding the FIFO open for reading.
	sidecarReader, err := os.OpenFile(liveSidecarFIFO, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open live sidecar FIFO: %v", err)
	}
	defer sidecarReader.Close()

	if err := ApplyRootfsDiffWithMounts(ckptLegacy, targetRoot, testBundle(t), nil, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts: %v", err)
	}

	afterInfo, err := os.Lstat(liveSidecarFIFO)
	if err != nil {
		t.Fatalf("lstat liveSidecarFIFO after restore: %v", err)
	}
	if !os.SameFile(beforeInfo, afterInfo) {
		t.Fatal("ApplyRootfsDiffWithMounts unlinked and replaced live sidecar FIFO inode!")
	}
	gotNote, err := os.ReadFile(filepath.Join(targetLogDir, "step_state.txt"))
	if err != nil || string(gotNote) != "persisted-note" {
		t.Fatalf("step_state.txt = %q, %v; want persisted-note", gotNote, err)
	}
}

func TestApplyRootfsDiffPureGoFidelityAndThroughput(t *testing.T) {
	ckptDir := t.TempDir()
	targetRoot := t.TempDir()
	outsideVictim := filepath.Join(t.TempDir(), "host-passwd")
	if err := os.WriteFile(outsideVictim, []byte("root:x:0:0:host\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Pre-populate targetRoot with an excluded mountpoint and a base-image /etc/passwd.
	writeUpperFile(t, targetRoot, "etc/passwd", "container-base-passwd")
	writeUpperFile(t, targetRoot, "mnt/protected-vol/keep.dat", "keep-mount-data")
	t.Cleanup(func() {
		// Ensure 0500 directories created during the test can be removed by TempDir cleanup.
		_ = filepath.WalkDir(targetRoot, func(path string, d fs.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(path, 0o700)
			}
			return nil
		})
	})

	archiveFile, err := os.Create(filepath.Join(ckptDir, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(archiveFile)
	uid := os.Getuid()
	gid := os.Getgid()
	fixedMtime := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)

	// 1. 0500 read-only parent directory + child regular file inside it.
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeDir,
		Name:     "./ro-parent/",
		Mode:     0o500,
		Uid:      uid,
		Gid:      gid,
		ModTime:  fixedMtime,
	}); err != nil {
		t.Fatal(err)
	}
	childPayload := []byte("inside-readonly-parent")
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeReg,
		Name:     "./ro-parent/child.txt",
		Size:     int64(len(childPayload)),
		Mode:     0o640,
		Uid:      uid,
		Gid:      gid,
		ModTime:  fixedMtime,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(childPayload); err != nil {
		t.Fatal(err)
	}

	// 2. Sparse 16 MiB file with 4 KiB header and 4 KiB footer separated by ~16 MiB of zeros.
	const sparseLogicalSize = 16 * 1024 * 1024
	sparseBuf := make([]byte, sparseLogicalSize)
	copy(sparseBuf[:16], []byte("SPARSE-HEAD-DATA"))
	copy(sparseBuf[sparseLogicalSize-16:], []byte("SPARSE-TAIL-DATA"))
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeReg,
		Name:     "./var/data/sparse.bin",
		Size:     sparseLogicalSize,
		Mode:     0o644,
		Uid:      uid,
		Gid:      gid,
		ModTime:  fixedMtime,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(sparseBuf); err != nil {
		t.Fatal(err)
	}

	// 3. Setuid + setgid + sticky bits (07755) + user.* xattr (and security.capability if root).
	paxXattrs := map[string]string{
		"SCHILY.xattr.user.hibernaut.tag": "fidelity-v8",
	}
	if os.Geteuid() == 0 {
		paxXattrs["SCHILY.xattr.security.capability"] = string(capNetRawXattr)
	}
	suidPayload := []byte("#!/bin/sh\nexit 0\n")
	if err := tw.WriteHeader(&tar.Header{
		Typeflag:   tar.TypeReg,
		Name:       "./usr/local/bin/suid-tool",
		Size:       int64(len(suidPayload)),
		Mode:       0o6755, // S_ISUID (04000) | S_ISGID (02000) | 0755
		Uid:        uid,
		Gid:        gid,
		ModTime:    fixedMtime,
		Format:     tar.FormatPAX,
		PAXRecords: paxXattrs,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(suidPayload); err != nil {
		t.Fatal(err)
	}

	// 4. Hardlink to suid-tool.
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeLink,
		Name:     "./usr/local/bin/suid-tool-hardlink",
		Linkname: "./usr/local/bin/suid-tool",
	}); err != nil {
		t.Fatal(err)
	}

	// 5. Absolute symlinks:
	//    - abs-passwd -> /etc/passwd
	//    - abs-outside -> outsideVictim
	//    - pre-existing image-layer symlink preexisting-etc -> /etc followed by
	//      ./preexisting-etc/confined.conf (must write into targetRoot/etc/confined.conf,
	//      NEVER host /etc!).
	if err := os.MkdirAll(filepath.Join(targetRoot, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc", filepath.Join(targetRoot, "preexisting-etc")); err != nil {
		t.Fatal(err)
	}
	for _, sl := range []struct {
		name string
		dest string
	}{
		{"./links/abs-passwd", "/etc/passwd"},
		{"./links/abs-outside", outsideVictim},
		{"./alias-etc", "/etc"},
	} {
		if err := tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeSymlink,
			Name:     sl.name,
			Linkname: sl.dest,
			Mode:     0o777,
			Uid:      uid,
			Gid:      gid,
			ModTime:  fixedMtime,
		}); err != nil {
			t.Fatal(err)
		}
	}
	confinedPayload := []byte("written-inside-target-root-etc")
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeReg,
		Name:     "./preexisting-etc/confined.conf",
		Size:     int64(len(confinedPayload)),
		Mode:     0o644,
		Uid:      uid,
		Gid:      gid,
		ModTime:  fixedMtime,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(confinedPayload); err != nil {
		t.Fatal(err)
	}

	// 6. PAX >200-char path and >200-char symlink target.
	longDir := "deep/" + strings.Repeat("segment123/", 22) // > 240 chars
	longFile := longDir + "long_leaf_filename.txt"
	longData := []byte("pax-long-path-ok")
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeReg,
		Name:     "./" + longFile,
		Size:     int64(len(longData)),
		Mode:     0o644,
		Uid:      uid,
		Gid:      gid,
		Format:   tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(longData); err != nil {
		t.Fatal(err)
	}
	longLinkPath := longDir + "long_symlink"
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeSymlink,
		Name:     "./" + longLinkPath,
		Linkname: "/" + longFile,
		Mode:     0o777,
		Format:   tar.FormatPAX,
	}); err != nil {
		t.Fatal(err)
	}

	// 7. Excluded mount entry must NOT overwrite targetRoot/mnt/protected-vol/keep.dat.
	excludedPayload := []byte("should-never-extract")
	if err := tw.WriteHeader(&tar.Header{
		Typeflag: tar.TypeReg,
		Name:     "./mnt/protected-vol/keep.dat",
		Size:     int64(len(excludedPayload)),
		Mode:     0o644,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(excludedPayload); err != nil {
		t.Fatal(err)
	}

	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archiveFile.Close(); err != nil {
		t.Fatal(err)
	}

	if err := ApplyRootfsDiffWithMounts(ckptDir, targetRoot, testBundle(t), []string{"/mnt/protected-vol"}, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts failed: %v", err)
	}

	// Verify 1: 0500 directory has child file AND final 0500 mode + mtime.
	roDirInfo, err := os.Stat(filepath.Join(targetRoot, "ro-parent"))
	if err != nil {
		t.Fatalf("stat ro-parent: %v", err)
	}
	if roDirInfo.Mode().Perm() != 0o500 {
		t.Fatalf("ro-parent perm = %04o, want 0500", roDirInfo.Mode().Perm())
	}
	if !roDirInfo.ModTime().Equal(fixedMtime) {
		t.Fatalf("ro-parent mtime = %v, want %v", roDirInfo.ModTime(), fixedMtime)
	}
	// Temporarily allow reading child under non-root if 0500 lacks execute? 0500 has r-x for owner!
	gotChild, err := os.ReadFile(filepath.Join(targetRoot, "ro-parent/child.txt"))
	if err != nil || !bytes.Equal(gotChild, childPayload) {
		t.Fatalf("ro-parent/child.txt = %q, %v", gotChild, err)
	}

	// Verify 2: Sparse file logical size == 16 MiB while physical allocated blocks << 16 MiB.
	var sparseSt unix.Stat_t
	sparseExtracted := filepath.Join(targetRoot, "var/data/sparse.bin")
	if err := unix.Stat(sparseExtracted, &sparseSt); err != nil {
		t.Fatalf("stat sparse.bin: %v", err)
	}
	if sparseSt.Size != sparseLogicalSize {
		t.Fatalf("sparse.bin logical size = %d, want %d", sparseSt.Size, sparseLogicalSize)
	}
	allocatedBytes := sparseSt.Blocks * 512
	if allocatedBytes >= sparseLogicalSize/4 {
		t.Fatalf("sparse.bin lost sparseness: allocated %d bytes for %d logical bytes", allocatedBytes, sparseLogicalSize)
	}
	gotSparseBytes, err := os.ReadFile(sparseExtracted)
	if err != nil || !bytes.Equal(gotSparseBytes, sparseBuf) {
		t.Fatalf("sparse.bin content mismatch (err=%v)", err)
	}

	// Verify 3 & 4: setuid/setgid masked out, user.* xattr preserved, and hardlink shares inode.
	suidPath := filepath.Join(targetRoot, "usr/local/bin/suid-tool")
	hardlinkPath := filepath.Join(targetRoot, "usr/local/bin/suid-tool-hardlink")
	var suidSt, hlSt unix.Stat_t
	if err := unix.Lstat(suidPath, &suidSt); err != nil {
		t.Fatalf("lstat suid-tool: %v", err)
	}
	if err := unix.Lstat(hardlinkPath, &hlSt); err != nil {
		t.Fatalf("lstat suid-tool-hardlink: %v", err)
	}
	if suidSt.Mode&0o7777 != 0o0755 {
		t.Fatalf("suid-tool mode = %04o, want 00755 (S_ISUID|S_ISGID masked out)", suidSt.Mode&0o7777)
	}
	if suidSt.Dev != hlSt.Dev || suidSt.Ino != hlSt.Ino || suidSt.Nlink < 2 {
		t.Fatalf("hardlink mismatch: suid=(%d,%d nlink=%d) hl=(%d,%d)", suidSt.Dev, suidSt.Ino, suidSt.Nlink, hlSt.Dev, hlSt.Ino)
	}
	xattrBuf := make([]byte, 64)
	xn, err := unix.Lgetxattr(suidPath, "user.hibernaut.tag", xattrBuf)
	if err != nil {
		// tmpfs on older kernels without CONFIG_TMPFS_XATTR returns ENOTSUP; ext4/xfs/modern tmpfs succeed.
		if !errors.Is(err, unix.ENOTSUP) {
			t.Fatalf("get user.hibernaut.tag: %v", err)
		}
	} else if string(xattrBuf[:xn]) != "fidelity-v8" {
		t.Fatalf("user.hibernaut.tag = %q, want fidelity-v8", string(xattrBuf[:xn]))
	}

	// Verify 5: Absolute symlinks preserved literally and alias-etc write stayed confined inside targetRoot!
	if dest, err := os.Readlink(filepath.Join(targetRoot, "links/abs-passwd")); err != nil || dest != "/etc/passwd" {
		t.Fatalf("abs-passwd readlink = %q (%v), want /etc/passwd", dest, err)
	}
	gotConfined, err := os.ReadFile(filepath.Join(targetRoot, "etc/confined.conf"))
	if err != nil || !bytes.Equal(gotConfined, confinedPayload) {
		t.Fatalf("targetRoot/etc/confined.conf = %q (%v), want %q", gotConfined, err, confinedPayload)
	}
	if _, err := os.Lstat("/etc/confined.conf"); !os.IsNotExist(err) {
		t.Fatalf("host /etc/confined.conf must not exist, err=%v", err)
	}
	if victimBytes, err := os.ReadFile(outsideVictim); err != nil || string(victimBytes) != "root:x:0:0:host\n" {
		t.Fatalf("outside victim file modified: %q (%v)", victimBytes, err)
	}

	// Verify 6: >200-char PAX path and symlink target.
	if len(longFile) <= 200 {
		t.Fatalf("expected longFile > 200 chars, got %d", len(longFile))
	}
	gotLong, err := os.ReadFile(filepath.Join(targetRoot, longFile))
	if err != nil || !bytes.Equal(gotLong, longData) {
		t.Fatalf("PAX long path content = %q (%v)", gotLong, err)
	}
	if gotLongTarget, err := os.Readlink(filepath.Join(targetRoot, longLinkPath)); err != nil || gotLongTarget != "/"+longFile {
		t.Fatalf("PAX long symlink = %q (%v)", gotLongTarget, err)
	}

	// Verify 7: Excluded mount preserved untouched.
	gotProtected, err := os.ReadFile(filepath.Join(targetRoot, "mnt/protected-vol/keep.dat"))
	if err != nil || string(gotProtected) != "keep-mount-data" {
		t.Fatalf("excluded mount file = %q (%v), want keep-mount-data", gotProtected, err)
	}

	// Throughput comparison on a 128 MiB multi-file archive (32 x 4 MiB files).
	benchCkpt := t.TempDir()
	const (
		numBenchFiles = 32
		benchFileSize = 4 * 1024 * 1024 // 4 MiB -> 128 MiB total
		totalMiB      = (numBenchFiles * benchFileSize) / (1024 * 1024)
	)
	benchArchivePath := filepath.Join(benchCkpt, rootfsDiffFilename)
	bf, err := os.Create(benchArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	btw := tar.NewWriter(bf)
	payloadBlock := bytes.Repeat([]byte("HIBERNAUT-PURE-GO-TAR-BENCHMARK!"), benchFileSize/32)
	for i := range numBenchFiles {
		name := fmt.Sprintf("./bench/shard-%02d/layer-%02d.bin", i%4, i)
		if err := btw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg,
			Name:     name,
			Size:     benchFileSize,
			Mode:     0o644,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := btw.Write(payloadBlock); err != nil {
			t.Fatal(err)
		}
	}
	if err := btw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bf.Close(); err != nil {
		t.Fatal(err)
	}

	pureGoTarget := t.TempDir()
	startPureGo := time.Now()
	if err := ApplyRootfsDiff(benchCkpt, pureGoTarget, testBundle(t), testr.New(t)); err != nil {
		t.Fatalf("pure-Go 128 MiB extract failed: %v", err)
	}
	pureGoDur := time.Since(startPureGo)
	pureGoMiBPerSec := float64(totalMiB) / pureGoDur.Seconds()

	if hostTar, lookErr := exec.LookPath("tar"); lookErr == nil {
		gnuTarTarget := t.TempDir()
		startGNUTar := time.Now()
		if out, gErr := exec.Command(hostTar, "-C", gnuTarTarget, "-xf", benchArchivePath).CombinedOutput(); gErr != nil {
			t.Fatalf("GNU tar benchmark extract failed: %v\n%s", gErr, out)
		}
		gnuTarDur := time.Since(startGNUTar)
		gnuMiBPerSec := float64(totalMiB) / gnuTarDur.Seconds()
		t.Logf("128 MiB multi-file rootfs-diff extract: pure-Go os.OpenRoot = %v (%.1f MiB/s) vs GNU tar = %v (%.1f MiB/s)",
			pureGoDur, pureGoMiBPerSec, gnuTarDur, gnuMiBPerSec)
	} else {
		t.Logf("128 MiB multi-file rootfs-diff extract: pure-Go os.OpenRoot = %v (%.1f MiB/s)", pureGoDur, pureGoMiBPerSec)
	}
}

func TestSEC05EmptyDirConfinementNoRootFSFallbackAndSubpathSymlinkRejected(t *testing.T) {
	fakePodsRoot := filepath.Join(t.TempDir(), "var/lib/kubelet/pods")
	origRoot := kubeletPodsRootDir
	kubeletPodsRootDir = fakePodsRoot
	t.Cleanup(func() { kubeletPodsRootDir = origRoot })

	t.Run("never falls back to container rootFS when host kubelet emptyDir is missing", func(t *testing.T) {
		rootFS := t.TempDir()
		if err := os.MkdirAll(filepath.Join(rootFS, "mnt/dataset"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(rootFS, "mnt/dataset/poison.txt"), []byte("from-container-rootfs"), 0o644); err != nil {
			t.Fatal(err)
		}
		ckptDir := t.TempDir()
		spec := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/mnt/dataset",
				Source:      filepath.Join(fakePodsRoot, "missing-uid/volumes/kubernetes.io~empty-dir/dataset"),
				Options:     []string{"rw", "rbind"},
			}},
		}
		if err := CaptureEmptyDirVolumes(rootFS, spec, ckptDir, testr.New(t)); err != nil {
			t.Fatalf("CaptureEmptyDirVolumes(missing host dir): %v", err)
		}
		if _, err := os.Stat(filepath.Join(ckptDir, rootfsDiffFilename)); !os.IsNotExist(err) {
			t.Fatalf("expected no rootfs-diff.tar when only container rootFS had files, got err=%v", err)
		}
	})

	t.Run("rejects mount source outside /var/lib/kubelet/pods/<uid>/volumes/kubernetes.io~empty-dir", func(t *testing.T) {
		spec := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/mnt/dataset",
				Source:      "/tmp/spoof/kubernetes.io~empty-dir/dataset",
				Options:     []string{"rw", "rbind"},
			}},
		}
		if err := CaptureEmptyDirVolumes("", spec, t.TempDir(), testr.New(t)); err == nil {
			t.Fatal("expected non-kubelet emptyDir source path to be rejected")
		}
	})

	t.Run("rejects symlinked volume root or subpath via openat2 RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS", func(t *testing.T) {
		outsideDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(outsideDir, "secret.txt"), []byte("host-secret"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Case A: volume root itself is a symlink.
		volParent := filepath.Join(fakePodsRoot, "uid-sym/volumes/kubernetes.io~empty-dir")
		if err := os.MkdirAll(volParent, 0o755); err != nil {
			t.Fatal(err)
		}
		symVol := filepath.Join(volParent, "vol-link")
		if err := os.Symlink(outsideDir, symVol); err != nil {
			t.Fatal(err)
		}
		specVolLink := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/mnt/dataset",
				Source:      symVol,
				Options:     []string{"rw", "rbind"},
			}},
		}
		if err := CaptureEmptyDirVolumes("", specVolLink, t.TempDir(), testr.New(t)); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("expected ELOOP on symlinked emptyDir volume root, got %v", err)
		}

		// Case B: subpath inside real emptyDir volume is a symlink escaping the volume.
		realVol := filepath.Join(fakePodsRoot, "uid-sub/volumes/kubernetes.io~empty-dir/real-vol")
		if err := os.MkdirAll(realVol, 0o755); err != nil {
			t.Fatal(err)
		}
		symSub := filepath.Join(realVol, "subpath-escape")
		if err := os.Symlink(outsideDir, symSub); err != nil {
			t.Fatal(err)
		}
		specSubLink := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/mnt/sub",
				Source:      symSub,
				Options:     []string{"rw", "rbind"},
			}},
		}
		if err := CaptureEmptyDirVolumes("", specSubLink, t.TempDir(), testr.New(t)); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("expected ELOOP on symlinked emptyDir subpath, got %v", err)
		}
	})

	t.Run("archives valid kubelet emptyDir subpath via /proc/self/fd/3", func(t *testing.T) {
		realVol := filepath.Join(fakePodsRoot, "uid-valid-sub/volumes/kubernetes.io~empty-dir/data-vol")
		subDir := filepath.Join(realVol, "tenant-a/shards")
		if err := os.MkdirAll(subDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(subDir, "item.txt"), []byte("subpath-ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		ckptDir := t.TempDir()
		spec := &specs.Spec{
			Mounts: []specs.Mount{{
				Destination: "/mnt/shards",
				Source:      subDir,
				Options:     []string{"rw", "rbind"},
			}},
		}
		if err := CaptureEmptyDirVolumes("", spec, ckptDir, testr.New(t)); err != nil {
			t.Fatalf("CaptureEmptyDirVolumes(valid subpath): %v", err)
		}
		targetRoot := t.TempDir()
		if err := os.MkdirAll(filepath.Join(targetRoot, "mnt/shards"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := ApplyRootfsDiff(ckptDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		got, err := os.ReadFile(filepath.Join(targetRoot, "mnt/shards/item.txt"))
		if err != nil || string(got) != "subpath-ok" {
			t.Fatalf("mnt/shards/item.txt = %q (%v), want subpath-ok", got, err)
		}
	})
}

func TestREL13bApplyRootfsDiffRejectsUnsupportedTarEntryTypes(t *testing.T) {
	t.Run("unsupported tar header typeflag hits default error instead of silently dropping entry", func(t *testing.T) {
		ckptDir := t.TempDir()
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		// Harmless PAX header followed by an unsupported typeflag ('D' GNU dumpdir)
		// must ignore the PAX header and fail closed on the unsupported entry type.
		if err := tw.WriteHeader(&tar.Header{
			Typeflag:   tar.TypeReg,
			Name:       "./ok.txt",
			Size:       2,
			Mode:       0o644,
			Format:     tar.FormatPAX,
			PAXRecords: map[string]string{"comment": "pax-ok"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte("ok")); err != nil {
			t.Fatal(err)
		}
		if err := tw.Flush(); err != nil {
			t.Fatal(err)
		}
		rawBeforeUnsupported := buf.Len()
		if err := tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg,
			Name:     "./unsupported-entry",
			Size:     0,
			Mode:     0o644,
			Format:   tar.FormatUSTAR,
		}); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}

		// Patch the second header's Typeflag to 'D' (unsupported GNU dumpdir type) and recompute checksum.
		archiveBytes := slices.Clone(buf.Bytes())
		hdrSlice := archiveBytes[rawBeforeUnsupported : rawBeforeUnsupported+512]
		hdrSlice[156] = 'D'
		for i := 148; i < 156; i++ {
			hdrSlice[i] = ' '
		}
		var sum uint32
		for _, b := range hdrSlice {
			sum += uint32(b)
		}
		copy(hdrSlice[148:156], fmt.Sprintf("%06o\x00 ", sum))

		if err := os.WriteFile(filepath.Join(ckptDir, rootfsDiffFilename), archiveBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		err := ApplyRootfsDiff(ckptDir, t.TempDir(), testBundle(t), testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "unsupported tar entry type") {
			t.Fatalf("ApplyRootfsDiff(unsupported typeflag 'D') = %v, want unsupported tar entry type error", err)
		}
	})

	t.Run("raw TypeGNUSparse header with unparsed sparse map fails closed", func(t *testing.T) {
		ckptDir := t.TempDir()
		var blk [512]byte
		copy(blk[0:100], "./sparse-gnu.bin")
		copy(blk[100:108], "0000644\x00")
		copy(blk[108:116], "0000000\x00")
		copy(blk[116:124], "0000000\x00")
		copy(blk[124:136], "00000000000\x00")
		copy(blk[136:148], "00000000000\x00")
		for i := 148; i < 156; i++ {
			blk[i] = ' '
		}
		blk[156] = tar.TypeGNUSparse
		copy(blk[257:265], "ustar  \x00")
		// Set isextended=1 (offset 482) with truncated archive so GNU sparse cannot silently pass.
		blk[482] = 1
		var sum uint32
		for _, b := range blk {
			sum += uint32(b)
		}
		copy(blk[148:156], fmt.Sprintf("%06o\x00 ", sum))
		if err := os.WriteFile(filepath.Join(ckptDir, rootfsDiffFilename), blk[:], 0o644); err != nil {
			t.Fatal(err)
		}
		if err := ApplyRootfsDiff(ckptDir, t.TempDir(), testBundle(t), testr.New(t)); err == nil {
			t.Fatal("expected malformed TypeGNUSparse entry to fail closed")
		}
	})
}

func TestPERF07aApplyRootfsDiffCachesConfinedParentDirFDsWithoutLeaks(t *testing.T) {
	ckptDir := t.TempDir()
	targetRoot := t.TempDir()
	archiveFile, err := os.Create(filepath.Join(ckptDir, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(archiveFile)
	const numFiles = 200
	for i := range numFiles {
		body := fmt.Appendf(nil, "file-%03d", i)
		if err := tw.WriteHeader(&tar.Header{
			Typeflag: tar.TypeReg,
			Name:     fmt.Sprintf("./deep/a/b/c/d/file_%03d.txt", i),
			Size:     int64(len(body)),
			Mode:     0o644,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := archiveFile.Close(); err != nil {
		t.Fatal(err)
	}

	beforeFDs, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	openDirInRootCallCount.Store(0)

	if err := ApplyRootfsDiff(ckptDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiff: %v", err)
	}

	calls := openDirInRootCallCount.Load()
	if calls > 16 {
		t.Fatalf("expected confined parent FD cache to avoid re-opening parent dir for %d files, got %d openDirInRootFD calls", numFiles, calls)
	}
	afterFDs, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	if len(afterFDs) != len(beforeFDs) {
		t.Fatalf("cached directory FDs leaked: before=%d after=%d", len(beforeFDs), len(afterFDs))
	}
	gotLast, err := os.ReadFile(filepath.Join(targetRoot, "deep/a/b/c/d/file_199.txt"))
	if err != nil || string(gotLast) != "file-199" {
		t.Fatalf("file_199.txt = %q (%v), want file-199", gotLast, err)
	}
}

func TestINDSEC4OverlayRejectsDeviceNodesAndStripsPrivilegeBits(t *testing.T) {
	writeSingleArchive := func(t *testing.T, build func(tw *tar.Writer)) (string, string) {
		t.Helper()
		ckptDir := t.TempDir()
		targetRoot := t.TempDir()
		f, err := os.Create(filepath.Join(ckptDir, rootfsDiffFilename))
		if err != nil {
			t.Fatal(err)
		}
		tw := tar.NewWriter(f)
		build(tw)
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return ckptDir, targetRoot
	}

	t.Run("rejects block device node", func(t *testing.T) {
		ckptDir, targetRoot := writeSingleArchive(t, func(tw *tar.Writer) {
			if err := tw.WriteHeader(&tar.Header{
				Name:     "./dev/sda",
				Typeflag: tar.TypeBlock,
				Mode:     0o660,
				Devmajor: 8,
				Devminor: 0,
			}); err != nil {
				t.Fatal(err)
			}
		})
		err := ApplyRootfsDiff(ckptDir, targetRoot, testBundle(t), testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "refusing block device") {
			t.Fatalf("expected block device rejection, got %v", err)
		}
	})

	t.Run("rejects non-whiteout character device node", func(t *testing.T) {
		ckptDir, targetRoot := writeSingleArchive(t, func(tw *tar.Writer) {
			if err := tw.WriteHeader(&tar.Header{
				Name:     "./dev/mem",
				Typeflag: tar.TypeChar,
				Mode:     0o666,
				Devmajor: 1,
				Devminor: 1,
			}); err != nil {
				t.Fatal(err)
			}
		})
		err := ApplyRootfsDiff(ckptDir, targetRoot, testBundle(t), testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "refusing non-whiteout character device") {
			t.Fatalf("expected non-whiteout char device rejection, got %v", err)
		}
	})

	t.Run("strips setuid and setgid on dirs regular files and fifos while keeping sticky dir", func(t *testing.T) {
		ckptDir, targetRoot := writeSingleArchive(t, func(tw *tar.Writer) {
			if err := tw.WriteHeader(&tar.Header{
				Name:     "./sticky-sgid-dir",
				Typeflag: tar.TypeDir,
				Mode:     0o3777, // sticky (01000) + setgid (02000)
			}); err != nil {
				t.Fatal(err)
			}
			payload := []byte("hello\n")
			if err := tw.WriteHeader(&tar.Header{
				Name:       "./sticky-sgid-dir/suid-bin",
				Typeflag:   tar.TypeReg,
				Size:       int64(len(payload)),
				Mode:       0o6755, // setuid + setgid
				Format:     tar.FormatPAX,
				PAXRecords: map[string]string{"SCHILY.xattr.security.capability": string(capNetRawXattr)},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write(payload); err != nil {
				t.Fatal(err)
			}
			if err := tw.WriteHeader(&tar.Header{
				Name:     "./sticky-sgid-dir/pipe.fifo",
				Typeflag: tar.TypeFifo,
				Mode:     0o6640, // setuid + setgid on FIFO
			}); err != nil {
				t.Fatal(err)
			}
		})
		if err := ApplyRootfsDiff(ckptDir, targetRoot, testBundle(t), testr.New(t)); err != nil {
			t.Fatalf("ApplyRootfsDiff: %v", err)
		}
		var dirSt, fileSt, fifoSt unix.Stat_t
		if err := unix.Lstat(filepath.Join(targetRoot, "sticky-sgid-dir"), &dirSt); err != nil {
			t.Fatal(err)
		}
		if got := dirSt.Mode & 0o7777; got != 0o1777 {
			t.Fatalf("dir mode = %04o, want 01777 (sticky kept, setgid stripped)", got)
		}
		if err := unix.Lstat(filepath.Join(targetRoot, "sticky-sgid-dir/suid-bin"), &fileSt); err != nil {
			t.Fatal(err)
		}
		if got := fileSt.Mode & 0o7777; got != 0o0755 {
			t.Fatalf("file mode = %04o, want 00755", got)
		}
		if err := unix.Lstat(filepath.Join(targetRoot, "sticky-sgid-dir/pipe.fifo"), &fifoSt); err != nil {
			t.Fatal(err)
		}
		if got := fifoSt.Mode & 0o7777; got != 0o0640 {
			t.Fatalf("fifo mode = %04o, want 00640", got)
		}
	})
}

func TestINDRC149bApplyRootfsDiffBlocksCrossMountIntraArchiveSymlink(t *testing.T) {
	if os.Geteuid() != 0 && os.Getenv("HIBERNAUT_TEST_OVERLAY_XDEV_USERNS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestINDRC149bApplyRootfsDiffBlocksCrossMountIntraArchiveSymlink$")
		cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_OVERLAY_XDEV_USERNS=1")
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
		return
	}

	targetRoot := t.TempDir()
	submountDir := filepath.Join(targetRoot, "mnt", "excluded-vol")
	if err := os.MkdirAll(submountDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(targetRoot, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", submountDir, "tmpfs", 0, "size=4m,mode=0755"); err != nil {
		t.Fatalf("mount tmpfs submount: %v", err)
	}
	defer unix.Unmount(submountDir, unix.MNT_DETACH)

	ckptDir := t.TempDir()
	f, err := os.Create(filepath.Join(ckptDir, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	tw := tar.NewWriter(f)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "./app/bridge",
		Typeflag: tar.TypeSymlink,
		Linkname: "/mnt/excluded-vol",
		Mode:     0o777,
	}); err != nil {
		t.Fatal(err)
	}
	payload := []byte("cross-mount-write\n")
	if err := tw.WriteHeader(&tar.Header{
		Name:     "./app/bridge/sub/poison.txt",
		Typeflag: tar.TypeReg,
		Size:     int64(len(payload)),
		Mode:     0o644,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Control check: after creating the symlink manually, openat2 WITH RESOLVE_IN_ROOT
	// alone (no RESOLVE_NO_XDEV) WOULD traverse into the mounted tmpfs submount.
	err = ApplyRootfsDiffWithMounts(
		ckptDir,
		targetRoot,
		testBundle(t),
		[]string{"/mnt/excluded-vol"},
		testr.New(t),
	)
	if !errors.Is(err, unix.EXDEV) {
		t.Fatalf("ApplyRootfsDiffWithMounts cross-mount symlink error = %v, want EXDEV", err)
	}
	if _, stErr := os.Stat(filepath.Join(submountDir, "sub", "poison.txt")); !os.IsNotExist(stErr) {
		t.Fatalf("poison.txt created inside excluded submount despite RESOLVE_NO_XDEV: %v", stErr)
	}

	// Prove non-vacuity: openat2 without RESOLVE_NO_XDEV traverses app/bridge across the mount boundary.
	rootFD, err := unix.Open(targetRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(rootFD)
	noXdevFD, err := unix.Openat2(rootFD, "app/bridge", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		t.Fatalf("control openat2 without RESOLVE_NO_XDEV unexpectedly failed: %v", err)
	}
	_ = unix.Close(noXdevFD)
}

func TestINDRC149bApplyRootfsDiffAllowsWritableEmptyDirBindMountWhileBlockingSymlinkEscape(t *testing.T) {
	if os.Geteuid() != 0 && os.Getenv("HIBERNAUT_TEST_OVERLAY_EMPTYDIR_XDEV_USERNS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestINDRC149bApplyRootfsDiffAllowsWritableEmptyDirBindMountWhileBlockingSymlinkEscape$")
		cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_OVERLAY_EMPTYDIR_XDEV_USERNS=1")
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
		return
	}

	targetRoot := t.TempDir()
	hostEmptyDirSrc := filepath.Join(t.TempDir(), "pods", "uid-1", "volumes", "kubernetes.io~empty-dir", "pagecache-scratch")
	if err := os.MkdirAll(hostEmptyDirSrc, 0o755); err != nil {
		t.Fatal(err)
	}
	emptyDirMount := filepath.Join(targetRoot, "pagecache-scratch")
	if err := os.MkdirAll(emptyDirMount, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(targetRoot, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(targetRoot, "etc", "passwd"), []byte("root:x:0:0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Real Linux bind mount at /pagecache-scratch (exactly matching kubelet disk-backed emptyDir: {}).
	if err := unix.Mount(hostEmptyDirSrc, emptyDirMount, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount emptyDir: %v", err)
	}
	defer unix.Unmount(emptyDirMount, unix.MNT_DETACH)

	// 1. Positive case: extracting archived files, subdirectories, confined intra-emptyDir symlinks,
	//    and hardlinks into a real writable emptyDir bind mount MUST succeed (0 EXDEV) and keep
	//    ../../etc symlinks confined inside /pagecache-scratch!
	ckptOK := t.TempDir()
	manifestYAML := "overlay:\n  bindMountDests:\n    - /pagecache-scratch\n"
	if err := os.WriteFile(filepath.Join(ckptOK, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	fOK, err := os.Create(filepath.Join(ckptOK, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	twOK := tar.NewWriter(fOK)
	for _, h := range []*tar.Header{
		{Name: "./pagecache-scratch", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "./pagecache-scratch/epochs", Typeflag: tar.TypeDir, Mode: 0o750},
		{Name: "./pagecache-scratch/etc", Typeflag: tar.TypeDir, Mode: 0o755},
		{Name: "./pagecache-scratch/escape-link", Typeflag: tar.TypeSymlink, Linkname: "../../etc", Mode: 0o777},
	} {
		if err := twOK.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
	}
	epochPayload := []byte("epoch-0-mmap-cache\n")
	if err := twOK.WriteHeader(&tar.Header{
		Name:     "./pagecache-scratch/epochs/shard0.bin",
		Typeflag: tar.TypeReg,
		Size:     int64(len(epochPayload)),
		Mode:     0o644,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := twOK.Write(epochPayload); err != nil {
		t.Fatal(err)
	}
	if err := twOK.WriteHeader(&tar.Header{
		Name:     "./pagecache-scratch/epochs/shard0-hl.bin",
		Typeflag: tar.TypeLink,
		Linkname: "./pagecache-scratch/epochs/shard0.bin",
	}); err != nil {
		t.Fatal(err)
	}
	confinedNote := []byte("stayed-inside-emptydir\n")
	if err := twOK.WriteHeader(&tar.Header{
		Name:     "./pagecache-scratch/escape-link/passwd",
		Typeflag: tar.TypeReg,
		Size:     int64(len(confinedNote)),
		Mode:     0o644,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := twOK.Write(confinedNote); err != nil {
		t.Fatal(err)
	}
	if err := twOK.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fOK.Close(); err != nil {
		t.Fatal(err)
	}

	if err := ApplyRootfsDiffWithMounts(ckptOK, targetRoot, testBundle(t), nil, testr.New(t)); err != nil {
		t.Fatalf("ApplyRootfsDiffWithMounts on real emptyDir bind mount failed: %v", err)
	}
	gotEpoch, err := os.ReadFile(filepath.Join(hostEmptyDirSrc, "epochs", "shard0-hl.bin"))
	if err != nil || !bytes.Equal(gotEpoch, epochPayload) {
		t.Fatalf("restored emptyDir hardlink content = %q (%v), want %q", gotEpoch, err, epochPayload)
	}
	// Verify ../../etc stayed confined inside /pagecache-scratch/etc/passwd and NEVER touched targetRoot/etc/passwd!
	gotRootPasswd, err := os.ReadFile(filepath.Join(targetRoot, "etc", "passwd"))
	if err != nil || string(gotRootPasswd) != "root:x:0:0\n" {
		t.Fatalf("targetRoot/etc/passwd modified via emptyDir symlink: %q (%v)", gotRootPasswd, err)
	}
	gotConfinedEmptyDirEtc, err := os.ReadFile(filepath.Join(hostEmptyDirSrc, "etc", "passwd"))
	if err != nil || !bytes.Equal(gotConfinedEmptyDirEtc, confinedNote) {
		t.Fatalf("expected confined write at emptyDir/etc/passwd, got %q (%v)", gotConfinedEmptyDirEtc, err)
	}

	// 2. Negative case: a rootfs symlink pointing INTO /pagecache-scratch (./app/bridge -> /pagecache-scratch)
	//    MUST still fail closed with EXDEV!
	ckptSym := t.TempDir()
	if err := os.WriteFile(filepath.Join(ckptSym, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	fSym, err := os.Create(filepath.Join(ckptSym, rootfsDiffFilename))
	if err != nil {
		t.Fatal(err)
	}
	twSym := tar.NewWriter(fSym)
	if err := twSym.WriteHeader(&tar.Header{
		Name:     "./app/bridge",
		Typeflag: tar.TypeSymlink,
		Linkname: "/pagecache-scratch",
		Mode:     0o777,
	}); err != nil {
		t.Fatal(err)
	}
	badPayload := []byte("via-rootfs-symlink\n")
	if err := twSym.WriteHeader(&tar.Header{
		Name:     "./app/bridge/sneak/bad.txt",
		Typeflag: tar.TypeReg,
		Size:     int64(len(badPayload)),
		Mode:     0o644,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := twSym.Write(badPayload); err != nil {
		t.Fatal(err)
	}
	if err := twSym.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fSym.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ApplyRootfsDiffWithMounts(ckptSym, targetRoot, testBundle(t), nil, testr.New(t)); !errors.Is(err, unix.EXDEV) {
		t.Fatalf("expected EXDEV for rootfs symlink crossing into emptyDir mountpoint, got %v", err)
	}
}
