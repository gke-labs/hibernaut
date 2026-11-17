// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package executor

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

const (
	rc12LoaderSentinelSubtestEnv = "HIBERNAUT_TEST_AGENT_LOADER_SENTINEL_SUBTEST"
	rc12LoaderSentinelRanMarker  = "AGENT_TEST_LOADER_SENTINEL_TRUNCATION_CASES_EXECUTED"
)

// TestRC12LoaderSentinelTruncatedBeforeUnmaskAndUnlink proves that bytes container root
// writes into a created 0400 loader-config sentinel through a separately opened
// descriptor are truncated (through the agent's retained O_WRONLY creation descriptor)
// before the empty-preload mask is unmounted and before the sentinel is unlinked, and
// that the creation descriptor is closed on the success, error, and rollback paths. It
// re-execs itself inside an unprivileged CLONE_NEWUSER|CLONE_NEWNS sandbox so real bind
// mounts, ftruncate, and unlinkat run against a temporary container root.
func TestRC12LoaderSentinelTruncatedBeforeUnmaskAndUnlink(t *testing.T) {
	if os.Getenv(rc12LoaderSentinelSubtestEnv) == "1" {
		runRC12LoaderSentinelSandbox(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestRC12LoaderSentinelTruncatedBeforeUnmaskAndUnlink$", "-test.v")
	cmd.Env = append(os.Environ(), rc12LoaderSentinelSubtestEnv+"=1")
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
		t.Fatalf("loader sentinel sandbox failed: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), rc12LoaderSentinelRanMarker) {
		t.Fatalf("loader sentinel sandbox did not run all cases:\n%s", out)
	}
}

// fdsReferencingInode returns the /proc/self/fd entries that resolve to (dev, ino).
func fdsReferencingInode(t *testing.T, dev uint64, ino uint64) []string {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("read /proc/self/fd: %v", err)
	}
	var out []string
	for _, ent := range entries {
		var st unix.Stat_t
		if unix.Stat(filepath.Join("/proc/self/fd", ent.Name()), &st) != nil {
			continue
		}
		if uint64(st.Dev) == dev && st.Ino == ino {
			out = append(out, ent.Name())
		}
	}
	return out
}

// loaderConfigFDs returns the /proc/self/fd entries whose link target names a loader
// config file. Targets are matched by base name because a descriptor whose mount was
// detached (the etc self-bind lock) reports its path relative to that detached mount.
func loaderConfigFDs(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("read /proc/self/fd: %v", err)
	}
	var out []string
	for _, ent := range entries {
		target, rlErr := os.Readlink(filepath.Join("/proc/self/fd", ent.Name()))
		if rlErr != nil {
			continue
		}
		name := strings.TrimSuffix(target, " (deleted)")
		if strings.HasSuffix(name, "/ld.so.preload") || strings.HasSuffix(name, "/ld.so.cache") {
			out = append(out, ent.Name()+" -> "+target)
		}
	}
	return out
}

// newLoaderConfigFDs returns the loader-config descriptors opened since before was taken.
func newLoaderConfigFDs(t *testing.T, before []string) []string {
	t.Helper()
	var out []string
	for _, entry := range loaderConfigFDs(t) {
		if !slices.Contains(before, entry) {
			out = append(out, entry)
		}
	}
	return out
}

func runRC12LoaderSentinelSandbox(t *testing.T) {
	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		t.Fatalf("make / MS_PRIVATE: %v", err)
	}
	log := testr.New(t)

	newRoot := func(t *testing.T) (string, string) {
		t.Helper()
		rootDir, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(rootDir, "etc"), 0o755); err != nil {
			t.Fatal(err)
		}
		emptyPreload := filepath.Join(t.TempDir(), nsmount.BundleEmptyPreload)
		if err := os.WriteFile(emptyPreload, nil, 0o444); err != nil {
			t.Fatal(err)
		}
		return rootDir, emptyPreload
	}

	allPassed := t.Run("bytes written while masked are truncated before unmount and unlink", func(t *testing.T) {
		rootDir, emptyPreload := newRoot(t)
		// Opened before masking: maskLoaderConfigFilesInRoot self-bind-locks etc and installs
		// the empty-preload mask on that new mount, so lookups through this descriptor still
		// reach the sentinel inode beneath the mask (standing in for a descriptor container
		// root opened during the create-to-bind window).
		underlyingEtc, err := os.Open(filepath.Join(rootDir, "etc"))
		if err != nil {
			t.Fatal(err)
		}
		defer underlyingEtc.Close()

		unmask, err := maskLoaderConfigFilesInRoot(rootDir, emptyPreload, log)
		if err != nil {
			t.Fatalf("maskLoaderConfigFilesInRoot: %v", err)
		}
		unmasked := false
		defer func() {
			if !unmasked {
				_ = unmask()
			}
		}()

		var emptySt, maskedSt unix.Stat_t
		if err := unix.Stat(emptyPreload, &emptySt); err != nil {
			t.Fatal(err)
		}
		maskedPath := filepath.Join(rootDir, "etc", "ld.so.preload")
		if err := unix.Stat(maskedPath, &maskedSt); err != nil {
			t.Fatalf("stat masked ld.so.preload: %v", err)
		}
		if maskedSt.Dev != emptySt.Dev || maskedSt.Ino != emptySt.Ino {
			t.Fatalf("masked ld.so.preload resolves to (dev=%d ino=%d), want empty-preload (dev=%d ino=%d)", maskedSt.Dev, maskedSt.Ino, emptySt.Dev, emptySt.Ino)
		}

		writerFD, err := unix.Openat(int(underlyingEtc.Fd()), "ld.so.preload", unix.O_WRONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("write-open the 0400 sentinel beneath the mask (CAP_DAC_OVERRIDE): %v", err)
		}
		defer unix.Close(writerFD)
		var sentinelSt unix.Stat_t
		if err := unix.Fstat(writerFD, &sentinelSt); err != nil {
			t.Fatal(err)
		}
		if sentinelSt.Mode&unix.S_IFMT != unix.S_IFREG || sentinelSt.Mode&0o777 != 0o400 {
			t.Fatalf("sentinel mode = %#o, want regular 0400", sentinelSt.Mode)
		}
		if sentinelSt.Dev == emptySt.Dev && sentinelSt.Ino == emptySt.Ino {
			t.Fatal("writer descriptor resolved to empty-preload instead of the sentinel beneath the mask")
		}
		payload := []byte("/attacker/libevil.so\n")
		if n, err := unix.Write(writerFD, payload); err != nil || n != len(payload) {
			t.Fatalf("write payload into masked sentinel: n=%d err=%v", n, err)
		}
		var writtenSt unix.Stat_t
		if err := unix.Fstat(writerFD, &writtenSt); err != nil || writtenSt.Size != int64(len(payload)) {
			t.Fatalf("sentinel size after write = %d (err=%v), want %d", writtenSt.Size, err, len(payload))
		}
		if data, err := os.ReadFile(maskedPath); err != nil || len(data) != 0 {
			t.Fatalf("masked path must still read empty while masked: %q (err=%v)", data, err)
		}
		if refs := fdsReferencingInode(t, uint64(sentinelSt.Dev), sentinelSt.Ino); len(refs) != 2 {
			t.Fatalf("descriptors referencing the masked sentinel = %v, want 2 (retained creation descriptor + writer)", refs)
		}

		origUnmount, origUnlink := unmountLoaderMaskFunc, unlinkLoaderSentinelFunc
		t.Cleanup(func() {
			unmountLoaderMaskFunc, unlinkLoaderSentinelFunc = origUnmount, origUnlink
		})
		var steps []string
		sizeAt := make(map[string]int64)
		observe := func(step string) {
			var st unix.Stat_t
			if err := unix.Fstat(writerFD, &st); err != nil {
				t.Errorf("fstat sentinel at %s: %v", step, err)
				return
			}
			steps = append(steps, step)
			sizeAt[step] = st.Size
		}
		unmountLoaderMaskFunc = func(target string, flags int) error {
			if strings.HasSuffix(target, "/etc/ld.so.preload") {
				observe("unmount")
			}
			return origUnmount(target, flags)
		}
		unlinkLoaderSentinelFunc = func(dirfd int, name string, flags int) error {
			if name == "ld.so.preload" {
				observe("unlink")
			}
			return origUnlink(dirfd, name, flags)
		}

		unmasked = true
		if err := unmask(); err != nil {
			t.Fatalf("unmask: %v", err)
		}

		if strings.Join(steps, ",") != "unmount,unlink" {
			t.Fatalf("sentinel teardown steps = %v, want [unmount unlink]", steps)
		}
		if sizeAt["unmount"] != 0 {
			t.Fatalf("sentinel size when its mask was unmounted = %d, want 0 (bytes written while masked must be truncated first)", sizeAt["unmount"])
		}
		if sizeAt["unlink"] != 0 {
			t.Fatalf("sentinel size when it was unlinked = %d, want 0", sizeAt["unlink"])
		}
		var afterSt unix.Stat_t
		if err := unix.Fstat(writerFD, &afterSt); err != nil {
			t.Fatal(err)
		}
		if afterSt.Size != 0 || afterSt.Nlink != 0 {
			t.Fatalf("sentinel after unmask: size=%d nlink=%d, want size=0 nlink=0", afterSt.Size, afterSt.Nlink)
		}
		if _, err := os.Lstat(maskedPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("created ld.so.preload sentinel must be unlinked after unmask, got %v", err)
		}
		if refs := fdsReferencingInode(t, uint64(sentinelSt.Dev), sentinelSt.Ino); len(refs) != 1 {
			t.Fatalf("descriptors referencing the unlinked sentinel = %v, want only the writer (creation descriptor closed)", refs)
		}
	})

	allPassed = t.Run("error path truncates, unlinks, and closes the created sentinel", func(t *testing.T) {
		rootDir, _ := newRoot(t)
		before := loaderConfigFDs(t)
		missingEmpty := filepath.Join(t.TempDir(), "missing-"+nsmount.BundleEmptyPreload)
		_, err := maskLoaderConfigFilesInRoot(rootDir, missingEmpty, log)
		if err == nil || !strings.Contains(err.Error(), "verified 0-byte empty-preload sentinel missing") {
			t.Fatalf("maskLoaderConfigFilesInRoot without empty-preload = %v, want missing empty-preload error", err)
		}
		if _, statErr := os.Lstat(filepath.Join(rootDir, "etc", "ld.so.preload")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("error path must remove the created ld.so.preload sentinel, got %v", statErr)
		}
		if leaked := newLoaderConfigFDs(t, before); len(leaked) != 0 {
			t.Fatalf("error path leaked sentinel descriptors: %v", leaked)
		}
	}) && allPassed

	allPassed = t.Run("rollback after a later loader-config failure discards and closes the sentinel", func(t *testing.T) {
		rootDir, emptyPreload := newRoot(t)
		if err := os.Symlink("/proc/self/root/etc/ld.so.cache", filepath.Join(rootDir, "etc", "ld.so.cache")); err != nil {
			t.Fatal(err)
		}
		before := loaderConfigFDs(t)
		if _, err := maskLoaderConfigFilesInRoot(rootDir, emptyPreload, log); !errors.Is(err, unix.ELOOP) {
			t.Fatalf("maskLoaderConfigFilesInRoot with symlinked ld.so.cache = %v, want ELOOP", err)
		}
		if _, statErr := os.Lstat(filepath.Join(rootDir, "etc", "ld.so.preload")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rollback must remove the created ld.so.preload sentinel, got %v", statErr)
		}
		if leaked := newLoaderConfigFDs(t, before); len(leaked) != 0 {
			t.Fatalf("rollback leaked sentinel descriptors: %v", leaked)
		}
	}) && allPassed

	if allPassed {
		fmt.Println(rc12LoaderSentinelRanMarker)
	}
}
