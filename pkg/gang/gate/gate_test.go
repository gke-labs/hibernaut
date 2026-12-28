// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gate

import (
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

func setupPodGangDir(t *testing.T, root, podUID string) string {
	t.Helper()
	dir := filepath.Join(root, podUID, "volumes", kubeletEmptyDirPlugin, gang.VolumeName)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

func openDirFD(t *testing.T, dir string) int {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open dir %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

func TestCmdPageNilInode(t *testing.T) {
	var cp *CmdPage
	dev, ino := cp.Inode()
	if dev != 0 || ino != 0 {
		t.Fatalf("nil CmdPage.Inode() = (%d, %d), want (0, 0)", dev, ino)
	}
}

func TestCmdPageCreateWriteWakeAndSecurity(t *testing.T) {
	uid := uint32(os.Getuid())
	root := t.TempDir()
	setupPodGangDir(t, root, "pod-ok")
	rootFD := openDirFD(t, root)

	cp, err := OpenCmdPageWithUID(rootFD, "pod-ok", uid, &Command{Mode: ModeOpen, Gen: 1})
	if err != nil {
		t.Fatalf("OpenCmdPageWithUID: %v", err)
	}
	defer func() { _ = cp.Close() }()

	if err := cp.Write(ModeTarget, 3, 42, 0); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got, err := cp.Read()
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if got.Mode != ModeTarget || got.Gen != 3 || got.Target != 42 || got.Seq%2 != 0 {
		t.Fatalf("unexpected cmd: %+v", got)
	}

	// Verify shared FUTEX_WAIT on PROT_READ mapping is woken by cp.Write / cp.Wake.
	cmdPath := filepath.Join(root, "pod-ok", "volumes", kubeletEmptyDirPlugin, gang.VolumeName, gang.CmdFileName)
	rfd, err := unix.Open(cmdPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open readonly cmd: %v", err)
	}
	defer func() { _ = unix.Close(rfd) }()
	rmem, err := unix.Mmap(rfd, 0, CmdPageSize, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatalf("mmap readonly cmd: %v", err)
	}
	defer func() { _ = unix.Munmap(rmem) }()

	woke := make(chan unix.Errno, 1)
	go func() {
		ts := unix.Timespec{Sec: 2}
		addr := uintptr(unsafe.Pointer(&rmem[0])) + cmdOffSeq
		_, _, errno := unix.Syscall6(unix.SYS_FUTEX, addr, 0 /* FUTEX_WAIT */, uintptr(got.Seq), uintptr(unsafe.Pointer(&ts)), 0, 0)
		woke <- errno
	}()
	time.Sleep(30 * time.Millisecond)
	if err := cp.Wake(); err != nil {
		t.Fatalf("Wake: %v", err)
	}
	select {
	case errno := <-woke:
		if errno != 0 && errno != unix.EAGAIN {
			t.Fatalf("shared FUTEX_WAIT on PROT_READ failed: %v", errno)
		}
	case <-time.After(time.Second):
		t.Fatalf("shared FUTEX_WAIT was not woken within 1s")
	}

	// Reject symlink.
	symDir := setupPodGangDir(t, root, "pod-sym")
	target := filepath.Join(root, "outside")
	_ = os.WriteFile(target, make([]byte, CmdPageSize), 0o444)
	_ = os.Symlink(target, filepath.Join(symDir, gang.CmdFileName))
	if _, err := OpenCmdPageWithUID(rootFD, "pod-sym", uid, &Command{}); err == nil {
		t.Fatalf("expected symlink rejection")
	}

	// Reject FIFO via O_PATH fstat before O_RDWR open.
	fifoDir := setupPodGangDir(t, root, "pod-fifo")
	_ = unix.Mkfifo(filepath.Join(fifoDir, gang.CmdFileName), 0o444)
	if _, err := OpenCmdPageWithUID(rootFD, "pod-fifo", uid, &Command{}); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Fatalf("expected FIFO regular-file rejection, got %v", err)
	}

	// Reject hardlink (nlink == 2).
	hlDir := setupPodGangDir(t, root, "pod-hl")
	orig := filepath.Join(root, "orig")
	_ = os.WriteFile(orig, make([]byte, CmdPageSize), 0o600)
	_ = os.Link(orig, filepath.Join(hlDir, gang.CmdFileName))
	if _, err := OpenCmdPageWithUID(rootFD, "pod-hl", uid, &Command{}); err == nil {
		t.Fatalf("expected hardlink rejection")
	}

	// Verify checkDirTmpfs agrees with fstatfs on rootFD.
	var sfs unix.Statfs_t
	if err := unix.Fstatfs(rootFD, &sfs); err != nil {
		t.Fatal(err)
	}
	wantTmpfs := uint64(sfs.Type) == uint64(unix.TMPFS_MAGIC)
	if gotErr := checkDirTmpfs(rootFD); (gotErr == nil) != wantTmpfs {
		t.Fatalf("checkDirTmpfs err=%v, wantTmpfs=%v (magic=%#x)", gotErr, wantTmpfs, uint64(sfs.Type))
	}

	// Verify size-0 crash remnant is permitted only during reopen recovery.
	zeroDir := setupPodGangDir(t, root, "pod-zero")
	zfd, err := unix.Open(filepath.Join(zeroDir, gang.CmdFileName), unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o444)
	if err != nil {
		t.Fatal(err)
	}
	_ = unix.Fchmod(zfd, 0o444)
	if _, err := validateCmdInodeFD(zfd, uid, true); err != nil {
		_ = unix.Close(zfd)
		t.Fatalf("expected allowZeroSize=true to accept size 0, got %v", err)
	}
	if _, err := validateCmdInodeFD(zfd, uid, false); err == nil {
		_ = unix.Close(zfd)
		t.Fatalf("expected allowZeroSize=false to reject size 0")
	}
	_ = unix.Close(zfd)

	// Reject writable mode, truncated, oversize, and wrong UID via validateCmdFD.
	for _, tc := range []struct {
		name string
		size int
		mode os.FileMode
		uid  uint32
	}{
		{"writable", CmdPageSize, 0o644, uid},
		{"truncated", 128, 0o444, uid},
		{"oversize", CmdPageSize * 2, 0o444, uid},
		{"wrong-uid", CmdPageSize, 0o444, uid + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := setupPodGangDir(t, root, "pod-"+tc.name)
			p := filepath.Join(d, gang.CmdFileName)
			fd, err := unix.Open(p, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = unix.Close(fd) }()
			if err := unix.Ftruncate(fd, int64(tc.size)); err != nil {
				t.Fatal(err)
			}
			if err := unix.Fchmod(fd, uint32(tc.mode)); err != nil {
				t.Fatal(err)
			}
			if _, err := validateCmdInodeFD(fd, tc.uid, false); err == nil {
				t.Fatalf("expected validateCmdInodeFD rejection for %s", tc.name)
			}
		})
	}
}

func TestParseSymbolRelOffsetAndDecodeStatus(t *testing.T) {
	dir := t.TempDir()
	badELF := filepath.Join(dir, "bad.so")
	_ = os.WriteFile(badELF, []byte("not-an-elf"), 0o644)
	if _, err := ParseSymbolRelOffset(badELF, StatusSymbolName); err == nil {
		t.Fatalf("expected error on malformed ELF")
	}

	// Compile and strip a minimal shared library exporting hibernaut_gate_status.
	src := filepath.Join(dir, "gate.c")
	so := filepath.Join(dir, "libtestgate.so")
	code := `#include <stdint.h>
__attribute__((visibility("default"), aligned(8)))
struct { uint32_t magic, ver, flags, waiting; uint64_t entered, issued, synced, parks; uint32_t pid, sc; uint8_t pad[72]; }
hibernaut_gate_status = { 0x53474e48u, 1u, 1u, 0u, 7u, 7u, 7u, 1u, 123u, 2u, {0} };
`
	if err := os.WriteFile(src, []byte(code), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("gcc", "-O2", "-fPIC", "-shared", "-o", so, src).CombinedOutput(); err != nil {
		t.Fatalf("gcc failed: %v\n%s", err, out)
	}
	if out, err := exec.Command("strip", "--strip-all", so).CombinedOutput(); err != nil {
		t.Fatalf("strip failed: %v\n%s", err, out)
	}
	off, err := ParseSymbolRelOffset(so, StatusSymbolName)
	if err != nil || off == 0 {
		t.Fatalf("ParseSymbolRelOffset on stripped .so failed: off=%#x err=%v", off, err)
	}

	// Verify live StatusReader.Read via /proc/<pid>/maps, map_files, rw-p inode check, and process_vm_readv.
	helperSrc := filepath.Join(dir, "holder.c")
	helperBin := filepath.Join(dir, "holder")
	helperCode := `#include <dlfcn.h>
#include <stdio.h>
#include <unistd.h>
int main(int argc, char **argv) {
	void *h = dlopen(argv[1], RTLD_NOW);
	if (!h) return 2;
	puts("ready");
	fflush(stdout);
	sleep(10);
	return 0;
}
`
	if err := os.WriteFile(helperSrc, []byte(helperCode), 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("gcc", "-O2", "-o", helperBin, helperSrc, "-ldl").CombinedOutput(); err != nil {
		t.Fatalf("gcc holder failed: %v\n%s", err, out)
	}
	cmd := exec.Command(helperBin, so)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	buf := make([]byte, 16)
	if _, err := stdout.Read(buf); err != nil {
		t.Fatalf("read holder ready: %v", err)
	}
	// Mirror /proc/<pid>/maps with map_files symlinks into TempDir so unprivileged test runs
	// without CAP_SYS_ADMIN still exercise real maps parsing, inode checks, and process_vm_readv.
	fakeProc := filepath.Join(dir, "proc")
	pidDir := filepath.Join(fakeProc, fmt.Sprintf("%d", cmd.Process.Pid))
	mfDir := filepath.Join(pidDir, "map_files")
	if err := os.MkdirAll(mfDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rawMaps, err := os.ReadFile(fmt.Sprintf("/proc/%d/maps", cmd.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pidDir, "maps"), rawMaps, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(rawMaps), "\n") {
		if vma, ok := parseMapsLine(line); ok && strings.HasSuffix(vma.pathname, "/libtestgate.so") {
			_ = os.Symlink(so, filepath.Join(mfDir, vma.rawRange))
		}
	}
	reader := NewStatusReaderForTest(fakeProc, "libtestgate.so")
	liveSt, mapped, err := reader.Read(cmd.Process.Pid)
	if err != nil || !mapped || liveSt.Entered != 7 || liveSt.Issued != 7 || liveSt.SyncedAt != 7 || liveSt.StreamCount != 2 {
		t.Fatalf("live StatusReader.Read failed: st=%+v mapped=%v err=%v", liveSt, mapped, err)
	}

	// MapFileSHA256 matches HashBoundedGateFile of the mapped .so.
	mapHash, err := reader.MapFileSHA256(cmd.Process.Pid)
	fileHash, fErr := HashBoundedGateFile(so)
	if err != nil || fErr != nil || mapHash != fileHash || len(mapHash) != 64 {
		t.Fatalf("MapFileSHA256=%q (%v) vs HashBoundedGateFile=%q (%v)", mapHash, err, fileHash, fErr)
	}

	// Trusted file checker rejection is negative-cached per (dev, ino).
	checks := 0
	// Transient (unmarked) checker errors are not negative-cached; deterministic errors are.
	reader.SetTrustedFileChecker(func(_, _ uint64, _, _ uint32, _ string) error {
		checks++
		return fmt.Errorf("transient open failure")
	})
	if _, mapped, err := reader.Read(cmd.Process.Pid); !mapped || err == nil {
		t.Fatalf("expected transient error rejection, got mapped=%v err=%v", mapped, err)
	}
	if _, mapped, err := reader.Read(cmd.Process.Pid); !mapped || err == nil {
		t.Fatalf("expected second transient error rejection, got mapped=%v err=%v", mapped, err)
	}
	if checks != 2 {
		t.Fatalf("expected transient error not cached (2 checks), got %d", checks)
	}
	checks = 0
	reader.SetTrustedFileChecker(func(_, _ uint64, _, _ uint32, _ string) error {
		checks++
		return MarkDeterministicError(fmt.Errorf("untrusted gate binary"))
	})
	if _, mapped, err := reader.Read(cmd.Process.Pid); !mapped || err == nil {
		t.Fatalf("expected untrusted rejection, got mapped=%v err=%v", mapped, err)
	}
	if _, mapped, err := reader.Read(cmd.Process.Pid); !mapped || err == nil {
		t.Fatalf("expected cached untrusted rejection, got mapped=%v err=%v", mapped, err)
	}
	if checks != 1 {
		t.Fatalf("expected negative cache hit (1 check), got %d", checks)
	}

	// ELF larger than 2 MiB is rejected.
	bigELF := filepath.Join(dir, "big.so")
	bf, err := os.Create(bigELF)
	if err != nil {
		t.Fatal(err)
	}
	if err := bf.Truncate(maxGateELFBytes + 1); err != nil {
		_ = bf.Close()
		t.Fatal(err)
	}
	_ = bf.Close()
	if _, err := ParseSymbolRelOffset(bigELF, StatusSymbolName); err == nil {
		t.Fatalf("expected rejection for ELF exceeding 2 MiB")
	}

	// Verify DecodeStatus bounds checking.
	var raw [StatusSize]byte
	binary.LittleEndian.PutUint32(raw[0:4], StatusMagic)
	binary.LittleEndian.PutUint32(raw[4:8], StatusVersion)
	binary.LittleEndian.PutUint64(raw[16:24], 5)
	binary.LittleEndian.PutUint64(raw[24:32], 5)
	binary.LittleEndian.PutUint64(raw[32:40], 5)
	st, err := DecodeStatus(raw[:])
	if err != nil || st.Entered != 5 {
		t.Fatalf("DecodeStatus valid failed: %+v err=%v", st, err)
	}
	binary.LittleEndian.PutUint64(raw[24:32], 6)
	if _, err := DecodeStatus(raw[:]); err == nil {
		t.Fatalf("expected error when issued > entered")
	}
}
