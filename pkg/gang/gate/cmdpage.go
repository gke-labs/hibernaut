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
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

const (
	// CmdPageSize is the exact byte length of the shared gate command page.
	CmdPageSize = 4096
	// CmdMagic is ASCII "HGNG" stored in little-endian.
	CmdMagic uint32 = 0x474e4748
	// CmdVersion is the binary command page layout version.
	CmdVersion uint32 = 1

	// ModeOpen lets NCCL collectives proceed without waiting.
	ModeOpen uint32 = 0
	// ModeHold stops new NCCL launches before entry and reports stable counters.
	ModeHold uint32 = 1
	// ModeTarget admits launches strictly up to Target, syncs CUDA streams, and parks.
	ModeTarget uint32 = 2

	cmdOffMagic   = 0
	cmdOffVersion = 4
	cmdOffSeq     = 8
	cmdOffMode    = 12
	cmdOffGen     = 16
	cmdOffTarget  = 24
	cmdOffFlags   = 32

	futexWake = 1

	kubeletEmptyDirPlugin = "kubernetes.io~empty-dir"
)

// Command encodes the logical fields persisted inside the 4096-byte gate command page.
type Command struct {
	Seq    uint32
	Mode   uint32
	Gen    uint64
	Target uint64
	Flags  uint64
}

// ModeFromString translates a gang directive gate string into its numeric command mode.
func ModeFromString(mode string) (uint32, error) {
	switch mode {
	case gang.GateOpen:
		return ModeOpen, nil
	case gang.GateHold:
		return ModeHold, nil
	case gang.GateTarget:
		return ModeTarget, nil
	default:
		return 0, fmt.Errorf("unknown gate mode %q", mode)
	}
}

// CmdPage manages a validated host-side handle to a Pod's read-only-for-container command file.
// All mutations use pwrite; the shared mmap is strictly passed as the futex key address and never dereferenced.
type CmdPage struct {
	mu   sync.Mutex
	fd   int
	dev  uint64
	ino  uint64
	seq  uint32
	mmap []byte
}

// OpenCmdPage safely traverses podsRootFD -> <podUID>/volumes/kubernetes.io~empty-dir/hibernaut-gang/cmd
// using openat2 with RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS, requires the target
// volume directory to reside on tmpfs (TMPFS_MAGIC), creates cmd (mode 0444, 4096 bytes) if absent,
// enforces strict inode checks via O_PATH before reopening O_RDWR (regular file, nlink=1, uid=0,
// no write bits, size=4096 or 0 recovered during init), and sets up a PROT_READ MAP_SHARED mapping
// strictly for shared FUTEX_WAKE. When initial is nil, a newly created or zero-length file defaults
// to ModeOpen, while an existing initialized cmd file is preserved unchanged.
func OpenCmdPage(podsRootFD int, podUID string, initial *Command) (*CmdPage, error) {
	return openCmdPage(podsRootFD, podUID, 0, true, initial)
}

// OpenCmdPageWithUID matches OpenCmdPage while letting unit tests specify the expected file owner UID
// without requiring tmpfs on temporary directories.
func OpenCmdPageWithUID(podsRootFD int, podUID string, expectedUID uint32, initial *Command) (*CmdPage, error) {
	return openCmdPage(podsRootFD, podUID, expectedUID, false, initial)
}

func openCmdPage(podsRootFD int, podUID string, expectedUID uint32, requireTmpfs bool, initial *Command) (*CmdPage, error) {
	if podsRootFD < 0 {
		return nil, fmt.Errorf("invalid kubelet pods root fd %d", podsRootFD)
	}
	if err := validatePathSegment(podUID); err != nil {
		return nil, fmt.Errorf("invalid pod UID %q: %w", podUID, err)
	}
	dirFD, err := openSubdirChain(podsRootFD, []string{podUID, "volumes", kubeletEmptyDirPlugin, gang.VolumeName})
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = unix.Close(dirFD)
	}()
	if requireTmpfs {
		if err := checkDirTmpfs(dirFD); err != nil {
			return nil, err
		}
	}
	return openCmdFileInDir(dirFD, expectedUID, initial)
}

// checkDirTmpfs verifies that dirFD points to a tmpfs mount (matching emptyDir.medium: Memory).
func checkDirTmpfs(dirFD int) error {
	var sfs unix.Statfs_t
	if err := unix.Fstatfs(dirFD, &sfs); err != nil {
		return fmt.Errorf("fstatfs gang volume dir: %w", err)
	}
	if uint64(sfs.Type) != uint64(unix.TMPFS_MAGIC) {
		return fmt.Errorf("gang volume dir filesystem magic %#x != tmpfs (%#x)", uint64(sfs.Type), uint64(unix.TMPFS_MAGIC))
	}
	return nil
}

// OpenCmdPageInDir opens or creates cmd inside an already-trusted directory fd.
func OpenCmdPageInDir(dirFD int, expectedUID uint32, initial *Command) (*CmdPage, error) {
	return openCmdFileInDir(dirFD, expectedUID, initial)
}

func validatePathSegment(seg string) error {
	if seg == "" || seg == "." || seg == ".." || strings.ContainsRune(seg, '/') || strings.ContainsRune(seg, 0) {
		return fmt.Errorf("disallowed path segment")
	}
	return nil
}

func openSubdirChain(rootFD int, parts []string) (int, error) {
	how := &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	}
	curFD := rootFD
	owned := false
	for _, part := range parts {
		if err := validatePathSegment(part); err != nil {
			if owned {
				_ = unix.Close(curFD)
			}
			return -1, fmt.Errorf("invalid path component %q: %w", part, err)
		}
		nextFD, err := unix.Openat2(curFD, part, how)
		if owned {
			_ = unix.Close(curFD)
		}
		if err != nil {
			return -1, fmt.Errorf("openat2 %q: %w", part, err)
		}
		curFD = nextFD
		owned = true
	}
	return curFD, nil
}

func openCmdFileInDir(dirFD int, expectedUID uint32, initial *Command) (*CmdPage, error) {
	createHow := &unix.OpenHow{
		Flags:   unix.O_RDWR | unix.O_CREAT | unix.O_EXCL | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Mode:    0o444,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	}
	created := false
	needsInit := false
	fd, err := unix.Openat2(dirFD, gang.CmdFileName, createHow)
	if err == nil {
		created = true
		needsInit = true
	} else if errors.Is(err, unix.EEXIST) {
		pathHow := &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		}
		pathFD, pathErr := unix.Openat2(dirFD, gang.CmdFileName, pathHow)
		if pathErr != nil {
			return nil, fmt.Errorf("open existing cmd path: %w", pathErr)
		}
		pathSt, statErr := validateCmdInodeFD(pathFD, expectedUID, true)
		if statErr != nil {
			_ = unix.Close(pathFD)
			return nil, statErr
		}
		reopenFD, reopenErr := unix.Open(fmt.Sprintf("/proc/self/fd/%d", pathFD), unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		_ = unix.Close(pathFD)
		if reopenErr != nil {
			return nil, fmt.Errorf("reopen existing cmd file: %w", reopenErr)
		}
		fd = reopenFD
		reopenSt, reopenStatErr := validateCmdInodeFD(fd, expectedUID, true)
		if reopenStatErr != nil {
			_ = unix.Close(fd)
			return nil, reopenStatErr
		}
		if reopenSt.Dev != pathSt.Dev || reopenSt.Ino != pathSt.Ino {
			_ = unix.Close(fd)
			return nil, fmt.Errorf("existing cmd file inode changed during reopen")
		}
		if reopenSt.Size == 0 {
			needsInit = true
		}
	} else {
		return nil, fmt.Errorf("create cmd file: %w", err)
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = unix.Close(fd)
		}
	}()

	if created {
		// Enforce exact 0444 regardless of process umask.
		if err := unix.Fchmod(fd, 0o444); err != nil {
			return nil, fmt.Errorf("fchmod cmd file 0444: %w", err)
		}
	}
	if needsInit {
		seed := Command{Mode: ModeOpen}
		if initial != nil {
			seed = *initial
		}
		var page [CmdPageSize]byte
		binary.LittleEndian.PutUint32(page[cmdOffMagic:], CmdMagic)
		binary.LittleEndian.PutUint32(page[cmdOffVersion:], CmdVersion)
		seq := seed.Seq
		if seq%2 == 1 {
			seq++
		}
		if seq == 0 {
			seq = 2
		}
		binary.LittleEndian.PutUint32(page[cmdOffSeq:], seq)
		binary.LittleEndian.PutUint32(page[cmdOffMode:], seed.Mode)
		binary.LittleEndian.PutUint64(page[cmdOffGen:], seed.Gen)
		binary.LittleEndian.PutUint64(page[cmdOffTarget:], seed.Target)
		binary.LittleEndian.PutUint64(page[cmdOffFlags:], seed.Flags)
		if err := pwriteAll(fd, page[:], 0); err != nil {
			return nil, fmt.Errorf("initialize cmd page: %w", err)
		}
	}

	st, err := validateCmdInodeFD(fd, expectedUID, false)
	if err != nil {
		return nil, err
	}

	cur, err := preadCommand(fd)
	if err != nil {
		return nil, err
	}
	seq := cur.Seq
	if seq%2 == 1 {
		seq++
	}

	// Mapped PROT_READ strictly as a shared futex key address; never read or write via this slice.
	mem, err := unix.Mmap(fd, 0, CmdPageSize, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("mmap cmd page for futex wake: %w", err)
	}

	cp := &CmdPage{
		fd:   fd,
		dev:  st.Dev,
		ino:  st.Ino,
		seq:  seq,
		mmap: mem,
	}
	cleanup = false

	if !needsInit && initial != nil && (cur.Mode != initial.Mode || cur.Gen != initial.Gen || cur.Target != initial.Target || cur.Flags != initial.Flags || cur.Seq%2 == 1) {
		if err := cp.Write(initial.Mode, initial.Gen, initial.Target, initial.Flags); err != nil {
			_ = cp.Close()
			return nil, err
		}
	}
	return cp, nil
}

func validateCmdInodeFD(fd int, expectedUID uint32, allowZeroSize bool) (unix.Stat_t, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return st, fmt.Errorf("fstat cmd file: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return st, fmt.Errorf("cmd file is not a regular file (mode=%#o)", st.Mode)
	}
	if st.Nlink != 1 {
		return st, fmt.Errorf("cmd file link count %d != 1", st.Nlink)
	}
	if st.Uid != expectedUID {
		return st, fmt.Errorf("cmd file uid %d != expected %d", st.Uid, expectedUID)
	}
	if st.Mode&0o222 != 0 {
		return st, fmt.Errorf("cmd file has write permission bits set (mode=%#o)", st.Mode&0o7777)
	}
	if st.Size != CmdPageSize && (!allowZeroSize || st.Size != 0) {
		return st, fmt.Errorf("cmd file size %d != %d", st.Size, CmdPageSize)
	}
	return st, nil
}

// Inode returns the (dev, ino) identity of the validated command page file.
func (c *CmdPage) Inode() (uint64, uint64) {
	if c == nil {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dev, c.ino
}

// Read returns the current command fields using pread (never touching the mmap).
func (c *CmdPage) Read() (Command, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return Command{}, fmt.Errorf("cmd page closed")
	}
	return preadCommand(c.fd)
}

func preadCommand(fd int) (Command, error) {
	var buf [40]byte
	off := int64(0)
	for off < int64(len(buf)) {
		n, err := unix.Pread(fd, buf[off:], off)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return Command{}, fmt.Errorf("pread cmd page: %w", err)
		}
		if n == 0 {
			return Command{}, fmt.Errorf("unexpected EOF reading cmd page at offset %d", off)
		}
		off += int64(n)
	}
	magic := binary.LittleEndian.Uint32(buf[cmdOffMagic:])
	ver := binary.LittleEndian.Uint32(buf[cmdOffVersion:])
	if magic != CmdMagic || ver != CmdVersion {
		return Command{}, fmt.Errorf("invalid cmd page header (magic=%#x version=%d)", magic, ver)
	}
	return Command{
		Seq:    binary.LittleEndian.Uint32(buf[cmdOffSeq:]),
		Mode:   binary.LittleEndian.Uint32(buf[cmdOffMode:]),
		Gen:    binary.LittleEndian.Uint64(buf[cmdOffGen:]),
		Target: binary.LittleEndian.Uint64(buf[cmdOffTarget:]),
		Flags:  binary.LittleEndian.Uint64(buf[cmdOffFlags:]),
	}, nil
}

// Write publishes a seqlock-bracketed command update via pwrite (odd seq, fields, even seq)
// and wakes all cross-process waiters via shared FUTEX_WAKE.
func (c *CmdPage) Write(mode uint32, gen, target, flags uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return fmt.Errorf("cmd page closed")
	}
	odd := c.seq + 1
	if odd%2 == 0 {
		odd++
	}
	even := odd + 1
	if even == 0 {
		odd = 1
		even = 2
	}

	var seqBuf [4]byte
	binary.LittleEndian.PutUint32(seqBuf[:], odd)
	if err := pwriteAll(c.fd, seqBuf[:], cmdOffSeq); err != nil {
		return fmt.Errorf("pwrite odd seq: %w", err)
	}

	var body [28]byte
	binary.LittleEndian.PutUint32(body[0:4], mode)
	binary.LittleEndian.PutUint64(body[4:12], gen)
	binary.LittleEndian.PutUint64(body[12:20], target)
	binary.LittleEndian.PutUint64(body[20:28], flags)
	if err := pwriteAll(c.fd, body[:], cmdOffMode); err != nil {
		return fmt.Errorf("pwrite cmd fields: %w", err)
	}

	binary.LittleEndian.PutUint32(seqBuf[:], even)
	if err := pwriteAll(c.fd, seqBuf[:], cmdOffSeq); err != nil {
		return fmt.Errorf("pwrite even seq: %w", err)
	}
	c.seq = even

	if err := c.wakeLocked(); err != nil {
		return err
	}
	return nil
}

// Wake bumps the command sequence number without altering fields and issues a shared FUTEX_WAKE.
func (c *CmdPage) Wake() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fd < 0 {
		return fmt.Errorf("cmd page closed")
	}
	next := c.seq + 2
	if next%2 == 1 {
		next++
	}
	if next == 0 {
		next = 2
	}
	var seqBuf [4]byte
	binary.LittleEndian.PutUint32(seqBuf[:], next)
	if err := pwriteAll(c.fd, seqBuf[:], cmdOffSeq); err != nil {
		return fmt.Errorf("pwrite wake seq: %w", err)
	}
	c.seq = next
	return c.wakeLocked()
}

func (c *CmdPage) wakeLocked() error {
	if len(c.mmap) < cmdOffSeq+4 {
		return fmt.Errorf("cmd page not mapped")
	}
	addr := uintptr(unsafe.Pointer(&c.mmap[0])) + cmdOffSeq
	_, _, errno := unix.Syscall6(unix.SYS_FUTEX, addr, futexWake, math.MaxInt32, 0, 0, 0)
	if errno != 0 {
		return fmt.Errorf("futex FUTEX_WAKE on cmd page: %w", errno)
	}
	return nil
}

// Close unmaps the futex page and closes the underlying file descriptor.
func (c *CmdPage) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var firstErr error
	if c.mmap != nil {
		if err := unix.Munmap(c.mmap); err != nil {
			firstErr = err
		}
		c.mmap = nil
	}
	if c.fd >= 0 {
		if err := unix.Close(c.fd); err != nil && firstErr == nil {
			firstErr = err
		}
		c.fd = -1
	}
	return firstErr
}

func pwriteAll(fd int, data []byte, offset int64) error {
	written := 0
	for written < len(data) {
		n, err := unix.Pwrite(fd, data[written:], offset+int64(written))
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return err
		}
		if n == 0 {
			return fmt.Errorf("short pwrite at offset %d", offset+int64(written))
		}
		written += n
	}
	return nil
}

// VerifyProcessCmdInode checks through /proc/<pid>/maps and /proc/<pid>/map_files that pid maps
// the exact (wantDev, wantIno) command page at offset 0 as a shared read-only mapping.
func VerifyProcessCmdInode(pid int, wantDev, wantIno uint64) error {
	return verifyProcessCmdInodeAt("/proc", pid, wantDev, wantIno)
}

func verifyProcessCmdInodeAt(procRoot string, pid int, wantDev, wantIno uint64) error {
	mapsPath := filepath.Join(procRoot, fmt.Sprintf("%d", pid), "maps")
	f, err := os.Open(mapsPath)
	if err != nil {
		return fmt.Errorf("open %s: %w", mapsPath, err)
	}
	defer func() {
		_ = f.Close()
	}()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		vma, ok := parseMapsLine(scanner.Text())
		if !ok {
			continue
		}
		if vma.offset != 0 || !strings.HasPrefix(vma.perms, "r-") || !strings.HasSuffix(vma.perms, "s") {
			continue
		}
		if vma.end-vma.start < CmdPageSize {
			continue
		}
		if !strings.HasSuffix(vma.pathname, "/"+gang.CmdFileName) && !strings.HasSuffix(vma.pathname, "/"+gang.CmdFileName+" (deleted)") {
			continue
		}
		mfPath := filepath.Join(procRoot, fmt.Sprintf("%d", pid), "map_files", vma.rawRange)
		var st unix.Stat_t
		if err := unix.Stat(mfPath, &st); err != nil {
			continue
		}
		if st.Dev == wantDev && st.Ino == wantIno {
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("scan %s: %w", mapsPath, err)
	}
	return fmt.Errorf("pid %d does not map expected cmd page inode %d:%d", pid, wantDev, wantIno)
}
