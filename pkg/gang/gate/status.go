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
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

const (
	// StatusSize is the exact byte length of exported symbol hibernaut_gate_status.
	StatusSize = 128
	// StatusMagic is ASCII "HNGS" stored in little-endian.
	StatusMagic uint32 = 0x53474e48
	// StatusVersion is the binary layout version of hibernaut_gate_status.
	StatusVersion uint32 = 1
	// StatusSymbolName is the dynamic symbol exported by libhibernaut_nccl_gate.so.
	StatusSymbolName = "hibernaut_gate_status"

	maxGateELFBytes = 2 * 1024 * 1024
)

// Status mirrors the 128-byte exported static struct hibernaut_gate_status.
type Status struct {
	Magic       uint32
	Version     uint32
	Flags       uint32
	Waiting     uint32
	Entered     uint64
	Issued      uint64
	SyncedAt    uint64
	Parks       uint64
	PID         uint32
	StreamCount uint32
}

type fileID struct {
	dev uint64
	ino uint64
}

type relOffEntry struct {
	off uint64
	err error
}

// TrustedFileChecker verifies that a mapped gate library file comes from a trusted copy
// before ELF parsing runs. Results are cached per (dev, ino).
type TrustedFileChecker func(dev, ino uint64, uid, mode uint32, mapFilePath string) error

type parsedVMA struct {
	rawRange string
	start    uint64
	end      uint64
	perms    string
	offset   uint64
	pathname string
}

// StatusReader resolves hibernaut_gate_status via .dynsym from /proc/<pid>/map_files (cached by
// device and inode) and reads the 128-byte struct with process_vm_readv.
type StatusReader struct {
	procRoot string
	libName  string

	mu           sync.Mutex
	trustedCheck TrustedFileChecker
	relOffCache  map[fileID]relOffEntry
}

// NewStatusReader constructs a StatusReader targeting /proc and libhibernaut_nccl_gate.so.
func NewStatusReader() *StatusReader {
	return &StatusReader{
		procRoot:    "/proc",
		libName:     gang.GateLibName,
		relOffCache: make(map[fileID]relOffEntry),
	}
}

// NewStatusReaderForTest creates a StatusReader with custom procRoot and shared library basename.
func NewStatusReaderForTest(procRoot, libName string) *StatusReader {
	if procRoot == "" {
		procRoot = "/proc"
	}
	if libName == "" {
		libName = gang.GateLibName
	}
	return &StatusReader{
		procRoot:    procRoot,
		libName:     libName,
		relOffCache: make(map[fileID]relOffEntry),
	}
}

// SetTrustedFileChecker installs an optional file trust gate checked prior to parsing each
// previously unseen gate library inode, clearing any cached offsets.
func (r *StatusReader) SetTrustedFileChecker(fn TrustedFileChecker) {
	r.mu.Lock()
	r.trustedCheck = fn
	clear(r.relOffCache)
	r.mu.Unlock()
}

// Read inspects pid's memory map for the gate shared library and returns (status, true, nil).
// If pid does not map the gate library, it returns (Status{}, false, nil).
func (r *StatusReader) Read(pid int) (Status, bool, error) {
	if pid <= 0 {
		return Status{}, false, fmt.Errorf("invalid pid %d", pid)
	}
	vmas, baseVMA, baseSt, baseMapFile, err := r.findBaseGateVMA(pid)
	if err != nil {
		return Status{}, len(vmas) > 0, err
	}
	if baseVMA == nil {
		return Status{}, false, nil
	}
	baseID := fileID{dev: baseSt.Dev, ino: baseSt.Ino}

	relOff, err := r.symbolRelOffset(baseID, baseSt, baseMapFile)
	if err != nil {
		return Status{}, true, err
	}
	if relOff > math.MaxUint64-baseVMA.start {
		return Status{}, true, fmt.Errorf("gate status symbol address overflow")
	}
	symAddr := baseVMA.start + relOff
	if StatusSize > math.MaxUint64-symAddr {
		return Status{}, true, fmt.Errorf("gate status end address overflow")
	}
	symEnd := symAddr + StatusSize

	inRW := false
	for _, v := range vmas {
		if v.perms != "rw-p" || symAddr < v.start || symEnd > v.end {
			continue
		}
		mf := filepath.Join(r.procRoot, strconv.Itoa(pid), "map_files", v.rawRange)
		var st unix.Stat_t
		if err := unix.Stat(mf, &st); err != nil {
			continue
		}
		if st.Dev == baseID.dev && st.Ino == baseID.ino {
			inRW = true
			break
		}
	}
	if !inRW {
		return Status{}, true, fmt.Errorf("gate status symbol range [%#x, %#x) not inside rw-p VMA of same inode", symAddr, symEnd)
	}

	var raw [StatusSize]byte
	local := []unix.Iovec{{Base: &raw[0], Len: StatusSize}}
	remote := []unix.RemoteIovec{{Base: uintptr(symAddr), Len: StatusSize}}
	n, err := unix.ProcessVMReadv(pid, local, remote, 0)
	if err != nil {
		return Status{}, true, fmt.Errorf("process_vm_readv pid %d at %#x: %w", pid, symAddr, err)
	}
	if n != StatusSize {
		return Status{}, true, fmt.Errorf("process_vm_readv pid %d short read %d != %d", pid, n, StatusSize)
	}

	st, err := DecodeStatus(raw[:])
	if err != nil {
		return Status{}, true, fmt.Errorf("pid %d: %w", pid, err)
	}
	return st, true, nil
}

// DecodeStatus parses and validates the 128-byte little-endian hibernaut_gate_status payload.
func DecodeStatus(raw []byte) (Status, error) {
	if len(raw) != StatusSize {
		return Status{}, fmt.Errorf("invalid status length %d != %d", len(raw), StatusSize)
	}
	st := Status{
		Magic:       binary.LittleEndian.Uint32(raw[0:4]),
		Version:     binary.LittleEndian.Uint32(raw[4:8]),
		Flags:       binary.LittleEndian.Uint32(raw[8:12]),
		Waiting:     binary.LittleEndian.Uint32(raw[12:16]),
		Entered:     binary.LittleEndian.Uint64(raw[16:24]),
		Issued:      binary.LittleEndian.Uint64(raw[24:32]),
		SyncedAt:    binary.LittleEndian.Uint64(raw[32:40]),
		Parks:       binary.LittleEndian.Uint64(raw[40:48]),
		PID:         binary.LittleEndian.Uint32(raw[48:52]),
		StreamCount: binary.LittleEndian.Uint32(raw[52:56]),
	}
	if st.Magic != StatusMagic {
		return Status{}, fmt.Errorf("bad gate status magic %#x (want %#x)", st.Magic, StatusMagic)
	}
	if st.Version != StatusVersion {
		return Status{}, fmt.Errorf("unsupported gate status version %d (want %d)", st.Version, StatusVersion)
	}
	if st.Issued > st.Entered {
		return Status{}, fmt.Errorf("inconsistent gate status counters: issued %d > entered %d", st.Issued, st.Entered)
	}
	if st.SyncedAt > st.Entered {
		return Status{}, fmt.Errorf("inconsistent gate status counters: synced_at %d > entered %d", st.SyncedAt, st.Entered)
	}
	return st, nil
}

// MapFileSHA256 returns the lowercase hex SHA-256 of the gate shared library file actually
// mapped at offset 0 inside pid via /proc/<pid>/map_files.
func (r *StatusReader) MapFileSHA256(pid int) (string, error) {
	if pid <= 0 {
		return "", fmt.Errorf("invalid pid %d", pid)
	}
	_, baseVMA, _, baseMapFile, err := r.findBaseGateVMA(pid)
	if err != nil {
		return "", err
	}
	if baseVMA == nil {
		return "", fmt.Errorf("pid %d does not map %s", pid, r.libName)
	}
	return HashBoundedGateFile(baseMapFile)
}

// HashBoundedGateFile computes the lowercase hex SHA-256 of a regular file capped at maxGateELFBytes.
func HashBoundedGateFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open gate file %s: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return "", fmt.Errorf("fstat gate file %s: %w", path, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return "", MarkDeterministicError(fmt.Errorf("gate file %s is not a regular file", path))
	}
	if st.Size <= 0 || st.Size > maxGateELFBytes {
		return "", MarkDeterministicError(fmt.Errorf("gate file %s size %d outside (0, %d]", path, st.Size, maxGateELFBytes))
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, maxGateELFBytes+1))
	if err != nil {
		return "", fmt.Errorf("hash gate file %s: %w", path, err)
	}
	if n <= 0 || n > maxGateELFBytes {
		return "", MarkDeterministicError(fmt.Errorf("gate file %s read length %d outside (0, %d]", path, n, maxGateELFBytes))
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (r *StatusReader) findBaseGateVMA(pid int) ([]parsedVMA, *parsedVMA, unix.Stat_t, string, error) {
	vmas, err := r.readLibVMAs(pid)
	if err != nil || len(vmas) == 0 {
		return vmas, nil, unix.Stat_t{}, "", err
	}
	for i := range vmas {
		if vmas[i].offset != 0 {
			continue
		}
		mf := filepath.Join(r.procRoot, strconv.Itoa(pid), "map_files", vmas[i].rawRange)
		var st unix.Stat_t
		if err := unix.Stat(mf, &st); err != nil {
			if errors.Is(err, unix.ENOENT) {
				continue
			}
			return vmas, nil, unix.Stat_t{}, "", fmt.Errorf("stat mapped gate object %s: %w", mf, err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return vmas, nil, unix.Stat_t{}, "", fmt.Errorf("mapped gate object %s is not a regular file", mf)
		}
		return vmas, &vmas[i], st, mf, nil
	}
	return vmas, nil, unix.Stat_t{}, "", nil
}

type deterministicError struct {
	err error
}

func (e deterministicError) Error() string { return e.err.Error() }
func (e deterministicError) Unwrap() error { return e.err }

// MarkDeterministicError marks a gate validation error as permanent for a given file inode so
// StatusReader may cache it; unmarked errors (such as transient open/read I/O failures) are retried.
func MarkDeterministicError(err error) error {
	if err == nil {
		return nil
	}
	return deterministicError{err: err}
}

// IsDeterministicError reports whether err was marked permanent via MarkDeterministicError.
func IsDeterministicError(err error) bool {
	return isDeterministicError(err)
}

func isDeterministicError(err error) bool {
	var target deterministicError
	return errors.As(err, &target)
}

func (r *StatusReader) symbolRelOffset(id fileID, st unix.Stat_t, mapFilePath string) (uint64, error) {
	r.mu.Lock()
	if entry, ok := r.relOffCache[id]; ok {
		r.mu.Unlock()
		return entry.off, entry.err
	}
	check := r.trustedCheck
	r.mu.Unlock()

	var off uint64
	var err error
	if check != nil {
		err = check(id.dev, id.ino, st.Uid, st.Mode, mapFilePath)
	}
	if err == nil {
		off, err = ParseSymbolRelOffset(mapFilePath, StatusSymbolName)
	}

	if err == nil || isDeterministicError(err) {
		r.mu.Lock()
		if len(r.relOffCache) >= 256 {
			clear(r.relOffCache)
		}
		r.relOffCache[id] = relOffEntry{off: off, err: err}
		r.mu.Unlock()
	}
	return off, err
}

// ParseSymbolRelOffset performs a bounded ELF read of path (max 2 MiB, regular file) and returns
// st_value - min_pt_load_vaddr for symName found strictly in .dynsym (surviving strip).
func ParseSymbolRelOffset(path, symName string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("open ELF %s: %w", path, err)
	}
	defer func() {
		_ = f.Close()
	}()
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return 0, fmt.Errorf("fstat ELF %s: %w", path, err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return 0, MarkDeterministicError(fmt.Errorf("ELF %s is not a regular file", path))
	}
	if st.Size <= 0 || st.Size > maxGateELFBytes {
		return 0, MarkDeterministicError(fmt.Errorf("ELF %s size %d outside (0, %d]", path, st.Size, maxGateELFBytes))
	}
	data, err := io.ReadAll(io.LimitReader(f, maxGateELFBytes+1))
	if err != nil {
		return 0, fmt.Errorf("read ELF %s: %w", path, err)
	}
	if len(data) == 0 || int64(len(data)) > maxGateELFBytes {
		return 0, MarkDeterministicError(fmt.Errorf("ELF %s read length %d outside (0, %d]", path, len(data), maxGateELFBytes))
	}
	ef, err := elf.NewFile(bytes.NewReader(data))
	if err != nil {
		return 0, MarkDeterministicError(fmt.Errorf("parse ELF %s: %w", path, err))
	}
	defer func() {
		_ = ef.Close()
	}()

	var minLoad uint64
	hasLoad := false
	for _, p := range ef.Progs {
		if p.Type != elf.PT_LOAD {
			continue
		}
		if !hasLoad || p.Vaddr < minLoad {
			minLoad = p.Vaddr
			hasLoad = true
		}
	}
	if !hasLoad {
		return 0, MarkDeterministicError(fmt.Errorf("ELF %s contains no PT_LOAD segments", path))
	}

	syms, err := ef.DynamicSymbols()
	if err != nil {
		return 0, MarkDeterministicError(fmt.Errorf("read .dynsym from %s: %w", path, err))
	}
	for _, s := range syms {
		if s.Name != symName {
			continue
		}
		if s.Section == elf.SHN_UNDEF {
			return 0, MarkDeterministicError(fmt.Errorf("symbol %s is undefined in %s", symName, path))
		}
		if s.Size != 0 && s.Size < StatusSize {
			return 0, MarkDeterministicError(fmt.Errorf("symbol %s size %d < %d in %s", symName, s.Size, StatusSize, path))
		}
		if s.Value < minLoad {
			return 0, MarkDeterministicError(fmt.Errorf("symbol %s vaddr %#x < min PT_LOAD %#x", symName, s.Value, minLoad))
		}
		return s.Value - minLoad, nil
	}
	return 0, MarkDeterministicError(fmt.Errorf("dynamic symbol %s not found in %s", symName, path))
}

func (r *StatusReader) readLibVMAs(pid int) ([]parsedVMA, error) {
	mapsPath := filepath.Join(r.procRoot, strconv.Itoa(pid), "maps")
	f, err := os.Open(mapsPath)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", mapsPath, err)
	}
	defer func() {
		_ = f.Close()
	}()
	suffix := "/" + r.libName
	deletedSuffix := suffix + " (deleted)"
	var out []parsedVMA
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		vma, ok := parseMapsLine(scanner.Text())
		if !ok {
			continue
		}
		if strings.HasSuffix(vma.pathname, suffix) || strings.HasSuffix(vma.pathname, deletedSuffix) {
			out = append(out, vma)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan %s: %w", mapsPath, err)
	}
	return out, nil
}

func parseMapsLine(line string) (parsedVMA, bool) {
	fields := strings.Fields(line)
	if len(fields) < 5 {
		return parsedVMA{}, false
	}
	rawRange := fields[0]
	dash := strings.IndexByte(rawRange, '-')
	if dash <= 0 || dash >= len(rawRange)-1 {
		return parsedVMA{}, false
	}
	start, err := strconv.ParseUint(rawRange[:dash], 16, 64)
	if err != nil {
		return parsedVMA{}, false
	}
	end, err := strconv.ParseUint(rawRange[dash+1:], 16, 64)
	if err != nil || end < start {
		return parsedVMA{}, false
	}
	offset, err := strconv.ParseUint(fields[2], 16, 64)
	if err != nil {
		return parsedVMA{}, false
	}
	pathname := ""
	if len(fields) >= 6 {
		pos := 0
		for f := 0; f < 5; f++ {
			for pos < len(line) && (line[pos] == ' ' || line[pos] == '\t') {
				pos++
			}
			for pos < len(line) && line[pos] != ' ' && line[pos] != '\t' {
				pos++
			}
		}
		pathname = strings.TrimSpace(line[pos:])
	}
	return parsedVMA{
		rawRange: rawRange,
		start:    start,
		end:      end,
		perms:    fields[1],
		offset:   offset,
		pathname: pathname,
	}, true
}
