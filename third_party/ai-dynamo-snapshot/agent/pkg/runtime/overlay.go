// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"archive/tar"
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

const (
	rootfsDiffFilename       = "rootfs-diff.tar"
	overlayWhiteoutsFilename = "overlay-whiteouts.json"
)

// OverlayWhiteouts records Linux OverlayFS character-device whiteouts (0:0)
// and opaque directories (trusted.overlay.opaque or user.overlay.opaque == "y")
// discovered in the container upperdir at checkpoint time.
type OverlayWhiteouts struct {
	Whiteouts  []string `json:"whiteouts,omitempty"`
	OpaqueDirs []string `json:"opaqueDirs,omitempty"`
}

var (
	lstatOverlayEntryFunc = os.Lstat
	getxattrOverlayFunc   = unix.Getxattr
	restoreMountinfoPath  = "/proc/self/mountinfo"

	builtinContainerMounts = []string{
		"proc",
		"sys",
		"dev",
		"dev/termination-log",
		"etc/hosts",
		"etc/resolv.conf",
		"etc/hostname",
		"var/run/secrets",
		"run/secrets",
		"var/criu-work",
		"tmp/snapshot-cuda",
		"tmp/snapshot-binaries",
		"tmp/checkpoint",
		"tmp/pagebroker",
		"snapshot-control",
		"spot-bin",
	}
)

// GetRootFS returns the container's root filesystem path via /host/proc.
func GetRootFS(pid int) (string, error) {
	rootPath := fmt.Sprintf("%s/%d/root", HostProcPath, pid)
	if _, err := os.Stat(rootPath); err != nil {
		return "", fmt.Errorf("rootfs not accessible at %s: %w", rootPath, err)
	}
	return rootPath, nil
}

// GetOverlayUpperDir extracts the overlay upperdir from mountinfo.
func GetOverlayUpperDir(pid int) (string, error) {
	mountInfo, err := ReadMountInfo(pid)
	if err != nil {
		return "", fmt.Errorf("failed to parse mountinfo: %w", err)
	}

	for _, mount := range mountInfo {
		if mount.MountPoint != "/" || mount.FSType != "overlay" {
			continue
		}

		for _, opt := range strings.Split(mount.VFSOptions, ",") {
			if strings.HasPrefix(opt, "upperdir=") {
				return strings.TrimPrefix(opt, "upperdir="), nil
			}
		}
	}

	return "", fmt.Errorf("overlay upperdir not found for pid %d", pid)
}

// RootfsDiffOptions selects what CaptureRootfsDiff archives from the upperdir.
type RootfsDiffOptions struct {
	// Exclusions are tar patterns left out of the archive.
	Exclusions types.OverlaySettings
	// BindMountDests are the container's bind mount destinations, left out of
	// the archive.
	BindMountDests []string
	// Keep lists container paths, such as criu.ReadReferencedPaths returns,
	// that are archived even when an exclusion matches them.
	Keep []string
}

// RootfsDiff describes a captured rootfs diff.
type RootfsDiff struct {
	// Path is the published archive.
	Path string
	// Kept lists the Keep paths that the exclusions left out and that were
	// appended to the archive.
	Kept []string
	// KeptBytes is the total size of the regular files in Kept.
	KeptBytes int64
}

// ErrKeptFilesMissing marks a CaptureRootfsDiff failure that may have left a
// Keep path out of the rootfs diff, because the path is in the upperdir or
// could not be inspected there.
var ErrKeptFilesMissing = errors.New("rootfs diff may lack files that must be kept")

func filterAllowedKeepPaths(paths []string, bindMountDests []string) []string {
	if len(paths) == 0 {
		return nil
	}
	bindRels := make(map[string]struct{}, len(bindMountDests))
	for _, dest := range bindMountDests {
		if rel, ok := normalizeMountRelPath(dest); ok {
			bindRels[rel] = struct{}{}
		}
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		cleaned := filepath.Clean(p)
		if !filepath.IsAbs(cleaned) || cleaned == "/" {
			continue
		}
		rel := strings.TrimPrefix(filepath.ToSlash(cleaned), "/")
		if rel == "" || rel == "." || !filepath.IsLocal(rel) {
			continue
		}
		if rel == "var/criu-work" || strings.HasPrefix(rel, "var/criu-work/") {
			continue
		}
		if strings.HasPrefix(rel, "tmp/cuinterpose-") && strings.HasSuffix(rel, ".sock") {
			continue
		}
		if matched, _ := filepath.Match("tmp/cuinterpose-*.sock", rel); matched {
			continue
		}
		if isMountOrDescendantOfMount(rel, bindRels) {
			continue
		}
		out = append(out, cleaned)
	}
	return out
}

func openConfinedUpperDir(upperDir string) (*os.File, error) {
	cleanUpper := filepath.Clean(strings.TrimSpace(upperDir))
	if cleanUpper == "" || cleanUpper == "." || cleanUpper == "/" {
		return nil, fmt.Errorf("invalid upperdir %q", upperDir)
	}
	parentDir := filepath.Dir(cleanUpper)
	baseName := filepath.Base(cleanUpper)
	parentFD, err := unix.Open(parentDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open upperdir parent %s: %w", parentDir, err)
	}
	defer unix.Close(parentFD)

	upperFD, err := unix.Openat2(parentFD, baseName, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return nil, fmt.Errorf("open confined upperdir %s: %w", cleanUpper, err)
	}
	return os.NewFile(uintptr(upperFD), cleanUpper), nil
}

// testBeforeKeepAppendHook and testCaptureTarArgsHook are invoked solely in unit tests.
var (
	testBeforeKeepAppendHook func(upperDir, tmpPath string)
	testCaptureTarArgsHook   func(tarArgs []string)
)

// CaptureRootfsDiff captures the overlay upperdir to a tar file.
//
// Files and directories in opts.Keep that are in the upperdir are kept even
// when they match an exclusion (excluding bind-mount destinations,
// /var/criu-work, and CuInterpose control sockets). Keep paths missing from the
// upperdir, or that would be reached through a symlink there, are skipped. Once
// a Keep path is found in the upperdir or cannot be inspected, any failure wraps
// ErrKeptFilesMissing.
//
// The archive is written to a temporary file first and renamed atomically on
// success, so a partial or failed capture never leaves a corrupt archive at the
// final path.
func CaptureRootfsDiff(upperDir, checkpointDir string, opts RootfsDiffOptions) (RootfsDiff, error) {
	if upperDir == "" {
		return RootfsDiff{}, fmt.Errorf("upperdir is empty")
	}
	upperDirFile, openErr := openConfinedUpperDir(upperDir)
	if openErr != nil {
		return RootfsDiff{}, fmt.Errorf("%w: %w", ErrKeptFilesMissing, openErr)
	}
	defer upperDirFile.Close()

	filteredKeep := filterAllowedKeepPaths(opts.Keep, opts.BindMountDests)
	keep, err := upperDirEntriesFromFD(int(upperDirFile.Fd()), filteredKeep)
	if err != nil {
		return RootfsDiff{}, fmt.Errorf("%w: %w", ErrKeptFilesMissing, err)
	}
	diff, err := writeRootfsDiff(upperDir, upperDirFile, checkpointDir, opts, keep)
	if err != nil && len(keep) > 0 {
		return RootfsDiff{}, fmt.Errorf("%w: %w", ErrKeptFilesMissing, err)
	}
	return diff, err
}

// writeRootfsDiff archives the upperdir with the exclusions in opts, appends
// the keep entries the exclusions left out in-process via openat2 confinement,
// and publishes the archive in checkpointDir.
func writeRootfsDiff(upperDir string, upperDirFile *os.File, checkpointDir string, opts RootfsDiffOptions, keep map[string]int64) (RootfsDiff, error) {
	rootfsDiffPath := filepath.Join(checkpointDir, rootfsDiffFilename)

	overlayWhiteouts, err := scanOverlayWhiteouts(upperDir, opts.BindMountDests)
	if err != nil {
		return RootfsDiff{}, fmt.Errorf("failed to scan overlay whiteouts: %w", err)
	}

	tmpFile, err := os.CreateTemp(checkpointDir, rootfsDiffFilename+".*.tmp")
	if err != nil {
		return RootfsDiff{}, fmt.Errorf("failed to create temporary rootfs diff: %w", err)
	}
	tmpPath := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return RootfsDiff{}, fmt.Errorf("failed to close temporary rootfs diff: %w", err)
	}
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	cmd := exec.Command("tar")
	fdPath := InheritFile(cmd, upperDirFile)
	tarArgs := captureTarArgsWithWhiteouts(fdPath, tmpPath, opts.Exclusions, opts.BindMountDests, overlayWhiteouts.Whiteouts)
	if testCaptureTarArgsHook != nil {
		testCaptureTarArgsHook(slices.Clone(tarArgs))
	}
	cmd.Args = append([]string{cmd.Args[0]}, tarArgs...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return RootfsDiff{}, fmt.Errorf("tar failed: %w (output: %s)", err, string(output))
	}

	diff := RootfsDiff{Path: rootfsDiffPath}
	if len(keep) > 0 {
		archived, err := archiveMembers(tmpPath)
		if err != nil {
			return RootfsDiff{}, err
		}
		members, appended := unarchivedMembers(slices.Sorted(maps.Keys(keep)), archived)
		if len(members) > 0 {
			if testBeforeKeepAppendHook != nil {
				testBeforeKeepAppendHook(upperDir, tmpPath)
			}
			if err := appendConfinedKeepMembersToTar(int(upperDirFile.Fd()), tmpPath, members); err != nil {
				return RootfsDiff{}, fmt.Errorf("confined append of kept files failed: %w", err)
			}
		}
		for _, rel := range appended {
			diff.Kept = append(diff.Kept, "/"+rel)
			diff.KeptBytes += keep[rel]
		}
	}

	info, err := os.Stat(tmpPath)
	if err != nil {
		return RootfsDiff{}, fmt.Errorf("failed to stat temporary rootfs diff: %w", err)
	}
	if info.Size() == 0 {
		return RootfsDiff{}, fmt.Errorf("tar produced empty rootfs diff")
	}

	if err := os.Rename(tmpPath, rootfsDiffPath); err != nil {
		return RootfsDiff{}, fmt.Errorf("failed to publish rootfs diff: %w", err)
	}
	tmpPath = ""

	if err := writeOverlayWhiteoutsFile(checkpointDir, overlayWhiteouts); err != nil {
		return RootfsDiff{}, err
	}

	return diff, nil
}

// captureTarArgs builds the archive-creation arguments for a rootfs diff.
//
// trusted.* and user.overlay.* are excluded because the archive is cut from
// the overlay upperdir: they carry overlay.opaque markers, and re-applying one
// to the restored container hides the base-image content under it.
func captureTarArgs(upperDir, outPath string, exclusions types.OverlaySettings, bindMountDests []string) []string {
	return captureTarArgsWithWhiteouts(upperDir, outPath, exclusions, bindMountDests, nil)
}

func captureTarArgsWithWhiteouts(upperDir, outPath string, exclusions types.OverlaySettings, bindMountDests, charWhiteouts []string) []string {
	args := []string{
		"--xattrs",
		"--xattrs-exclude=trusted.*",
		"--xattrs-exclude=user.overlay.*",
		"--no-wildcards",
		"--exclude=./var/criu-work",
		"--exclude=var/criu-work",
	}
	userExclusions := buildExclusions(exclusions)
	if len(userExclusions) > 0 {
		args = append(args, "--wildcards")
		for _, excl := range userExclusions {
			args = append(args, "--exclude="+excl)
		}
		args = append(args, "--no-wildcards")
	}
	for _, dest := range bindMountDests {
		args = append(args, "--exclude=."+dest)
	}
	for _, wh := range charWhiteouts {
		if filepath.IsLocal(wh) {
			args = append(args, "--exclude=./"+wh)
		}
	}
	return append(args, "-C", upperDir, "-cf", outPath, ".")
}

func upperDirEntriesFromFD(upperDirFD int, paths []string) (map[string]int64, error) {
	entries := make(map[string]int64)
	for _, p := range paths {
		p = filepath.Clean(p)
		if !filepath.IsAbs(p) || p == "/" {
			continue
		}
		rel := strings.TrimPrefix(filepath.ToSlash(p), "/")
		if rel == "" || rel == "." || !filepath.IsLocal(rel) {
			continue
		}
		fd, err := unix.Openat2(upperDirFD, rel, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
		})
		if err != nil {
			if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EXDEV) {
				continue
			}
			return nil, fmt.Errorf("inspect /%s in the upperdir: %w", rel, err)
		}
		var st unix.Stat_t
		fstatErr := unix.Fstat(fd, &st)
		_ = unix.Close(fd)
		if fstatErr != nil {
			return nil, fmt.Errorf("stat /%s in the upperdir: %w", rel, fstatErr)
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFREG:
			entries[rel] = st.Size
		case unix.S_IFDIR:
			entries[rel] = 0
		}
	}
	return entries, nil
}

func readAllowedFDXattrsForKeep(fd int) (map[string]string, error) {
	sz, err := unix.Flistxattr(fd, nil)
	if err != nil {
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
			return nil, nil
		}
		return nil, err
	}
	if sz <= 0 {
		return nil, nil
	}
	listBuf := make([]byte, sz+256)
	n, err := unix.Flistxattr(fd, listBuf)
	if err != nil {
		if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ERANGE) {
			return nil, nil
		}
		return nil, err
	}
	var pax map[string]string
	for _, rawName := range strings.Split(string(listBuf[:n]), "\x00") {
		if rawName == "" {
			continue
		}
		if strings.HasPrefix(rawName, "trusted.") || strings.HasPrefix(rawName, "user.overlay.") || rawName == "security.capability" {
			continue
		}
		if !strings.HasPrefix(rawName, "user.") {
			continue
		}
		vsz, gErr := unix.Fgetxattr(fd, rawName, nil)
		if gErr != nil || vsz < 0 {
			continue
		}
		valBuf := make([]byte, vsz)
		vn, vErr := unix.Fgetxattr(fd, rawName, valBuf)
		if vErr != nil {
			continue
		}
		if pax == nil {
			pax = make(map[string]string, 2)
		}
		pax[paxSchilyXattrPrefix+rawName] = string(valBuf[:vn])
	}
	return pax, nil
}

func findTarAppendOffset(f *os.File) (int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	tr := tar.NewReader(f)
	var appendOffset int64
	for {
		_, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return appendOffset, nil
		}
		if err != nil {
			return 0, fmt.Errorf("scan existing rootfs diff tar headers: %w", err)
		}
		if _, err := io.Copy(io.Discard, tr); err != nil {
			return 0, fmt.Errorf("drain existing rootfs diff tar entry: %w", err)
		}
		curPos, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, err
		}
		appendOffset = (curPos + 511) &^ 511
	}
}

func appendConfinedKeepMembersToTar(upperDirFD int, tarPath string, members []string) error {
	if len(members) == 0 {
		return nil
	}
	f, err := os.OpenFile(tarPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open rootfs diff for confined append: %w", err)
	}
	defer f.Close()

	appendOffset, err := findTarAppendOffset(f)
	if err != nil {
		return err
	}
	if err := f.Truncate(appendOffset); err != nil {
		return fmt.Errorf("truncate rootfs diff end-of-archive blocks: %w", err)
	}
	if _, err := f.Seek(appendOffset, io.SeekStart); err != nil {
		return fmt.Errorf("seek rootfs diff to append offset: %w", err)
	}

	tw := tar.NewWriter(f)
	copyBuf := make([]byte, tarExtractBufferBytes)
	for _, member := range members {
		rel := strings.TrimSuffix(strings.TrimPrefix(member, "./"), "/")
		if rel == "" || rel == "." || !filepath.IsLocal(rel) {
			_ = tw.Close()
			return fmt.Errorf("invalid keep member %q", member)
		}
		pfd, openErr := unix.Openat2(upperDirFD, rel, &unix.OpenHow{
			Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
		})
		if openErr != nil {
			_ = tw.Close()
			return fmt.Errorf("open kept path /%s under upperdir: %w", rel, openErr)
		}
		var st unix.Stat_t
		if stErr := unix.Fstat(pfd, &st); stErr != nil {
			_ = unix.Close(pfd)
			_ = tw.Close()
			return fmt.Errorf("fstat kept path /%s: %w", rel, stErr)
		}
		fmtBits := st.Mode & unix.S_IFMT
		if fmtBits == unix.S_IFLNK {
			_ = unix.Close(pfd)
			_ = tw.Close()
			return fmt.Errorf("refusing symlink kept path /%s: %w", rel, unix.ELOOP)
		}
		if fmtBits != unix.S_IFREG && fmtBits != unix.S_IFDIR {
			_ = unix.Close(pfd)
			_ = tw.Close()
			return fmt.Errorf("refusing non-regular non-directory kept path /%s (mode %#o)", rel, st.Mode)
		}
		reopenFlags := unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC
		if fmtBits == unix.S_IFDIR {
			reopenFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC
		}
		fd, reopenErr := unix.Open(fmt.Sprintf("/proc/self/fd/%d", pfd), reopenFlags, 0)
		_ = unix.Close(pfd)
		if reopenErr != nil {
			_ = tw.Close()
			return fmt.Errorf("reopen verified kept path /%s: %w", rel, reopenErr)
		}
		var stReopen unix.Stat_t
		if stErr := unix.Fstat(fd, &stReopen); stErr != nil ||
			stReopen.Dev != st.Dev || stReopen.Ino != st.Ino || (stReopen.Mode&unix.S_IFMT) != fmtBits {
			_ = unix.Close(fd)
			_ = tw.Close()
			if stErr != nil {
				return fmt.Errorf("re-stat kept path /%s: %w", rel, stErr)
			}
			return fmt.Errorf("kept path /%s inode changed during reopen", rel)
		}
		st = stReopen
		paxXattrs, xErr := readAllowedFDXattrsForKeep(fd)
		if xErr != nil {
			_ = unix.Close(fd)
			_ = tw.Close()
			return fmt.Errorf("read xattrs for kept path /%s: %w", rel, xErr)
		}
		mtime := time.Unix(int64(st.Mtim.Sec), int64(st.Mtim.Nsec))
		atime := time.Unix(int64(st.Atim.Sec), int64(st.Atim.Nsec))
		hdr := &tar.Header{
			Uid:        int(st.Uid),
			Gid:        int(st.Gid),
			ModTime:    mtime,
			AccessTime: atime,
			Format:     tar.FormatPAX,
		}
		if len(paxXattrs) > 0 {
			hdr.PAXRecords = paxXattrs
		}
		if fmtBits == unix.S_IFDIR {
			_ = unix.Close(fd)
			hdr.Name = "./" + rel + "/"
			hdr.Typeflag = tar.TypeDir
			hdr.Mode = int64(st.Mode & 0o7777)
			if wErr := tw.WriteHeader(hdr); wErr != nil {
				_ = tw.Close()
				return fmt.Errorf("write kept directory header /%s: %w", rel, wErr)
			}
			continue
		}

		srcFile := os.NewFile(uintptr(fd), rel)
		hdr.Name = "./" + rel
		hdr.Typeflag = tar.TypeReg
		hdr.Mode = int64(st.Mode & 0o7777)
		hdr.Size = st.Size
		if wErr := tw.WriteHeader(hdr); wErr != nil {
			_ = srcFile.Close()
			_ = tw.Close()
			return fmt.Errorf("write kept file header /%s: %w", rel, wErr)
		}
		written, cErr := io.CopyBuffer(tw, io.LimitReader(srcFile, st.Size), copyBuf)
		_ = srcFile.Close()
		if cErr != nil {
			_ = tw.Close()
			return fmt.Errorf("copy kept file /%s: %w", rel, cErr)
		}
		if written != st.Size {
			_ = tw.Close()
			return fmt.Errorf("kept file /%s changed size during append (%d != %d)", rel, written, st.Size)
		}
	}
	if err := tw.Close(); err != nil {
		return fmt.Errorf("finalize appended rootfs diff: %w", err)
	}
	return f.Close()
}

// upperDirEntries returns the paths that are regular files or directories in
// the upperdir, relative to it, with the size of each regular file. A path is
// skipped when an upperdir ancestor is not a directory, so archiving it by name
// never resolves through a symlink. Any error other than a missing path is
// returned rather than read as absence.
func upperDirEntries(upperDir string, paths []string) (map[string]int64, error) {
	entries := make(map[string]int64)
	for _, p := range paths {
		p = filepath.Clean(p)
		if !filepath.IsAbs(p) || p == "/" {
			continue
		}
		rel := strings.TrimPrefix(p, "/")
		info, err := lstatUnderDirectories(upperDir, rel)
		if err != nil {
			return nil, err
		}
		if info == nil {
			continue
		}
		switch {
		case info.Mode().IsRegular():
			entries[rel] = info.Size()
		case info.IsDir():
			entries[rel] = 0
		}
	}
	return entries, nil
}

// lstatUnderDirectories returns the Lstat result for rel in dir, or nil when rel
// is missing or one of its ancestors is not a directory.
func lstatUnderDirectories(dir, rel string) (os.FileInfo, error) {
	current := dir
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("inspect /%s in the upperdir: %w", rel, err)
		}
		if i == len(parts)-1 {
			return info, nil
		}
		if !info.IsDir() {
			return nil, nil
		}
	}
	return nil, nil
}

// archiveMembers returns the member names of the tar archive at path, without
// their "./" prefix or a trailing slash. Names come from the headers, so any
// byte a name holds survives.
func archiveMembers(path string) (map[string]struct{}, error) {
	archive, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open rootfs diff: %w", err)
	}
	defer archive.Close()
	// tar.Reader seeks over member data in an *os.File instead of reading it.
	reader := tar.NewReader(archive)
	members := make(map[string]struct{})
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return members, nil
		}
		if err != nil {
			return nil, fmt.Errorf("read rootfs diff members: %w", err)
		}
		members[strings.TrimSuffix(strings.TrimPrefix(header.Name, "./"), "/")] = struct{}{}
	}
}

// unarchivedMembers returns the members to append so every kept path is in the
// archive: each kept path the archive lacks, preceded by its ancestors the
// archive lacks. Ancestors are archived too so newly created directories can
// retain their modes and owners. appended holds the kept paths among them.
func unarchivedMembers(kept []string, archived map[string]struct{}) (members, appended []string) {
	queued := maps.Clone(archived)
	for _, rel := range kept {
		parts := strings.Split(rel, "/")
		for i := range parts {
			name := strings.Join(parts[:i+1], "/")
			if _, ok := queued[name]; ok {
				continue
			}
			queued[name] = struct{}{}
			members = append(members, "./"+name)
			if name == rel {
				appended = append(appended, rel)
			}
		}
	}
	return members, appended
}

// buildExclusions merges exclusion lists and normalizes paths for tar --exclude patterns.
func buildExclusions(s types.OverlaySettings) []string {
	exclusions := append([]string(nil), s.Exclusions...)
	for i, p := range exclusions {
		if strings.HasPrefix(p, "*") {
			continue
		}
		p = strings.TrimPrefix(p, ".")
		p = strings.TrimPrefix(p, "/")
		exclusions[i] = "./" + p
	}
	return exclusions
}

// ApplyRootfsDiff applies recorded OverlayFS whiteouts/opaque directories and
// extracts rootfs-diff.tar directly in-process into targetRoot using os.OpenRoot
// (RESOLVE_IN_ROOT) confinement with zero subprocess or dynamic loader execution.
func ApplyRootfsDiff(checkpointPath, targetRoot, bundleDir string, log logr.Logger) error {
	return ApplyRootfsDiffWithMounts(checkpointPath, targetRoot, bundleDir, nil, log)
}

// ApplyRootfsDiffWithMounts behaves like ApplyRootfsDiff and additionally treats
// extraMounts (absolute container paths or targetRoot-relative paths) as active
// container mountpoints to protect during whiteout deletion and tar extraction.
func ApplyRootfsDiffWithMounts(checkpointPath, targetRoot, bundleDir string, extraMounts []string, log logr.Logger) error {
	return ApplyRootfsDiffWithVerifiedEmptyDirs(checkpointPath, targetRoot, bundleDir, extraMounts, nil, log)
}

// ApplyRootfsDiffWithVerifiedEmptyDirs applies OverlayFS whiteouts and extracts
// rootfs-diff.tar into targetRoot while pinning each host-verified writable
// Pod-local emptyDir mountpoint by kernel (st_dev, st_ino) and STATX_MNT_ID.
func ApplyRootfsDiffWithVerifiedEmptyDirs(
	checkpointPath, targetRoot, bundleDir string,
	extraMounts []string,
	verifiedEmptyDirs []types.VerifiedEmptyDirMount,
	log logr.Logger,
) error {
	_ = bundleDir
	allMounts, tarExcludedMounts, extractableMounts := discoverRestoreMountsWithVerifiedEmptyDirs(checkpointPath, targetRoot, extraMounts, verifiedEmptyDirs)
	if err := applyOverlayWhiteoutsMap(checkpointPath, targetRoot, allMounts, log); err != nil {
		return err
	}

	rootfsDiffPath := filepath.Join(checkpointPath, rootfsDiffFilename)
	info, err := os.Stat(rootfsDiffPath)
	if os.IsNotExist(err) {
		log.V(1).Info("No rootfs-diff.tar, skipping")
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to stat rootfs diff: %w", err)
	}
	if info.Size() == 0 {
		log.V(1).Info("rootfs-diff.tar is empty, skipping")
		return nil
	}

	in, err := os.Open(rootfsDiffPath)
	if err != nil {
		return fmt.Errorf("failed to open rootfs diff: %w", err)
	}
	defer in.Close()

	excludedMap := make(map[string]struct{}, len(tarExcludedMounts))
	for _, relMount := range tarExcludedMounts {
		if rel, ok := normalizeMountRelPath(relMount); ok {
			excludedMap[rel] = struct{}{}
		}
	}

	log.Info("Applying rootfs diff", "target", targetRoot, "bytes", info.Size())
	bufferedIn := bufio.NewReaderSize(in, tarReaderBufferBytes)
	if err := extractRootfsTarConfinedWithExtractableSpecs(bufferedIn, targetRoot, allMounts, excludedMap, extractableMounts, log); err != nil {
		return fmt.Errorf("tar extract failed: %w", err)
	}
	return nil
}

const (
	sparseZeroHoleChunkBytes   = 4096
	tarExtractBufferBytes      = 256 * 1024
	tarReaderBufferBytes       = 1 << 20
	maxConfinedDirCacheEntries = 64
	paxSchilyXattrPrefix       = "SCHILY.xattr."
)

type archivedDirMetadata struct {
	rel     string
	rawMode uint32
	uid     int
	gid     int
	xattrs  map[string][]byte
	atime   time.Time
	mtime   time.Time
}

func cleanTarMemberRelPath(raw string) (rel string, isRoot bool, err error) {
	p := raw
	for strings.HasPrefix(p, "./") {
		p = p[2:]
	}
	p = strings.TrimLeft(p, "/")
	p = strings.TrimRight(p, "/")
	if p == "" || p == "." {
		return "", true, nil
	}
	parts := strings.Split(p, "/")
	cleaned := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", false, fmt.Errorf("disallowed parent traversal segment in tar path %q", raw)
		}
		cleaned = append(cleaned, seg)
	}
	if len(cleaned) == 0 {
		return "", true, nil
	}
	return strings.Join(cleaned, "/"), false, nil
}

func extractAllowedPAXXattrs(pax map[string]string) map[string][]byte {
	if len(pax) == 0 {
		return nil
	}
	var out map[string][]byte
	for k, v := range pax {
		attr, ok := strings.CutPrefix(k, paxSchilyXattrPrefix)
		if !ok || attr == "" {
			continue
		}
		if strings.HasPrefix(attr, "user.overlay.") || attr == "security.capability" {
			continue
		}
		if strings.HasPrefix(attr, "user.") {
			if out == nil {
				out = make(map[string][]byte, 2)
			}
			out[attr] = []byte(v)
		}
	}
	return out
}

func isAllZeroBlock(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

func writeFullFD(fd int, data []byte) error {
	for len(data) > 0 {
		n, err := unix.Write(fd, data)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func writeTarFileContentSparse(fd int, r io.Reader, logicalSize int64, buf []byte) error {
	if logicalSize <= 0 {
		return nil
	}
	var pendingSeek int64
	var totalProcessed int64
	for totalProcessed < logicalSize {
		want := min(int64(len(buf)), logicalSize-totalProcessed)
		n, readErr := io.ReadFull(r, buf[:want])
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return readErr
		}
		if n == 0 {
			if totalProcessed < logicalSize {
				return io.ErrUnexpectedEOF
			}
			break
		}
		chunk := buf[:n]
		totalProcessed += int64(n)

		writeStart := -1
		flushWrite := func(end int) error {
			if writeStart < 0 {
				return nil
			}
			if pendingSeek > 0 {
				if _, sErr := unix.Seek(fd, pendingSeek, io.SeekCurrent); sErr != nil {
					return sErr
				}
				pendingSeek = 0
			}
			if wErr := writeFullFD(fd, chunk[writeStart:end]); wErr != nil {
				return wErr
			}
			writeStart = -1
			return nil
		}

		offset := 0
		for offset+sparseZeroHoleChunkBytes <= len(chunk) {
			block := chunk[offset : offset+sparseZeroHoleChunkBytes]
			if isAllZeroBlock(block) {
				if err := flushWrite(offset); err != nil {
					return err
				}
				pendingSeek += sparseZeroHoleChunkBytes
			} else if writeStart < 0 {
				writeStart = offset
			}
			offset += sparseZeroHoleChunkBytes
		}
		if offset < len(chunk) {
			tail := chunk[offset:]
			if totalProcessed == logicalSize && pendingSeek > 0 && writeStart < 0 && isAllZeroBlock(tail) {
				pendingSeek += int64(len(tail))
			} else if writeStart < 0 {
				writeStart = offset
			}
		}
		if err := flushWrite(len(chunk)); err != nil {
			return err
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			if totalProcessed < logicalSize {
				return io.ErrUnexpectedEOF
			}
			break
		}
	}
	if pendingSeek > 0 {
		if err := unix.Ftruncate(fd, logicalSize); err != nil {
			return err
		}
	}
	return nil
}

func applyFDChown(fd, uid, gid int) error {
	err := unix.Fchown(fd, uid, gid)
	if err != nil && os.Geteuid() != 0 && (errors.Is(err, unix.EPERM) || errors.Is(err, unix.EINVAL)) {
		return nil
	}
	return err
}

func applyAtChownNoFollow(dfd int, base string, uid, gid int) error {
	err := unix.Fchownat(dfd, base, uid, gid, unix.AT_SYMLINK_NOFOLLOW)
	if err != nil && os.Geteuid() != 0 && (errors.Is(err, unix.EPERM) || errors.Is(err, unix.EINVAL)) {
		return nil
	}
	return err
}

func applyFDXattrs(fd int, xattrs map[string][]byte) error {
	for attr, val := range xattrs {
		if err := unix.Fsetxattr(fd, attr, val, 0); err != nil {
			if attr == "security.capability" && os.Geteuid() != 0 && errors.Is(err, unix.EPERM) {
				continue
			}
			return fmt.Errorf("set xattr %s: %w", attr, err)
		}
	}
	return nil
}

func timeToTimespecOrOmit(t, fallback time.Time) unix.Timespec {
	chosen := t
	if chosen.IsZero() {
		chosen = fallback
	}
	if chosen.IsZero() {
		return unix.Timespec{Nsec: unix.UTIME_OMIT}
	}
	return unix.NsecToTimespec(chosen.UnixNano())
}

func applyAtTimes(dfd int, base string, atime, mtime time.Time) {
	if atime.IsZero() && mtime.IsZero() {
		return
	}
	ts := []unix.Timespec{
		timeToTimespecOrOmit(atime, mtime),
		timeToTimespecOrOmit(mtime, atime),
	}
	_ = unix.UtimesNanoAt(dfd, base, ts, unix.AT_SYMLINK_NOFOLLOW)
}

var openDirInRootCallCount atomic.Int64

func openDirInRootFD(rootFD int, rel string) (*os.File, error) {
	openDirInRootCallCount.Add(1)
	target := rel
	if target == "" {
		target = "."
	}
	fd, err := unix.Openat2(rootFD, target, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), target), nil
}

func isDirFDMountRootInRuntime(parentFD, dirFD int) (bool, error) {
	var stxDir unix.Statx_t
	if err := unix.Statx(
		dirFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&stxDir,
	); err != nil {
		return false, err
	}
	if stxDir.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		return stxDir.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0, nil
	}
	var stxParent unix.Statx_t
	if err := unix.Statx(
		parentFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&stxParent,
	); err != nil {
		return false, err
	}
	if stxDir.Mask&unix.STATX_MNT_ID != 0 && stxParent.Mask&unix.STATX_MNT_ID != 0 {
		return stxDir.Mnt_id != stxParent.Mnt_id, nil
	}
	return stxDir.Dev_major != stxParent.Dev_major || stxDir.Dev_minor != stxParent.Dev_minor, nil
}

func isDirFDMountPathInParent(parentFD int, baseName string) (bool, error) {
	childFD, err := unix.Openat2(parentFD, baseName, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
			return false, nil
		}
		return false, err
	}
	defer unix.Close(childFD)
	return isDirFDMountRootInRuntime(parentFD, childFD)
}

type extractableMountSpec struct {
	hasDevIno bool
	dev       uint64
	ino       uint64
}

type mountDisposition uint8

const (
	mountDispositionRootFS mountDisposition = iota
	mountDispositionMountRoot
	mountDispositionExtractable
	mountDispositionExcluded
	mountDispositionProtected
)

func owningMountDisposition(
	rel string,
	allMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
) (disp mountDisposition, owningMount string) {
	if rel == "" || rel == "." {
		return mountDispositionRootFS, ""
	}
	if _, ok := allMounts[rel]; ok {
		return mountDispositionMountRoot, rel
	}
	if _, ok := excludedMounts[rel]; ok {
		return mountDispositionMountRoot, rel
	}
	if _, ok := extractableMounts[rel]; ok {
		return mountDispositionMountRoot, rel
	}
	bestLen := -1
	for m := range allMounts {
		if strings.HasPrefix(rel, m+"/") && len(m) > bestLen {
			bestLen = len(m)
			owningMount = m
		}
	}
	for m := range excludedMounts {
		if strings.HasPrefix(rel, m+"/") && len(m) > bestLen {
			bestLen = len(m)
			owningMount = m
		}
	}
	for m := range extractableMounts {
		if strings.HasPrefix(rel, m+"/") && len(m) > bestLen {
			bestLen = len(m)
			owningMount = m
		}
	}
	if bestLen < 0 {
		return mountDispositionRootFS, ""
	}
	if _, ok := extractableMounts[owningMount]; ok {
		return mountDispositionExtractable, owningMount
	}
	if _, ok := excludedMounts[owningMount]; ok {
		return mountDispositionExcluded, owningMount
	}
	return mountDispositionProtected, owningMount
}

func isWritableRestoreDisposition(
	rel string,
	allMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
) bool {
	disp, _ := owningMountDisposition(rel, allMounts, excludedMounts, extractableMounts)
	return disp == mountDispositionRootFS || disp == mountDispositionExtractable
}

func specsFromMountSet(mounts map[string]struct{}) map[string]extractableMountSpec {
	if len(mounts) == 0 {
		return nil
	}
	out := make(map[string]extractableMountSpec, len(mounts))
	for m := range mounts {
		out[m] = extractableMountSpec{}
	}
	return out
}

func buildExtractableMounts(protectedMounts, excludedMounts map[string]struct{}) map[string]struct{} {
	_ = protectedMounts
	_ = excludedMounts
	return nil
}

func resolveExtractableMountPrefix(rel string, extractableMounts map[string]extractableMountSpec) (mountRel string, spec extractableMountSpec, subRel string, ok bool) {
	if len(extractableMounts) == 0 || rel == "" || rel == "." {
		return "", extractableMountSpec{}, "", false
	}
	bestLen := -1
	for m, sp := range extractableMounts {
		if rel == m || strings.HasPrefix(rel, m+"/") {
			if len(m) > bestLen {
				bestLen = len(m)
				mountRel = m
				spec = sp
			}
		}
	}
	if bestLen < 0 {
		return "", extractableMountSpec{}, "", false
	}
	if rel == mountRel {
		return mountRel, spec, "", true
	}
	return mountRel, spec, strings.TrimPrefix(rel, mountRel+"/"), true
}

func isStrictDescendantOfMount(rel string, mounts map[string]struct{}) bool {
	if len(mounts) == 0 || rel == "" || rel == "." {
		return false
	}
	parts := strings.Split(rel, "/")
	for i := 1; i < len(parts); i++ {
		if _, ok := mounts[strings.Join(parts[:i], "/")]; ok {
			return true
		}
	}
	return false
}

func walkParentDirInRootWithMounts(rootFD int, parentRel string) (*os.File, []string, error) {
	dupRoot, err := unix.Openat2(rootFD, ".", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, nil, err
	}
	if parentRel == "" || parentRel == "." {
		return os.NewFile(uintptr(dupRoot), "."), nil, nil
	}

	dirFDs := []int{dupRoot}
	crossed := []bool{false}
	var resolved []string
	closeAll := func() {
		for _, fd := range dirFDs {
			_ = unix.Close(fd)
		}
		dirFDs = nil
	}

	queue := strings.Split(parentRel, "/")
	const maxSymlinkHops = 40
	hops := 0
	for len(queue) > 0 {
		seg := queue[0]
		queue = queue[1:]
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			if crossed[len(crossed)-1] {
				closeAll()
				return nil, nil, unix.EXDEV
			}
			if len(resolved) > 0 {
				_ = unix.Close(dirFDs[len(dirFDs)-1])
				dirFDs = dirFDs[:len(dirFDs)-1]
				crossed = crossed[:len(crossed)-1]
				resolved = resolved[:len(resolved)-1]
			}
			continue
		}
		curFD := dirFDs[len(dirFDs)-1]
		inCrossed := crossed[len(crossed)-1]
		var st unix.Stat_t
		if stErr := unix.Fstatat(curFD, seg, &st, unix.AT_SYMLINK_NOFOLLOW); stErr != nil {
			closeAll()
			return nil, nil, stErr
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFLNK:
			if inCrossed {
				closeAll()
				return nil, nil, unix.ELOOP
			}
			hops++
			if hops > maxSymlinkHops {
				closeAll()
				return nil, nil, unix.ELOOP
			}
			buf := make([]byte, 4096)
			n, rlErr := unix.Readlinkat(curFD, seg, buf)
			if rlErr != nil || n <= 0 {
				closeAll()
				if rlErr != nil {
					return nil, nil, rlErr
				}
				return nil, nil, unix.EINVAL
			}
			target := filepath.ToSlash(string(buf[:n]))
			if strings.HasPrefix(target, "/") {
				for i := 1; i < len(dirFDs); i++ {
					_ = unix.Close(dirFDs[i])
				}
				dirFDs = dirFDs[:1]
				crossed = crossed[:1]
				resolved = resolved[:0]
				target = strings.TrimLeft(target, "/")
			}
			if target != "" {
				queue = append(strings.Split(target, "/"), queue...)
			}
		case unix.S_IFDIR:
			childFD, cErr := unix.Openat2(curFD, seg, &unix.OpenHow{
				Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
				Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
			})
			if cErr != nil {
				closeAll()
				return nil, nil, cErr
			}
			isMntRoot, mrErr := isDirFDMountRootInRuntime(curFD, childFD)
			if mrErr != nil {
				_ = unix.Close(childFD)
				closeAll()
				return nil, nil, mrErr
			}
			dirFDs = append(dirFDs, childFD)
			crossed = append(crossed, inCrossed || isMntRoot)
			resolved = append(resolved, seg)
		default:
			closeAll()
			return nil, nil, unix.ENOTDIR
		}
	}

	lastIdx := len(dirFDs) - 1
	for i := 0; i < lastIdx; i++ {
		_ = unix.Close(dirFDs[i])
	}
	name := "."
	if len(resolved) > 0 {
		name = strings.Join(resolved, "/")
	}
	return os.NewFile(uintptr(dirFDs[lastIdx]), name), resolved, nil
}

func isBuiltinHardBlockedMountRel(rel string) bool {
	for _, p := range builtinContainerMounts {
		if bRel, ok := normalizeMountRelPath(p); ok {
			if rel == bRel || strings.HasPrefix(rel, bRel+"/") {
				return true
			}
		}
	}
	return false
}

func openPinnedExtractableMountFD(
	rootFD int,
	mountRel string,
	spec extractableMountSpec,
	pinnedMounts *confinedDirFDCache,
) (*os.File, error) {
	if cached, ok := pinnedMounts.get(mountRel); ok {
		return cached, nil
	}
	if isBuiltinHardBlockedMountRel(mountRel) {
		return nil, unix.EXDEV
	}
	parentRel := "."
	baseName := mountRel
	if idx := strings.LastIndexByte(mountRel, '/'); idx >= 0 {
		parentRel = mountRel[:idx]
		baseName = mountRel[idx+1:]
	}
	parentFile, resolvedParent, pErr := walkParentDirInRootWithMounts(rootFD, parentRel)
	if pErr != nil {
		return nil, pErr
	}
	resolvedMountRel := baseName
	if len(resolvedParent) > 0 {
		resolvedMountRel = strings.Join(resolvedParent, "/") + "/" + baseName
	}
	if isBuiltinHardBlockedMountRel(resolvedMountRel) {
		_ = parentFile.Close()
		return nil, unix.EXDEV
	}
	parentFD := int(parentFile.Fd())
	mfd, err := unix.Openat2(parentFD, baseName, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		_ = parentFile.Close()
		return nil, err
	}
	isRoot, mrErr := isDirFDMountRootInRuntime(parentFD, mfd)
	_ = parentFile.Close()
	if mrErr != nil {
		_ = unix.Close(mfd)
		return nil, mrErr
	}
	if !isRoot {
		_ = unix.Close(mfd)
		return nil, unix.EXDEV
	}
	if spec.hasDevIno {
		var st unix.Stat_t
		if stErr := unix.Fstat(mfd, &st); stErr != nil {
			_ = unix.Close(mfd)
			return nil, stErr
		}
		if uint64(st.Dev) != spec.dev || st.Ino != spec.ino {
			_ = unix.Close(mfd)
			return nil, fmt.Errorf(
				"emptyDir mount %s (dev=%d, ino=%d) does not match host-verified emptyDir (%d, %d): %w",
				mountRel, uint64(st.Dev), st.Ino, spec.dev, spec.ino, unix.EXDEV,
			)
		}
	}
	pinnedFile := os.NewFile(uintptr(mfd), mountRel)
	if pinnedMounts != nil {
		pinnedMounts.put(mountRel, pinnedFile)
	}
	return pinnedFile, nil
}

// openDirInRootWithMounts enforces RESOLVE_IN_ROOT|RESOLVE_NO_MAGICLINKS|RESOLVE_NO_XDEV
// inside container rootfs (allowing container-rootfs symlinks such as /var/run -> /run),
// while allowing intentional entry into verified Pod-local emptyDir mountpoints
// (including nested emptyDirs beneath PVC mounts, where mountpoint entries and
// crossed non-rootfs mounts use O_NOFOLLOW / RESOLVE_NO_SYMLINKS), verifying STATX_MNT_ID
// and host (st_dev, st_ino) on the mountpoint FD, and confining all inner paths with
// RESOLVE_BENEATH|RESOLVE_NO_SYMLINKS|RESOLVE_NO_MAGICLINKS|RESOLVE_NO_XDEV.
func openDirInRootWithMounts(
	rootFD int,
	rel string,
	allMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	pinnedMounts *confinedDirFDCache,
) (*os.File, error) {
	disp, owningMount := owningMountDisposition(rel, allMounts, excludedMounts, extractableMounts)
	switch disp {
	case mountDispositionProtected, mountDispositionExcluded:
		return nil, fmt.Errorf("refusing cross-mount traversal into %s (%s): %w", owningMount, rel, unix.EXDEV)
	case mountDispositionMountRoot:
		if _, ok := extractableMounts[rel]; !ok {
			return nil, fmt.Errorf("refusing cross-mount traversal onto mountpoint %s: %w", rel, unix.EXDEV)
		}
	}
	if mountRel, spec, subRel, ok := resolveExtractableMountPrefix(rel, extractableMounts); ok {
		pinnedFile, mErr := openPinnedExtractableMountFD(rootFD, mountRel, spec, pinnedMounts)
		if mErr != nil {
			return nil, mErr
		}
		mfd := int(pinnedFile.Fd())
		if subRel == "" {
			if pinnedMounts != nil {
				dupFD, dupErr := unix.Openat2(mfd, ".", &unix.OpenHow{
					Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
					Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
				})
				if dupErr != nil {
					return nil, dupErr
				}
				openDirInRootCallCount.Add(1)
				return os.NewFile(uintptr(dupFD), mountRel), nil
			}
			openDirInRootCallCount.Add(1)
			return pinnedFile, nil
		}
		subFile, subErr := openDirInRootFD(mfd, subRel)
		if pinnedMounts == nil {
			_ = pinnedFile.Close()
		}
		if subErr != nil {
			return nil, subErr
		}
		return subFile, nil
	}
	return openDirInRootFD(rootFD, rel)
}

type confinedDirFDCache struct {
	entries map[string]*os.File
	order   []string
}

func newConfinedDirFDCache() *confinedDirFDCache {
	return &confinedDirFDCache{
		entries: make(map[string]*os.File, maxConfinedDirCacheEntries),
		order:   make([]string, 0, maxConfinedDirCacheEntries),
	}
}

func (c *confinedDirFDCache) get(rel string) (*os.File, bool) {
	if c == nil {
		return nil, false
	}
	f, ok := c.entries[rel]
	return f, ok
}

func (c *confinedDirFDCache) put(rel string, f *os.File) {
	if c == nil || f == nil {
		return
	}
	if existing, ok := c.entries[rel]; ok {
		if existing != f {
			_ = existing.Close()
		}
		c.entries[rel] = f
		return
	}
	if len(c.order) >= maxConfinedDirCacheEntries {
		oldest := c.order[0]
		c.order = c.order[1:]
		if oldFile, ok := c.entries[oldest]; ok {
			_ = oldFile.Close()
			delete(c.entries, oldest)
		}
	}
	c.entries[rel] = f
	c.order = append(c.order, rel)
}

func (c *confinedDirFDCache) invalidateSubtree(rel string) {
	if c == nil || len(c.entries) == 0 || rel == "" || rel == "." {
		return
	}
	prefix := rel + "/"
	kept := c.order[:0]
	for _, k := range c.order {
		if k == rel || strings.HasPrefix(k, prefix) {
			if f, ok := c.entries[k]; ok {
				_ = f.Close()
				delete(c.entries, k)
			}
			continue
		}
		kept = append(kept, k)
	}
	c.order = kept
}

func (c *confinedDirFDCache) closeAll() {
	if c == nil {
		return
	}
	for k, f := range c.entries {
		_ = f.Close()
		delete(c.entries, k)
	}
	c.order = nil
}

func unlockDirFDForNonRoot(
	fd int,
	rel string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	tempUnlocked map[string]uint32,
) {
	if os.Geteuid() == 0 || rel == "" || rel == "." || !isWritableRestoreDisposition(rel, protectedMounts, excludedMounts, extractableMounts) {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return
	}
	origRaw := st.Mode & 0o7777
	if origRaw&0o700 == 0o700 {
		return
	}
	if unix.Fchmod(fd, origRaw|0o700) == nil {
		if _, recorded := tempUnlocked[rel]; !recorded {
			tempUnlocked[rel] = origRaw
		}
	}
}

func ensureParentDirInRoot(
	rootFD int,
	rel string,
	dirCache *confinedDirFDCache,
	pinnedMounts *confinedDirFDCache,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	mountAncestors map[string]struct{},
	tempUnlocked map[string]uint32,
	log logr.Logger,
) (*os.File, string, error) {
	idx := strings.LastIndexByte(rel, '/')
	if idx < 0 {
		if cached, ok := dirCache.get("."); ok {
			return cached, rel, nil
		}
		dirFile, err := openDirInRootWithMounts(rootFD, ".", protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
		if err != nil {
			return nil, "", err
		}
		dirCache.put(".", dirFile)
		return dirFile, rel, nil
	}
	parentRel := rel[:idx]
	baseName := rel[idx+1:]

	if cached, ok := dirCache.get(parentRel); ok {
		return cached, baseName, nil
	}

	// Fast path: single openat2 lookup confined to rootfs or verified writable emptyDir mount.
	if dirFile, err := openDirInRootWithMounts(rootFD, parentRel, protectedMounts, excludedMounts, extractableMounts, pinnedMounts); err == nil {
		unlockDirFDForNonRoot(int(dirFile.Fd()), parentRel, protectedMounts, excludedMounts, extractableMounts, tempUnlocked)
		dirCache.put(parentRel, dirFile)
		return dirFile, baseName, nil
	} else if errors.Is(err, unix.EXDEV) {
		return nil, "", fmt.Errorf("refusing cross-mount traversal at %s: %w", parentRel, err)
	}

	startIdx := 0
	if mountRel, _, _, ok := resolveExtractableMountPrefix(parentRel, extractableMounts); ok {
		if _, ok := dirCache.get(mountRel); !ok {
			mFile, mErr := openDirInRootWithMounts(rootFD, mountRel, protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
			if mErr != nil {
				return nil, "", mErr
			}
			dirCache.put(mountRel, mFile)
		}
		startIdx = strings.Count(mountRel, "/") + 1
	}

	parts := strings.Split(parentRel, "/")
	for i := startIdx; i < len(parts); i++ {
		prefix := strings.Join(parts[:i+1], "/")
		if _, ok := dirCache.get(prefix); ok {
			continue
		}
		if df, err := openDirInRootWithMounts(rootFD, prefix, protectedMounts, excludedMounts, extractableMounts, pinnedMounts); err == nil {
			unlockDirFDForNonRoot(int(df.Fd()), prefix, protectedMounts, excludedMounts, extractableMounts, tempUnlocked)
			dirCache.put(prefix, df)
			continue
		} else if errors.Is(err, unix.EXDEV) {
			return nil, "", fmt.Errorf("refusing cross-mount traversal at %s: %w", prefix, err)
		}

		parentPrefix := "."
		if i > 0 {
			parentPrefix = strings.Join(parts[:i], "/")
		}
		pFile, pCached := dirCache.get(parentPrefix)
		if !pCached {
			var pErr error
			pFile, pErr = openDirInRootWithMounts(rootFD, parentPrefix, protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
			if pErr != nil {
				return nil, "", pErr
			}
			dirCache.put(parentPrefix, pFile)
		}
		pfd := int(pFile.Fd())
		seg := parts[i]

		var st unix.Stat_t
		if fstatErr := unix.Fstatat(pfd, seg, &st, unix.AT_SYMLINK_NOFOLLOW); fstatErr == nil {
			if st.Mode&unix.S_IFMT == unix.S_IFDIR {
				unlockDirFDForNonRootInParent(pfd, seg, prefix, st.Mode, protectedMounts, excludedMounts, extractableMounts, tempUnlocked)
				continue
			}
			if !isWritableRestoreDisposition(prefix, protectedMounts, excludedMounts, extractableMounts) {
				continue
			}
			if _, isAnc := mountAncestors[prefix]; isAnc {
				continue
			}
			dirCache.invalidateSubtree(prefix)
			if uErr := unix.Unlinkat(pfd, seg, 0); uErr != nil && !errors.Is(uErr, unix.ENOENT) {
				return nil, "", uErr
			}
		}
		if mkErr := unix.Mkdirat(pfd, seg, 0o755); mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
			log.V(1).Info("Failed to create parent directory inside root", "path", prefix, "error", mkErr)
			return nil, "", mkErr
		}
	}

	dirFile, err := openDirInRootWithMounts(rootFD, parentRel, protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
	if err != nil {
		return nil, "", err
	}
	unlockDirFDForNonRoot(int(dirFile.Fd()), parentRel, protectedMounts, excludedMounts, extractableMounts, tempUnlocked)
	dirCache.put(parentRel, dirFile)
	return dirFile, baseName, nil
}

func unlockDirFDForNonRootInParent(
	pfd int,
	seg string,
	prefix string,
	mode uint32,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	tempUnlocked map[string]uint32,
) {
	if os.Geteuid() != 0 && isWritableRestoreDisposition(prefix, protectedMounts, excludedMounts, extractableMounts) {
		origRaw := mode & 0o7777
		if origRaw&0o700 == 0o700 {
			return
		}
		if unix.Fchmodat(pfd, seg, origRaw|0o700, 0) == nil {
			if _, recorded := tempUnlocked[prefix]; !recorded {
				tempUnlocked[prefix] = origRaw
			}
		}
	}
}

func openExistingParentInRoot(
	rootFD int,
	rel string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	pinnedMounts *confinedDirFDCache,
) (*os.File, string, error) {
	idx := strings.LastIndexByte(rel, '/')
	if idx < 0 {
		df, err := openDirInRootWithMounts(rootFD, ".", protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
		if err != nil {
			return nil, "", err
		}
		return df, rel, nil
	}
	df, err := openDirInRootWithMounts(rootFD, rel[:idx], protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
	if err != nil {
		return nil, "", err
	}
	return df, rel[idx+1:], nil
}

func clearNonDirDestinationForExtract(
	rel string,
	dfd int,
	baseName string,
	hasExisting bool,
	existingFmt uint32,
	dirCache *confinedDirFDCache,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	mountAncestors map[string]struct{},
	log logr.Logger,
) (skip bool, err error) {
	if !hasExisting {
		return false, nil
	}
	if existingFmt == unix.S_IFDIR {
		if !isWritableRestoreDisposition(rel, protectedMounts, excludedMounts, extractableMounts) {
			return true, nil
		}
		if _, isAnc := mountAncestors[rel]; isAnc {
			return true, nil
		}
		isMountRoot, mrErr := isDirFDMountPathInParent(dfd, baseName)
		if mrErr != nil {
			return false, mrErr
		}
		if isMountRoot {
			return true, nil
		}
		dirCache.invalidateSubtree(rel)
		if _, rmErr := removeChildPathConfinedFDWithMounts(dfd, baseName, rel, protectedMounts, excludedMounts, extractableMounts, mountAncestors, log); rmErr != nil {
			return false, rmErr
		}
		return false, nil
	}
	dirCache.invalidateSubtree(rel)
	if rmErr := unix.Unlinkat(dfd, baseName, 0); rmErr != nil && !errors.Is(rmErr, unix.ENOENT) {
		return false, rmErr
	}
	return false, nil
}

func extractRootfsTarConfined(
	in io.Reader,
	targetRoot string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	log logr.Logger,
) error {
	return extractRootfsTarConfinedWithExtractable(in, targetRoot, protectedMounts, excludedMounts, buildExtractableMounts(protectedMounts, excludedMounts), log)
}

func extractRootfsTarConfinedWithExtractable(
	in io.Reader,
	targetRoot string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]struct{},
	log logr.Logger,
) error {
	return extractRootfsTarConfinedWithExtractableSpecs(in, targetRoot, protectedMounts, excludedMounts, specsFromMountSet(extractableMounts), log)
}

func extractRootfsTarConfinedWithExtractableSpecs(
	in io.Reader,
	targetRoot string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	log logr.Logger,
) error {
	if _, ok := in.(*bufio.Reader); !ok {
		in = bufio.NewReaderSize(in, tarReaderBufferBytes)
	}
	root, err := os.OpenRoot(targetRoot)
	if err != nil {
		return fmt.Errorf("open target root %s: %w", targetRoot, err)
	}
	defer root.Close()
	rootDirFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open target root directory %s: %w", targetRoot, err)
	}
	defer rootDirFile.Close()
	rootFD := int(rootDirFile.Fd())

	dirCache := newConfinedDirFDCache()
	defer dirCache.closeAll()
	pinnedMounts := newConfinedDirFDCache()
	defer pinnedMounts.closeAll()

	allMounts := make(map[string]struct{}, len(protectedMounts)+len(excludedMounts)+len(extractableMounts))
	for m := range protectedMounts {
		allMounts[m] = struct{}{}
	}
	for m := range excludedMounts {
		allMounts[m] = struct{}{}
	}
	for m := range extractableMounts {
		allMounts[m] = struct{}{}
	}

	mountAncestors := buildMountAncestors(allMounts)
	dirIndex := make(map[string]int)
	var dirs []archivedDirMetadata
	tempUnlocked := make(map[string]uint32)
	archiveCreatedSymlinks := make(map[string]struct{})
	copyBuf := make([]byte, tarExtractBufferBytes)
	isNonRoot := os.Geteuid() != 0

	tr := tar.NewReader(in)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		switch hdr.Typeflag {
		case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			continue
		}

		rel, isRoot, relErr := cleanTarMemberRelPath(hdr.Name)
		if relErr != nil {
			return relErr
		}
		if hdr.Typeflag == tar.TypeBlock {
			return fmt.Errorf("refusing block device node %s (%d:%d) in rootfs tar", rel, hdr.Devmajor, hdr.Devminor)
		}
		if hdr.Typeflag == tar.TypeChar {
			if hdr.Devmajor == 0 && hdr.Devminor == 0 {
				continue
			}
			return fmt.Errorf("refusing non-whiteout character device node %s (%d:%d) in rootfs tar", rel, hdr.Devmajor, hdr.Devminor)
		}
		if isRoot {
			continue
		}
		disp, owningMount := owningMountDisposition(rel, allMounts, excludedMounts, extractableMounts)
		switch disp {
		case mountDispositionExcluded:
			continue
		case mountDispositionProtected:
			return fmt.Errorf("refusing cross-mount write to %s under %s: %w", rel, owningMount, unix.EXDEV)
		case mountDispositionMountRoot:
			if spec, isExtr := extractableMounts[rel]; isExtr {
				if _, mErr := openPinnedExtractableMountFD(rootFD, rel, spec, pinnedMounts); mErr != nil {
					return fmt.Errorf("verify emptyDir mountpoint %s: %w", rel, mErr)
				}
				if hdr.Typeflag != tar.TypeDir {
					return fmt.Errorf("refusing non-directory tar entry replacing emptyDir mountpoint %s: %w", rel, unix.EXDEV)
				}
				continue
			}
			if _, isExcl := excludedMounts[rel]; isExcl {
				continue
			}
			if hdr.Typeflag == tar.TypeDir {
				continue
			}
			return fmt.Errorf("refusing tar entry replacing active mountpoint %s: %w", rel, unix.EXDEV)
		}
		if disp != mountDispositionExtractable && isStrictDescendantOfMount(rel, archiveCreatedSymlinks) {
			return fmt.Errorf("refusing tar entry %s beneath archive-created symlink: %w", rel, unix.EXDEV)
		}

		parentFile, baseName, parentErr := ensureParentDirInRoot(rootFD, rel, dirCache, pinnedMounts, allMounts, excludedMounts, extractableMounts, mountAncestors, tempUnlocked, log)
		if parentErr != nil {
			return parentErr
		}
		dfd := int(parentFile.Fd())

		var existingSt unix.Stat_t
		hasExisting := unix.Fstatat(dfd, baseName, &existingSt, unix.AT_SYMLINK_NOFOLLOW) == nil
		existingFmt := existingSt.Mode & unix.S_IFMT

		archiveMode := hdr.FileInfo().Mode()
		if hasExisting &&
			(hdr.Typeflag == tar.TypeFifo || (archiveMode&(fs.ModeNamedPipe|fs.ModeSocket)) != 0) &&
			(existingFmt == unix.S_IFIFO || existingFmt == unix.S_IFSOCK) {
			// Preserve live FIFOs/sockets already initialized by sidecar containers
			// in the replacement Pod (e.g., logging or metrics sidecars tailing shared
			// named pipes) instead of unlinking their active inode during extraction.
			excludedMounts[rel] = struct{}{}
			allMounts[rel] = struct{}{}
			continue
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			meta := archivedDirMetadata{
				rel:     rel,
				rawMode: uint32(hdr.Mode) & 0o1777,
				uid:     hdr.Uid,
				gid:     hdr.Gid,
				xattrs:  extractAllowedPAXXattrs(hdr.PAXRecords),
				atime:   hdr.AccessTime,
				mtime:   hdr.ModTime,
			}
			if idx, exists := dirIndex[rel]; exists {
				dirs[idx] = meta
			} else {
				dirIndex[rel] = len(dirs)
				dirs = append(dirs, meta)
			}
			if hasExisting {
				if existingFmt != unix.S_IFDIR {
					if isWritableRestoreDisposition(rel, allMounts, excludedMounts, extractableMounts) {
						dirCache.invalidateSubtree(rel)
						if uErr := unix.Unlinkat(dfd, baseName, 0); uErr != nil && !errors.Is(uErr, unix.ENOENT) {
							return uErr
						}
						delete(archiveCreatedSymlinks, rel)
						if mErr := unix.Mkdirat(dfd, baseName, 0o755); mErr != nil && !errors.Is(mErr, unix.EEXIST) {
							return mErr
						}
					}
				} else if isNonRoot && existingSt.Mode&0o700 != 0o700 && isWritableRestoreDisposition(rel, allMounts, excludedMounts, extractableMounts) {
					if isMountRoot, mrErr := isDirFDMountPathInParent(dfd, baseName); mrErr == nil && !isMountRoot {
						_ = unix.Fchmodat(dfd, baseName, (existingSt.Mode&0o7777)|0o700, 0)
					}
				}
			} else {
				if mErr := unix.Mkdirat(dfd, baseName, 0o755); mErr != nil && !errors.Is(mErr, unix.EEXIST) {
					return mErr
				}
			}

		case tar.TypeReg, tar.TypeRegA, tar.TypeGNUSparse:
			skip, clrErr := clearNonDirDestinationForExtract(rel, dfd, baseName, hasExisting, existingFmt, dirCache, allMounts, excludedMounts, extractableMounts, mountAncestors, log)
			if clrErr != nil {
				return clrErr
			}
			if skip {
				continue
			}
			delete(archiveCreatedSymlinks, rel)
			fd, oErr := unix.Openat(dfd, baseName, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
			if oErr != nil {
				return fmt.Errorf("create %s: %w", rel, oErr)
			}
			if wErr := writeTarFileContentSparse(fd, tr, hdr.Size, copyBuf); wErr != nil {
				_ = unix.Close(fd)
				return fmt.Errorf("write %s: %w", rel, wErr)
			}
			if cErr := applyFDChown(fd, hdr.Uid, hdr.Gid); cErr != nil {
				_ = unix.Close(fd)
				return fmt.Errorf("chown %s: %w", rel, cErr)
			}
			if xErr := applyFDXattrs(fd, extractAllowedPAXXattrs(hdr.PAXRecords)); xErr != nil {
				_ = unix.Close(fd)
				return fmt.Errorf("%s: %w", rel, xErr)
			}
			if mErr := unix.Fchmod(fd, uint32(hdr.Mode)&0o0777); mErr != nil {
				_ = unix.Close(fd)
				return fmt.Errorf("chmod %s: %w", rel, mErr)
			}
			if closeErr := unix.Close(fd); closeErr != nil {
				return fmt.Errorf("close %s: %w", rel, closeErr)
			}
			applyAtTimes(dfd, baseName, hdr.AccessTime, hdr.ModTime)

		case tar.TypeSymlink:
			skip, clrErr := clearNonDirDestinationForExtract(rel, dfd, baseName, hasExisting, existingFmt, dirCache, allMounts, excludedMounts, extractableMounts, mountAncestors, log)
			if clrErr != nil {
				return clrErr
			}
			if skip {
				continue
			}
			if sErr := unix.Symlinkat(hdr.Linkname, dfd, baseName); sErr != nil {
				return fmt.Errorf("symlink %s -> %s: %w", rel, hdr.Linkname, sErr)
			}
			archiveCreatedSymlinks[rel] = struct{}{}
			if cErr := applyAtChownNoFollow(dfd, baseName, hdr.Uid, hdr.Gid); cErr != nil {
				return fmt.Errorf("lchown %s: %w", rel, cErr)
			}
			applyAtTimes(dfd, baseName, hdr.AccessTime, hdr.ModTime)

		case tar.TypeLink:
			linkRel, linkIsRoot, linkErr := cleanTarMemberRelPath(hdr.Linkname)
			if linkErr != nil || linkIsRoot {
				return fmt.Errorf("invalid hardlink target %q for %s", hdr.Linkname, rel)
			}
			srcParent, srcBase, srcOpenErr := openExistingParentInRoot(rootFD, linkRel, allMounts, excludedMounts, extractableMounts, pinnedMounts)
			if srcOpenErr != nil {
				return fmt.Errorf("open hardlink target parent for %s -> %s: %w", rel, linkRel, srcOpenErr)
			}
			srcDfd := int(srcParent.Fd())
			var srcSt unix.Stat_t
			if stErr := unix.Fstatat(srcDfd, srcBase, &srcSt, unix.AT_SYMLINK_NOFOLLOW); stErr != nil {
				_ = srcParent.Close()
				return fmt.Errorf("stat hardlink target %s for %s: %w", linkRel, rel, stErr)
			}
			if hasExisting && existingSt.Dev == srcSt.Dev && existingSt.Ino == srcSt.Ino {
				_ = srcParent.Close()
				continue
			}
			skip, clrErr := clearNonDirDestinationForExtract(rel, dfd, baseName, hasExisting, existingFmt, dirCache, allMounts, excludedMounts, extractableMounts, mountAncestors, log)
			if clrErr != nil {
				_ = srcParent.Close()
				return clrErr
			}
			if !skip {
				delete(archiveCreatedSymlinks, rel)
				if lErr := unix.Linkat(srcDfd, srcBase, dfd, baseName, 0); lErr != nil {
					_ = srcParent.Close()
					return fmt.Errorf("hardlink %s -> %s: %w", rel, linkRel, lErr)
				}
			}
			_ = srcParent.Close()

		case tar.TypeFifo:
			skip, clrErr := clearNonDirDestinationForExtract(rel, dfd, baseName, hasExisting, existingFmt, dirCache, allMounts, excludedMounts, extractableMounts, mountAncestors, log)
			if clrErr != nil {
				return clrErr
			}
			if !skip {
				delete(archiveCreatedSymlinks, rel)
				if fErr := unix.Mkfifoat(dfd, baseName, 0o600); fErr != nil {
					return fmt.Errorf("mkfifo %s: %w", rel, fErr)
				}
				if cErr := applyAtChownNoFollow(dfd, baseName, hdr.Uid, hdr.Gid); cErr != nil {
					return fmt.Errorf("chown fifo %s: %w", rel, cErr)
				}
				if mErr := unix.Fchmodat(dfd, baseName, uint32(hdr.Mode)&0o0777, 0); mErr != nil {
					return fmt.Errorf("chmod fifo %s: %w", rel, mErr)
				}
				applyAtTimes(dfd, baseName, hdr.AccessTime, hdr.ModTime)
			}

		case tar.TypeChar:
			if hdr.Devmajor == 0 && hdr.Devminor == 0 {
				continue
			}
			return fmt.Errorf("refusing non-whiteout character device node %s (%d:%d) in rootfs tar", rel, hdr.Devmajor, hdr.Devminor)

		case tar.TypeBlock:
			return fmt.Errorf("refusing block device node %s (%d:%d) in rootfs tar", rel, hdr.Devmajor, hdr.Devminor)

		default:
			return fmt.Errorf("unsupported tar entry type %q (%d) for %s", hdr.Typeflag, hdr.Typeflag, rel)
		}
	}

	for unlockedRel, origMode := range tempUnlocked {
		if _, inArchive := dirIndex[unlockedRel]; !inArchive {
			dirs = append(dirs, archivedDirMetadata{
				rel:     unlockedRel,
				rawMode: origMode,
				uid:     -1,
				gid:     -1,
			})
		}
	}

	return replayArchivedDirectoryMetadataInRoot(rootFD, dirs, allMounts, excludedMounts, extractableMounts, pinnedMounts, log)
}

func replayArchivedDirectoryMetadataInRoot(
	rootFD int,
	dirs []archivedDirMetadata,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	pinnedMounts *confinedDirFDCache,
	log logr.Logger,
) error {
	if len(dirs) == 0 {
		return nil
	}
	// Apply deepest directories first so tightening parent permissions (e.g. 0500)
	// does not block opening child directories under non-root execution.
	ordered := slices.Clone(dirs)
	slices.SortFunc(ordered, func(a, b archivedDirMetadata) int {
		if da, db := strings.Count(a.rel, "/"), strings.Count(b.rel, "/"); da != db {
			return db - da
		}
		return strings.Compare(a.rel, b.rel)
	})

	for _, d := range ordered {
		if !isWritableRestoreDisposition(d.rel, protectedMounts, excludedMounts, extractableMounts) {
			continue
		}
		parentFile, baseName, pErr := openExistingParentInRoot(rootFD, d.rel, protectedMounts, excludedMounts, extractableMounts, pinnedMounts)
		if pErr != nil {
			log.V(1).Info("Could not open parent directory for metadata replay", "path", d.rel, "error", pErr)
			continue
		}
		dfd := int(parentFile.Fd())
		dirFD, openErr := unix.Openat2(dfd, baseName, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
		})
		if openErr != nil {
			_ = parentFile.Close()
			log.V(1).Info("Could not open directory for metadata replay", "path", d.rel, "error", openErr)
			continue
		}
		if isRoot, mrErr := isDirFDMountRootInRuntime(dfd, dirFD); mrErr != nil || isRoot {
			_ = unix.Close(dirFD)
			_ = parentFile.Close()
			continue
		}
		if d.uid >= 0 || d.gid >= 0 {
			if chownErr := applyFDChown(dirFD, d.uid, d.gid); chownErr != nil {
				log.V(1).Info("Could not chown directory during metadata replay", "path", d.rel, "error", chownErr)
			}
		}
		if len(d.xattrs) > 0 {
			if xErr := applyFDXattrs(dirFD, d.xattrs); xErr != nil {
				log.V(1).Info("Could not set directory xattrs during metadata replay", "path", d.rel, "error", xErr)
			}
		}
		if chmodErr := unix.Fchmod(dirFD, d.rawMode); chmodErr != nil {
			log.V(1).Info("Could not chmod directory during metadata replay", "path", d.rel, "error", chmodErr)
		}
		_ = unix.Close(dirFD)
		applyAtTimes(dfd, baseName, d.atime, d.mtime)
		_ = parentFile.Close()
	}
	return nil
}

func isOverlayCharWhiteoutInfo(info fs.FileInfo) bool {
	if info == nil || info.Mode()&os.ModeCharDevice == 0 {
		return false
	}
	sys, ok := info.Sys().(*syscall.Stat_t)
	if !ok || sys == nil {
		return false
	}
	rdev := uint64(sys.Rdev)
	return unix.Major(rdev) == 0 && unix.Minor(rdev) == 0
}

func hasOverlayOpaqueXattr(path string) bool {
	var buf [8]byte
	for _, attr := range []string{"trusted.overlay.opaque", "user.overlay.opaque"} {
		n, err := getxattrOverlayFunc(path, attr, buf[:])
		if err == nil && strings.TrimSpace(string(buf[:n])) == "y" {
			return true
		}
	}
	return false
}

func normalizeMountRelPath(p string) (string, bool) {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || trimmed == "/" || trimmed == "." {
		return "", false
	}
	rel := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(trimmed)), "/")
	if rel == "" || rel == "." || !filepath.IsLocal(rel) {
		return "", false
	}
	return rel, true
}

func scanOverlayWhiteouts(upperDir string, bindMountDests []string) (OverlayWhiteouts, error) {
	if strings.TrimSpace(upperDir) == "" {
		return OverlayWhiteouts{}, nil
	}
	bindRels := make(map[string]struct{}, len(bindMountDests))
	for _, dest := range bindMountDests {
		if rel, ok := normalizeMountRelPath(dest); ok {
			bindRels[rel] = struct{}{}
		}
	}

	whiteoutSet := make(map[string]struct{})
	opaqueSet := make(map[string]struct{})

	walkErr := filepath.WalkDir(upperDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		rel, relErr := filepath.Rel(upperDir, path)
		if relErr != nil {
			return relErr
		}
		rel = filepath.ToSlash(filepath.Clean(rel))
		if rel == "." || rel == "" {
			return nil
		}
		if !filepath.IsLocal(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if rel == "var/criu-work" || strings.HasPrefix(rel, "var/criu-work/") || isMountOrDescendantOfMount(rel, bindRels) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		info, lstatErr := lstatOverlayEntryFunc(path)
		if lstatErr != nil {
			if errors.Is(lstatErr, fs.ErrNotExist) {
				return nil
			}
			return lstatErr
		}
		if isOverlayCharWhiteoutInfo(info) {
			whiteoutSet[rel] = struct{}{}
			return nil
		}
		if info.IsDir() && hasOverlayOpaqueXattr(path) {
			opaqueSet[rel] = struct{}{}
		}
		return nil
	})
	if walkErr != nil {
		return OverlayWhiteouts{}, walkErr
	}

	var out OverlayWhiteouts
	if len(whiteoutSet) > 0 {
		out.Whiteouts = slices.Sorted(maps.Keys(whiteoutSet))
	}
	if len(opaqueSet) > 0 {
		out.OpaqueDirs = slices.Sorted(maps.Keys(opaqueSet))
	}
	return out, nil
}

// CaptureOverlayWhiteouts scans upperDir for Linux OverlayFS 0:0 character-device
// whiteouts and opaque directories and writes overlay-whiteouts.json in
// checkpointDir when non-empty.
func CaptureOverlayWhiteouts(upperDir, checkpointDir string) (OverlayWhiteouts, error) {
	if strings.TrimSpace(upperDir) == "" {
		return OverlayWhiteouts{}, nil
	}
	record, err := scanOverlayWhiteouts(upperDir, nil)
	if err != nil {
		return OverlayWhiteouts{}, err
	}
	if err := writeOverlayWhiteoutsFile(checkpointDir, record); err != nil {
		return OverlayWhiteouts{}, err
	}
	return record, nil
}

func writeOverlayWhiteoutsFile(checkpointDir string, record OverlayWhiteouts) error {
	outPath := filepath.Join(checkpointDir, overlayWhiteoutsFilename)
	if len(record.Whiteouts) == 0 && len(record.OpaqueDirs) == 0 {
		_ = os.Remove(outPath)
		return nil
	}
	data, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("failed to marshal overlay whiteouts: %w", err)
	}
	tmpFile, err := os.CreateTemp(checkpointDir, overlayWhiteoutsFilename+".*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temporary overlay whiteouts file: %w", err)
	}
	tmpPath := tmpFile.Name()
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to write overlay whiteouts: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to close overlay whiteouts: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to chmod overlay whiteouts: %w", err)
	}
	if err := os.Rename(tmpPath, outPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to publish overlay whiteouts: %w", err)
	}
	return nil
}

func isNonExtractableFSType(fsType string) bool {
	switch strings.ToLower(strings.TrimSpace(fsType)) {
	case "proc", "sysfs", "devtmpfs", "devpts", "cgroup", "cgroup2", "mqueue", "securityfs", "pstore":
		return true
	}
	return isDatasetFilesystem(fsType)
}

func isNonDirectoryOrReadOnlyInTarget(targetRoot, rel string) bool {
	full := filepath.Join(targetRoot, filepath.FromSlash(rel))
	info, err := os.Lstat(full)
	if err != nil {
		return false
	}
	if !info.IsDir() {
		return true
	}
	return unix.Access(full, unix.W_OK) != nil
}

// ResolveEmptyDirDestsInRoot returns dests enriched with any container-rootfs
// symlink-resolved mountpoint paths (for example resolving /var/run/scratch ->
// /run/scratch when /var/run is a symlink inside rootFS) without crossing mounts
// or escaping rootFS.
func ResolveEmptyDirDestsInRoot(rootFS string, dests []string) []string {
	if len(dests) == 0 {
		return nil
	}
	out := make([]string, 0, len(dests)*2)
	addUnique := func(p string) {
		c := filepath.Clean(strings.TrimSpace(p))
		if c != "" && c != "." && c != "/" && !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	for _, d := range dests {
		addUnique(d)
		if strings.TrimSpace(rootFS) == "" {
			continue
		}
		if rel, ok := normalizeMountRelPath(d); ok {
			if resolvedRel, rOK := resolveParentPathConfinedInRoot(rootFS, rel); rOK && resolvedRel != "" {
				addUnique("/" + resolvedRel)
			}
		}
	}
	return out
}

func resolveParentPathConfinedInRoot(targetRoot, mountRel string) (string, bool) {
	cleanRel, ok := normalizeMountRelPath(mountRel)
	if !ok {
		return "", false
	}
	idx := strings.LastIndexByte(cleanRel, '/')
	if idx < 0 {
		return cleanRel, true
	}
	parentRel := cleanRel[:idx]
	baseName := cleanRel[idx+1:]

	root, err := os.OpenRoot(targetRoot)
	if err != nil {
		return "", false
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return "", false
	}
	defer rootFile.Close()

	parentFile, resolved, wErr := walkParentDirInRootWithMounts(int(rootFile.Fd()), parentRel)
	if wErr != nil {
		return "", false
	}
	_ = parentFile.Close()
	if len(resolved) == 0 {
		return baseName, true
	}
	return strings.Join(resolved, "/") + "/" + baseName, true
}

func discoverRestoreMounts(checkpointPath, targetRoot string, extraMounts []string) (map[string]struct{}, []string) {
	allMounts, tarExcluded, _ := discoverRestoreMountsWithVerifiedEmptyDirs(checkpointPath, targetRoot, extraMounts, nil)
	return allMounts, tarExcluded
}

func discoverRestoreMountsWithExtractable(checkpointPath, targetRoot string, extraMounts []string) (map[string]struct{}, []string, map[string]struct{}) {
	allMounts, tarExcluded, specs := discoverRestoreMountsWithVerifiedEmptyDirs(checkpointPath, targetRoot, extraMounts, nil)
	set := make(map[string]struct{}, len(specs))
	for k := range specs {
		set[k] = struct{}{}
	}
	return allMounts, tarExcluded, set
}

func discoverRestoreMountsWithVerifiedEmptyDirs(
	checkpointPath, targetRoot string,
	extraMounts []string,
	verifiedEmptyDirs []types.VerifiedEmptyDirMount,
) (map[string]struct{}, []string, map[string]extractableMountSpec) {
	allMounts := make(map[string]struct{}, len(builtinContainerMounts)+len(extraMounts)+16)
	tarExcluded := make(map[string]struct{}, len(builtinContainerMounts)+len(extraMounts)+16)
	hardBlocked := make(map[string]struct{}, len(builtinContainerMounts)+len(extraMounts)+8)

	for _, p := range builtinContainerMounts {
		if rel, ok := normalizeMountRelPath(p); ok {
			allMounts[rel] = struct{}{}
			tarExcluded[rel] = struct{}{}
			hardBlocked[rel] = struct{}{}
		}
	}
	for _, p := range extraMounts {
		if rel, ok := normalizeMountRelPath(p); ok {
			allMounts[rel] = struct{}{}
			tarExcluded[rel] = struct{}{}
			hardBlocked[rel] = struct{}{}
		}
	}

	manifestEmptyDirs := make(map[string]struct{})
	var rawManifestEmptyDirRels []string
	hasManifestEmptyDirField := false
	allowLegacyEmptyDirFallback := true
	if m, err := types.ReadManifest(checkpointPath); err == nil && m != nil {
		if m.Overlay.HasEmptyDirDests {
			hasManifestEmptyDirField = true
			allowLegacyEmptyDirFallback = false
		}
		for _, p := range m.Overlay.EmptyDirDests {
			if rel, ok := normalizeMountRelPath(p); ok {
				manifestEmptyDirs[rel] = struct{}{}
				rawManifestEmptyDirRels = append(rawManifestEmptyDirRels, rel)
				if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, rel); rOK && resolvedRel != "" {
					manifestEmptyDirs[resolvedRel] = struct{}{}
				}
			}
		}
		for _, p := range m.Overlay.ExternalPaths {
			if rel, ok := normalizeMountRelPath(p); ok {
				allMounts[rel] = struct{}{}
				tarExcluded[rel] = struct{}{}
				hardBlocked[rel] = struct{}{}
			}
		}
		for _, p := range m.Overlay.BindMountDests {
			if rel, ok := normalizeMountRelPath(p); ok {
				allMounts[rel] = struct{}{}
				if isNonDirectoryOrReadOnlyInTarget(targetRoot, rel) {
					tarExcluded[rel] = struct{}{}
				}
			}
		}
		for _, p := range m.CRIUDump.ExtMnt {
			if rel, ok := normalizeMountRelPath(p); ok {
				allMounts[rel] = struct{}{}
				if isNonDirectoryOrReadOnlyInTarget(targetRoot, rel) {
					tarExcluded[rel] = struct{}{}
				}
			}
		}
	}

	extractable := make(map[string]extractableMountSpec)
	useHostVerifiedList := verifiedEmptyDirs != nil
	targetRootAbs, absErr := filepath.Abs(targetRoot)
	if absErr == nil {
		miPath := restoreMountinfoPath
		if miPath == "/proc/self/mountinfo" {
			if _, stErr := os.Stat("/proc/thread-self/mountinfo"); stErr == nil {
				miPath = "/proc/thread-self/mountinfo"
			}
		}
		if f, err := os.Open(miPath); err == nil {
			mounts, parseErr := parseMountInfo(f)
			_ = f.Close()
			if parseErr == nil {
				for _, m := range mounts {
					mp := filepath.Clean(m.MountPoint)
					var rel string
					var ok bool
					switch {
					case targetRootAbs == "/" && mp != "/":
						rel, ok = normalizeMountRelPath(mp)
					case targetRootAbs != "/" && strings.HasPrefix(mp, targetRootAbs+"/"):
						rel, ok = normalizeMountRelPath(strings.TrimPrefix(mp, targetRootAbs+"/"))
					}
					if !ok {
						continue
					}
					allMounts[rel] = struct{}{}
					if m.ReadOnly || isNonExtractableFSType(m.FSType) || isNonDirectoryOrReadOnlyInTarget(targetRoot, rel) {
						tarExcluded[rel] = struct{}{}
						continue
					}
					if isMountOrDescendantOfMount(rel, hardBlocked) {
						continue
					}
					if useHostVerifiedList {
						continue
					}
					hasKubeletEmptyDir := strings.Contains(m.Root, "kubernetes.io~empty-dir") || strings.Contains(m.Source, "kubernetes.io~empty-dir")
					_, inManifestEmptyDirs := manifestEmptyDirs[rel]
					if hasManifestEmptyDirField {
						if inManifestEmptyDirs && hasKubeletEmptyDir {
							extractable[rel] = extractableMountSpec{}
						}
					} else if len(manifestEmptyDirs) > 0 {
						if inManifestEmptyDirs && hasKubeletEmptyDir {
							extractable[rel] = extractableMountSpec{}
						}
					} else if allowLegacyEmptyDirFallback && hasKubeletEmptyDir {
						extractable[rel] = extractableMountSpec{}
					}
				}
			}
		}
	}

	if useHostVerifiedList {
		for _, vm := range verifiedEmptyDirs {
			rel, ok := normalizeMountRelPath(vm.Dest)
			if !ok || isMountOrDescendantOfMount(rel, hardBlocked) {
				continue
			}
			if hasManifestEmptyDirField {
				_, directOK := manifestEmptyDirs[rel]
				resolvedRel, resOK := resolveParentPathConfinedInRoot(targetRoot, rel)
				if !directOK && (!resOK || resolvedRel == "") {
					continue
				}
				if !directOK {
					if _, rIn := manifestEmptyDirs[resolvedRel]; !rIn {
						continue
					}
				}
			}
			spec := extractableMountSpec{
				hasDevIno: vm.Dev != 0 || vm.Ino != 0,
				dev:       vm.Dev,
				ino:       vm.Ino,
			}
			delete(tarExcluded, rel)
			allMounts[rel] = struct{}{}
			extractable[rel] = spec
			if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, rel); rOK && resolvedRel != "" && !isMountOrDescendantOfMount(resolvedRel, hardBlocked) {
				delete(tarExcluded, resolvedRel)
				allMounts[resolvedRel] = struct{}{}
				extractable[resolvedRel] = spec
			}
		}
	}

	// Propagate symlink-aliased emptyDir destinations (for example var/run/scratch -> run/scratch)
	// into allMounts and extractable ONLY when their resolved mountpoint in targetRoot is a
	// verified live emptyDir mountpoint.
	for _, rawRel := range rawManifestEmptyDirRels {
		if isMountOrDescendantOfMount(rawRel, hardBlocked) {
			continue
		}
		if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, rawRel); rOK {
			if spec, liveOK := extractable[resolvedRel]; liveOK {
				delete(tarExcluded, rawRel)
				allMounts[rawRel] = struct{}{}
				extractable[rawRel] = spec
			}
		}
	}
	if allowLegacyEmptyDirFallback {
		for liveRel, spec := range maps.Clone(extractable) {
			if strings.HasPrefix(liveRel, "run/") {
				aliasRel := "var/" + liveRel
				if !isMountOrDescendantOfMount(aliasRel, hardBlocked) {
					if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, aliasRel); rOK && resolvedRel == liveRel {
						delete(tarExcluded, aliasRel)
						allMounts[aliasRel] = struct{}{}
						extractable[aliasRel] = spec
					}
				}
			}
		}
	}

	return allMounts, slices.Sorted(maps.Keys(tarExcluded)), extractable
}

// ApplyOverlayWhiteouts applies overlay-whiteouts.json (if present in
// checkpointPath) inside targetRoot using os.OpenRoot confinement while never
// deleting or crossing any active mountpoint.
func ApplyOverlayWhiteouts(checkpointPath, targetRoot string, activeMountRelPaths []string, log logr.Logger) error {
	mounts, _ := discoverRestoreMounts(checkpointPath, targetRoot, activeMountRelPaths)
	return applyOverlayWhiteoutsMap(checkpointPath, targetRoot, mounts, log)
}

func applyOverlayWhiteoutsMap(checkpointPath, targetRoot string, protectedMounts map[string]struct{}, log logr.Logger) error {
	whiteoutsPath := filepath.Join(checkpointPath, overlayWhiteoutsFilename)
	data, err := os.ReadFile(whiteoutsPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to read overlay whiteouts: %w", err)
	}
	if len(data) == 0 {
		return nil
	}

	var record OverlayWhiteouts
	if err := json.Unmarshal(data, &record); err != nil {
		return fmt.Errorf("failed to parse overlay whiteouts: %w", err)
	}
	if len(record.Whiteouts) == 0 && len(record.OpaqueDirs) == 0 {
		return nil
	}

	mountAncestors := buildMountAncestors(protectedMounts)

	root, err := os.OpenRoot(targetRoot)
	if err != nil {
		return fmt.Errorf("failed to open target root %s: %w", targetRoot, err)
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("failed to open target root directory %s: %w", targetRoot, err)
	}
	defer rootFile.Close()
	rootFD := int(rootFile.Fd())

	opaqueDirs := slices.Clone(record.OpaqueDirs)
	slices.SortFunc(opaqueDirs, func(a, b string) int {
		if da, db := strings.Count(a, "/"), strings.Count(b, "/"); da != db {
			return da - db
		}
		return strings.Compare(a, b)
	})

	clearedOpaque := 0
	for _, rawDir := range opaqueDirs {
		rel, ok := normalizeMountRelPath(rawDir)
		if !ok {
			log.V(1).Info("Skipping non-local opaque directory entry", "entry", rawDir)
			continue
		}
		if isMountOrDescendantOfMount(rel, protectedMounts) {
			log.V(1).Info("Skipping opaque directory at or under active mountpoint", "path", rel)
			continue
		}
		dirFD, openErr := openStrictRealDirBeneathFD(rootFD, rel)
		if openErr != nil {
			continue
		}
		err := clearConfinedDirEntriesFD(dirFD, rel, protectedMounts, mountAncestors, log)
		_ = unix.Close(dirFD)
		if err != nil {
			log.V(1).Info("Partial error clearing opaque directory", "path", rel, "error", err)
			continue
		}
		clearedOpaque++
	}

	removedWhiteouts := 0
	for _, rawWh := range record.Whiteouts {
		rel, ok := normalizeMountRelPath(rawWh)
		if !ok {
			log.V(1).Info("Skipping non-local whiteout entry", "entry", rawWh)
			continue
		}
		if isMountOrDescendantOfMount(rel, protectedMounts) {
			log.V(1).Info("Skipping whiteout at or under active mountpoint", "path", rel)
			continue
		}
		parentRel := "."
		baseName := rel
		if idx := strings.LastIndexByte(rel, '/'); idx >= 0 {
			parentRel = rel[:idx]
			baseName = rel[idx+1:]
		}
		parentFD, pErr := openStrictRealDirBeneathFD(rootFD, parentRel)
		if pErr != nil {
			continue
		}
		if _, isAncestor := mountAncestors[rel]; isAncestor {
			if dirFD, dErr := openStrictRealChildDirFD(parentFD, baseName); dErr == nil {
				_ = clearConfinedDirEntriesFD(dirFD, rel, protectedMounts, mountAncestors, log)
				_ = unix.Close(dirFD)
			}
			_ = unix.Close(parentFD)
			continue
		}
		removed, rmErr := removeChildPathConfinedFD(parentFD, baseName, rel, protectedMounts, mountAncestors, log)
		_ = unix.Close(parentFD)
		if rmErr != nil {
			log.V(1).Info("Could not remove whiteout target", "path", rel, "error", rmErr)
			continue
		}
		if removed {
			removedWhiteouts++
		}
	}

	log.Info("Applied overlay whiteouts", "opaque_dirs", clearedOpaque, "whiteouts", removedWhiteouts)
	return nil
}

func buildMountAncestors(mounts map[string]struct{}) map[string]struct{} {
	ancestors := make(map[string]struct{}, len(mounts)*2)
	for m := range mounts {
		parts := strings.Split(m, "/")
		for i := 1; i < len(parts); i++ {
			ancestors[strings.Join(parts[:i], "/")] = struct{}{}
		}
	}
	return ancestors
}

func isMountOrDescendantOfMount(rel string, mounts map[string]struct{}) bool {
	if _, ok := mounts[rel]; ok {
		return true
	}
	parts := strings.Split(rel, "/")
	for i := 1; i < len(parts); i++ {
		if _, ok := mounts[strings.Join(parts[:i], "/")]; ok {
			return true
		}
	}
	return false
}

func openStrictRealDirBeneathFD(rootFD int, rel string) (int, error) {
	target := rel
	if target == "" {
		target = "."
	}
	fd, err := unix.Openat2(rootFD, target, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return -1, err
	}
	if target != "." {
		isRoot, mrErr := isDirFDMountRootInRuntime(rootFD, fd)
		if mrErr != nil {
			_ = unix.Close(fd)
			return -1, mrErr
		}
		if isRoot {
			_ = unix.Close(fd)
			return -1, unix.EXDEV
		}
	}
	return fd, nil
}

func openStrictRealChildDirFD(parentFD int, name string) (int, error) {
	fd, err := unix.Openat2(parentFD, name, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return -1, err
	}
	isRoot, mrErr := isDirFDMountRootInRuntime(parentFD, fd)
	if mrErr != nil {
		_ = unix.Close(fd)
		return -1, mrErr
	}
	if isRoot {
		_ = unix.Close(fd)
		return -1, unix.EXDEV
	}
	return fd, nil
}

func clearConfinedDirEntriesFD(
	dirFD int,
	dirRel string,
	protectedMounts map[string]struct{},
	mountAncestors map[string]struct{},
	log logr.Logger,
) error {
	return clearConfinedDirEntriesFDWithMounts(dirFD, dirRel, protectedMounts, nil, nil, mountAncestors, log)
}

func clearConfinedDirEntriesFDWithMounts(
	dirFD int,
	dirRel string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	mountAncestors map[string]struct{},
	log logr.Logger,
) error {
	dupFD, err := unix.Openat2(dirFD, ".", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(dupFD), dirRel)
	entries, readErr := f.ReadDir(-1)
	_ = f.Close()
	if readErr != nil {
		return readErr
	}

	var joinedErr error
	for _, entry := range entries {
		name := entry.Name()
		if name == "" || name == "." || name == ".." {
			continue
		}
		childRel := name
		if dirRel != "" && dirRel != "." {
			childRel = dirRel + "/" + name
		}
		if !isWritableRestoreDisposition(childRel, protectedMounts, excludedMounts, extractableMounts) {
			continue
		}
		if _, isAncestor := mountAncestors[childRel]; isAncestor {
			if childDirFD, dErr := openStrictRealChildDirFD(dirFD, name); dErr == nil {
				if err := clearConfinedDirEntriesFDWithMounts(childDirFD, childRel, protectedMounts, excludedMounts, extractableMounts, mountAncestors, log); err != nil {
					joinedErr = errors.Join(joinedErr, err)
				}
				_ = unix.Close(childDirFD)
			}
			continue
		}
		if _, err := removeChildPathConfinedFDWithMounts(dirFD, name, childRel, protectedMounts, excludedMounts, extractableMounts, mountAncestors, log); err != nil {
			joinedErr = errors.Join(joinedErr, err)
		}
	}
	return joinedErr
}

func removeChildPathConfinedFD(
	parentFD int,
	name string,
	rel string,
	protectedMounts map[string]struct{},
	mountAncestors map[string]struct{},
	log logr.Logger,
) (bool, error) {
	return removeChildPathConfinedFDWithMounts(parentFD, name, rel, protectedMounts, nil, nil, mountAncestors, log)
}

func removeChildPathConfinedFDWithMounts(
	parentFD int,
	name string,
	rel string,
	protectedMounts map[string]struct{},
	excludedMounts map[string]struct{},
	extractableMounts map[string]extractableMountSpec,
	mountAncestors map[string]struct{},
	log logr.Logger,
) (bool, error) {
	if !isWritableRestoreDisposition(rel, protectedMounts, excludedMounts, extractableMounts) {
		return false, nil
	}
	var st unix.Stat_t
	if err := unix.Fstatat(parentFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, err
	}
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		isMountRoot, mrErr := isDirFDMountPathInParent(parentFD, name)
		if mrErr != nil {
			return false, mrErr
		}
		if isMountRoot {
			return false, nil
		}
		childDirFD, openErr := openStrictRealChildDirFD(parentFD, name)
		if openErr != nil {
			if errors.Is(openErr, unix.ENOENT) || errors.Is(openErr, unix.EXDEV) {
				return false, nil
			}
			return false, openErr
		}
		clrErr := clearConfinedDirEntriesFDWithMounts(childDirFD, rel, protectedMounts, excludedMounts, extractableMounts, mountAncestors, log)
		_ = unix.Close(childDirFD)
		if clrErr != nil {
			return false, clrErr
		}
		if _, isAncestor := mountAncestors[rel]; isAncestor {
			return false, nil
		}
		if rmErr := unix.Unlinkat(parentFD, name, unix.AT_REMOVEDIR); rmErr != nil && !errors.Is(rmErr, unix.ENOENT) {
			return false, rmErr
		}
		return true, nil
	}
	if _, isAncestor := mountAncestors[rel]; isAncestor {
		return false, nil
	}
	if rmErr := unix.Unlinkat(parentFD, name, 0); rmErr != nil {
		if errors.Is(rmErr, unix.ENOENT) {
			return false, nil
		}
		return false, rmErr
	}
	return true, nil
}

var kubeletPodsRootDir = "/var/lib/kubelet/pods"

func isCandidateKubeletEmptyDirSpecMount(m specs.Mount, podSpecByDest map[string]types.PodEmptyDirMountSpec) (types.PodEmptyDirMountSpec, bool) {
	dest := filepath.Clean(strings.TrimSpace(m.Destination))
	if dest == "" || dest == "/" || slices.Contains(m.Options, "ro") {
		return types.PodEmptyDirMountSpec{}, false
	}
	rel, ok := normalizeMountRelPath(dest)
	if !ok || rel == "dev/shm" || isBuiltinHardBlockedMountRel(rel) {
		return types.PodEmptyDirMountSpec{}, false
	}
	podSpec, hasPodSpec := podSpecByDest[dest]
	if strings.Contains(m.Source, "kubernetes.io~empty-dir") || strings.Contains(m.Source, "/volume-subpaths/") {
		return podSpec, true
	}
	if hasPodSpec {
		return podSpec, true
	}
	return types.PodEmptyDirMountSpec{}, false
}

func indexPodEmptyDirSpecs(podSpecs []types.PodEmptyDirMountSpec) map[string]types.PodEmptyDirMountSpec {
	if len(podSpecs) == 0 {
		return nil
	}
	out := make(map[string]types.PodEmptyDirMountSpec, len(podSpecs))
	for _, sp := range podSpecs {
		dest := filepath.Clean(strings.TrimSpace(sp.Destination))
		if dest != "" && dest != "." && dest != "/" {
			out[dest] = sp
		}
	}
	return out
}

// DiscoverCaptureEmptyDirDests resolves all writable Pod-local emptyDir directory
// mounts for capture (including disk emptyDirs, medium: Memory tmpfs emptyDirs,
// and volume-subpaths directory mounts, while excluding single-file subPath
// mounts, read-only mounts, and internal control mounts) and expands any
// container-rootfs parent symlinks (such as /var/run -> /run).
func DiscoverCaptureEmptyDirDests(rootFS string, ociSpec *specs.Spec, podSpecs []types.PodEmptyDirMountSpec, fallbackDests []string) []string {
	var verifiedDests []string
	addUnique := func(p string) {
		c := filepath.Clean(strings.TrimSpace(p))
		if c == "" || c == "." || c == "/" {
			return
		}
		rel, ok := normalizeMountRelPath(c)
		if !ok || rel == "dev/shm" || isBuiltinHardBlockedMountRel(rel) {
			return
		}
		if !slices.Contains(verifiedDests, c) {
			verifiedDests = append(verifiedDests, c)
		}
	}

	if ociSpec != nil {
		podSpecMap := indexPodEmptyDirSpecs(podSpecs)
		for _, m := range ociSpec.Mounts {
			podSpec, ok := isCandidateKubeletEmptyDirSpecMount(m, podSpecMap)
			if !ok {
				continue
			}
			var psPtr *types.PodEmptyDirMountSpec
			if podSpec.VolumeName != "" {
				psPtr = &podSpec
			}
			dirFile, _, _, _, openErr := openConfinedKubeletEmptyDirWithSpec(m.Source, psPtr)
			if openErr == nil && dirFile != nil {
				_ = dirFile.Close()
				addUnique(m.Destination)
				continue
			}
			if openErr == nil && dirFile == nil && IsPodLocalEmptyDirMount(m) {
				// Preserve manifest EmptyDirDests in synthetic unit tests where host
				// /var/lib/kubelet/pods is absent while filtering real non-dir subPaths.
				if !hostKubeletPodsRootExists() {
					addUnique(m.Destination)
				}
			}
		}
	}
	if len(verifiedDests) == 0 && len(fallbackDests) > 0 && !hostKubeletPodsRootExists() {
		for _, d := range fallbackDests {
			addUnique(d)
		}
	}
	if len(verifiedDests) > 0 && strings.TrimSpace(rootFS) != "" {
		return ResolveEmptyDirDestsInRoot(rootFS, verifiedDests)
	}
	return verifiedDests
}

// DiscoverRestoreVerifiedEmptyDirs inspects the replacement container's OCI
// mounts (and optional Kubernetes Pod VolumeMount specs) on the host before
// spawning nsrestore, verifies each writable Pod-local emptyDir directory mount
// under /var/lib/kubelet/pods/<uid>/, captures its kernel (st_dev, st_ino), and
// intersects with manifest.EmptyDirDests when HasEmptyDirDests == true (while
// preserving legacy fallback when HasEmptyDirDests == false).
func DiscoverRestoreVerifiedEmptyDirs(
	targetRoot string,
	ociSpec *specs.Spec,
	podSpecs []types.PodEmptyDirMountSpec,
	manifestOverlay types.OverlayManifest,
) ([]types.VerifiedEmptyDirMount, error) {
	if ociSpec == nil {
		return []types.VerifiedEmptyDirMount{}, nil
	}
	podSpecMap := indexPodEmptyDirSpecs(podSpecs)
	var discovered []types.VerifiedEmptyDirMount
	seenDest := make(map[string]struct{})
	for _, m := range ociSpec.Mounts {
		podSpec, ok := isCandidateKubeletEmptyDirSpecMount(m, podSpecMap)
		if !ok {
			continue
		}
		var psPtr *types.PodEmptyDirMountSpec
		if podSpec.VolumeName != "" {
			psPtr = &podSpec
		}
		dirFile, _, dev, ino, openErr := openConfinedKubeletEmptyDirWithSpec(m.Source, psPtr)
		if openErr != nil {
			return nil, fmt.Errorf("verify replacement emptyDir mount %s (%q): %w", m.Destination, m.Source, openErr)
		}
		if dirFile == nil {
			continue
		}
		_ = dirFile.Close()
		cleanDest := filepath.Clean(strings.TrimSpace(m.Destination))
		if _, exists := seenDest[cleanDest]; exists {
			continue
		}
		seenDest[cleanDest] = struct{}{}
		discovered = append(discovered, types.VerifiedEmptyDirMount{
			Dest: cleanDest,
			Dev:  dev,
			Ino:  ino,
		})
	}

	if !manifestOverlay.HasEmptyDirDests {
		return discovered, nil
	}

	manifestAllowed := make(map[string]struct{}, len(manifestOverlay.EmptyDirDests)*2)
	for _, p := range manifestOverlay.EmptyDirDests {
		if rel, ok := normalizeMountRelPath(p); ok {
			manifestAllowed[rel] = struct{}{}
			if strings.TrimSpace(targetRoot) != "" {
				if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, rel); rOK && resolvedRel != "" {
					manifestAllowed[resolvedRel] = struct{}{}
				}
			}
		}
	}
	if len(manifestAllowed) == 0 {
		return []types.VerifiedEmptyDirMount{}, nil
	}

	filtered := make([]types.VerifiedEmptyDirMount, 0, len(discovered))
	for _, vm := range discovered {
		rel, ok := normalizeMountRelPath(vm.Dest)
		if !ok {
			continue
		}
		_, allowed := manifestAllowed[rel]
		if !allowed && strings.TrimSpace(targetRoot) != "" {
			if resolvedRel, rOK := resolveParentPathConfinedInRoot(targetRoot, rel); rOK && resolvedRel != "" {
				_, allowed = manifestAllowed[resolvedRel]
			}
		}
		if allowed {
			filtered = append(filtered, vm)
		}
	}
	return filtered, nil
}

func hostKubeletPodsRootExists() bool {
	for _, cand := range []string{
		filepath.Join(HostProcPath, "1/root", kubeletPodsRootDir),
		kubeletPodsRootDir,
	} {
		if info, err := os.Stat(cand); err == nil && info.IsDir() {
			return true
		}
	}
	return false
}

// CaptureEmptyDirVolumes appends files from writable Pod-local emptyDir volumes
// (such as /mnt/dataset or /scratch) into rootfs-diff.tar so that
// ApplyRootfsDiff restores them into the replacement Pod's fresh emptyDir mounts
// before CRIU reopens open DataLoader/dataset file descriptors.
func CaptureEmptyDirVolumes(rootFS string, ociSpec *specs.Spec, checkpointDir string, log logr.Logger) error {
	return CaptureEmptyDirVolumesWithPodSpecs(rootFS, ociSpec, nil, nil, checkpointDir, log)
}

// CaptureEmptyDirVolumesWithShared behaves like CaptureEmptyDirVolumes, while
// tolerating GNU tar exit status 1 ("file changed as we read it", excluding
// fatal "File shrank") strictly on emptyDir mount destinations shared with
// another container in the same Pod spec.
func CaptureEmptyDirVolumesWithShared(rootFS string, ociSpec *specs.Spec, sharedMountPaths []string, checkpointDir string, log logr.Logger) error {
	return CaptureEmptyDirVolumesWithPodSpecs(rootFS, ociSpec, nil, sharedMountPaths, checkpointDir, log)
}

// CaptureEmptyDirVolumesWithPodSpecs archives writable Pod-local emptyDir
// directory mounts (including disk emptyDirs, medium: Memory tmpfs emptyDirs,
// and volume-subpaths directory mounts) from confined host kubelet descriptors
// passed via /proc/self/fd/3 into rootfs-diff.tar.
func CaptureEmptyDirVolumesWithPodSpecs(
	rootFS string,
	ociSpec *specs.Spec,
	podSpecs []types.PodEmptyDirMountSpec,
	sharedMountPaths []string,
	checkpointDir string,
	log logr.Logger,
) error {
	_ = rootFS
	if ociSpec == nil {
		return nil
	}
	podSpecMap := indexPodEmptyDirSpecs(podSpecs)
	sharedSet := make(map[string]bool, len(sharedMountPaths))
	for _, p := range sharedMountPaths {
		cleaned := filepath.Clean(strings.TrimSpace(p))
		if cleaned != "" && cleaned != "." {
			sharedSet[cleaned] = true
		}
	}
	rootfsDiffPath := filepath.Join(checkpointDir, rootfsDiffFilename)
	var archivedMounts []string

	for _, m := range ociSpec.Mounts {
		podSpec, ok := isCandidateKubeletEmptyDirSpecMount(m, podSpecMap)
		if !ok {
			continue
		}
		dest := filepath.Clean(m.Destination)
		var psPtr *types.PodEmptyDirMountSpec
		if podSpec.VolumeName != "" {
			psPtr = &podSpec
		}
		dirFile, hasEntries, _, _, openErr := openConfinedKubeletEmptyDirWithSpec(m.Source, psPtr)
		if openErr != nil {
			return fmt.Errorf("resolve pod-local emptyDir mount %s (%q): %w", dest, m.Source, openErr)
		}
		if dirFile == nil {
			continue
		}
		if !hasEntries {
			_ = dirFile.Close()
			continue
		}

		flag := "-cf"
		if info, err := os.Stat(rootfsDiffPath); err == nil && info.Size() > 0 {
			flag = "-rf"
		}
		transformExpr := fmt.Sprintf("s,^\\.,.%s,S", dest)
		args := []string{
			"--xattrs",
			"--xattrs-exclude=trusted.*",
			"--no-wildcards",
		}
		if sharedSet[dest] {
			for _, ipcRel := range collectSharedEmptyDirIPCRelPathsFromFD(int(dirFile.Fd())) {
				if !strings.ContainsRune(ipcRel, '\n') {
					args = append(args, "--exclude=./"+ipcRel)
				}
			}
		}

		cmd := exec.Command("tar")
		fdPath := InheritFile(cmd, dirFile)
		args = append(args,
			"-C", fdPath,
			"--transform="+transformExpr,
			flag, rootfsDiffPath,
			".",
		)
		cmd.Args = append([]string{cmd.Args[0]}, args...)
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		output, err := cmd.CombinedOutput()
		_ = dirFile.Close()
		if err != nil {
			outStr := strings.TrimSpace(string(output))
			var exitErr *exec.ExitError
			if sharedSet[dest] && errors.As(err, &exitErr) && exitErr.ExitCode() == 1 &&
				!strings.Contains(strings.ToLower(outStr), "file shrank") {
				log.Info("Tolerated tar exit status 1 on shared multi-container emptyDir mount",
					"mount", dest, "output", outStr)
			} else {
				return fmt.Errorf("archive pod-local emptyDir mount %s from %s failed: %w (output: %s)", dest, m.Source, err, outStr)
			}
		}
		archivedMounts = append(archivedMounts, dest)
	}
	if len(archivedMounts) > 0 {
		log.Info("Archived pod-local emptyDir volume contents for migration", "mounts", archivedMounts)
	}
	return nil
}

func parseKubeletEmptyDirSource(rawSource, podsRoot string) (volRel, subRel string, err error) {
	volRel, subRel, _, _, err = parseKubeletEmptyDirOrSubpathSource(rawSource, podsRoot)
	if err != nil {
		return "", "", err
	}
	if volRel == "" {
		return "", "", fmt.Errorf("emptyDir mount source %q does not match %s/<uid>/volumes/kubernetes.io~empty-dir/<volume>", rawSource, filepath.Clean(podsRoot))
	}
	return volRel, subRel, nil
}

func parseKubeletEmptyDirOrSubpathSource(rawSource, podsRoot string) (volRel, subRel, volumeSubpathRel, volName string, err error) {
	cleanSrc := filepath.Clean(strings.TrimSpace(rawSource))
	cleanRoot := filepath.Clean(strings.TrimSpace(podsRoot))
	if cleanRoot == "" || cleanRoot == "." || !filepath.IsAbs(cleanRoot) {
		return "", "", "", "", fmt.Errorf("invalid kubelet pods root %q", podsRoot)
	}
	prefix := cleanRoot + "/"
	if cleanRoot == "/" {
		prefix = "/"
	}
	if !strings.HasPrefix(cleanSrc, prefix) {
		return "", "", "", "", fmt.Errorf("emptyDir mount source %q does not reside under %s", rawSource, cleanRoot)
	}
	relFromPods := strings.TrimPrefix(cleanSrc, prefix)
	parts := strings.Split(relFromPods, "/")
	if len(parts) == 5 &&
		parts[0] != "" && parts[0] != "." && parts[0] != ".." &&
		parts[1] == "volume-subpaths" &&
		parts[2] != "" && parts[2] != "." && parts[2] != ".." &&
		parts[3] != "" && parts[3] != "." && parts[3] != ".." &&
		parts[4] != "" && parts[4] != "." && parts[4] != ".." {
		volName = parts[2]
		volRel = parts[0] + "/volumes/kubernetes.io~empty-dir/" + volName
		volumeSubpathRel = strings.Join(parts[:5], "/")
		return volRel, "", volumeSubpathRel, volName, nil
	}
	// Expected: <uid>/volumes/kubernetes.io~empty-dir/<volName>[/<subPath>...]
	if len(parts) < 4 ||
		parts[0] == "" || parts[0] == "." || parts[0] == ".." ||
		parts[1] != "volumes" ||
		parts[2] != "kubernetes.io~empty-dir" ||
		parts[3] == "" || parts[3] == "." || parts[3] == ".." {
		return "", "", "", "", fmt.Errorf("emptyDir mount source %q does not match %s/<uid>/volumes/kubernetes.io~empty-dir/<volume>", rawSource, cleanRoot)
	}
	volName = parts[3]
	volRel = strings.Join(parts[:4], "/")
	if len(parts) > 4 {
		subRel = strings.Join(parts[4:], "/")
		if !filepath.IsLocal(subRel) {
			return "", "", "", "", fmt.Errorf("invalid emptyDir subpath %q in %q", subRel, rawSource)
		}
	}
	return volRel, subRel, "", volName, nil
}

func openConfinedKubeletEmptyDir(rawSource string) (*os.File, bool, error) {
	f, hasEntries, _, _, err := openConfinedKubeletEmptyDirWithSpec(rawSource, nil)
	return f, hasEntries, err
}

func openConfinedKubeletEmptyDirWithSpec(rawSource string, podSpec *types.PodEmptyDirMountSpec) (*os.File, bool, uint64, uint64, error) {
	volRel, subRel, volumeSubpathRel, volName, err := parseKubeletEmptyDirOrSubpathSource(rawSource, kubeletPodsRootDir)
	if err != nil {
		if podSpec != nil && strings.Contains(rawSource, "/volume-subpaths/") {
			return nil, false, 0, 0, err
		}
		if strings.Contains(rawSource, "/volume-subpaths/") {
			return nil, false, 0, 0, nil
		}
		return nil, false, 0, 0, err
	}
	if podSpec != nil && podSpec.VolumeName != "" && podSpec.VolumeName != volName {
		return nil, false, 0, 0, nil
	}

	const strictBeneath = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS

	candidates := []string{
		filepath.Join(HostProcPath, "1/root", kubeletPodsRootDir),
		kubeletPodsRootDir,
	}
	for _, podsRoot := range candidates {
		podsFD, pErr := unix.Open(podsRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if pErr != nil {
			if errors.Is(pErr, unix.ENOENT) || errors.Is(pErr, unix.ENOTDIR) {
				continue
			}
			return nil, false, 0, 0, fmt.Errorf("open kubelet pods root %s: %w", podsRoot, pErr)
		}

		volRootFD, vErr := unix.Openat2(podsFD, volRel, &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: strictBeneath,
		})
		if vErr != nil {
			_ = unix.Close(podsFD)
			if errors.Is(vErr, unix.ENOENT) {
				// For volume-subpaths backed by ConfigMap/Secret/CSI volumes,
				// kubernetes.io~empty-dir/<volName> does not exist; skip cleanly.
				continue
			}
			return nil, false, 0, 0, fmt.Errorf("open emptyDir volume root %s beneath %s: %w", volRel, podsRoot, vErr)
		}

		var volSt unix.Stat_t
		if stErr := unix.Fstat(volRootFD, &volSt); stErr != nil {
			_ = unix.Close(volRootFD)
			_ = unix.Close(podsFD)
			return nil, false, 0, 0, fmt.Errorf("fstat emptyDir volume root %s: %w", volRel, stErr)
		}

		var targetFD int
		var targetSt unix.Stat_t
		if volumeSubpathRel != "" {
			pfd, spErr := unix.Openat2(podsFD, volumeSubpathRel, &unix.OpenHow{
				Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
				Resolve: strictBeneath,
			})
			_ = unix.Close(podsFD)
			if spErr != nil {
				_ = unix.Close(volRootFD)
				if errors.Is(spErr, unix.ENOENT) {
					continue
				}
				return nil, false, 0, 0, fmt.Errorf("open emptyDir volume-subpath %s: %w", volumeSubpathRel, spErr)
			}
			if stErr := unix.Fstat(pfd, &targetSt); stErr != nil {
				_ = unix.Close(pfd)
				_ = unix.Close(volRootFD)
				return nil, false, 0, 0, fmt.Errorf("fstat emptyDir volume-subpath %s: %w", volumeSubpathRel, stErr)
			}
			if targetSt.Mode&unix.S_IFMT == unix.S_IFLNK {
				_ = unix.Close(pfd)
				_ = unix.Close(volRootFD)
				return nil, false, 0, 0, fmt.Errorf("refusing symlinked emptyDir volume-subpath %s: %w", volumeSubpathRel, unix.ELOOP)
			}
			// Single-file subPath mounts are regular files, not directory emptyDir mounts.
			if targetSt.Mode&unix.S_IFMT != unix.S_IFDIR {
				_ = unix.Close(pfd)
				_ = unix.Close(volRootFD)
				return nil, false, 0, 0, nil
			}
			if targetSt.Dev != volSt.Dev {
				_ = unix.Close(pfd)
				_ = unix.Close(volRootFD)
				return nil, false, 0, 0, fmt.Errorf("emptyDir volume-subpath %s (dev=%d) crosses outside volume %s (dev=%d): %w", volumeSubpathRel, targetSt.Dev, volRel, volSt.Dev, unix.EXDEV)
			}
			if podSpec != nil && strings.TrimSpace(podSpec.SubPath) != "" {
				cleanSub := filepath.ToSlash(filepath.Clean(podSpec.SubPath))
				if !filepath.IsLocal(cleanSub) {
					_ = unix.Close(pfd)
					_ = unix.Close(volRootFD)
					return nil, false, 0, 0, fmt.Errorf("invalid podSpec emptyDir subPath %q: %w", podSpec.SubPath, unix.EXDEV)
				}
				directFD, dErr := unix.Openat2(volRootFD, cleanSub, &unix.OpenHow{
					Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
					Resolve: strictBeneath | unix.RESOLVE_NO_XDEV,
				})
				if dErr != nil {
					_ = unix.Close(pfd)
					_ = unix.Close(volRootFD)
					return nil, false, 0, 0, fmt.Errorf("verify emptyDir subPath %q beneath %s: %w", cleanSub, volRel, dErr)
				}
				var directSt unix.Stat_t
				dStErr := unix.Fstat(directFD, &directSt)
				_ = unix.Close(directFD)
				if dStErr != nil || directSt.Dev != targetSt.Dev || directSt.Ino != targetSt.Ino {
					_ = unix.Close(pfd)
					_ = unix.Close(volRootFD)
					return nil, false, 0, 0, fmt.Errorf("emptyDir subPath %q inode mismatch against %s: %w", cleanSub, volumeSubpathRel, unix.EXDEV)
				}
			}
			_ = unix.Close(volRootFD)
			reopenFD, rErr := unix.Open(fmt.Sprintf("/proc/self/fd/%d", pfd), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
			_ = unix.Close(pfd)
			if rErr != nil {
				return nil, false, 0, 0, fmt.Errorf("reopen emptyDir volume-subpath %s: %w", volumeSubpathRel, rErr)
			}
			targetFD = reopenFD
		} else {
			_ = unix.Close(podsFD)
			targetRel := "."
			if subRel != "" {
				targetRel = subRel
			}
			pfd, tErr := unix.Openat2(volRootFD, targetRel, &unix.OpenHow{
				Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
				Resolve: strictBeneath | unix.RESOLVE_NO_XDEV,
			})
			_ = unix.Close(volRootFD)
			if tErr != nil {
				if errors.Is(tErr, unix.ENOENT) && subRel == "" {
					continue
				}
				return nil, false, 0, 0, fmt.Errorf("open emptyDir subpath %q beneath volume %s: %w", targetRel, volRel, tErr)
			}
			if stErr := unix.Fstat(pfd, &targetSt); stErr != nil {
				_ = unix.Close(pfd)
				return nil, false, 0, 0, fmt.Errorf("fstat emptyDir subpath %q beneath %s: %w", targetRel, volRel, stErr)
			}
			if targetSt.Mode&unix.S_IFMT == unix.S_IFLNK {
				_ = unix.Close(pfd)
				return nil, false, 0, 0, fmt.Errorf("refusing symlinked emptyDir subpath %q beneath %s: %w", targetRel, volRel, unix.ELOOP)
			}
			if targetSt.Mode&unix.S_IFMT != unix.S_IFDIR {
				_ = unix.Close(pfd)
				return nil, false, 0, 0, nil
			}
			reopenFD, rErr := unix.Open(fmt.Sprintf("/proc/self/fd/%d", pfd), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
			_ = unix.Close(pfd)
			if rErr != nil {
				return nil, false, 0, 0, fmt.Errorf("reopen emptyDir %s: %w", rawSource, rErr)
			}
			targetFD = reopenFD
		}

		// Probe directory emptiness on a duplicate descriptor so targetFD stays at offset 0.
		probeFD, prErr := unix.Openat2(targetFD, ".", &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: strictBeneath,
		})
		if prErr != nil {
			_ = unix.Close(targetFD)
			return nil, false, 0, 0, fmt.Errorf("probe emptyDir %s: %w", rawSource, prErr)
		}
		probeFile := os.NewFile(uintptr(probeFD), rawSource)
		entries, rdErr := probeFile.ReadDir(1)
		_ = probeFile.Close()
		if rdErr != nil && !errors.Is(rdErr, io.EOF) {
			_ = unix.Close(targetFD)
			return nil, false, 0, 0, fmt.Errorf("readdir emptyDir %s: %w", rawSource, rdErr)
		}
		return os.NewFile(uintptr(targetFD), rawSource), len(entries) > 0, uint64(targetSt.Dev), targetSt.Ino, nil
	}
	return nil, false, 0, 0, nil
}

func collectSharedEmptyDirIPCRelPathsFromFD(rootDirFD int) []string {
	var out []string
	const strictBeneath = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS

	var walk func(dfd int, prefix string)
	walk = func(dfd int, prefix string) {
		dupFD, err := unix.Openat2(dfd, ".", &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
			Resolve: strictBeneath,
		})
		if err != nil {
			return
		}
		dirFile := os.NewFile(uintptr(dupFD), prefix)
		entries, rdErr := dirFile.ReadDir(-1)
		_ = dirFile.Close()
		if rdErr != nil {
			return
		}
		for _, entry := range entries {
			name := entry.Name()
			if name == "" || name == "." || name == ".." {
				continue
			}
			rel := name
			if prefix != "" {
				rel = prefix + "/" + name
			}
			typ := entry.Type()
			if (typ & (fs.ModeNamedPipe | fs.ModeSocket)) != 0 {
				out = append(out, rel)
				continue
			}
			if entry.IsDir() && (typ&fs.ModeSymlink) == 0 {
				subFD, subErr := unix.Openat2(dfd, name, &unix.OpenHow{
					Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
					Resolve: strictBeneath,
				})
				if subErr == nil {
					walk(subFD, rel)
					_ = unix.Close(subFD)
				}
			}
		}
	}
	walk(rootDirFD, "")
	return out
}
