// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	criu_core "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-core"
	criu_sa "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-sa"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/pstree"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/siginfo"
	"golang.org/x/sys/unix"
)

// LSMProfileNone is CRIU's lsm_profile for a restore target without a
// security label: CRIU then applies no label at all. Without it, CRIU would
// apply the labels it recorded at dump time.
const LSMProfileNone = "none:"

const (
	coreImagePattern  = "core-*.img"
	coreImageMagic    = "CORE"
	pstreeImageName   = "pstree.img"
	pstreeImageMagic  = "PSTREE"
	kdatCacheDir      = "run"
	kdatCacheFilename = "criu.kdat"
	linuxSigIgn       = uint64(1)
)

// ReadRecordedLSMLabels scans all CRIU core-*.img files in checkpointPath once
// and returns the sorted, deduplicated set of LSM profile strings recorded in
// process credentials. An unlabeled process with credentials is recorded as ""
// so CheckManifestLSMLabels can distinguish "all processes labeled", "at least
// one process lacked a label", and "no process credentials" in O(1) at restore
// time without decoding any core-*.img files.
func ReadRecordedLSMLabels(checkpointPath string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(checkpointPath, coreImagePattern))
	if err != nil {
		return nil, fmt.Errorf("list CRIU core images: %w", err)
	}
	seen := make(map[string]struct{})
	for _, path := range paths {
		labels, err := readCoreImageLSMLabels(path)
		if err != nil {
			return nil, err
		}
		for _, label := range labels {
			seen[label] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return []string{}, nil
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

// CheckManifestLSMLabels validates pre-recorded manifest.LSMLabels in O(1)
// against the restore target's lsmProfile without opening any CRIU core-*.img.
func CheckManifestLSMLabels(labels []string, lsmProfile string) error {
	if lsmProfile == "" || lsmProfile == LSMProfileNone {
		return nil
	}
	if len(labels) == 0 {
		return fmt.Errorf("checkpoint has no CRIU process credentials to check security labels in")
	}
	if slices.Contains(labels, "") {
		return fmt.Errorf("checkpoint recorded no security label for one or more processes, which a restore into a "+
			"container with %q needs; take the checkpoint again with this agent version",
			strings.TrimSuffix(lsmProfile, ":"))
	}
	return nil
}

// CheckRecordedLSMLabels checks, when the restore target has a security label,
// that the checkpoint recorded one for every restored process. CRIU applies
// the target's label only to processes it recorded a label for.
func CheckRecordedLSMLabels(checkpointPath, lsmProfile string) error {
	if lsmProfile == "" || lsmProfile == LSMProfileNone {
		return nil
	}
	paths, err := filepath.Glob(filepath.Join(checkpointPath, coreImagePattern))
	if err != nil {
		return fmt.Errorf("list CRIU core images: %w", err)
	}
	labeled := 0
	for _, path := range paths {
		labels, err := readCoreImageLSMLabels(path)
		if err != nil {
			return err
		}
		for _, label := range labels {
			if label == "" {
				return fmt.Errorf("checkpoint recorded no security label for %s, which a restore into a "+
					"container with %q needs; take the checkpoint again with this agent version",
					filepath.Base(path), strings.TrimSuffix(lsmProfile, ":"))
			}
			labeled++
		}
	}
	if labeled == 0 {
		return fmt.Errorf("checkpoint has no CRIU process credentials to check security labels in")
	}
	return nil
}

// readCoreImageLSMLabels returns the LSM profile recorded on each credentialed
// process entry in one core image ("" when credentials have no LsmProfile).
// Entries without credentials, as for a zombie, are skipped because CRIU
// restores no label for them.
func readCoreImageLSMLabels(path string) ([]string, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", filepath.Base(path), err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", filepath.Base(path), err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	image, err := crit.New(f, nil, "", false, false).Decode(&criu_core.CoreEntry{})
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", filepath.Base(path), err)
	}
	if image.Magic != coreImageMagic {
		return nil, fmt.Errorf("%s is a %s image, not a core image", filepath.Base(path), image.Magic)
	}
	var labels []string
	for _, entry := range image.Entries {
		core, ok := entry.Message.(*criu_core.CoreEntry)
		if !ok {
			return nil, fmt.Errorf("unexpected %s entry type %T", filepath.Base(path), entry.Message)
		}
		creds := core.GetThreadCore().GetCreds()
		if creds == nil {
			continue
		}
		labels = append(labels, creds.GetLsmProfile())
	}
	return labels, nil
}

// RemoveKdatCache deletes CRIU's cache of kernel facts from the restore
// target, so CRIU detects the kernel's features itself. Call it after the
// rootfs diff is applied. /run resolves inside root, and the file is unlinked
// without following a symlink. On readOnlyRootFilesystem containers without a
// writable /run mount, Fstatat short-circuits missing entries before Unlinkat's
// VFS mnt_want_write check, and EROFS on a read-only /run mount is non-fatal.
func RemoveKdatCache(root string) error {
	rootFD, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open %s: %w", root, err)
	}
	defer unix.Close(rootFD)
	runFD, err := unix.Openat2(rootFD, kdatCacheDir, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open /%s: %w", kdatCacheDir, err)
	}
	defer unix.Close(runFD)
	var st unix.Stat_t
	if err := unix.Fstatat(runFD, kdatCacheFilename, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("stat /%s/%s: %w", kdatCacheDir, kdatCacheFilename, err)
	}
	if err := unix.Unlinkat(runFD, kdatCacheFilename, 0); err != nil && !errors.Is(err, unix.ENOENT) && !errors.Is(err, unix.EROFS) {
		return fmt.Errorf("remove /%s/%s: %w", kdatCacheDir, kdatCacheFilename, err)
	}
	return nil
}

// CheckPendingFatalSignals inspects all CRIU core-*.img files in checkpointPath
// and returns an error if any process or thread has a pending fatal termination
// signal (SIGTERM, SIGINT, SIGQUIT, SIGABRT) whose recorded disposition is not
// SIG_IGN. Without this check, a Kubelet graceful-shutdown SIGTERM racing into
// the dump window is recorded in CRIU's signal queue and immediately kills the
// restored training job on the replacement node (X-SPOT-SIG-1).
func CheckPendingFatalSignals(checkpointPath string) error {
	paths, err := filepath.Glob(filepath.Join(checkpointPath, coreImagePattern))
	if err != nil {
		return fmt.Errorf("list CRIU core images for signal check: %w", err)
	}
	if len(paths) == 0 {
		return nil
	}

	tidToTGID := readPstreeThreadLeaderMap(filepath.Join(checkpointPath, pstreeImageName))

	type parsedCore struct {
		base       string
		tid        uint32
		entries    []*criu_core.CoreEntry
		sigactions []*criu_sa.SaEntry
	}
	parsed := make([]parsedCore, 0, len(paths))
	leaderSigactions := make(map[uint32][]*criu_sa.SaEntry)

	for _, path := range paths {
		entries, err := decodeCoreImageEntries(path)
		if err != nil {
			return err
		}
		base := filepath.Base(path)
		tid := parseCoreFilenameTID(base)
		var sa []*criu_sa.SaEntry
		for _, entry := range entries {
			if tc := entry.GetTc(); tc != nil && len(tc.GetSigactions()) > 0 {
				sa = tc.GetSigactions()
				if tid > 0 {
					leaderSigactions[tid] = sa
				}
			}
		}
		parsed = append(parsed, parsedCore{
			base:       base,
			tid:        tid,
			entries:    entries,
			sigactions: sa,
		})
	}

	for _, item := range parsed {
		sa := item.sigactions
		if len(sa) == 0 && item.tid > 0 {
			if tgid, ok := tidToTGID[item.tid]; ok {
				sa = leaderSigactions[tgid]
			}
		}
		for _, entry := range item.entries {
			if tc := entry.GetTc(); tc != nil {
				if signo, name, fatal := findUnignoredFatalSignal(tc.GetSignalsS(), sa); fatal {
					return fmt.Errorf(
						"checkpoint %s recorded pending fatal shared signal %s (%d) not set to SIG_IGN; rejecting poisoned shutdown dump",
						item.base, name, signo,
					)
				}
			}
			if th := entry.GetThreadCore(); th != nil {
				if signo, name, fatal := findUnignoredFatalSignal(th.GetSignalsP(), sa); fatal {
					return fmt.Errorf(
						"checkpoint %s recorded pending fatal thread signal %s (%d) not set to SIG_IGN; rejecting poisoned shutdown dump",
						item.base, name, signo,
					)
				}
			}
		}
	}
	return nil
}

func decodeCoreImageEntries(path string) ([]*criu_core.CoreEntry, error) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", filepath.Base(path), err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", filepath.Base(path), err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", filepath.Base(path))
	}
	image, err := crit.New(f, nil, "", false, false).Decode(&criu_core.CoreEntry{})
	if err != nil {
		return nil, fmt.Errorf("decode %s: %w", filepath.Base(path), err)
	}
	if image.Magic != coreImageMagic {
		return nil, fmt.Errorf("%s is a %s image, not a core image", filepath.Base(path), image.Magic)
	}
	out := make([]*criu_core.CoreEntry, 0, len(image.Entries))
	for _, entry := range image.Entries {
		core, ok := entry.Message.(*criu_core.CoreEntry)
		if !ok {
			return nil, fmt.Errorf("unexpected %s entry type %T", filepath.Base(path), entry.Message)
		}
		out = append(out, core)
	}
	return out, nil
}

func readPstreeThreadLeaderMap(path string) map[uint32]uint32 {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	image, err := crit.New(f, nil, "", false, false).Decode(&pstree.PstreeEntry{})
	if err != nil || image.Magic != pstreeImageMagic {
		return nil
	}
	tidToTGID := make(map[uint32]uint32)
	for _, entry := range image.Entries {
		ps, ok := entry.Message.(*pstree.PstreeEntry)
		if !ok {
			continue
		}
		pid := ps.GetPid()
		tidToTGID[pid] = pid
		for _, tid := range ps.GetThreads() {
			tidToTGID[tid] = pid
		}
	}
	return tidToTGID
}

func parseCoreFilenameTID(base string) uint32 {
	if !strings.HasPrefix(base, "core-") || !strings.HasSuffix(base, ".img") {
		return 0
	}
	numStr := strings.TrimSuffix(strings.TrimPrefix(base, "core-"), ".img")
	v, err := strconv.ParseUint(numStr, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(v)
}

func findUnignoredFatalSignal(queue *siginfo.SignalQueueEntry, sigactions []*criu_sa.SaEntry) (int, string, bool) {
	if queue == nil {
		return 0, "", false
	}
	for _, sig := range queue.GetSignals() {
		raw := sig.GetSiginfo()
		if len(raw) < 4 {
			continue
		}
		signo := int(int32(binary.LittleEndian.Uint32(raw[:4])))
		name, check := fatalPendingSignalName(signo)
		if !check {
			continue
		}
		if isSignalIgnored(signo, sigactions) {
			continue
		}
		return signo, name, true
	}
	return 0, "", false
}

func fatalPendingSignalName(signo int) (string, bool) {
	switch int(signo) {
	case int(unix.SIGTERM):
		return "SIGTERM", true
	case int(unix.SIGINT):
		return "SIGINT", true
	case int(unix.SIGQUIT):
		return "SIGQUIT", true
	case int(unix.SIGABRT):
		return "SIGABRT", true
	default:
		return "", false
	}
}

func isSignalIgnored(signo int, sigactions []*criu_sa.SaEntry) bool {
	if signo <= 0 || len(sigactions) == 0 {
		return false
	}
	// CRIU's dump_task_signals iterates sig = 1..SIGMAX (64) skipping SIGKILL (9)
	// and SIGSTOP (19), producing 62 entries (or 29 entries for SIGMAX_OLD = 31).
	var idx int
	switch len(sigactions) {
	case 62, 29:
		if signo == int(unix.SIGKILL) || signo == int(unix.SIGSTOP) {
			return false
		}
		idx = signo - 1
		if signo > int(unix.SIGKILL) {
			idx--
		}
		if signo > int(unix.SIGSTOP) {
			idx--
		}
	default:
		idx = signo - 1
	}
	if idx < 0 || idx >= len(sigactions) || sigactions[idx] == nil {
		return false
	}
	return sigactions[idx].GetSigaction() == linuxSigIgn
}
