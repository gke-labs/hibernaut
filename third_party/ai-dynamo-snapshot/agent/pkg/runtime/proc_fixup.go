// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/moby/sys/mountinfo"
	"golang.org/x/sys/unix"
)

// DefaultFrozenPodSlicesMarkerDir is the node-local tmpfs directory where
// EnsureRestoredProcAligned persists atomic pod-slice freeze markers before
// freezing container cgroups so a crashed hibernaut-agent can thaw stranded
// frozen pod slices on restart.
const DefaultFrozenPodSlicesMarkerDir = "/run/hibernaut/frozen-pod-slices"

var (
	hostCgroupRootForProcFixup       = HostCgroupPath
	procFixupCommandInNamespacesFunc = CommandInNamespaces
	// FrozenPodSlicesMarkerDir is configurable in unit tests.
	FrozenPodSlicesMarkerDir = DefaultFrozenPodSlicesMarkerDir
)

type frozenPodSliceMarker struct {
	CgroupRoot        string   `json:"cgroupRoot"`
	PreFrozen         []string `json:"preFrozen,omitempty"`
	PreFrozenSiblings []string `json:"preFrozenSiblings,omitempty"`
	RecordedAtUnixNs  int64    `json:"recordedAtUnixNs"`
}

func normalizeFrozenCgroupRelPath(raw, hostCgroupDir string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	// Preserve explicit traversal components without collapsing them via filepath.Clean
	// so ThawPodSliceLeafCgroupsAtFD / validateRelativeCgroupSubpath rejects ".." fail-closed.
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return trimmed
		}
	}
	cleanHostCg := strings.TrimSuffix(filepath.Clean(strings.TrimSpace(hostCgroupDir)), "/")
	prefixes := []string{
		"/host/proc/1/root/sys/fs/cgroup/",
		"/host/sys/fs/cgroup/",
		"/sys/fs/cgroup/",
	}
	if cleanHostCg != "" && cleanHostCg != "." && cleanHostCg != "/" {
		prefixes = append([]string{cleanHostCg + "/"}, prefixes...)
	}
	for _, pfx := range prefixes {
		if strings.HasPrefix(trimmed, pfx) {
			trimmed = "/" + strings.TrimPrefix(trimmed, pfx)
			break
		}
	}
	return filepath.Clean("/" + strings.TrimPrefix(trimmed, "/"))
}

func frozenPodSliceMarkerPath(markerDir, cgroupRoot string) string {
	cleanCg := filepath.Clean("/" + strings.TrimPrefix(strings.TrimSpace(cgroupRoot), "/"))
	sum := sha256.Sum256([]byte(cleanCg))
	return filepath.Join(markerDir, hex.EncodeToString(sum[:16])+".json")
}

func readFrozenPodSliceMarker(markerPath string) (*frozenPodSliceMarker, error) {
	raw, err := os.ReadFile(markerPath)
	if err != nil {
		return nil, err
	}
	var marker frozenPodSliceMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return nil, err
	}
	if strings.TrimSpace(marker.CgroupRoot) == "" {
		return nil, errors.New("empty cgroupRoot in frozen pod slice marker")
	}
	return &marker, nil
}

// PersistFrozenPodSliceMarker persists (or reuses on crash-retry) an atomic
// JSON recovery marker under markerDir (defaulting to DefaultFrozenPodSlicesMarkerDir)
// before freezing a pod or container cgroup so hibernaut-agent can thaw stranded
// cgroups on startup after an unexpected crash.
func PersistFrozenPodSliceMarker(
	markerDir string,
	cgroupRoot string,
	snapshottedPreFrozen map[string]bool,
	log logr.Logger,
) (effectivePreFrozen map[string]bool, markerPath string, err error) {
	return persistOrReuseFrozenPodSliceMarker(markerDir, cgroupRoot, snapshottedPreFrozen, log)
}

func persistOrReuseFrozenPodSliceMarker(
	markerDir string,
	cgroupRoot string,
	snapshottedPreFrozen map[string]bool,
	log logr.Logger,
) (effectivePreFrozen map[string]bool, markerPath string, err error) {
	cleanDir := strings.TrimSpace(markerDir)
	if cleanDir == "" {
		cleanDir = DefaultFrozenPodSlicesMarkerDir
	}
	path := frozenPodSliceMarkerPath(cleanDir, cgroupRoot)

	if existing, rErr := readFrozenPodSliceMarker(path); rErr == nil {
		reused := make(map[string]bool, len(existing.PreFrozen)+len(existing.PreFrozenSiblings))
		for _, p := range existing.PreFrozen {
			reused[normalizeFrozenCgroupRelPath(p, "")] = true
		}
		for _, p := range existing.PreFrozenSiblings {
			reused[normalizeFrozenCgroupRelPath(p, "")] = true
		}
		log.V(1).Info("Reusing pre-existing frozen pod-slice recovery marker",
			"cgroup_root", cgroupRoot, "marker", path, "pre_frozen_count", len(reused))
		return reused, path, nil
	}

	if mkErr := os.MkdirAll(cleanDir, 0o700); mkErr != nil {
		if cleanDir == DefaultFrozenPodSlicesMarkerDir && os.Geteuid() != 0 && errors.Is(mkErr, os.ErrPermission) {
			return snapshottedPreFrozen, "", nil
		}
		return nil, "", fmt.Errorf("create frozen pod-slice marker directory %s: %w", cleanDir, mkErr)
	}

	var preList []string
	for p, isFrozen := range snapshottedPreFrozen {
		if isFrozen {
			preList = append(preList, filepath.Clean(p))
		}
	}
	slices.Sort(preList)

	payload, mErr := json.Marshal(frozenPodSliceMarker{
		CgroupRoot:        filepath.Clean("/" + strings.TrimPrefix(strings.TrimSpace(cgroupRoot), "/")),
		PreFrozenSiblings: preList,
		RecordedAtUnixNs:  time.Now().UnixNano(),
	})
	if mErr != nil {
		return nil, "", fmt.Errorf("marshal frozen pod-slice marker: %w", mErr)
	}

	tmpFile, cErr := os.CreateTemp(cleanDir, ".marker-*.tmp")
	if cErr != nil {
		if cleanDir == DefaultFrozenPodSlicesMarkerDir && os.Geteuid() != 0 && errors.Is(cErr, os.ErrPermission) {
			return snapshottedPreFrozen, "", nil
		}
		return nil, "", fmt.Errorf("create temporary frozen pod-slice marker in %s: %w", cleanDir, cErr)
	}
	tmpName := tmpFile.Name()
	if _, wErr := tmpFile.Write(payload); wErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return nil, "", fmt.Errorf("write temporary frozen pod-slice marker: %w", wErr)
	}
	if sErr := tmpFile.Sync(); sErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
		return nil, "", fmt.Errorf("fsync temporary frozen pod-slice marker: %w", sErr)
	}
	if clErr := tmpFile.Close(); clErr != nil {
		_ = os.Remove(tmpName)
		return nil, "", fmt.Errorf("close temporary frozen pod-slice marker: %w", clErr)
	}
	if rnErr := os.Rename(tmpName, path); rnErr != nil {
		_ = os.Remove(tmpName)
		return nil, "", fmt.Errorf("commit frozen pod-slice marker %s: %w", path, rnErr)
	}
	return snapshottedPreFrozen, path, nil
}

// RecoverStrandedFrozenPodCgroups scans markerDir (defaulting to
// FrozenPodSlicesMarkerDir) for atomic pod-slice freeze markers left behind by
// an interrupted or crashed hibernaut-agent run, thaws every non-pre-frozen
// sibling and target container leaf cgroup under hostCgroupDir, and removes
// each marker only once ThawPodSliceLeafCgroupsAtFD succeeds.
func RecoverStrandedFrozenPodCgroups(hostCgroupDir, markerDir string, log logr.Logger) error {
	cleanMarkerDir := strings.TrimSpace(markerDir)
	if cleanMarkerDir == "" {
		cleanMarkerDir = FrozenPodSlicesMarkerDir
	}
	entries, err := os.ReadDir(cleanMarkerDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read frozen pod-slice marker directory %s: %w", cleanMarkerDir, err)
	}
	if len(entries) == 0 {
		return nil
	}

	cgRoot := strings.TrimSpace(hostCgroupDir)
	if cgRoot == "" {
		cgRoot = HostCgroupPath
	}
	hostCgFD, err := unix.Open(cgRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("open host cgroup root %s for stranded pod-slice recovery: %w", cgRoot, err)
	}
	defer unix.Close(hostCgFD)

	var errs []error
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		fullPath := filepath.Join(cleanMarkerDir, name)
		if strings.HasPrefix(name, ".marker-") && strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(fullPath)
			continue
		}
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		marker, rErr := readFrozenPodSliceMarker(fullPath)
		if rErr != nil {
			log.Error(rErr, "Removing unreadable or corrupt frozen pod-slice marker", "marker", fullPath)
			_ = os.Remove(fullPath)
			continue
		}
		normCgRoot := normalizeFrozenCgroupRelPath(marker.CgroupRoot, cgRoot)
		preFrozen := make(map[string]bool, len(marker.PreFrozen)+len(marker.PreFrozenSiblings))
		for _, p := range marker.PreFrozen {
			if norm := normalizeFrozenCgroupRelPath(p, cgRoot); norm != "" {
				preFrozen[norm] = true
			}
		}
		for _, p := range marker.PreFrozenSiblings {
			if norm := normalizeFrozenCgroupRelPath(p, cgRoot); norm != "" {
				preFrozen[norm] = true
			}
		}
		if tErr := ThawPodSliceLeafCgroupsAtFD(hostCgFD, normCgRoot, preFrozen); tErr != nil {
			errs = append(errs, fmt.Errorf("recover stranded frozen pod slice for %s: %w", normCgRoot, tErr))
			continue
		}
		if rmErr := os.Remove(fullPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove recovered frozen pod-slice marker %s: %w", fullPath, rmErr))
			continue
		}
		log.Info("Recovered and thawed stranded frozen pod-slice cgroups", "cgroup_root", normCgRoot, "marker", fullPath)
	}
	return errors.Join(errs...)
}

// ProcSubmountDevNullMask identifies a non-directory /proc entry masked by a
// read-only /dev/null bind mount.
const ProcSubmountDevNullMask = "mask"

// BaselineProcSubmountSpecs defines the mandatory security baseline of /proc
// read-only and masked paths enforced across every restored container /proc
// alignment, unioned with all pre-existing /proc submounts captured from mountinfo.
var BaselineProcSubmountSpecs = []ProcSubmountSpec{
	{MountPoint: "/proc/bus", FSType: "tmpfs", ReadOnly: true},
	{MountPoint: "/proc/kcore", FSType: ProcSubmountDevNullMask, Root: "/null", ReadOnly: true},
	{MountPoint: "/proc/keys", FSType: ProcSubmountDevNullMask, Root: "/null", ReadOnly: true},
	{MountPoint: "/proc/sched_debug", FSType: ProcSubmountDevNullMask, Root: "/null", ReadOnly: true},
	{MountPoint: "/proc/scsi", FSType: "tmpfs", ReadOnly: true},
	{MountPoint: "/proc/sys", FSType: "proc", Root: "/sys", ReadOnly: true},
	{MountPoint: "/proc/sysrq-trigger", FSType: ProcSubmountDevNullMask, Root: "/null", ReadOnly: true},
	{MountPoint: "/proc/timer_list", FSType: ProcSubmountDevNullMask, Root: "/null", ReadOnly: true},
}

// MergeBaselineProcSubmounts returns the parent-before-child ordered union of
// captured mountinfo /proc submounts and BaselineProcSubmountSpecs, ensuring
// /proc/sys is always marked ReadOnly.
func MergeBaselineProcSubmounts(captured []ProcSubmountSpec) []ProcSubmountSpec {
	byPath := make(map[string]ProcSubmountSpec, len(captured)+len(BaselineProcSubmountSpecs))
	for _, spec := range captured {
		mp := filepath.Clean(strings.TrimSpace(spec.MountPoint))
		if !strings.HasPrefix(mp, "/proc/") || mp == "/proc" {
			continue
		}
		spec.MountPoint = mp
		if mp == "/proc/sys" {
			spec.FSType = "proc"
			spec.ReadOnly = true
		}
		byPath[mp] = spec
	}
	for _, base := range BaselineProcSubmountSpecs {
		if existing, ok := byPath[base.MountPoint]; ok {
			if base.MountPoint == "/proc/sys" {
				existing.FSType = "proc"
				existing.ReadOnly = true
				byPath[base.MountPoint] = existing
			} else if base.FSType == ProcSubmountDevNullMask {
				// Upgrade OCI readonlyPaths file entries (such as /proc/sysrq-trigger
				// mounted as ro proc by containerd) to the baseline /dev/null mask so
				// applyProcSubmount and VerifyProcSubmounts agree on mask semantics.
				byPath[base.MountPoint] = base
			} else if base.ReadOnly && !existing.ReadOnly {
				existing.ReadOnly = true
				byPath[base.MountPoint] = existing
			}
			continue
		}
		byPath[base.MountPoint] = base
	}
	merged := make([]ProcSubmountSpec, 0, len(byPath))
	for _, spec := range byPath {
		merged = append(merged, spec)
	}
	sortProcSubmountSpecs(merged)
	return merged
}

func sortProcSubmountSpecs(specs []ProcSubmountSpec) {
	slices.SortFunc(specs, func(a, b ProcSubmountSpec) int {
		da := strings.Count(a.MountPoint, "/")
		db := strings.Count(b.MountPoint, "/")
		if da != db {
			return cmp.Compare(da, db)
		}
		return cmp.Compare(a.MountPoint, b.MountPoint)
	})
}

// ProcSubmountSpec describes a mount strictly beneath /proc/ (such as OCI
// readonlyPaths like /proc/sys or maskedPaths like /proc/kcore and /proc/acpi)
// so it can be re-applied after mounting a fresh procfs for a nested restored
// PID namespace.
type ProcSubmountSpec struct {
	MountPoint string
	FSType     string
	Root       string
	ReadOnly   bool
}

// ParseProcSubmounts extracts and orders all submounts strictly beneath /proc/
// from a mountinfo stream so parent paths precede deeper paths.
func ParseProcSubmounts(r io.Reader) ([]ProcSubmountSpec, error) {
	infos, err := mountinfo.GetMountsFromReader(r, nil)
	if err != nil {
		return nil, fmt.Errorf("parse mountinfo for /proc submounts: %w", err)
	}
	seen := make(map[string]int, len(infos))
	var specs []ProcSubmountSpec
	for _, info := range infos {
		mp := filepath.Clean(strings.TrimSpace(info.Mountpoint))
		if !strings.HasPrefix(mp, "/proc/") || mp == "/proc" {
			continue
		}
		spec := ProcSubmountSpec{
			MountPoint: mp,
			FSType:     info.FSType,
			Root:       info.Root,
			ReadOnly:   slices.Contains(strings.Split(info.Options, ","), "ro") || slices.Contains(strings.Split(info.VFSOptions, ","), "ro"),
		}
		if idx, exists := seen[mp]; exists {
			// Keep the topmost (last in mountinfo) mount definition at mp.
			specs[idx] = spec
			continue
		}
		seen[mp] = len(specs)
		specs = append(specs, spec)
	}
	slices.SortFunc(specs, func(a, b ProcSubmountSpec) int {
		da := strings.Count(a.MountPoint, "/")
		db := strings.Count(b.MountPoint, "/")
		if da != db {
			return cmp.Compare(da, db)
		}
		return cmp.Compare(a.MountPoint, b.MountPoint)
	})
	return specs, nil
}

// IsRestoredProcAligned reports whether the procfs mounted at
// <procRoot>/<workloadHostPID>/root/proc belongs to the same PID namespace as
// <procRoot>/<workloadHostPID>/ns/pid.
func IsRestoredProcAligned(procRoot string, workloadHostPID int) (bool, error) {
	if workloadHostPID <= 0 {
		return false, fmt.Errorf("invalid workload host PID %d", workloadHostPID)
	}
	pidDir := filepath.Join(procRoot, strconv.Itoa(workloadHostPID))
	targetPidNS, err := os.Stat(filepath.Join(pidDir, "ns", "pid"))
	if err != nil {
		return false, fmt.Errorf("stat workload pid namespace: %w", err)
	}
	mountedProcPidNS, err := os.Stat(filepath.Join(pidDir, "root", "proc", "1", "ns", "pid"))
	if err != nil {
		return false, nil
	}
	return os.SameFile(targetPidNS, mountedProcPidNS), nil
}

// EnsureRestoredProcAligned checks whether the restored workload's /proc mount
// matches its active PID namespace, and if not, invokes nsrestore
// --fixup-restored-proc inside the restored workload's mount and PID namespaces
// with the workload's leaf container cgroup and host cgroup root FD so all
// tasks in the container cgroup and non-self sibling pod-slice leaf cgroups are
// frozen (cgroup.events frozen=1) throughout procfs assembly and mask
// verification, with a host-side thaw recovery guard ensuring a crashed or
// SIGKILLed child helper can never leave any Pod container or sandbox scope
// wedged in frozen=1.
func EnsureRestoredProcAligned(
	ctx context.Context,
	procRoot string,
	workloadHostPID int,
	nsrestoreBinaryPath string,
	log logr.Logger,
) (retErr error) {
	aligned, err := IsRestoredProcAligned(procRoot, workloadHostPID)
	if err != nil {
		return err
	}
	if aligned {
		log.V(1).Info("Restored workload /proc already matches active PID namespace", "workload_host_pid", workloadHostPID)
		return nil
	}

	pidDir := filepath.Join(procRoot, strconv.Itoa(workloadHostPID))
	cgroupData, cgReadErr := os.ReadFile(filepath.Join(pidDir, "cgroup"))
	if cgReadErr != nil {
		return fmt.Errorf("read workload cgroup for /proc alignment: %w", cgReadErr)
	}
	cgroupRoot, cgParseErr := parseUnifiedCgroupData(cgroupData, filepath.Join(pidDir, "cgroup"))
	if cgParseErr != nil {
		return fmt.Errorf("parse workload cgroup for /proc alignment: %w", cgParseErr)
	}
	if _, vErr := ValidateContainerLeafCgroupForKill(cgroupRoot); vErr != nil {
		return fmt.Errorf("validate workload leaf cgroup %q for /proc alignment: %w", cgroupRoot, vErr)
	}

	hostCgFile, cgOpenErr := os.Open(hostCgroupRootForProcFixup)
	if cgOpenErr != nil {
		return fmt.Errorf("open host cgroup root %s for /proc alignment: %w", hostCgroupRootForProcFixup, cgOpenErr)
	}
	defer hostCgFile.Close()

	snapshottedPreFrozen, snapErr := SnapshotPreFrozenSiblingPodLeafCgroupsAtFD(int(hostCgFile.Fd()), cgroupRoot)
	if snapErr != nil {
		return fmt.Errorf("snapshot pre-frozen sibling cgroups for /proc alignment: %w", snapErr)
	}
	preFrozenSiblings, freezeMarkerPath, markerErr := persistOrReuseFrozenPodSliceMarker(
		FrozenPodSlicesMarkerDir,
		cgroupRoot,
		snapshottedPreFrozen,
		log,
	)
	if markerErr != nil {
		return fmt.Errorf("persist frozen pod-slice recovery marker for /proc alignment: %w", markerErr)
	}

	mountNS, err := os.Open(filepath.Join(pidDir, "ns", "mnt"))
	if err != nil {
		if freezeMarkerPath != "" {
			_ = os.Remove(freezeMarkerPath)
		}
		return fmt.Errorf("open workload mount namespace for /proc alignment: %w", err)
	}
	defer mountNS.Close()

	cmd, closeFiles, err := procFixupCommandInNamespacesFunc(
		ctx,
		workloadHostPID,
		mountNS,
		filepath.Join(pidDir, "root"),
		nsrestoreBinaryPath,
	)
	if err != nil {
		if freezeMarkerPath != "" {
			_ = os.Remove(freezeMarkerPath)
		}
		return fmt.Errorf("prepare /proc alignment namespace command: %w", err)
	}
	defer closeFiles()

	hostCgFD := 3 + len(cmd.ExtraFiles)
	cmd.ExtraFiles = append(cmd.ExtraFiles, hostCgFile)
	cmd.Args = append(cmd.Args,
		"--fixup-restored-proc",
		"--cgroup-root", cgroupRoot,
		"--host-cgroup-fd", strconv.Itoa(hostCgFD),
	)

	defer func() {
		if retErr != nil {
			if kErr := KillContainerCgroupAtFD(int(hostCgFile.Fd()), cgroupRoot); kErr != nil {
				log.Error(kErr, "Failed to kill workload container cgroup after /proc alignment failure", "cgroup_root", cgroupRoot)
			}
		}
		if tErr := ThawPodSliceLeafCgroupsAtFD(int(hostCgFile.Fd()), cgroupRoot, preFrozenSiblings); tErr != nil {
			if retErr == nil {
				_ = KillContainerCgroupAtFD(int(hostCgFile.Fd()), cgroupRoot)
				retErr = fmt.Errorf("thaw pod slice leaf cgroups after /proc alignment: %w", tErr)
			} else {
				log.Error(tErr, "Failed to thaw pod slice leaf cgroups during /proc alignment recovery", "cgroup_root", cgroupRoot)
			}
		} else if freezeMarkerPath != "" {
			_ = os.Remove(freezeMarkerPath)
		}
	}()

	out, runErr := cmd.CombinedOutput()
	if runErr != nil {
		return fmt.Errorf("nsrestore --fixup-restored-proc failed for host PID %d: %w (output: %s)",
			workloadHostPID, runErr, strings.TrimSpace(string(out)))
	}

	afterAligned, checkErr := IsRestoredProcAligned(procRoot, workloadHostPID)
	if checkErr != nil {
		return fmt.Errorf("verify /proc alignment after fixup: %w", checkErr)
	}
	if !afterAligned {
		return fmt.Errorf("restored workload /proc PID namespace still mismatched after fixup for host PID %d", workloadHostPID)
	}
	log.Info("Aligned restored workload /proc mount with nested PID namespace for multi-hop checkpointing",
		"workload_host_pid", workloadHostPID)
	return nil
}

// FixupRestoredProcOptions configures frozen-cgroup /proc alignment inside the
// restored workload's mount and PID namespaces.
type FixupRestoredProcOptions struct {
	CgroupRoot    string
	HostCgroup    *os.File
	HostCgroupDir string
	FreezeTimeout time.Duration
}

// ExpectedProcSubmount pairs a required /proc submount or mask with whether the
// target entry in the newly mounted procfs is a directory or a non-directory file.
type ExpectedProcSubmount struct {
	Spec  ProcSubmountSpec
	IsDir bool
}

// VerifyProcSubmounts verifies that every expected pre-fixup and baseline /proc
// submount or mask is present in actual (parsed from post-attach mountinfo) and
// enforces read-only or masked semantics before the container cgroup is unfrozen.
func VerifyProcSubmounts(actual []ProcSubmountSpec, expected []ExpectedProcSubmount) error {
	byMP := make(map[string]ProcSubmountSpec, len(actual))
	for _, spec := range actual {
		byMP[filepath.Clean(spec.MountPoint)] = spec
	}
	for _, req := range expected {
		mp := filepath.Clean(req.Spec.MountPoint)
		got, ok := byMP[mp]
		if !ok {
			return fmt.Errorf("missing required /proc submount or mask %s in post-fixup mountinfo", mp)
		}
		if mp == "/proc/sys" {
			if got.FSType != "proc" {
				return fmt.Errorf("unexpected fstype %q at %s in post-fixup mountinfo, want proc", got.FSType, mp)
			}
			if !got.ReadOnly {
				return fmt.Errorf("required read-only /proc submount %s is mounted writable in post-fixup mountinfo", mp)
			}
			continue
		}
		if req.Spec.FSType == "proc" {
			if got.FSType == "proc" {
				if req.Spec.ReadOnly && !got.ReadOnly {
					return fmt.Errorf("required read-only /proc submount %s is mounted writable in post-fixup mountinfo", mp)
				}
				continue
			}
			// If a non-/proc/sys proc submount (e.g. from OCI readonlyPaths) was
			// replaced by a stricter read-only tmpfs directory mask or /dev/null
			// file mask, verify it against the mask invariants below.
		}
		if req.IsDir {
			if got.FSType != "tmpfs" || !got.ReadOnly {
				return fmt.Errorf("directory mask %s is not mounted as read-only tmpfs in post-fixup mountinfo (fstype=%q ro=%t)", mp, got.FSType, got.ReadOnly)
			}
			continue
		}
		if got.FSType == "proc" {
			return fmt.Errorf("file mask %s remained an unmasked procfs entry in post-fixup mountinfo", mp)
		}
		if !got.ReadOnly && got.Root != "/null" && got.Root != "/dev/null" {
			return fmt.Errorf("file mask %s is neither read-only nor backed by /dev/null in post-fixup mountinfo (fstype=%q root=%q ro=%t)", mp, got.FSType, got.Root, got.ReadOnly)
		}
	}
	return nil
}

func isOffTreeUnsupportedErr(err error) bool {
	return errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EPERM) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EOPNOTSUPP)
}

type procFixupHooks struct {
	isAlreadyAligned        func() bool
	openMountInfo           func() (io.ReadCloser, error)
	isolateProcPropagation  func() error
	tryOffTreeAssemble      func(specs []ProcSubmountSpec) (mntFD int, expected []ExpectedProcSubmount, err error)
	detachOldProc           func() error
	attachOffTreeProc       func(mntFD int) error
	mountFreshProcFallback  func(mntFD int) error
	applyFallbackSubmounts  func(specs []ProcSubmountSpec) ([]ExpectedProcSubmount, error)
	verifyPIDNamespaceMatch func() error
}

func defaultProcFixupHooks() procFixupHooks {
	return procFixupHooks{
		isAlreadyAligned: func() bool {
			selfNS, err := os.Stat("/proc/self/ns/pid")
			if err != nil {
				return false
			}
			pid1NS, err1 := os.Stat("/proc/1/ns/pid")
			return err1 == nil && os.SameFile(selfNS, pid1NS)
		},
		openMountInfo: func() (io.ReadCloser, error) {
			return os.Open("/proc/self/mountinfo")
		},
		isolateProcPropagation: func() error {
			return unix.Mount("", "/proc", "", uintptr(unix.MS_REC|unix.MS_PRIVATE), "")
		},
		tryOffTreeAssemble: tryOffTreeProcAssembleReal,
		detachOldProc: func() error {
			if err := unix.Unmount("/proc", unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW); err != nil && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.ENOENT) {
				return fmt.Errorf("detach inherited /proc mount: %w", err)
			}
			return nil
		},
		attachOffTreeProc: func(mntFD int) error {
			return unix.MoveMount(mntFD, "", unix.AT_FDCWD, "/proc", unix.MOVE_MOUNT_F_EMPTY_PATH)
		},
		mountFreshProcFallback: func(mntFD int) error {
			if mntFD >= 0 {
				if err := unix.MoveMount(mntFD, "", unix.AT_FDCWD, "/proc", unix.MOVE_MOUNT_F_EMPTY_PATH); err == nil {
					return nil
				} else if !isOffTreeUnsupportedErr(err) {
					return fmt.Errorf("move_mount fresh procfs onto /proc: %w", err)
				}
			}
			procFlags := uintptr(unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)
			if err := unix.Mount("proc", "/proc", "proc", procFlags, ""); err != nil {
				return fmt.Errorf("mount fresh procfs on /proc: %w", err)
			}
			return nil
		},
		applyFallbackSubmounts: applyAttachedProcSubmountsReal,
		verifyPIDNamespaceMatch: func() error {
			afterSelf, err := os.Stat("/proc/self/ns/pid")
			if err != nil {
				return fmt.Errorf("stat /proc/self/ns/pid after remount: %w", err)
			}
			afterPID1, err := os.Stat("/proc/1/ns/pid")
			if err != nil {
				return fmt.Errorf("stat /proc/1/ns/pid after remount: %w", err)
			}
			if !os.SameFile(afterSelf, afterPID1) {
				return fmt.Errorf("/proc/1/ns/pid does not match /proc/self/ns/pid after procfs remount")
			}
			return nil
		},
	}
}

var activeProcFixupHooks = defaultProcFixupHooks()

type offTreeProcSyscalls struct {
	fsopen            func(fsName string, flags int) (int, error)
	fsconfigSetString func(fsfd int, key, value string) error
	fsconfigCreate    func(fsfd int) error
	fsmount           func(fsfd int, flags int, mountAttrs int) (int, error)
	fstatat           func(dirfd int, path string, stat *unix.Stat_t, flags int) error
	openTree          func(dfd int, fileName string, flags uint) (int, error)
	mountSetattr      func(dirfd int, pathname string, flags uint, attr *unix.MountAttr) error
	moveMount         func(fromDirfd int, fromPathName string, toDirfd int, toPathName string, flags int) error
	close             func(fd int) error
}

var defaultOffTreeProcSyscalls = offTreeProcSyscalls{
	fsopen:            unix.Fsopen,
	fsconfigSetString: unix.FsconfigSetString,
	fsconfigCreate:    unix.FsconfigCreate,
	fsmount:           unix.Fsmount,
	fstatat:           unix.Fstatat,
	openTree:          unix.OpenTree,
	mountSetattr:      unix.MountSetattr,
	moveMount:         unix.MoveMount,
	close:             unix.Close,
}

func tryOffTreeProcAssembleReal(specs []ProcSubmountSpec) (mntFD int, expected []ExpectedProcSubmount, retErr error) {
	return tryOffTreeProcAssembleWithOps(specs, defaultOffTreeProcSyscalls)
}

func tryOffTreeProcAssembleWithOps(specs []ProcSubmountSpec, ops offTreeProcSyscalls) (mntFD int, expected []ExpectedProcSubmount, retErr error) {
	fsFD, err := ops.fsopen("proc", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return -1, nil, err
	}
	defer ops.close(fsFD)

	if err := ops.fsconfigCreate(fsFD); err != nil {
		return -1, nil, err
	}
	mntFD, err = ops.fsmount(fsFD, unix.FSMOUNT_CLOEXEC, unix.MOUNT_ATTR_NOSUID|unix.MOUNT_ATTR_NODEV|unix.MOUNT_ATTR_NOEXEC)
	if err != nil {
		return -1, nil, err
	}

	attachedAny := false
	failOffTree := func(err error) (int, []ExpectedProcSubmount, error) {
		// Only return mntFD intact when zero submounts have been attached onto it;
		// if any MoveMount already modified mntFD, close mntFD and return -1 so
		// mountFreshProcFallback(-1) mounts a clean procfs without duplicate layers.
		if !attachedAny && isOffTreeUnsupportedErr(err) {
			return mntFD, nil, err
		}
		_ = ops.close(mntFD)
		return -1, nil, err
	}

	for _, sub := range specs {
		rel := strings.TrimPrefix(filepath.Clean(sub.MountPoint), "/proc/")
		if rel == "" || rel == "/proc" || strings.HasPrefix(rel, "/") {
			continue
		}
		var st unix.Stat_t
		if stErr := ops.fstatat(mntFD, rel, &st, unix.AT_SYMLINK_NOFOLLOW); stErr != nil {
			if errors.Is(stErr, unix.ENOENT) {
				continue
			}
			_ = ops.close(mntFD)
			return -1, nil, fmt.Errorf("fstatat %s on off-tree procfs: %w", sub.MountPoint, stErr)
		}
		isDir := (st.Mode & unix.S_IFMT) == unix.S_IFDIR
		expected = append(expected, ExpectedProcSubmount{Spec: sub, IsDir: isDir})

		if sub.FSType == "proc" || sub.MountPoint == "/proc/sys" {
			subFD, oErr := ops.openTree(mntFD, rel, uint(unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC|unix.AT_SYMLINK_NOFOLLOW))
			if oErr != nil {
				return failOffTree(oErr)
			}
			if sub.ReadOnly || sub.MountPoint == "/proc/sys" {
				if aErr := ops.mountSetattr(subFD, "", unix.AT_EMPTY_PATH, &unix.MountAttr{
					Attr_set: unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOEXEC,
				}); aErr != nil {
					_ = ops.close(subFD)
					return failOffTree(aErr)
				}
			}
			mErr := ops.moveMount(subFD, "", mntFD, rel, unix.MOVE_MOUNT_F_EMPTY_PATH)
			_ = ops.close(subFD)
			if mErr != nil {
				return failOffTree(mErr)
			}
			attachedAny = true
			continue
		}

		if isDir {
			tmpFS, tErr := ops.fsopen("tmpfs", unix.FSOPEN_CLOEXEC)
			if tErr != nil {
				return failOffTree(tErr)
			}
			_ = ops.fsconfigSetString(tmpFS, "size", "4k")
			_ = ops.fsconfigSetString(tmpFS, "mode", "0755")
			cErr := ops.fsconfigCreate(tmpFS)
			if cErr != nil {
				_ = ops.close(tmpFS)
				return failOffTree(cErr)
			}
			attrFlags := int(unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOEXEC)
			if sub.ReadOnly {
				attrFlags |= unix.MOUNT_ATTR_RDONLY
			}
			tmpMnt, fmErr := ops.fsmount(tmpFS, unix.FSMOUNT_CLOEXEC, attrFlags)
			_ = ops.close(tmpFS)
			if fmErr != nil {
				return failOffTree(fmErr)
			}
			mErr := ops.moveMount(tmpMnt, "", mntFD, rel, unix.MOVE_MOUNT_F_EMPTY_PATH)
			_ = ops.close(tmpMnt)
			if mErr != nil {
				return failOffTree(mErr)
			}
			attachedAny = true
			continue
		}

		nullFD, nErr := ops.openTree(unix.AT_FDCWD, "/dev/null", uint(unix.OPEN_TREE_CLONE|unix.OPEN_TREE_CLOEXEC|unix.AT_SYMLINK_NOFOLLOW))
		if nErr != nil {
			return failOffTree(nErr)
		}
		_ = ops.mountSetattr(nullFD, "", unix.AT_EMPTY_PATH, &unix.MountAttr{
			Attr_set: unix.MOUNT_ATTR_RDONLY | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NOEXEC,
		})
		mErr := ops.moveMount(nullFD, "", mntFD, rel, unix.MOVE_MOUNT_F_EMPTY_PATH)
		_ = ops.close(nullFD)
		if mErr != nil {
			return failOffTree(mErr)
		}
		attachedAny = true
	}
	return mntFD, expected, nil
}

func applyAttachedProcSubmountsReal(specs []ProcSubmountSpec) ([]ExpectedProcSubmount, error) {
	var expected []ExpectedProcSubmount
	for _, sub := range specs {
		fi, err := os.Lstat(sub.MountPoint)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("lstat %s on fresh /proc: %w", sub.MountPoint, err)
		}
		expected = append(expected, ExpectedProcSubmount{Spec: sub, IsDir: fi.IsDir()})
		if err := applyProcSubmount(sub); err != nil {
			return nil, fmt.Errorf("apply /proc submount %s: %w", sub.MountPoint, err)
		}
	}
	return expected, nil
}

// FixupRestoredProcInNamespace aligns /proc using default options when invoked
// without explicit cgroup flags.
func FixupRestoredProcInNamespace(log logr.Logger) error {
	return FixupRestoredProcWithOptions(context.Background(), FixupRestoredProcOptions{
		HostCgroupDir: HostCgroupPath,
		FreezeTimeout: DefaultCgroupFreezeTimeout,
	}, log)
}

// FixupRestoredProcWithOptions runs inside the restored workload's mount, PID,
// IPC, UTS, and network namespaces (via nsenter -m -u -i -n -p --root=...).
// It freezes the container leaf cgroup synchronously (polling cgroup.events for
// frozen 1), feature-detects off-tree fsopen/fsmount submount masking with an
// automatic under-freeze fallback when the kernel rejects submounts on an
// unattached fsmount tree, and verifies post-attach /proc/self/mountinfo masks
// before unfreezing, triggering container-scoped cgroup.kill on any failure.
func FixupRestoredProcWithOptions(ctx context.Context, opts FixupRestoredProcOptions, log logr.Logger) (retErr error) {
	hooks := activeProcFixupHooks
	if hooks.isAlreadyAligned() {
		log.V(1).Info("/proc already aligned with active PID namespace")
		return nil
	}

	mf, openErr := hooks.openMountInfo()
	if openErr != nil {
		return fmt.Errorf("open /proc/self/mountinfo before /proc alignment: %w", openErr)
	}
	capturedSubmounts, parseErr := ParseProcSubmounts(mf)
	_ = mf.Close()
	if parseErr != nil {
		return fmt.Errorf("parse /proc/self/mountinfo before /proc alignment: %w", parseErr)
	}
	requiredSpecs := MergeBaselineProcSubmounts(capturedSubmounts)

	if strings.TrimSpace(opts.CgroupRoot) == "" {
		return errors.New("refusing /proc alignment without validated target container --cgroup-root")
	}

	killTargetCgroup := func() error {
		if opts.HostCgroup != nil {
			return KillContainerCgroupAtFD(int(opts.HostCgroup.Fd()), opts.CgroupRoot)
		}
		return KillContainerCgroup(opts.HostCgroupDir, opts.CgroupRoot)
	}

	var (
		unfreeze         func() error
		freezeErr        error
		unfreezeSiblings func() error
	)
	if opts.HostCgroup != nil {
		unfreeze, freezeErr = FreezeCgroupAndWaitAtFD(ctx, int(opts.HostCgroup.Fd()), opts.CgroupRoot, opts.FreezeTimeout)
	} else {
		unfreeze, freezeErr = FreezeCgroupAndWait(ctx, opts.HostCgroupDir, opts.CgroupRoot, opts.FreezeTimeout)
	}
	if freezeErr != nil {
		if unfreeze != nil {
			// Freeze was initiated on the container leaf cgroup but did not reach
			// frozen=1 before timeout/cancellation: fail closed via cgroup.kill before
			// clearing cgroup.freeze, without running any mount/umount syscall.
			_ = killTargetCgroup()
			_ = unfreeze()
		}
		return fmt.Errorf("freeze container cgroup for /proc alignment: %w", freezeErr)
	}

	if opts.HostCgroup != nil {
		unfreezeSiblings, freezeErr = FreezeSiblingPodLeafCgroupsAtFD(ctx, int(opts.HostCgroup.Fd()), opts.CgroupRoot, opts.FreezeTimeout)
	} else {
		unfreezeSiblings, freezeErr = FreezeSiblingPodLeafCgroups(ctx, opts.HostCgroupDir, opts.CgroupRoot, opts.FreezeTimeout)
	}
	if freezeErr != nil {
		if unfreezeSiblings != nil {
			_ = unfreezeSiblings()
		}
		_ = killTargetCgroup()
		_ = unfreeze()
		return fmt.Errorf("freeze sibling pod leaf cgroups for /proc alignment: %w", freezeErr)
	}

	frozenActive := true
	defer func() {
		if !frozenActive {
			return
		}
		if retErr != nil {
			if kErr := killTargetCgroup(); kErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("kill container cgroup after /proc alignment failure: %w", kErr))
			}
		}
		if unfreezeSiblings != nil {
			if sErr := unfreezeSiblings(); sErr != nil && retErr == nil {
				retErr = fmt.Errorf("unfreeze sibling pod leaf cgroups after /proc alignment: %w", sErr)
			}
		}
		if uErr := unfreeze(); uErr != nil && retErr == nil {
			_ = killTargetCgroup()
			retErr = uErr
		}
	}()

	// Isolate mount propagation on /proc before detaching so placeholder_mntns
	// (where snapshot-restore-proxy runs) never loses its own /proc mount.
	_ = hooks.isolateProcPropagation()

	var expectedSpecs []ExpectedProcSubmount
	mntFD, offTreeExpected, offTreeErr := hooks.tryOffTreeAssemble(requiredSpecs)
	if offTreeErr == nil {
		defer func() {
			if mntFD >= 0 {
				_ = unix.Close(mntFD)
			}
		}()
		if err := hooks.detachOldProc(); err != nil {
			return err
		}
		attachErr := hooks.attachOffTreeProc(mntFD)
		_ = unix.Close(mntFD)
		mntFD = -1
		if attachErr != nil {
			return fmt.Errorf("move_mount assembled procfs onto /proc: %w", attachErr)
		}
		expectedSpecs = offTreeExpected
	} else if isOffTreeUnsupportedErr(offTreeErr) {
		log.V(1).Info("Off-tree fsmount submount unsupported by kernel; falling back to under-freeze /proc masking",
			"reason", offTreeErr.Error())
		if err := hooks.detachOldProc(); err != nil {
			if mntFD >= 0 {
				_ = unix.Close(mntFD)
			}
			return err
		}
		mountErr := hooks.mountFreshProcFallback(mntFD)
		if mntFD >= 0 {
			_ = unix.Close(mntFD)
			mntFD = -1
		}
		if mountErr != nil {
			return mountErr
		}
		appliedExpected, applyErr := hooks.applyFallbackSubmounts(requiredSpecs)
		if applyErr != nil {
			return applyErr
		}
		expectedSpecs = appliedExpected
	} else {
		if mntFD >= 0 {
			_ = unix.Close(mntFD)
		}
		return fmt.Errorf("assemble off-tree procfs: %w", offTreeErr)
	}

	// Re-read /proc/self/mountinfo while frozen=1 is STILL held and verify every
	// captured + existing baseline submount/mask BEFORE unfreezing!
	postMF, postOpenErr := hooks.openMountInfo()
	if postOpenErr != nil {
		return fmt.Errorf("re-open /proc/self/mountinfo after /proc attach: %w", postOpenErr)
	}
	postSubmounts, postParseErr := ParseProcSubmounts(postMF)
	_ = postMF.Close()
	if postParseErr != nil {
		return fmt.Errorf("parse post-fixup /proc/self/mountinfo: %w", postParseErr)
	}
	if err := VerifyProcSubmounts(postSubmounts, expectedSpecs); err != nil {
		return fmt.Errorf("post-attach /proc mask verification failed: %w", err)
	}
	if err := hooks.verifyPIDNamespaceMatch(); err != nil {
		return err
	}

	frozenActive = false
	var sibUnfreezeErr error
	if unfreezeSiblings != nil {
		sibUnfreezeErr = unfreezeSiblings()
	}
	if uErr := unfreeze(); uErr != nil {
		_ = killTargetCgroup()
		return fmt.Errorf("unfreeze container cgroup after verified /proc alignment: %w", errors.Join(uErr, sibUnfreezeErr))
	}
	if sibUnfreezeErr != nil {
		return fmt.Errorf("unfreeze sibling pod leaf cgroups after verified /proc alignment: %w", sibUnfreezeErr)
	}
	return nil
}

func applyProcSubmount(sub ProcSubmountSpec) error {
	fi, err := os.Lstat(sub.MountPoint)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	if fi.IsDir() {
		if sub.FSType == "proc" || sub.MountPoint == "/proc/sys" {
			if err := unix.Mount(sub.MountPoint, sub.MountPoint, "", uintptr(unix.MS_BIND|unix.MS_REC), ""); err != nil {
				return fmt.Errorf("bind %s: %w", sub.MountPoint, err)
			}
			if sub.ReadOnly || sub.MountPoint == "/proc/sys" {
				roFlags := uintptr(unix.MS_BIND | unix.MS_REMOUNT | unix.MS_RDONLY | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)
				if err := unix.Mount("proc", sub.MountPoint, "", roFlags, ""); err != nil {
					return fmt.Errorf("remount %s ro: %w", sub.MountPoint, err)
				}
			}
			return nil
		}
		// Directory mask (such as /proc/acpi, /proc/asound, /proc/bus, /proc/scsi): mount a tiny read-only tmpfs.
		flags := uintptr(unix.MS_RDONLY | unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC)
		if err := unix.Mount("tmpfs", sub.MountPoint, "tmpfs", flags, "mode=755,size=4k"); err != nil {
			return fmt.Errorf("mask directory %s with tmpfs: %w", sub.MountPoint, err)
		}
		return nil
	}

	// Non-directory mask (such as /proc/kcore, /proc/keys, /proc/timer_list, /proc/sched_debug, /proc/sysrq-trigger):
	// bind-mount /dev/null over the file and enforce read-only mount flags.
	if _, devErr := os.Stat("/dev/null"); devErr != nil {
		return fmt.Errorf("stat /dev/null for masking %s: %w", sub.MountPoint, devErr)
	}
	if err := unix.Mount("/dev/null", sub.MountPoint, "", uintptr(unix.MS_BIND), ""); err != nil {
		return fmt.Errorf("mask file %s with /dev/null: %w", sub.MountPoint, err)
	}
	_ = unix.Mount("", sub.MountPoint, "", uintptr(unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_NOSUID|unix.MS_NOEXEC), "")
	return nil
}
