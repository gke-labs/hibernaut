// SPDX-FileCopyrightText: Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// ParsePodCgroupSlice splits a unified cgroup v2 path into the Kubelet pod
// slice prefix (for example, "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod<uid>.slice")
// and the relative sub-cgroup path beneath that pod slice (for example,
// "system.slice/worker.scope/task" or "cri-containerd-<cid>.scope").
func ParsePodCgroupSlice(cgPath string) (podSlicePath string, relSubPath string, ok bool) {
	trimmed := strings.TrimSpace(cgPath)
	if trimmed == "" || trimmed == "/" {
		return "", "", false
	}
	if !strings.HasPrefix(trimmed, "/") {
		trimmed = "/" + trimmed
	}
	clean := filepath.Clean(trimmed)
	segs := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	sawKubepods := false
	for i, seg := range segs {
		if seg == "kubepods" || seg == "kubepods.slice" {
			sawKubepods = true
		}
		isSystemdPodSlice := strings.HasSuffix(seg, ".slice") &&
			(strings.Contains(seg, "-pod") || strings.HasPrefix(seg, "pod"))
		isCgroupfsPodDir := sawKubepods && strings.HasPrefix(seg, "pod") &&
			len(seg) > 3 && !strings.Contains(seg, ".")
		if isSystemdPodSlice || isCgroupfsPodDir {
			podSlicePath = "/" + strings.Join(segs[:i+1], "/")
			if i+1 < len(segs) {
				relSubPath = strings.Join(segs[i+1:], "/")
			}
			return podSlicePath, relSubPath, true
		}
	}
	return "", "", false
}

// IsSiblingPodSubCgroup reports whether relSubPath (relative to a Kubelet pod
// slice) is a workload-managed sibling sub-cgroup outside the standard CRI
// container scope (such as a delegated systemd scope tree).
func IsSiblingPodSubCgroup(relSubPath string) bool {
	clean, ok := cleanRelativeSubCgroup(relSubPath)
	if !ok {
		return false
	}
	head, _, _ := strings.Cut(clean, "/")
	for _, prefix := range []string{
		"cri-containerd-",
		"crio-",
		"docker-",
		"containerd-",
		"libpod-",
		"pause",
	} {
		if strings.HasPrefix(head, prefix) {
			return false
		}
	}
	return true
}

func cleanRelativeSubCgroup(rel string) (string, bool) {
	trimmed := strings.Trim(strings.TrimSpace(rel), "/")
	if trimmed == "" {
		return "", false
	}
	clean := filepath.Clean(trimmed)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "/") || strings.HasPrefix(clean, "../") {
		return "", false
	}
	return clean, true
}

// MergePodCgroupSlices returns a deduplicated ordered slice of valid Kubelet
// pod slice paths.
func MergePodCgroupSlices(existing []string, additional ...string) []string {
	var out []string
	seen := make(map[string]bool, len(existing)+len(additional))
	add := func(raw string) {
		slicePath, _, ok := ParsePodCgroupSlice(raw)
		if !ok || seen[slicePath] {
			return
		}
		seen[slicePath] = true
		out = append(out, slicePath)
	}
	for _, s := range existing {
		add(s)
	}
	for _, s := range additional {
		add(s)
	}
	return out
}

// InspectPodSliceCgroups inspects the workload process tree at checkpoint time.
// When any process resides in a sibling pod sub-cgroup outside the container's
// CRI scope, it returns the
// cumulative list of Kubelet pod slice paths (including any prior slices
// persisted in /snapshot-control/pod-cgroup-slices across earlier hops) and the
// per-process relative sub-cgroup assignments keyed by innermost namespace PID.
// For standard containers whose processes stay inside the CRI scope, it returns
// (nil, nil).
func InspectPodSliceCgroups(
	procRoot string,
	rootFS string,
	allHostPIDs []int,
	resolveCg func(int) (string, error),
) ([]string, []types.ProcessCgroupManifest) {
	var currentSlices []string
	var entries []types.ProcessCgroupManifest
	seenPID := make(map[int]bool, len(allHostPIDs))

	for _, hostPID := range allHostPIDs {
		cgPath, err := resolveCg(hostPID)
		if err != nil || cgPath == "" {
			continue
		}
		podSlice, relSub, ok := ParsePodCgroupSlice(cgPath)
		if !ok {
			continue
		}
		currentSlices = append(currentSlices, podSlice)
		if !IsSiblingPodSubCgroup(relSub) {
			continue
		}
		cleanRel, valid := cleanRelativeSubCgroup(relSub)
		if !valid {
			continue
		}
		details, err := ReadProcessDetails(procRoot, hostPID)
		if err != nil || details.InnermostPID <= 0 || seenPID[details.InnermostPID] {
			continue
		}
		seenPID[details.InnermostPID] = true
		entries = append(entries, types.ProcessCgroupManifest{
			PID:     details.InnermostPID,
			RelPath: cleanRel,
		})
	}
	if len(entries) == 0 {
		return nil, nil
	}
	slices.SortFunc(entries, func(a, b types.ProcessCgroupManifest) int {
		return cmp.Compare(a.PID, b.PID)
	})

	var historical []string
	if rootFS != "" {
		if raw, err := ReadControlSentinelInRoot(rootFS, podcontract.PodCgroupSlicesFile, 64*1024); err == nil {
			for line := range strings.Lines(string(raw)) {
				historical = append(historical, strings.TrimSpace(line))
			}
		}
	}
	return MergePodCgroupSlices(historical, currentSlices...), entries
}

// ReconcileHostPodSliceCgroups recreates relative sibling sub-cgroups under
// cgroupBase/<newPodSlice> and moves matching host PIDs into their leaf
// cgroup.procs files.
func ReconcileHostPodSliceCgroups(
	cgroupBase string,
	newPodSlice string,
	processCgroups []types.ProcessCgroupManifest,
	innermostToHostPID map[int]int,
) error {
	cleanPodSlice, _, ok := ParsePodCgroupSlice(newPodSlice)
	if !ok {
		return fmt.Errorf("invalid target pod cgroup slice %q", newPodSlice)
	}
	var errs error
	for _, entry := range processCgroups {
		cleanRel, valid := cleanRelativeSubCgroup(entry.RelPath)
		if !valid {
			continue
		}
		targetDir := filepath.Join(cgroupBase, cleanPodSlice, cleanRel)
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			errs = errors.Join(errs, fmt.Errorf("create sub-cgroup %s: %w", targetDir, err))
			continue
		}
		hostPID, found := innermostToHostPID[entry.PID]
		if !found || hostPID <= 0 {
			continue
		}
		procsFile := filepath.Join(targetDir, "cgroup.procs")
		if err := os.WriteFile(procsFile, []byte(strconv.Itoa(hostPID)+"\n"), 0o644); err != nil {
			errs = errors.Join(errs, fmt.Errorf("assign host PID %d (ns PID %d) to %s: %w", hostPID, entry.PID, procsFile, err))
		}
	}
	return errs
}

// PodSliceCgroupStageEnv gates pod-slice cgroup mount staging inside container
// mount namespaces (off by default in v0.1.0).
const PodSliceCgroupStageEnv = "HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE"

// PodSliceCgroupStageEnabled reports whether HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE == "1".
func PodSliceCgroupStageEnabled() bool {
	return os.Getenv(PodSliceCgroupStageEnv) == "1"
}

// RestorePodSliceCgroups reconstructs sibling pod-slice sub-cgroups under the
// replacement pod's Kubelet slice and installs recursive bind-mount aliases
// inside each restored mount namespace so cached prior pod-slice cgroup paths
// resolve cleanly to the new pod slice across single-hop and multi-hop migrations.
// Gated behind HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE=1 (default off in v0.1.0).
func RestorePodSliceCgroups(
	placeholderHostPID int,
	placeholderCgroupRoot string,
	podSlices []string,
	processCgroups []types.ProcessCgroupManifest,
	log logr.Logger,
) error {
	if !PodSliceCgroupStageEnabled() {
		log.V(1).Info("Skipping pod-slice cgroup staging (disabled by default)", "env", PodSliceCgroupStageEnv)
		return nil
	}
	if len(processCgroups) == 0 && len(podSlices) == 0 {
		return nil
	}

	newPodSlice, _, ok := ParsePodCgroupSlice(placeholderCgroupRoot)
	if !ok && placeholderHostPID > 0 {
		if resolvedCg, err := ResolveCgroupRootFromHostPID(placeholderHostPID); err == nil {
			newPodSlice, _, ok = ParsePodCgroupSlice(resolvedCg)
		}
	}
	if !ok {
		return fmt.Errorf("could not resolve target pod cgroup slice from %q", placeholderCgroupRoot)
	}

	treePIDs := ProcessTreePIDs(placeholderHostPID)
	innermostToHostPID := make(map[int]int, len(treePIDs))
	var restoredHostPIDs []int
	for _, hostPID := range treePIDs {
		if hostPID <= 0 || hostPID == placeholderHostPID {
			continue
		}
		restoredHostPIDs = append(restoredHostPIDs, hostPID)
		details, err := ReadProcessDetails(HostProcPath, hostPID)
		if err != nil || details.InnermostPID <= 0 {
			continue
		}
		innermostToHostPID[details.InnermostPID] = hostPID
	}

	if err := ReconcileHostPodSliceCgroups(HostCgroupPath, newPodSlice, processCgroups, innermostToHostPID); err != nil {
		log.Error(err, "Partial failure reconciling host pod-slice sub-cgroups", "new_pod_slice", newPodSlice)
	}

	allSlices := MergePodCgroupSlices(podSlices, newPodSlice)
	if len(allSlices) > 0 && placeholderHostPID > 0 {
		payload := []byte(strings.Join(allSlices, "\n") + "\n")
		if err := WriteControlSentinel(placeholderHostPID, podcontract.PodCgroupSlicesFile, payload); err != nil {
			log.Error(err, "Failed to persist pod-cgroup-slices history", "pod_slices", allSlices)
		}
	}

	var oldSlices []string
	for _, s := range allSlices {
		if s != newPodSlice {
			oldSlices = append(oldSlices, s)
		}
	}
	if len(oldSlices) == 0 {
		return nil
	}

	seenNS := make(map[uint64]bool)
	var mountErrs error
	for _, hostPID := range restoredHostPIDs {
		nsPath := filepath.Join(HostProcPath, strconv.Itoa(hostPID), "ns", "mnt")
		var st unix.Stat_t
		if err := unix.Stat(nsPath, &st); err != nil {
			continue
		}
		if seenNS[st.Ino] {
			continue
		}
		if err := installPodSliceAliasesInMountNS(HostProcPath, hostPID, newPodSlice, oldSlices); err != nil {
			mountErrs = errors.Join(mountErrs, fmt.Errorf("install pod-slice cgroup alias for host PID %d: %w", hostPID, err))
			continue
		}
		seenNS[st.Ino] = true
	}
	if mountErrs == nil {
		log.Info("Installed pod-slice cgroup aliases in restored mount namespaces",
			"new_pod_slice", newPodSlice,
			"aliased_slices", oldSlices,
			"namespaces", len(seenNS),
		)
	}
	return mountErrs
}

type podSliceParentMount struct {
	parentRel         string
	sliceBases        []string
	descendantSubdirs []string
}

type podSliceMountOps struct {
	mountPrivate  func(target string) error
	mountTmpfs    func(target string) error
	rbind         func(src, dst string) error
	unmountDetach func(target string) error
}

var realPodSliceMountOps = podSliceMountOps{
	mountPrivate: func(target string) error {
		return unix.Mount("", target, "", unix.MS_REC|unix.MS_PRIVATE, "")
	},
	mountTmpfs: func(target string) error {
		return unix.Mount("tmpfs", target, "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "size=64k,mode=0755")
	},
	rbind: func(src, dst string) error {
		return unix.Mount(src, dst, "", unix.MS_BIND|unix.MS_REC, "")
	},
	unmountDetach: func(target string) error {
		return unix.Unmount(target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
	},
}

func isStrictCgroupAncestor(ancestor, descendant string) bool {
	anc := filepath.Clean("/" + strings.TrimPrefix(ancestor, "/"))
	desc := filepath.Clean("/" + strings.TrimPrefix(descendant, "/"))
	if anc == desc {
		return false
	}
	if anc == "/" {
		return desc != "/"
	}
	return strings.HasPrefix(desc, anc+"/")
}

func cgroupPathDepth(p string) int {
	clean := strings.Trim(filepath.Clean("/"+strings.TrimPrefix(p, "/")), "/")
	if clean == "" {
		return 0
	}
	return strings.Count(clean, "/") + 1
}

// planPodSliceParentMounts orders parent cgroup directories from shallowest to
// deepest so cross-QoS restores (where an old slice parent is an ancestor of
// the new slice parent or vice versa) never hide deeper mounts or lose access
// to the replacement pod slice.
func planPodSliceParentMounts(newPodSlice string, oldSlices []string) []podSliceParentMount {
	cleanNew := filepath.Clean("/" + strings.TrimPrefix(newPodSlice, "/"))
	newParent := filepath.Dir(cleanNew)
	newBase := filepath.Base(cleanNew)

	byParent := make(map[string][]string)
	var parentOrder []string
	for _, rawOld := range oldSlices {
		cleanOld := filepath.Clean("/" + strings.TrimPrefix(rawOld, "/"))
		if cleanOld == "/" || cleanOld == "." || cleanOld == cleanNew {
			continue
		}
		parent := filepath.Dir(cleanOld)
		base := filepath.Base(cleanOld)
		if _, exists := byParent[parent]; !exists {
			parentOrder = append(parentOrder, parent)
		}
		if !slices.Contains(byParent[parent], base) {
			byParent[parent] = append(byParent[parent], base)
		}
	}
	if len(parentOrder) == 0 {
		return nil
	}

	// If any staged parent is an ancestor of newParent, also stage newParent so
	// /sys/fs/cgroup/<newPodSlice> remains mounted beneath the staged ancestor.
	if _, hasNewParent := byParent[newParent]; !hasNewParent {
		for _, p := range parentOrder {
			if isStrictCgroupAncestor(p, newParent) {
				byParent[newParent] = nil
				parentOrder = append(parentOrder, newParent)
				break
			}
		}
	}

	slices.SortFunc(parentOrder, func(a, b string) int {
		if d := cmp.Compare(cgroupPathDepth(a), cgroupPathDepth(b)); d != 0 {
			return d
		}
		return cmp.Compare(a, b)
	})

	plans := make([]podSliceParentMount, 0, len(parentOrder))
	for _, parentRel := range parentOrder {
		bases := make([]string, 0, 1+len(byParent[parentRel]))
		if parentRel == newParent {
			bases = append(bases, newBase)
		}
		for _, b := range byParent[parentRel] {
			if !slices.Contains(bases, b) {
				bases = append(bases, b)
			}
		}

		var subdirs []string
		for _, otherParent := range parentOrder {
			if !isStrictCgroupAncestor(parentRel, otherParent) {
				continue
			}
			rel, err := filepath.Rel(parentRel, otherParent)
			if err != nil || !filepath.IsLocal(rel) {
				continue
			}
			head, _, _ := strings.Cut(rel, "/")
			if slices.Contains(bases, head) {
				continue
			}
			if !slices.Contains(subdirs, rel) {
				subdirs = append(subdirs, rel)
			}
		}

		plans = append(plans, podSliceParentMount{
			parentRel:         parentRel,
			sliceBases:        bases,
			descendantSubdirs: subdirs,
		})
	}
	return plans
}

func applyPodSliceAliasesInRoot(
	cgroupMount string,
	tempRoot string,
	newPodSlice string,
	oldSlices []string,
	ops podSliceMountOps,
) error {
	plans := planPodSliceParentMounts(newPodSlice, oldSlices)
	if len(plans) == 0 {
		return nil
	}

	realNewSlice := filepath.Join(cgroupMount, newPodSlice)
	if _, err := os.Stat(realNewSlice); err != nil {
		return fmt.Errorf("stat %s inside restored mntns: %w", realNewSlice, err)
	}
	if err := ops.mountPrivate(cgroupMount); err != nil {
		return fmt.Errorf("make %s private: %w", cgroupMount, err)
	}

	_ = os.MkdirAll(tempRoot, 0o1777)

	// Pin realNewSlice at a sibling temporary directory outside cgroupMount
	// before mounting any parent tmpfs so overmounting an ancestor (e.g.
	// cross-QoS Guaranteed -> Burstable) never hides the source slice.
	pinDir, err := os.MkdirTemp(tempRoot, ".hibernaut-cgpin-*")
	if err != nil {
		return fmt.Errorf("create cgroup pin dir: %w", err)
	}
	cleanupPin := func() {
		_ = ops.unmountDetach(pinDir)
		_ = os.Remove(pinDir)
	}
	defer cleanupPin()

	if err := ops.rbind(realNewSlice, pinDir); err != nil {
		return fmt.Errorf("pin %s to %s: %w", realNewSlice, pinDir, err)
	}

	for _, plan := range plans {
		stageDir, err := os.MkdirTemp(tempRoot, ".hibernaut-cgstage-*")
		if err != nil {
			return fmt.Errorf("create staging dir: %w", err)
		}
		cleanupStage := func() {
			_ = ops.unmountDetach(stageDir)
			_ = os.Remove(stageDir)
		}
		if err := ops.mountTmpfs(stageDir); err != nil {
			_ = os.Remove(stageDir)
			return fmt.Errorf("mount staging tmpfs at %s: %w", stageDir, err)
		}
		if err := ops.mountPrivate(stageDir); err != nil {
			cleanupStage()
			return fmt.Errorf("make staging tmpfs private: %w", err)
		}
		for _, sub := range plan.descendantSubdirs {
			subPath := filepath.Join(stageDir, sub)
			if err := os.MkdirAll(subPath, 0o755); err != nil {
				cleanupStage()
				return fmt.Errorf("mkdir staged descendant parent %s: %w", subPath, err)
			}
		}
		for _, base := range plan.sliceBases {
			dst := filepath.Join(stageDir, base)
			if err := os.MkdirAll(dst, 0o755); err != nil {
				cleanupStage()
				return fmt.Errorf("mkdir staged slice %s: %w", dst, err)
			}
			if err := ops.rbind(pinDir, dst); err != nil {
				cleanupStage()
				return fmt.Errorf("rbind pinned slice %s to %s: %w", pinDir, dst, err)
			}
		}

		targetParent := filepath.Join(cgroupMount, plan.parentRel)
		if err := os.MkdirAll(targetParent, 0o755); err != nil {
			cleanupStage()
			return fmt.Errorf("mkdir target cgroup parent %s: %w", targetParent, err)
		}
		if err := ops.rbind(stageDir, targetParent); err != nil {
			cleanupStage()
			return fmt.Errorf("rbind staged parent to %s: %w", targetParent, err)
		}
		cleanupStage()
	}
	return nil
}

func installPodSliceAliasesInMountNS(procRoot string, hostPID int, newPodSlice string, oldSlices []string) error {
	if !PodSliceCgroupStageEnabled() {
		return nil
	}
	nsFile, err := os.Open(filepath.Join(procRoot, strconv.Itoa(hostPID), "ns", "mnt"))
	if err != nil {
		return err
	}
	defer nsFile.Close()

	rootFile, err := os.Open(filepath.Join(procRoot, strconv.Itoa(hostPID), "root"))
	if err != nil {
		return err
	}
	defer rootFile.Close()

	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		if err := unix.Unshare(unix.CLONE_FS); err != nil {
			done <- fmt.Errorf("unshare CLONE_FS: %w", err)
			return
		}
		if err := unix.Setns(int(nsFile.Fd()), unix.CLONE_NEWNS); err != nil {
			done <- fmt.Errorf("setns mnt: %w", err)
			return
		}
		if err := unix.Fchdir(int(rootFile.Fd())); err != nil {
			done <- fmt.Errorf("fchdir container root: %w", err)
			return
		}
		if err := unix.Chroot("."); err != nil {
			done <- fmt.Errorf("chroot container root: %w", err)
			return
		}

		done <- applyPodSliceAliasesInRoot("/sys/fs/cgroup", "/tmp", newPodSlice, oldSlices, realPodSliceMountOps)
	}()
	return <-done
}
