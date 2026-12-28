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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	maxRayProcInspectBytes = 256 * 1024
	rayRuntimeEnvPrefix    = "RAY_RUNTIME_ENV"
	rayJobConfigJSONEnv    = "RAY_JOB_CONFIG_JSON_ENV_VAR"
)

var (
	silentGPUSettleDelay       = 200 * time.Millisecond
	deferredResumeTimeout      = gateOpenConfirmTimeout
	deferredResumePollInterval = 10 * time.Millisecond
	signalProcessFn            = unix.Kill
	getProcessGroupIDFn        = unix.Getpgid
	readHostPIDStateFn         = defaultReadHostPIDState
	rayProcRootFn              = gangProcRoot
)

type gateCheckCacheEntry struct {
	startTime uint64
	st        gate.Status
	mapped    bool
	err       error
}

func (a *HibernautAgent) multiNodeRayActive() bool {
	return a != nil && a.gangMgr != nil && a.gangMgr.rayEnabled
}

func (a *HibernautAgent) verifyRayRestorePodOwnerChain(
	ctx context.Context,
	pod *corev1.Pod,
	target workload.Target,
	smOwnerRefs []metav1.OwnerReference,
	snap string,
) error {
	if !a.multiNodeRayActive() {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Ray multi-node support is disabled for Pod %s/%s",
				snap, pod.Namespace, pod.Name),
		}
	}
	if a.dynClient == nil {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: dynamic client unavailable for Ray Pod %s/%s",
				snap, pod.Namespace, pod.Name),
		}
	}
	rcRef, hasRC := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !hasRC || !strings.HasPrefix(rcRef.APIVersion, "ray.io/") || strings.TrimSpace(rcRef.Name) == "" || rcRef.UID == "" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Ray Pod %s/%s lacks valid RayCluster controller OwnerReference",
				snap, pod.Namespace, pod.Name),
		}
	}
	if strings.TrimSpace(pod.Labels[workload.LabelRayCluster]) != rcRef.Name {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Ray Pod %s/%s %s label does not match owner RayCluster %q",
				snap, pod.Namespace, pod.Name, workload.LabelRayCluster, rcRef.Name),
		}
	}
	slotRootKind, slotRootName, slotGroup, slotIdx, slotOK := workload.ParseRayGangSlotAnnotation(pod.Annotations[gang.AnnGangSlot])
	podGroup := strings.TrimSpace(pod.Labels[workload.LabelRayGroup])
	if !slotOK || slotRootKind != target.WorkloadKind || slotRootName != target.WorkloadName || slotGroup != podGroup {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Ray Pod %s/%s has invalid or mismatched %s annotation",
				snap, pod.Namespace, pod.Name, gang.AnnGangSlot),
		}
	}

	rc, rcErr := a.dynClient.Resource(rayClusterGVR).Namespace(target.Namespace).Get(ctx, rcRef.Name, metav1.GetOptions{})
	if rcErr != nil {
		if apierrors.IsNotFound(rcErr) || apimeta.IsNoMatchError(rcErr) {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: RayCluster %s/%s not found for Pod %s/%s",
					snap, target.Namespace, rcRef.Name, pod.Namespace, pod.Name),
			}
		}
		return fmt.Errorf("lookup RayCluster %s/%s for restore authorization: %w", target.Namespace, rcRef.Name, rcErr)
	}
	if rc == nil || rc.GetUID() == "" || rc.GetUID() != rcRef.UID {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s RayCluster %s/%s UID mismatch",
				snap, pod.Namespace, pod.Name, target.Namespace, rcRef.Name),
		}
	}

	var (
		rootUID k8stypes.UID
		layout  *gang.RayClusterLayout
	)
	if target.WorkloadKind == workload.KindRayJob {
		rjRef, hasRJ := gang.RayClusterOwningRayJobRef(rc)
		if !hasRJ || rjRef.Name != target.WorkloadName || rjRef.UID == "" {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: RayCluster %s/%s lacks controller OwnerReference to RayJob %q",
					snap, target.Namespace, rc.GetName(), target.WorkloadName),
			}
		}
		rj, rjErr := a.dynClient.Resource(rayJobGVR).Namespace(target.Namespace).Get(ctx, rjRef.Name, metav1.GetOptions{})
		if rjErr != nil {
			if apierrors.IsNotFound(rjErr) || apimeta.IsNoMatchError(rjErr) {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: RayJob %s/%s not found for RayCluster %q",
						snap, target.Namespace, rjRef.Name, rc.GetName()),
				}
			}
			return fmt.Errorf("lookup RayJob %s/%s for restore authorization: %w", target.Namespace, rjRef.Name, rjErr)
		}
		if rj == nil || rj.GetUID() == "" || rj.GetUID() != rjRef.UID {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: RayCluster %s/%s RayJob %q UID mismatch",
					snap, target.Namespace, rc.GetName(), rjRef.Name),
			}
		}
		rootUID = rj.GetUID()
		layout, _ = gang.InspectRayJob(rj, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayJob(rj, labelEnabled)
		}
	} else {
		if rc.GetName() != target.WorkloadName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s RayCluster %q does not match target %q",
					snap, pod.Namespace, pod.Name, rc.GetName(), target.WorkloadName),
			}
		}
		rootUID = rc.GetUID()
		layout, _ = gang.InspectRayCluster(rc, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayCluster(rc, labelEnabled)
		}
	}

	if layout == nil {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s layout invalid or unsupported",
				snap, target.WorkloadKind, target.Namespace, target.WorkloadName),
		}
	}
	if !isGangPod(pod) && (layout.Size != 1 || slotIdx != 0 || slotGroup != workload.RayHeadGroupName) {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: non-gang Ray Pod %s/%s may only restore a 0-worker head slot",
				snap, pod.Namespace, pod.Name),
		}
	}
	inRange := false
	for i := range layout.Groups {
		g := &layout.Groups[i]
		if g.Name == slotGroup {
			inRange = slotIdx >= g.Offset && slotIdx < g.Offset+g.Replicas
			break
		}
	}
	if !inRange {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Ray Pod %s/%s slot %d out of range for group %q",
				snap, pod.Namespace, pod.Name, slotIdx, slotGroup),
		}
	}
	for _, ref := range smOwnerRefs {
		if ref.UID == "" {
			continue
		}
		if ref.Kind == target.WorkloadKind && ref.Name == target.WorkloadName && ref.UID == rootUID {
			continue
		}
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s %s UID %q does not match Hibernaut owner %s/%s (%s)",
				snap, pod.Namespace, pod.Name, target.WorkloadKind, rootUID, ref.Kind, ref.Name, ref.UID),
		}
	}
	return nil
}

func (a *HibernautAgent) inspectRayCaptureRoot(
	ctx context.Context,
	pod *corev1.Pod,
	target workload.Target,
) (found, deleting, completed, suspended, crossCluster, purge bool) {
	if !a.multiNodeRayActive() || a.dynClient == nil {
		return false, false, false, false, false, false
	}
	gvr := rayClusterGVR
	if target.WorkloadKind == workload.KindRayJob {
		gvr = rayJobGVR
	}
	obj, err := a.dynClient.Resource(gvr).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return true, false, false, false, false, false
		}
		return false, false, false, false, false, false
	}
	found = true
	deleting = obj.GetDeletionTimestamp() != nil
	if target.WorkloadKind == workload.KindRayJob {
		completed = gang.IsRayJobSucceeded(obj)
	}
	suspended = gang.IsRayRootSuspended(obj)
	if obj.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
		obj.GetLabels()[workload.LabelCrossCluster] == "true" ||
		obj.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
		crossCluster = true
	}
	purge = obj.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true"
	return found, deleting, completed, suspended, crossCluster, purge
}

func (a *HibernautAgent) isRayRootInactiveForCommitFailure(ctx context.Context, pod *corev1.Pod, target workload.Target) bool {
	if !a.multiNodeRayActive() || a.dynClient == nil {
		return true
	}
	gvr := rayClusterGVR
	if target.WorkloadKind == workload.KindRayJob {
		gvr = rayJobGVR
	}
	obj, err := a.dynClient.Resource(gvr).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
	if err != nil || obj == nil || obj.GetDeletionTimestamp() != nil {
		return true
	}
	return gang.IsRayRootSuspended(obj)
}

const defaultGhostFileScanTimeout = 2 * time.Second

type ghostFileViolation struct {
	pid    int
	fd     string
	target string
	size   uint64
	limit  uint32
}

// applyRayGhostLimitOverride returns a shallow copy of cfg with CRIU.GhostLimit raised to at
// least max(512 MiB, min(derived, 4294967295)) from the controller-annotated Ray ghost limit.
// It never mutates cfg and never shrinks the existing default limit.
func applyRayGhostLimitOverride(cfg *types.AgentConfig, pod *corev1.Pod, rayEnabled bool) *types.AgentConfig {
	out, _, err := applyRayGhostLimitOverrideChecked(cfg, pod, rayEnabled)
	if err != nil {
		return cfg
	}
	return out
}

// applyRayGhostLimitOverrideChecked parses and validates AnnGangGhostLimit, returning
// an error on malformed values and reporting whether the parsed value was clamped to
// the uint32 ceiling (4294967295).
func applyRayGhostLimitOverrideChecked(cfg *types.AgentConfig, pod *corev1.Pod, rayEnabled bool) (*types.AgentConfig, bool, error) {
	if !rayEnabled || cfg == nil || pod == nil || pod.Annotations == nil {
		return cfg, false, nil
	}
	raw, exists := pod.Annotations[gang.AnnGangGhostLimit]
	if !exists || strings.TrimSpace(raw) == "" {
		return cfg, false, nil
	}
	parsed, err := gang.ParseRayObjectStoreMemory(raw)
	if err != nil {
		return cfg, false, fmt.Errorf("invalid %s annotation %q: %w", gang.AnnGangGhostLimit, raw, err)
	}
	want, clamped := gang.ClampRayGhostLimitBytes(parsed)
	if want <= cfg.CRIU.GhostLimit {
		return cfg, clamped, nil
	}
	cfgCopy := *cfg
	cfgCopy.CRIU.GhostLimit = want
	return &cfgCopy, clamped, nil
}

// scanDeletedGhostFilesAt inspects /proc/<pid>/fd/* for unlinked regular files
// (excluding /memfd: objects, which CRIU checkpoints outside ghost_limit) whose
// st_size exceeds ghostLimit before freezing the process tree.
func scanDeletedGhostFilesAt(
	procRoot string,
	pids []int,
	ghostLimit uint32,
	deadline time.Time,
	statFn func(string, *unix.Stat_t) error,
) (ghostFileViolation, bool, bool) {
	if ghostLimit == 0 || len(pids) == 0 {
		return ghostFileViolation{}, false, false
	}
	if statFn == nil {
		statFn = unix.Stat
	}
	root := strings.TrimRight(strings.TrimSpace(procRoot), "/")
	if root == "" {
		root = "/proc"
	}
	seen := make(map[int]struct{}, len(pids))
	for _, pid := range pids {
		if pid <= 1 {
			continue
		}
		if _, dup := seen[pid]; dup {
			continue
		}
		seen[pid] = struct{}{}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return ghostFileViolation{}, false, true
		}
		fdDir := filepath.Join(root, strconv.Itoa(pid), "fd")
		entries, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if !deadline.IsZero() && time.Now().After(deadline) {
				return ghostFileViolation{}, false, true
			}
			fdPath := filepath.Join(fdDir, ent.Name())
			target, lErr := os.Readlink(fdPath)
			if lErr != nil || !strings.HasSuffix(target, " (deleted)") || strings.HasPrefix(target, "/memfd:") {
				continue
			}
			var st unix.Stat_t
			if sErr := statFn(fdPath, &st); sErr != nil {
				continue
			}
			if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 0 || st.Size <= 0 {
				continue
			}
			if uint64(st.Size) > uint64(ghostLimit) {
				return ghostFileViolation{
					pid:    pid,
					fd:     ent.Name(),
					target: target,
					size:   uint64(st.Size),
					limit:  ghostLimit,
				}, true, false
			}
		}
	}
	return ghostFileViolation{}, false, false
}

// shouldSkipOrphanEpoll enables CRIU's opt-in orphaned epoll target skip strictly
// for admitted Ray multi-node gang Pods during an active gang cut.
func shouldSkipOrphanEpoll(pod *corev1.Pod, gangManifest *types.GangManifest, rayEnabled bool) bool {
	return rayEnabled && gangManifest != nil && isGangPod(pod) && workload.IsRayClusterMemberPod(pod)
}

// shouldSkipOrphanEpollForPod enables CRIU's opt-in orphaned epoll target skip on
// the per-dump criu swrk subprocess strictly for admitted Ray multi-node gang Pods
// and verified non-gang 0-worker KubeRay head Pods when multiNode.ray.enabled is true.
func (a *HibernautAgent) shouldSkipOrphanEpollForPod(ctx context.Context, pod *corev1.Pod, gangManifest *types.GangManifest) bool {
	rayEnabled := a.multiNodeRayActive()
	if shouldSkipOrphanEpoll(pod, gangManifest, rayEnabled) {
		return true
	}
	if !rayEnabled || gangManifest != nil || isGangPod(pod) || !workload.IsRayClusterMemberPod(pod) {
		return false
	}
	if strings.TrimSpace(pod.Labels[workload.LabelRayNodeType]) != "head" {
		return false
	}
	if a == nil || a.dynClient == nil {
		return false
	}
	rcRef, ok := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !ok || rcRef.UID == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	checkCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rc, err := a.dynClient.Resource(rayClusterGVR).Namespace(pod.Namespace).Get(checkCtx, rcRef.Name, metav1.GetOptions{})
	if err != nil || rc == nil || rc.GetUID() != rcRef.UID {
		return false
	}
	return gang.RayClusterHasZeroWorkers(rc)
}

func (m *gangManager) readGateStatus(pid int) (gate.Status, bool, error) {
	if m.readGateStatusFn != nil {
		return m.readGateStatusFn(pid)
	}
	if m.statusReader == nil {
		return gate.Status{}, false, fmt.Errorf("gate status reader unavailable")
	}
	return m.statusReader.Read(pid)
}

func (m *gangManager) verifySilentGPUPod(
	ctx context.Context,
	pod *corev1.Pod,
	cache map[int]gateCheckCacheEntry,
) (verified bool, deterministic bool, cmdUnmapped bool, reason string) {
	if m == nil || pod == nil {
		return false, true, false, "silent-GPU verification missing gang manager or pod"
	}
	pids, incomplete := m.containerHostPIDsWithStatus(ctx, pod)
	if len(pids) == 0 || incomplete {
		return false, false, false, "container host PIDs missing or incomplete for silent-GPU verification"
	}
	procRoot := rayProcRootFn()
	for _, pid := range pids {
		if pid <= 1 {
			continue
		}
		if detail := detectRayRuntimeEnvLDPreloadOverride(procRoot, pid); detail != "" {
			return false, true, false, fmt.Sprintf("silent-GPU verification refused pid %d: %s", pid, detail)
		}
	}
	filterFn := m.filterCUDAPIDs
	if filterFn == nil {
		log := logr.Discard()
		if m.agent != nil {
			log = m.agent.log
		}
		filterFn = func(c context.Context, all []int) ([]int, error) {
			return cuda.FilterProcessesChecked(c, all, log)
		}
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, false, false, fmt.Sprintf("silent-GPU verification canceled before inspecting CUDA PIDs: %v", ctxErr)
		}
	}
	cudaPIDs, err := filterFn(ctx, pids)
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return false, false, false, fmt.Sprintf("silent-GPU verification canceled while inspecting CUDA PIDs: %v", ctx.Err())
		}
		return false, true, false, fmt.Sprintf("silent-GPU verification failed to inspect CUDA PIDs: %v", err)
	}
	if ctx != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, false, false, fmt.Sprintf("silent-GPU verification canceled while inspecting CUDA PIDs: %v", ctxErr)
		}
	}
	for _, pid := range cudaPIDs {
		if pid <= 1 {
			continue
		}
		var (
			st     gate.Status
			mapped bool
			rErr   error
			cached bool
		)
		startTime, hasStart := readHostPIDStartTimeFn(pid)
		if cache != nil && hasStart {
			if entry, ok := cache[pid]; ok && entry.startTime == startTime {
				st, mapped, rErr = entry.st, entry.mapped, entry.err
				cached = true
			}
		}
		if !cached {
			st, mapped, rErr = m.readGateStatus(pid)
			st.Flags &^= gang.GateFlagSilentGPUVerified
			if cache != nil && hasStart {
				cache[pid] = gateCheckCacheEntry{startTime: startTime, st: st, mapped: mapped, err: rErr}
			}
		}
		if rErr != nil {
			if mapped {
				m.warnUntrustedGateOnce(pod, rErr)
			}
			return false, true, false, fmt.Sprintf("uncovered CUDA pid %d failed trusted gate verification: %v", pid, rErr)
		}
		if !mapped {
			return false, true, false, fmt.Sprintf("uncovered CUDA pid %d does not map trusted %s", pid, gang.GateLibName)
		}
		if st.Flags&gang.GateFlagCmdUnmapped != 0 {
			return false, true, true, fmt.Sprintf("CUDA pid %d failed to map gate command page", pid)
		}
		if st.Flags&gang.GateFlagsUnalignable != 0 {
			return false, true, false, fmt.Sprintf("CUDA pid %d %s", pid, abnormalGateReason(st.Flags&gang.GateFlagsUnalignable, 1))
		}
		if !processEnvironHasGateLibPreload(procRoot, pid) {
			return false, true, false, fmt.Sprintf("uncovered CUDA pid %d lacks %s in LD_PRELOAD", pid, gang.GateLibPath)
		}
	}
	return true, false, false, ""
}

func readBoundedProcFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, maxRayProcInspectBytes))
}

func detectRayRuntimeEnvLDPreloadOverride(procRoot string, pid int) string {
	pidStr := strconv.Itoa(pid)
	if rawEnv, err := readBoundedProcFile(filepath.Join(procRoot, pidStr, "environ")); err == nil {
		for _, entry := range bytes.Split(rawEnv, []byte{0}) {
			if len(entry) == 0 {
				continue
			}
			eq := bytes.IndexByte(entry, '=')
			if eq <= 0 {
				continue
			}
			key := string(entry[:eq])
			val := string(entry[eq+1:])
			if strings.HasPrefix(key, rayRuntimeEnvPrefix) || key == rayJobConfigJSONEnv {
				if valueMentionsLDPreload(val) {
					return fmt.Sprintf("Ray runtime_env env var %s references LD_PRELOAD", key)
				}
			}
		}
	}
	if rawCmd, err := readBoundedProcFile(filepath.Join(procRoot, pidStr, "cmdline")); err == nil {
		args := bytes.Split(rawCmd, []byte{0})
		for i := 0; i < len(args); i++ {
			arg := string(args[i])
			if arg == "--runtime-env" || arg == "--runtime-env-json" {
				if i+1 < len(args) && valueMentionsLDPreload(string(args[i+1])) {
					return fmt.Sprintf("Ray %s argument references LD_PRELOAD", arg)
				}
			} else if val, ok := strings.CutPrefix(arg, "--runtime-env="); ok && valueMentionsLDPreload(val) {
				return "Ray --runtime-env argument references LD_PRELOAD"
			} else if val, ok := strings.CutPrefix(arg, "--runtime-env-json="); ok && valueMentionsLDPreload(val) {
				return "Ray --runtime-env-json argument references LD_PRELOAD"
			}
		}
	}
	return ""
}

func valueMentionsLDPreload(val string) bool {
	if strings.Contains(val, "LD_PRELOAD") {
		return true
	}
	trimmed := strings.TrimSpace(val)
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "\"") {
		var parsed any
		if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
			return jsonValueMentionsLDPreload(parsed)
		}
	}
	return false
}

func jsonValueMentionsLDPreload(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.Contains(x, "LD_PRELOAD")
	case []any:
		for _, item := range x {
			if jsonValueMentionsLDPreload(item) {
				return true
			}
		}
	case map[string]any:
		for k, item := range x {
			if strings.Contains(k, "LD_PRELOAD") || jsonValueMentionsLDPreload(item) {
				return true
			}
		}
	}
	return false
}

func processEnvironHasGateLibPreload(procRoot string, pid int) bool {
	rawEnv, err := readBoundedProcFile(filepath.Join(procRoot, strconv.Itoa(pid), "environ"))
	if err != nil {
		return false
	}
	for _, entry := range bytes.Split(rawEnv, []byte{0}) {
		val, ok := bytes.CutPrefix(entry, []byte("LD_PRELOAD="))
		if !ok {
			continue
		}
		for _, tok := range strings.FieldsFunc(string(val), func(r rune) bool { return r == ':' || r == ' ' || r == '\t' }) {
			if tok == gang.GateLibPath {
				return true
			}
		}
	}
	return false
}

func primaryPodContainerID(pod *corev1.Pod) string {
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return ""
	}
	targetName := pod.Spec.Containers[0].Name
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == targetName {
			return snapshotruntime.StripCRIScheme(cs.ContainerID)
		}
	}
	return ""
}

func (m *gangManager) checkDeferredResumeSkew(pod *corev1.Pod, dir *gang.Directive) {
	if m == nil || pod == nil || dir == nil || dir.OpenDispatchedAtUnixMs <= 0 {
		return
	}
	skew := time.Since(time.UnixMilli(dir.OpenDispatchedAtUnixMs))
	if skew <= gang.DeferredResumeSkewWarnThreshold {
		return
	}
	msg := fmt.Sprintf("Deferred resume open fan-out skew %s exceeded threshold %s for gang %s gen %d",
		skew.Round(time.Millisecond), gang.DeferredResumeSkewWarnThreshold, dir.Gang, dir.Gen)
	if m.agent != nil {
		m.agent.log.Info("Warning: "+msg, "pod", pod.Name, "gang", dir.Gang, "gen", dir.Gen, "skew", skew.String())
	}
	m.emitGangWarning(pod, gang.ReasonResumeSkewHigh, msg)
}

type deferredResumeTargets struct {
	selfPID         int
	selfPGID        int
	placeholderPID  int
	placeholderPGID int
	pids            []int
}

func defaultReadHostPIDState(pid int) (string, bool, error) {
	return readHostPIDStateFromRoots(pid, hostProcRoots())
}

func readHostPIDStateFromRoots(pid int, roots []string) (string, bool, error) {
	if pid <= 0 {
		return "", false, nil
	}
	var lastErr error
	for _, root := range roots {
		raw, err := os.ReadFile(filepath.Join(root, strconv.Itoa(pid), "stat"))
		if err == nil {
			_, state, _, pErr := parseProcStatInfo(string(raw))
			if pErr != nil {
				return "", true, pErr
			}
			if state == "Z" || state == "X" {
				return state, false, nil
			}
			return state, true, nil
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ESRCH) {
			if _, rootErr := os.Stat(filepath.Join(root, "1")); rootErr == nil {
				return "", false, nil
			} else {
				lastErr = rootErr
				continue
			}
		}
		return "", true, err
	}
	if lastErr == nil {
		lastErr = errors.New("no accessible host proc root")
	}
	return "", false, lastErr
}

func (m *gangManager) resolveDeferredResumeTargets(
	ctx context.Context,
	pod *corev1.Pod,
	boundPlaceholderPID int,
	boundPlaceholderStart uint64,
) (deferredResumeTargets, error) {
	if m == nil || pod == nil {
		return deferredResumeTargets{}, fmt.Errorf("missing gang manager or pod for deferred resume")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	selfPID := os.Getpid()
	selfPGID, _ := getProcessGroupIDFn(selfPID)
	placeholderPID := 0
	if boundPlaceholderPID > 1 {
		if boundPlaceholderStart > 0 && readHostPIDStartTimeFn != nil {
			if curStart, ok := readHostPIDStartTimeFn(boundPlaceholderPID); ok && curStart == boundPlaceholderStart {
				placeholderPID = boundPlaceholderPID
			}
		} else {
			placeholderPID = boundPlaceholderPID
		}
	}
	cid := primaryPodContainerID(pod)
	if placeholderPID <= 1 && (cid == "" || m.agent == nil || m.agent.rt == nil) {
		return deferredResumeTargets{}, fmt.Errorf("cannot resolve placeholder PID for deferred resume of pod %s/%s (missing container ID or runtime)", pod.Namespace, pod.Name)
	}
	timeout := deferredResumeTimeout
	if timeout <= 0 {
		timeout = gateOpenConfirmTimeout
	}
	deadline := time.Now().Add(timeout)
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	var lastErr error
	for {
		if err := ctx.Err(); err != nil {
			return deferredResumeTargets{}, err
		}
		if placeholderPID <= 1 {
			p, _, err := m.agent.rt.ResolveContainer(waitCtx, cid)
			if err != nil {
				lastErr = fmt.Errorf("resolve placeholder container %s: %w", cid, err)
			} else if p <= 1 {
				lastErr = fmt.Errorf("resolve placeholder container %s returned invalid host PID %d", cid, p)
			} else {
				placeholderPID = p
			}
		}
		if placeholderPID > 1 {
			placeholderPGID := 0
			if pg, pgErr := getProcessGroupIDFn(placeholderPID); pgErr == nil && pg > 1 {
				placeholderPGID = pg
			}
			pids, incomplete := m.containerHostPIDsWithStatus(waitCtx, pod)
			if incomplete {
				lastErr = fmt.Errorf("container host PID enumeration incomplete for deferred resume (observed=%d)", len(pids))
			} else {
				seen := make(map[int]struct{}, len(pids))
				workloadPIDs := make([]int, 0, len(pids))
				for _, pid := range pids {
					if pid <= 1 || pid == selfPID || pid == placeholderPID {
						continue
					}
					if _, dup := seen[pid]; dup {
						continue
					}
					seen[pid] = struct{}{}
					workloadPIDs = append(workloadPIDs, pid)
				}
				if len(workloadPIDs) > 0 {
					return deferredResumeTargets{
						selfPID:         selfPID,
						selfPGID:        selfPGID,
						placeholderPID:  placeholderPID,
						placeholderPGID: placeholderPGID,
						pids:            workloadPIDs,
					}, nil
				}
				lastErr = fmt.Errorf("no restored workload PIDs found for deferred resume (placeholderPID=%d)", placeholderPID)
			}
		}
		if !time.Now().Before(deadline) || waitCtx.Err() != nil {
			if ctx.Err() != nil {
				return deferredResumeTargets{}, ctx.Err()
			}
			return deferredResumeTargets{}, lastErr
		}
		sleepWithCtx(waitCtx, deferredResumePollInterval)
	}
}

func (m *gangManager) signalAndVerifyDeferredResumeTargets(ctx context.Context, pod *corev1.Pod, targets deferredResumeTargets) error {
	if m == nil || pod == nil {
		return fmt.Errorf("missing gang manager or pod for deferred resume")
	}
	if targets.placeholderPID <= 1 || len(targets.pids) == 0 {
		return fmt.Errorf("invalid deferred resume target set (placeholderPID=%d pids=%d)", targets.placeholderPID, len(targets.pids))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := deferredResumeTimeout
	if timeout <= 0 {
		timeout = gateOpenConfirmTimeout
	}
	deadline := time.Now().Add(timeout)
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	signaledPIDs := make(map[int]struct{}, len(targets.pids))
	exitedPIDs := make(map[int]struct{})
	pendingPGIDs := make(map[int]struct{})
	signaledPGIDs := make(map[int]struct{})
	var lastErr error

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lastErr = nil
		for _, pid := range targets.pids {
			if _, gone := exitedPIDs[pid]; gone {
				continue
			}
			if _, done := signaledPIDs[pid]; !done {
				if err := signalProcessFn(pid, unix.SIGCONT); err == nil {
					signaledPIDs[pid] = struct{}{}
				} else if errors.Is(err, unix.ESRCH) {
					exitedPIDs[pid] = struct{}{}
					continue
				} else if lastErr == nil {
					lastErr = fmt.Errorf("send SIGCONT to deferred workload pid %d: %w", pid, err)
				}
			}
			pgid, pgErr := getProcessGroupIDFn(pid)
			if pgErr == nil {
				if pgid > 1 && pgid != targets.selfPGID && pgid != targets.placeholderPGID {
					if _, done := signaledPGIDs[pgid]; !done {
						pendingPGIDs[pgid] = struct{}{}
					}
				}
			} else if !errors.Is(pgErr, unix.ESRCH) && lastErr == nil {
				lastErr = fmt.Errorf("resolve process group for deferred workload pid %d: %w", pid, pgErr)
			}
		}
		for pgid := range pendingPGIDs {
			if err := signalProcessFn(-pgid, unix.SIGCONT); err == nil {
				signaledPGIDs[pgid] = struct{}{}
				delete(pendingPGIDs, pgid)
			} else if errors.Is(err, unix.ESRCH) {
				delete(pendingPGIDs, pgid)
			} else if lastErr == nil {
				lastErr = fmt.Errorf("send SIGCONT to deferred workload pgid %d: %w", pgid, err)
			}
		}
		if lastErr == nil {
			liveResumed := 0
			var stillStopped []int
			for _, pid := range targets.pids {
				if _, gone := exitedPIDs[pid]; gone {
					continue
				}
				state, alive, sErr := readHostPIDStateFn(pid)
				if sErr != nil {
					if lastErr == nil {
						lastErr = fmt.Errorf("inspect resumed state of deferred workload pid %d: %w", pid, sErr)
					}
					continue
				}
				if !alive {
					exitedPIDs[pid] = struct{}{}
					continue
				}
				if state == "T" {
					stillStopped = append(stillStopped, pid)
					delete(signaledPIDs, pid)
					continue
				}
				liveResumed++
			}
			if lastErr == nil && len(stillStopped) == 0 {
				if liveResumed > 0 && len(signaledPIDs) > 0 {
					if m.agent != nil {
						m.agent.log.Info("Resumed deferred-resume container processes after gang open",
							"pod", pod.Name, "signaledPIDs", len(signaledPIDs), "signaledPGIDs", len(signaledPGIDs), "liveResumed", liveResumed)
					}
					return nil
				}
				return fmt.Errorf("no live restored workload PIDs resumed after SIGCONT during deferred resume")
			}
			if lastErr == nil && len(stillStopped) > 0 {
				lastErr = fmt.Errorf("deferred resume workload PIDs remain stopped (state T): %v", stillStopped)
			}
		}
		if !time.Now().Before(deadline) || waitCtx.Err() != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return lastErr
		}
		sleepWithCtx(waitCtx, deferredResumePollInterval)
	}
}

func (m *gangManager) resumeDeferredContainerPIDs(ctx context.Context, pod *corev1.Pod) error {
	targets, err := m.resolveDeferredResumeTargets(ctx, pod, 0, 0)
	if err != nil {
		return err
	}
	return m.signalAndVerifyDeferredResumeTargets(ctx, pod, targets)
}

var killContainerCgroupFn = snapshotruntime.KillContainerCgroup

func (a *HibernautAgent) killDeferredStoppedContainer(ctx context.Context, pod *corev1.Pod, containerID string) {
	if a == nil {
		return
	}
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var (
		cgRel       string
		initHostPID int
	)
	cid := snapshotruntime.StripCRIScheme(containerID)
	if a.rt != nil && cid != "" && resolveCgroupRootFromHostPIDFn != nil {
		if hostPID, _, err := a.rt.ResolveContainer(killCtx, cid); err == nil && hostPID > 1 {
			initHostPID = hostPID
			cgRel, _ = resolveCgroupRootFromHostPIDFn(hostPID)
		}
	}
	var hostPIDs []int
	if a.gangMgr != nil && pod != nil {
		hostPIDs = a.gangMgr.containerHostPIDs(killCtx, pod)
	}
	capturedPIDs, _ := captureHostPIDIdentitiesWithInit(hostPIDs, initHostPID)
	if a.rt != nil && strings.TrimSpace(containerID) != "" {
		_ = a.rt.TerminateContainer(killCtx, containerID)
	}
	cgroupKilled := false
	if cgRel != "" {
		if relClean, vErr := snapshotruntime.ValidateContainerLeafCgroupForKill(cgRel); vErr == nil {
			cgBase := strings.TrimSpace(hostCgroupRootPath)
			if cgBase == "" || cgBase == snapshotruntime.HostCgroupPath {
				if _, err := os.Stat(filepath.Join("/host/sys/fs/cgroup", relClean)); err == nil {
					cgBase = "/host/sys/fs/cgroup"
				} else {
					cgBase = resolveEffectiveHostCgroupBase(cgRel)
				}
			}
			if killContainerCgroupFn != nil && killContainerCgroupFn(cgBase, cgRel) == nil {
				cgroupKilled = true
			}
		}
	}
	if !cgroupKilled && sigkillHostPIDFn != nil {
		selfPID := os.Getpid()
		for _, entry := range capturedPIDs {
			if entry.pid > 1 && entry.pid != selfPID && entry.startTime > 0 && matchesCapturedHostPID(entry, cgRel) {
				_ = sigkillHostPIDFn(entry.pid)
			}
		}
	}
}
