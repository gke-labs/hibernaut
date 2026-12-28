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

package main

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) eventRefsForPod(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) []events.ObjectRef {
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, events.RefFromPod(pod))
	}
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		for _, or := range sm.GetOwnerReferences() {
			refs = append(refs, events.ObjectRef{
				APIVersion: or.APIVersion,
				Kind:       or.Kind,
				Namespace:  sm.GetNamespace(),
				Name:       or.Name,
				UID:        or.UID,
			})
		}
		return refs
	}
	if pod != nil && a != nil && a.dynClient != nil {
		if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
			if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
				refs = append(refs, events.RefFromUnstructured(fetched, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				for _, or := range fetched.GetOwnerReferences() {
					refs = append(refs, events.ObjectRef{
						APIVersion: or.APIVersion,
						Kind:       or.Kind,
						Namespace:  fetched.GetNamespace(),
						Name:       or.Name,
						UID:        or.UID,
					})
				}
			}
		}
	}
	return refs
}

func podHostNamespacesDetail(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	var shared []string
	if pod.Spec.HostNetwork {
		shared = append(shared, "hostNetwork=true")
	}
	if pod.Spec.HostPID {
		shared = append(shared, "hostPID=true")
	}
	if pod.Spec.HostIPC {
		shared = append(shared, "hostIPC=true")
	}
	return strings.Join(shared, ", ")
}

func (a *HibernautAgent) effectiveAllowedRuntimeClasses() []string {
	if a == nil {
		return nil
	}
	return a.allowedRuntimeClasses
}

func (a *HibernautAgent) podRequiresSecurityBypass(pod *corev1.Pod) (bool, string) {
	if a.multiNodeRayActive() && (isGangPod(pod) || workload.IsStampedRayHeadSlotPod(pod)) && workload.IsRayClusterMemberPod(pod) {
		return workload.PodRequiresSecurityBypassAllowingRayTmp(pod)
	}
	return workload.PodRequiresSecurityBypass(pod)
}

func (a *HibernautAgent) isUnsupportedPod(pod *corev1.Pod) bool {
	return isUnsupportedAgentPodWithChecks(pod, a.effectiveAllowedRuntimeClasses(), a.podRequiresSecurityBypass)
}

func isUnsupportedAgentPod(pod *corev1.Pod) bool {
	return isUnsupportedAgentPodWithAllowedRuntimes(pod, nil)
}

func isUnsupportedAgentPodWithAllowedRuntimes(pod *corev1.Pod, allowedRuntimeClasses []string) bool {
	return isUnsupportedAgentPodWithChecks(pod, allowedRuntimeClasses, workload.PodRequiresSecurityBypass)
}

func isUnsupportedAgentPodWithChecks(pod *corev1.Pod, allowedRuntimeClasses []string, securityBypassFn func(*corev1.Pod) (bool, string)) bool {
	if pod == nil {
		return false
	}
	if isSlurm, _ := workload.IsSlurmPod(pod); isSlurm {
		return true
	}
	if podHostNamespacesDetail(pod) != "" {
		return true
	}
	if isPriv, _ := workload.HasPrivilegedContainer(pod); isPriv {
		return true
	}
	if securityBypassFn == nil {
		securityBypassFn = workload.PodRequiresSecurityBypass
	}
	if bypass, _ := securityBypassFn(pod); bypass {
		return true
	}
	if unsupRC, _ := workload.PodHasUnsupportedRuntimeClass(pod, allowedRuntimeClasses); unsupRC {
		return true
	}
	return false
}

func (a *HibernautAgent) shouldLogUnsupportedAgentPod(pod *corev1.Pod, phase string) bool {
	if a == nil || pod == nil {
		return false
	}
	if phase != "reconcile" && phase != "capture-intent" {
		return true
	}
	podID := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	key := podID + "|" + phase
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if len(a.loggedUnsupportedPods) > 512 {
		clear(a.loggedUnsupportedPods)
	}
	if last, seen := a.loggedUnsupportedPods[key]; seen && now.Sub(last) < time.Hour {
		return false
	}
	a.loggedUnsupportedPods[key] = now
	return true
}

func (a *HibernautAgent) emitUnsupportedPodWarningEventOnce(pod *corev1.Pod, reason, message string) {
	if a == nil || a.clientset == nil || pod == nil || strings.TrimSpace(reason) == "" {
		return
	}
	podID := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	key := "event|" + podID + "|" + reason
	now := time.Now()
	a.mu.Lock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if len(a.loggedUnsupportedPods) > 512 {
		clear(a.loggedUnsupportedPods)
	}
	if last, seen := a.loggedUnsupportedPods[key]; seen && now.Sub(last) < time.Hour {
		a.mu.Unlock()
		return
	}
	a.loggedUnsupportedPods[key] = now
	a.mu.Unlock()

	evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reason, message,
		a.eventRefsForPod(evCtx, pod, nil)...)
}

func (a *HibernautAgent) refuseUnsupportedAgentPod(pod *corev1.Pod, phase string) bool {
	if pod == nil {
		return false
	}
	if isSlurm, detail := workload.IsSlurmPod(pod); isSlurm {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported Slurm pod in defense-in-depth preflight; agent performs no Slurm action",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"detail", detail,
			)
		}
		return true
	}
	if hostDetail := podHostNamespacesDetail(pod); hostDetail != "" {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported host-namespace pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"detail", hostDetail,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonHostNamespaceUnsupported,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s sharing host namespaces (%s)", pod.Namespace, pod.Name, hostDetail))
		return true
	}
	if isPriv, cname := workload.HasPrivilegedContainer(pod); isPriv {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported privileged container pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"container", cname,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonPrivilegedUnsupported,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s running privileged container %q", pod.Namespace, pod.Name, cname))
		return true
	}
	if bypass, reason := a.podRequiresSecurityBypass(pod); bypass {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported security-bypass pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"reason", reason,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonUnsupportedWorkload,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s: %s", pod.Namespace, pod.Name, reason))
		return true
	}
	if unsupRC, reason := workload.PodHasUnsupportedRuntimeClass(pod, a.effectiveAllowedRuntimeClasses()); unsupRC {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported runtimeClassName pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"reason", reason,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s: %s", pod.Namespace, pod.Name, reason))
		return true
	}
	return false
}

func regularSentinelExists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	f := os.NewFile(uintptr(fd), path)
	if f == nil {
		_ = unix.Close(fd)
		return false
	}
	defer f.Close()
	info, sErr := f.Stat()
	return sErr == nil && info.Mode().IsRegular()
}

func parseSelfCgroupRelPaths(raw string) []string {
	var out []string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		first := strings.IndexByte(line, ':')
		if first < 0 {
			continue
		}
		rest := line[first+1:]
		second := strings.IndexByte(rest, ':')
		if second < 0 {
			continue
		}
		cgPath := strings.TrimSpace(rest[second+1:])
		cgPath = strings.TrimSuffix(cgPath, " (deleted)")
		norm := normalizeCgroupRelPath(cgPath)
		if norm != "" && norm != "." && !slices.Contains(out, norm) {
			out = append(out, norm)
		}
	}
	return out
}

func isSafeTargetContainerCgroup(cgRel string) bool {
	trimmed := strings.TrimSpace(cgRel)
	if trimmed == "" || trimmed == "/" || trimmed == "." {
		return false
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	norm := normalizeCgroupRelPath(trimmed)
	if norm == "" || norm == "." {
		return false
	}
	hostRoot := filepath.Clean(strings.TrimSpace(hostCgroupRootPath))
	if hostRoot == "" || hostRoot == "." {
		return false
	}
	fullTarget := filepath.Clean(filepath.Join(hostRoot, norm))
	if fullTarget == hostRoot || !strings.HasPrefix(fullTarget, hostRoot+string(filepath.Separator)) {
		return false
	}
	selfPath := strings.TrimSpace(agentSelfCgroupFilePath)
	if selfPath != "" {
		if rawSelf, err := os.ReadFile(selfPath); err == nil {
			for _, selfRel := range parseSelfCgroupRelPaths(string(rawSelf)) {
				if norm == selfRel || strings.HasPrefix(selfRel, norm+"/") {
					return false
				}
			}
		}
	}
	return true
}

func (a *HibernautAgent) forceKillUnsafeCheckpointedContainer(ctx context.Context, pod *corev1.Pod, containerID string, checkpointErr error) {
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()

	hostPID := 0
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(killCtx, containerID); rErr == nil && pid > 0 {
			hostPID = pid
		}
	}
	if hostPID > 0 && resolveCgroupRootFromHostPIDFn != nil {
		if cgRel, cgErr := resolveCgroupRootFromHostPIDFn(hostPID); cgErr == nil && strings.TrimSpace(cgRel) != "" {
			if isSafeTargetContainerCgroup(cgRel) {
				freezePath := filepath.Join(hostCgroupRootPath, normalizeCgroupRelPath(cgRel), "cgroup.freeze")
				if wErr := os.WriteFile(freezePath, []byte("0"), 0o644); wErr != nil && !os.IsNotExist(wErr) {
					a.log.Error(wErr, "Best-effort cgroup unfreeze failed before force-terminating container",
						"pod", podName, "containerID", containerID, "freezePath", freezePath)
				}
			} else {
				a.log.Info("Refusing cgroup.freeze write for unsafe or self/ancestor target cgroup",
					"pod", podName, "containerID", containerID, "cgroupRel", cgRel)
			}
		}
	}
	if a.rt != nil && containerID != "" {
		if termErr := a.rt.TerminateContainer(killCtx, containerID); termErr != nil {
			a.log.Error(termErr, "Runtime TerminateContainer failed after unsafe checkpoint failure",
				"pod", podName, "containerID", containerID)
		}
	}
	if hostPID > 0 && sigkillHostPIDFn != nil {
		if kErr := sigkillHostPIDFn(hostPID); kErr != nil && kErr != syscall.ESRCH {
			a.log.Error(kErr, "Direct SIGKILL to container init PID failed after unsafe checkpoint failure",
				"pod", podName, "hostPID", hostPID)
		}
	}
	a.log.Info("Force-terminated container after unsafe checkpoint failure",
		"pod", podName,
		"containerID", containerID,
		"hostPID", hostPID,
		"checkpointErr", checkpointErr,
	)
}

type capturedHostPID struct {
	pid       int
	startTime uint64
	cgroupRel string
	isInit    bool
}

func normalizeCgroupRelPath(rel string) string {
	return strings.Trim(strings.TrimSpace(rel), "/")
}

func defaultReadHostPIDStartTime(pid int) (uint64, bool) {
	if pid <= 0 {
		return 0, false
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	var candidates []string
	if procRoot != "" {
		candidates = append(candidates, filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	}
	candidates = append(candidates, filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	for _, statPath := range candidates {
		rawBytes, err := os.ReadFile(statPath)
		if err != nil {
			continue
		}
		raw := string(rawBytes)
		lastParen := strings.LastIndexByte(raw, ')')
		if lastParen < 0 || lastParen+1 >= len(raw) {
			continue
		}
		// In /proc/<pid>/stat, field 3 (state) is fields[0] after ')', so field 22 (starttime) is fields[19].
		fields := strings.Fields(raw[lastParen+1:])
		if len(fields) <= 19 {
			continue
		}
		st, pErr := strconv.ParseUint(fields[19], 10, 64)
		if pErr == nil && st > 0 {
			return st, true
		}
	}
	return 0, false
}

func captureHostPIDIdentitiesWithInit(pids []int, initHostPID int) ([]capturedHostPID, bool) {
	if len(pids) == 0 && initHostPID <= 1 {
		return nil, false
	}
	seen := make(map[int]bool, len(pids)+1)
	ordered := make([]int, 0, len(pids)+1)
	if initHostPID > 1 {
		seen[initHostPID] = true
		ordered = append(ordered, initHostPID)
	}
	for _, pid := range pids {
		if pid <= 1 || seen[pid] {
			continue
		}
		seen[pid] = true
		ordered = append(ordered, pid)
	}
	out := make([]capturedHostPID, 0, len(ordered))
	for _, pid := range ordered {
		var st uint64
		if readHostPIDStartTimeFn != nil {
			st, _ = readHostPIDStartTimeFn(pid)
		}
		var cg string
		if resolveCgroupRootFromHostPIDFn != nil {
			if rel, err := resolveCgroupRootFromHostPIDFn(pid); err == nil {
				cg = normalizeCgroupRelPath(rel)
			}
		}
		// If a PID (including initHostPID) already exited (ESRCH) before identity
		// capture, skip recording an empty unverified entry while preserving verified children.
		if st == 0 && cg == "" {
			continue
		}
		out = append(out, capturedHostPID{
			pid:       pid,
			startTime: st,
			cgroupRel: cg,
			isInit:    initHostPID > 1 && pid == initHostPID,
		})
	}
	return out, len(out) > 0
}

func matchesCapturedHostPID(entry capturedHostPID, fallbackContainerCgroup string) bool {
	if entry.pid <= 1 {
		return false
	}
	// Always prefer each dump-tree entry's own recorded cgroup path over the
	// init container's cgroup so sibling pod-slice processes (e.g. shareProcessNamespace)
	// verify against their own recorded cgroup.
	expectedCg := normalizeCgroupRelPath(entry.cgroupRel)
	if expectedCg == "" {
		expectedCg = normalizeCgroupRelPath(fallbackContainerCgroup)
	}
	// Fail closed if neither starttime nor cgroup membership was captured/available.
	if entry.startTime == 0 && expectedCg == "" {
		return false
	}
	if entry.startTime > 0 && readHostPIDStartTimeFn != nil {
		liveST, ok := readHostPIDStartTimeFn(entry.pid)
		if !ok || liveST != entry.startTime {
			return false
		}
	}
	if expectedCg != "" && resolveCgroupRootFromHostPIDFn != nil {
		liveRel, err := resolveCgroupRootFromHostPIDFn(entry.pid)
		if err != nil {
			return false
		}
		liveCg := normalizeCgroupRelPath(liveRel)
		if liveCg != expectedCg && !strings.HasPrefix(liveCg, expectedCg+"/") {
			return false
		}
	}
	return true
}

func readHostPIDCgroupMembership(pid int) (string, string) {
	if pid <= 1 {
		return "", ""
	}
	var cgRel string
	var rawParts []string
	if resolveCgroupRootFromHostPIDFn != nil {
		if rel, err := resolveCgroupRootFromHostPIDFn(pid); err == nil {
			cgRel = normalizeCgroupRelPath(rel)
			if cgRel != "" {
				rawParts = append(rawParts, cgRel)
			}
		}
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	var procCandidates []string
	if procRoot != "" {
		procCandidates = append(procCandidates, filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	}
	procCandidates = append(procCandidates, filepath.Join("/proc", strconv.Itoa(pid), "cgroup"))
	for _, p := range procCandidates {
		if rawBytes, err := os.ReadFile(p); err == nil && len(rawBytes) > 0 {
			rawStr := strings.TrimSpace(string(rawBytes))
			if rawStr != "" {
				rawParts = append(rawParts, rawStr)
			}
			break
		}
	}
	return cgRel, strings.Join(rawParts, "\n")
}

func verifyResolvedContainerInitPID(hostPID int, containerID string, targets []capturedHostPID) (bool, string) {
	if hostPID <= 1 {
		return false, ""
	}
	rawContainerID := stripContainerRuntimePrefix(containerID)
	var recordedInit *capturedHostPID
	for i := range targets {
		if targets[i].isInit {
			recordedInit = &targets[i]
			break
		}
	}
	if recordedInit != nil {
		if recordedInit.pid > 1 && recordedInit.pid != hostPID {
			return false, ""
		}
		if recordedInit.startTime > 0 && readHostPIDStartTimeFn != nil {
			liveST, ok := readHostPIDStartTimeFn(hostPID)
			if !ok || liveST != recordedInit.startTime {
				return false, ""
			}
		}
	} else {
		for _, entry := range targets {
			if entry.pid == hostPID && entry.startTime > 0 && readHostPIDStartTimeFn != nil {
				liveST, ok := readHostPIDStartTimeFn(hostPID)
				if !ok || liveST != entry.startTime {
					return false, ""
				}
			}
		}
	}
	cgRel, rawCg := readHostPIDCgroupMembership(hostPID)
	if rawCg == "" {
		return false, ""
	}
	if rawContainerID != "" && !strings.Contains(rawCg, rawContainerID) {
		return false, ""
	}
	return true, cgRel
}

func (a *HibernautAgent) terminateStoppedCheckpointedContainer(ctx context.Context, pod *corev1.Pod, containerID string, targets []capturedHostPID, reason string) {
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	hostPID := 0
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(ctx, containerID); rErr == nil && pid > 0 {
			hostPID = pid
		}
	}
	rawContainerID := stripContainerRuntimePrefix(containerID)
	// Never trust ResolveContainer's PID blindly; verify starttime against the
	// recorded initStarttime (when available) AND verify /proc/<initPID>/cgroup contains
	// the target container ID before touching cgroup.freeze/cgroup.kill or sending SIGKILL.
	hostPIDVerified, verifiedCgroupRel := verifyResolvedContainerInitPID(hostPID, containerID, targets)
	if !hostPIDVerified {
		// Only unfreeze/kill a recorded container cgroup if at least one captured target in
		// that container cgroup still matches BOTH its recorded starttime AND cgroup.
		for _, entry := range targets {
			if entry.startTime > 0 && entry.cgroupRel != "" &&
				(rawContainerID == "" || strings.Contains(entry.cgroupRel, rawContainerID)) &&
				matchesCapturedHostPID(entry, entry.cgroupRel) {
				verifiedCgroupRel = normalizeCgroupRelPath(entry.cgroupRel)
				break
			}
		}
	}
	if verifiedCgroupRel != "" {
		if isSafeTargetContainerCgroup(verifiedCgroupRel) {
			cgDir := filepath.Join(hostCgroupRootPath, normalizeCgroupRelPath(verifiedCgroupRel))
			_ = os.WriteFile(filepath.Join(cgDir, "cgroup.freeze"), []byte("0"), 0o644)
			_ = os.WriteFile(filepath.Join(cgDir, "cgroup.kill"), []byte("1"), 0o644)
		} else {
			a.log.Info("Refusing cgroup.freeze/cgroup.kill write for unsafe or self/ancestor target cgroup",
				"pod", podName, "containerID", containerID, "cgroupRel", verifiedCgroupRel)
			verifiedCgroupRel = ""
		}
	}
	killedPIDs := make(map[int]bool, len(targets)+1)
	if sigkillHostPIDFn != nil {
		for _, entry := range targets {
			if matchesCapturedHostPID(entry, verifiedCgroupRel) {
				_ = sigkillHostPIDFn(entry.pid)
				killedPIDs[entry.pid] = true
			}
		}
		if hostPIDVerified && hostPID > 1 && !killedPIDs[hostPID] {
			_ = sigkillHostPIDFn(hostPID)
			killedPIDs[hostPID] = true
		}
	}
	if a.rt != nil && containerID != "" {
		if termErr := a.rt.TerminateContainer(ctx, containerID); termErr != nil {
			a.log.V(1).Info("Runtime TerminateContainer returned error after post-dump SIGKILL",
				"pod", podName, "containerID", containerID, "reason", reason, "error", termErr)
		}
	}
	a.log.Info("Terminated TASK_STOPPED source container after deferred checkpoint kill",
		"pod", podName,
		"containerID", containerID,
		"hostPID", hostPID,
		"hostPIDVerified", hostPIDVerified,
		"targetPIDCount", len(targets),
		"verifiedKilledCount", len(killedPIDs),
		"reason", reason,
	)
}

func recordCheckpointPhaseMetrics(t executor.CheckpointPhaseTimings) {
	m := metrics.Default()
	observe := func(phase string, d time.Duration) {
		if d > 0 {
			m.ObservePhaseDuration("checkpoint", phase, d.Seconds())
		}
	}
	observe("gpu_device_map", t.GPUDeviceMapDuration)
	observe("cuda_checkpoint", t.CUDACheckpointDuration)
	observe("criu_dump", t.CRIUDumpDuration)
	observe("overlay_capture", t.OverlayCaptureDuration)
	observe("commit_switch", t.SwitchDuration)
}

func recordRestorePhaseMetrics(t executor.RestorePhaseTimings) {
	m := metrics.Default()
	observe := func(phase string, d time.Duration) {
		if d > 0 {
			m.ObservePhaseDuration("restore", phase, d.Seconds())
		}
	}
	observe("page_broker_stage", t.PageBrokerStageDuration)
	observe("page_broker_mount", t.PageBrokerMountDuration)
	observe("page_broker_commit", t.PageBrokerCommitDuration)
	observe("gpu_device_map", t.GPUDeviceMapDuration)
	observe("overlay_restore", t.OverlayCaptureDuration)
	observe("criu_prepare", t.CRIUPrepareDuration)
	observe("criu_restore", t.CRIURestoreDuration)
	observe("cuda_restore", t.CUDARestoreDuration)
}

type nodeBringUpTimeline struct {
	WarmNode                       bool
	PodCreatedToScheduledMs        int64
	NodeCreatedToReadyMs           int64
	NodeReadyToPodScheduledMs      int64
	PodScheduledToInitDoneMs       int64
	InitDoneToMainRunningMs        int64
	MainRunningToRestoreStartedMs  int64
	PodScheduledToRestoreStartedMs int64
}

func computeNodeBringUpTimeline(node *corev1.Node, pod *corev1.Pod, targetContainerName string, restoreStartedAt time.Time) (nodeBringUpTimeline, bool) {
	if pod == nil {
		return nodeBringUpTimeline{}, false
	}

	var nodeCreated, nodeReady time.Time
	if node != nil {
		if !node.CreationTimestamp.IsZero() {
			nodeCreated = node.CreationTimestamp.Time
		}
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
				nodeReady = cond.LastTransitionTime.Time
				break
			}
		}
	}

	var podCreated, podScheduled time.Time
	if !pod.CreationTimestamp.IsZero() {
		podCreated = pod.CreationTimestamp.Time
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			podScheduled = cond.LastTransitionTime.Time
			break
		}
	}
	if podScheduled.IsZero() {
		podScheduled = podCreated
	}

	hasInit := len(pod.Spec.InitContainers) > 0 || len(pod.Status.InitContainerStatuses) > 0
	var initDone time.Time
	for _, ics := range pod.Status.InitContainerStatuses {
		if ics.State.Terminated != nil && !ics.State.Terminated.FinishedAt.IsZero() {
			fin := ics.State.Terminated.FinishedAt.Time
			if initDone.IsZero() || fin.After(initDone) {
				initDone = fin
			}
		}
	}

	var mainRunning time.Time
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == targetContainerName && cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			mainRunning = cs.State.Running.StartedAt.Time
			break
		}
	}
	if mainRunning.IsZero() && len(pod.Status.ContainerStatuses) > 0 {
		if cs := pod.Status.ContainerStatuses[0]; cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			mainRunning = cs.State.Running.StartedAt.Time
		}
	}

	clampedMs := func(from, to time.Time) int64 {
		if from.IsZero() || to.IsZero() {
			return -1
		}
		ms := to.Sub(from).Milliseconds()
		if ms < 0 {
			return 0
		}
		return ms
	}
	signedMs := func(from, to time.Time) int64 {
		if from.IsZero() || to.IsZero() {
			return -1
		}
		return to.Sub(from).Milliseconds()
	}

	warmNode := false
	if !nodeReady.IsZero() {
		if !podCreated.IsZero() {
			warmNode = !nodeReady.After(podCreated)
		} else if !podScheduled.IsZero() {
			warmNode = !nodeReady.After(podScheduled) && podScheduled.Sub(nodeReady) >= 30*time.Second
		}
	}

	tl := nodeBringUpTimeline{
		WarmNode:                       warmNode,
		PodCreatedToScheduledMs:        clampedMs(podCreated, podScheduled),
		NodeCreatedToReadyMs:           clampedMs(nodeCreated, nodeReady),
		NodeReadyToPodScheduledMs:      signedMs(nodeReady, podScheduled),
		MainRunningToRestoreStartedMs:  clampedMs(mainRunning, restoreStartedAt),
		PodScheduledToRestoreStartedMs: clampedMs(podScheduled, restoreStartedAt),
	}

	effectiveInitDone := podScheduled
	if hasInit {
		tl.PodScheduledToInitDoneMs = clampedMs(podScheduled, initDone)
		effectiveInitDone = initDone
	} else {
		tl.PodScheduledToInitDoneMs = 0
	}
	tl.InitDoneToMainRunningMs = clampedMs(effectiveInitDone, mainRunning)

	return tl, true
}

func (a *HibernautAgent) logRestoreNodeBringUpTimeline(ctx context.Context, pod *corev1.Pod, containerName, contentUID string, restoreStartedAt time.Time) {
	if pod == nil {
		return
	}
	livePod := pod
	var node *corev1.Node
	nodeName := strings.TrimSpace(pod.Spec.NodeName)
	if nodeName == "" && a.cfg != nil {
		nodeName = strings.TrimSpace(a.cfg.NodeName)
	}
	if a.clientset != nil {
		tCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if fetchedPod, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(tCtx, pod.Name, metav1.GetOptions{}); err == nil && fetchedPod != nil {
			livePod = fetchedPod
			if strings.TrimSpace(fetchedPod.Spec.NodeName) != "" {
				nodeName = strings.TrimSpace(fetchedPod.Spec.NodeName)
			}
		}
		if nodeName != "" {
			if fetchedNode, err := a.clientset.CoreV1().Nodes().Get(tCtx, nodeName, metav1.GetOptions{}); err == nil {
				node = fetchedNode
			}
		}
	}
	tl, ok := computeNodeBringUpTimeline(node, livePod, containerName, restoreStartedAt)
	if !ok {
		return
	}
	a.log.Info("Restore cold/warm node bring-up timeline",
		"pod", livePod.Name,
		"namespace", livePod.Namespace,
		"node", nodeName,
		"contentUID", contentUID,
		"warm_node", tl.WarmNode,
		"pod_created_to_scheduled_ms", tl.PodCreatedToScheduledMs,
		"node_created_to_ready_ms", tl.NodeCreatedToReadyMs,
		"node_ready_to_pod_scheduled_ms", tl.NodeReadyToPodScheduledMs,
		"pod_scheduled_to_init_done_ms", tl.PodScheduledToInitDoneMs,
		"init_done_to_main_running_ms", tl.InitDoneToMainRunningMs,
		"main_running_to_restore_started_ms", tl.MainRunningToRestoreStartedMs,
		"pod_scheduled_to_restore_started_ms", tl.PodScheduledToRestoreStartedMs,
	)
}
