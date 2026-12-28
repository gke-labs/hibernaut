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
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const defaultRDMAFDScanTimeout = 250 * time.Millisecond

var rdmaFDScanTimeout = defaultRDMAFDScanTimeout

func isRDMAInfinibandDeviceTarget(target string) bool {
	t := strings.TrimSpace(target)
	t = strings.TrimSuffix(t, " (deleted)")
	t = strings.TrimSpace(t)
	if t == "" {
		return false
	}
	return strings.HasPrefix(t, "/dev/infiniband/uverbs") ||
		strings.HasPrefix(t, "/dev/infiniband/rdma_cm") ||
		strings.HasPrefix(t, "/dev/aperture_devices")
}

func matchRDMAMappedLib(line string) (string, bool) {
	idx := strings.IndexByte(line, '/')
	if idx < 0 {
		return "", false
	}
	rawPath := strings.TrimSpace(line[idx:])
	cleanPath := strings.TrimSpace(strings.TrimSuffix(rawPath, " (deleted)"))
	base := strings.ToLower(filepath.Base(cleanPath))
	if strings.HasPrefix(base, "libnccl-net") && (strings.HasSuffix(base, ".so") || strings.Contains(base, ".so.")) {
		return cleanPath, true
	}
	return "", false
}

func isRDMATransportUnixPath(path string) bool {
	low := strings.ToLower(strings.TrimSpace(path))
	if low == "" {
		return false
	}
	return strings.Contains(low, "tcpx") || strings.Contains(low, "fastrak") || strings.Contains(low, "rxdm")
}

func isAllowedGangNetdev(name string) bool {
	switch name {
	case "lo", "eth0", dataplane.VIPInterfaceName, dataplane.ReadyMarkerLinkName,
		"tunl0", "sit0", "ip6tnl0", "gre0", "gretap0", "ip6gre0", "erspan0", "ip_vti0", "ip6_vti0", "teql0":
		return true
	default:
		return false
	}
}

type procSocketOwner struct {
	pid int
	fd  string
}

func parseSocketInode(target string) (uint64, bool) {
	inner, ok := strings.CutPrefix(strings.TrimSpace(target), "socket:[")
	if !ok {
		return 0, false
	}
	numStr, ok := strings.CutSuffix(inner, "]")
	if !ok || numStr == "" {
		return 0, false
	}
	ino, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		return 0, false
	}
	return ino, true
}

func collectProcessTreePIDsAt(procRoot string, rootPID int) []int {
	return collectProcessTreePIDsAtWithDeadline(procRoot, rootPID, time.Time{})
}

func collectProcessTreePIDsAtWithDeadline(procRoot string, rootPID int, deadline time.Time) []int {
	if rootPID <= 0 {
		return nil
	}
	root := cmp.Or(strings.TrimRight(strings.TrimSpace(procRoot), "/"), snapshotruntime.HostProcPath)
	queue := []int{rootPID}
	seen := make(map[int]struct{}, 16)
	all := make([]int, 0, 16)
	for len(queue) > 0 {
		if !deadline.IsZero() && time.Now().After(deadline) {
			return nil
		}
		pid := queue[0]
		queue = queue[1:]
		if pid <= 0 {
			continue
		}
		if _, dup := seen[pid]; dup {
			continue
		}
		seen[pid] = struct{}{}
		pidDir := filepath.Join(root, strconv.Itoa(pid))
		if _, err := os.Stat(pidDir); err != nil {
			continue
		}
		all = append(all, pid)
		taskDir := filepath.Join(pidDir, "task")
		tids, err := os.ReadDir(taskDir)
		if err != nil {
			continue
		}
		for _, tid := range tids {
			if !deadline.IsZero() && time.Now().After(deadline) {
				return nil
			}
			childrenRaw, cErr := os.ReadFile(filepath.Join(taskDir, tid.Name(), "children"))
			if cErr != nil {
				continue
			}
			for _, field := range strings.Fields(string(childrenRaw)) {
				if childPID, pErr := strconv.Atoi(field); pErr == nil && childPID > 0 {
					queue = append(queue, childPID)
				}
			}
		}
	}
	return all
}

func scanProcessTreeRDMAFDsAt(procRoot string, rootPID int) (bool, int, string, string) {
	timeout := rdmaFDScanTimeout
	if timeout <= 0 {
		timeout = defaultRDMAFDScanTimeout
	}
	return scanProcessTreeRDMAFDsAtWithDeadline(procRoot, rootPID, time.Now().Add(timeout))
}

func scanProcessTreeRDMAFDsAtWithDeadline(procRoot string, rootPID int, deadline time.Time) (bool, int, string, string) {
	return scanProcessTreeRuntimeRDMAAtWithDeadline(procRoot, rootPID, false, nil, deadline)
}

func scanProcessTreeRuntimeRDMAAtWithDeadline(procRoot string, rootPID int, checkSecondaryNetdevs bool, ns *dataplane.NetNS, deadline time.Time) (bool, int, string, string) {
	hit, pid, src, target, _ := scanProcessTreeRuntimeRDMAAtWithDeadlineStatus(procRoot, rootPID, checkSecondaryNetdevs, ns, deadline)
	return hit, pid, src, target
}

func scanProcessTreeRuntimeRDMAAtWithDeadlineStatus(procRoot string, rootPID int, checkSecondaryNetdevs bool, ns *dataplane.NetNS, deadline time.Time) (bool, int, string, string, bool) {
	if !deadline.IsZero() && time.Now().After(deadline) {
		return false, 0, "", "", true
	}
	root := cmp.Or(strings.TrimRight(strings.TrimSpace(procRoot), "/"), snapshotruntime.HostProcPath)
	// Check secondary netdevs before walking potentially large /proc/<pid>/fd trees
	// so an FD-heavy process cannot exhaust the scan deadline before netdev inspection.
	if checkSecondaryNetdevs {
		var names []string
		var ok bool
		if rootPID > 1 {
			names, ok = readProcNetDevNames(filepath.Join(root, strconv.Itoa(rootPID), "net", "dev"))
		}
		if !ok && ns != nil {
			if nlNames, err := dataplane.ListNetdevNames(ns); err == nil {
				names = nlNames
			}
		}
		for _, name := range names {
			if !isAllowedGangNetdev(name) {
				return true, rootPID, "netdev", name, false
			}
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return false, 0, "", "", true
		}
	}
	var (
		pids         []int
		socketInodes map[uint64]procSocketOwner
	)
	if rootPID > 1 {
		pids = collectProcessTreePIDsAtWithDeadline(root, rootPID, deadline)
		for _, pid := range pids {
			if !deadline.IsZero() && time.Now().After(deadline) {
				return false, 0, "", "", true
			}
			fdDir := filepath.Join(root, strconv.Itoa(pid), "fd")
			entries, err := os.ReadDir(fdDir)
			if err != nil {
				continue
			}
			for _, ent := range entries {
				if !deadline.IsZero() && time.Now().After(deadline) {
					return false, 0, "", "", true
				}
				linkTarget, lErr := os.Readlink(filepath.Join(fdDir, ent.Name()))
				if lErr != nil {
					continue
				}
				if isRDMAInfinibandDeviceTarget(linkTarget) {
					return true, pid, ent.Name(), linkTarget, false
				}
				if checkSecondaryNetdevs {
					if ino, ok := parseSocketInode(linkTarget); ok {
						if socketInodes == nil {
							socketInodes = make(map[uint64]procSocketOwner)
						}
						if _, exists := socketInodes[ino]; !exists {
							socketInodes[ino] = procSocketOwner{pid: pid, fd: ent.Name()}
						}
					}
				}
			}
		}
	}
	if checkSecondaryNetdevs {
		for _, pid := range pids {
			if !deadline.IsZero() && time.Now().After(deadline) {
				return false, 0, "", "", true
			}
			if mappedPath, ok := scanProcMapsForRDMALib(filepath.Join(root, strconv.Itoa(pid), "maps"), deadline); ok {
				return true, pid, "maps", mappedPath, false
			}
		}
		if rootPID > 1 && len(socketInodes) > 0 {
			if hit, pid, src, target := scanUnixSocketsForRDMA(root, rootPID, ns, socketInodes, deadline); hit {
				return true, pid, src, target, false
			}
		}
	}
	if !deadline.IsZero() && time.Now().After(deadline) {
		return false, 0, "", "", true
	}
	return false, 0, "", "", false
}

func scanProcMapsForRDMALib(mapsPath string, deadline time.Time) (string, bool) {
	f, err := os.Open(mapsPath)
	if err != nil {
		return "", false
	}
	defer func() {
		_ = f.Close()
	}()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 512*1024)
	for i := 0; sc.Scan(); i++ {
		if i&63 == 0 && !deadline.IsZero() && time.Now().After(deadline) {
			return "", false
		}
		if mapped, ok := matchRDMAMappedLib(sc.Text()); ok {
			return mapped, true
		}
	}
	return "", false
}

var listUnixSocketsForRDMAFn = func(procRoot string, rootPID int, ns *dataplane.NetNS) []dataplane.UnixSocketInfo {
	if ns != nil {
		socks, err := dataplane.ListUnixSockets(ns)
		if err == nil {
			return socks
		}
		return nil
	}
	if rootPID <= 1 || (procRoot != "/proc" && procRoot != snapshotruntime.HostProcPath) {
		return nil
	}
	opened, err := dataplane.OpenPodNetNS("", rootPID)
	if err != nil {
		return nil
	}
	defer func() {
		_ = opened.Close()
	}()
	socks, err := dataplane.ListUnixSockets(opened)
	if err != nil {
		return nil
	}
	return socks
}

func scanUnixSocketsForRDMA(procRoot string, rootPID int, ns *dataplane.NetNS, socketInodes map[uint64]procSocketOwner, deadline time.Time) (bool, int, string, string) {
	if !deadline.IsZero() && time.Now().After(deadline) {
		return false, 0, "", ""
	}
	watch := make(map[uint64]procSocketOwner, len(socketInodes))
	for ino, own := range socketInodes {
		watch[ino] = own
	}
	var peerOnly map[uint64]procSocketOwner
	if listUnixSocketsForRDMAFn != nil {
		if socks := listUnixSocketsForRDMAFn(procRoot, rootPID, ns); len(socks) > 0 {
			diagPaths := make(map[uint64]string, len(socks))
			for _, s := range socks {
				ino := uint64(s.Inode)
				if s.Path != "" {
					diagPaths[ino] = s.Path
				}
				if own, ok := socketInodes[ino]; ok {
					if s.Path != "" && isRDMATransportUnixPath(s.Path) {
						return true, own.pid, "unix:" + own.fd, s.Path
					}
					if s.PeerInode != 0 {
						pIno := uint64(s.PeerInode)
						watch[pIno] = own
						if peerOnly == nil {
							peerOnly = make(map[uint64]procSocketOwner)
						}
						peerOnly[pIno] = own
					}
				}
			}
			for pIno, own := range peerOnly {
				if p, ok := diagPaths[pIno]; ok && isRDMATransportUnixPath(p) {
					return true, own.pid, "unix:" + own.fd, p
				}
			}
		}
	}
	if hit, pid, src, target := scanProcNetUnixFile(filepath.Join(procRoot, strconv.Itoa(rootPID), "net", "unix"), watch, deadline); hit {
		return true, pid, src, target
	}
	if len(peerOnly) > 0 {
		hostUnixPath := filepath.Join(procRoot, "1", "net", "unix")
		if _, err := os.Stat(hostUnixPath); err != nil {
			hostUnixPath = filepath.Join(procRoot, "net", "unix")
		}
		if hit, pid, src, target := scanProcNetUnixFile(hostUnixPath, peerOnly, deadline); hit {
			return true, pid, src, target
		}
	}
	return false, 0, "", ""
}

func scanProcNetUnixFile(path string, targetInodes map[uint64]procSocketOwner, deadline time.Time) (bool, int, string, string) {
	f, err := os.Open(path)
	if err != nil {
		return false, 0, "", ""
	}
	defer func() {
		_ = f.Close()
	}()
	sc := bufio.NewScanner(f)
	for i := 0; sc.Scan(); i++ {
		if i == 0 {
			continue
		}
		if i&63 == 0 && !deadline.IsZero() && time.Now().After(deadline) {
			return false, 0, "", ""
		}
		fields := strings.Fields(sc.Text())
		if len(fields) < 8 {
			continue
		}
		ino, pErr := strconv.ParseUint(fields[6], 10, 64)
		if pErr != nil {
			continue
		}
		own, ok := targetInodes[ino]
		if !ok {
			continue
		}
		sockPath := strings.Join(fields[7:], " ")
		if isRDMATransportUnixPath(sockPath) {
			return true, own.pid, "unix:" + own.fd, sockPath
		}
	}
	return false, 0, "", ""
}

func readProcNetDevNames(path string) ([]string, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, false
	}
	lines := strings.Split(string(raw), "\n")
	var names []string
	for i, line := range lines {
		if i < 2 {
			continue
		}
		if iface, _, ok := strings.Cut(line, ":"); ok {
			if name := strings.TrimSpace(iface); name != "" {
				names = append(names, name)
			}
		}
	}
	return names, true
}

func formatRuntimeRDMAMessage(pod *corev1.Pod, pid int, source, target string) string {
	return fmt.Sprintf("Refused Hibernaut checkpoint for pod %s/%s because process PID %d matched unsupported RDMA or GPUDirect transport (%s=%s); CRIU cannot safely checkpoint active RDMA resources",
		pod.Namespace, pod.Name, pid, source, target)
}

func (a *HibernautAgent) scanRuntimeRDMA(rootPID int, checkSecondaryNetdevs bool, ns *dataplane.NetNS) (bool, int, string, string) {
	timeout := rdmaFDScanTimeout
	if timeout <= 0 {
		timeout = defaultRDMAFDScanTimeout
	}
	if !checkSecondaryNetdevs {
		if rootPID <= 1 || scanProcessTreeRDMAFDsFn == nil {
			return false, 0, "", ""
		}
		started := time.Now()
		hit, pid, src, target := scanProcessTreeRDMAFDsFn(rootPID)
		if !hit && time.Since(started) >= timeout && a != nil {
			a.log.Info("WARNING: runtime RDMA scan reached deadline before completing",
				"rootPID", rootPID, "timeout", timeout.String(), "checkSecondaryNetdevs", false)
		}
		return hit, pid, src, target
	}
	procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
	hit, pid, src, target, timedOut := scanProcessTreeRuntimeRDMAAtWithDeadlineStatus(procRoot, rootPID, true, ns, time.Now().Add(timeout))
	if timedOut && a != nil {
		a.log.Info("WARNING: runtime RDMA scan reached deadline before completing",
			"rootPID", rootPID, "timeout", timeout.String(), "checkSecondaryNetdevs", true)
	}
	return hit, pid, src, target
}

var scanProcessTreeRDMAFDsFn = func(rootPID int) (bool, int, string, string) {
	procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
	return scanProcessTreeRDMAFDsAt(procRoot, rootPID)
}

func isActiveNonTerminalBoundPodForAgentCollision(boundPod *corev1.Pod, expectedUID string) bool {
	if boundPod == nil {
		return false
	}
	if expectedUID != "" && string(boundPod.UID) != expectedUID {
		return false
	}
	if boundPod.DeletionTimestamp != nil {
		return false
	}
	if boundPod.Status.Phase == corev1.PodSucceeded || boundPod.Status.Phase == corev1.PodFailed {
		return false
	}
	if boundPod.Annotations != nil {
		if boundPod.Annotations[workload.AnnotationBypassed] == "true" {
			return false
		}
		if boundPod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
			strings.TrimSpace(boundPod.Annotations[workload.AnnotationDisownedReason]) != "" {
			return false
		}
	}
	return true
}

func checkActiveMigrationBindingCollision(sm *unstructured.Unstructured, pod *corev1.Pod) (bool, string) {
	if sm == nil || pod == nil {
		return false, ""
	}
	curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	curCollision, _, _ := unstructured.NestedBool(sm.Object, "status", "collision")
	curCollisionPods, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "collisionPods")
	curActivePodUID = strings.TrimSpace(curActivePodUID)
	curActivePod = strings.TrimSpace(curActivePod)

	if curActivePodUID != "" && pod.UID != "" && curActivePodUID != string(pod.UID) {
		return true, fmt.Sprintf("active Hibernaut binding belongs to pod %q (UID %s), not pod %s (UID %s)",
			curActivePod, curActivePodUID, pod.Name, string(pod.UID))
	}
	if curActivePod != "" && curActivePod != pod.Name {
		return true, fmt.Sprintf("active Hibernaut binding belongs to pod %q, not pod %s (UID %s)",
			curActivePod, pod.Name, string(pod.UID))
	}
	if curCollision && curActivePodUID == "" && curActivePod == "" {
		return true, fmt.Sprintf("Hibernaut status.collision is true with no active pod binding (collisionPods=%v); refusing snapshot commit for pod %s (UID %s)",
			curCollisionPods, pod.Name, string(pod.UID))
	}
	return false, ""
}

func (a *HibernautAgent) fetchCaptureHibernaut(ctx context.Context, pod *corev1.Pod) *unstructured.Unstructured {
	if a == nil || a.dynClient == nil || pod == nil {
		return nil
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return nil
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil || sm == nil {
		return nil
	}
	return sm
}

func (a *HibernautAgent) checkCaptureMigrationCollisionWithSM(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) (bool, *unstructured.Unstructured, string) {
	if a == nil || pod == nil || sm == nil {
		return false, sm, ""
	}
	collided, detail := checkActiveMigrationBindingCollision(sm, pod)
	if !collided {
		return false, sm, ""
	}
	curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	curCollision, _, _ := unstructured.NestedBool(sm.Object, "status", "collision")
	curActivePodUID = strings.TrimSpace(curActivePodUID)
	curActivePod = strings.TrimSpace(curActivePod)

	if curCollision && curActivePodUID == "" && curActivePod == "" {
		return true, sm, detail
	}
	if curActivePod == "" {
		return true, sm, detail
	}
	if a.clientset == nil {
		return false, sm, ""
	}
	boundPod, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, curActivePod, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			a.log.V(1).Info("Allowing capture to rebind stale Hibernaut activePod binding (bound pod not found)",
				"pod", pod.Name, "podUID", string(pod.UID), "staleActivePod", curActivePod, "staleActivePodUID", curActivePodUID)
		} else {
			a.log.V(1).Info("Bound pod live lookup failed during capture collision check; failing open to CAS commit guard",
				"pod", pod.Name, "boundPod", curActivePod, "error", err)
		}
		return false, sm, ""
	}
	if !isActiveNonTerminalBoundPodForAgentCollision(boundPod, curActivePodUID) {
		a.log.V(1).Info("Allowing capture to rebind inactive or stale Hibernaut activePod binding",
			"pod", pod.Name, "podUID", string(pod.UID), "staleActivePod", curActivePod, "staleActivePodUID", curActivePodUID,
			"boundPodPhase", boundPod.Status.Phase, "boundPodUID", string(boundPod.UID))
		return false, sm, ""
	}
	return true, sm, detail
}

func (a *HibernautAgent) checkCaptureMigrationCollision(ctx context.Context, pod *corev1.Pod) (bool, *unstructured.Unstructured, string) {
	sm := a.fetchCaptureHibernaut(ctx, pod)
	return a.checkCaptureMigrationCollisionWithSM(ctx, pod, sm)
}

func (a *HibernautAgent) casClearCollisionInProgressSnapshotID(ctx context.Context, pod *corev1.Pod, contentUID string) {
	if a == nil || a.dynClient == nil || pod == nil || strings.TrimSpace(contentUID) == "" {
		return
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return
	}
	for attempt := 0; attempt < 3; attempt++ {
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil || sm == nil {
			return
		}
		curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if strings.TrimSpace(curInProg) != contentUID {
			return
		}
		curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		curActivePod = strings.TrimSpace(curActivePod)
		curActivePodUID = strings.TrimSpace(curActivePodUID)
		if (curActivePod != "" && curActivePod != pod.Name) ||
			(curActivePodUID != "" && pod.UID != "" && curActivePodUID != string(pod.UID)) {
			return
		}
		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			return
		}
		status["inProgressSnapshotID"] = ""
		status["inProgressSnapshotBucket"] = ""
		status["captureDeadline"] = ""
		if err := unstructured.SetNestedMap(sm.Object, status, "status"); err != nil {
			return
		}
		if _, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err == nil {
			return
		} else if !apierrors.IsConflict(err) {
			return
		}
	}
}

// classifyCaptureIntent distinguishes GCE Spot VM Preemption, Kueue Priority Preemption /
// Suspension / MultiKueue Cross-Cluster Eviction, and normal user deletion.
func (a *HibernautAgent) classifyCaptureIntent(ctx context.Context, pod *corev1.Pod, reason string) captureIntent {
	if a.refuseUnsupportedAgentPod(pod, "capture-intent") {
		return captureIntent{shouldCapture: false}
	}
	gcePreempting := a.checkGCEPreemption(ctx) || reason == "GCESpotPreemption"
	simPreempt := pod.Annotations[annTriggerPreemption] == "true" || reason == "SimulatedPreemption"

	var sm *unstructured.Unstructured
	target, hasTarget, depRS, depObj, depResolveErr := a.resolvePodTargetWithDeployment(ctx, pod)
	if !hasTarget {
		if rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet); !hasRS {
			target, hasTarget = resolvePodMigrationTarget(pod)
		} else if depResolveErr != nil {
			if fallbackTarget, ok := resolvePodMigrationTarget(pod); ok && fallbackTarget.HibernautName != "" {
				var fetchedSM *unstructured.Unstructured
				if a.dynClient != nil {
					if candidate, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, fallbackTarget.HibernautName, metav1.GetOptions{}); err == nil {
						fetchedSM = candidate
					}
				}
				depName := ""
				if fetchedSM != nil {
					if wn, _, _ := unstructured.NestedString(fetchedSM.Object, "spec", "workloadName"); strings.TrimSpace(wn) != "" {
						depName = strings.TrimSpace(wn)
					}
				}
				if depName == "" && depRS != nil {
					if depRef, hasDep := findControllerOwnerRefInList(depRS.OwnerReferences, workload.KindDeployment); hasDep {
						depName = strings.TrimSpace(depRef.Name)
					}
				}
				if depName == "" {
					if tmplHash := strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash]); tmplHash != "" {
						suffix := "-" + tmplHash
						if strings.HasSuffix(rsRef.Name, suffix) && len(rsRef.Name) > len(suffix) {
							depName = strings.TrimSuffix(rsRef.Name, suffix)
						}
					}
				}
				if depName != "" && workload.DeploymentMigrationName(depName) == fallbackTarget.HibernautName {
					fallbackTarget.WorkloadKind = workload.KindDeployment
					fallbackTarget.WorkloadName = depName
					target = fallbackTarget
					hasTarget = true
					sm = fetchedSM
				}
			}
		}
	}
	if hasTarget && sm == nil && a.dynClient != nil {
		if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			sm = fetched
		}
	}
	if sm != nil && sm.GetAnnotations()[annTriggerPreemption] == "true" {
		simPreempt = true
	}

	// Refresh live Pod metadata upfront so terminal phase and placeholder checks see
	// up-to-date annotations (such as hibernaut.gke.io/restored) and DeletionTimestamp.
	livePod := pod
	if a.clientset != nil && pod != nil {
		if fetchedPod, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); pErr == nil && fetchedPod != nil {
			livePod = fetchedPod
			if a.refuseUnsupportedAgentPod(livePod, "capture-intent") {
				return captureIntent{shouldCapture: false}
			}
		}
	}
	if livePod != nil && livePod.Annotations[annTriggerPreemption] == "true" {
		simPreempt = true
	}

	if sm != nil {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if smPhase == "Completed" || smPhase == "Failed" {
			a.log.Info("Skipping capture because Hibernaut CR is already in terminal phase",
				"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase, "reason", reason)
			return captureIntent{shouldCapture: false}
		}
	}
	alreadyRestored := livePod != nil && (a.hasInMemoryCompletedRestore(string(livePod.UID)) || a.isPodAlreadyRestored(ctx, livePod))
	if livePod != nil && isUnrestoredPlaceholderPod(livePod, alreadyRestored) {
		a.log.Info("Skipping capture for un-restored placeholder pod",
			"pod", livePod.Name, "restoreFrom", livePod.Annotations[annRestoreFrom], "reason", reason)
		return captureIntent{shouldCapture: false}
	}

	// Never capture an ineligible Deployment Pod (e.g. scaled > 1 or maxSurge > 0), even on
	// preemption or planned handoff signals.
	if depObj != nil {
		if eligible, _ := workload.IsEligibleHibernateDeployment(depObj); !eligible {
			return captureIntent{shouldCapture: false}
		}
	}
	if depRS != nil && depRS.Spec.Replicas != nil && *depRS.Spec.Replicas > 1 {
		return captureIntent{shouldCapture: false}
	}

	disownForMigrating := !isControllerlessKindPod(livePod)

	if gcePreempting {
		return captureIntent{
			shouldCapture:     true,
			isKueueSuspend:    false,
			isHostMaintenance: a.isGCEHostMaintenanceOnly(),
			isPendingStop:     a.isGCEPendingStopOnly(),
			disownPod:         disownForMigrating,
			preemptedNode:     a.effectiveNodeName(),
			postPhase:         "Migrating",
			reasonLabel:       cmp.Or(reason, "GCESpotPreemption"),
		}
	}
	// Planned Flex-Start handoff ahead of machine-termination-datetime cordons the expiring
	// node (preemptedNode set) so the replacement avoids bouncing back onto it.
	if reason == reasonFlexStartPlannedHandoff {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    reasonFlexStartPlannedHandoff,
		}
	}
	// (a): SimulatedPreemption (trigger-preemption) must NOT set preemptedNode or cordon
	// the healthy GPU node.
	if simPreempt {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  "",
			postPhase:      "Migrating",
			reasonLabel:    "SimulatedPreemption",
		}
	}

	// Fast path for verified host shutdown (for example DWS Flex-Start
	// maxRunDuration expiry or Spot GracefulNodeShutdown before GCE metadata or Pod
	// DeletionTimestamp propagates).
	if livePod.DeletionTimestamp == nil && (a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)) {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
		}
	}

	if !hasTarget {
		if livePod.DeletionTimestamp == nil && prestopShutdownRepollDelay > 0 {
			_ = sleepAgentWithContext(ctx, prestopShutdownRepollDelay)
			if a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
		}
		return captureIntent{shouldCapture: false}
	}

	if sm != nil {
		if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
			return captureIntent{shouldCapture: false}
		}
	}
	if livePod.Annotations[workload.AnnotationPurgeOnDelete] == "true" || livePod.Labels[workload.AnnotationPurgeOnDelete] == "true" {
		return captureIntent{shouldCapture: false}
	}
	if a.isGangEscalationCapture(livePod) {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: true,
			disownPod:      false,
			preemptedNode:  "",
			postPhase:      "Suspended",
			reasonLabel:    "GangEscalation",
		}
	}

	// Inspect root workload (JobSet, PyTorchJob, standalone Job, StatefulSet, or Pod)
	// to distinguish Kueue suspension / MultiKueue mirror eviction from normal user deletion.
	rootFound := false
	rootDeleting := false
	rootCompleted := false
	rootSuspended := false
	deploymentHibernate := false
	standalonePodUnmarkedDelete := false
	crossCluster := livePod.Annotations[workload.AnnotationCrossCluster] == "true" ||
		livePod.Labels[workload.LabelCrossCluster] == "true" ||
		livePod.Labels[workload.LabelKueuePrebuiltWorkload] != ""
	smKueueEvicted := false
	if sm != nil && sm.Object != nil {
		smCross, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster")
		smPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
		if smCross || strings.TrimSpace(smPrebuilt) != "" {
			crossCluster = true
		}
		smKueueEvicted, _, _ = unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	}

	switch target.WorkloadKind {
	case workload.KindJobSet:
		js, err := a.dynClient.Resource(jobSetGVR).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = js.GetDeletionTimestamp() != nil
			termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
			rootCompleted = termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")
			rootSuspended, _, _ = unstructured.NestedBool(js.Object, "spec", "suspend")
			if js.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
				js.GetLabels()[workload.LabelCrossCluster] == "true" ||
				js.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if js.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindPyTorchJob:
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = ptj.GetDeletionTimestamp() != nil
			rootCompleted = isUnstructuredConditionTrue(ptj, "Succeeded")
			rootSuspended, _, _ = unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
			if ptj.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
				ptj.GetLabels()[workload.LabelCrossCluster] == "true" ||
				ptj.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if ptj.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindRayCluster, workload.KindRayJob:
		if !a.multiNodeRayActive() {
			return captureIntent{shouldCapture: false}
		}
		found, deleting, completed, suspended, rayCross, purge := a.inspectRayCaptureRoot(ctx, pod, target)
		if purge {
			return captureIntent{shouldCapture: false}
		}
		rootFound = found
		rootDeleting = deleting
		rootCompleted = completed
		rootSuspended = suspended
		if rayCross {
			crossCluster = true
		}
	case workload.KindJob:
		job, err := a.clientset.BatchV1().Jobs(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = job.DeletionTimestamp != nil
			completions := int32(ptr.Deref(job.Spec.Completions, 1))
			if completions <= 0 {
				completions = 1
			}
			rootCompleted = job.Status.Succeeded >= completions
			rootSuspended = ptr.Deref(job.Spec.Suspend, false)
			for _, cond := range job.Status.Conditions {
				if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
					rootCompleted = true
				}
			}
			if job.Annotations[workload.AnnotationCrossCluster] == "true" ||
				job.Labels[workload.LabelCrossCluster] == "true" ||
				job.Labels[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if job.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindStatefulSet:
		if a.clientset != nil {
			sts, err := a.clientset.AppsV1().StatefulSets(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if err == nil && sts != nil {
				rootFound = true
				rootDeleting = sts.DeletionTimestamp != nil
				if sts.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
					return captureIntent{shouldCapture: false}
				}
				if sts.Annotations[workload.AnnotationCrossCluster] == "true" ||
					sts.Labels[workload.LabelCrossCluster] == "true" {
					crossCluster = true
				}
				if rootDeleting && a.isLiveLWSWorkerGangCut(ctx, livePod, sm, target.WorkloadName) {
					// Leader replacement triggers cascaded deletion of the worker StatefulSet;
					// keep checkpointing while the owning LeaderWorkerSet itself remains live.
					rootDeleting = false
					rootSuspended = true
				} else {
					reps := ptr.Deref(sts.Spec.Replicas, 1)
					if ord, okOrd := parseAgentPodOrdinal(pod.Name); reps <= 0 || (okOrd && !workload.StatefulSetOrdinalInRange(sts, ord)) {
						if reps <= 0 && (smKueueEvicted ||
							(sm != nil && sm.GetAnnotations()[workload.AnnotationKueuePreempted] == "true") ||
							hasPodTerminationTargetCondition(livePod) ||
							a.isGangEscalationCapture(livePod) ||
							a.hasLiveKueueWorkloadEvictedForPod(ctx, livePod)) {
							rootSuspended = true
						} else if sts.Annotations["hibernaut.gke.io/checkpoint-on-scale-down"] != "true" {
							return captureIntent{shouldCapture: false}
						} else {
							rootSuspended = true
						}
					}
				}
			} else if !apierrors.IsNotFound(err) {
				rootFound = true
			} else if a.isLiveLWSWorkerGangCut(ctx, livePod, sm, target.WorkloadName) {
				rootFound = true
				rootSuspended = true
			}
		}
	case workload.KindDeployment:
		hostShutdown := a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
		isKueueEviction := (!hostShutdown && hasPodTerminationTargetCondition(livePod)) ||
			smKueueEvicted ||
			(sm != nil && sm.GetAnnotations()[workload.AnnotationKueuePreempted] == "true") ||
			a.hasLiveKueueWorkloadEvictedForPod(ctx, livePod)
		hasExplicitEviction := isKueueEviction ||
			(!hostShutdown && hasNonShutdownDisruptionCondition(livePod)) ||
			livePod.Annotations["hibernaut.gke.io/evicted"] == "true"
		if depResolveErr != nil {
			rootFound = true
			if hostShutdown {
				break
			}
			if isKueueEviction {
				rootSuspended = true
				break
			}
			if hasExplicitEviction {
				break
			}
			return captureIntent{shouldCapture: false}
		}
		if depObj == nil || depRS == nil {
			rootFound = false
			break
		}
		rootFound = true
		rootDeleting = depObj.DeletionTimestamp != nil
		if rootDeleting {
			break
		}
		if depObj.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
			return captureIntent{shouldCapture: false}
		}
		if depObj.Annotations[workload.AnnotationCrossCluster] == "true" ||
			depObj.Labels[workload.LabelCrossCluster] == "true" {
			crossCluster = true
		}
		if eligible, _ := workload.IsEligibleHibernateDeployment(depObj); !eligible {
			return captureIntent{shouldCapture: false}
		}
		reps := ptr.Deref(depObj.Spec.Replicas, 1)
		if reps == 0 {
			if hostShutdown {
				break
			}
			if isKueueEviction {
				rootSuspended = true
				break
			}
			if workload.IsDeploymentHibernateOptedOut(depObj.Annotations) || workload.IsDeploymentHibernateOptedOut(livePod.Annotations) {
				return captureIntent{shouldCapture: false}
			}
			if !a.isPodMatchingCurrentDeploymentTemplate(ctx, livePod, depRS, depObj, sm) {
				return captureIntent{shouldCapture: false}
			}
			rootSuspended = true
			deploymentHibernate = true
		} else {
			if !hostShutdown && !hasExplicitEviction {
				return captureIntent{shouldCapture: false}
			}
			if isKueueEviction {
				rootSuspended = true
			}
		}
	case workload.KindPod:
		// Standalone Pod, Kueue PodGroup Pod, or custom-CRD-owned Pod with hibernaut.gke.io/workload-key:
		// distinguish Spot/node shutdown, Kueue eviction, and parent custom-CRD deletion.
		rootFound = true
		if livePod.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
			return captureIntent{shouldCapture: false}
		}
		if livePod.Status.Phase == corev1.PodSucceeded {
			rootCompleted = true
			break
		}
		hostShutdown := a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
		isKueueEviction := (!hostShutdown && hasPodTerminationTargetCondition(livePod)) ||
			smKueueEvicted ||
			(sm != nil && sm.GetAnnotations()[workload.AnnotationKueuePreempted] == "true") ||
			a.hasLiveKueueWorkloadEvictedForPod(ctx, livePod)
		hasExplicitEviction := isKueueEviction ||
			(!hostShutdown && hasNonShutdownDisruptionCondition(livePod)) ||
			livePod.Annotations["hibernaut.gke.io/evicted"] == "true"

		if ownerRef := metav1.GetControllerOfNoCopy(livePod); ownerRef != nil && a.dynClient != nil && !crossCluster {
			parentGVR, _ := apimeta.UnsafeGuessKindToResource(schema.FromAPIVersionAndKind(ownerRef.APIVersion, ownerRef.Kind))
			parentObj, err := a.dynClient.Resource(parentGVR).Namespace(pod.Namespace).Get(ctx, ownerRef.Name, metav1.GetOptions{})
			if err == nil && parentObj != nil {
				if ownerRef.UID != "" && parentObj.GetUID() != "" && parentObj.GetUID() != ownerRef.UID {
					rootFound = false
				} else {
					rootFound = true
					rootDeleting = parentObj.GetDeletionTimestamp() != nil
					if parentObj.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
						return captureIntent{shouldCapture: false}
					}
					if parentObj.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
						parentObj.GetLabels()[workload.LabelCrossCluster] == "true" ||
						parentObj.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
						crossCluster = true
					}
					if isUnstructuredConditionTrue(parentObj, "Completed") || isUnstructuredConditionTrue(parentObj, "Succeeded") {
						rootCompleted = true
					}
					parentSuspended := false
					if specMap, ok := parentObj.Object["spec"].(map[string]interface{}); ok && specMap != nil {
						if s, ok := specMap["suspend"].(bool); ok && s {
							parentSuspended = true
						}
						if rp, ok := specMap["runPolicy"].(map[string]interface{}); ok && rp != nil {
							if s, ok := rp["suspend"].(bool); ok && s {
								parentSuspended = true
							}
						}
					}
					if !hostShutdown && (parentSuspended || isKueueEviction || (livePod.DeletionTimestamp != nil && crossCluster)) {
						rootSuspended = true
					}
				}
			} else if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
				if hostShutdown {
					rootFound = true
				} else if isKueueEviction {
					rootFound = true
					rootSuspended = true
				} else if hasExplicitEviction && !apierrors.IsNotFound(err) {
					rootFound = true
					rootSuspended = false
				} else if livePod.DeletionTimestamp != nil {
					rootFound = false
				}
			} else {
				rootFound = true
				if !hostShutdown && isKueueEviction {
					rootSuspended = true
				}
			}
		} else {
			if !hostShutdown && (hasExplicitEviction || (livePod.DeletionTimestamp != nil && (crossCluster || metav1.GetControllerOfNoCopy(livePod) != nil))) {
				rootSuspended = true
			} else if !hostShutdown {
				standalonePodUnmarkedDelete = true
			}
		}
	default:
		rootFound = true
	}

	if rootCompleted {
		return captureIntent{shouldCapture: false}
	}

	// If the root workload is being deleted (or already gone) and is NOT a MultiKueue mirror /
	// cross-cluster continuation workload, skip capture immediately so `kubectl delete` exits
	// in <10ms without wasting a checkpoint.
	if (!rootFound || rootDeleting) && !crossCluster {
		a.log.Info("Skipping preStop checkpoint because parent workload is being deleted",
			"pod", pod.Name,
			"workloadKind", target.WorkloadKind,
			"workloadName", target.WorkloadName,
		)
		return captureIntent{shouldCapture: false}
	}

	// Verified node shutdown / preemption takes precedence over Kueue suspension and PodEviction
	// even when DeletionTimestamp != nil (for example Karpenter/Spot taint drain or Kubelet
	// GracefulNodeShutdown TerminationByKubelet), cordoning the dying GPU node and migrating.
	if a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
		}
	}

	isMultiKueueDeleting := crossCluster && (!rootFound || rootDeleting)

	// Kueue priority preemption / suspension (`spec.suspend = true`) or MultiKueue mirror eviction:
	// checkpoint GPU + CPU state to GCS, do NOT cordon the healthy GPU node, and transition to Suspended.
	if rootSuspended || isMultiKueueDeleting || smKueueEvicted {
		evLabel := "KueuePreemption"
		if deploymentHibernate {
			evLabel = "DeploymentHibernate"
		} else if isMultiKueueDeleting {
			evLabel = "MultiKueueEviction"
		}
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: !deploymentHibernate,
			disownPod:      false,
			preemptedNode:  "",
			postPhase:      "Suspended",
			reasonLabel:    evLabel,
		}
	}

	// If kubelet invoked preStop while the Pod has NO DeletionTimestamp
	// (and parent workload is not Kueue-suspended), require verified host shutdown (systemd
	// scheduled shutdown, node preempting state, or GCE metadata notice after a brief re-poll)
	// before treating it as GracefulNodeShutdown. In-place container restarts or liveness
	// probe failures never trigger bogus checkpoints.
	if livePod.DeletionTimestamp == nil {
		hostStopping := a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
		if !hostStopping && prestopShutdownRepollDelay > 0 {
			_ = sleepAgentWithContext(ctx, prestopShutdownRepollDelay)
			if a.clientset != nil && pod != nil {
				if fetchedPod, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); pErr == nil && fetchedPod != nil {
					livePod = fetchedPod
				}
			}
			if livePod.DeletionTimestamp == nil {
				hostStopping = a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
			} else if a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
		}
		if livePod.DeletionTimestamp == nil {
			if hostStopping {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
			a.log.Info("Skipping preStop capture because Pod has no DeletionTimestamp and host is not shutting down",
				"pod", livePod.Name, "node", a.effectiveNodeName(), "reason", reason)
			return captureIntent{shouldCapture: false}
		}
	}

	if standalonePodUnmarkedDelete {
		if hasNonShutdownDisruptionCondition(livePod) || livePod.Annotations["hibernaut.gke.io/evicted"] == "true" ||
			crossCluster || metav1.GetControllerOfNoCopy(livePod) != nil {
			return captureIntent{
				shouldCapture:  true,
				isKueueSuspend: true,
				disownPod:      false,
				preemptedNode:  "",
				postPhase:      "Suspended",
				reasonLabel:    "PodEviction",
			}
		}
		return captureIntent{shouldCapture: false}
	}

	// Explicit pod eviction/deletion while parent workload remains active and unsuspended
	// (e.g., kubectl delete pod, Descheduler, or Pod Disruption): checkpoint without cordoning node.
	return captureIntent{
		shouldCapture:  true,
		isKueueSuspend: false,
		disownPod:      disownForMigrating,
		preemptedNode:  "",
		postPhase:      "Migrating",
		reasonLabel:    "PodEviction",
	}
}

func (a *HibernautAgent) resolveDeploymentForPod(ctx context.Context, pod *corev1.Pod) (*appsv1.ReplicaSet, *appsv1.Deployment, error) {
	if a == nil || a.clientset == nil || pod == nil {
		return nil, nil, nil
	}
	rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
	if !hasRS {
		return nil, nil, nil
	}
	rs, err := a.clientset.AppsV1().ReplicaSets(pod.Namespace).Get(ctx, rsRef.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if rs == nil || (rsRef.UID != "" && rs.UID != "" && rs.UID != rsRef.UID) {
		return nil, nil, nil
	}
	depRef, hasDep := findControllerOwnerRefInList(rs.OwnerReferences, workload.KindDeployment)
	if !hasDep {
		return nil, nil, nil
	}
	dep, err := a.clientset.AppsV1().Deployments(pod.Namespace).Get(ctx, depRef.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return rs, nil, nil
		}
		return rs, nil, err
	}
	if dep == nil || (depRef.UID != "" && dep.UID != "" && dep.UID != depRef.UID) {
		return rs, nil, nil
	}
	return rs, dep, nil
}

func (a *HibernautAgent) resolvePodTargetWithDeployment(ctx context.Context, pod *corev1.Pod) (workload.Target, bool, *appsv1.ReplicaSet, *appsv1.Deployment, error) {
	if pod == nil {
		return workload.Target{}, false, nil, nil, nil
	}
	if t, ok := workload.ResolvePodTarget(pod); ok {
		if t.WorkloadKind == workload.KindPod && strings.TrimSpace(t.LogicalKey) != "" {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, "", t.LogicalKey)
		} else {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		}
		return t, true, nil, nil, nil
	}
	if t, ok := a.resolveGangStampedPodTarget(pod); ok {
		t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		return t, true, nil, nil, nil
	}
	if _, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet); hasRS {
		rs, dep, err := a.resolveDeploymentForPod(ctx, pod)
		if err != nil {
			return workload.Target{}, false, rs, dep, err
		}
		if dep != nil {
			if t, ok := workload.ResolveDeploymentPodTarget(pod, dep.Name); ok {
				t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, "", workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
				return t, true, rs, dep, nil
			}
		}
	}
	return workload.Target{}, false, nil, nil, nil
}

func labelsWithoutTemplateHash(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if k == workload.LabelPodTemplateHash {
			continue
		}
		out[k] = v
	}
	return out
}

// isPodMatchingCurrentDeploymentTemplate verifies that pod belongs to the Deployment's
// latest ReplicaSet and that the Deployment's pod template has not diverged from that
// ReplicaSet (catching simultaneous template edit plus scale-to-zero). Fails safe to false
// on any error or ambiguity so rollouts never trigger wasted checkpoints.
func (a *HibernautAgent) isPodMatchingCurrentDeploymentTemplate(
	ctx context.Context,
	pod *corev1.Pod,
	rs *appsv1.ReplicaSet,
	dep *appsv1.Deployment,
	sm *unstructured.Unstructured,
) bool {
	if a == nil || a.clientset == nil || pod == nil || rs == nil || dep == nil {
		return false
	}
	podHash := strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash])
	rsHash := strings.TrimSpace(rs.Labels[workload.LabelPodTemplateHash])
	if podHash == "" || rsHash == "" || podHash != rsHash {
		return false
	}
	if sm != nil && sm.Object != nil {
		smHash, _, _ := unstructured.NestedString(sm.Object, "status", "templateHash")
		if strings.TrimSpace(smHash) != "" && strings.TrimSpace(smHash) != podHash {
			return false
		}
	}
	const revAnn = "deployment.kubernetes.io/revision"
	depRev := strings.TrimSpace(dep.Annotations[revAnn])
	rsRev := strings.TrimSpace(rs.Annotations[revAnn])
	if depRev != "" && rsRev != "" && depRev != rsRev {
		return false
	}
	if len(dep.Spec.Template.Spec.Containers) > 0 || len(rs.Spec.Template.Spec.Containers) > 0 {
		if !apiequality.Semantic.DeepEqual(dep.Spec.Template.Spec, rs.Spec.Template.Spec) {
			return false
		}
	}
	if !maps.Equal(labelsWithoutTemplateHash(dep.Spec.Template.Labels), labelsWithoutTemplateHash(rs.Spec.Template.Labels)) {
		return false
	}
	if !maps.Equal(dep.Spec.Template.Annotations, rs.Spec.Template.Annotations) {
		return false
	}
	if dep.Spec.Selector == nil {
		return false
	}
	sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return false
	}
	rsList, err := a.clientset.AppsV1().ReplicaSets(pod.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
	if err != nil {
		return false
	}
	rsRevNum, rsRevOK := int64(0), false
	if rsRev != "" {
		if n, pErr := strconv.ParseInt(rsRev, 10, 64); pErr == nil {
			rsRevNum = n
			rsRevOK = true
		}
	}
	for i := range rsList.Items {
		sib := &rsList.Items[i]
		if sib.DeletionTimestamp != nil || sib.Name == rs.Name || (sib.UID != "" && rs.UID != "" && sib.UID == rs.UID) {
			continue
		}
		depRef, hasDep := findControllerOwnerRefInList(sib.OwnerReferences, workload.KindDeployment)
		if !hasDep || depRef.Name != dep.Name || (depRef.UID != "" && dep.UID != "" && depRef.UID != dep.UID) {
			continue
		}
		if strings.TrimSpace(sib.Labels[workload.LabelPodTemplateHash]) == podHash {
			continue
		}
		sibRevOK := false
		if rsRevOK {
			if sibRev := strings.TrimSpace(sib.Annotations[revAnn]); sibRev != "" {
				if sibRevNum, pErr := strconv.ParseInt(sibRev, 10, 64); pErr == nil {
					sibRevOK = true
					if sibRevNum > rsRevNum {
						return false
					}
				}
			}
		}
		if !(rsRevOK && sibRevOK) && !sib.CreationTimestamp.IsZero() && !rs.CreationTimestamp.IsZero() && sib.CreationTimestamp.After(rs.CreationTimestamp.Time) {
			return false
		}
	}
	return true
}

func isTimeoutOrCancelError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "context deadline exceeded") ||
		strings.Contains(lower, "context canceled") ||
		strings.Contains(lower, "client.timeout exceeded") ||
		strings.Contains(lower, "i/o timeout")
}

func (a *HibernautAgent) verifySnapshotCommittedWithRetry(ctx context.Context, client *gcsstore.Client, contentUID, containerName string) (*gcsstore.SnapshotIndex, error) {
	if client == nil {
		return nil, fmt.Errorf("gcs client is nil")
	}
	backoffs := []time.Duration{0, 150 * time.Millisecond, 300 * time.Millisecond, 600 * time.Millisecond}
	var lastErr error
	for i, wait := range backoffs {
		callCtx := ctx
		var cancel context.CancelFunc
		if callCtx == nil || callCtx.Err() != nil {
			callCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		}
		if wait > 0 {
			_ = sleepAgentWithContext(callCtx, wait)
		}
		idx, err := client.VerifySnapshotCommitted(callCtx, contentUID, containerName)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return idx, nil
		}
		lastErr = err
		if i == len(backoffs)-1 {
			break
		}
	}
	return nil, lastErr
}

func isAgentSnapshotActivelyRestoring(sm *unstructured.Unstructured, snapID string, now time.Time) bool {
	snapID = strings.TrimSpace(snapID)
	if sm == nil || snapID == "" {
		return false
	}
	activeID, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	if strings.TrimSpace(activeID) != snapID {
		return false
	}
	startedRaw, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreStartedAt")
	startedRaw = strings.TrimSpace(startedRaw)
	if startedRaw == "" {
		return true
	}
	ts, err := time.Parse(time.RFC3339, startedRaw)
	if err != nil {
		ts, err = time.Parse(time.RFC3339Nano, startedRaw)
	}
	if err != nil {
		return false
	}
	return now.Sub(ts) < agentActiveRestoreLeaseTTL
}

func isAgentWithinFailedSnapshotTTL(sm *unstructured.Unstructured, now time.Time) bool {
	if sm == nil {
		return false
	}
	rawTTL := strings.TrimSpace(os.Getenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"))
	ttl := defaultFailedSnapshotTTL
	if rawTTL != "" {
		const maxTTLHours = float64(math.MaxInt64) / float64(time.Hour)
		if d, err := time.ParseDuration(rawTTL); err == nil && d >= 0 {
			ttl = d
		} else if h, err := strconv.ParseFloat(rawTTL, 64); err == nil && !math.IsNaN(h) && !math.IsInf(h, 0) && h >= 0 && h <= maxTTLHours {
			if ns := h * float64(time.Hour); ns >= 0 && ns < float64(math.MaxInt64) {
				ttl = time.Duration(ns)
			}
		}
	}
	if ttl <= 0 {
		return false
	}
	tsRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastRestoreFailureTime")
	tsRaw = strings.TrimSpace(tsRaw)
	if tsRaw == "" {
		return false
	}
	ts, err := time.Parse(time.RFC3339, tsRaw)
	if err != nil {
		ts, err = time.Parse(time.RFC3339Nano, tsRaw)
	}
	if err != nil {
		return false
	}
	return now.Sub(ts) < ttl
}

// containerExitStatusWait bounds how long capture waits for kubelet to publish the terminal
// state of a workload container whose runtime task is already gone.
var containerExitStatusWait = 5 * time.Second

// containerCompletedBeforeCapture reports whether the workload container already exited with
// code 0 on its own before capture started: the container runtime no longer has a running task
// for containerID, and the live Pod reports the container terminated with exit code 0 (or the
// Pod Succeeded). It polls the Pod for up to containerExitStatusWait because kubelet publishes
// the exit about a second after the task ends, and it stops early if the task resolves again,
// kubelet reports a different running container, or the container terminated with a non-zero
// code, so those captures keep their existing path.
func (a *HibernautAgent) containerCompletedBeforeCapture(ctx context.Context, pod *corev1.Pod, containerID, containerName string) bool {
	if a.rt == nil || a.clientset == nil || pod == nil || containerID == "" {
		return false
	}
	if _, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil {
		return false
	}
	deadline := time.Now().Add(containerExitStatusWait)
	for {
		live, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil && (pod.UID == "" || live.UID == pod.UID) {
			if live.Status.Phase == corev1.PodSucceeded {
				return true
			}
			for _, cs := range live.Status.ContainerStatuses {
				if cs.Name != containerName {
					continue
				}
				if cs.State.Terminated != nil {
					return cs.State.Terminated.ExitCode == 0
				}
				if cs.State.Running != nil && snapshotruntime.StripCRIScheme(cs.ContainerID) != containerID {
					return false
				}
			}
		}
		if !time.Now().Before(deadline) || sleepAgentWithContext(ctx, 250*time.Millisecond) != nil {
			return false
		}
		if _, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil {
			return false
		}
	}
}

func (a *HibernautAgent) capturePodOnce(ctx context.Context, pod *corev1.Pod, reason string) {
	if pod == nil || a.refuseUnsupportedAgentPod(pod, "capture-preflight") {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	if ch, active := a.activeCaptures[uid]; active {
		a.mu.Unlock()
		<-ch
		return
	}
	if a.capturedPods[uid] {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()
	if rem, _ := a.gangMgr.rollbackCooldownRemaining(uid); rem > 0 {
		bypass := a.isGangEscalationCapture(pod)
		if !bypass && isGangPod(pod) && (reason == "KubeletPreStopHook" || pod.DeletionTimestamp != nil) && a.clientset != nil {
			getCtx, cancelGet := context.WithTimeout(ctx, 2*time.Second)
			livePod, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(getCtx, pod.Name, metav1.GetOptions{})
			cancelGet()
			if gErr == nil && livePod != nil && livePod.UID == pod.UID && a.isGangEscalationCapture(livePod) {
				pod = livePod
				bypass = true
			}
		}
		if !bypass {
			return
		}
	}
	a.mu.Lock()
	if ch, active := a.activeCaptures[uid]; active {
		a.mu.Unlock()
		<-ch
		return
	}
	if a.capturedPods[uid] {
		a.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	if a.activeCaptures == nil {
		a.activeCaptures = make(map[string]chan struct{})
	}
	a.activeCaptures[uid] = ch
	if a.activeCapturePods == nil {
		a.activeCapturePods = make(map[string]*corev1.Pod)
	}
	if pod != nil {
		a.activeCapturePods[uid] = pod.DeepCopy()
	}
	a.mu.Unlock()
	a.cancelAndWaitHealthyReset(uid, false)
	a.syncShutdownInhibitor(true)

	start := time.Now()
	captured := false
	defer func() {
		a.mu.Lock()
		if captured {
			if a.capturedPods == nil {
				a.capturedPods = make(map[string]bool)
			}
			a.capturedPods[uid] = true
		}
		delete(a.activeCaptures, uid)
		delete(a.activeCapturePods, uid)
		close(ch)
		a.mu.Unlock()
	}()

	if len(pod.Spec.Containers) == 0 {
		return
	}

	classifyCtx, cancelClassify := context.WithTimeout(ctx, 15*time.Second)
	intent := a.classifyCaptureIntent(classifyCtx, pod, reason)
	cancelClassify()
	if !intent.shouldCapture {
		// Do not permanently latch capturedPods[uid] when skipping capture
		// (for example on a probe-induced preStop without shutdown evidence), unless the pod
		// has already entered a terminal Succeeded/Failed phase.
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			captured = true
		}
		return
	}
	captured = true

	captureBudget := a.computeCaptureTimeout(pod, intent, reason)
	captureCtx, cancelCapture := context.WithDeadline(ctx, start.Add(captureBudget))
	defer cancelCapture()

	statusCtx, cancelStatus := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelStatus()
	if intent.preemptedNode != "" {
		preempting := intent.reasonLabel != reasonFlexStartPlannedHandoff
		if preempting {
			a.latchPreemptionDetectedAt()
		}
		a.cordonNodeOnPreemption(statusCtx, preempting)
	}

	containerName := pod.Spec.Containers[0].Name
	containerID := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName {
			containerID = snapshotruntime.StripCRIScheme(cs.ContainerID)
			break
		}
	}
	if containerID == "" {
		var err error
		containerID, err = resolvePodContainerID(captureCtx, a.rt, pod, containerName)
		if err != nil {
			a.log.Error(err, "Failed to resolve container ID for capture", "pod", pod.Name)
			a.reportOrderedGangCaptureFailed(statusCtx, pod, fmt.Sprintf("resolve container ID for capture: %v", err))
			return
		}
	}
	// A workload that exits 0 on its own just before a preemption signal leaves no running task
	// to capture. Skip capture so the Pod is neither disowned nor replaced and its parent
	// workload records the completion instead of re-running it from step 0.
	if a.containerCompletedBeforeCapture(captureCtx, pod, containerID, containerName) {
		a.log.Info("Skipping capture because the workload container already completed successfully",
			"pod", pod.Name, "reason", intent.reasonLabel)
		return
	}

	if ok, rtReason := a.verifyContainerRuntimeAllowed(captureCtx, pod, containerID, "capture"); !ok {
		a.reportOrderedGangCaptureFailed(statusCtx, pod, cmp.Or(strings.TrimSpace(rtReason), "container runtime refused for capture"))
		return
	}

	preCaptureInitPID := 0
	var preCaptureInitEntries []capturedHostPID
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(captureCtx, containerID); rErr == nil && pid > 1 {
			preCaptureInitPID = pid
			preCaptureInitEntries, _ = captureHostPIDIdentitiesWithInit([]int{pid}, pid)
		}
	}

	// Defense-in-depth pre-checkpoint RDMA/GPUDirect guard: inspect open device FDs across all
	// Pods, plus (for gang Pods only) mapped libnccl-net*.so libraries, tcpx/fastrak/rxdm UNIX
	// socket peers, and secondary netdevs before touching GPU/CRIU/Hibernaut state.
	isGang := isGangPod(pod)
	var (
		gangNS        *dataplane.NetNS
		releaseGangNS func()
	)
	if isGang && a.gangMgr != nil {
		gangNS, releaseGangNS = a.gangMgr.acquirePodNetNSRef(string(pod.UID))
	}
	hasRDMA, rdmaPID, rdmaSrc, rdmaTarget := a.scanRuntimeRDMA(preCaptureInitPID, isGang, gangNS)
	if releaseGangNS != nil {
		releaseGangNS()
	}
	if hasRDMA {
		rdmaMsg := formatRuntimeRDMAMessage(pod, rdmaPID, rdmaSrc, rdmaTarget)
		a.log.Info("Refusing pre-checkpoint capture due to unsupported runtime RDMA/GPUDirect transport",
			"pod", pod.Name, "namespace", pod.Namespace, "pid", rdmaPID, "source", rdmaSrc, "target", rdmaTarget, "gang", isGang)
		events.Emit(statusCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
			corev1.EventTypeWarning, workload.EventReasonRDMAUnsupported, rdmaMsg,
			a.eventRefsForPod(statusCtx, pod, nil)...)
		if isGang {
			a.reportGangRDMAFailed(statusCtx, pod, rdmaMsg)
		}
		return
	}

	// WorkloadKeyCollision defense-in-depth: fetch the Hibernaut CR once pre-capture
	// and reuse it for both the active-binding collision check and committed/previous
	// snapshot info without issuing redundant API GETs on the capture critical path.
	preCaptureSM := a.fetchCaptureHibernaut(statusCtx, pod)
	if collided, colSM, colDetail := a.checkCaptureMigrationCollisionWithSM(statusCtx, pod, preCaptureSM); collided {
		colMsg := fmt.Sprintf("Refused checkpoint capture for pod %s/%s due to workload key collision (%s); leaving Hibernaut status and snapshots untouched",
			pod.Namespace, pod.Name, colDetail)
		a.log.Info("WARNING: "+colMsg, "pod", pod.Name, "podUID", string(pod.UID), "detail", colDetail)
		events.Emit(statusCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
			corev1.EventTypeWarning, workload.EventReasonWorkloadKeyCollision, colMsg,
			a.eventRefsForPod(statusCtx, pod, colSM)...)
		return
	}

	contentUID := workload.FormatShardedSnapshotID(pod.Name, start)
	a.trackActiveCaptureSnapshot(contentUID, 1)
	defer a.trackActiveCaptureSnapshot(contentUID, -1)
	releaseCaptureYield := gcsstore.AcquireLiveTailYield()
	defer releaseCaptureYield()

	prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID := extractCommittedAndPreviousSnapshotInfo(preCaptureSM)
	uploadBucket := a.selectUploadBucketForHibernaut(pod, preCaptureSM)
	uploadClient := a.uploadClientForPodAndBucket(pod, uploadBucket)
	a.log.Info("Starting checkpoint on preemption/eviction signal",
		"pod", pod.Name,
		"node", a.effectiveNodeName(),
		"reason", intent.reasonLabel,
		"kueueSuspend", intent.isKueueSuspend,
		"contentUID", contentUID,
		"uploadBucket", uploadBucket,
		"captureBudget", captureBudget.String(),
		"previousCommittedSnapshotID", prevCommittedID,
	)

	if a.multiNodeRayActive() && workload.IsRayClusterMemberPod(pod) {
		rayCfg, ghostClamped, ghostErr := applyRayGhostLimitOverrideChecked(a.cfg, pod, true)
		if ghostErr != nil {
			a.log.Error(ghostErr, "Refusing pre-freeze Ray capture due to malformed ghost limit annotation", "pod", pod.Name, "contentUID", contentUID)
			events.Emit(statusCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
				corev1.EventTypeWarning, gang.ReasonConfigConflict, ghostErr.Error(),
				a.eventRefsForPod(statusCtx, pod, preCaptureSM)...)
			if isGang {
				a.reportGangRDMAFailed(statusCtx, pod, ghostErr.Error())
			}
			a.handleFailedCheckpointOrUploadWithSourceState(statusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, false, start, intent, ghostErr, nil, nil)
			return
		}
		if ghostClamped {
			clampMsg := fmt.Sprintf("Ray CRIU ghost limit annotation %q exceeds uint32 cap (%d bytes); clamped to %d bytes",
				strings.TrimSpace(pod.Annotations[gang.AnnGangGhostLimit]), gang.MaxRayGhostLimitBytes, gang.MaxRayGhostLimitBytes)
			a.log.Info("WARNING: "+clampMsg, "pod", pod.Name)
			events.Emit(statusCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
				corev1.EventTypeWarning, gang.ReasonRayGhostLimitCapped, clampMsg,
				a.eventRefsForPod(statusCtx, pod, preCaptureSM)...)
		}
		ghostLimit := uint32(gang.MinRayGhostLimitBytes)
		if rayCfg != nil && rayCfg.CRIU.GhostLimit > 0 {
			ghostLimit = rayCfg.CRIU.GhostLimit
		}
		ghostProcRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
		ghostDeadline := time.Now().Add(defaultGhostFileScanTimeout)
		var ghostPIDs []int
		if preCaptureInitPID > 1 {
			ghostPIDs = collectProcessTreePIDsAtWithDeadline(ghostProcRoot, preCaptureInitPID, ghostDeadline)
		}
		if a.gangMgr != nil {
			ghostPIDs = append(ghostPIDs, a.gangMgr.containerHostPIDs(captureCtx, pod)...)
		}
		if viol, found, timedOut := scanDeletedGhostFilesAt(ghostProcRoot, ghostPIDs, ghostLimit, ghostDeadline, nil); found {
			ghostMsg := fmt.Sprintf("Refusing pre-freeze capture for pod %s/%s: deleted open file %q (pid %d fd %s) is %d bytes, exceeding CRIU ghost limit %d bytes",
				pod.Namespace, pod.Name, viol.target, viol.pid, viol.fd, viol.size, viol.limit)
			a.log.Info("WARNING: "+ghostMsg, "pod", pod.Name, "pid", viol.pid, "fd", viol.fd, "size", viol.size, "ghostLimit", viol.limit)
			events.Emit(statusCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
				corev1.EventTypeWarning, gang.ReasonGhostFileTooLarge, ghostMsg,
				a.eventRefsForPod(statusCtx, pod, preCaptureSM)...)
			if isGang {
				a.reportGangRDMAFailed(statusCtx, pod, ghostMsg)
			}
			a.handleFailedCheckpointOrUploadWithSourceState(statusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, false, start, intent, fmt.Errorf("%s: %s", gang.ReasonGhostFileTooLarge, ghostMsg), nil, nil)
			return
		} else if timedOut {
			a.log.Info("WARNING: pre-freeze deleted ghost-file scan reached deadline before completing",
				"pod", pod.Name, "timeout", defaultGhostFileScanTimeout.String())
		}
	}

	// Verify host MemAvailable, cgroup headroom, and staging
	// filesystem headroom (allowing spillover strictly onto verified NVMe Local SSD) before
	// touching GPU state or dispatching background "Snapshotting" status/disown updates.
	captureStageRes, captureBasePath, preflightErr := a.reserveCapturePreflightHeadroomForCapture(captureCtx, pod, containerID, false)
	if preflightErr != nil {
		a.log.Error(preflightErr, "Checkpoint pre-flight headroom check rejected capture", "pod", pod.Name, "contentUID", contentUID)
		a.reportOrderedGangCaptureFailed(statusCtx, pod, fmt.Sprintf("checkpoint preflight headroom check failed: %v", preflightErr))
		a.handleFailedCheckpointOrUploadWithSourceState(statusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, false, start, intent, fmt.Errorf("checkpoint preflight headroom check failed: %w", preflightErr), nil, nil)
		return
	}
	defer captureStageRes.Release()

	// Record inProgressSnapshotID without overwriting lastSnapshotID so that if this
	// checkpoint fails or is cut short by VM termination before commit, the previous
	// committed snapshot (lastSnapshotID) remains intact for rollback.
	//
	// Launch the Kubernetes "Snapshotting" status update, PreemptionDetected
	// event emission, and Pod OwnerReference/label disownment concurrently in a background
	// goroutine so GPU quiesce and CUDA host evacuation start ~100-350ms sooner.
	stateLabel := "GPU + CPU state"
	if a.isCPUNodeClass() || !workload.PodRequestsGPUs(pod) {
		stateLabel = "CPU process state"
	}
	detectMsg := workload.FormatCaptureDetectedMessage(intent.reasonLabel, stateLabel, contentUID)
	snapFields := map[string]interface{}{
		"phase":                    "Snapshotting",
		"inProgressSnapshotID":     contentUID,
		"inProgressSnapshotBucket": uploadBucket,
		"captureDeadline":          start.Add(captureBudget).UTC().Format(time.RFC3339),
		"containerName":            containerName,
		"activePod":                pod.Name,
		"activePodUID":             string(pod.UID),
		"currentNode":              a.effectiveNodeName(),
		"targetNode":               "",
		"preemptedNode":            intent.preemptedNode,
		"message":                  detectMsg,
	}
	if intent.isKueueSuspend {
		snapFields["kueueEvicted"] = true
	}
	metrics.Default().RecordPreemption(intent.reasonLabel)
	captureCommitted := false
	gangCut := a.gangBeginCutWithEstimate(captureCtx, pod, intent, preCaptureSM)
	abortUnstartedGangCapture := func(fitErr error) {
		captured = false
		if reason == reasonFlexStartPlannedHandoff && a.gangMgr != nil {
			dedupKey := string(pod.UID)
			if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
				dedupKey = pod.Namespace + "/" + target.HibernautName
			}
			a.mu.Lock()
			delete(a.plannedTermTriggered, dedupKey)
			a.mu.Unlock()
		}
		a.log.Error(fitErr, "Gang cut deadline no longer fits before checkpoint start; aborting capture without status write or disown", "pod", pod.Name)
		fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer fCancel()
		gangCut.FinishFailed(fCtx, fitErr.Error())
	}
	if gangCut != nil {
		defer gangCut.Close()
		if gangErr := gangCut.Wait(captureCtx); gangErr != nil {
			captured = false
			if reason == reasonFlexStartPlannedHandoff && a.gangMgr != nil {
				dedupKey := string(pod.UID)
				if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
					dedupKey = pod.Namespace + "/" + target.HibernautName
				}
				a.mu.Lock()
				delete(a.plannedTermTriggered, dedupKey)
				a.mu.Unlock()
			}
			a.log.Error(gangErr, "Gang cut coordination failed before freeze; aborting capture without status write or disown", "pod", pod.Name)
			return
		}
		var cancelGangDeadline context.CancelFunc
		captureCtx, cancelGangDeadline = gangCut.withDeadlineContext(captureCtx)
		defer cancelGangDeadline()
		defer func() {
			if !captureCommitted {
				fCtx, fCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				defer fCancel()
				gangCut.FinishFailed(fCtx, "capture or upload failed after gang cut entered")
			}
		}()
		if fitErr := gangCut.checkDeadlineFit(time.Now()); fitErr != nil {
			abortUnstartedGangCapture(fitErr)
			return
		}
	}
	var earlyStatusPersisted atomic.Bool
	earlyStatusDone := make(chan struct{})
	var earlyStatusCloseOnce sync.Once
	var waitPreDump func(context.Context) error
	startPreDump := func() {
		waitPreDump = a.startPreDumpMetadataTasksWithStatus(ctx, pod, snapFields, detectMsg, intent.disownPod, &earlyStatusPersisted, earlyStatusDone)
	}
	// For gang cuts, defer pre-dump status write and irreversible Pod disownment
	// until after the final pre-executor checkDeadlineFit succeeds.
	if gangCut == nil {
		startPreDump()
	}
	joinPreDumpMetadata := func(joinCtx context.Context) {
		if waitPreDump != nil {
			_ = waitPreDump(joinCtx)
			return
		}
		earlyStatusCloseOnce.Do(func() { close(earlyStatusDone) })
	}

	var stagedTmpDirMu sync.Mutex
	var stagedTmpDir string
	var deferredKillMu sync.Mutex
	var deferredKillTargets []capturedHostPID
	var deferredInitHostPID int
	var deferredSelectedHostPID int
	var sourceStopped bool
	var sourceTerminated bool
	var workersAsyncWG sync.WaitGroup

	var sourceDNSNameservers []string
	if preCaptureInitPID > 1 {
		sourceDNSNameservers, _ = readContainerResolvConfNameservers(preCaptureInitPID)
	}

	req := executor.CheckpointRequest{
		ContainerID:    containerID,
		ContainerName:  containerName,
		ContentUID:     contentUID,
		StartedAt:      start,
		NodeName:       a.effectiveNodeName(),
		PodName:        pod.Name,
		PodNamespace:   pod.Namespace,
		PodIP:          pod.Status.PodIP,
		PodIPs:         podStatusIPs(pod),
		DNSNameservers: sourceDNSNameservers,
		Pod: compat.Environment{
			Image: pod.Spec.Containers[0].Image,
		},
		PodEmptyDirMounts:        podEmptyDirMountSpecs(pod, containerName),
		SharedEmptyDirMountPaths: sharedEmptyDirMountPaths(pod, containerName),
		SecurityFingerprint:      workload.ComputePodSecurityFingerprint(&pod.Spec),
		SecurityAdvisory:         workload.FormatSecurityAdvisoryProfiles(&pod.Spec),
		LeaveRunning:             false,
		DeferSourceKill:          true,
		BeforeCUDACheckpoint: func(hookCtx context.Context) func() {
			if a.isCPUNodeClass() {
				return nil
			}
			return a.ensureNVMLPauseManager().PauseForPhase(hookCtx, "checkpoint", pod)
		},
		OnSourceStopped: func(pids []int) {
			initPID := preCaptureInitPID
			if initPID <= 1 && len(pids) > 0 && pids[0] > 1 {
				initPID = pids[0]
			}
			selectedPID := 0
			if preCaptureInitPID != 0 && len(pids) > 0 && pids[0] > 1 {
				selectedPID = pids[0]
			}
			identities, verified := captureHostPIDIdentitiesWithInit(pids, initPID)
			if len(preCaptureInitEntries) > 0 {
				hasInit := false
				for i := range identities {
					if identities[i].isInit {
						hasInit = true
						break
					}
				}
				if !hasInit {
					identities = append(slices.Clone(preCaptureInitEntries), identities...)
					verified = true
				}
			}
			deferredKillMu.Lock()
			sourceStopped = verified || len(pids) == 0
			deferredInitHostPID = initPID
			deferredSelectedHostPID = selectedPID
			deferredKillTargets = identities
			deferredKillMu.Unlock()
		},
		BeforeCRIUDump: func(hookCtx context.Context) error {
			if err := gangCut.VerifyPlugged(hookCtx); err != nil {
				return err
			}
			gangCut.RefreshSocketSnapshot()
			gangCut.CaptureThreadAffinities(hookCtx)
			if waitPreDump == nil {
				return nil
			}
			return waitPreDump(hookCtx)
		},
		CuInterposeRequested: isCuInterposeEnabled(pod),
		Clientset:            a.clientset,
		OnPhaseTimings:       recordCheckpointPhaseMetrics,
	}

	// Task 2.6: Single consolidated streaming engine (direct page-server + parallel GCS workers).
	var pipeSession *gcsstore.PipelinedUploadSession
	var pageServerClientFile *os.File
	closePageServerClientFile := func() {
		if pageServerClientFile != nil {
			_ = pageServerClientFile.Close()
			pageServerClientFile = nil
		}
	}
	defer closePageServerClientFile()
	if uploadClient != nil {
		var pipeErr error
		pipeSession, pipeErr = uploadClient.StartPipelinedUpload(captureCtx, captureBasePath, contentUID, containerName, a.log)
		if pipeErr != nil {
			a.log.Error(pipeErr, "Failed to initialize direct page-server GCS uploader", "pod", pod.Name)
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			joinPreDumpMetadata(failStatusCtx)
			a.handleFailedCheckpointOrUploadWithSourceState(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, false, start, intent, fmt.Errorf("initialize page-server uploader: %w", pipeErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		pageServerClientFile, pipeErr = pipeSession.AcquirePageServerClientFile()
		if pipeErr != nil {
			pipeSession.Abort()
			a.log.Error(pipeErr, "Failed to acquire pre-connected page-server socket", "pod", pod.Name)
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			joinPreDumpMetadata(failStatusCtx)
			a.handleFailedCheckpointOrUploadWithSourceState(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, false, start, intent, fmt.Errorf("acquire page-server socket: %w", pipeErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		req.PageServerFile = pageServerClientFile
		req.PageServerPort = 0
		req.OnTargetPIDsResolved = pipeSession.SetAllowedDirectDumpPIDs
		req.OnStagingDirReady = pipeSession.StartSidecarStreaming
	}

	prevStagingCb := req.OnStagingDirReady
	req.OnStagingDirReady = func(dir string) {
		stagedTmpDirMu.Lock()
		stagedTmpDir = dir
		stagedTmpDirMu.Unlock()
		if prevStagingCb != nil {
			prevStagingCb(dir)
		}
	}

	if gangCut != nil {
		req.Gang = gangCut.Manifest()
	}
	req.SkipOrphanEpoll = a.shouldSkipOrphanEpollForPod(captureCtx, pod, req.Gang)

	var preExecErr error
	if gangCut != nil {
		preExecErr = gangCut.checkDeadlineFit(time.Now())
	}
	// Elevate parent Pod slice + container scope cgroup v2 memory.max / memory.high during terminal GPU evacuation,
	// with an unconditional defer restoring original memory.max limits on any aborted or panicking checkpoint path.
	var elevatedMemcg []memcgElevationEntry
	if preExecErr == nil && !req.LeaveRunning && a.shouldRelaxMemcgOnEvacuate(pod) {
		elevatedMemcg = a.elevateMemcgForEvacuation(captureCtx, pod, containerID)
		// On committed terminal capture, the source container is SIGKILLed immediately after commit,
		// so clear the on-disk memcg marker alongside releasing the in-memory reservation.
		defer func() {
			if !captureCommitted {
				a.restoreMemcgLimits(pod, elevatedMemcg)
			} else {
				a.releaseMemcgReservation(elevatedMemcg)
				for _, e := range elevatedMemcg {
					if e.markerPath != "" {
						_ = os.Remove(e.markerPath)
					}
				}
			}
		}()
	}
	if pipeSession != nil {
		if podSliceDir, containerDir := a.resolveContainerMemcgDirs(captureCtx, containerID); podSliceDir != "" || containerDir != "" {
			pipeSession.SetTargetCgroupPaths(podSliceDir, containerDir)
		}
	}
	ensureDeferredSourceTerminated := func(reason string) {
		// rule 4: Wait for any in-flight workers_async goroutine before running
		// the full post-commit container termination.
		workersAsyncWG.Wait()
		deferredKillMu.Lock()
		if !sourceStopped || sourceTerminated {
			deferredKillMu.Unlock()
			return
		}
		sourceTerminated = true
		targets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()

		killCtx, cancelKill := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancelKill()
		a.terminateStoppedCheckpointedContainer(killCtx, pod, containerID, targets, reason)
	}
	defer ensureDeferredSourceTerminated("capture_exit_guard")

	captureCfg := a.cfg
	if captureCfg != nil && strings.TrimSpace(captureBasePath) != "" && captureBasePath != captureCfg.Storage.BasePath {
		cfgCopy := *captureCfg
		cfgCopy.Storage.BasePath = captureBasePath
		captureCfg = &cfgCopy
	}
	captureCfg = applyRayGhostLimitOverride(captureCfg, pod, a.multiNodeRayActive())
	execCtx := captureCtx
	if uploaderReserveMiB := resolveCaptureUploaderReserveMiB(uploadClient, pipeSession); uploaderReserveMiB > 0 {
		execCtx = cuda.WithUploaderReserveMiB(execCtx, uploaderReserveMiB)
	}
	if gangCut != nil {
		if ghOpts, ok := gangCut.GateHeldQuiesceOptions(); ok {
			execCtx = cuda.WithGateHeldQuiesce(execCtx, ghOpts)
		}
	}
	err := preExecErr
	if err == nil && gangCut != nil {
		err = gangCut.checkDeadlineFit(time.Now())
	}
	executorStarted := false
	if err == nil {
		if gangCut != nil {
			startPreDump()
		}
		executorStarted = true
		err = checkpointExecutorFn(execCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, captureCfg)
	}
	closePageServerClientFile()
	localDuration := time.Since(start).Round(time.Millisecond)
	if err != nil {
		var pipeQuotaErr error
		if pipeSession != nil {
			if pe := pipeSession.FirstErr(); gcsstore.IsQuotaExhausted(pe) {
				pipeQuotaErr = pe
			}
			pipeSession.Abort()
			if pipeQuotaErr == nil {
				if pe := pipeSession.FirstErr(); gcsstore.IsQuotaExhausted(pe) {
					pipeQuotaErr = pe
				}
			}
		}
		postFailCtx, cancelPostFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancelPostFail()
		// Join pre-dump metadata tasks BEFORE any source container SIGKILL and BEFORE rollback/failure
		// status writes so Pod disownment settles before exit 137 and "Snapshotting" never overwrites rollback.
		joinPreDumpMetadata(postFailCtx)

		workersAsyncWG.Wait()
		timedOutOrCanceled := isTimeoutOrCancelError(err) || captureCtx.Err() != nil
		survivingNode := strings.TrimSpace(intent.preemptedNode) == ""
		deferredKillMu.Lock()
		wasStopped := sourceStopped
		sourceTerminated = true
		extraTargets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()
		// Force-terminate the container before cleaning staged tmpfs or restoring tight memory.max
		// whenever GPU/CRIU state was mutated, memcg was elevated, or capture timed out on a surviving node.
		sourceKilled := false
		if wasStopped {
			a.terminateStoppedCheckpointedContainer(postFailCtx, pod, containerID, extraTargets, "checkpoint_error")
			sourceKilled = true
		} else if executorStarted && (len(elevatedMemcg) > 0 || executor.CheckpointNeedsSourceKill(err) || (survivingNode && timedOutOrCanceled)) {
			a.forceKillUnsafeCheckpointedContainer(postFailCtx, pod, containerID, err)
			for _, entry := range extraTargets {
				if sigkillHostPIDFn != nil && matchesCapturedHostPID(entry, "") {
					_ = sigkillHostPIDFn(entry.pid)
				}
			}
			sourceKilled = true
		}
		// Always free staged tmpfs / artifact directories synchronously on failed capture,
		// even when the pod has no cgroup memory limit (len(elevatedMemcg) == 0).
		stagedTmpDirMu.Lock()
		tmpDirToClean := strings.TrimSpace(stagedTmpDir)
		stagedTmpDirMu.Unlock()
		if tmpDirToClean != "" {
			_ = os.RemoveAll(tmpDirToClean)
		}
		ephemBase := ""
		if a.gcsClient != nil {
			ephemBase = a.gcsClient.EphemeralStagingBasePath
		}
		if strings.TrimSpace(captureBasePath) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(captureBasePath, ephemBase, contentUID)
		}
		if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" && a.cfg.Storage.BasePath != captureBasePath {
			gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, ephemBase, contentUID)
		}
		if len(elevatedMemcg) > 0 {
			a.restoreMemcgLimits(pod, elevatedMemcg)
		}
		a.log.Error(err, "Checkpoint failed", "pod", pod.Name, "duration", localDuration.String())
		failErr := fmt.Errorf("checkpoint failed after %s: %w", localDuration.String(), err)
		if pipeQuotaErr != nil {
			failErr = fmt.Errorf("checkpoint failed after %s (%w; checkpoint error: %v)", localDuration.String(), pipeQuotaErr, err)
		}
		if gangCut != nil && !executorStarted {
			if !sourceKilled {
				abortUnstartedGangCapture(err)
				return
			}
			gangCut.FinishFailed(postFailCtx, err.Error())
		}
		a.handleFailedCheckpointOrUploadWithSourceState(postFailCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, extraTargets, sourceKilled, start, intent, failErr, &earlyStatusPersisted, earlyStatusDone)
		return
	}
	joinPreDumpMetadata(captureCtx)

	// Flush dirty filesystem state on every writable externalized persistent/dataset
	// mount (CSI PD ext4/xfs, Filestore nfs/nfs4, lustre, fuse*) via unix.Syncfs after CRIU
	// dump stops all workload tasks and BEFORE committing gcs-index.json to GCS so a Spot VM
	// power-off immediately post-commit never loses buffered dataset/checkpoint writes.
	deferredKillMu.Lock()
	syncInitPID := deferredInitHostPID
	deferredKillMu.Unlock()
	if syncInitPID <= 1 {
		syncInitPID = preCaptureInitPID
	}
	if syncErr := a.syncWritableExternalMountsBeforeCommit(captureCtx, pod, containerName, syncInitPID); syncErr != nil {
		if pipeSession != nil {
			pipeSession.Abort()
		}
		a.log.Error(syncErr, "Pre-commit syncfs on writable externalized mount failed; aborting snapshot commit",
			"pod", pod.Name, "contentUID", contentUID)
		ensureDeferredSourceTerminated("syncfs_failed")
		stagedTmpDirMu.Lock()
		tmpDirToClean := strings.TrimSpace(stagedTmpDir)
		stagedTmpDirMu.Unlock()
		if tmpDirToClean != "" {
			_ = os.RemoveAll(tmpDirToClean)
		}
		ephemBase := ""
		if a.gcsClient != nil {
			ephemBase = a.gcsClient.EphemeralStagingBasePath
		}
		if strings.TrimSpace(captureBasePath) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(captureBasePath, ephemBase, contentUID)
		}
		if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" && a.cfg.Storage.BasePath != captureBasePath {
			gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, ephemBase, contentUID)
		}
		if len(elevatedMemcg) > 0 {
			a.restoreMemcgLimits(pod, elevatedMemcg)
		}
		failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancelFail()
		a.handleFailedCheckpointOrUploadWithSourceState(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, true, start, intent, fmt.Errorf("pre-commit syncfs failed: %w", syncErr), &earlyStatusPersisted, earlyStatusDone)
		return
	}

	// In opt-in workers_async mode, asynchronously SIGKILL only verified
	// non-init worker PIDs while retaining stopped container PID 1 (initHostPID) AND Hop 2+
	// restored root child pids[0] (selectedHostPID) until post-commit so snapshot-restore-proxy
	// never wakes up from wait() and exits 137 while GCS upload is still in flight.
	if a.effectiveDeferSourceKillMode() == deferSourceKillWorkersAsync {
		deferredKillMu.Lock()
		wasStopped := sourceStopped
		alreadyTerm := sourceTerminated
		initPIDSnap := deferredInitHostPID
		selectedPIDSnap := deferredSelectedHostPID
		allTargets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()
		if wasStopped && !alreadyTerm {
			workerTargets := make([]capturedHostPID, 0, len(allTargets))
			for _, entry := range allTargets {
				if entry.pid <= 1 || entry.isInit || (initPIDSnap > 1 && entry.pid == initPIDSnap) || (selectedPIDSnap > 1 && entry.pid == selectedPIDSnap) {
					continue
				}
				workerTargets = append(workerTargets, entry)
			}
			if len(workerTargets) == 0 {
				a.log.Info("no non-init worker targets for workers_async; retaining stopped init until post-commit",
					"pod", pod.Name,
					"contentUID", contentUID,
					"initHostPID", initPIDSnap,
					"selectedHostPID", selectedPIDSnap,
				)
			} else {
				workersAsyncWG.Add(1)
				go func(nonInit []capturedHostPID, keepInitPID, keepSelectedPID int) {
					defer workersAsyncWG.Done()
					killedWorkers := 0
					for _, entry := range nonInit {
						if entry.pid <= 1 || entry.isInit || (keepInitPID > 1 && entry.pid == keepInitPID) || (keepSelectedPID > 1 && entry.pid == keepSelectedPID) {
							continue
						}
						if sigkillHostPIDFn != nil && matchesCapturedHostPID(entry, "") {
							if kErr := sigkillHostPIDFn(entry.pid); kErr == nil || errors.Is(kErr, syscall.ESRCH) {
								killedWorkers++
							}
						}
					}
					a.log.Info("Terminated non-init dump-tree workers asynchronously during GCS upload tail",
						"pod", pod.Name,
						"contentUID", contentUID,
						"initHostPID", keepInitPID,
						"selectedHostPID", keepSelectedPID,
						"workerTargetCount", len(nonInit),
						"verifiedKilledWorkers", killedWorkers,
					)
				}(workerTargets, initPIDSnap, selectedPIDSnap)
			}
		}
	}

	// Re-verify active Pod UID binding immediately before committing gcs-index.json
	// and updating Hibernaut status so a colliding Pod never commits over another Pod's migration.
	// Bound the check to min(1s, remaining captureCtx) and fail open on timeout or transient error
	// since CAS status promotion still guards the final CR commit.
	preCommitBudget := time.Second
	if dl, hasDeadline := captureCtx.Deadline(); hasDeadline {
		if rem := time.Until(dl); rem < preCommitBudget {
			preCommitBudget = rem
		}
	}
	collidedBeforeCommit := false
	var colSM *unstructured.Unstructured
	var colDetail string
	if preCommitBudget > 0 && captureCtx.Err() == nil {
		preCommitCheckCtx, cancelPreCommitCheck := context.WithTimeout(captureCtx, preCommitBudget)
		collidedBeforeCommit, colSM, colDetail = a.checkCaptureMigrationCollision(preCommitCheckCtx, pod)
		cancelPreCommitCheck()
	}
	if collidedBeforeCommit {
		if pipeSession != nil {
			pipeSession.Abort()
		}
		ensureDeferredSourceTerminated("workload_key_collision")
		if len(elevatedMemcg) > 0 {
			a.restoreMemcgLimits(pod, elevatedMemcg)
		}
		stagedTmpDirMu.Lock()
		tmpDirToClean := strings.TrimSpace(stagedTmpDir)
		stagedTmpDirMu.Unlock()
		if tmpDirToClean != "" {
			_ = os.RemoveAll(tmpDirToClean)
		}
		ephemBase := ""
		if a.gcsClient != nil {
			ephemBase = a.gcsClient.EphemeralStagingBasePath
		}
		if strings.TrimSpace(captureBasePath) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(captureBasePath, ephemBase, contentUID)
		}
		if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" && a.cfg.Storage.BasePath != captureBasePath {
			gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, ephemBase, contentUID)
		}
		if a.gcsClient != nil && contentUID != "" && contentUID != prevCommittedID {
			cleanupClient := a.uploadClientForPodAndBucket(pod, uploadBucket)
			go func(cl *gcsstore.Client, snapID string) {
				delCtx, cancelDel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancelDel()
				_, _ = cl.DeleteSnapshot(delCtx, snapID, a.log)
			}(cleanupClient, contentUID)
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancelCleanup()
		a.casClearCollisionInProgressSnapshotID(cleanupCtx, pod, contentUID)
		colMsg := fmt.Sprintf("Refused to commit snapshot %s for pod %s/%s due to workload key collision (%s); cleaned up uncommitted artifacts and left Hibernaut status untouched",
			contentUID, pod.Namespace, pod.Name, colDetail)
		a.log.Info("WARNING: "+colMsg, "pod", pod.Name, "podUID", string(pod.UID), "contentUID", contentUID, "detail", colDetail)
		events.Emit(cleanupCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(),
			corev1.EventTypeWarning, workload.EventReasonWorkloadKeyCollision, colMsg,
			a.eventRefsForPod(cleanupCtx, pod, colSM)...)
		if intent.disownPod {
			a.disownAndDeletePod(cleanupCtx, pod)
		}
		return
	}

	uploadSummary := ""
	var totalBytes int64
	var throughputMBps float64
	if uploadClient != nil && pipeSession != nil {
		stats, upErr := pipeSession.Finish(captureCtx)
		if upErr != nil {
			a.log.Error(upErr, "Pipelined GCS upload failed", "pod", pod.Name, "contentUID", contentUID)
			ensureDeferredSourceTerminated("gcs_upload_failed")
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			if a.handleFailedCheckpointOrUploadWithGang(withPostPersistOuterContext(failStatusCtx, ctx), pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, true, start, intent, fmt.Errorf("%s upload failed: %w", storageLabelForClient(uploadClient), upErr), &earlyStatusPersisted, earlyStatusDone, gangCut) {
				captureCommitted = true
			}
			return
		}
		if stats.TailDuration > 0 {
			metrics.Default().ObservePhaseDuration("checkpoint", "gcs_upload_tail", stats.TailDuration.Seconds())
		}
		// Explicitly verify (with short backoff retries for transient errors) that gcs-index.json,
		// checkpoint-manifest.yaml, and pstree.img are durably committed in GCS before promoting contentUID.
		if _, verifyErr := a.verifySnapshotCommittedWithRetry(captureCtx, uploadClient, contentUID, containerName); verifyErr != nil {
			a.log.Error(verifyErr, "Snapshot commit verification failed in GCS", "pod", pod.Name, "contentUID", contentUID)
			ensureDeferredSourceTerminated("gcs_verify_failed")
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			if a.handleFailedCheckpointOrUploadWithGang(withPostPersistOuterContext(failStatusCtx, ctx), pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, containerID, nil, true, start, intent, fmt.Errorf("%s commit verification failed: %w", storageLabelForClient(uploadClient), verifyErr), &earlyStatusPersisted, earlyStatusDone, gangCut) {
				captureCommitted = true
			}
			return
		}
		totalBytes = stats.TotalBytes
		throughputMBps = stats.ThroughputMBps
		uploadSummary = formatSnapshotUploadSummary(uploadClient, contentUID, stats)
	}

	captureCommitted = true
	isFixedIdentity := false
	if t, ok := resolvePodMigrationTarget(pod); ok && t.FixedPodIdentity {
		isFixedIdentity = true
	}
	deferKillForFixedDelete := isFixedIdentity && intent.disownPod
	if strings.TrimSpace(intent.preemptedNode) == "" && !deferKillForFixedDelete {
		// On surviving nodes (Kueue eviction or non-fixed-identity manual preemption),
		// terminate the TASK_STOPPED container before publishing Migrating/Suspended
		// status so node GPUs and container resources are released before replacement scheduling.
		// FixedPodIdentity Pods being deleted stay TASK_STOPPED until Pod deletion runs first
		// so kubelet does not transiently respawn a restartPolicy=Always container.
		ensureDeferredSourceTerminated("post_commit_surviving_node")
	}
	commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelCommit()
	promoteCtx := withPostPersistOuterContext(commitCtx, ctx)
	var podDeleted bool
	if gangCut != nil {
		deleteSkipped, outcome := a.promoteCommittedCaptureDetailed(promoteCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, &earlyStatusPersisted, earlyStatusDone, gangBeforeDeleteHook(gangCut, contentUID), &podDeleted)
		_, _, retryDeleted := a.finishGangAfterPromotion(ctx, pod, gangCut, contentUID, deleteSkipped, outcome)
		if deleteSkipped {
			podDeleted = retryDeleted
		}
	} else {
		_, _ = a.promoteCommittedCaptureDetailed(promoteCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, &earlyStatusPersisted, earlyStatusDone, nil, &podDeleted)
	}
	if deferKillForFixedDelete && podDeleted {
		waitCtx, cancelWait := context.WithTimeout(context.WithoutCancel(ctx), fixedIdentityDeleteObserveTimeout)
		if !a.waitForPodDeletionObserved(waitCtx, pod) {
			a.log.Info("Timed out waiting for FixedPodIdentity Pod DeletionTimestamp before terminating stopped container",
				"pod", pod.Name, "podUID", string(pod.UID))
		}
		cancelWait()
		ensureDeferredSourceTerminated("post_commit_fixed_identity_deleted")
	} else if deferKillForFixedDelete {
		ensureDeferredSourceTerminated("post_commit_delete_failed")
	} else {
		ensureDeferredSourceTerminated("post_commit_preempted_node")
	}
}

func (a *HibernautAgent) finishGangAfterPromotion(ctx context.Context, pod *corev1.Pod, gangCut *gangCutSession, contentUID string, deleteSkipped bool, outcome promoteOutcome) (bool, bool, bool) {
	if gangCut == nil {
		return false, false, false
	}
	switch outcome {
	case promoteSucceeded, promoteNotFound:
		return a.finishGangPostPersistCommit(ctx, pod, gangCut, contentUID, deleteSkipped)
	case promoteAbortedByWatchdog:
		outerCtx := postPersistOuterContext(ctx)
		failCtx, cancelFail := a.boundedPostPersistContext(ctx, outerCtx, pod, 15*time.Second)
		gangCut.FinishFailed(failCtx, fmt.Sprintf("snapshot %s promotion aborted by watchdog", contentUID))
		cancelFail()
		return false, true, false
	case promoteSuperseded, promoteFailedTransient:
		// Never report MemberFailed here: on transient status errors the controller
		// can still promote and adopt the uploaded snapshot, and on superseded
		// promotions the cut deadline or succeeding owner governs the generation.
		return false, false, false
	default:
		return false, false, false
	}
}

func (a *HibernautAgent) finishGangPostPersistCommit(ctx context.Context, pod *corev1.Pod, gangCut *gangCutSession, contentUID string, deleteSkipped bool) (bool, bool, bool) {
	// Not clamped to the cut deadline: a late report is counted if it lands
	// before the controller's next tick and is a no-op after an abort.
	outerCtx := postPersistOuterContext(ctx)
	gangCommitCtx, cancelGangCommit := a.boundedPostPersistContext(ctx, outerCtx, pod, 15*time.Second)
	defer cancelGangCommit()
	return a.finishGangCommittedCaptureDetailed(outerCtx, gangCommitCtx, gangCut, pod, contentUID, deleteSkipped)
}

func (a *HibernautAgent) finishGangCommittedCapture(ctx, commitCtx context.Context, gangCut *gangCutSession, pod *corev1.Pod, contentUID string, deleteSkipped bool) (bool, bool) {
	committed, terminal, _ := a.finishGangCommittedCaptureDetailed(ctx, commitCtx, gangCut, pod, contentUID, deleteSkipped)
	return committed, terminal
}

func (a *HibernautAgent) finishGangCommittedCaptureDetailed(ctx, commitCtx context.Context, gangCut *gangCutSession, pod *corev1.Pod, contentUID string, deleteSkipped bool) (bool, bool, bool) {
	committed, terminal := gangCut.FinishCommitted(commitCtx, contentUID)
	deleted := false
	if deleteSkipped {
		delCtx, cancelDel := a.boundedPostPersistContext(ctx, postPersistOuterContext(ctx), pod, 10*time.Second)
		deleted = a.disownAndDeletePod(delCtx, pod)
		cancelDel()
	}
	return committed, terminal, deleted
}

func gangBeforeDeleteHook(gangCut *gangCutSession, contentUID string) func(context.Context) bool {
	if gangCut == nil {
		return nil
	}
	return func(delCtx context.Context) bool {
		gBase, cancelBase := context.WithTimeout(delCtx, gangFinishCommittedBeforeDeleteTimeout)
		defer cancelBase()
		gCtx, gCancel := gangCut.withDeadlineContext(gBase)
		defer gCancel()
		committed, terminal := gangCut.FinishCommitted(gCtx, contentUID)
		return committed || terminal
	}
}

func (a *HibernautAgent) isLiveLWSWorkerGangCut(ctx context.Context, livePod *corev1.Pod, sm *unstructured.Unstructured, stsName string) bool {
	if a == nil || a.gangMgr == nil || a.clientset == nil || livePod == nil || sm == nil || !isGangPod(livePod) {
		return false
	}
	if sm.GetDeletionTimestamp() != nil {
		return false
	}
	lwsName := strings.TrimSpace(livePod.Labels[workload.LabelLWSName])
	groupRaw := strings.TrimSpace(livePod.Labels[workload.LabelLWSGroupIndex])
	groupIdx, gErr := strconv.Atoi(groupRaw)
	if lwsName == "" || gErr != nil || groupIdx < 0 || stsName == lwsName || stsName != lwsName+"-"+groupRaw {
		return false
	}
	lwsRef, hasLWS := findControllerOwnerRefInList(sm.GetOwnerReferences(), workload.KindLWS)
	if !hasLWS || lwsRef.UID == "" || !strings.HasPrefix(lwsRef.APIVersion, "leaderworkerset.x-k8s.io/") || lwsRef.Name != lwsName {
		return false
	}
	dir := a.gangMgr.directiveForPod(livePod)
	if dir == nil {
		return false
	}
	switch dir.Phase {
	case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating, gang.PhaseHoldM1:
	default:
		return false
	}
	// Agent RBAC grants get on apps/statefulsets (not leaderworkersets), so verify liveness
	// via the leader StatefulSet anchored to the same controller LeaderWorkerSet UID as sm.
	leaderSTS, err := a.clientset.AppsV1().StatefulSets(livePod.Namespace).Get(ctx, lwsName, metav1.GetOptions{})
	if err != nil || leaderSTS == nil || leaderSTS.DeletionTimestamp != nil {
		return false
	}
	if leaderSTS.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
		return false
	}
	if ptr.Deref(leaderSTS.Spec.Replicas, 1) > 0 && !workload.StatefulSetOrdinalInRange(leaderSTS, groupIdx) {
		return false
	}
	leaderLWSRef, hasLeaderLWS := findControllerOwnerRefInList(leaderSTS.OwnerReferences, workload.KindLWS)
	return hasLeaderLWS &&
		strings.HasPrefix(leaderLWSRef.APIVersion, "leaderworkerset.x-k8s.io/") &&
		leaderLWSRef.Name == lwsName &&
		leaderLWSRef.UID == lwsRef.UID
}

func formatSnapshotUploadSummary(uploadClient *gcsstore.Client, contentUID string, stats gcsstore.TransferStats) string {
	if uploadClient == nil {
		return ""
	}
	mb := float64(stats.TotalBytes) / (1024.0 * 1024.0)
	storageLabel := "GCS"
	storageScheme := "gs"
	if uploadClient.IsS3() {
		storageLabel = "S3"
		storageScheme = "s3"
	}
	return fmt.Sprintf(" [%s %s upload: %.1f MiB across %d chunks (%d streamed during dump, post-dump tail %s, effective %.1f MiB/s) to %s]",
		storageLabel, cmp.Or(stats.StreamMode, "page-server"), mb, stats.TotalChunks, stats.StreamedChunks, stats.TailDuration.Round(time.Millisecond), stats.ThroughputMBps, uploadClient.SnapshotURI(storageScheme, contentUID))
}

// podEmptyDirMountSpecs returns writable Pod-local emptyDir VolumeMounts for
// targetContainer so capture and restore can resolve both volume roots and
// subPath directory mounts from host kubelet ground truth.
func podEmptyDirMountSpecs(pod *corev1.Pod, targetContainer string) []types.PodEmptyDirMountSpec {
	if pod == nil {
		return nil
	}
	emptyDirVols := make(map[string]bool)
	for _, v := range pod.Spec.Volumes {
		if v.EmptyDir != nil && !workload.IsReservedHibernautVolumeName(v.Name) && v.Name != "snapshot-control" && v.Name != "hibernaut-control" {
			emptyDirVols[v.Name] = true
		}
	}
	if len(emptyDirVols) == 0 {
		return nil
	}
	var out []types.PodEmptyDirMountSpec
	seenDest := make(map[string]bool)
	for _, c := range pod.Spec.Containers {
		if targetContainer != "" && c.Name != targetContainer {
			continue
		}
		for _, vm := range c.VolumeMounts {
			if vm.ReadOnly || !emptyDirVols[vm.Name] {
				continue
			}
			dest := filepath.Clean("/" + strings.TrimSpace(vm.MountPath))
			if dest == "" || dest == "/" || dest == "/dev/shm" || seenDest[dest] {
				continue
			}
			// SubPathExpr expands container env vars inside kubelet; omit SubPath so
			// openConfinedKubeletEmptyDirWithSpec validates volume-subpaths via st.Dev.
			subPath := strings.TrimSpace(vm.SubPath)
			if strings.TrimSpace(vm.SubPathExpr) != "" {
				subPath = ""
			}
			seenDest[dest] = true
			out = append(out, types.PodEmptyDirMountSpec{
				Destination: dest,
				VolumeName:  vm.Name,
				SubPath:     subPath,
			})
		}
	}
	return out
}

// sharedEmptyDirMountPaths returns targetContainer mount destinations backed by pod-spec
// emptyDir volumes that are mounted into at least two concurrent containers in the Pod.
func sharedEmptyDirMountPaths(pod *corev1.Pod, targetContainer string) []string {
	if pod == nil {
		return nil
	}
	emptyDirVols := make(map[string]bool)
	for _, v := range pod.Spec.Volumes {
		if v.EmptyDir != nil && v.Name != "snapshot-control" && v.Name != "hibernaut-control" {
			emptyDirVols[v.Name] = true
		}
	}
	if len(emptyDirVols) == 0 {
		return nil
	}
	mountCounts := make(map[string]int, len(emptyDirVols))
	var targetMounts []corev1.VolumeMount
	for _, c := range pod.Spec.Containers {
		seen := make(map[string]bool)
		if c.Name == targetContainer {
			targetMounts = c.VolumeMounts
		}
		for _, vm := range c.VolumeMounts {
			if emptyDirVols[vm.Name] && !seen[vm.Name] {
				seen[vm.Name] = true
				mountCounts[vm.Name]++
			}
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy == nil || *ic.RestartPolicy != corev1.ContainerRestartPolicyAlways {
			continue
		}
		seen := make(map[string]bool)
		for _, vm := range ic.VolumeMounts {
			if emptyDirVols[vm.Name] && !seen[vm.Name] {
				seen[vm.Name] = true
				mountCounts[vm.Name]++
			}
		}
	}
	var out []string
	seenPath := make(map[string]bool)
	for _, vm := range targetMounts {
		if mountCounts[vm.Name] >= 2 {
			p := strings.TrimSpace(vm.MountPath)
			if p != "" && p != "/snapshot-control" && !seenPath[p] {
				seenPath[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

var procPIDRootSplitRe = regexp.MustCompile(`^(.*?/[0-9]+/root)(/.+)$`)

func splitContainerRootMountPath(hostMountPath string) (containerRoot, mountPoint string, ok bool) {
	clean := filepath.Clean(strings.TrimSpace(hostMountPath))
	if m := procPIDRootSplitRe.FindStringSubmatch(clean); len(m) == 3 {
		return m[1], m[2], true
	}
	return "", "", false
}

func sameMountIdentityStatx(a, b unix.Statx_t) bool {
	if a.Mask&unix.STATX_MNT_ID != 0 && b.Mask&unix.STATX_MNT_ID != 0 {
		return a.Mnt_id == b.Mnt_id
	}
	return a.Dev_major == b.Dev_major && a.Dev_minor == b.Dev_minor
}

// runSyncfsMountInRootHelper resolves mountPoint strictly inside containerRoot
// via openat2(O_PATH|O_NOFOLLOW, RESOLVE_IN_ROOT|RESOLVE_NO_MAGICLINKS), verifies
// fstat is S_IFDIR or S_IFREG (never blocking on FIFOs or opening device nodes)
// and STATX_MNT_ID != rootfsMntID, reopens /proc/self/fd/<pfd> with
// O_RDONLY|O_NONBLOCK|O_CLOEXEC, and invokes unix.Syncfs.
func runSyncfsMountInRootHelper(containerRoot, mountPoint string) error {
	cleanRoot := filepath.Clean(strings.TrimSpace(containerRoot))
	rel := strings.TrimPrefix(filepath.Clean("/"+strings.TrimSpace(mountPoint)), "/")
	if cleanRoot == "" || rel == "" || rel == "." {
		return fmt.Errorf("invalid syncfs containerRoot=%q mountPoint=%q: %w", containerRoot, mountPoint, unix.EINVAL)
	}
	rootFD, err := unix.Open(cleanRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(rootFD)

	var rootStx unix.Statx_t
	if err := unix.Statx(
		rootFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&rootStx,
	); err != nil {
		return fmt.Errorf("statx container root: %w", err)
	}

	pfd, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return err
	}
	return reopenAndSyncfsPathFD(pfd, rootStx, true)
}

func reopenAndSyncfsPathFD(pfd int, rootStx unix.Statx_t, enforceDistinctMount bool) error {
	closedPFD := false
	defer func() {
		if !closedPFD {
			_ = unix.Close(pfd)
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(pfd, &st); err != nil {
		return err
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFDIR, unix.S_IFREG:
	case unix.S_IFLNK:
		return fmt.Errorf("refusing syncfs on symlink leaf: %w", unix.ELOOP)
	default:
		return fmt.Errorf("refusing syncfs on non-regular/non-directory inode mode %#o: %w", st.Mode, unix.EINVAL)
	}

	if enforceDistinctMount {
		var targetStx unix.Statx_t
		if err := unix.Statx(
			pfd,
			"",
			unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
			unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
			&targetStx,
		); err != nil {
			return fmt.Errorf("statx syncfs target: %w", err)
		}
		if sameMountIdentityStatx(rootStx, targetStx) {
			return fmt.Errorf("refusing syncfs on unmounted path sharing container rootfs mount ID: %w", unix.EXDEV)
		}
	}

	fdPath := fmt.Sprintf("/proc/self/fd/%d", pfd)
	fd, err := unix.Open(fdPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	closedPFD = true
	_ = unix.Close(pfd)
	defer unix.Close(fd)

	if syncfsFdFunc != nil {
		return syncfsFdFunc(fd)
	}
	return unix.Syncfs(fd)
}

func runSyncfsMountPathHelper(hostMountPath string) error {
	if containerRoot, mountPoint, ok := splitContainerRootMountPath(hostMountPath); ok {
		return runSyncfsMountInRootHelper(containerRoot, mountPoint)
	}
	clean := filepath.Clean(strings.TrimSpace(hostMountPath))
	if clean == "" || clean == "." || clean == "/" {
		return fmt.Errorf("invalid syncfs mount path %q: %w", hostMountPath, unix.EINVAL)
	}
	parentFD, err := unix.Open(filepath.Dir(clean), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	var parentStx unix.Statx_t
	_ = unix.Statx(parentFD, "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &parentStx)
	pfd, err := unix.Openat2(parentFD, filepath.Base(clean), &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	_ = unix.Close(parentFD)
	if err != nil {
		return err
	}
	return reopenAndSyncfsPathFD(pfd, parentStx, parentStx.Mask != 0)
}

func defaultSyncfsMountPath(hostMountPath string) error {
	return runSyncfsMountPathHelper(hostMountPath)
}

func deriveSyncfsMountContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	timeout := syncfsPerMountTimeout
	if timeout <= 0 {
		timeout = defaultSyncfsPerMountTimeout
	}
	if dl, ok := parent.Deadline(); ok {
		if rem := time.Until(dl); rem < timeout {
			timeout = max(rem, time.Millisecond)
		}
	}
	return context.WithTimeout(parent, timeout)
}

// runBoundedSyncfsSubprocess executes --syncfs-mount-path inside an isolated
// child process without blocking on cmd.Wait() if mountCtx expires, ensuring a
// dead hard-NFS mount wedged in kernel D-state can never stall capturePodOnce.
func runBoundedSyncfsSubprocess(mountCtx context.Context, hostMountPath string) error {
	if mountCtx != nil && mountCtx.Err() != nil {
		return mountCtx.Err()
	}
	binPath, err := syncfsSubprocessBinaryFn()
	if err != nil {
		return fmt.Errorf("resolve executable for syncfs helper: %w", err)
	}
	args := syncfsSubprocessArgsFn(hostMountPath)
	cmd := exec.Command(binPath, args...)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start syncfs helper for %s: %w", hostMountPath, err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	if mountCtx == nil {
		if waitErr := <-done; waitErr != nil {
			return fmt.Errorf("syncfs helper failed for %s: %w", hostMountPath, waitErr)
		}
		return nil
	}
	select {
	case waitErr := <-done:
		if waitErr != nil {
			return fmt.Errorf("syncfs helper failed for %s: %w", hostMountPath, waitErr)
		}
		return nil
	case <-mountCtx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		return fmt.Errorf("syncfs helper timed out for %s: %w", hostMountPath, mountCtx.Err())
	}
}

func hasMountOptionToken(optsCSV, want string) bool {
	for _, tok := range strings.Split(optsCSV, ",") {
		if strings.TrimSpace(tok) == want {
			return true
		}
	}
	return false
}

func isExcludedOrPodLocalSyncfsFSType(fsType string) bool {
	fsLower := strings.ToLower(strings.TrimSpace(fsType))
	if fsLower == "" {
		return true
	}
	if strings.HasPrefix(fsLower, "cgroup") {
		return true
	}
	switch fsLower {
	case "overlay", "aufs", "proc", "sysfs", "tmpfs", "ramfs", "devtmpfs",
		"devpts", "mqueue", "hugetlbfs", "pstore", "bpf", "tracefs", "debugfs",
		"securityfs", "configfs", "fusectl", "autofs", "nsfs", "sockfs", "pipefs",
		"rpc_pipefs", "squashfs", "erofs", "iso9660", "selinuxfs", "efivarfs":
		return true
	default:
		return false
	}
}

func isPodLocalNonPersistentVolume(v corev1.Volume) bool {
	return v.EmptyDir != nil ||
		v.HostPath != nil ||
		v.ConfigMap != nil ||
		v.Secret != nil ||
		v.DownwardAPI != nil ||
		v.Projected != nil
}

type writableExternalMount struct {
	mountID    string
	dev        string
	mountPoint string
	fsType     string
	source     string
}

func addMountPathWithVarRunAlias(dst map[string]bool, rawPath string) {
	p := filepath.Clean("/" + strings.TrimSpace(rawPath))
	if p == "" || p == "/" || p == "." {
		return
	}
	dst[p] = true
	switch {
	case p == "/var/run":
		dst["/run"] = true
	case strings.HasPrefix(p, "/var/run/"):
		dst["/run/"+strings.TrimPrefix(p, "/var/run/")] = true
	case p == "/run":
		dst["/var/run"] = true
	case strings.HasPrefix(p, "/run/"):
		dst["/var/run/"+strings.TrimPrefix(p, "/run/")] = true
	}
}

func parseWritableExternalizedMountsFromMountInfo(mountinfoContent string, pod *corev1.Pod, containerName string) []writableExternalMount {
	return parseWritableExternalizedMountsInRoot(mountinfoContent, "", pod, containerName)
}

func parseWritableExternalizedMountsInRoot(mountinfoContent, containerRoot string, pod *corev1.Pod, containerName string) []writableExternalMount {
	podLocalMountPaths := make(map[string]bool)
	var hostPathRoots []string
	addHostPathRoot := func(raw string) {
		hp := filepath.Clean("/" + strings.TrimSpace(raw))
		if hp == "" || hp == "." || hp == "/" {
			return
		}
		candidates := []string{hp}
		switch {
		case hp == "/var/run":
			candidates = append(candidates, "/run")
		case strings.HasPrefix(hp, "/var/run/"):
			candidates = append(candidates, "/run/"+strings.TrimPrefix(hp, "/var/run/"))
		case hp == "/run":
			candidates = append(candidates, "/var/run")
		case strings.HasPrefix(hp, "/run/"):
			candidates = append(candidates, "/var/run/"+strings.TrimPrefix(hp, "/run/"))
		}
		for _, c := range candidates {
			if !slices.Contains(hostPathRoots, c) {
				hostPathRoots = append(hostPathRoots, c)
			}
		}
	}

	if pod != nil {
		podLocalVolNames := make(map[string]bool)
		hostPathByVol := make(map[string]string)
		for _, v := range pod.Spec.Volumes {
			if isPodLocalNonPersistentVolume(v) || workload.IsReservedHibernautVolumeName(v.Name) {
				podLocalVolNames[v.Name] = true
			}
			if v.HostPath != nil && strings.TrimSpace(v.HostPath.Path) != "" {
				hp := filepath.Clean("/" + strings.TrimSpace(v.HostPath.Path))
				hostPathByVol[v.Name] = hp
				addHostPathRoot(hp)
			}
		}
		var rawPodLocalDests []string
		recordMounts := func(vms []corev1.VolumeMount) {
			for _, vm := range vms {
				mp := filepath.Clean("/" + strings.TrimSpace(vm.MountPath))
				if vm.ReadOnly || podLocalVolNames[vm.Name] {
					addMountPathWithVarRunAlias(podLocalMountPaths, mp)
					rawPodLocalDests = append(rawPodLocalDests, mp)
				}
				if hp, ok := hostPathByVol[vm.Name]; ok && strings.TrimSpace(vm.SubPath) != "" {
					addHostPathRoot(filepath.Join(hp, vm.SubPath))
				}
			}
		}
		for _, c := range pod.Spec.Containers {
			if containerName == "" || c.Name == containerName {
				recordMounts(c.VolumeMounts)
			}
		}
		if strings.TrimSpace(containerRoot) != "" && len(rawPodLocalDests) > 0 {
			for _, resolved := range snapshotruntime.ResolveEmptyDirDestsInRoot(containerRoot, rawPodLocalDests) {
				addMountPathWithVarRunAlias(podLocalMountPaths, resolved)
			}
		}
	}

	matchesHostPathSourceOrRoot := func(mountRoot, mountSrc string) bool {
		if len(hostPathRoots) == 0 {
			return false
		}
		cleanRoot := filepath.Clean("/" + strings.TrimSpace(mountRoot))
		cleanSrc := filepath.Clean("/" + strings.TrimSpace(mountSrc))
		for _, hp := range hostPathRoots {
			if cleanRoot == hp || strings.HasPrefix(cleanRoot, hp+"/") {
				return true
			}
			if strings.HasPrefix(strings.TrimSpace(mountSrc), "/") && (cleanSrc == hp || strings.HasPrefix(cleanSrc, hp+"/")) {
				return true
			}
		}
		return false
	}

	var out []writableExternalMount
	seenMountPoint := make(map[string]bool)
	for _, rawLine := range strings.Split(mountinfoContent, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		left, right, hasSep := strings.Cut(line, " - ")
		if !hasSep {
			continue
		}
		lFields := strings.Fields(left)
		rFields := strings.Fields(right)
		if len(lFields) < 6 || len(rFields) < 2 {
			continue
		}
		mountRoot := unescapeMountInfoField(lFields[3])
		mp := filepath.Clean(unescapeMountInfoField(lFields[4]))
		mountOpts := lFields[5]
		fsType := strings.TrimSpace(rFields[0])
		mountSrc := unescapeMountInfoField(rFields[1])
		superOpts := ""
		if len(rFields) >= 3 {
			superOpts = rFields[2]
		}

		if hasMountOptionToken(mountOpts, "ro") || hasMountOptionToken(superOpts, "ro") {
			continue
		}
		if isExcludedOrPodLocalSyncfsFSType(fsType) {
			continue
		}
		if mp == "/" || mp == "." ||
			mp == "/proc" || strings.HasPrefix(mp, "/proc/") ||
			mp == "/sys" || strings.HasPrefix(mp, "/sys/") ||
			mp == "/dev" || strings.HasPrefix(mp, "/dev/") ||
			mp == "/etc/hosts" || mp == "/etc/hostname" || mp == "/etc/resolv.conf" ||
			mp == "/hibernaut-gang" || strings.HasPrefix(mp, "/hibernaut-gang/") ||
			mp == "/snapshot-control" || strings.HasPrefix(mp, "/snapshot-control/") ||
			mp == "/tmp/snapshot-cuda" || strings.HasPrefix(mp, "/tmp/snapshot-cuda/") ||
			mp == "/var/criu-work" || strings.HasPrefix(mp, "/var/criu-work/") ||
			mp == "/spot-bin" || strings.HasPrefix(mp, "/spot-bin/") {
			continue
		}
		if podLocalMountPaths[mp] || matchesHostPathSourceOrRoot(mountRoot, mountSrc) {
			continue
		}
		if strings.Contains(mountRoot, "kubernetes.io~empty-dir") ||
			strings.Contains(mountRoot, "kubernetes.io~secret") ||
			strings.Contains(mountRoot, "kubernetes.io~configmap") ||
			strings.Contains(mountRoot, "kubernetes.io~projected") ||
			strings.Contains(mountRoot, "kubernetes.io~downward-api") ||
			strings.HasSuffix(mountRoot, "/etc-hosts") ||
			strings.Contains(mountRoot, "/containers/") {
			continue
		}
		if seenMountPoint[mp] {
			continue
		}
		seenMountPoint[mp] = true
		out = append(out, writableExternalMount{
			mountID:    strings.TrimSpace(lFields[0]),
			dev:        strings.TrimSpace(lFields[2]),
			mountPoint: mp,
			fsType:     fsType,
			source:     mountSrc,
		})
	}
	return out
}

func (a *HibernautAgent) syncWritableExternalMountsBeforeCommit(ctx context.Context, pod *corev1.Pod, containerName string, hostPID int) error {
	if hostPID <= 1 || (syncfsMountFunc == nil && syncfsMountContextFunc == nil) {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	if procRoot == "" {
		procRoot = snapshotruntime.HostProcPath
	}
	pidStr := strconv.Itoa(hostPID)
	mountInfoPath := filepath.Join(procRoot, pidStr, "mountinfo")
	rawMountInfo, err := os.ReadFile(mountInfoPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return fmt.Errorf("read container mountinfo %s: %w", mountInfoPath, err)
	}
	containerRoot := filepath.Join(procRoot, pidStr, "root")
	mounts := parseWritableExternalizedMountsInRoot(string(rawMountInfo), containerRoot, pod, containerName)
	if len(mounts) == 0 {
		return nil
	}
	if a != nil {
		a.checkWritableFUSEMountsFromList(procRoot, pod, hostPID, mounts)
	}
	for _, m := range mounts {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		podName := ""
		if pod != nil {
			podName = pod.Name
		}
		if a != nil && strings.HasPrefix(strings.ToLower(strings.TrimSpace(m.fsType)), "fuse") {
			a.log.Info("Advisory: FUSE mount syncfs flushes kernel page cache only; open-write file handles require application fsync or close for remote durability",
				"pod", podName,
				"mountPoint", m.mountPoint,
				"fsType", m.fsType,
				"source", m.source,
			)
		}
		relMP := strings.TrimPrefix(m.mountPoint, "/")
		hostMountPath := filepath.Join(containerRoot, relMP)
		t0 := time.Now()
		var syncErr error
		if syncfsMountFunc != nil {
			syncErr = syncfsMountFunc(hostMountPath)
		} else {
			mountCtx, cancelMount := deriveSyncfsMountContext(ctx)
			syncErr = syncfsMountContextFunc(mountCtx, hostMountPath)
			cancelMount()
		}
		if syncErr != nil {
			return fmt.Errorf("syncfs writable externalized mount %s (fsType=%s source=%s) via %s: %w",
				m.mountPoint, m.fsType, m.source, hostMountPath, syncErr)
		}
		elapsedMs := time.Since(t0).Milliseconds()
		if a != nil {
			a.log.Info("Synced writable externalized mount before GCS checkpoint commit",
				"pod", podName,
				"mountPoint", m.mountPoint,
				"fsType", m.fsType,
				"source", m.source,
				"elapsedMs", elapsedMs,
			)
		}
	}
	return nil
}
