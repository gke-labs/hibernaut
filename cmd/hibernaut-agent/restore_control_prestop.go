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
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) recordAgentSnapshotGCStats(
	ctx context.Context,
	pod *corev1.Pod,
	smName string,
	deletedIDs []string,
	deletedObjects int,
	reclaimedBytes int64,
	_ string,
) {
	if a == nil || a.dynClient == nil || pod == nil || strings.TrimSpace(smName) == "" || len(deletedIDs) == 0 {
		return
	}
	podNS := strings.TrimSpace(pod.Namespace)
	if podNS == "" {
		return
	}
	if a.useControllerProxy() {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionRecordSnapshotGC,
			PodNamespace:   podNS,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			HibernautName:  smName,
			SnapshotIDs:    deletedIDs,
			DeletedObjects: deletedObjects,
			ReclaimedBytes: reclaimedBytes,
		})
		if err != nil {
			a.log.Error(err, "Controller proxy record-snapshot-gc failed", "hibernaut", smName, "snapshotIDs", deletedIDs)
			return
		}
		if resp.Applied {
			return
		}
	}

	for attempt := 0; attempt < 4; attempt++ {
		smLatest, getErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).Get(ctx, smName, metav1.GetOptions{})
		if getErr != nil || smLatest == nil {
			return
		}
		curMsg, _, _ := unstructured.NestedString(smLatest.Object, "status", "message")
		var newIDs []string
		for _, id := range deletedIDs {
			if !strings.Contains(curMsg, id) || !strings.Contains(curMsg, "[GC: deleted") {
				newIDs = append(newIDs, id)
			}
		}
		if len(newIDs) == 0 {
			return
		}
		appliedBytes := int64(0)
		appliedObjects := 0
		if len(newIDs) == len(deletedIDs) && reclaimedBytes > 0 {
			appliedBytes = reclaimedBytes
		}
		if len(newIDs) == len(deletedIDs) && deletedObjects > 0 {
			appliedObjects = deletedObjects
		}
		status, _, _ := unstructured.NestedMap(smLatest.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		prevDeletedCount, _, _ := unstructured.NestedInt64(smLatest.Object, "status", "gcDeletedSnapshots")
		prevReclaimedBytes, _, _ := unstructured.NestedInt64(smLatest.Object, "status", "gcReclaimedBytes")
		status["gcDeletedSnapshots"] = clampAgentAddInt64(prevDeletedCount, int64(len(newIDs)))
		status["gcReclaimedBytes"] = clampAgentAddInt64(prevReclaimedBytes, appliedBytes)
		note := fmt.Sprintf("[GC: deleted %d snapshot(s) %s (%d objects, %.1f MiB)]",
			len(newIDs), strings.Join(newIDs, ","), appliedObjects, float64(appliedBytes)/(1024*1024))
		status["message"] = appendBoundedAgentStatusMessage(curMsg, note, 4096)
		_ = unstructured.SetNestedMap(smLatest.Object, status, "status")
		if _, uErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).UpdateStatus(ctx, smLatest, metav1.UpdateOptions{}); uErr == nil {
			return
		} else if !apierrors.IsConflict(uErr) {
			return
		}
	}
}

func isControllerlessKindPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if metav1.GetControllerOfNoCopy(pod) != nil {
		return false
	}
	t, ok := workload.ResolvePodTarget(pod)
	return ok && t.WorkloadKind == workload.KindPod
}

func (a *HibernautAgent) requestRestoreUnlatch(uid string) {
	uid = strings.TrimSpace(uid)
	if a == nil || uid == "" {
		return
	}
	a.mu.Lock()
	if a.unlatchRestorePods == nil {
		a.unlatchRestorePods = make(map[string]bool)
	}
	a.unlatchRestorePods[uid] = true
	a.mu.Unlock()
}

func (a *HibernautAgent) killPlaceholderChildrenBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName string) {
	if a == nil || a.rt == nil || pod == nil {
		return
	}
	cid := strings.TrimSpace(containerID)
	if cid == "" {
		cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
	}
	if cid == "" {
		return
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid)
	if err != nil || placeholderPID <= 0 {
		return
	}
	for _, childPID := range snapshotruntime.ProcessTreePIDs(placeholderPID) {
		if childPID != placeholderPID && childPID > 1 {
			_ = syscall.Kill(childPID, syscall.SIGKILL)
		}
	}
}

func (a *HibernautAgent) writeRestoreFailedSentinelBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName, reason string) {
	if a == nil || pod == nil {
		return
	}
	payload := []byte(reason + "\n")
	if a.rt != nil && writeControlSentinelFn != nil {
		cid := strings.TrimSpace(containerID)
		if cid == "" {
			cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
		}
		if cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid); err == nil && placeholderPID > 0 {
				if writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, payload) == nil {
					return
				}
			}
		}
	}
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && uid == filepath.Base(uid) && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			root, err := os.OpenRoot(ctrlDir)
			if err != nil {
				continue
			}
			randSuffix, rErr := internalauth.GenerateRandomHex(8)
			if rErr != nil || randSuffix == "" {
				_ = root.Close()
				continue
			}
			tmpName := fmt.Sprintf(".restore-failed.%s.tmp", randSuffix)
			if f, cErr := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); cErr == nil {
				_, wErr := f.Write(payload)
				clErr := f.Close()
				if wErr == nil && clErr == nil && root.Rename(tmpName, podcontract.RestoreFailedFile) == nil {
					_ = root.Close()
					return
				}
				_ = root.Remove(tmpName)
			}
			_ = root.Close()
		}
	}
}

func unlinkNonColdRestartSentinelsInDirFD(dirFD int, clearNonColdFailed bool) {
	if dirFD < 0 {
		return
	}
	_ = unix.Unlinkat(dirFD, podcontract.RestoreCompleteFile, 0)
	if !clearNonColdFailed {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstatat(dirFD, podcontract.RestoreFailedFile, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
		}
		return
	}
	fd, err := unix.Openat(dirFD, podcontract.RestoreFailedFile, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	f := os.NewFile(uintptr(fd), podcontract.RestoreFailedFile)
	fi, sErr := f.Stat()
	if sErr != nil || !fi.Mode().IsRegular() {
		_ = f.Close()
		_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
		return
	}
	data, _ := io.ReadAll(io.LimitReader(f, 512))
	_ = f.Close()
	if !strings.HasPrefix(strings.TrimSpace(string(data)), podcontract.ColdRestartSentinelPrefix) {
		_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
	}
}

func (a *HibernautAgent) clearPodControlSentinelsBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName string, clearNonColdFailed bool) {
	if pod == nil {
		return
	}
	volName := resolvePodControlVolumeName(pod)
	uidStr := strings.TrimSpace(string(pod.UID))
	if uidStr != "" && uidStr == filepath.Base(uidStr) && uidStr != "." && uidStr != ".." {
		for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			baseDir = strings.TrimSpace(baseDir)
			if baseDir == "" {
				continue
			}
			volPath := filepath.Join(baseDir, uidStr, "volumes/kubernetes.io~empty-dir", volName)
			volFD, err := unix.Open(volPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				continue
			}
			unlinkNonColdRestartSentinelsInDirFD(volFD, clearNonColdFailed)
			_ = unix.Close(volFD)
		}
	}
	if a == nil || a.rt == nil {
		return
	}
	cid := strings.TrimSpace(containerID)
	if cid == "" && strings.TrimSpace(containerName) != "" {
		cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
	}
	if cid == "" {
		return
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid)
	if err != nil || placeholderPID <= 0 {
		return
	}
	procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
	rootPath := filepath.Join(procRoot, strconv.Itoa(placeholderPID), "root")
	rootFD, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(rootFD)
	rel := strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/")
	ctrlFD, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return
	}
	defer unix.Close(ctrlFD)
	unlinkNonColdRestartSentinelsInDirFD(ctrlFD, clearNonColdFailed)
}

func (a *HibernautAgent) podHasTerminalControlSentinel(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" {
		return true
	}
	volName := resolvePodControlVolumeName(pod)
	uidStr := strings.TrimSpace(string(pod.UID))
	if uidStr != "" && uidStr == filepath.Base(uidStr) && uidStr != "." && uidStr != ".." {
		for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			baseDir = strings.TrimSpace(baseDir)
			if baseDir == "" {
				continue
			}
			ctrlDir := filepath.Join(baseDir, uidStr, "volumes/kubernetes.io~empty-dir", volName)
			if regularSentinelExists(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)) ||
				regularSentinelExists(filepath.Join(ctrlDir, podcontract.RestoreFailedFile)) {
				return true
			}
		}
	}
	if a != nil && a.rt != nil && len(pod.Spec.Containers) > 0 {
		if hostPID, rErr := resolvePodContainerHostPID(ctx, a.rt, pod, pod.Spec.Containers[0].Name); rErr == nil && hostPID > 0 {
			procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
			ctrCtrlDir := filepath.Join(procRoot, strconv.Itoa(hostPID), "root", podcontract.SnapshotControlMountPath)
			if regularSentinelExists(filepath.Join(ctrCtrlDir, podcontract.RestoreCompleteFile)) ||
				regularSentinelExists(filepath.Join(ctrCtrlDir, podcontract.RestoreFailedFile)) {
				return true
			}
		}
	}
	return false
}

func (a *HibernautAgent) resolveControllerlessRestoreTarget(ctx context.Context, pod *corev1.Pod, contentUID string) (string, bool) {
	if !isControllerlessKindPod(pod) || a == nil || a.dynClient == nil {
		return contentUID, false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return contentUID, false
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil || sm == nil {
		return contentUID, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	switch strings.TrimSpace(phase) {
	case "Failed", "Completed", "Migrating (ColdRestart)", "Running (ColdRestart)":
		if a.podHasTerminalControlSentinel(ctx, pod) {
			return contentUID, true
		}
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	lastID = strings.TrimSpace(lastID)
	inProgID = strings.TrimSpace(inProgID)
	restoreTarget = strings.TrimSpace(restoreTarget)
	trimmedUID := strings.TrimSpace(contentUID)
	if restoreTarget != "" && restoreTarget != trimmedUID && (trimmedUID == lastID || trimmedUID == inProgID) {
		return restoreTarget, false
	}
	return contentUID, false
}

func sanitizeTargetLogicalKey(namespace, hibernautName, replicaKey, explicitKey string) string {
	ns := cmp.Or(strings.TrimSpace(namespace), "default")
	defaultKey := ns + "/" + hibernautName
	lk := workload.BuildLogicalKey(ns, hibernautName, replicaKey, explicitKey)
	for _, r := range lk {
		if r < 0x20 || r == 0x7f || r == '\\' {
			return defaultKey
		}
	}
	for _, seg := range strings.Split(lk, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return defaultKey
		}
	}
	return lk
}

func resolvePodMigrationTarget(pod *corev1.Pod) (workload.Target, bool) {
	if pod == nil {
		return workload.Target{}, false
	}
	if t, ok := workload.ResolvePodTarget(pod); ok {
		if t.WorkloadKind == workload.KindPod && strings.TrimSpace(t.LogicalKey) != "" {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, "", t.LogicalKey)
		} else {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		}
		return t, true
	}
	if isGangPod(pod) {
		if t, ok := workload.ResolveMultiNodeLWSPodTarget(pod); ok {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
			return t, true
		}
		if t, ok := workload.ResolveMultiNodeRayPodTarget(pod); ok {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
			return t, true
		}
	} else if workload.IsStampedRayHeadSlotPod(pod) {
		if t, ok := workload.ResolveMultiNodeRayPodTarget(pod); ok {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
			return t, true
		}
	}
	rawMigName := strings.TrimSpace(pod.Annotations[annMigrationName])
	if rawMigName == "" {
		rawMigName = strings.TrimSpace(pod.Annotations["hibernaut.gke.io/original-migration"])
	}
	migName := workload.SanitizeDNSName(rawMigName)
	if migName != "" {
		ns := cmp.Or(strings.TrimSpace(pod.Namespace), "default")
		lk := sanitizeTargetLogicalKey(ns, migName, "", workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		return workload.Target{
			Namespace:     ns,
			HibernautName: migName,
			LogicalKey:    lk,
			WorkloadKind:  "Pod",
			WorkloadName:  pod.Name,
		}, true
	}
	return workload.Target{}, false
}

func (a *HibernautAgent) hasActiveCaptureForUID(uid string) bool {
	if uid == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_, active := a.activeCaptures[uid]
	return active
}

func (a *HibernautAgent) mergeActiveCapturePods(pods []corev1.Pod) []corev1.Pod {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.activeCapturePods) == 0 {
		return pods
	}
	seen := make(map[string]bool, len(pods))
	for i := range pods {
		seen[string(pods[i].UID)] = true
	}
	for uid, p := range a.activeCapturePods {
		if p == nil || seen[uid] {
			continue
		}
		seen[uid] = true
		pods = append(pods, *p.DeepCopy())
	}
	return pods
}

func (a *HibernautAgent) quorumGetPodForPreStop(ctx context.Context, ns, name string) (*corev1.Pod, error) {
	if a == nil || a.clientset == nil {
		return nil, fmt.Errorf("kubernetes clientset unavailable")
	}
	timeout := prestopQuorumGetTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	getCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoffs := prestopQuorumRetryBackoffs
	if len(backoffs) == 0 {
		backoffs = []time.Duration{0}
	}
	var lastErr error
	for _, backoff := range backoffs {
		if backoff > 0 {
			if sleepErr := sleepAgentWithContext(getCtx, backoff); sleepErr != nil {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, sleepErr
			}
		}
		livePod, err := a.clientset.CoreV1().Pods(ns).Get(getCtx, name, metav1.GetOptions{})
		if err == nil {
			return livePod, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, err
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = getCtx.Err()
	}
	return nil, lastErr
}

func (a *HibernautAgent) quorumListNodePodsForPreStop(ctx context.Context, ns string) ([]corev1.Pod, error) {
	if a == nil || a.clientset == nil {
		return nil, fmt.Errorf("kubernetes clientset unavailable")
	}
	timeout := prestopQuorumGetTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoffs := prestopQuorumRetryBackoffs
	if len(backoffs) == 0 {
		backoffs = []time.Duration{0}
	}
	nodeName := a.effectiveNodeName()
	opts := metav1.ListOptions{}
	if nodeName != "" {
		opts.FieldSelector = "spec.nodeName=" + nodeName
	}
	var lastErr error
	for _, backoff := range backoffs {
		if backoff > 0 {
			if sleepErr := sleepAgentWithContext(listCtx, backoff); sleepErr != nil {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, sleepErr
			}
		}
		list, err := a.clientset.CoreV1().Pods(ns).List(listCtx, opts)
		if err == nil {
			out := make([]corev1.Pod, 0, len(list.Items))
			for i := range list.Items {
				p := &list.Items[i]
				if nodeName != "" && p.Spec.NodeName != "" && p.Spec.NodeName != nodeName {
					continue
				}
				if isHibernautManagedPod(p) {
					out = append(out, *p)
				}
			}
			return out, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = listCtx.Err()
	}
	return nil, lastErr
}

func (a *HibernautAgent) recordPrestopLiveGetFailure(ctx context.Context, pod *corev1.Pod, ns, podName, smFilter string, apiErr error) {
	metrics.RecordPrestopLiveGetFailure()
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordPrestopLiveGetFailure()
	}
	if a == nil {
		return
	}
	nodeName := a.effectiveNodeName()
	a.log.Error(apiErr, "Live Pod quorum refresh failed during preStop; skipping capture without token-as-proof fallback",
		"pod", podName,
		"namespace", ns,
		"hibernaut", smFilter,
		"node", nodeName,
	)
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, a.eventRefsForPod(ctx, pod, nil)...)
	} else if ns != "" && podName != "" {
		refs = append(refs, events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Namespace:  ns,
			Name:       podName,
		})
	}
	if ns != "" && smFilter != "" {
		hasSM := false
		for _, r := range refs {
			if r.Kind == "Hibernaut" && r.Name == smFilter && r.Namespace == ns {
				hasSM = true
				break
			}
		}
		if !hasSM {
			refs = append(refs, events.ObjectRef{
				APIVersion: "hibernaut.gke.io/v1alpha1",
				Kind:       "Hibernaut",
				Namespace:  ns,
				Name:       smFilter,
			})
		}
	}
	if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
		refs = append(refs, nodeRef)
	}
	msg := fmt.Sprintf("Skipped preStop capture on node %s (pod=%s/%s hibernaut=%s) because live Pod quorum lookup failed: %v",
		cmp.Or(nodeName, "local"), ns, podName, smFilter, apiErr)
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	events.Emit(evCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonPrestopLiveGetFailed, msg, refs...)
	cancel()
}

func (a *HibernautAgent) handlePreStop(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackRemoteAddr(r.RemoteAddr) {
		http.Error(w, "forbidden: loopback callers only", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(330 * time.Second))
	ctx := r.Context()
	podName := strings.TrimSpace(r.URL.Query().Get("pod"))
	smFilter := strings.TrimSpace(r.URL.Query().Get("sm"))
	podNS := strings.TrimSpace(r.URL.Query().Get("ns"))
	gotToken := strings.TrimSpace(r.Header.Get(internalauth.HeaderPrestopToken))
	a.log.Info("Received preStop HTTP request", "pod", podName, "hibernaut", smFilter, "namespace", podNS, "hasToken", gotToken != "")

	prestopKey := a.getPrestopHMACKey(ctx, false)

	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		a.log.Error(err, "Failed to list local pods during preStop; falling back to active capture pod table")
		pods = nil
	}
	// Always inspect activeCapturePods even when Pods().List failed or
	// after pre-dump disownPodMetadataOnly stripped hibernaut.gke.io/enabled=true, so
	// Kubelet's preStop hook still blocks until any in-flight checkpoint finishes.
	pods = a.mergeActiveCapturePods(pods)
	if err != nil && len(pods) == 0 {
		if len(prestopKey) > 0 && !isPlausibleHexHMAC(gotToken) {
			http.Error(w, "unauthorized: missing or invalid prestop token", http.StatusUnauthorized)
			return
		}
		if podNS == "" || (podName == "" && smFilter == "") {
			if len(prestopKey) > 0 {
				http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
				return
			}
			a.recordPrestopLiveGetFailure(ctx, nil, podNS, podName, smFilter, err)
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	gcePreempting := a.checkGCEPreemption(ctx)
	hostShuttingDown := gcePreempting || a.isHostShuttingDown(ctx)
	if hostShuttingDown {
		a.latchPreemptionDetectedAt()
	}

	var candidates []corev1.Pod
	for i := range pods {
		p := pods[i]
		if podNS != "" && p.Namespace != podNS {
			continue
		}
		if podName != "" {
			if p.Name != podName {
				continue
			}
		} else if smFilter != "" {
			t, ok := resolvePodMigrationTarget(&p)
			if !ok || t.HibernautName != smFilter {
				continue
			}
		}
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		candidates = append(candidates, p)
	}

	// Handle podLister cache misses when zero running candidates matched locally.
	if len(candidates) == 0 {
		if len(prestopKey) > 0 && (!isPlausibleHexHMAC(gotToken) || podNS == "" || (podName == "" && smFilter == "")) {
			http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
			return
		}
		if a.clientset != nil {
			if podName != "" && podNS != "" {
				livePod, gErr := a.quorumGetPodForPreStop(ctx, podNS, podName)
				if gErr != nil {
					if !apierrors.IsNotFound(gErr) {
						a.recordPrestopLiveGetFailure(ctx, nil, podNS, podName, smFilter, gErr)
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("ok\n"))
					return
				}
				if livePod != nil && livePod.Status.Phase == corev1.PodRunning &&
					(a.effectiveNodeName() == "" || livePod.Spec.NodeName == "" || livePod.Spec.NodeName == a.effectiveNodeName()) {
					candidates = append(candidates, *livePod)
				}
			} else if podName == "" && podNS != "" && smFilter != "" {
				livePods, lErr := a.quorumListNodePodsForPreStop(ctx, podNS)
				if lErr != nil {
					a.recordPrestopLiveGetFailure(ctx, nil, podNS, "", smFilter, lErr)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("ok\n"))
					return
				}
				for i := range livePods {
					lp := livePods[i]
					if lp.Status.Phase != corev1.PodRunning {
						continue
					}
					if t, ok := resolvePodMigrationTarget(&lp); ok && t.HibernautName == smFilter {
						candidates = append(candidates, lp)
					}
				}
			}
		}
	}

	var targets []corev1.Pod
	matchedRunning := 0
	rejectedAuth := 0
	for i := range candidates {
		p := candidates[i]
		activeCapture := a.hasActiveCaptureForUID(string(p.UID))
		isEvicted := strings.EqualFold(strings.TrimSpace(p.Status.Reason), "Evicted")
		podShuttingDown := !isEvicted && (hostShuttingDown || hasKubeletShutdownDisruption(&p))
		simTrigger := p.Annotations[annTriggerPreemption] == "true"

		// On any matched PodRunning candidate where DeletionTimestamp is nil and
		// neither node shutdown nor an in-flight capture is active, perform a bounded 2s quorum
		// Pods().Get refresh (retrying only on transient API errors) before dropping or capturing.
		if !podShuttingDown && p.DeletionTimestamp == nil && !activeCapture && !simTrigger {
			if (strings.TrimSpace(p.Annotations[internalauth.AnnPrestopAuth]) == internalauth.PrestopAuthHMACV1 ||
				strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) != "") &&
				!a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, false) {
				matchedRunning++
				rejectedAuth++
				a.log.Info("Rejected unauthenticated /prestop request for local pod",
					"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
				continue
			}
			if a.clientset != nil {
				livePod, gErr := a.quorumGetPodForPreStop(ctx, p.Namespace, p.Name)
				if gErr != nil {
					matchedRunning++
					if !apierrors.IsNotFound(gErr) {
						// Fail safe: NO token-as-proof fallback on live Get failure.
						a.recordPrestopLiveGetFailure(ctx, &p, p.Namespace, p.Name, smFilter, gErr)
					}
					continue
				}
				if livePod != nil {
					p = *livePod
					isEvicted = strings.EqualFold(strings.TrimSpace(p.Status.Reason), "Evicted")
					podShuttingDown = !isEvicted && (hostShuttingDown || hasKubeletShutdownDisruption(&p))
					simTrigger = p.Annotations[annTriggerPreemption] == "true"
				}
			}
		}

		if isEvicted && !hostShuttingDown && !activeCapture && !simTrigger {
			matchedRunning++
			a.log.Info("Skipping preStop capture for node-pressure Evicted pod",
				"pod", p.Name, "namespace", p.Namespace, "reason", p.Status.Reason)
			continue
		}

		if !podShuttingDown && p.DeletionTimestamp == nil && !activeCapture && !simTrigger {
			matchedRunning++
			if !a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, false) {
				rejectedAuth++
				a.log.Info("Rejected unauthenticated /prestop request for local pod",
					"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
				continue
			}
			a.log.Info("Skipping preStop capture for running pod without DeletionTimestamp or shutdown disruption (liveness/startup container restart)",
				"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
			continue
		}

		matchedRunning++
		allowLegacy := !isEvicted && (podShuttingDown || p.DeletionTimestamp != nil || activeCapture)
		if !a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, allowLegacy) {
			rejectedAuth++
			a.log.Info("Rejected unauthenticated /prestop request for local pod",
				"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
			continue
		}
		targets = append(targets, p)
	}

	if rejectedAuth > 0 && len(targets) == 0 {
		http.Error(w, "unauthorized: invalid or missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
		return
	}
	if matchedRunning == 0 && len(prestopKey) > 0 {
		// Reject unauthenticated probes when no local pod matched, while allowing already-authenticated
		// kubelet preStop teardown calls whose pod already exited or disappeared.
		if !isPlausibleHexHMAC(gotToken) || podNS == "" || (podName == "" && smFilter == "") {
			http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
			return
		}
	}

	var wg sync.WaitGroup
	for i := range targets {
		p := targets[i]
		wg.Add(1)
		go func(pod corev1.Pod) {
			defer wg.Done()
			a.capturePodOnce(context.Background(), &pod, "KubeletPreStopHook")
		}(p)
	}
	wg.Wait()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}
