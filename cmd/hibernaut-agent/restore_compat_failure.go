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
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/restoreproxy"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// casPromoteCommittedCapture promotes contentUID onto Hibernaut.status via a
// resourceVersion-checked CAS loop, distinguishing:
//   - promoteSucceeded: status updated cleanly
//   - promoteAbortedByWatchdog: controller watchdog already rolled back Snapshotting or
//     another capture on this pod replaced inProgressSnapshotID (safe to delete orphaned contentUID)
//   - promoteSuperseded: another pod or node now owns the Hibernaut CR (keep contentUID in GCS,
//     skip state.json, emit Warning Event)
//   - promoteNotFound: local mirror Hibernaut CR was deleted (persist cross-cluster state.json,
//     retain both contentUID and N-2)
//   - promoteFailedTransient: transient K8s API or controller claim error (do NOT overwrite
//     state.json; retain both contentUID and N-2 for controller watchdog recovery).
func (a *HibernautAgent) casPromoteCommittedCapture(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID string,
	migrationFields map[string]interface{},
) (*unstructured.Unstructured, promoteOutcome) {
	sm, outcome, _ := a.casPromoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, migrationFields, nil, nil)
	return sm, outcome
}

func (a *HibernautAgent) casPromoteCommittedCaptureWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID string,
	migrationFields map[string]interface{},
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) (*unstructured.Unstructured, promoteOutcome, string) {
	if a == nil || a.dynClient == nil || pod == nil {
		return nil, promoteSucceeded, ""
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return nil, promoteSucceeded, ""
	}

	earlyPersisted := true
	if earlyStatusPersisted != nil || earlyStatusDone != nil {
		earlyPersisted = false
		if earlyStatusDone != nil {
			waitTimer := time.NewTimer(2 * time.Second)
			select {
			case <-earlyStatusDone:
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
				if earlyStatusPersisted != nil {
					earlyPersisted = earlyStatusPersisted.Load()
				}
			case <-waitTimer.C:
				earlyPersisted = false
			case <-ctx.Done():
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
				earlyPersisted = false
			}
		} else if earlyStatusPersisted != nil {
			earlyPersisted = earlyStatusPersisted.Load()
		}
	}

	myNode := strings.TrimSpace(a.effectiveNodeName())
	clearedTrigger := false
	var lastSM *unstructured.Unstructured
	var lastSeenSnap string
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			if sleepAgentWithContext(ctx, 200*time.Millisecond) != nil {
				return lastSM, promoteFailedTransient, lastSeenSnap
			}
		}
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return lastSM, promoteNotFound, lastSeenSnap
			}
			continue
		}
		lastSM = sm

		classifyState := func(cur *unstructured.Unstructured) (promoteOutcome, bool, string, string, string) {
			curInProg, _, _ := unstructured.NestedString(cur.Object, "status", "inProgressSnapshotID")
			curLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
			curPhase, _, _ := unstructured.NestedString(cur.Object, "status", "phase")
			curActivePod, _, _ := unstructured.NestedString(cur.Object, "status", "activePod")
			curActivePodUID, _, _ := unstructured.NestedString(cur.Object, "status", "activePodUID")
			curCollision, _, _ := unstructured.NestedBool(cur.Object, "status", "collision")
			curCurrent, _, _ := unstructured.NestedString(cur.Object, "status", "currentNode")
			curTarget, _, _ := unstructured.NestedString(cur.Object, "status", "targetNode")
			curInProg = strings.TrimSpace(curInProg)
			curLast = strings.TrimSpace(curLast)
			curPhase = strings.TrimSpace(curPhase)
			curActivePod = strings.TrimSpace(curActivePod)
			curActivePodUID = strings.TrimSpace(curActivePodUID)
			curCurrent = strings.TrimSpace(curCurrent)
			curTarget = strings.TrimSpace(curTarget)

			if curLast == contentUID {
				return promoteSucceeded, false, curCurrent, curTarget, curLast
			}
			if curActivePod != "" && curActivePod != pod.Name {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curActivePodUID != "" && pod.UID != "" && curActivePodUID != string(pod.UID) {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if specKind, _, _ := unstructured.NestedString(cur.Object, "spec", "workloadKind"); strings.TrimSpace(specKind) == workload.KindDeployment {
				curHash, _, _ := unstructured.NestedString(cur.Object, "status", "templateHash")
				curHash = strings.TrimSpace(curHash)
				startPod := pod
				if pod.UID != "" {
					a.mu.Lock()
					if capturedCopy := a.activeCapturePods[string(pod.UID)]; capturedCopy != nil {
						startPod = capturedCopy
					}
					a.mu.Unlock()
				}
				podHash := ""
				if startPod != nil && startPod.Labels != nil {
					podHash = strings.TrimSpace(startPod.Labels[workload.LabelPodTemplateHash])
				}
				if curHash != "" && (podHash == "" || curHash != podHash) {
					return promoteSuperseded, false, curCurrent, curTarget, curLast
				}
			}
			if curCollision && curActivePodUID == "" && curActivePod == "" {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curCurrent != "" && myNode != "" && curCurrent != myNode {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			// During parallel preemption streaming (pending:<inProgressSnapshotID>), the destination
			// node claims status.targetNode while this source node still owns status.currentNode and/or
			// status.inProgressSnapshotID == contentUID. Treat curTarget != myNode as superseding ONLY
			// when neither currentNode nor an active Snapshotting inProgressSnapshotID matches us.
			if curCurrent == "" && !(curPhase == "Snapshotting" && curInProg == contentUID) &&
				curTarget != "" && myNode != "" && curTarget != myNode {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curPhase == "Failed" || curPhase == "Completed" {
				return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
			}
			if curInProg != "" && curInProg != contentUID {
				return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
			}
			if curInProg == contentUID {
				if curPhase != "Snapshotting" && curPhase != "Suspended" && curPhase != "Migrating" {
					return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
				}
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			// curInProg == "":
			// If this capture's early Snapshotting status write never persisted (!earlyPersisted),
			// the controller watchdog could not have rolled back inProgressSnapshotID, even when
			// Kueue already reflected phase == "Suspended" on a Hop 2+ CR (curLast != "").
			if !earlyPersisted && curPhase != "Failed" && curPhase != "Completed" && curPhase != "Migrating (ColdRestart)" && (curActivePod == "" || curActivePod == pod.Name) {
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			ownsActive := curActivePod == pod.Name && (curPhase == "Running" || curPhase == "Running (ColdRestart)" || curPhase == "Resumed" || curPhase == "Snapshotting")
			unstampedHop1 := (curActivePod == "" || curActivePod == pod.Name) && (curPhase == "" || curPhase == "Pending" || (curPhase == "Suspended" && curLast == ""))
			if ownsActive || unstampedHop1 {
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
		}

		earlyOutcome, eligible, curCurrent, curTarget, curLast := classifyState(sm)
		lastSeenSnap = curLast
		if !eligible {
			return sm, earlyOutcome, curLast
		}

		if a.useControllerProxy() && myNode != "" && curCurrent != myNode && curTarget != myNode {
			if claimErr := a.claimRestoreTargetWithRetry(ctx, pod, target.HibernautName); claimErr != nil {
				if isPermanentControllerActionError(claimErr) {
					return sm, promoteSuperseded, lastSeenSnap
				}
				return sm, promoteFailedTransient, lastSeenSnap
			}
			refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if rErr != nil {
				if apierrors.IsNotFound(rErr) {
					return sm, promoteNotFound, lastSeenSnap
				}
				continue
			}
			sm = refreshed
			lastSM = sm
			var postOutcome promoteOutcome
			var postEligible bool
			postOutcome, postEligible, curCurrent, curTarget, curLast = classifyState(sm)
			lastSeenSnap = curLast
			if !postEligible {
				return sm, postOutcome, curLast
			}
		}

		if !clearedTrigger {
			anns := sm.GetAnnotations()
			if anns != nil && anns[annTriggerPreemption] != "" {
				clearedTrigger = true
				if a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, annTriggerPreemption) {
					if refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); rErr == nil {
						sm = refreshed
						lastSM = sm
						_, _, curCurrent, curTarget, curLast = classifyState(sm)
						lastSeenSnap = curLast
					}
				}
			}
		}

		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		if nextPrev, okPrev := migrationFields["previousSnapshotID"].(string); okPrev && strings.TrimSpace(nextPrev) != "" {
			if _, hasPrevTS := migrationFields["previousSnapshotCreatedAt"]; !hasPrevTS {
				priorLastTS, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt")
				status["previousSnapshotCreatedAt"] = strings.TrimSpace(priorLastTS)
			}
		}
		for k, v := range migrationFields {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		// always clear our own currentNode/targetNode on departure, while preserving any
		// pre-staged destination targetNode != myNode waiting on parallel pending-restore.
		if migrationFields["targetNode"] == "" && curTarget != "" && myNode != "" && curTarget != myNode {
			status["targetNode"] = curTarget
		}
		count, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
		status["preemptionCount"] = count + 1
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(sm.Object, status, "status")
		updated, uErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if uErr == nil {
			return updated, promoteSucceeded, contentUID
		}
		if apierrors.IsNotFound(uErr) {
			return lastSM, promoteNotFound, lastSeenSnap
		}
		if !apierrors.IsConflict(uErr) {
			a.log.Error(uErr, "Transient failure updating Hibernaut status during snapshot promotion; retrying", "hibernaut", target.HibernautName, "contentUID", contentUID, "attempt", attempt+1)
		}
	}
	return lastSM, promoteFailedTransient, lastSeenSnap
}

func (a *HibernautAgent) verifyRestoreCompatibility(ctx context.Context, pod *corev1.Pod, contentUID, containerName string, skipCompat bool) error {
	return a.verifyRestoreCompatibilityWithSM(ctx, pod, contentUID, containerName, skipCompat, nil)
}

func (a *HibernautAgent) verifyRestoreCompatibilityWithSM(ctx context.Context, pod *corev1.Pod, contentUID, containerName string, skipCompat bool, sm *unstructured.Unstructured) error {
	artifactPath, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, contentUID, containerName)
	if err != nil {
		return fmt.Errorf("resolve checkpoint artifact: %w", err)
	}
	manifest, err := types.ReadManifest(artifactPath)
	if err != nil {
		return fmt.Errorf("read checkpoint manifest: %w", err)
	}
	return a.verifyManifestCompatibilityWithSM(ctx, pod, manifest, skipCompat, sm)
}

func (a *HibernautAgent) verifyManifestSecurityFingerprint(pod *corev1.Pod, manifest *types.CheckpointManifest) error {
	return a.verifyManifestSecurityFingerprintWithSM(pod, manifest, nil)
}

func (a *HibernautAgent) verifyManifestSecurityFingerprintWithSM(pod *corev1.Pod, manifest *types.CheckpointManifest, sm *unstructured.Unstructured) error {
	if pod == nil || manifest == nil {
		return nil
	}
	snapID := strings.TrimSpace(manifest.Artifact.ContentUID)
	srcFP := strings.TrimSpace(manifest.SecurityFingerprint)
	if srcFP == "" {
		if manifest.Gang != nil || isGangPod(pod) {
			err := &securityFingerprintMismatchError{
				snapshotID: snapID,
				sourceFP:   "<missing>",
				targetFP:   workload.ComputePodSecurityFingerprint(&pod.Spec),
			}
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonSecurityFingerprintMismatch, err.Error())
			return err
		}
		// Accept legacy pre-v0.2.2 snapshots without securityFingerprint with a one-time Warning Event.
		msg := fmt.Sprintf("Accepting legacy checkpoint snapshot %s for pod %s/%s without securityFingerprint; capture a fresh checkpoint under the current version to enforce security-context matching", snapID, pod.Namespace, pod.Name)
		a.emitLegacySecurityFingerprintWarningOnce(pod, sm, snapID, msg)
	} else {
		dstFP := workload.ComputePodSecurityFingerprint(&pod.Spec)
		if dstFP != srcFP {
			err := &securityFingerprintMismatchError{
				snapshotID: snapID,
				sourceFP:   srcFP,
				targetFP:   dstFP,
			}
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonSecurityFingerprintMismatch, err.Error())
			return err
		}
	}
	if srcAdv := strings.TrimSpace(manifest.SecurityAdvisory); srcAdv != "" {
		dstAdv := workload.FormatSecurityAdvisoryProfiles(&pod.Spec)
		if diffs := workload.DiffSecurityAdvisoryStrings(srcAdv, dstAdv); len(diffs) > 0 {
			msg := fmt.Sprintf("Advisory security profile drift detected restoring snapshot %s into pod %s/%s: %s (warn-only; restore continues)", snapID, pod.Namespace, pod.Name, strings.Join(diffs, ", "))
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonSecurityContextDrift, msg)
		}
	}
	return nil
}

func (a *HibernautAgent) emitLegacySecurityFingerprintWarningOnce(pod *corev1.Pod, sm *unstructured.Unstructured, snapID, message string) {
	if a == nil || pod == nil {
		return
	}
	key := "legacy-secfp|" + strings.TrimSpace(snapID) + "|" + cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	a.mu.Lock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if _, seen := a.loggedUnsupportedPods[key]; seen {
		a.mu.Unlock()
		return
	}
	if len(a.loggedUnsupportedPods) > 512 {
		clear(a.loggedUnsupportedPods)
	}
	a.loggedUnsupportedPods[key] = time.Now()
	a.mu.Unlock()
	a.log.Info(message, "pod", pod.Name, "namespace", pod.Namespace, "snapshotID", snapID)
	if a.clientset != nil {
		cs := a.clientset
		nodeName := a.effectiveNodeName()
		podCopy := pod.DeepCopy()
		var smCopy *unstructured.Unstructured
		if sm != nil {
			smCopy = sm.DeepCopy()
		}
		go func() {
			evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			events.Emit(evCtx, cs, "hibernaut-agent", nodeName, corev1.EventTypeWarning, workload.EventReasonLegacySnapshotSecurityFingerprint, message,
				a.eventRefsForPod(evCtx, podCopy, smCopy)...)
		}()
	}
}

func (a *HibernautAgent) verifyManifestCompatibility(ctx context.Context, pod *corev1.Pod, manifest *types.CheckpointManifest, skipCompat bool) error {
	return a.verifyManifestCompatibilityWithSM(ctx, pod, manifest, skipCompat, nil)
}

func (a *HibernautAgent) verifyManifestCompatibilityWithSM(ctx context.Context, pod *corev1.Pod, manifest *types.CheckpointManifest, skipCompat bool, sm *unstructured.Unstructured) error {
	if manifest == nil {
		return fmt.Errorf("checkpoint manifest is nil")
	}
	if secErr := a.verifyManifestSecurityFingerprintWithSM(pod, manifest, sm); secErr != nil {
		return secErr
	}
	if pod != nil && manifest.Gang != nil && isGangPod(pod) {
		if gateErr := validateGangGateSHA256(manifest.Gang, workload.PodRequestsGPUs(pod), a.multiNodeRayActive(), localGateLibrarySHA256Fn()); gateErr != nil {
			return gateErr
		}
	}
	if skipCompat {
		return nil
	}

	sourceEnv := manifest.CompatEnvironment()
	hostArch := runtime.GOARCH
	if hostCPUArchFn != nil {
		if arch := strings.TrimSpace(hostCPUArchFn()); arch != "" {
			hostArch = arch
		}
	}
	var hostKernel string
	if a != nil && a.cfg != nil {
		hostKernel = a.cfg.HostKernelVersion
	}
	var hostCPUFeatures []string
	if readHostCPUFeaturesFn != nil {
		hostCPUFeatures = readHostCPUFeaturesFn()
	}
	preflightTarget := compat.Environment{
		CPUArch:       hostArch,
		CPUFeatures:   hostCPUFeatures,
		KernelVersion: hostKernel,
	}
	if mismatches := compat.Compare(compat.GatePreflight, sourceEnv, preflightTarget); len(mismatches) > 0 {
		return compat.NewIncompatibleError(compat.GatePreflight, mismatches)
	}

	var simSpec string
	if strings.EqualFold(strings.TrimSpace(os.Getenv("HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS")), "true") {
		if pod != nil && pod.Annotations != nil {
			simSpec = strings.TrimSpace(pod.Annotations["hibernaut.gke.io/simulate-compat-mismatch"])
		}
		if simSpec == "" && pod != nil && a != nil && a.dynClient != nil {
			if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
				if sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
					anns := sm.GetAnnotations()
					if anns != nil && strings.TrimSpace(anns["hibernaut.gke.io/simulate-compat-mismatch"]) != "" {
						simSpec = strings.TrimSpace(anns["hibernaut.gke.io/simulate-compat-mismatch"])
						_ = a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, "hibernaut.gke.io/simulate-compat-mismatch")
					}
				}
			}
		}
	}
	if simSpec != "" {
		simTarget := sourceEnv
		simTarget.ExistingMountPaths = sourceEnv.ExternalizedMounts
		for _, part := range strings.Split(simSpec, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
			if !ok {
				continue
			}
			k = strings.ToLower(strings.TrimSpace(k))
			v = strings.TrimSpace(v)
			switch k {
			case "driver-version", "driver":
				simTarget.DriverVersion = v
			case "gpu-model", "model":
				count := max(len(sourceEnv.GPUDevices), 1)
				simTarget.GPUDevices = make([]compat.GPUDevice, count)
				for i := range count {
					simTarget.GPUDevices[i] = compat.GPUDevice{UUID: fmt.Sprintf("GPU-SIM-%d", i), ProductName: v}
				}
			case "gpu-count", "count":
				if n, nErr := strconv.Atoi(v); nErr == nil && n >= 0 {
					model := "NVIDIA L4"
					if len(sourceEnv.GPUDevices) > 0 && sourceEnv.GPUDevices[0].ProductName != "" {
						model = sourceEnv.GPUDevices[0].ProductName
					}
					simTarget.GPUDevices = make([]compat.GPUDevice, n)
					for i := range n {
						simTarget.GPUDevices[i] = compat.GPUDevice{UUID: fmt.Sprintf("GPU-SIM-%d", i), ProductName: model}
					}
				}
			}
		}
		if mismatches := compat.Compare(compat.GateInspect, sourceEnv, simTarget); len(mismatches) > 0 {
			return compat.NewIncompatibleError(compat.GateInspect, mismatches)
		}
	}
	return nil
}

func computeRestoreBackoffDuration(attempt int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := min(attempt-1, int64(3))
	d := (2 * time.Second) << shift
	if d > 15*time.Second {
		return 15 * time.Second
	}
	return d
}

func appendUniqueBoundedStrings(existing []string, item string, capLimit int) []string {
	item = strings.TrimSpace(item)
	out := make([]string, 0, len(existing)+1)
	for _, s := range existing {
		s = strings.TrimSpace(s)
		if s == "" || s == item {
			continue
		}
		out = append(out, s)
	}
	if item != "" {
		out = append(out, item)
	}
	if capLimit > 0 && len(out) > capLimit {
		out = out[len(out)-capLimit:]
	}
	return out
}

func toInterfaceSlice(items []string) []interface{} {
	out := make([]interface{}, len(items))
	for i, s := range items {
		out[i] = s
	}
	return out
}

func extractStrictKernelOrDriverMismatches(err error) (wantKernel, wantDriver, gotKernel, gotDriver string, ok bool) {
	if err == nil {
		return "", "", "", "", false
	}
	var incompatErr *compat.IncompatibleError
	if !errors.As(err, &incompatErr) || incompatErr == nil || len(incompatErr.Mismatches) == 0 {
		return "", "", "", "", false
	}
	for _, m := range incompatErr.Mismatches {
		switch m.Check {
		case compat.CheckKernelVersion:
			wantKernel = strings.TrimSpace(m.Source)
			gotKernel = strings.TrimSpace(m.Target)
		case compat.CheckDriverVersion:
			wantDriver = strings.TrimSpace(m.Source)
			gotDriver = strings.TrimSpace(m.Target)
		default:
			return "", "", "", "", false
		}
	}
	if wantKernel == "" && wantDriver == "" {
		return "", "", "", "", false
	}
	return wantKernel, wantDriver, gotKernel, gotDriver, true
}

func (a *HibernautAgent) effectiveObservedNodeDriver() string {
	if a == nil {
		return ""
	}
	a.mu.Lock()
	cached := strings.TrimSpace(a.observedNodeDriver)
	a.mu.Unlock()
	if workload.IsNumericDriverVersion(cached) {
		return cached
	}
	if a.isCPUNodeClass() {
		return ""
	}
	drvPath := strings.TrimSpace(hostNVIDIADriverVersionPath)
	if drvPath == "" {
		return ""
	}
	raw, err := os.ReadFile(drvPath)
	if err != nil {
		return ""
	}
	verStr, _, ok := parseNVIDIADriverMajorVersion(string(raw))
	verStr = strings.TrimSpace(verStr)
	if !ok || !workload.IsNumericDriverVersion(verStr) {
		return ""
	}
	a.mu.Lock()
	a.observedNodeDriver = verStr
	a.mu.Unlock()
	return verStr
}

func (a *HibernautAgent) maybeScheduleNodeGPUDriverReport(ctx context.Context) {
	if a == nil || a.isCPUNodeClass() || !a.useControllerProxy() || ctx.Err() != nil {
		return
	}
	drv := a.effectiveObservedNodeDriver()
	if !workload.IsNumericDriverVersion(drv) {
		return
	}
	a.mu.Lock()
	alreadyReported := a.reportedNodeDriver == drv
	recentTry := !a.lastDriverReportTryAt.IsZero() && time.Since(a.lastDriverReportTryAt) < 10*time.Second
	a.mu.Unlock()
	if alreadyReported || recentTry {
		return
	}
	go a.maybeReportNodeGPUDriver(ctx)
}

func (a *HibernautAgent) maybeReportNodeGPUDriver(ctx context.Context) {
	if a == nil || a.isCPUNodeClass() || !a.useControllerProxy() || ctx.Err() != nil {
		return
	}
	drv := a.effectiveObservedNodeDriver()
	if !workload.IsNumericDriverVersion(drv) {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.reportedNodeDriver == drv || (!a.lastDriverReportTryAt.IsZero() && now.Sub(a.lastDriverReportTryAt) < 10*time.Second) {
		a.mu.Unlock()
		return
	}
	a.lastDriverReportTryAt = now
	a.mu.Unlock()

	var hostKernel string
	if a.cfg != nil {
		hostKernel = strings.TrimSpace(a.cfg.HostKernelVersion)
	}
	rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := a.callControllerAgentAction(rCtx, internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		CallerNodeKernel: hostKernel,
		CallerNodeDriver: drv,
	})
	if err != nil || !resp.OK {
		a.log.V(1).Info("Deferred reporting host NVIDIA GPU driver version to controller",
			"driverVersion", drv, "error", err)
		return
	}
	a.mu.Lock()
	a.reportedNodeDriver = drv
	a.mu.Unlock()
	a.log.Info("Reported observed host NVIDIA GPU driver version to controller",
		"node", a.effectiveNodeName(), "driverVersion", drv)
}

func (a *HibernautAgent) isClusterWideKernelOrDriverSkew(
	ctx context.Context,
	pod *corev1.Pod,
	wantKernel, wantDriver, callerNodeKernel, callerNodeDriver string,
) bool {
	wantKernel = strings.TrimSpace(wantKernel)
	wantDriver = strings.TrimSpace(wantDriver)
	if pod != nil && !workload.PodRequestsGPUs(pod) {
		wantDriver = ""
		callerNodeDriver = ""
		if wantKernel == "" {
			return false
		}
	}
	if a == nil || (wantKernel == "" && wantDriver == "") {
		return false
	}
	callerNode := strings.TrimSpace(a.effectiveNodeName())
	if strings.TrimSpace(callerNodeKernel) == "" && a.cfg != nil {
		callerNodeKernel = strings.TrimSpace(a.cfg.HostKernelVersion)
	}
	if (pod == nil || workload.PodRequestsGPUs(pod)) && !workload.IsNumericDriverVersion(callerNodeDriver) {
		if obs := a.effectiveObservedNodeDriver(); obs != "" {
			callerNodeDriver = obs
		}
	}
	if a.useControllerProxy() && pod != nil {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:           internalauth.ActionCheckPoolKernelDriverCompat,
			PodNamespace:     pod.Namespace,
			PodName:          pod.Name,
			ExpectedPodUID:   string(pod.UID),
			WantKernel:       wantKernel,
			WantDriver:       wantDriver,
			CallerNodeKernel: callerNodeKernel,
			CallerNodeDriver: callerNodeDriver,
		})
		if err == nil {
			return resp.AllNodesMismatch
		}
		return false
	}
	if a.clientset == nil {
		return false
	}
	nodeList, err := a.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil || nodeList == nil || len(nodeList.Items) == 0 {
		return false
	}
	var ccObj *unstructured.Unstructured
	if pod != nil && pod.Spec.NodeSelector != nil && a.dynClient != nil {
		if ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
			ccGVR := schema.GroupVersionResource{Group: "cloud.google.com", Version: "v1", Resource: "computeclasses"}
			ccObj, _ = a.dynClient.Resource(ccGVR).Get(ctx, ccName, metav1.GetOptions{})
		}
	}
	nodePtrs := make([]*corev1.Node, len(nodeList.Items))
	for i := range nodeList.Items {
		nodePtrs[i] = &nodeList.Items[i]
	}
	return workload.EvaluateClusterWideKernelOrDriverSkew(nodePtrs, pod, ccObj, wantKernel, wantDriver, callerNode, callerNodeKernel, callerNodeDriver, nil, a.effectiveCPUAgentNodeSelector())
}

func (a *HibernautAgent) loadSnapshotManifestForSkewCheck(ctx context.Context, pod *corev1.Pod, snapID, snapBucket, containerName string) *types.CheckpointManifest {
	snapID = strings.TrimSpace(snapID)
	if a == nil || snapID == "" {
		return nil
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		if artifactPath, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, snapID, containerName); err == nil {
			if m, rErr := types.ReadManifest(artifactPath); rErr == nil && m != nil {
				return m
			}
		}
	}
	if a.gcsClient == nil {
		return nil
	}
	primary := a.clientForPodAndBucket(pod, snapBucket)
	raw, err := primary.DownloadManifestBytes(ctx, snapID, containerName)
	if err != nil && primary.Bucket != a.gcsClient.Bucket {
		raw, err = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(ctx, snapID, containerName)
	}
	if err != nil || len(raw) == 0 {
		return nil
	}
	m, pErr := types.ParseManifest(raw)
	if pErr != nil {
		return nil
	}
	return m
}

func (a *HibernautAgent) snapshotManifestHasClusterWideKernelOrDriverSkew(
	ctx context.Context,
	pod *corev1.Pod,
	snapID, snapBucket, containerName, callerNodeKernel, callerNodeDriver string,
) bool {
	m := a.loadSnapshotManifestForSkewCheck(ctx, pod, snapID, snapBucket, containerName)
	if m == nil {
		return false
	}
	env := m.CompatEnvironment()
	return a.isClusterWideKernelOrDriverSkew(ctx, pod, env.KernelVersion, env.DriverVersion, callerNodeKernel, callerNodeDriver)
}

func isZeroGPUCPUFeaturesOnlyPreflightMismatch(pod *corev1.Pod, err error) bool {
	if pod == nil || workload.PodRequestsGPUs(pod) || err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if !errors.As(err, &incompatErr) || incompatErr == nil || len(incompatErr.Mismatches) == 0 {
		return false
	}
	if incompatErr.Gate != compat.GatePreflight && incompatErr.Gate != compat.GateInspect {
		return false
	}
	for _, m := range incompatErr.Mismatches {
		if m.Check != compat.CheckCPUFeatureSet {
			return false
		}
	}
	return true
}

// canRetryZeroGPUCPUFeaturesMismatch reports whether a 0-GPU preflight or inspect
// CPU-features-only mismatch on a non-controllerless Pod qualifies for an exempt
// reschedule within both the distinct incompatible-node cap (including nodeName)
// and the restore interruption cap.
func canRetryZeroGPUCPUFeaturesMismatch(
	pod *corev1.Pod,
	err error,
	incompatNodes []string,
	nodeName string,
	prevInterruptions int64,
) (retryable bool, distinctNodes int, nextInterruptions int64) {
	if isControllerlessKindPod(pod) || !isZeroGPUCPUFeaturesOnlyPreflightMismatch(pod, err) {
		return false, 0, prevInterruptions
	}
	updated := appendUniqueBoundedStrings(incompatNodes, nodeName, 16)
	seen := make(map[string]struct{}, len(updated))
	for _, n := range updated {
		if trimmed := strings.TrimSpace(n); trimmed != "" {
			seen[trimmed] = struct{}{}
		}
	}
	distinctNodes = len(seen)
	nextInterruptions = prevInterruptions + 1
	retryable = distinctNodes <= int(maxPreemptionRestoreInterruptions) &&
		nextInterruptions <= maxPreemptionRestoreInterruptions
	return retryable, distinctNodes, nextInterruptions
}

func (a *HibernautAgent) isRetryableZeroGPUCPUFeaturesGangMismatch(ctx context.Context, pod *corev1.Pod, rawErr error) bool {
	if a == nil || pod == nil || a.dynClient == nil || isControllerlessKindPod(pod) ||
		!isZeroGPUCPUFeaturesOnlyPreflightMismatch(pod, rawErr) {
		return false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(lookupCtx, target.HibernautName, metav1.GetOptions{})
	if err != nil || sm == nil {
		return false
	}
	incompatNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
	prevInterruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
	retryable, _, _ := canRetryZeroGPUCPUFeaturesMismatch(pod, rawErr, incompatNodes, strings.TrimSpace(a.effectiveNodeName()), prevInterruptions)
	return retryable
}

func isIncompatibleOrStuckRestoreError(err error) bool {
	if err == nil {
		return false
	}
	if executor.IsHardwareIncompatible(err) || executor.IsStuckRestoreError(err) ||
		isSecurityFingerprintMismatchError(err) || isUnsupportedRuntimeError(err) {
		return true
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		return true
	}
	var hwIncompat interface{ HardwareIncompatible() bool }
	if errors.As(err, &hwIncompat) && hwIncompat.HardwareIncompatible() {
		return true
	}
	var stuckHelper interface{ StuckRestoreHelper() bool }
	if errors.As(err, &stuckHelper) && stuckHelper.StuckRestoreHelper() {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"refused as incompatible",
		"compatibility check failed",
		"hardware incompatible",
		"does not support cuda checkpointing",
		"driver version",
		"gpu model",
		"cpu arch",
		"cpu-features",
		"cpu features",
		"mig slice",
		"source and target gpu counts differ",
		"stuck restore helper",
		"restore helper stuck",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

type restoreAttemptCharge struct {
	attempts          int64
	localAttempts     int64
	nextCrashCount    int64
	hydratedBase      int64
	maxLocalAttempts  int64
	maxGlobalAttempts int64
	canRetry          bool
}

// computeRestoreAttemptCharge computes the next global and per-cluster restore attempt
// counts and whether another retry is allowed on attemptedSnapID. Shared by
// isGangRestoreAttemptTerminal and handleRestoreAttemptFailureWithShutdown so gang
// abort decisions never diverge from local retry accounting.
func computeRestoreAttemptCharge(
	sm *unstructured.Unstructured,
	attemptedSnapID string,
	prevAttempts, prevCrashCount int64,
	isPostRestoreCrash bool,
	maxLocalAttempts int64,
) restoreAttemptCharge {
	if maxLocalAttempts <= 0 {
		maxLocalAttempts = gcsstore.MaxLocalRestoreAttemptsPerSnapshot
	}
	maxGlobal := gcsstore.MaxGlobalRestoreAttemptsPerSnapshot
	attemptedSnapID = strings.TrimSpace(attemptedSnapID)
	var hydratedBase int64
	if sm != nil && attemptedSnapID != "" {
		if anns := sm.GetAnnotations(); anns != nil {
			baseSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
			if baseSnap != "" && baseSnap == attemptedSnapID {
				if raw := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts]); raw != "" {
					if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
						hydratedBase = n
					}
				}
			}
		}
	}
	attempts := prevAttempts + 1
	nextCrashCount := prevCrashCount
	if isPostRestoreCrash {
		nextCrashCount = prevCrashCount + 1
		if nextCrashCount > attempts {
			attempts = nextCrashCount
		}
	}
	localAttempts := attempts
	if hydratedBase > 0 && prevAttempts >= hydratedBase {
		localAttempts = attempts - hydratedBase
	}
	return restoreAttemptCharge{
		attempts:          attempts,
		localAttempts:     localAttempts,
		nextCrashCount:    nextCrashCount,
		hydratedBase:      hydratedBase,
		maxLocalAttempts:  maxLocalAttempts,
		maxGlobalAttempts: maxGlobal,
		canRetry:          localAttempts < maxLocalAttempts && attempts < maxGlobal,
	}
}

func findAgentWorkloadStateSlot(ext *gcsstore.WorkloadStateExt, snapID, matchedBucket, recordedBucket, wsRecordedBucket string) (gcsstore.WorkloadStateSlot, bool) {
	if ext == nil || strings.TrimSpace(snapID) == "" {
		return gcsstore.WorkloadStateSlot{}, false
	}
	matchedBucket = strings.TrimSpace(matchedBucket)
	recordedBucket = strings.TrimSpace(recordedBucket)
	wsRecordedBucket = strings.TrimSpace(wsRecordedBucket)
	if slot, ok := ext.FindSlot(snapID, matchedBucket); ok {
		return slot, true
	}
	if recordedBucket != "" && recordedBucket != matchedBucket {
		if slot, ok := ext.FindSlot(snapID, recordedBucket); ok {
			return slot, true
		}
	}
	if matchedBucket == "" && wsRecordedBucket != "" && wsRecordedBucket != recordedBucket {
		if slot, ok := ext.FindSlot(snapID, wsRecordedBucket); ok {
			return slot, true
		}
	}
	if (recordedBucket == "" || wsRecordedBucket == "") && matchedBucket != "" {
		if slot, ok := ext.FindSlot(snapID, ""); ok {
			return slot, true
		}
	}
	return gcsstore.WorkloadStateSlot{}, false
}

func isWorkloadStateSlotExhausted(slot gcsstore.WorkloadStateSlot) bool {
	return slot.Exhausted || slot.Attempts >= gcsstore.MaxGlobalRestoreAttemptsPerSnapshot
}

// seedFallbackRestoreAttemptBaselineDirect records the seeded N-1 attempt baseline
// on the Hibernaut CR when running without the controller proxy (in proxy mode,
// the agent lacks Hibernaut metadata update RBAC and the controller stamps it on
// admission/reconcile).
func (a *HibernautAgent) seedFallbackRestoreAttemptBaselineDirect(
	ctx context.Context,
	pod *corev1.Pod,
	sm *unstructured.Unstructured,
	prevSnapID string,
	prevAttempts int64,
) {
	if a == nil || a.useControllerProxy() || a.dynClient == nil || pod == nil || sm == nil || prevSnapID == "" || prevAttempts <= 0 {
		return
	}
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if err != nil || fetched == nil {
				return
			}
			cur = fetched
		}
		cp := cur.DeepCopy()
		anns := cp.GetAnnotations()
		if anns == nil {
			anns = make(map[string]string, 2)
		}
		want := strconv.FormatInt(prevAttempts, 10)
		if anns[workload.AnnotationHydratedRestoreSnapshot] == prevSnapID && anns[workload.AnnotationHydratedRestoreAttempts] == want {
			return
		}
		anns[workload.AnnotationHydratedRestoreSnapshot] = prevSnapID
		anns[workload.AnnotationHydratedRestoreAttempts] = want
		cp.SetAnnotations(anns)
		if _, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Update(ctx, cp, metav1.UpdateOptions{}); err == nil || !apierrors.IsConflict(err) {
			return
		}
	}
}

func (a *HibernautAgent) evaluatePreviousSnapshotForFallback(
	ctx context.Context,
	pod *corev1.Pod,
	prevSnapID, prevSnapBucket, containerName string,
) (verifiedBucket string, ok bool, expired bool, expiredReason string, prevSlot gcsstore.WorkloadStateSlot) {
	prevSnapID = strings.TrimSpace(prevSnapID)
	if prevSnapID == "" {
		return "", false, false, "", gcsstore.WorkloadStateSlot{}
	}
	prevSnapBucket = strings.TrimSpace(prevSnapBucket)
	var sm *unstructured.Unstructured
	if target, hasTarget := resolvePodMigrationTarget(pod); hasTarget && target.HibernautName != "" && a.dynClient != nil {
		if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			sm = fetched
		}
	}
	maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm)
	now := time.Now().UTC()
	if maxAge > 0 {
		if smCreatedAt := snapshotCreatedAtFromSM(sm, prevSnapID); isAgentSnapshotExpiredByAge(smCreatedAt, maxAge, now) {
			age := now.Sub(smCreatedAt).Truncate(time.Second)
			reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
			a.log.Info("Skipping fallback to expired previous snapshot (maxSnapshotAge)",
				"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
			return prevSnapBucket, false, true, reason, gcsstore.WorkloadStateSlot{}
		}
	}
	if a.gcsClient == nil {
		return prevSnapBucket, true, false, "", gcsstore.WorkloadStateSlot{}
	}
	checkSlot := func(bucket string) (gcsstore.WorkloadStateSlot, bool) {
		ws, loadErr := a.loadVerifiedWorkloadStateV2(ctx, pod)
		if loadErr != nil {
			a.log.Info("WARNING: Failed to read WorkloadState while evaluating previous snapshot fallback",
				"pod", pod.Name, "previousSnapshotID", prevSnapID, "error", loadErr.Error())
			stateClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket)
			if a.gcsClient.RequireSignedManifests ||
				(stateClient != nil && stateClient.RequireSignedManifests) ||
				(a.workloadStateClientHasHMACKey(stateClient) && gcsstore.IsWorkloadStateIntegrityError(loadErr)) {
				return gcsstore.WorkloadStateSlot{}, false
			}
			return gcsstore.WorkloadStateSlot{}, true
		}
		if ws == nil || ws.Ext == nil {
			return gcsstore.WorkloadStateSlot{}, true
		}
		wsRecBkt := ws.PreviousSnapshotBucket
		if strings.TrimSpace(ws.LastSnapshotID) == prevSnapID {
			wsRecBkt = ws.SnapshotBucket
		}
		slot, found := findAgentWorkloadStateSlot(ws.Ext, prevSnapID, bucket, prevSnapBucket, wsRecBkt)
		if !found {
			return gcsstore.WorkloadStateSlot{}, true
		}
		if isWorkloadStateSlotExhausted(slot) {
			a.log.Info("Skipping fallback to globally exhausted previous snapshot",
				"pod", pod.Name, "previousSnapshotID", prevSnapID, "bucket", bucket,
				"attempts", slot.Attempts, "exhausted", slot.Exhausted, "reason", slot.Reason)
			return slot, false
		}
		return slot, true
	}
	primary := a.clientForPodAndBucket(pod, prevSnapBucket)
	if idx, err := a.verifySnapshotCommittedWithRetry(ctx, primary, prevSnapID, containerName); err == nil {
		if maxAge > 0 {
			createdAt := time.Time{}
			if idx != nil && !idx.CreatedAt.IsZero() {
				createdAt = idx.CreatedAt
			} else {
				createdAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, prevSnapID, primary.Bucket, containerName)
			}
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
				age := now.Sub(createdAt).Truncate(time.Second)
				reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
				a.log.Info("Skipping fallback to expired previous snapshot from index timestamp (maxSnapshotAge)",
					"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
				return primary.Bucket, false, true, reason, gcsstore.WorkloadStateSlot{}
			}
		}
		slot, slotOK := checkSlot(primary.Bucket)
		return primary.Bucket, slotOK, false, "", slot
	}
	if primary.Bucket != a.gcsClient.Bucket {
		fallback := a.clientForPodAndBucket(pod, a.gcsClient.Bucket)
		if idx, err := a.verifySnapshotCommittedWithRetry(ctx, fallback, prevSnapID, containerName); err == nil {
			if maxAge > 0 {
				createdAt := time.Time{}
				if idx != nil && !idx.CreatedAt.IsZero() {
					createdAt = idx.CreatedAt
				} else {
					createdAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, prevSnapID, fallback.Bucket, containerName)
				}
				if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
					age := now.Sub(createdAt).Truncate(time.Second)
					reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
					a.log.Info("Skipping fallback to expired previous snapshot from fallback bucket index (maxSnapshotAge)",
						"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
					return fallback.Bucket, false, true, reason, gcsstore.WorkloadStateSlot{}
				}
			}
			slot, slotOK := checkSlot(fallback.Bucket)
			return fallback.Bucket, slotOK, false, "", slot
		}
	}
	return "", false, false, "", gcsstore.WorkloadStateSlot{}
}

func (a *HibernautAgent) canFallbackToPreviousSnapshot(ctx context.Context, pod *corev1.Pod, prevSnapID, prevSnapBucket, containerName string) (string, bool) {
	bkt, ok, _, _, _ := a.evaluatePreviousSnapshotForFallback(ctx, pod, prevSnapID, prevSnapBucket, containerName)
	return bkt, ok
}

const maxHostGPUFaultExemptNodes = 2

func effectiveHostFaultNodeAvoidTTL() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_HOST_FAULT_NODE_AVOID_TTL")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return workload.ClampHostFaultNodeAvoidTTL(d)
		}
	}
	return workload.DefaultHostFaultNodeAvoidTTL
}

func countDistinctHostGPUFaultNodes(raw []interface{}, now time.Time) int {
	entries := workload.ParseHostFaultRestoreNodes(raw)
	if len(entries) == 0 {
		return 0
	}
	seen := make(map[string]struct{}, len(entries))
	for _, ent := range entries {
		if ent.Node == "" || ent.Reason != workload.FailureReasonHostGPURestoreFault || ent.ExpiresAt == "" {
			continue
		}
		exp, err := time.Parse(time.RFC3339, ent.ExpiresAt)
		if err != nil || !now.Before(exp) {
			continue
		}
		seen[ent.Node] = struct{}{}
	}
	return len(seen)
}

func pruneHostFaultRestoreNodesOnSuccess(raw []interface{}, succeededNode string, now time.Time) []interface{} {
	entries := workload.ParseHostFaultRestoreNodes(raw)
	succeededNode = strings.TrimSpace(succeededNode)
	out := make([]interface{}, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, ent := range entries {
		if ent.Node == "" || ent.Node == succeededNode || ent.ExpiresAt == "" {
			continue
		}
		exp, err := time.Parse(time.RFC3339, ent.ExpiresAt)
		if err != nil || !now.Before(exp) {
			continue
		}
		if _, dup := seen[ent.Node]; dup {
			continue
		}
		seen[ent.Node] = struct{}{}
		out = append(out, map[string]interface{}{
			"node":      ent.Node,
			"reason":    ent.Reason,
			"expiresAt": exp.UTC().Format(time.RFC3339),
		})
	}
	return out
}

// handleRestoreAttemptFailure implements safe restore retry and fallback:
//   - Never deletes committed snapshots in GCS on restore failure.
//   - Records transient vs incompatible node failures (failedRestoreNodes vs incompatibleRestoreNodes)
//     and lastRestoreFailureTime for 24h forensic snapshot retention.
//   - Retries snapshot N up to HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT (default 2), then falls
//     back to snapshot N-1 (status.previousSnapshotID) if committed, and finally triggers ColdRestart
//     (status.exhaustedSnapshotID = lastSnapshotID) or Failed while keeping N and N-1 intact.
//   - Persists Hibernaut.status and sleeps bounded exponential backoff BEFORE disowning/deleting the Pod.
func (a *HibernautAgent) isAgentShutdownRestoreInterruption(ctx context.Context, err error) bool {
	if a == nil || !a.agentShuttingDown.Load() || ctx == nil {
		return false
	}
	ctxErr := ctx.Err()
	if ctxErr == nil || errors.Is(ctxErr, context.DeadlineExceeded) {
		return false
	}
	if err != nil && (isIncompatibleOrStuckRestoreError(err) ||
		errors.Is(err, context.DeadlineExceeded) ||
		isCuInterposeIncompatibleError(err) ||
		isSecurityFingerprintMismatchError(err) ||
		isUnsupportedRuntimeError(err)) {
		return false
	}
	return true
}

func isAgentShutdownHandoffForPod(sm *unstructured.Unstructured, pod *corev1.Pod) bool {
	if sm == nil || pod == nil || pod.UID == "" {
		return false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	reason, _, _ := unstructured.NestedString(sm.Object, "status", "failureReason")
	activeUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	trimmedPhase := strings.TrimSpace(phase)
	return (trimmedPhase == "Migrating" || trimmedPhase == "Restoring") &&
		strings.TrimSpace(reason) == workload.FailureReasonAgentShutdownRestoreInterrupted &&
		strings.TrimSpace(activeUID) == string(pod.UID)
}

func restoreStartupWindowForPod(pod *corev1.Pod, containerName string) time.Duration {
	window := restoreproxy.DefaultRestoreWaitTimeout
	if pod == nil {
		return window
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name != containerName && (containerName != "" || i != 0) {
			continue
		}
		for _, env := range c.Env {
			if env.Name != restoreproxy.RestoreWaitTimeoutSecondsEnv {
				continue
			}
			raw := strings.TrimSpace(env.Value)
			if raw == "0" {
				window = 0
			} else if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
				window = time.Duration(secs) * time.Second
			}
		}
		if c.StartupProbe != nil {
			initial := max(int32(0), c.StartupProbe.InitialDelaySeconds)
			period := c.StartupProbe.PeriodSeconds
			if period <= 0 {
				period = 10
			}
			threshold := c.StartupProbe.FailureThreshold
			if threshold <= 0 {
				threshold = 3
			}
			timeout := c.StartupProbe.TimeoutSeconds
			if timeout <= 0 {
				timeout = 1
			}
			probeWindow := time.Duration(initial+period*threshold+timeout) * time.Second
			if probeWindow > 0 && (window <= 0 || probeWindow < window) {
				window = probeWindow
			}
		}
		break
	}
	return window
}

func hasHandoffPodOutlivedStartupWindow(pod *corev1.Pod, containerName string, now time.Time) (bool, string) {
	if pod == nil {
		return false, ""
	}
	if pod.Status.Phase == corev1.PodFailed {
		return true, fmt.Sprintf("kept restore pod %s failed during agent rollout (%s)",
			pod.Name, cmp.Or(strings.TrimSpace(pod.Status.Reason), "PodFailed"))
	}
	var startedAt time.Time
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.Name != containerName && (containerName != "" || i != 0) {
			continue
		}
		if cs.State.Terminated != nil {
			return true, fmt.Sprintf("kept restore pod %s container %s terminated during agent rollout (exit=%d reason=%s)",
				pod.Name, cs.Name, cs.State.Terminated.ExitCode, cmp.Or(strings.TrimSpace(cs.State.Terminated.Reason), "Terminated"))
		}
		if cs.RestartCount > 0 {
			return true, fmt.Sprintf("kept restore pod %s container %s restarted during agent rollout (restarts=%d)",
				pod.Name, cs.Name, cs.RestartCount)
		}
		if cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			startedAt = cs.State.Running.StartedAt.Time
		}
		break
	}
	if startedAt.IsZero() && pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		startedAt = pod.Status.StartTime.Time
	}
	if startedAt.IsZero() && !pod.CreationTimestamp.IsZero() {
		startedAt = pod.CreationTimestamp.Time
	}
	window := restoreStartupWindowForPod(pod, containerName)
	if window > 0 && !startedAt.IsZero() {
		if elapsed := now.Sub(startedAt); elapsed >= window {
			return true, fmt.Sprintf("kept restore pod %s outlived restore startup window %s during agent rollout (elapsed %s)",
				pod.Name, window, elapsed.Round(time.Second))
		}
	}
	return false, ""
}

func (a *HibernautAgent) classifyRestoreFailure(
	ctx context.Context,
	pod *corev1.Pod,
	containerName string,
	isShutdownHandoff bool,
	err error,
	allowKeepPod bool,
) (preemptActive, agentShutdown, countAttempt, keepPod bool) {
	if err != nil && (isIncompatibleOrStuckRestoreError(err) ||
		isCuInterposeIncompatibleError(err) ||
		isSecurityFingerprintMismatchError(err) ||
		isUnsupportedRuntimeError(err)) {
		return false, false, true, false
	}
	if a.isPreemptionOrShutdownActive(ctx) {
		return true, false, false, false
	}
	if a.isAgentShutdownRestoreInterruption(ctx, err) {
		return false, true, false, allowKeepPod
	}
	if isShutdownHandoff && pod != nil {
		checkPod := pod
		if a.clientset != nil && pod.Name != "" {
			checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			if live, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(checkCtx, pod.Name, metav1.GetOptions{}); gErr == nil && live != nil {
				checkPod = live
			}
			cancel()
		}
		if expired, _ := hasHandoffPodOutlivedStartupWindow(checkPod, containerName, time.Now()); expired {
			return false, true, false, false
		}
	}
	return false, false, true, false
}

func (a *HibernautAgent) handleRestoreAttemptFailure(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName, duration string,
	failErr error,
	isPostRestoreCrash bool,
	preempted bool,
	countAttempt bool,
) {
	a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, failErr, isPostRestoreCrash, preempted, countAttempt, false, false)
}

func isNCCLGateIncompatibleError(err error) bool {
	if err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) && incompatErr != nil {
		for _, m := range incompatErr.Mismatches {
			if m.Check == checkNCCLGateSHA256 {
				return true
			}
		}
	}
	return false
}

func (a *HibernautAgent) handleRestoreAttemptFailureWithShutdown(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName, duration string,
	failErr error,
	isPostRestoreCrash bool,
	preempted bool,
	countAttempt bool,
	agentShutdown bool,
	keepPod bool,
) (keptPod bool) {
	if pod == nil {
		return
	}
	releaseHealthyReset := a.blockAndCancelHealthyReset(string(pod.UID))
	defer releaseHealthyReset()
	opCtx, cancelOp := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelOp()

	var (
		initialSM         *unstructured.Unstructured
		lastSnapID        string
		lastSnapBucket    string
		prevSnapID        string
		prevSnapBucket    string
		restoreTarget     string
		prevAttempts      int64
		prevInterruptions int64
		prevCrashCount    int64
		prevPreemptedNode string
		failedNodes       []string
		incompatNodes     []string
		incompatAccels    []string
		incompatSnapIDs   []string
		hostFaultNodes    []workload.HostFaultRestoreNode
		targetAccel       string
	)
	defer a.clearRestoreAttemptEpoch(string(pod.UID))
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(opCtx, target.HibernautName, metav1.GetOptions{}); err == nil && sm != nil {
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smPhase = strings.TrimSpace(smPhase)
			smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
			smActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
			smActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
			smActivePod = strings.TrimSpace(smActivePod)
			smActivePodUID = strings.TrimSpace(smActivePodUID)
			switch smPhase {
			case "Failed", "Completed":
				a.log.Info("Skipping handleRestoreAttemptFailure because Hibernaut is already in terminal phase",
					"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase)
				if smPhase == "Failed" && (!isPostRestoreCrash || isControllerlessKindPod(pod)) {
					if isControllerlessKindPod(pod) {
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
					}
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in terminal Failed phase"))
				}
				return
			case "Running (ColdRestart)":
				a.log.Info("Skipping handleRestoreAttemptFailure because Hibernaut is already in Running (ColdRestart)",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
					(smActivePod != "" && smActivePod != pod.Name)
				if !isPostRestoreCrash && otherPodOwns {
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is already Running (ColdRestart) on another Pod"))
				}
				return
			case "Running", "Resumed":
				otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
					(smActivePod != "" && smActivePod != pod.Name)
				if otherPodOwns {
					a.log.Info("Skipping handleRestoreAttemptFailure because another Pod already owns active Hibernaut phase",
						"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase, "activePod", smActivePod, "activePodUID", smActivePodUID)
					if !isPostRestoreCrash {
						a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), fmt.Sprintf("Hibernaut is already %s on another Pod", smPhase)))
					}
					return
				}
			case "Migrating (ColdRestart)":
				a.log.Info("Hibernaut is already in Migrating (ColdRestart) during handleRestoreAttemptFailure; preserving ColdRestart phase without resurrecting snapshots",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				a.clearSnapshotExitCountsForPod(pod)
				if isControllerlessKindPod(pod) {
					isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
					if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						defer cancelPost()
						if !isPostRestoreCrash {
							a.killPlaceholderChildrenBestEffort(postCtx, pod, containerID, containerName)
							a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
							a.requestRestoreUnlatch(string(pod.UID))
						} else if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName); clearErr != nil {
							a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
						}
						return
					}
					a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is already in Migrating (ColdRestart)"))
					return
				}
				if !preempted {
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancelPost()
					a.disownAndDeletePod(postCtx, pod)
				}
				return
			}
			lastSnapID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			lastSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			prevSnapID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			prevSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			restoreTarget, _, _ = unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
			prevAttempts, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
			prevInterruptions, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
			prevCrashCount, _, _ = unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
			prevPreemptedNode, _, _ = unstructured.NestedString(sm.Object, "status", "preemptedNode")
			failedNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
			incompatNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
			incompatAccels, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
			incompatSnapIDs, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs")
			if rawHostFaults, _, _ := unstructured.NestedSlice(sm.Object, "status", "hostFaultRestoreNodes"); len(rawHostFaults) > 0 {
				hostFaultNodes = workload.ParseHostFaultRestoreNodes(rawHostFaults)
			}
			targetAccel, _, _ = unstructured.NestedString(sm.Object, "status", "targetAccelerator")
			initialSM = sm.DeepCopy()
		}
	}
	targetAccel = strings.TrimSpace(targetAccel)
	lastSnapID = strings.TrimSpace(lastSnapID)
	lastSnapBucket = strings.TrimSpace(lastSnapBucket)
	prevSnapID = strings.TrimSpace(prevSnapID)
	prevSnapBucket = strings.TrimSpace(prevSnapBucket)
	restoreTarget = strings.TrimSpace(restoreTarget)
	prevPreemptedNode = strings.TrimSpace(prevPreemptedNode)
	contentUID = strings.TrimSpace(contentUID)
	if lastSnapID == "" && contentUID != "" {
		lastSnapID = contentUID
		lastSnapBucket = a.resolveCommittedSnapshotBucket(opCtx, pod, lastSnapID)
	}
	attemptedSnapID := contentUID
	if attemptedSnapID == "" {
		attemptedSnapID = cmp.Or(restoreTarget, lastSnapID)
	}
	attemptedSnapBucket := lastSnapBucket
	if attemptedSnapID != "" && attemptedSnapID == prevSnapID && attemptedSnapID != lastSnapID {
		attemptedSnapBucket = prevSnapBucket
	}
	initialSMUID := ""
	if initialSM != nil {
		initialSMUID = string(initialSM.GetUID())
	}
	observedEpoch, hasObservedEpoch := a.lookupRestoreAttemptEpoch(string(pod.UID), initialSMUID, attemptedSnapID, attemptedSnapBucket, prevAttempts)
	if !hasObservedEpoch || isPostRestoreCrash {
		if ws, loadErr := a.loadVerifiedWorkloadStateV2(opCtx, pod); loadErr == nil && ws != nil && ws.Ext != nil {
			if !hasObservedEpoch {
				observedEpoch = ws.Ext.ResetEpoch
				hasObservedEpoch = true
			}
			if isPostRestoreCrash && ws.Ext.ResetEpoch == observedEpoch && attemptedSnapID != "" {
				wsRecBkt := ws.SnapshotBucket
				if strings.TrimSpace(ws.PreviousSnapshotID) == attemptedSnapID && strings.TrimSpace(ws.LastSnapshotID) != attemptedSnapID {
					wsRecBkt = ws.PreviousSnapshotBucket
				}
				if slot, found := findAgentWorkloadStateSlot(ws.Ext, attemptedSnapID, attemptedSnapBucket, attemptedSnapBucket, wsRecBkt); found {
					prevAttempts = max(prevAttempts, slot.Attempts)
					prevInterruptions = max(prevInterruptions, slot.Interruptions)
					prevCrashCount = max(prevCrashCount, slot.PostRestoreCrashCount)
				}
			}
		}
	}
	retryStateSave := !preempted && !agentShutdown
	makeSlot := func(att, intr, crashes int64, exhausted bool, reason string) *gcsstore.WorkloadStateSlot {
		if attemptedSnapID == "" {
			return nil
		}
		if att >= gcsstore.MaxGlobalRestoreAttemptsPerSnapshot {
			exhausted = true
			if reason == "" {
				reason = "global-attempts-exhausted"
			}
		}
		return &gcsstore.WorkloadStateSlot{
			SnapshotID:            attemptedSnapID,
			Bucket:                attemptedSnapBucket,
			Attempts:              att,
			Interruptions:         intr,
			PostRestoreCrashCount: crashes,
			Exhausted:             exhausted,
			Reason:                reason,
		}
	}
	persistFailureState := func(pCtx context.Context, sm *unstructured.Unstructured, phase string, slot *gcsstore.WorkloadStateSlot, excluded ...string) bool {
		return a.persistWorkloadStateWithOptions(pCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase, workloadStatePersistOpts{
			excludedSnapshotIDs:   excluded,
			slotUpdate:            slot,
			observedResetEpoch:    observedEpoch,
			hasObservedResetEpoch: hasObservedEpoch,
			retryOnFailure:        retryStateSave,
		})
	}
	persistFailureStatePreSave := func(pCtx context.Context, sm *unstructured.Unstructured, phase string, slot *gcsstore.WorkloadStateSlot, excluded ...string) (context.Context, context.CancelFunc) {
		a.persistWorkloadStateWithOptions(pCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase, workloadStatePersistOpts{
			excludedSnapshotIDs:   excluded,
			slotUpdate:            slot,
			observedResetEpoch:    observedEpoch,
			hasObservedResetEpoch: hasObservedEpoch,
			retryOnFailure:        retryStateSave,
			maxTimeout:            workloadStatePreSaveMaxTimeout,
		})
		return a.postPreSaveContext(ctx, pod, 30*time.Second)
	}
	smForFallbackPreSave := func() *unstructured.Unstructured {
		if initialSM == nil {
			return nil
		}
		cp := initialSM.DeepCopy()
		_ = unstructured.SetNestedField(cp.Object, "", "status", "activeRestoreSnapshotID")
		if preempted {
			pc, _, _ := unstructured.NestedInt64(cp.Object, "status", "preemptionCount")
			_ = unstructured.SetNestedField(cp.Object, pc+1, "status", "preemptionCount")
		}
		return cp
	}

	nowTime := time.Now().UTC()
	nowRFC := nowTime.Format(time.RFC3339)
	hostFaultTTL := effectiveHostFaultNodeAvoidTTL()
	hostFaultNodesOut := workload.UpsertHostFaultRestoreNode(hostFaultNodes, "", "", nowTime, hostFaultTTL, workload.MaxHostFaultRestoreNodes)
	nodeName := strings.TrimSpace(a.effectiveNodeName())
	avoidNode := ""
	if preempted {
		avoidNode = nodeName
	}
	controllerlessPod := isControllerlessKindPod(pod)

	var expiredPrevRefs []agentExpiredSnapshotRef
	var excludedPrevIDs []string
	clearPreviousCreatedAt := false
	recordExpiredPrevious := func(expID, expBkt, expReason string) {
		expID = strings.TrimSpace(expID)
		if expID == "" {
			return
		}
		events.Emit(opCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expReason,
			a.eventRefsForPod(opCtx, pod, nil)...)
		expiredPrevRefs = append(expiredPrevRefs, agentExpiredSnapshotRef{
			id:     expID,
			bucket: cmp.Or(strings.TrimSpace(expBkt), prevSnapBucket),
		})
		excludedPrevIDs = append(excludedPrevIDs, expID)
		prevSnapID = ""
		prevSnapBucket = ""
		clearPreviousCreatedAt = true
	}
	applyClearedPreviousFields := func(fields map[string]interface{}) {
		if clearPreviousCreatedAt {
			fields["previousSnapshotID"] = ""
			fields["previousSnapshotBucket"] = ""
			fields["previousSnapshotCreatedAt"] = ""
		}
	}
	failedRestoreTarget := func() string {
		if prevSnapID != "" && attemptedSnapID == prevSnapID && attemptedSnapID != lastSnapID {
			return prevSnapID
		}
		return ""
	}
	smForColdRestartPreSave := func(coldCount int64, incPreempt bool) *unstructured.Unstructured {
		if initialSM == nil {
			return nil
		}
		cp := initialSM.DeepCopy()
		_ = unstructured.SetNestedField(cp.Object, "", "status", "activeRestoreSnapshotID")
		_ = unstructured.SetNestedField(cp.Object, coldCount, "status", "coldRestartCount")
		if clearPreviousCreatedAt {
			_ = unstructured.SetNestedField(cp.Object, "", "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(cp.Object, "", "status", "previousSnapshotBucket")
			_ = unstructured.SetNestedField(cp.Object, "", "status", "previousSnapshotCreatedAt")
		}
		if incPreempt {
			pc, _, _ := unstructured.NestedInt64(cp.Object, "status", "preemptionCount")
			_ = unstructured.SetNestedField(cp.Object, pc+1, "status", "preemptionCount")
		}
		return cp
	}

	// Pure pre-Open gang barrier exits (peer wait timeout, Pod termination, or fenced
	// claim) without real node preemption or agent shutdown charge neither
	// restoreAttempts nor restoreInterruptions and do not mark a healthy node.
	if !countAttempt && !preempted && !agentShutdown && isGangUnchargedBarrierError(failErr) {
		var waitMsg string
		switch {
		case errors.Is(failErr, errGangClaimFenced):
			waitMsg = fmt.Sprintf("Restore of snapshot %s on node %s stopped before gang resume open because the gang claim was fenced (%v); releasing pod without charging restoreAttempts or restoreInterruptions",
				attemptedSnapID, nodeName, failErr)
		case errors.Is(failErr, errGangRestorePodTerminating):
			waitMsg = fmt.Sprintf("Restore of snapshot %s on node %s stopped before gang resume open because the pod is terminating (%v); retaining snapshot without charging restoreAttempts or restoreInterruptions",
				attemptedSnapID, nodeName, failErr)
		default:
			waitMsg = fmt.Sprintf("Restore of snapshot %s on node %s timed out waiting at the pre-open gang restore barrier (%v); recreating pod without charging restoreAttempts or restoreInterruptions",
				attemptedSnapID, nodeName, failErr)
		}
		a.log.Info("Pre-open gang restore barrier exited without charging restore counters",
			"pod", pod.Name,
			"snapshotID", attemptedSnapID,
			"restoreAttempts", prevAttempts,
			"restoreInterruptions", prevInterruptions,
			"reason", failErr.Error(),
		)
		waitFields := map[string]interface{}{
			"phase":                    "Migrating",
			"failureReason":            "",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  attemptedSnapID,
			"restoreAttempts":          prevAttempts,
			"restoreInterruptions":     prevInterruptions,
			"postRestoreCrashCount":    prevCrashCount,
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
			"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
			"hostFaultRestoreNodes":    hostFaultNodesOut,
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            "",
			"activePod":                "",
			"activePodUID":             "",
			"message":                  waitMsg,
		}
		if targetAccel != "" {
			waitFields["targetAccelerator"] = targetAccel
		}
		sm := a.updateHibernaut(opCtx, pod, waitFields, false)
		persistFailureState(opCtx, sm, "Migrating", makeSlot(prevAttempts, prevInterruptions, prevCrashCount, false, ""))
		if controllerlessPod {
			return
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		a.disownAndDeletePod(postCtx, pod)
		return
	}

	// When node preemption, host shutdown, or a healthy agent SIGTERM rollout interrupts
	// an in-flight restore (or terminates a newly restored Pod within 60s), record
	// restoreInterruptions without charging restoreAttempts while interruptions <= 6.
	nextInterruptions := prevInterruptions
	isRolloutInterruption := agentShutdown && !preempted
	if !countAttempt && (preempted || isRolloutInterruption) {
		nextInterruptions = prevInterruptions + 1
		if nextInterruptions <= maxPreemptionRestoreInterruptions {
			interruptMsg := fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by Spot node preemption (%d/%d; %v); recreating pod on a healthy node without charging restoreAttempts",
				attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr)
			failureReason := ""
			if isRolloutInterruption {
				if keepPod {
					failureReason = workload.FailureReasonAgentShutdownRestoreInterrupted
					interruptMsg = fmt.Sprintf("Restore of snapshot %s on node %s was interrupted before CRIU by agent shutdown (%d/%d; %v); keeping pod %s in place for replacement agent without charging restoreAttempts",
						attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr, pod.Name)
				} else if controllerlessPod {
					interruptMsg = fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by agent shutdown (%d/%d; %v); controllerless pod %s left intact while retaining snapshot without charging restoreAttempts",
						attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr, pod.Name)
				} else {
					interruptMsg = fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by agent shutdown (%d/%d; %v); recreating pod without charging restoreAttempts",
						attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr)
				}
				a.log.Info("Restore interrupted by agent shutdown; preserving restoreAttempts",
					"pod", pod.Name,
					"snapshotID", attemptedSnapID,
					"restoreAttempts", prevAttempts,
					"restoreInterruptions", nextInterruptions,
					"keepPod", keepPod,
				)
			} else {
				if controllerlessPod {
					interruptMsg = fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by Spot node preemption (%d/%d; %v); controllerless pod %s left intact while retaining snapshot without charging restoreAttempts",
						attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr, pod.Name)
				}
				a.log.Info("Restore interrupted by active node preemption; preserving restoreAttempts and rescheduling onto healthy node",
					"pod", pod.Name,
					"snapshotID", attemptedSnapID,
					"restoreAttempts", prevAttempts,
					"restoreInterruptions", nextInterruptions,
					"avoidNode", avoidNode,
				)
			}
			interruptFields := map[string]interface{}{
				"phase":                    "Migrating",
				"failureReason":            failureReason,
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  attemptedSnapID,
				"restoreAttempts":          prevAttempts,
				"restoreInterruptions":     nextInterruptions,
				"postRestoreCrashCount":    prevCrashCount,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"failedRestoreNodes":       toInterfaceSlice(failedNodes),
				"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
				"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
				"hostFaultRestoreNodes":    hostFaultNodesOut,
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            avoidNode,
				"message":                  interruptMsg,
			}
			if isRolloutInterruption {
				if keepPod {
					interruptFields["activePod"] = pod.Name
					interruptFields["activePodUID"] = string(pod.UID)
				} else {
					interruptFields["activePod"] = ""
					interruptFields["activePodUID"] = ""
				}
			}
			if targetAccel != "" {
				interruptFields["targetAccelerator"] = targetAccel
			}
			sm := a.updateHibernaut(opCtx, pod, interruptFields, preempted)
			persistFailureState(opCtx, sm, "Migrating", makeSlot(prevAttempts, nextInterruptions, prevCrashCount, false, "restore-interrupted"))
			if isRolloutInterruption && keepPod {
				keptPod = true
				return
			}
			if controllerlessPod {
				if isRolloutInterruption && !keepPod {
					a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
					a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
				}
				return
			}
			if !isRolloutInterruption && ((avoidNode != "" && avoidNode == prevPreemptedNode) || nextInterruptions > 1 || a.isHostShuttingDown(opCtx)) {
				floorBackoff := computeRestoreBackoffDuration(1)
				a.log.Info("Applying floor backoff before recreating preempted restore pod to avoid tight reschedule loop",
					"pod", pod.Name,
					"avoidNode", avoidNode,
					"prevPreemptedNode", prevPreemptedNode,
					"restoreInterruptions", nextInterruptions,
					"backoff", floorBackoff.String(),
				)
				sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, floorBackoff+5*time.Second))
				_ = restoreBackoffSleepFn(sleepCtx, floorBackoff)
				cancelSleep()
			}
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			a.disownAndDeletePod(postCtx, pod)
			return
		}
		a.log.Info("WARNING: Restore interruptions exceeded cap; falling back to normal restoreAttempts accounting",
			"pod", pod.Name,
			"snapshotID", attemptedSnapID,
			"restoreInterruptions", nextInterruptions,
			"cap", maxPreemptionRestoreInterruptions,
			"agentShutdown", isRolloutInterruption,
		)
	}

	// Cluster-wide CuInterpose or NCCL gate library SHA-256 mismatch, securityFingerprint
	// mismatch, or unsupported containerd runtime cannot succeed by retrying the same
	// checkpoint on another node with identical Pod spec. Skip node tainting and retry backoffs.
	isCuInterpose := isCuInterposeIncompatibleError(failErr)
	isNCCLGate := isNCCLGateIncompatibleError(failErr)
	isSecFP := isSecurityFingerprintMismatchError(failErr)
	isUnsupRT := isUnsupportedRuntimeError(failErr)
	if !isPostRestoreCrash && (isCuInterpose || isNCCLGate || isSecFP || isUnsupRT) {
		if !isGangPod(pod) && !isUnsupRT && !isSecFP && !isNCCLGate && prevSnapID != "" && prevSnapID != attemptedSnapID && !slices.Contains(incompatSnapIDs, prevSnapID) {
			if verifiedPrevBkt, ok, prevExpired, prevExpReason, prevSlot := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
				if verifiedPrevBkt != "" {
					prevSnapBucket = verifiedPrevBkt
				}
				fbPrefix := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle", attemptedSnapID)
				fbMsg := fmt.Sprintf("%s (%v); falling back immediately to previous snapshot %s",
					fbPrefix, failErr, prevSnapID)
				if controllerlessPod {
					fbMsg = fmt.Sprintf("%s (%v); falling back in-place on controllerless pod %s to previous snapshot %s",
						fbPrefix, failErr, pod.Name, prevSnapID)
				}
				nSlot := makeSlot(prevAttempts+1, prevInterruptions, prevCrashCount, false, "cluster-local-cuinterpose-mismatch")
				preSM := smForFallbackPreSave()
				if preSM != nil {
					var cancelFresh context.CancelFunc
					opCtx, cancelFresh = persistFailureStatePreSave(opCtx, preSM, "Migrating", nSlot)
					defer cancelFresh()
				}
				fbFields := map[string]interface{}{
					"phase":                    "Migrating",
					"failureReason":            "",
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  prevSnapID,
					"restoreAttempts":          prevSlot.Attempts,
					"restoreInterruptions":     prevSlot.Interruptions,
					"postRestoreCrashCount":    prevSlot.PostRestoreCrashCount,
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"hostFaultRestoreNodes":    hostFaultNodesOut,
					"lastRestoreFailureTime":   nowRFC,
					"currentNode":              "",
					"targetNode":               "",
					"preemptedNode":            avoidNode,
					"message":                  fbMsg,
				}
				if nSlot != nil && nSlot.Exhausted && attemptedSnapID == lastSnapID {
					fbFields["exhaustedSnapshotID"] = attemptedSnapID
				}
				sm := a.updateHibernaut(opCtx, pod, fbFields, preempted)
				a.seedFallbackRestoreAttemptBaselineDirect(opCtx, pod, sm, prevSnapID, prevSlot.Attempts)
				if preSM == nil {
					persistFailureState(opCtx, sm, "Migrating", nSlot)
				}
				if controllerlessPod {
					if !preempted {
						a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
						a.requestRestoreUnlatch(string(pod.UID))
					}
					return
				}
				a.disownAndDeletePod(opCtx, pod)
				return
			} else if prevExpired {
				recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
			}
		}
		failPrefix := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from local agent bundle", attemptedSnapID)
		failReasonCode := ""
		slotReason := "cluster-local-cuinterpose-mismatch"
		if isSecFP {
			failPrefix = fmt.Sprintf("Snapshot %s securityFingerprint differs from destination Pod", attemptedSnapID)
			failReasonCode = workload.EventReasonSecurityFingerprintMismatch
			slotReason = workload.EventReasonSecurityFingerprintMismatch
		} else if isUnsupRT {
			failPrefix = fmt.Sprintf("Pod container runtime refused warm restore of snapshot %s", attemptedSnapID)
			failReasonCode = workload.EventReasonRuntimeClassUnsupported
			slotReason = "cluster-local-runtime-unsupported"
		} else if isNCCLGate {
			failPrefix = fmt.Sprintf("Snapshot %s NCCL gate SHA-256 is incompatible with local agent bundle", attemptedSnapID)
			slotReason = "cluster-local-nccl-gate-mismatch"
		}
		// Only securityFingerprint mismatch (or reaching the global attempt cap)
		// marks a snapshot globally exhausted; bundle and runtime mismatches are cluster-local.
		compatSlot := makeSlot(prevAttempts+1, nextInterruptions, prevCrashCount, isSecFP, slotReason)
		if getFallbackPolicy(pod) != workload.FallbackColdRestart {
			failMsg := fmt.Sprintf("%s (%v); fallbackPolicy=Fail preserving snapshots in %s",
				failPrefix, failErr, storageLabelForClient(a.gcsClient))
			a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
			failFields := map[string]interface{}{
				"phase":                    "Failed",
				"failureReason":            failReasonCode,
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  failedRestoreTarget(),
				"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
				"restoreAttempts":          prevAttempts + 1,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"hostFaultRestoreNodes":    hostFaultNodesOut,
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"message":                  failMsg,
			}
			applyClearedPreviousFields(failFields)
			sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
			persistFailureState(opCtx, sm, "Failed", compatSlot, excludedPrevIDs...)
			if len(expiredPrevRefs) > 0 {
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
			}
			return
		}
		coldCount := a.getColdRestartCount(opCtx, pod) + 1
		a.clearSnapshotExitCountsForPod(pod)
		if !isGangPod(pod) && !isNCCLGate && pod.Annotations[annEntrypointContainer] != "true" {
			var prepErr error
			if controllerlessPod {
				prepTimeout := restoreContainerPollTimeout
				if prepTimeout <= 0 {
					prepTimeout = 45 * time.Second
				}
				prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
				prepErr = a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
				cancelPrep()
			} else {
				cid := containerID
				if cid == "" && a.rt != nil {
					cid, _ = resolvePodContainerID(opCtx, a.rt, pod, containerName)
				}
				if cid != "" {
					prepErr = a.prepareInPlaceColdRestart(opCtx, pod, cid, failErr.Error(), false)
				} else {
					prepErr = fmt.Errorf("empty containerID")
				}
			}
			if prepErr == nil {
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("%s (%v); fallbackPolicy=ColdRestart started workload in-place from step 0 in %s with 0 chunk downloads",
					failPrefix, failErr, duration)
				inPlaceFields := map[string]interface{}{
					"phase":                    "Running (ColdRestart)",
					"failureReason":            "",
					"activePod":                pod.Name,
					"activePodUID":             string(pod.UID),
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"hostFaultRestoreNodes":    hostFaultNodesOut,
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"currentNode":              nodeName,
					"targetNode":               "",
					"preemptedNode":            "",
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(inPlaceFields)
				preSM := smForColdRestartPreSave(coldCount, false)
				if preSM != nil {
					var cancelFresh context.CancelFunc
					postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Running (ColdRestart)", compatSlot, excludedPrevIDs...)
					defer cancelFresh()
				}
				sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
				metrics.Default().RecordColdRestart("restore")
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				if preSM == nil {
					persistFailureState(postCtx, sm, "Running (ColdRestart)", compatSlot, excludedPrevIDs...)
				}
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				return
			}
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		coldMsg := fmt.Sprintf("%s after %s (%v); fallbackPolicy=ColdRestart recreating pod immediately from step 0 with 0 chunk downloads",
			failPrefix, duration, failErr)
		if controllerlessPod {
			isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
			coldMsg = fmt.Sprintf("%s after %s (%v); controllerless pod %s cannot cold-restart in place and has no controller owner (failing placeholder without deleting pod)",
				failPrefix, duration, failErr, pod.Name)
			if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
				a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
			}
		}
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"failureReason":            "",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"hostFaultRestoreNodes":    hostFaultNodesOut,
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    failErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  coldMsg,
		}
		applyClearedPreviousFields(coldFields)
		preSM := smForColdRestartPreSave(coldCount, preempted)
		if preSM != nil {
			var cancelFresh context.CancelFunc
			postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Migrating (ColdRestart)", compatSlot, excludedPrevIDs...)
			defer cancelFresh()
		}
		sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
		metrics.Default().RecordColdRestart("restore")
		events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(postCtx, pod, sm)...)
		if preSM == nil {
			persistFailureState(postCtx, sm, "Migrating (ColdRestart)", compatSlot, excludedPrevIDs...)
		}
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		if controllerlessPod {
			if pod.Annotations[annEntrypointContainer] != "true" && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
				a.requestRestoreUnlatch(string(pod.UID))
			}
		} else {
			a.disownAndDeletePod(postCtx, pod)
		}
		return
	}

	if !isPostRestoreCrash {
		if wantKernel, wantDriver, gotKernel, gotDriver, isStrictKD := extractStrictKernelOrDriverMismatches(failErr); isStrictKD {
			if a.isClusterWideKernelOrDriverSkew(opCtx, pod, wantKernel, wantDriver, gotKernel, gotDriver) {
				incompatSnapIDs = appendUniqueBoundedStrings(incompatSnapIDs, attemptedSnapID, 16)
				skewSubject := "kernel/driver mismatches all Ready GPU nodes"
				skewClusterSubject := "kernel/driver mismatches all matching Ready GPU nodes"
				if pod != nil && !workload.PodRequestsGPUs(pod) {
					skewSubject = "kernel mismatches all Ready CPU nodes"
					skewClusterSubject = "kernel mismatches all matching Ready CPU nodes"
				}
				if !isGangPod(pod) && prevSnapID != "" && prevSnapID != attemptedSnapID && !slices.Contains(incompatSnapIDs, prevSnapID) {
					if verifiedPrevBkt, ok, prevExpired, prevExpReason, prevSlot := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
						if verifiedPrevBkt != "" {
							prevSnapBucket = verifiedPrevBkt
						}
						if !a.snapshotManifestHasClusterWideKernelOrDriverSkew(opCtx, pod, prevSnapID, prevSnapBucket, containerName, gotKernel, gotDriver) {
							fbMsg := fmt.Sprintf("Snapshot %s %s (%v), while previous snapshot %s remains compatible; falling back immediately to %s",
								attemptedSnapID, skewSubject, failErr, prevSnapID, prevSnapID)
							if controllerlessPod {
								fbMsg = fmt.Sprintf("Snapshot %s %s (%v), while previous snapshot %s remains compatible; falling back in-place on controllerless pod %s to %s",
									attemptedSnapID, skewSubject, failErr, prevSnapID, pod.Name, prevSnapID)
							}
							nSlot := makeSlot(prevAttempts+1, prevInterruptions, prevCrashCount, false, "cluster-local-abi-skew")
							preSM := smForFallbackPreSave()
							if preSM != nil {
								var cancelFresh context.CancelFunc
								opCtx, cancelFresh = persistFailureStatePreSave(opCtx, preSM, "Migrating", nSlot)
								defer cancelFresh()
							}
							fbFields := map[string]interface{}{
								"phase":                    "Migrating",
								"failureReason":            "",
								"lastSnapshotID":           lastSnapID,
								"snapshotBucket":           lastSnapBucket,
								"previousSnapshotID":       prevSnapID,
								"previousSnapshotBucket":   prevSnapBucket,
								"inProgressSnapshotID":     "",
								"inProgressSnapshotBucket": "",
								"restoreTargetSnapshotID":  prevSnapID,
								"restoreAttempts":          prevSlot.Attempts,
								"restoreInterruptions":     prevSlot.Interruptions,
								"postRestoreCrashCount":    prevSlot.PostRestoreCrashCount,
								"activeRestoreSnapshotID":  "",
								"activeRestoreStartedAt":   "",
								"incompatibleSnapshotIDs":  toInterfaceSlice(incompatSnapIDs),
								"hostFaultRestoreNodes":    hostFaultNodesOut,
								"lastRestoreFailureTime":   nowRFC,
								"currentNode":              "",
								"targetNode":               "",
								"preemptedNode":            avoidNode,
								"message":                  fbMsg,
							}
							if nSlot != nil && nSlot.Exhausted && attemptedSnapID == lastSnapID {
								fbFields["exhaustedSnapshotID"] = attemptedSnapID
							}
							sm := a.updateHibernaut(opCtx, pod, fbFields, preempted)
							a.seedFallbackRestoreAttemptBaselineDirect(opCtx, pod, sm, prevSnapID, prevSlot.Attempts)
							if preSM == nil {
								persistFailureState(opCtx, sm, "Migrating", nSlot)
							}
							if controllerlessPod {
								if !preempted {
									a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
									a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
									a.requestRestoreUnlatch(string(pod.UID))
								}
								return
							}
							a.disownAndDeletePod(opCtx, pod)
							return
						}
						incompatSnapIDs = appendUniqueBoundedStrings(incompatSnapIDs, prevSnapID, 16)
					} else if prevExpired {
						recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
					}
				}
				if getFallbackPolicy(pod) != workload.FallbackColdRestart {
					failMsg := fmt.Sprintf("Snapshot %s %s in cluster (%v); fallbackPolicy=Fail preserving snapshots in %s",
						attemptedSnapID, skewClusterSubject, failErr, storageLabelForClient(a.gcsClient))
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
					failFields := map[string]interface{}{
						"phase":                    "Failed",
						"failureReason":            "",
						"lastSnapshotID":           lastSnapID,
						"snapshotBucket":           lastSnapBucket,
						"previousSnapshotID":       prevSnapID,
						"previousSnapshotBucket":   prevSnapBucket,
						"inProgressSnapshotID":     "",
						"inProgressSnapshotBucket": "",
						"restoreTargetSnapshotID":  failedRestoreTarget(),
						"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
						"restoreAttempts":          prevAttempts + 1,
						"activeRestoreSnapshotID":  "",
						"activeRestoreStartedAt":   "",
						"incompatibleSnapshotIDs":  toInterfaceSlice(incompatSnapIDs),
						"hostFaultRestoreNodes":    hostFaultNodesOut,
						"lastRestoreFailureTime":   nowRFC,
						"currentNode":              "",
						"targetNode":               "",
						"message":                  failMsg,
					}
					applyClearedPreviousFields(failFields)
					sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
					// Kernel/driver ABI skew is cluster-local; do not mark globally exhausted
					// unless the global attempt cap is reached.
					persistFailureState(opCtx, sm, "Failed", makeSlot(prevAttempts+1, nextInterruptions, prevCrashCount, false, "cluster-local-abi-skew"), excludedPrevIDs...)
					if len(expiredPrevRefs) > 0 {
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
					}
					return
				}
				coldCount := a.getColdRestartCount(opCtx, pod) + 1
				a.clearSnapshotExitCountsForPod(pod)
				if !isGangPod(pod) && pod.Annotations[annEntrypointContainer] != "true" {
					var prepErr error
					if controllerlessPod {
						prepTimeout := restoreContainerPollTimeout
						if prepTimeout <= 0 {
							prepTimeout = 45 * time.Second
						}
						prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
						prepErr = a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
						cancelPrep()
					} else {
						cid := containerID
						if cid == "" && a.rt != nil {
							cid, _ = resolvePodContainerID(opCtx, a.rt, pod, containerName)
						}
						if cid != "" {
							prepErr = a.prepareInPlaceColdRestart(opCtx, pod, cid, failErr.Error(), false)
						} else {
							prepErr = fmt.Errorf("empty containerID")
						}
					}
					if prepErr == nil {
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						defer cancelPost()
						coldMsg := fmt.Sprintf("Snapshot %s %s (%v); fallbackPolicy=ColdRestart started workload in-place from step 0 in %s",
							attemptedSnapID, skewClusterSubject, failErr, duration)
						inPlaceFields := map[string]interface{}{
							"phase":                    "Running (ColdRestart)",
							"failureReason":            "",
							"activePod":                pod.Name,
							"activePodUID":             string(pod.UID),
							"lastSnapshotID":           lastSnapID,
							"snapshotBucket":           lastSnapBucket,
							"previousSnapshotID":       prevSnapID,
							"previousSnapshotBucket":   prevSnapBucket,
							"inProgressSnapshotID":     "",
							"inProgressSnapshotBucket": "",
							"restoreTargetSnapshotID":  "",
							"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
							"restoreAttempts":          int64(0),
							"restoreInterruptions":     int64(0),
							"postRestoreCrashCount":    int64(0),
							"activeRestoreSnapshotID":  "",
							"activeRestoreStartedAt":   "",
							"incompatibleRestoreNodes": []interface{}{},
							"incompatibleAccelerators": []interface{}{},
							"hostFaultRestoreNodes":    hostFaultNodesOut,
							"targetAccelerator":        nil,
							"lastRestoreFailureTime":   nowRFC,
							"coldRestartCount":         coldCount,
							"lastColdRestartReason":    failErr.Error(),
							"coldRestartCause":         workload.ColdRestartCauseClusterWideABISkew,
							"incompatibleSnapshotIDs":  toInterfaceSlice(incompatSnapIDs),
							"currentNode":              nodeName,
							"targetNode":               "",
							"preemptedNode":            "",
							"message":                  coldMsg,
						}
						applyClearedPreviousFields(inPlaceFields)
						skewSlot := makeSlot(prevAttempts+1, nextInterruptions, prevCrashCount, false, "cluster-local-abi-skew")
						preSM := smForColdRestartPreSave(coldCount, false)
						if preSM != nil {
							var cancelFresh context.CancelFunc
							postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Running (ColdRestart)", skewSlot, excludedPrevIDs...)
							defer cancelFresh()
						}
						sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
						metrics.Default().RecordColdRestart("restore")
						events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
							a.eventRefsForPod(postCtx, pod, sm)...)
						if preSM == nil {
							persistFailureState(postCtx, sm, "Running (ColdRestart)", skewSlot, excludedPrevIDs...)
						}
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
						return
					}
				}
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("Snapshot %s %s after %s (%v); fallbackPolicy=ColdRestart recreating pod immediately from step 0",
					attemptedSnapID, skewClusterSubject, duration, failErr)
				if controllerlessPod {
					isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
					coldMsg = fmt.Sprintf("Snapshot %s %s after %s (%v); controllerless pod %s cannot cold-restart in place and has no controller owner (failing placeholder without deleting pod)",
						attemptedSnapID, skewClusterSubject, duration, failErr, pod.Name)
					if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
						a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
						a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
					}
				}
				coldFields := map[string]interface{}{
					"phase":                    "Migrating (ColdRestart)",
					"failureReason":            "",
					"activePod":                "",
					"activePodUID":             "",
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"failedRestoreNodes":       toInterfaceSlice(failedNodes),
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"hostFaultRestoreNodes":    hostFaultNodesOut,
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"coldRestartCause":         workload.ColdRestartCauseClusterWideABISkew,
					"incompatibleSnapshotIDs":  toInterfaceSlice(incompatSnapIDs),
					"currentNode":              "",
					"targetNode":               "",
					"preemptedNode":            avoidNode,
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(coldFields)
				skewSlot := makeSlot(prevAttempts+1, nextInterruptions, prevCrashCount, false, "cluster-local-abi-skew")
				preSM := smForColdRestartPreSave(coldCount, preempted)
				if preSM != nil {
					var cancelFresh context.CancelFunc
					postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Migrating (ColdRestart)", skewSlot, excludedPrevIDs...)
					defer cancelFresh()
				}
				sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
				metrics.Default().RecordColdRestart("restore")
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				if preSM == nil {
					persistFailureState(postCtx, sm, "Migrating (ColdRestart)", skewSlot, excludedPrevIDs...)
				}
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				if controllerlessPod {
					if pod.Annotations[annEntrypointContainer] != "true" && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
						a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
						a.requestRestoreUnlatch(string(pod.UID))
					}
				} else {
					a.disownAndDeletePod(postCtx, pod)
				}
				return
			}
		}
	}

	var failureReasonField string
	if !isPostRestoreCrash && isIncompatibleOrStuckRestoreError(failErr) {
		incompatNodes = appendUniqueBoundedStrings(incompatNodes, nodeName, 16)
		if isZeroGPUCPUFeaturesOnlyPreflightMismatch(pod, failErr) && !controllerlessPod {
			retryCPU, distinctIncompatNodes, nextCPUFeatureInterruptions := canRetryZeroGPUCPUFeaturesMismatch(pod, failErr, incompatNodes, nodeName, prevInterruptions)
			if retryCPU {
				cpuFeatMsg := fmt.Sprintf("Restore of snapshot %s hit CPU feature mismatch on node %s (%d/%d; %v); recording node in incompatibleRestoreNodes and rescheduling without charging restoreAttempts",
					attemptedSnapID, nodeName, nextCPUFeatureInterruptions, maxPreemptionRestoreInterruptions, failErr)
				a.log.Info("0-GPU restore hit preflight CPUFeatures mismatch; recording incompatible node and rescheduling without charging restoreAttempts",
					"pod", pod.Name,
					"node", nodeName,
					"snapshotID", attemptedSnapID,
					"restoreAttempts", prevAttempts,
					"restoreInterruptions", nextCPUFeatureInterruptions,
					"distinctIncompatibleNodes", distinctIncompatNodes,
					"cap", maxPreemptionRestoreInterruptions,
				)
				cpuFeatFields := map[string]interface{}{
					"phase":                    "Migrating",
					"failureReason":            "",
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  attemptedSnapID,
					"restoreAttempts":          prevAttempts,
					"restoreInterruptions":     nextCPUFeatureInterruptions,
					"postRestoreCrashCount":    prevCrashCount,
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"failedRestoreNodes":       toInterfaceSlice(failedNodes),
					"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
					"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
					"hostFaultRestoreNodes":    hostFaultNodesOut,
					"lastRestoreFailureTime":   nowRFC,
					"currentNode":              "",
					"targetNode":               "",
					"preemptedNode":            avoidNode,
					"message":                  cpuFeatMsg,
				}
				sm := a.updateHibernaut(opCtx, pod, cpuFeatFields, preempted)
				persistFailureState(opCtx, sm, "Migrating", makeSlot(prevAttempts, nextCPUFeatureInterruptions, prevCrashCount, false, "cpu-features-mismatch"))
				floorBackoff := computeRestoreBackoffDuration(1)
				sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, floorBackoff+5*time.Second))
				_ = restoreBackoffSleepFn(sleepCtx, floorBackoff)
				cancelSleep()
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				a.disownAndDeletePod(postCtx, pod)
				return
			}
			nextInterruptions = nextCPUFeatureInterruptions
			a.log.Info("WARNING: 0-GPU preflight CPUFeatures mismatch exemptions exceeded cap; falling back to normal restoreAttempts accounting",
				"pod", pod.Name,
				"node", nodeName,
				"snapshotID", attemptedSnapID,
				"distinctIncompatibleNodes", distinctIncompatNodes,
				"restoreInterruptions", nextCPUFeatureInterruptions,
				"cap", maxPreemptionRestoreInterruptions,
			)
		}
		if isGPUModelOrNVSwitchIncompatibleError(failErr) {
			if targetAccel == "" {
				targetAccel = inferTargetAcceleratorFromIncompatibleError(failErr)
			}
			if accel := a.currentNodeGKEAccelerator(opCtx); accel != "" {
				incompatAccels = appendUniqueBoundedStrings(incompatAccels, accel, 16)
				if mapGKEAcceleratorToProductName(accel) == "" {
					a.emitUnrecognizedAcceleratorWarningOnce(opCtx, pod, nil, "incompat-accel|"+nodeName+"|"+accel,
						fmt.Sprintf("Node %s carries unrecognized cloud.google.com/gke-accelerator label %q during GPU restore compatibility mismatch (%v); recorded in status.incompatibleAccelerators", nodeName, accel, failErr))
				}
			} else {
				a.emitUnrecognizedAcceleratorWarningOnce(opCtx, pod, nil, "missing-accel|"+nodeName,
					fmt.Sprintf("Node %s has no cloud.google.com/gke-accelerator label during GPU restore compatibility mismatch (%v); unable to populate status.incompatibleAccelerators", nodeName, failErr))
			}
		}
	} else if !isPostRestoreCrash && workload.IsHostGPURestoreFaultError(failErr) {
		failureReasonField = workload.FailureReasonHostGPURestoreFault
		failedNodes = appendUniqueBoundedStrings(failedNodes, nodeName, 8)
		hostFaultNodesOut = workload.UpsertHostFaultRestoreNode(hostFaultNodes, nodeName, workload.FailureReasonHostGPURestoreFault, nowTime, hostFaultTTL, workload.MaxHostFaultRestoreNodes)
		distinctHostFaultNodes := countDistinctHostGPUFaultNodes(hostFaultNodesOut, nowTime)
		nextHostFaultInterruptions := prevInterruptions + 1
		if !controllerlessPod && distinctHostFaultNodes <= maxHostGPUFaultExemptNodes && nextHostFaultInterruptions <= maxPreemptionRestoreInterruptions {
			faultMsg := fmt.Sprintf("Restore of snapshot %s failed due to host GPU/CUDA fault on node %s (%d/%d; %v); promoting node to TTL-bounded hard avoid and rescheduling without charging restoreAttempts",
				attemptedSnapID, nodeName, nextHostFaultInterruptions, maxPreemptionRestoreInterruptions, failErr)
			a.log.Info("Restore failed with fatal host GPU/CUDA fault; promoting node to TTL hard-avoid and preserving restoreAttempts",
				"pod", pod.Name,
				"node", nodeName,
				"snapshotID", attemptedSnapID,
				"restoreAttempts", prevAttempts,
				"restoreInterruptions", nextHostFaultInterruptions,
				"distinctHostFaultNodes", distinctHostFaultNodes,
				"hostFaultTTL", hostFaultTTL.String(),
			)
			faultFields := map[string]interface{}{
				"phase":                    "Migrating",
				"failureReason":            workload.FailureReasonHostGPURestoreFault,
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  attemptedSnapID,
				"restoreAttempts":          prevAttempts,
				"restoreInterruptions":     nextHostFaultInterruptions,
				"postRestoreCrashCount":    prevCrashCount,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"failedRestoreNodes":       toInterfaceSlice(failedNodes),
				"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
				"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
				"hostFaultRestoreNodes":    hostFaultNodesOut,
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            avoidNode,
				"message":                  faultMsg,
			}
			if targetAccel != "" {
				faultFields["targetAccelerator"] = targetAccel
			}
			sm := a.updateHibernaut(opCtx, pod, faultFields, preempted)
			persistFailureState(opCtx, sm, "Migrating", makeSlot(prevAttempts, nextHostFaultInterruptions, prevCrashCount, false, "host-gpu-fault"))
			floorBackoff := computeRestoreBackoffDuration(1)
			sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, floorBackoff+5*time.Second))
			_ = restoreBackoffSleepFn(sleepCtx, floorBackoff)
			cancelSleep()
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			a.disownAndDeletePod(postCtx, pod)
			return
		}
		if !controllerlessPod {
			nextInterruptions = nextHostFaultInterruptions
			a.log.Info("WARNING: Host GPU/CUDA fault restore exemptions exceeded cap; falling back to normal restoreAttempts accounting",
				"pod", pod.Name,
				"node", nodeName,
				"snapshotID", attemptedSnapID,
				"distinctHostFaultNodes", distinctHostFaultNodes,
				"maxDistinctHostFaultNodes", maxHostGPUFaultExemptNodes,
				"restoreInterruptions", nextHostFaultInterruptions,
				"cap", maxPreemptionRestoreInterruptions,
			)
		}
	} else {
		repeatSameNode := !isPostRestoreCrash && nodeName != "" && slices.Contains(failedNodes, nodeName)
		failedNodes = appendUniqueBoundedStrings(failedNodes, nodeName, 8)
		if repeatSameNode {
			failureReasonField = workload.FailureReasonRepeatSameNodeRestoreFailure
			hostFaultNodesOut = workload.UpsertHostFaultRestoreNode(hostFaultNodes, nodeName, workload.FailureReasonRepeatSameNodeRestoreFailure, nowTime, hostFaultTTL, workload.MaxHostFaultRestoreNodes)
		}
	}

	var targetAccelField interface{}
	if targetAccel != "" {
		targetAccelField = targetAccel
	}

	maxAttempts := int64(parsePositiveIntEnv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", int(gcsstore.MaxLocalRestoreAttemptsPerSnapshot)))
	charge := computeRestoreAttemptCharge(initialSM, attemptedSnapID, prevAttempts, prevCrashCount, isPostRestoreCrash, maxAttempts)
	maxGlobalAttempts := charge.maxGlobalAttempts
	attempts := charge.attempts
	nextCrashCount := charge.nextCrashCount
	localAttempts := charge.localAttempts
	backoff := computeRestoreBackoffDuration(localAttempts)

	// 1. Retry the current target snapshot (N or N-1) when below both local and global caps.
	if charge.canRetry {
		nextTarget := ""
		if attemptedSnapID != "" && attemptedSnapID != lastSnapID {
			nextTarget = attemptedSnapID
		}
		retryMsg := fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on node %s (%v); retrying in a replacement pod after %s backoff",
			attempts, maxAttempts, attemptedSnapID, nodeName, failErr, backoff)
		if controllerlessPod {
			if !isPostRestoreCrash && !preempted {
				retryMsg = fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on controllerless pod %s on node %s (%v); retrying in place after %s backoff",
					attempts, maxAttempts, attemptedSnapID, pod.Name, nodeName, failErr, backoff)
			} else {
				retryMsg = fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on controllerless pod %s on node %s (%v); retaining snapshot without deleting pod (no controller owner)",
					attempts, maxAttempts, attemptedSnapID, pod.Name, nodeName, failErr)
			}
		}
		a.log.Info("Scheduling bounded restore retry (committed snapshots preserved)",
			"pod", pod.Name, "snapshotID", attemptedSnapID, "attempt", attempts, "maxAttempts", maxAttempts, "backoff", backoff.String(), "controllerless", controllerlessPod)
		retryFields := map[string]interface{}{
			"phase":                    "Migrating",
			"failureReason":            failureReasonField,
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  nextTarget,
			"restoreAttempts":          attempts,
			"restoreInterruptions":     nextInterruptions,
			"postRestoreCrashCount":    nextCrashCount,
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
			"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
			"hostFaultRestoreNodes":    hostFaultNodesOut,
			"targetAccelerator":        targetAccelField,
			"lastRestoreFailureTime":   nowRFC,
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  retryMsg,
		}
		sm := a.updateHibernaut(opCtx, pod, retryFields, preempted)
		persistFailureState(opCtx, sm, "Migrating", makeSlot(attempts, nextInterruptions, nextCrashCount, false, cmp.Or(failureReasonField, "restore-failed")))
		if controllerlessPod {
			if !preempted {
				if !isPostRestoreCrash {
					a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
					a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
					if !isRolloutInterruption {
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
					}
					a.requestRestoreUnlatch(string(pod.UID))
				} else if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
					if !isRolloutInterruption {
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
					}
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName)
					cancelPost()
					if clearErr != nil {
						a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
					}
				}
			}
			return
		}
		if !isRolloutInterruption {
			sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
			_ = restoreBackoffSleepFn(sleepCtx, backoff)
			cancelSleep()
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		a.disownAndDeletePod(postCtx, pod)
		return
	}

	// 2. Snapshot N exhausted maxAttempts: fall back to committed N-1 (previousSnapshotID) if available.
	if !isGangPod(pod) && prevSnapID != "" && prevSnapID != attemptedSnapID && !slices.Contains(incompatSnapIDs, prevSnapID) {
		if verifiedPrevBkt, ok, prevExpired, prevExpReason, prevSlot := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
			if verifiedPrevBkt != "" {
				prevSnapBucket = verifiedPrevBkt
			}
			fbMsg := fmt.Sprintf("Snapshot %s exhausted %d restore attempts (%v); falling back to previous committed snapshot %s after %s backoff",
				attemptedSnapID, attempts, failErr, prevSnapID, backoff)
			if controllerlessPod {
				if !isPostRestoreCrash && !preempted {
					fbMsg = fmt.Sprintf("Snapshot %s exhausted %d restore attempts (%v); falling back in-place on controllerless pod %s to previous committed snapshot %s after %s backoff",
						attemptedSnapID, attempts, failErr, pod.Name, prevSnapID, backoff)
				} else {
					fbMsg = fmt.Sprintf("Snapshot %s exhausted %d restore attempts on controllerless pod %s (%v); targeting previous committed snapshot %s without deleting pod (no controller owner)",
						attemptedSnapID, attempts, pod.Name, failErr, prevSnapID)
				}
			}
			a.log.Info("Falling back from exhausted snapshot N to previous committed snapshot N-1 (both snapshots preserved in GCS)",
				"pod", pod.Name, "exhaustedN", attemptedSnapID, "fallbackPreviousSnapshotID", prevSnapID, "backoff", backoff.String(), "controllerless", controllerlessPod)
			nSlot := makeSlot(attempts, nextInterruptions, nextCrashCount, attempts >= maxGlobalAttempts, cmp.Or(failureReasonField, "restore-attempts-exceeded"))
			preSM := smForFallbackPreSave()
			if preSM != nil {
				var cancelFresh context.CancelFunc
				opCtx, cancelFresh = persistFailureStatePreSave(opCtx, preSM, "Migrating", nSlot)
				defer cancelFresh()
			}
			fbFields := map[string]interface{}{
				"phase":                    "Migrating",
				"failureReason":            failureReasonField,
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  prevSnapID,
				"restoreAttempts":          prevSlot.Attempts,
				"restoreInterruptions":     prevSlot.Interruptions,
				"postRestoreCrashCount":    prevSlot.PostRestoreCrashCount,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"failedRestoreNodes":       toInterfaceSlice(failedNodes),
				"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
				"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
				"hostFaultRestoreNodes":    hostFaultNodesOut,
				"targetAccelerator":        targetAccelField,
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            avoidNode,
				"message":                  fbMsg,
			}
			if nSlot != nil && nSlot.Exhausted && attemptedSnapID == lastSnapID {
				fbFields["exhaustedSnapshotID"] = attemptedSnapID
			}
			sm := a.updateHibernaut(opCtx, pod, fbFields, preempted)
			a.seedFallbackRestoreAttemptBaselineDirect(opCtx, pod, sm, prevSnapID, prevSlot.Attempts)
			if preSM == nil {
				persistFailureState(opCtx, sm, "Migrating", nSlot)
			}
			if controllerlessPod {
				if !preempted {
					if !isPostRestoreCrash {
						a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
						a.requestRestoreUnlatch(string(pod.UID))
					} else if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName)
						cancelPost()
						if clearErr != nil {
							a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
						}
					}
				}
				return
			}
			sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
			_ = restoreBackoffSleepFn(sleepCtx, backoff)
			cancelSleep()
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			a.disownAndDeletePod(postCtx, pod)
			return
		} else if prevExpired {
			recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
		}
	}

	// 3. All available snapshots exhausted: apply FallbackFail or FallbackColdRestart WITHOUT deleting snapshots.
	if getFallbackPolicy(pod) != workload.FallbackColdRestart {
		failMsg := fmt.Sprintf("Restore exhausted %d attempts on snapshot %s (%v); fallbackPolicy=Fail preserving snapshots in %s",
			attempts, attemptedSnapID, failErr, storageLabelForClient(a.gcsClient))
		if !isPostRestoreCrash || controllerlessPod {
			if controllerlessPod {
				a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
			}
			a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
		}
		failFields := map[string]interface{}{
			"phase":                    "Failed",
			"failureReason":            failureReasonField,
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  failedRestoreTarget(),
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          attempts,
			"restoreInterruptions":     nextInterruptions,
			"postRestoreCrashCount":    nextCrashCount,
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
			"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
			"hostFaultRestoreNodes":    hostFaultNodesOut,
			"targetAccelerator":        targetAccelField,
			"lastRestoreFailureTime":   nowRFC,
			"currentNode":              "",
			"targetNode":               "",
			"message":                  failMsg,
		}
		applyClearedPreviousFields(failFields)
		sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
		persistFailureState(opCtx, sm, "Failed", makeSlot(attempts, nextInterruptions, nextCrashCount, attempts >= maxGlobalAttempts, cmp.Or(failureReasonField, "restore-attempts-exhausted")), excludedPrevIDs...)
		if len(expiredPrevRefs) > 0 {
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		}
		return
	}

	coldCount := a.getColdRestartCount(opCtx, pod) + 1
	metricReason := "restore"
	if isPostRestoreCrash {
		metricReason = "post_restore_crash"
	}
	a.clearSnapshotExitCountsForPod(pod)

	if controllerlessPod {
		isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
		if !isEntrypointOnly {
			prepTimeout := restoreContainerPollTimeout
			if prepTimeout <= 0 {
				prepTimeout = 45 * time.Second
			}
			prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
			prepErr := a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
			cancelPrep()
			if prepErr == nil {
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s (%v); fallbackPolicy=ColdRestart started controllerless pod %s in-place from step 0 while retaining snapshots in %s",
					attemptedSnapID, attempts, duration, failErr, pod.Name, storageLabelForClient(a.gcsClient))
				inPlaceFields := map[string]interface{}{
					"phase":                    "Running (ColdRestart)",
					"failureReason":            "",
					"activePod":                pod.Name,
					"activePodUID":             string(pod.UID),
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"failedRestoreNodes":       toInterfaceSlice(failedNodes),
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"hostFaultRestoreNodes":    hostFaultNodesOut,
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"currentNode":              nodeName,
					"targetNode":               "",
					"preemptedNode":            "",
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(inPlaceFields)
				coldSlot := makeSlot(attempts, nextInterruptions, nextCrashCount, attempts >= maxGlobalAttempts, cmp.Or(failureReasonField, "restore-attempts-exhausted"))
				preSM := smForColdRestartPreSave(coldCount, false)
				if preSM != nil {
					var cancelFresh context.CancelFunc
					postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Running (ColdRestart)", coldSlot, excludedPrevIDs...)
					defer cancelFresh()
				}
				sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
				metrics.Default().RecordColdRestart(metricReason)
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				if preSM == nil {
					persistFailureState(postCtx, sm, "Running (ColdRestart)", coldSlot, excludedPrevIDs...)
				}
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				return
			}
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s on controllerless pod %s (%v); cannot cold-restart in place and no controller owner exists to recreate pod (retaining snapshots in %s without deleting pod)",
			attemptedSnapID, attempts, duration, pod.Name, failErr, storageLabelForClient(a.gcsClient))
		if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
			a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
			a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
		}
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"failureReason":            "",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"hostFaultRestoreNodes":    hostFaultNodesOut,
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    failErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  coldMsg,
		}
		applyClearedPreviousFields(coldFields)
		coldSlot := makeSlot(attempts, nextInterruptions, nextCrashCount, attempts >= maxGlobalAttempts, cmp.Or(failureReasonField, "restore-attempts-exhausted"))
		preSM := smForColdRestartPreSave(coldCount, preempted)
		if preSM != nil {
			var cancelFresh context.CancelFunc
			postCtx, cancelFresh = persistFailureStatePreSave(postCtx, preSM, "Migrating (ColdRestart)", coldSlot, excludedPrevIDs...)
			defer cancelFresh()
		}
		sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
		metrics.Default().RecordColdRestart(metricReason)
		events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(postCtx, pod, sm)...)
		if preSM == nil {
			persistFailureState(postCtx, sm, "Migrating (ColdRestart)", coldSlot, excludedPrevIDs...)
		}
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
			if !isPostRestoreCrash {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
				a.requestRestoreUnlatch(string(pod.UID))
			} else if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName); clearErr != nil {
				a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
			}
		}
		return
	}

	coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s (%v); fallbackPolicy=ColdRestart recreating pod from step 0 while retaining snapshots in %s",
		attemptedSnapID, attempts, duration, failErr, storageLabelForClient(a.gcsClient))
	a.log.Info("Triggering ColdRestart pod recreation after exhausting available snapshot retries (snapshots preserved in GCS)",
		"pod", pod.Name,
		"exhaustedSnapshotID", lastSnapID,
		"previousSnapshotID", prevSnapID,
		"coldRestartCount", coldCount,
		"backoff", backoff.String(),
		"reason", failErr.Error(),
	)
	coldFields := map[string]interface{}{
		"phase":                    "Migrating (ColdRestart)",
		"failureReason":            "",
		"activePod":                "",
		"activePodUID":             "",
		"lastSnapshotID":           lastSnapID,
		"snapshotBucket":           lastSnapBucket,
		"previousSnapshotID":       prevSnapID,
		"previousSnapshotBucket":   prevSnapBucket,
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"restoreTargetSnapshotID":  "",
		"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
		"restoreAttempts":          int64(0),
		"restoreInterruptions":     int64(0),
		"postRestoreCrashCount":    int64(0),
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"failedRestoreNodes":       toInterfaceSlice(failedNodes),
		"incompatibleRestoreNodes": []interface{}{},
		"incompatibleAccelerators": []interface{}{},
		"hostFaultRestoreNodes":    hostFaultNodesOut,
		"targetAccelerator":        nil,
		"lastRestoreFailureTime":   nowRFC,
		"coldRestartCount":         coldCount,
		"lastColdRestartReason":    failErr.Error(),
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            avoidNode,
		"message":                  coldMsg,
	}
	applyClearedPreviousFields(coldFields)
	coldSlot := makeSlot(attempts, nextInterruptions, nextCrashCount, attempts >= maxGlobalAttempts, cmp.Or(failureReasonField, "restore-attempts-exhausted"))
	preSM := smForColdRestartPreSave(coldCount, preempted)
	if preSM != nil {
		var cancelFresh context.CancelFunc
		opCtx, cancelFresh = persistFailureStatePreSave(opCtx, preSM, "Migrating (ColdRestart)", coldSlot, excludedPrevIDs...)
		defer cancelFresh()
	}
	sm := a.updateHibernaut(opCtx, pod, coldFields, preempted)
	metrics.Default().RecordColdRestart(metricReason)
	events.Emit(opCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
		a.eventRefsForPod(opCtx, pod, sm)...)
	if preSM == nil {
		persistFailureState(opCtx, sm, "Migrating (ColdRestart)", coldSlot, excludedPrevIDs...)
	}
	a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
	if !isRolloutInterruption {
		sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
		_ = restoreBackoffSleepFn(sleepCtx, backoff)
		cancelSleep()
	}
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelPost()
	a.disownAndDeletePod(postCtx, pod)
	return
}
