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
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestV012Round16Workgroup2AgentGuardsAndTTL(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	origPodsDir := hostKubeletPodsDir
	origAltDir := altHostKubeletPodsDir
	origWriteSentinel := writeControlSentinelFn
	origPollTimeout := restoreContainerPollTimeout
	origPollInterval := restoreContainerPollInterval
	origSleep := restoreBackoffSleepFn
	origClearDelay := clearRestoreDoneRetryDelay
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltDir
		writeControlSentinelFn = origWriteSentinel
		restoreContainerPollTimeout = origPollTimeout
		restoreContainerPollInterval = origPollInterval
		restoreBackoffSleepFn = origSleep
		clearRestoreDoneRetryDelay = origClearDelay
	})

	tmpKubelet := t.TempDir()
	hostKubeletPodsDir = tmpKubelet
	altHostKubeletPodsDir = ""
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	clearRestoreDoneRetryDelay = time.Millisecond
	restoreContainerPollTimeout = 50 * time.Millisecond
	restoreContainerPollInterval = 5 * time.Millisecond

	makeJobPod := func(name, uid, jobName, snapID, fbPolicy string) (*batchv1.Job, *corev1.Pod) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: k8stypes.UID("uid-job-" + jobName)}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": jobName,
				},
				Annotations: map[string]string{
					workload.AnnotationFallbackPolicy: fbPolicy,
					podcontract.CuInterposeAnnotation: "enabled",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: job.UID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-" + name,
				}},
			},
		}
		if snapID != "" {
			pod.Annotations[annRestoreFrom] = snapID
		}
		return job, pod
	}

	makeControllerlessPod := func(name, uid, key, snapID, fbPolicy string, restartPolicy corev1.RestartPolicy) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:    key,
					workload.AnnotationFallbackPolicy: fbPolicy,
					annRestoreFrom:                    snapID,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:      "node-1",
				RestartPolicy: restartPolicy,
				Containers:    []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-" + name,
				}},
			},
		}
	}

	// 2A: handleRestoreAttemptFailure guards on Failed, Running (ColdRestart), and Migrating (ColdRestart).
	t.Run("2A_handleRestoreAttemptFailure_failed_runningCR_and_migratingCR", func(t *testing.T) {
		snap := "abcd-snap-2a"

		// (1) smPhase=="Failed" on controller-owned pod with !isPostRestoreCrash writes RestoreFailedFile.
		jobF, podF := makeJobPod("p2a-fail-0", "uid-p2a-fail-0", "j2a-fail", snap, workload.FallbackColdRestart)
		ctrlDirF := filepath.Join(tmpKubelet, string(podF.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDirF, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDirF, fn), content, 0o644)
		}
		smF := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "j2a-fail", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2a-fail"},
				"status":     map[string]interface{}{"phase": "Failed", "message": "already failed"},
			},
		}
		dynF := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smF)
		var writesF atomic.Int32
		dynF.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			writesF.Add(1)
			return false, nil, nil
		})
		agentF := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", clientset: k8sfake.NewSimpleClientset(jobF, podF), dynClient: dynF, log: logr.Discard()}
		agentF.handleRestoreAttemptFailure(ctx, podF, "", snap, "trainer", "1s", errors.New("restore err"), false, false, true)
		if writesF.Load() != 0 {
			t.Fatalf("expected 0 CR writes on Failed phase, got %d", writesF.Load())
		}
		if _, err := os.Stat(filepath.Join(ctrlDirF, podcontract.RestoreFailedFile)); err != nil {
			t.Fatalf("expected RestoreFailedFile written for controller-owned pod when !isPostRestoreCrash and CR is Failed: %v", err)
		}

		// (2) smPhase=="Running (ColdRestart)" owned by another pod writes RestoreFailedFile (!isPostRestoreCrash) with 0 CR writes.
		jobR, podR := makeJobPod("p2a-run-old", "uid-p2a-run-old", "j2a-run", snap, workload.FallbackColdRestart)
		ctrlDirR := filepath.Join(tmpKubelet, string(podR.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDirR, 0o755)
		smR := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "j2a-run", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2a-run"},
				"status": map[string]interface{}{
					"phase":            "Running (ColdRestart)",
					"activePod":        "p2a-run-new",
					"activePodUID":     "uid-p2a-run-new",
					"coldRestartCount": int64(1),
				},
			},
		}
		dynR := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smR)
		var writesR atomic.Int32
		dynR.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			writesR.Add(1)
			return false, nil, nil
		})
		agentR := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", clientset: k8sfake.NewSimpleClientset(jobR, podR), dynClient: dynR, log: logr.Discard()}
		agentR.handleRestoreAttemptFailure(ctx, podR, "", snap, "trainer", "1s", errors.New("late fail"), false, false, true)
		if writesR.Load() != 0 {
			t.Fatalf("expected 0 CR writes on Running (ColdRestart), got %d", writesR.Load())
		}
		if _, err := os.Stat(filepath.Join(ctrlDirR, podcontract.RestoreFailedFile)); err != nil {
			t.Fatalf("expected RestoreFailedFile written for superseded pod on Running (ColdRestart): %v", err)
		}

		// (2b) smPhase in "Running" / "Resumed" owned by another pod MUST also return early
		// without mutating Hibernaut status (both handleRestoreAttemptFailure and handleRestoredPodContainerExit).
		for _, ownedPhase := range []string{"Running", "Resumed"} {
			jobO, podO := makeJobPod("p2a-owned-old-"+strings.ToLower(ownedPhase), "uid-p2a-owned-"+strings.ToLower(ownedPhase), "j2a-owned-"+strings.ToLower(ownedPhase), snap, workload.FallbackColdRestart)
			ctrlDirO := filepath.Join(tmpKubelet, string(podO.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
			_ = os.MkdirAll(ctrlDirO, 0o755)
			smO := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": jobO.Name, "namespace": "default"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": jobO.Name},
					"status": map[string]interface{}{
						"phase":          ownedPhase,
						"activePod":      "p2a-owned-winner",
						"activePodUID":   "uid-p2a-owned-winner",
						"lastSnapshotID": snap,
					},
				},
			}
			dynO := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smO)
			var writesO atomic.Int32
			dynO.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				writesO.Add(1)
				return false, nil, nil
			})
			agentO := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", clientset: k8sfake.NewSimpleClientset(jobO, podO), dynClient: dynO, log: logr.Discard()}
			agentO.handleRestoreAttemptFailure(ctx, podO, "", snap, "trainer", "1s", errors.New("stale fail"), false, false, true)
			if writesO.Load() != 0 {
				t.Fatalf("phase=%s: expected 0 CR writes for superseded pod in handleRestoreAttemptFailure, got %d", ownedPhase, writesO.Load())
			}
			if _, err := os.Stat(filepath.Join(ctrlDirO, podcontract.RestoreFailedFile)); err != nil {
				t.Fatalf("phase=%s: expected RestoreFailedFile written for superseded pod: %v", ownedPhase, err)
			}
			podOExit := podO.DeepCopy()
			podOExit.Annotations[annRestoreDone] = "true"
			podOExit.Annotations[workload.AnnotationRestoredAt] = time.Now().Add(-5 * time.Second).UTC().Format(time.RFC3339Nano)
			agentO.handleRestoredPodContainerExit(ctx, podOExit, snap, 1, "Error", false)
			if writesO.Load() != 0 {
				t.Fatalf("phase=%s: expected 0 CR writes for superseded pod in handleRestoredPodContainerExit, got %d", ownedPhase, writesO.Load())
			}
		}

		// (3) smPhase=="Migrating (ColdRestart)": never resurrects lastSnapID, never regresses to Migrating,
		// never increments coldRestartCount, disowns+deletes controller-owned pod via fresh postCtx.
		jobM, podM := makeJobPod("p2a-mig-0", "uid-p2a-mig-0", "j2a-mig", snap, workload.FallbackColdRestart)
		smM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "j2a-mig", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2a-mig"},
				"status": map[string]interface{}{
					"phase":            "Migrating (ColdRestart)",
					"lastSnapshotID":   "",
					"coldRestartCount": int64(1),
				},
			},
		}
		dynM := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smM)
		var writesM atomic.Int32
		dynM.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			writesM.Add(1)
			return false, nil, nil
		})
		k8sM := k8sfake.NewSimpleClientset(jobM, podM)
		agentM := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", clientset: k8sM, dynClient: dynM, log: logr.Discard()}
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()
		agentM.handleRestoreAttemptFailure(cancelledCtx, podM, "", snap, "trainer", "1s", errors.New("criu fail"), false, false, true)
		if writesM.Load() != 0 {
			t.Fatalf("expected 0 CR writes on Migrating (ColdRestart), got %d", writesM.Load())
		}
		if _, gErr := k8sM.CoreV1().Pods("default").Get(ctx, podM.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
			t.Fatalf("expected controller-owned pod disowned+deleted via fresh postCtx on Migrating (ColdRestart), got err=%v", gErr)
		}

		// (4) smPhase=="Migrating (ColdRestart)" on controllerless RestartPolicy=OnFailure pod: unlatches (!isPostRestoreCrash)
		// or clears annRestoreDone (isPostRestoreCrash); RestartPolicy=Never writes RestoreFailedFile.
		podCless := makeControllerlessPod("p2a-cless", "uid-p2a-cless", "k-2a-cless", snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		podCless.Annotations[annRestoreDone] = "true"
		tCless, _ := workload.ResolvePodTarget(podCless)
		smCless := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tCless.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tCless.LogicalKey},
				"status":     map[string]interface{}{"phase": "Migrating (ColdRestart)", "coldRestartCount": int64(1)},
			},
		}
		k8sC := k8sfake.NewSimpleClientset(podCless)
		dynC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smCless)
		agentC := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", clientset: k8sC, dynClient: dynC, log: logr.Discard()}
		agentC.handleRestoreAttemptFailure(ctx, podCless.DeepCopy(), "", snap, "trainer", "1s", errors.New("crash"), true, false, true)
		gotCless, _ := k8sC.CoreV1().Pods("default").Get(ctx, podCless.Name, metav1.GetOptions{})
		if gotCless.Annotations[annRestoreDone] != "" {
			t.Fatalf("expected annRestoreDone cleared for controllerless pod in Migrating (ColdRestart), got %q", gotCless.Annotations[annRestoreDone])
		}

		podNever := makeControllerlessPod("p2a-never", "uid-p2a-never", "k-2a-cless", snap, workload.FallbackColdRestart, corev1.RestartPolicyNever)
		ctrlDirNever := filepath.Join(tmpKubelet, string(podNever.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDirNever, 0o755)
		agentC.handleRestoreAttemptFailure(ctx, podNever, "", snap, "trainer", "1s", errors.New("fail"), false, false, true)
		if _, err := os.Stat(filepath.Join(ctrlDirNever, podcontract.RestoreFailedFile)); err != nil {
			t.Fatalf("expected RestoreFailedFile written for RestartPolicy=Never controllerless pod in Migrating (ColdRestart): %v", err)
		}
	})

	// 2B: handlePendingCheckpointFailedFallback fails closed on Failed, aborts on superseded Running/Running(ColdRestart)/Resumed,
	// and avoids double-incrementing coldRestartCount when Pending carries expiredAnn or maxSnapshotAge reason.
	t.Run("2B_handlePendingCheckpointFailedFallback_failed_superseded_and_no_double_count", func(t *testing.T) {
		snap := "abcd-snap-2b"

		// (1) existingPhase == "Failed" fails closed unconditionally (even when pod fallbackPolicy=ColdRestart!).
		jobF, podF := makeJobPod("p2b-fail-0", "uid-p2b-fail-0", "j2b-fail", pendingRestorePrefix+snap, workload.FallbackColdRestart)
		ctrlDirF := filepath.Join(tmpKubelet, string(podF.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDirF, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDirF, fn), content, 0o644)
		}
		smF := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "j2b-fail", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2b-fail"},
				"status":     map[string]interface{}{"phase": "Failed", "message": "already failed terminally"},
			},
		}
		dynF := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smF)
		var writesF atomic.Int32
		dynF.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			writesF.Add(1)
			return false, nil, nil
		})
		mounterF := &fakeTestRestoreMounter{}
		k8sF := k8sfake.NewSimpleClientset(jobF, podF)
		agentF := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8sF, dynClient: dynF, rt: &fakeTestRuntime{pid: 1111}, mounter: mounterF, log: logr.Discard(),
		}
		agentF.handlePendingCheckpointFailedFallback(ctx, podF, snap)
		if writesF.Load() != 0 || mounterF.cuInterposePIDCalled {
			t.Fatalf("expected 0 CR writes and 0 prepareInPlaceColdRestart on Failed CR, got writes=%d mounter=%v", writesF.Load(), mounterF.cuInterposePIDCalled)
		}
		if _, gErr := k8sF.CoreV1().Pods("default").Get(ctx, podF.Name, metav1.GetOptions{}); gErr != nil {
			t.Fatalf("expected Failed CR NOT to disown/delete pod, got err=%v", gErr)
		}
		if !agentF.restoredPods[string(podF.UID)] {
			t.Fatal("expected latchRestored=true on Failed CR")
		}
		if raw, err := os.ReadFile(filepath.Join(ctrlDirF, podcontract.RestoreFailedFile)); err != nil || strings.Contains(string(raw), podcontract.ColdRestartSentinelPrefix) {
			t.Fatalf("expected non-ColdRestart RestoreFailedFile on Failed CR, got err=%v raw=%q", err, string(raw))
		}

		// (2) existingPhase in Running (ColdRestart) / Running / Resumed owned by another pod -> superseded.
		for _, activePhase := range []string{"Running (ColdRestart)", "Running", "Resumed"} {
			jobS, podS := makeJobPod("p2b-sup-old", "uid-p2b-sup-"+strings.Fields(activePhase)[0], "j2b-sup", pendingRestorePrefix+snap, workload.FallbackColdRestart)
			ctrlDirS := filepath.Join(tmpKubelet, string(podS.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
			_ = os.MkdirAll(ctrlDirS, 0o755)
			writeControlSentinelFn = func(_ int, fn string, content []byte) error {
				return os.WriteFile(filepath.Join(ctrlDirS, fn), content, 0o644)
			}
			smS := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": "j2b-sup", "namespace": "default"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2b-sup"},
					"status": map[string]interface{}{
						"phase":        activePhase,
						"activePod":    "p2b-sup-winner",
						"activePodUID": "uid-p2b-sup-winner",
					},
				},
			}
			dynS := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smS)
			var writesS atomic.Int32
			dynS.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				writesS.Add(1)
				return false, nil, nil
			})
			mounterS := &fakeTestRestoreMounter{}
			agentS := &HibernautAgent{
				cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
				clientset: k8sfake.NewSimpleClientset(jobS, podS), dynClient: dynS, rt: &fakeTestRuntime{pid: 2222}, mounter: mounterS, log: logr.Discard(),
			}
			agentS.handlePendingCheckpointFailedFallback(ctx, podS, snap)
			if writesS.Load() != 0 || mounterS.cuInterposePIDCalled {
				t.Fatalf("phase=%s: expected superseded pod to make 0 CR writes and 0 ColdRestart starts, got writes=%d mounter=%v", activePhase, writesS.Load(), mounterS.cuInterposePIDCalled)
			}
			if !agentS.restoredPods[string(podS.UID)] {
				t.Fatalf("phase=%s: expected latchRestored=true on superseded pod", activePhase)
			}
			if _, err := os.Stat(filepath.Join(ctrlDirS, podcontract.RestoreFailedFile)); err != nil {
				t.Fatalf("phase=%s: expected RestoreFailedFile written for superseded pod: %v", activePhase, err)
			}
		}

		// (3) Pending CR with expiredAnn from a prior snapshot and coldCount==1 does NOT double-increment on pending fallback.
		jobP, podP := makeJobPod("p2b-pend-0", "uid-p2b-pend-0", "j2b-pend", pendingRestorePrefix+"abcd-snap-inprog", workload.FallbackColdRestart)
		ctrlDirP := filepath.Join(tmpKubelet, string(podP.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDirP, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDirP, fn), content, 0o644)
		}
		smP := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "j2b-pend",
					"namespace":   "default",
					"annotations": map[string]interface{}{annExpiredSnapshotID: "abcd-snap-prev-exp"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2b-pend"},
				"status": map[string]interface{}{
					"phase":                 "Pending",
					"coldRestartCount":      int64(1),
					"lastColdRestartReason": "Snapshot abcd-snap-prev-exp expired (age 2m0s exceeds maxSnapshotAge 1m0s)",
				},
			},
		}
		dynP := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smP)
		agentP := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8sfake.NewSimpleClientset(jobP, podP), dynClient: dynP,
			rt: &fakeTestRuntime{pid: 3333}, mounter: &fakeTestRestoreMounter{}, log: logr.Discard(),
		}
		agentP.handlePendingCheckpointFailedFallback(ctx, podP, "abcd-snap-inprog")
		gotP, _ := dynP.Resource(hibernautGVR).Namespace("default").Get(ctx, "j2b-pend", metav1.GetOptions{})
		if cc, _, _ := unstructured.NestedInt64(gotP.Object, "status", "coldRestartCount"); cc != 1 {
			t.Fatalf("expected coldRestartCount to remain 1 without double-counting, got %d", cc)
		}
	})

	// 2C: verifyAuthorizedRestoreSnapshot activePod guard before ColdRestart/exhausted/expiredAnn,
	// restorePodOnce controller-owned non-transient prepareInPlaceColdRestart disown+delete,
	// post-slot re-verification, and updateHibernautWithStatus abort before persistWorkloadState.
	t.Run("2C_verifyAuth_activePod_restorePodOnce_coldRestartFail_postSlot_and_statusAbort", func(t *testing.T) {
		snap := "abcd-snap-2c"

		// (1) verifyAuthorizedRestoreSnapshot rejects Running (ColdRestart), Running, Resumed owned by another Pod
		// BEFORE ColdRestart/snapExhausted/expiredAnn branches!
		for _, activePhase := range []string{"Running (ColdRestart)", "Running", "Resumed"} {
			job1, pod1 := makeJobPod("p2c-sup-0", "uid-p2c-sup-0", "j2c-sup", snap, workload.FallbackColdRestart)
			sm1 := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        "j2c-sup",
						"namespace":   "default",
						"annotations": map[string]interface{}{annExpiredSnapshotID: snap},
						"ownerReferences": []interface{}{
							map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "j2c-sup", "uid": string(job1.UID), "controller": true, "blockOwnerDeletion": true},
						},
					},
					"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2c-sup"},
					"status": map[string]interface{}{
						"phase":               activePhase,
						"activePod":           "p2c-winner",
						"activePodUID":        "uid-p2c-winner",
						"lastSnapshotID":      snap,
						"exhaustedSnapshotID": snap,
					},
				},
			}
			agent1 := &HibernautAgent{
				cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
				clientset: k8sfake.NewSimpleClientset(job1, pod1),
				dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm1),
				log:       logr.Discard(),
			}
			err := agent1.verifyAuthorizedRestoreSnapshot(ctx, pod1, snap)
			if !isUnauthorizedRestoreSnapshotError(err) {
				t.Fatalf("phase=%s: expected unauthorizedRestoreSnapshotError for superseded pod before ColdRestart/exhausted/expiredAnn, got %T: %v", activePhase, err, err)
			}
		}

		// (2) restorePodOnce: non-transient prepareInPlaceColdRestart error on controller-owned pod
		// updates status to Migrating (ColdRestart) and disowns+deletes pod instead of looping indefinitely.
		job2, pod2 := makeJobPod("p2c-prepfail-0", "uid-p2c-prepfail-0", "j2c-prepfail", snap, workload.FallbackColdRestart)
		sm2 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "j2c-prepfail",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "j2c-prepfail", "uid": string(job2.UID), "controller": true, "blockOwnerDeletion": true},
					},
				},
				"spec":   map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2c-prepfail"},
				"status": map[string]interface{}{"phase": "Migrating (ColdRestart)", "coldRestartCount": int64(1)},
			},
		}
		k8s2 := k8sfake.NewSimpleClientset(job2, pod2)
		dyn2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm2)
		agent2 := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8s2, dynClient: dyn2,
			rt:      &fakeTestRuntime{pid: 4444},
			mounter: &fakeTestRestoreMounter{cuInterposeErr: errors.New("mount permission denied")},
			log:     logr.Discard(),
		}
		agent2.restorePodOnce(ctx, pod2, snap)
		if !agent2.restoredPods[string(pod2.UID)] {
			t.Fatal("expected controller-owned pod latched after non-transient prepareInPlaceColdRestart failure")
		}
		if _, gErr := k8s2.CoreV1().Pods("default").Get(ctx, pod2.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
			t.Fatalf("expected controller-owned pod disowned+deleted after prepareInPlaceColdRestart failure, got err=%v", gErr)
		}

		// (3) restorePodOnce: re-verifies verifyAuthorizedRestoreSnapshot AFTER waitForRestoreSlot returns,
		// releasing the slot and handling Failed transition without calling updateHibernaut("Restoring").
		job3, pod3 := makeJobPod("p2c-slot-0", "uid-p2c-slot-0", "j2c-slot", snap, workload.FallbackColdRestart)
		ctrlDir3 := filepath.Join(tmpKubelet, string(pod3.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir3, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDir3, fn), content, 0o644)
		}
		sm3 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "j2c-slot",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "j2c-slot", "uid": string(job3.UID), "controller": true, "blockOwnerDeletion": true},
					},
				},
				"spec":   map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2c-slot"},
				"status": map[string]interface{}{"phase": "Migrating", "lastSnapshotID": snap},
			},
		}
		dyn3 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm3)
		var slotReleased atomic.Int32
		var restoringUpdates atomic.Int32
		dyn3.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				restoringUpdates.Add(1)
			}
			return false, nil, nil
		})
		proxySrv3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var raw map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&raw)
			switch raw["action"] {
			case workload.ActionAcquireRestoreSlot:
				// While waiting in slot queue, CR transitions to terminal Failed!
				cur, _ := dyn3.Tracker().Get(hibernautGVR, "default", "j2c-slot")
				upd := cur.(*unstructured.Unstructured).DeepCopy()
				_ = unstructured.SetNestedField(upd.Object, "Failed", "status", "phase")
				_ = unstructured.SetNestedField(upd.Object, "expired while queued", "status", "message")
				_ = dyn3.Tracker().Update(hibernautGVR, upd, "default")
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             true,
				})
			case workload.ActionReleaseRestoreSlot:
				slotReleased.Add(1)
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             true,
				})
			default:
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}
		}))
		defer proxySrv3.Close()
		tokFile3 := filepath.Join(t.TempDir(), "sa-tok")
		_ = os.WriteFile(tokFile3, []byte("jwt"), 0o600)
		agent3 := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8sfake.NewSimpleClientset(job3, pod3), dynClient: dyn3,
			rt:                         &fakeTestRuntime{pid: 5555},
			controllerServiceURL:       proxySrv3.URL,
			customControllerHTTPClient: proxySrv3.Client(),
			saTokenPath:                tokFile3,
			activeSlotLeases:           make(map[string]*agentRestoreSlotLease),
			log:                        logr.Discard(),
		}
		agent3.restorePodOnce(ctx, pod3, snap)
		if slotReleased.Load() != 1 {
			t.Fatalf("expected post-slot auth failure to release slot once, got %d", slotReleased.Load())
		}
		if restoringUpdates.Load() != 0 {
			t.Fatalf("expected 0 Restoring status updates when post-slot verify failed, got %d", restoringUpdates.Load())
		}
		if _, err := os.Stat(filepath.Join(ctrlDir3, podcontract.RestoreFailedFile)); err != nil {
			t.Fatalf("expected RestoreFailedFile written after post-slot Failed detection: %v", err)
		}

		// (4) restorePodOnce: updateHibernautWithStatus rejected (403 Forbidden) at Restoring start aborts
		// BEFORE persistWorkloadState (0 state.json writes to storage!).
		job4, pod4 := makeJobPod("p2c-upd403-0", "uid-p2c-upd403-0", "j2c-upd403", snap, workload.FallbackColdRestart)
		ctrlDir4 := filepath.Join(tmpKubelet, string(pod4.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir4, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDir4, fn), content, 0o644)
		}
		sm4 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "j2c-upd403",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "j2c-upd403", "uid": string(job4.UID), "controller": true, "blockOwnerDeletion": true},
					},
				},
				"spec":   map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2c-upd403"},
				"status": map[string]interface{}{"phase": "Migrating", "lastSnapshotID": snap, "currentNode": "node-1"},
			},
		}
		dyn4 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm4)
		dyn4.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "j2c-upd403", errors.New("VAP fenced"))
			}
			return false, nil, nil
		})
		var gcsWrites atomic.Int32
		gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				gcsWrites.Add(1)
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer gcsSrv.Close()
		gcsCli := gcsstore.NewClient("bkt-2c", "hibernaut")
		gcsCli.BaseURL = gcsSrv.URL
		gcsCli.RequireSignedManifests = false
		agent4 := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8sfake.NewSimpleClientset(job4, pod4), dynClient: dyn4,
			rt: &fakeTestRuntime{pid: 6666}, gcsClient: gcsCli, log: logr.Discard(),
		}
		agent4.restorePodOnce(ctx, pod4, snap)
		if gcsWrites.Load() != 0 {
			t.Fatalf("expected 0 GCS WorkloadState writes after rejected Restoring UpdateStatus, got %d", gcsWrites.Load())
		}
		if _, err := os.Stat(filepath.Join(ctrlDir4, podcontract.RestoreFailedFile)); err != nil {
			t.Fatalf("expected RestoreFailedFile written on 403 Forbidden Restoring start: %v", err)
		}
	})

	// 2D: pendingClearRestoreDone keyed by Pod uid survives kubelet container restart (cid-1 -> cid-2)
	// and retries clearPodRestoreDoneForRetry without double-incrementing snapshotExitCounts / restoreAttempts / postRestoreCrashCount.
	t.Run("2D_pendingClearRestoreDone_keyed_by_podUID_across_container_restart", func(t *testing.T) {
		snap := "abcd-snap-2d"
		pod1 := makeControllerlessPod("p2d-cless", "uid-p2d-cless", "k-2d-cless", snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		pod1.Annotations[annRestoreDone] = "true"
		pod1.Annotations[workload.AnnotationRestoredAt] = time.Now().Add(-5 * time.Second).UTC().Format(time.RFC3339Nano)
		pod1.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			RestartCount: 1,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, ContainerID: "containerd://cid-1"},
			},
		}}
		t2d, _ := workload.ResolvePodTarget(pod1)
		sm2d := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": t2d.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": t2d.LogicalKey},
				"status": map[string]interface{}{
					"phase":                 "Resumed",
					"lastSnapshotID":        snap,
					"restoreAttempts":       int64(0),
					"postRestoreCrashCount": int64(0),
				},
			},
		}
		k8s := k8sfake.NewSimpleClientset(pod1)
		var failPatch atomic.Bool
		failPatch.Store(true)
		k8s.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failPatch.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("transient apiserver blip"))
			}
			return false, nil, nil
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm2d)
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8s, dynClient: dyn, log: logr.Discard(),
		}

		// Exit #1 on cid-1: increments attempts/crashCount to 1, clearPodRestoreDoneForRetry fails transiently,
		// setting pendingClearRestoreDone[uid] = true.
		agent.handleRestoredPodContainerExit(ctx, pod1.DeepCopy(), snap, 1, "Error", false)
		if !agent.isPendingClearRestoreDone(string(pod1.UID)) {
			t.Fatal("expected pendingClearRestoreDone keyed by pod UID after transient clearPodRestoreDoneForRetry failure")
		}
		smAfter1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, t2d.HibernautName, metav1.GetOptions{})
		att1, _, _ := unstructured.NestedInt64(smAfter1.Object, "status", "restoreAttempts")
		crash1, _, _ := unstructured.NestedInt64(smAfter1.Object, "status", "postRestoreCrashCount")
		if att1 != 1 || crash1 != 1 {
			t.Fatalf("expected restoreAttempts=1 postRestoreCrashCount=1 after exit #1, got att=%d crash=%d", att1, crash1)
		}

		// Kubelet restarts container -> cid-2 (so restoredPodExitKey changes from uid|cid-1 to uid|cid-2!),
		// and apiserver recovers. Next exit tick MUST hit pendingClearRestoreDone[uid] and clear annRestoreDone
		// WITHOUT double-incrementing snapshotExitCounts / restoreAttempts / postRestoreCrashCount!
		failPatch.Store(false)
		pod2 := pod1.DeepCopy()
		pod2.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			RestartCount: 2,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, ContainerID: "containerd://cid-2"},
			},
		}}
		if restoredPodExitKey(pod1) == restoredPodExitKey(pod2) {
			t.Fatalf("test setup error: expected distinct exitKeys across cid-1 -> cid-2, both got %q", restoredPodExitKey(pod1))
		}
		agent.handleRestoredPodContainerExit(ctx, pod2, snap, 1, "Error", false)

		if agent.isPendingClearRestoreDone(string(pod1.UID)) {
			t.Fatal("expected pendingClearRestoreDone cleared after successful retry")
		}
		gotPod, _ := k8s.CoreV1().Pods("default").Get(ctx, pod1.Name, metav1.GetOptions{})
		if gotPod.Annotations[annRestoreDone] != "" {
			t.Fatalf("expected annRestoreDone cleared on retry, got %q", gotPod.Annotations[annRestoreDone])
		}
		smAfter2, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, t2d.HibernautName, metav1.GetOptions{})
		att2, _, _ := unstructured.NestedInt64(smAfter2.Object, "status", "restoreAttempts")
		crash2, _, _ := unstructured.NestedInt64(smAfter2.Object, "status", "postRestoreCrashCount")
		if att2 != 1 || crash2 != 1 {
			t.Fatalf("retry across cid-1 -> cid-2 double-counted restoreAttempts=%d postRestoreCrashCount=%d", att2, crash2)
		}
		if cnt := agent.snapshotExitCounts[snapshotExitCounterPrefix(pod1)+snap]; cnt != 1 {
			t.Fatalf("retry across cid-1 -> cid-2 double-counted snapshotExitCounts=%d", cnt)
		}
	})

	// 2E: ensureRunningStatus outer conjunction prevents an old annRestoreFrom pod from flipping
	// Migrating (ColdRestart) to Running (ColdRestart), while a fresh cold-start pod transitions cleanly.
	t.Run("2E_ensureRunningStatus_blocks_restoreFrom_pod_on_MigratingColdRestart", func(t *testing.T) {
		jobOld, podOld := makeJobPod("p2e-old", "uid-p2e-old", "j2e-job", "abcd-snap-old", workload.FallbackColdRestart)
		_, podFresh := makeJobPod("p2e-fresh", "uid-p2e-fresh", "j2e-job", "", workload.FallbackColdRestart)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "j2e-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "j2e-job"},
				"status": map[string]interface{}{
					"phase":       "Migrating (ColdRestart)",
					"activePod":   "",
					"currentNode": "",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1",
			clientset: k8sfake.NewSimpleClientset(jobOld, podOld, podFresh), dynClient: dyn, log: logr.Discard(),
		}

		agent.ensureRunningStatus(ctx, podOld)
		gotAfterOld, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "j2e-job", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotAfterOld.Object, "status", "phase"); ph != "Migrating (ColdRestart)" {
			t.Fatalf("old annRestoreFrom pod flipped Migrating (ColdRestart) to %q", ph)
		}

		agent.ensureRunningStatus(ctx, podFresh)
		gotAfterFresh, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "j2e-job", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotAfterFresh.Object, "status", "phase"); ph != "Running (ColdRestart)" {
			t.Fatalf("expected fresh pod without annRestoreFrom to transition to Running (ColdRestart), got %q", ph)
		}
	})

	// 3C (agent): isAgentWithinFailedSnapshotTTL guards against NaN, +/-Inf, and int64 overflow (1e15).
	t.Run("3C_isAgentWithinFailedSnapshotTTL_overflow_and_nonfinite_guards", func(t *testing.T) {
		now := time.Date(2026, 11, 27, 20, 0, 0, 0, time.UTC)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"status": map[string]interface{}{
					"lastRestoreFailureTime": now.Add(-1 * time.Hour).Format(time.RFC3339),
				},
			},
		}
		// Non-finite or overflowing values MUST NOT overflow to negative (disabling protection);
		// they must fall back to default 24h TTL so a 1h-old failure remains protected.
		for _, bad := range []string{"+Inf", "-Inf", "Inf", "NaN", "1e15", "1e309", "1e400", "2562047.7880152157", "2562048", "-1", "bogus"} {
			t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", bad)
			if !isAgentWithinFailedSnapshotTTL(sm, now) {
				t.Fatalf("raw=%q: expected fallback 24h TTL to protect 1h-old failure (no int64 overflow)", bad)
			}
		}
		for _, zero := range []string{"0", "0s"} {
			t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", zero)
			if isAgentWithinFailedSnapshotTTL(sm, now) {
				t.Fatalf("raw=%q: expected TTL=0 to disable failed-snapshot protection", zero)
			}
		}
	})
}
