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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/opencontainers/runtime-spec/specs-go"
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

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

type deadlineObservingRuntime struct {
	fakeTestRuntime
	mu              sync.Mutex
	observedRemains []time.Duration
	failUntilCalls  int
	calls           int
}

func (r *deadlineObservingRuntime) ResolveContainerIDByPod(ctx context.Context, ns, podName, containerName string) (string, error) {
	r.mu.Lock()
	if dl, ok := ctx.Deadline(); ok {
		r.observedRemains = append(r.observedRemains, time.Until(dl))
	}
	r.calls++
	fail := r.calls <= r.failUntilCalls
	r.mu.Unlock()
	if fail {
		return "", errors.New("container still restarting")
	}
	return r.fakeTestRuntime.ResolveContainerIDByPod(ctx, ns, podName, containerName)
}

func (r *deadlineObservingRuntime) ResolveContainer(ctx context.Context, cid string) (int, *specs.Spec, error) {
	r.mu.Lock()
	if dl, ok := ctx.Deadline(); ok {
		r.observedRemains = append(r.observedRemains, time.Until(dl))
	}
	r.mu.Unlock()
	return r.fakeTestRuntime.ResolveContainer(ctx, cid)
}

func TestRC15WorkgroupCControllerlessContextGuardsRecoveryAndLatch(t *testing.T) {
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
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	// C1: prepareControllerlessInPlaceColdRestart receives child context >= restoreContainerPollTimeout + 5s (50s default),
	// and post-fallback writes (updateHibernaut, clearPodRestoreDoneForRetry) receive fresh 30s postCtx (not expired).
	t.Run("C1_prepareControllerless_budget_and_fresh_postCtx", func(t *testing.T) {
		snap := "abcd-snap-c1"
		pod := makeControllerlessPod("c1-pod", "uid-c1-pod", "k-c1", snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		pod.Annotations[annRestoreDone] = "true"
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			RestartCount: 1,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, ContainerID: "containerd://ctr-c1-1"},
			},
		}}
		target, _ := workload.ResolvePodTarget(pod)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  snap,
					"restoreAttempts": int64(2),
				},
			},
		}

		// Sub-case A: verify default 45s pollTimeout produces prepCtx >= 48s (> old 30s opCtx!).
		restoreContainerPollTimeout = 45 * time.Second
		restoreContainerPollInterval = 5 * time.Millisecond
		obsRT := &deadlineObservingRuntime{
			fakeTestRuntime: fakeTestRuntime{pid: 7777, nextCID: "containerd://ctr-c1-2"},
			failUntilCalls:  1,
		}
		ctrlDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDir, fn), content, 0o644)
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm.DeepCopy())
		k8s := k8sfake.NewSimpleClientset(pod.DeepCopy())
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8s,
			dynClient: dyn,
			rt:        obsRT,
			mounter:   &fakeTestRestoreMounter{},
			log:       logr.Discard(),
		}
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap, "trainer", "1s", errors.New("criu fail"), true, false, true)
		obsRT.mu.Lock()
		remains := append([]time.Duration(nil), obsRT.observedRemains...)
		obsRT.mu.Unlock()
		if len(remains) == 0 || remains[0] < 47*time.Second {
			t.Fatalf("expected prepareControllerlessInPlaceColdRestart context >= 47s (45s+5s), got %v", remains)
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); ph != "Running (ColdRestart)" {
			t.Fatalf("expected Running (ColdRestart), got %q", ph)
		}

		// Sub-case B: even if prepareControllerlessInPlaceColdRestart times out, post-fallback updateHibernaut
		// and clearPodRestoreDoneForRetry run with a fresh non-expired postCtx and succeed!
		restoreContainerPollTimeout = 20 * time.Millisecond
		restoreContainerPollInterval = 5 * time.Millisecond
		dynTO := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm.DeepCopy())
		k8sTO := k8sfake.NewSimpleClientset(pod.DeepCopy())
		agentTO := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sTO,
			dynClient: dynTO,
			rt:        &fakeTestRuntime{pid: 0, nextCID: ""},
			log:       logr.Discard(),
		}
		// Pass an already-cancelled caller ctx to prove WithoutCancel fresh postCtx works cleanly.
		cancelledCtx, cancelNow := context.WithCancel(ctx)
		cancelNow()
		agentTO.handleRestoreAttemptFailure(cancelledCtx, pod.DeepCopy(), "", snap, "trainer", "1s", errors.New("criu fail"), true, false, true)
		gotTO, _ := dynTO.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotTO.Object, "status", "phase"); ph != "Migrating (ColdRestart)" {
			t.Fatalf("expected Migrating (ColdRestart) persisted via fresh postCtx, got %q", ph)
		}
		gotPodTO, _ := k8sTO.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
		if gotPodTO.Annotations[annRestoreDone] != "" {
			t.Fatalf("expected annRestoreDone cleared via fresh postCtx, got %q", gotPodTO.Annotations[annRestoreDone])
		}

		// Sub-case C: preemption interruption backoff path delivers a fresh non-expired postCtx to
		// disownAndDeletePod even when caller ctx is already canceled!
		jobPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "c1-preempt-job-0",
				Namespace: "default",
				UID:       "uid-c1-preempt-job-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "c1-preempt-job"},
				Annotations: map[string]string{
					annRestoreFrom: snap,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "c1-preempt-job", UID: "uid-c1-preempt-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smPreempt := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "c1-preempt-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "c1-preempt-job"},
				"status": map[string]interface{}{
					"phase":                "Restoring",
					"lastSnapshotID":       snap,
					"restoreInterruptions": int64(1),
				},
			},
		}
		var sawSleepCtxAlive atomic.Bool
		origSleepInC1 := restoreBackoffSleepFn
		restoreBackoffSleepFn = func(sCtx context.Context, _ time.Duration) error {
			if sCtx.Err() == nil {
				sawSleepCtxAlive.Store(true)
			}
			return nil
		}
		defer func() { restoreBackoffSleepFn = origSleepInC1 }()
		dynPre := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smPreempt)
		k8sPre := k8sfake.NewSimpleClientset(jobPod)
		agentPre := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sPre,
			dynClient: dynPre,
			log:       logr.Discard(),
		}
		agentPre.handleRestoreAttemptFailure(cancelledCtx, jobPod.DeepCopy(), "", snap, "trainer", "1s", errors.New("preempted"), false, true, false)
		if !sawSleepCtxAlive.Load() {
			t.Fatal("expected preemption interruption backoff sleep to receive live context")
		}
		if _, gErr := k8sPre.CoreV1().Pods("default").Get(ctx, jobPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
			t.Fatalf("expected preemption interruption path to disown+delete pod via fresh postCtx, got err=%v", gErr)
		}
	})

	// C2: Terminal phase guards in handleRestoredPodContainerExit & handleRestoreAttemptFailure,
	// Migrating (ColdRestart) retry without incrementing coldRestartCount, no double-increment on rollback,
	// and snap-N-1 exhaustion preventing verifyAuthorizedRestoreSnapshot infinite loop.
	t.Run("C2_terminal_and_coldrestart_exit_guards_no_double_count_and_n_minus_1_exhaustion", func(t *testing.T) {
		snapN := "abcd-snap-c2-n"
		snapPrev := "ef01-snap-c2-prev"

		// (1) handleRestoredPodContainerExit on Failed, Completed, Running (ColdRestart): 0 status/Pod mutations;
		// for Failed on controllerless pod, unlinks .restore-complete and writes .restore-failed.
		for _, termPhase := range []string{"Failed", "Completed", "Running (ColdRestart)"} {
			pod := makeControllerlessPod("c2-term-"+strings.ToLower(strings.Fields(termPhase)[0]), "uid-c2-term-"+termPhase, "k-c2-"+termPhase, snapN, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
			pod.Annotations[annRestoreDone] = "true"
			target, _ := workload.ResolvePodTarget(pod)
			ctrlDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
			_ = os.MkdirAll(ctrlDir, 0o755)
			_ = os.WriteFile(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile), []byte("PID=1\n"), 0o644)

			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
					"status": map[string]interface{}{
						"phase":          termPhase,
						"lastSnapshotID": snapN,
						"message":        "terminal reason",
					},
				},
			}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
			var statusWrites atomic.Int32
			dyn.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				statusWrites.Add(1)
				return false, nil, nil
			})
			k8s := k8sfake.NewSimpleClientset(pod)
			var podPatches atomic.Int32
			k8s.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				podPatches.Add(1)
				return false, nil, nil
			})
			agent := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: "node-1"},
				nodeName:  "node-1",
				clientset: k8s,
				dynClient: dyn,
				log:       logr.Discard(),
			}
			agent.handleRestoredPodContainerExit(ctx, pod.DeepCopy(), snapN, 1, "Error", false)
			if statusWrites.Load() != 0 || podPatches.Load() != 0 {
				t.Fatalf("phase=%s: expected 0 status writes and 0 pod patches, got status=%d patch=%d", termPhase, statusWrites.Load(), podPatches.Load())
			}
			if termPhase == "Failed" {
				if _, err := os.Stat(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)); !os.IsNotExist(err) {
					t.Fatalf("Failed phase: expected .restore-complete unlinked, err=%v", err)
				}
				if _, err := os.Stat(filepath.Join(ctrlDir, podcontract.RestoreFailedFile)); err != nil {
					t.Fatalf("Failed phase: expected .restore-failed written, err=%v", err)
				}
			}
		}

		// (2) handleRestoredPodContainerExit on Migrating (ColdRestart) for non-ENTRYPOINT RestartPolicy=OnFailure
		// controllerless pod: ONLY invokes clearPodRestoreDoneForRetry without touching status or coldRestartCount!
		podCR := makeControllerlessPod("c2-cr-retry", "uid-c2-cr-retry", "k-c2-cr-retry", snapN, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		podCR.Annotations[annRestoreDone] = "true"
		tCR, _ := workload.ResolvePodTarget(podCR)
		smCR := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tCR.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tCR.LogicalKey},
				"status": map[string]interface{}{
					"phase":            "Migrating (ColdRestart)",
					"coldRestartCount": int64(1),
					"lastSnapshotID":   snapN,
				},
			},
		}
		dynCR := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smCR)
		var crStatusWrites atomic.Int32
		dynCR.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			crStatusWrites.Add(1)
			return false, nil, nil
		})
		k8sCR := k8sfake.NewSimpleClientset(podCR)
		var failPatch atomic.Bool
		failPatch.Store(true)
		k8sCR.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failPatch.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("transient 500"))
			}
			return false, nil, nil
		})
		agentCR := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sCR,
			dynClient: dynCR,
			log:       logr.Discard(),
		}
		// Failing retry leaves exit unlatched with 0 status updates.
		agentCR.handleRestoredPodContainerExit(ctx, podCR.DeepCopy(), snapN, 1, "Error", false)
		if crStatusWrites.Load() != 0 {
			t.Fatalf("expected 0 status updates on Migrating (ColdRestart) retry, got %d", crStatusWrites.Load())
		}
		if agentCR.exitedRestoredPods[restoredPodExitKey(podCR)] {
			t.Fatal("expected exitedRestoredPods rolled back when clearPodRestoreDoneForRetry failed")
		}
		// Subsequent retry succeeds, clears annRestoreDone, still 0 status updates (coldRestartCount stays 1).
		failPatch.Store(false)
		agentCR.handleRestoredPodContainerExit(ctx, podCR.DeepCopy(), snapN, 1, "Error", false)
		if crStatusWrites.Load() != 0 {
			t.Fatalf("expected 0 status updates on Migrating (ColdRestart) retry success, got %d", crStatusWrites.Load())
		}
		patchedCR, _ := k8sCR.CoreV1().Pods("default").Get(ctx, podCR.Name, metav1.GetOptions{})
		if patchedCR.Annotations[annRestoreDone] != "" {
			t.Fatalf("expected annRestoreDone cleared on retry, got %q", patchedCR.Annotations[annRestoreDone])
		}

		// (3) Failing clearPodRestoreDoneForRetry on Migrating retry (<60s crash) MUST NOT double-increment
		// restoreAttempts or snapshotExitCounts on subsequent retry ticks!
		podMigRetry := makeControllerlessPod("c2-mig-retry", "uid-c2-mig-retry", "k-c2-mig-retry", snapN, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		podMigRetry.Annotations[annRestoreDone] = "true"
		podMigRetry.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-5 * time.Second).Format(time.RFC3339Nano)
		tMig, _ := workload.ResolvePodTarget(podMigRetry)
		smMig := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tMig.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tMig.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Resumed",
					"lastSnapshotID":  snapN,
					"restoreAttempts": int64(0),
				},
			},
		}
		dynMig := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smMig)
		k8sMig := k8sfake.NewSimpleClientset(podMigRetry)
		var failMigPatch atomic.Bool
		failMigPatch.Store(true)
		k8sMig.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failMigPatch.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("transient 500"))
			}
			return false, nil, nil
		})
		agentMig := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sMig,
			dynClient: dynMig,
			log:       logr.Discard(),
		}
		// Tick 1: records attempt 1/2, fails clearPodRestoreDoneForRetry.
		agentMig.handleRestoredPodContainerExit(ctx, podMigRetry.DeepCopy(), snapN, 1, "Error", false)
		// Tick 2 (still failing) and Tick 3 (succeeds): restoreAttempts MUST remain 1 (never double-incremented to 2!).
		agentMig.handleRestoredPodContainerExit(ctx, podMigRetry.DeepCopy(), snapN, 1, "Error", false)
		failMigPatch.Store(false)
		agentMig.handleRestoredPodContainerExit(ctx, podMigRetry.DeepCopy(), snapN, 1, "Error", false)
		gotMig, _ := dynMig.Resource(hibernautGVR).Namespace("default").Get(ctx, tMig.HibernautName, metav1.GetOptions{})
		if att, _, _ := unstructured.NestedInt64(gotMig.Object, "status", "restoreAttempts"); att != 1 {
			t.Fatalf("expected restoreAttempts=1 (no double-increment across clearPodRestoreDoneForRetry retries), got %d", att)
		}
		if cnt := agentMig.snapshotExitCounts[snapshotExitCounterPrefix(podMigRetry)+snapN]; cnt != 1 {
			t.Fatalf("expected snapshotExitCounts=1 (no double-increment), got %d", cnt)
		}

		// (4) handleRestoreAttemptFailure on already-Failed CR MUST NOT mutate status!
		smAlreadyFailed := smMig.DeepCopy()
		_ = unstructured.SetNestedField(smAlreadyFailed.Object, "Failed", "status", "phase")
		_ = unstructured.SetNestedField(smAlreadyFailed.Object, "original fail message", "status", "message")
		dynAF := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smAlreadyFailed)
		var afWrites atomic.Int32
		dynAF.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			afWrites.Add(1)
			return false, nil, nil
		})
		agentAF := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, nodeName: "node-1", dynClient: dynAF, log: logr.Discard()}
		agentAF.handleRestoreAttemptFailure(ctx, podMigRetry.DeepCopy(), "", snapN, "trainer", "1s", errors.New("late fail"), false, false, true)
		if afWrites.Load() != 0 {
			t.Fatalf("expected 0 writes in handleRestoreAttemptFailure on already-Failed CR, got %d", afWrites.Load())
		}

		// (5) Exhausting snap-N-1 (attemptedSnapID == prevSnapID != lastSnapID) clears restoreTargetSnapshotID
		// and records exhaustion so verifyAuthorizedRestoreSnapshot NEVER infinite-loops re-restoring snap-N-1!
		podPrev := makeControllerlessPod("c2-prev-exh", "uid-c2-prev-exh", "k-c2-prev-exh", snapPrev, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		tPrev, _ := workload.ResolvePodTarget(podPrev)
		smPrev := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tPrev.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tPrev.LogicalKey},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"previousSnapshotID":      snapPrev,
					"restoreTargetSnapshotID": "",
					"exhaustedSnapshotID":     snapN,
				},
			},
		}
		dynPrev := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smPrev)
		agentPrev := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(podPrev),
			dynClient: dynPrev,
			log:       logr.Discard(),
		}
		authErr := agentPrev.verifyAuthorizedRestoreSnapshot(ctx, podPrev, snapPrev)
		if !isExpiredRestoreSnapshotError(authErr) {
			t.Fatalf("expected verifyAuthorizedRestoreSnapshot to reject exhausted snap-N-1 (%s) with expiredRestoreSnapshotError (preventing infinite loop), got %T: %v", snapPrev, authErr, authErr)
		}

		// (6) Non-controllerless Job Pod with stale annRestoreFrom: snap-N-1 MUST ALSO be rejected
		// on exhausted snap-N-1 (both with lastSnapshotID == snapN and with lastSnapshotID == "")
		// and on terminal Completed/Failed CRs, and exiting while Migrating (ColdRestart) MUST NOT
		// double-increment coldRestartCount!
		jobObj := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "c2-job-exh", Namespace: "default", UID: "uid-job-c2-exh"}}
		jobPodPrev := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "c2-job-exh-0",
				Namespace: "default",
				UID:       "uid-job-pod-c2-exh",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "c2-job-exh"},
				Annotations: map[string]string{
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
					annRestoreFrom:                    snapPrev,
					annRestoreDone:                    "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "c2-job-exh", UID: "uid-job-c2-exh",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		smJobPrev := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "c2-job-exh",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "c2-job-exh", "uid": "uid-job-c2-exh", "controller": true, "blockOwnerDeletion": true},
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "c2-job-exh"},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"previousSnapshotID":      snapPrev,
					"restoreTargetSnapshotID": "",
					"exhaustedSnapshotID":     snapN,
				},
			},
		}
		dynJobPrev := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smJobPrev)
		agentJobPrev := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(jobObj, jobPodPrev),
			dynClient: dynJobPrev,
			log:       logr.Discard(),
		}
		if err := agentJobPrev.verifyAuthorizedRestoreSnapshot(ctx, jobPodPrev, snapPrev); !isExpiredRestoreSnapshotError(err) {
			t.Fatalf("expected non-controllerless Job pod with exhausted snap-N-1 rejected with expiredRestoreSnapshotError, got %T: %v", err, err)
		}
		// Also when lastSnapshotID was cleared ("") leaving only exhaustedSnapshotID + previousSnapshotID!
		smJobNoLast, _ := dynJobPrev.Resource(hibernautGVR).Namespace("default").Get(ctx, "c2-job-exh", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smJobNoLast.Object, "", "status", "lastSnapshotID")
		_, _ = dynJobPrev.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smJobNoLast, metav1.UpdateOptions{})
		if err := agentJobPrev.verifyAuthorizedRestoreSnapshot(ctx, jobPodPrev, snapPrev); !isExpiredRestoreSnapshotError(err) {
			t.Fatalf("expected exhausted snap-N-1 with empty lastSnapshotID rejected with expiredRestoreSnapshotError, got %T: %v", err, err)
		}
		// Terminal Completed / Failed CRs MUST reject non-controllerless Job pods with unauthorizedRestoreSnapshotError!
		for _, termPhase := range []string{"Completed", "Failed"} {
			smTermJob, _ := dynJobPrev.Resource(hibernautGVR).Namespace("default").Get(ctx, "c2-job-exh", metav1.GetOptions{})
			_ = unstructured.SetNestedField(smTermJob.Object, termPhase, "status", "phase")
			_ = unstructured.SetNestedField(smTermJob.Object, "", "status", "exhaustedSnapshotID")
			_, _ = dynJobPrev.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smTermJob, metav1.UpdateOptions{})
			if err := agentJobPrev.verifyAuthorizedRestoreSnapshot(ctx, jobPodPrev, snapPrev); !isUnauthorizedRestoreSnapshotError(err) {
				t.Fatalf("expected non-controllerless Job pod on phase=%s rejected with unauthorizedRestoreSnapshotError, got %T: %v", termPhase, err, err)
			}
		}
		// Non-controllerless Job pod exiting while CR is already in Migrating (ColdRestart) disowns+deletes
		// with 0 status updates (never double-incrementing coldRestartCount).
		smJobCR, _ := dynJobPrev.Resource(hibernautGVR).Namespace("default").Get(ctx, "c2-job-exh", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smJobCR.Object, "Migrating (ColdRestart)", "status", "phase")
		_ = unstructured.SetNestedField(smJobCR.Object, int64(1), "status", "coldRestartCount")
		_, _ = dynJobPrev.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smJobCR, metav1.UpdateOptions{})
		var jobCRStatusWrites atomic.Int32
		dynJobPrev.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			jobCRStatusWrites.Add(1)
			return false, nil, nil
		})
		agentJobPrev.handleRestoredPodContainerExit(ctx, jobPodPrev.DeepCopy(), snapPrev, 1, "Error", false)
		if jobCRStatusWrites.Load() != 0 {
			t.Fatalf("expected 0 status writes when non-controllerless Job pod exits in Migrating (ColdRestart), got %d", jobCRStatusWrites.Load())
		}
		if _, gErr := agentJobPrev.clientset.CoreV1().Pods("default").Get(ctx, jobPodPrev.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
			t.Fatalf("expected non-controllerless Job pod disowned+deleted in Migrating (ColdRestart), got err=%v", gErr)
		}
	})

	// C3: reconcileNode post-restart recovery on healthy RestartCount > 0 Pod lacking annRestoreDone
	// and AnnotationRestoredContainer records live container identity before maybeRetryMarkPodRestoreDone
	// and defers exit check on that tick so the healthy Pod is NEVER falsely killed!
	t.Run("C3_reconcileNode_post_restart_healthy_restartCount_gt_0_no_false_kill", func(t *testing.T) {
		snap := "abcd-snap-c3"
		pod := makeControllerlessPod("c3-healthy-rc1", "uid-c3-rc1", "k-c3-rc1", snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		// Deliberately NO annRestoreDone, NO AnnotationRestoredAt, NO AnnotationRestoredContainer!
		pod.Status = corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "trainer",
				ContainerID:  "containerd://ctr-c3-2",
				RestartCount: 1,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()},
				},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:    137,
						Reason:      "OOMKilled",
						ContainerID: "containerd://ctr-c3-1",
						FinishedAt:  metav1.NewTime(time.Now().Add(-2 * time.Second)),
					},
				},
			}},
		}
		ctrlDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir, 0o755)
		_ = os.WriteFile(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile), []byte("PID=4321\n"), 0o644)

		tC3, _ := workload.ResolvePodTarget(pod)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tC3.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tC3.LogicalKey},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      pod.Name,
					"activePodUID":   string(pod.UID),
					"currentNode":    "node-1",
					"lastSnapshotID": snap,
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		k8s := k8sfake.NewSimpleClientset(pod)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8s,
			dynClient: dyn,
			log:       logr.Discard(),
		}

		// Tick 1: recovers via .restore-complete, records container identity (ctr-c3-2, rc=1, last=ctr-c3-1),
		// defers exit check, and does NOT trigger handleRestoredPodContainerExit!
		agent.reconcileNode(ctx)
		id := agent.getRestoredContainerIdentity(string(pod.UID))
		if id == nil || id.ContainerID != "ctr-c3-2" || id.RestartCount != 1 || id.LastTermCID != "ctr-c3-1" {
			t.Fatalf("expected recorded container identity {ctr-c3-2, rc=1, last=ctr-c3-1}, got %+v", id)
		}
		// Tick 2 (even before annotation patch is reflected): hasRestoredContainerExited MUST return false!
		agent.reconcileNode(ctx)
		time.Sleep(50 * time.Millisecond)
		agent.mu.Lock()
		exitedLen := len(agent.exitedRestoredPods)
		agent.mu.Unlock()
		if exitedLen != 0 {
			t.Fatalf("healthy RestartCount=1 pod was falsely flagged as exited after agent restart!")
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, tC3.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); ph != "Resumed" {
			t.Fatalf("expected phase to stay Resumed for healthy RestartCount=1 pod, got %q", ph)
		}

		// Negative guard: if the restored container ALREADY crashed into CrashLoopBackOff (State.Waiting != nil)
		// before agent restart, ensureRestoredContainerIdentityFromLivePod MUST NOT query a.rt or mask the crash!
		podCrashed := makeControllerlessPod("c3-crashed-rc1", "uid-c3-crashed", "k-c3-crashed", snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		podCrashed.Status = corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "trainer",
				ContainerID:  "",
				RestartCount: 1,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
				},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:    1,
						Reason:      "Error",
						ContainerID: "containerd://ctr-c3-crashed-1",
						FinishedAt:  metav1.NewTime(time.Now().Add(-1 * time.Second)),
					},
				},
			}},
		}
		agentCrash := &HibernautAgent{
			cfg:      &types.AgentConfig{NodeName: "node-1"},
			nodeName: "node-1",
			rt:       &fakeTestRuntime{pid: 8888, nextCID: "containerd://ctr-c3-crashed-1"},
			log:      logr.Discard(),
		}
		if recorded := agentCrash.ensureRestoredContainerIdentityFromLivePod(ctx, podCrashed, "trainer"); recorded {
			t.Fatal("expected ensureRestoredContainerIdentityFromLivePod to return false for CrashLoopBackOff container")
		}
		if id := agentCrash.getRestoredContainerIdentity(string(podCrashed.UID)); id != nil {
			t.Fatalf("expected nil container identity for CrashLoopBackOff container, got %+v", id)
		}
		if exited, code, _ := agentCrash.hasRestoredContainerExited(podCrashed, true); !exited || code != 1 {
			t.Fatalf("expected genuine CrashLoopBackOff exit detected (exited=true, code=1), got exited=%v code=%d", exited, code)
		}
	})

	// C4: handlePendingCheckpointFailedFallback does NOT prematurely latch restoredPods[uid]=true on
	// controllerless pods during slow image pull (containerID=="") or failed sentinel write, and recovers cleanly once ready!
	t.Run("C4_handlePendingCheckpointFailedFallback_no_premature_latch_on_slow_pull", func(t *testing.T) {
		restoreContainerPollTimeout = 15 * time.Millisecond
		restoreContainerPollInterval = 5 * time.Millisecond
		snap := "abcd-snap-c4"
		pod := makeControllerlessPod("c4-slow-pull", "uid-c4-slow", "k-c4-slow", "pending:"+snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		pod.Annotations[workload.AnnotationMaxSnapshotAge] = "1m"
		tC4, _ := workload.ResolvePodTarget(pod)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tC4.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tC4.LogicalKey},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"lastSnapshotID":        "abcd-snap-c4-stale",
					"lastSnapshotCreatedAt": time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339),
				},
			},
		}
		// Create kubelet control dir (as kubelet does before image pull finishes!) to prove we also
		// do NOT write .restore-failed while containerID == "" (image pull still in progress)!
		ctrlDir := filepath.Join(tmpKubelet, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir, 0o755)
		writeControlSentinelFn = func(_ int, fn string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDir, fn), content, 0o644)
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		k8s := k8sfake.NewSimpleClientset(pod)
		slowRT := &deadlineObservingRuntime{
			fakeTestRuntime: fakeTestRuntime{pid: 0, nextCID: "", err: errors.New("container not created yet")},
			failUntilCalls:  999,
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8s,
			dynClient: dyn,
			rt:        slowRT,
			mounter:   &fakeTestRestoreMounter{},
			log:       logr.Discard(),
		}

		// Pass 1: slow image pull -> containerID == "" -> MUST NOT latch restoredPods, MUST NOT write .restore-failed,
		// and MUST NOT spam SnapshotExpired events before commit!
		agent.handlePendingCheckpointFailedFallback(ctx, pod.DeepCopy(), snap)
		if agent.restoredPods[string(pod.UID)] {
			t.Fatal("prematurely latched restoredPods[uid]=true during slow image pull on controllerless pod")
		}
		if _, err := os.Stat(filepath.Join(ctrlDir, podcontract.RestoreFailedFile)); !os.IsNotExist(err) {
			t.Fatalf("wrote .restore-failed prematurely during slow image pull: err=%v", err)
		}
		if evs, _ := k8s.CoreV1().Events("default").List(ctx, metav1.ListOptions{}); len(evs.Items) != 0 {
			t.Fatalf("expected 0 SnapshotExpired events emitted while slow image pull is unlatched, got %d", len(evs.Items))
		}

		// Pass 2: image pull completes and container starts -> prepares in-place ColdRestart cleanly, latches,
		// and emits SnapshotExpired once upon commit!
		slowRT.mu.Lock()
		slowRT.failUntilCalls = 0
		slowRT.pid = 9191
		slowRT.nextCID = "containerd://ctr-c4-started"
		slowRT.err = nil
		slowRT.mu.Unlock()
		agent.handlePendingCheckpointFailedFallback(ctx, pod.DeepCopy(), snap)
		if !agent.restoredPods[string(pod.UID)] {
			t.Fatal("expected restoredPods[uid]=true once in-place ColdRestart succeeded")
		}
		if evs, _ := k8s.CoreV1().Events("default").List(ctx, metav1.ListOptions{}); len(evs.Items) == 0 {
			t.Fatal("expected SnapshotExpired/ColdRestartFallback events emitted once fallback committed")
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, tC4.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); ph != "Running (ColdRestart)" {
			t.Fatalf("expected Running (ColdRestart) after slow pull completed, got %q", ph)
		}
		if coldCnt, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "coldRestartCount"); coldCnt != 1 {
			t.Fatalf("expected coldRestartCount=1 (not double-incremented), got %d", coldCnt)
		}

		// Also verify ENTRYPOINT-only controllerless pod does NOT latch when sentinel cannot be written yet!
		podEP := makeControllerlessPod("c4-ep", "uid-c4-ep", "k-c4-ep", "pending:"+snap, workload.FallbackColdRestart, corev1.RestartPolicyOnFailure)
		podEP.Annotations[annEntrypointContainer] = "true"
		tEP, _ := workload.ResolvePodTarget(podEP)
		smEP := sm.DeepCopy()
		smEP.SetName(tEP.HibernautName)
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").Create(ctx, smEP, metav1.CreateOptions{})
		agentEP := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(podEP),
			dynClient: dyn,
			rt: &deadlineObservingRuntime{
				fakeTestRuntime: fakeTestRuntime{pid: 0, nextCID: "", err: errors.New("not started")},
				failUntilCalls:  999,
			},
			log: logr.Discard(),
		}
		agentEP.handlePendingCheckpointFailedFallback(ctx, podEP.DeepCopy(), snap)
		if agentEP.restoredPods[string(podEP.UID)] {
			t.Fatal("prematurely latched ENTRYPOINT-only controllerless pod without confirmed terminal sentinel on disk")
		}

		// Already-Completed CR MUST NOT be overwritten by handlePendingCheckpointFailedFallback!
		podComp := makeControllerlessPod("c4-completed", "uid-c4-comp", "k-c4-comp", "pending:"+snap, workload.FallbackFail, corev1.RestartPolicyOnFailure)
		tComp, _ := workload.ResolvePodTarget(podComp)
		smComp := sm.DeepCopy()
		smComp.SetName(tComp.HibernautName)
		_ = unstructured.SetNestedField(smComp.Object, "Completed", "status", "phase")
		dynComp := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smComp)
		var compWrites atomic.Int32
		dynComp.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			compWrites.Add(1)
			return false, nil, nil
		})
		agentComp := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(podComp),
			dynClient: dynComp,
			log:       logr.Discard(),
		}
		agentComp.handlePendingCheckpointFailedFallback(ctx, podComp.DeepCopy(), snap)
		if compWrites.Load() != 0 {
			t.Fatalf("expected 0 writes on Completed CR in handlePendingCheckpointFailedFallback, got %d", compWrites.Load())
		}
	})

	// D3: isAgentWithinFailedSnapshotTTL honors "0" (disabled) and Go durations ("2h") consistently with controller.
	t.Run("D3_isAgentWithinFailedSnapshotTTL_zero_and_duration_parity", func(t *testing.T) {
		now := time.Date(2026, 11, 27, 18, 0, 0, 0, time.UTC)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"status": map[string]interface{}{
					"lastRestoreFailureTime": now.Add(-30 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "0")
		if isAgentWithinFailedSnapshotTTL(sm, now) {
			t.Fatal("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=0 to disable failed-snapshot TTL on agent")
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "1h")
		if !isAgentWithinFailedSnapshotTTL(sm, now) {
			t.Fatal("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=1h to protect 30m-old failure on agent")
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "10m")
		if isAgentWithinFailedSnapshotTTL(sm, now) {
			t.Fatal("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=10m to expire 30m-old failure on agent")
		}
	})
}
