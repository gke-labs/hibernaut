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
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestAlpha10X8AgentCAS1SuspendedHop2AndWatchdogAbortRetention(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeJobPod := func(podName, jobName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       k8stypesUID("uid-" + podName),
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": jobName},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       jobName,
					UID:        k8stypesUID("uid-" + jobName),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		}
	}

	t.Run("suspended_hop2_promotes_when_early_snapshotting_write_never_persisted", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapNMinus1 := "01aa-hop1-prev"
		snapN := "02bb-hop2-new"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNMinus1, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 1024)

		pod := makeJobPod("hop2-kueue-pod", "hop2-kueue-job")
		// Simulate Kueue controller having already marked the Hop 2+ CR Suspended with activePod == ""
		// while lastSnapshotID still points to Hop 1 (snapNMinus1).
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "hop2-kueue-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Suspended",
					"activePod":            "",
					"currentNode":          "",
					"inProgressSnapshotID": "",
					"lastSnapshotID":       snapNMinus1,
					"snapshotBucket":       "test-bkt",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		var rejectEarlySnapshotting atomic.Bool
		rejectEarlySnapshotting.Store(true)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if !rejectEarlySnapshotting.Load() {
				return false, nil, nil
			}
			upd, ok := action.(k8stesting.UpdateAction)
			if !ok {
				return false, nil, nil
			}
			uObj, ok := upd.GetObject().(*unstructured.Unstructured)
			if !ok {
				return false, nil, nil
			}
			inProg, _, _ := unstructured.NestedString(uObj.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(inProg) != "" {
				return true, nil, apierrors.NewServiceUnavailable("transient apiserver overload during early Snapshotting write")
			}
			return false, nil, nil
		})

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		var earlyPersisted atomic.Bool
		earlyDone := make(chan struct{})
		waitPreDump := agent.startPreDumpMetadataTasksWithStatus(ctx, pod, map[string]interface{}{
			"phase":                "Snapshotting",
			"inProgressSnapshotID": snapN,
			"activePod":            pod.Name,
			"currentNode":          "node-1",
		}, "Kueue preemption", false, &earlyPersisted, earlyDone)
		if err := waitPreDump(ctx); err != nil {
			t.Fatalf("waitPreDump failed: %v", err)
		}
		select {
		case <-earlyDone:
		default:
			t.Fatal("expected earlyStatusDone closed after pre-dump goroutine settled")
		}
		if earlyPersisted.Load() {
			t.Fatal("expected earlyStatusPersisted=false when all 3 early Snapshotting writes failed")
		}

		rejectEarlySnapshotting.Store(false)
		gcsSrv.mu.Lock()
		gcsSrv.deleteCalls = 0
		gcsSrv.mu.Unlock()

		agent.promoteCommittedCaptureWithEarlyStatus(ctx, pod, snapN, "test-bkt", snapNMinus1, "test-bkt", "", "", "trainer",
			time.Now().Add(-3*time.Second), time.Second, 1024, 120, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"},
			&earlyPersisted, earlyDone)

		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "hop2-kueue-job", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Get Hibernaut after promotion: %v", err)
		}
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		gotPrev, _, _ := unstructured.NestedString(afterSM.Object, "status", "previousSnapshotID")
		if gotLast != snapN || gotPrev != snapNMinus1 {
			t.Fatalf("expected Hop 2 Suspended CR promoted to lastSnapshotID=%q previousSnapshotID=%q, got last=%q prev=%q",
				snapN, snapNMinus1, gotLast, gotPrev)
		}
		ws, err := gcsClient.LoadWorkloadState(ctx, "default/hop2-kueue-job")
		if err != nil || ws == nil || ws.LastSnapshotID != snapN {
			t.Fatalf("expected WorkloadState synced with %q, got err=%v ws=%+v", snapN, err, ws)
		}
		gcsSrv.mu.RLock()
		deletes := gcsSrv.deleteCalls
		gcsSrv.mu.RUnlock()
		if deletes != 0 || !gcsSrv.hasSnapshotIndex("test-bkt", snapN, "trainer") {
			t.Fatalf("expected 0 GCS deletes and snapN retained, got deletes=%d", deletes)
		}
	})

	t.Run("watchdog_abort_retains_snapshot_when_no_newer_replacement_and_deletes_when_replaced", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapNMinus1 := "01aa-prev"
		snapRetained := "02bb-watchdog-retained"
		snapReplaced := "02cc-watchdog-replaced"
		snapNewer := "03dd-newer-committed"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNMinus1, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapRetained, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapReplaced, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNewer, "trainer", 1024)

		pod := makeJobPod("wd-pod", "wd-job")
		// Case 1: Early Snapshotting DID persist (earlyPersisted=true), watchdog rolled CR back to
		// phase=Suspended, inProgressSnapshotID="", lastSnapshotID=snapNMinus1 (no newer replacement).
		smRolledBack := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "wd-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Suspended",
					"activePod":            "",
					"inProgressSnapshotID": "",
					"lastSnapshotID":       snapNMinus1,
				},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(pod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smRolledBack)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: k8sClient,
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		var persistedTrue atomic.Bool
		persistedTrue.Store(true)
		closedCh := make(chan struct{})
		close(closedCh)

		gcsSrv.mu.Lock()
		gcsSrv.deleteCalls = 0
		gcsSrv.mu.Unlock()

		agent.promoteCommittedCaptureWithEarlyStatus(ctx, pod, snapRetained, "test-bkt", snapNMinus1, "test-bkt", "", "", "trainer",
			time.Now().Add(-5*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"},
			&persistedTrue, closedCh)

		if !gcsSrv.hasSnapshotIndex("test-bkt", snapRetained, "trainer") {
			t.Fatalf("expected committed snapshot %s retained in GCS when lastSnapshotID still equals prevCommittedID", snapRetained)
		}
		evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		sawRetainedEvent := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonSnapshotRetainedOnAbort && ev.Type == corev1.EventTypeWarning {
				sawRetainedEvent = true
				break
			}
		}
		if !sawRetainedEvent {
			t.Fatalf("expected Warning Event %s emitted on watchdog abort retention, got %+v", events.ReasonSnapshotRetainedOnAbort, evList.Items)
		}

		// Case 2: CR already moved to a newer replacement snapshot (lastSnapshotID=snapNewer != snapNMinus1
		// and inProgressSnapshotID="04ee-active"): late snapReplaced IS safely deleted from GCS.
		curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "wd-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(curSM.Object, snapNewer, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(curSM.Object, "04ee-active", "status", "inProgressSnapshotID")
		_ = unstructured.SetNestedField(curSM.Object, "Snapshotting", "status", "phase")
		_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})

		agent.promoteCommittedCaptureWithEarlyStatus(ctx, pod, snapReplaced, "test-bkt", snapNMinus1, "test-bkt", "", "", "trainer",
			time.Now().Add(-5*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"},
			&persistedTrue, closedCh)

		if gcsSrv.hasSnapshotIndex("test-bkt", snapReplaced, "trainer") {
			t.Fatalf("expected late snapshot %s deleted once Hibernaut CR already advanced to newer replacement %s", snapReplaced, snapNewer)
		}
	})
}

func TestAlpha10N8Agent1PreemptedRestoreInterruptionsAndCap(t *testing.T) {
	ctx := context.Background()
	origBackoffSleep := restoreBackoffSleepFn
	origWriteSentinel := writeControlSentinelFn
	t.Cleanup(func() {
		restoreBackoffSleepFn = origBackoffSleep
		writeControlSentinelFn = origWriteSentinel
	})
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	writeControlSentinelFn = func(int, string, []byte) error { return nil }

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeRestoreSetup := func(t *testing.T, name string, initInterruptions int64) (*corev1.Pod, *batchv1.Job, *unstructured.Unstructured, string) {
		t.Helper()
		snapN := "01aa-snap-" + name
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: k8stypesUID("uid-job-" + name)},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-restore-0",
				Namespace: "default",
				UID:       k8stypesUID("uid-pod-" + name),
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": name},
				Annotations: map[string]string{
					annMigrationName: name,
					annRestoreFrom:   snapN,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       name,
					UID:        job.UID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-spot-dying",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-restore-1"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": name,
				},
				"status": map[string]interface{}{
					"phase":                "Migrating",
					"lastSnapshotID":       snapN,
					"snapshotBucket":       "test-bkt",
					"restoreAttempts":      int64(0),
					"restoreInterruptions": initInterruptions,
				},
			},
		}
		return pod, job, sm, snapN
	}

	t.Run("restore_download_canceled_during_node_preemption_does_not_burn_restoreAttempts", func(t *testing.T) {
		pod, job, sm, snapN := makeRestoreSetup(t, "n8-dl", 0)
		// GCS server aborts object GETs so DownloadSnapshot fails while preemptionDetectedAt is set.
		abortSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "aborted during spot preemption", http.StatusForbidden)
		}))
		t.Cleanup(abortSrv.Close)
		t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
		gcsClient := gcsstore.NewClient("test-bkt", "hibernaut")
		gcsClient.BaseURL = abortSrv.URL

		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-spot-dying",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
				Restore:  types.RestoreSpec{RestoreTimeoutSeconds: 15, SkipCompatCheck: true},
			},
			nodeName:             "node-spot-dying",
			rt:                   &fakeTestRuntime{pid: 6100},
			clientset:            k8sfake.NewSimpleClientset(job, pod),
			dynClient:            dynClient,
			gcsClient:            gcsClient,
			preemptionDetectedAt: time.Now(),
			log:                  logr.Discard(),
		}

		dlCtx, cancelDL := context.WithCancel(ctx)
		cancelDL()
		agent.restorePodOnce(dlCtx, pod, snapN)

		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "n8-dl", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Get Hibernaut: %v", err)
		}
		attempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		interruptions, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		targetSnap, _, _ := unstructured.NestedString(afterSM.Object, "status", "restoreTargetSnapshotID")
		avoidNode, _, _ := unstructured.NestedString(afterSM.Object, "status", "preemptedNode")
		phase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		if attempts != 0 || interruptions != 1 || targetSnap != snapN || avoidNode != "node-spot-dying" || phase != "Migrating" {
			t.Fatalf("unexpected status after preempted restore download: attempts=%d interruptions=%d target=%q preemptedNode=%q phase=%q",
				attempts, interruptions, targetSnap, avoidNode, phase)
		}
	})

	t.Run("interruptions_exceeding_cap_6_fall_back_to_normal_restoreAttempts_accounting", func(t *testing.T) {
		pod, job, sm, snapN := makeRestoreSetup(t, "n8-cap", 6)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                  &types.AgentConfig{NodeName: "node-spot-dying", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:             "node-spot-dying",
			clientset:            k8sfake.NewSimpleClientset(job, pod),
			dynClient:            dynClient,
			preemptionDetectedAt: time.Now(),
			log:                  logr.Discard(),
		}

		// 7th preemption interruption (6 -> 7 > cap 6): must charge restoreAttempts=1.
		agent.handleRestoreAttemptFailure(ctx, pod, "ctr-restore-1", snapN, "trainer", "200ms",
			context.Canceled, false, true, false)

		afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "n8-cap", metav1.GetOptions{})
		attempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		interruptions, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		if interruptions != 7 || attempts != 1 {
			t.Fatalf("expected 7th interruption to exceed cap 6 and increment restoreAttempts=1, got interruptions=%d attempts=%d",
				interruptions, attempts)
		}
	})

	t.Run("post_restore_exit_within_60s_during_node_preemption_does_not_burn_restoreAttempts", func(t *testing.T) {
		pod, job, sm, snapN := makeRestoreSetup(t, "n8-exit", 2)
		pod.Annotations[annRestoreDone] = "true"
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                  &types.AgentConfig{NodeName: "node-spot-dying", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:             "node-spot-dying",
			clientset:            k8sfake.NewSimpleClientset(job, pod),
			dynClient:            dynClient,
			preemptionDetectedAt: time.Now(),
			resumedAt:            map[string]time.Time{string(pod.UID): time.Now().Add(-10 * time.Second)},
			log:                  logr.Discard(),
		}

		agent.handleRestoredPodContainerExit(ctx, pod, snapN, 143, "Error", false)

		afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "n8-exit", metav1.GetOptions{})
		attempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts")
		interruptions, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		crashes, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "postRestoreCrashCount")
		avoidNode, _, _ := unstructured.NestedString(afterSM.Object, "status", "preemptedNode")
		if attempts != 0 || interruptions != 3 || crashes != 0 || avoidNode != "node-spot-dying" {
			t.Fatalf("expected <60s exit during node preemption treated as interruption (attempts=0, interruptions=3, crashes=0), got attempts=%d interruptions=%d crashes=%d avoidNode=%q",
				attempts, interruptions, crashes, avoidNode)
		}
	})

	t.Run("clean_restore_resets_restoreInterruptions_to_zero", func(t *testing.T) {
		origRestoreFn := restoreExecutorFn
		t.Cleanup(func() { restoreExecutorFn = origRestoreFn })
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			return executor.RestoreResult{PlaceholderHostPID: 6200, RestoredPID: 6201}, nil
		}

		pod, job, sm, snapN := makeRestoreSetup(t, "n8-clean", 4)
		pod.Spec.NodeName = "node-healthy"
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 1024)

		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-healthy",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
				Restore:  types.RestoreSpec{RestoreTimeoutSeconds: 30, SkipCompatCheck: true},
			},
			nodeName:  "node-healthy",
			rt:        &fakeTestRuntime{pid: 6200},
			clientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.restorePodOnce(ctx, pod, snapN)

		afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "n8-clean", metav1.GetOptions{})
		phase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		interruptions, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreInterruptions")
		if phase != "Resumed" || interruptions != 0 {
			t.Fatalf("expected Resumed with restoreInterruptions=0, got phase=%q interruptions=%d", phase, interruptions)
		}
	})
}

func TestAlpha10BenchA91PrestopQuorumRefreshAndEvictedGuard(t *testing.T) {
	ctx := context.Background()
	origBackoffs := prestopQuorumRetryBackoffs
	origRepoll := prestopShutdownRepollDelay
	origStopFn := hostSystemStateStoppingFn
	origSysSched := hostSystemdShutdownScheduledPath
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	origCkpt := checkpointExecutorFn
	t.Cleanup(func() {
		prestopQuorumRetryBackoffs = origBackoffs
		prestopShutdownRepollDelay = origRepoll
		hostSystemStateStoppingFn = origStopFn
		hostSystemdShutdownScheduledPath = origSysSched
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
		checkpointExecutorFn = origCkpt
	})
	prestopQuorumRetryBackoffs = []time.Duration{0, 10 * time.Millisecond, 20 * time.Millisecond}
	prestopShutdownRepollDelay = 0
	hostSystemStateStoppingFn = func(context.Context) bool { return false }
	hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "no-scheduled")
	hostProcMeminfoPath = filepath.Join(t.TempDir(), "no-meminfo")
	statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

	prestopKey := []byte("0123456789abcdef0123456789abcdef")
	nonce := "11223344aabbccdd"
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	newPrestopPod := func(podName, jobName string) (*corev1.Pod, *batchv1.Job, string) {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: k8stypesUID("uid-" + jobName)},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       k8stypesUID("uid-" + podName),
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": jobName},
				Annotations: map[string]string{
					internalauth.AnnPrestopAuth:  internalauth.PrestopAuthHMACV1,
					internalauth.AnnPrestopNonce: nonce,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       jobName,
					UID:        job.UID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-" + podName,
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
				}},
			},
		}
		tok := internalauth.ComputePrestopToken(prestopKey, "default", jobName, nonce)
		return pod, job, tok
	}

	newPodLister := func(pods ...*corev1.Pod) corelisters.PodLister {
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		for _, p := range pods {
			if p != nil {
				_ = indexer.Add(p.DeepCopy())
			}
		}
		return corelisters.NewPodLister(indexer)
	}

	t.Run("evicted_pod_with_disruption_target_never_treated_as_node_shutdown", func(t *testing.T) {
		evictedPod, job, tok := newPrestopPod("evicted-pod-0", "evicted-job")
		evictedPod.Status.Reason = "Evicted"
		evictedPod.Status.Conditions = []corev1.PodCondition{{
			Type:   corev1.DisruptionTarget,
			Status: corev1.ConditionTrue,
			Reason: "TerminationByKubelet",
		}}
		if hasKubeletShutdownDisruption(evictedPod) {
			t.Fatal("hasKubeletShutdownDisruption returned true for Reason=Evicted pod")
		}

		var captures atomic.Int32
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			captures.Add(1)
			return nil
		}
		agent := &HibernautAgent{
			cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:          "node-1",
			clientset:         k8sfake.NewSimpleClientset(job, evictedPod),
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			podLister:         newPodLister(evictedPod),
			podInformerSynced: func() bool { return true },
			rt:                &fakeTestRuntime{pid: 7001},
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			log:               logr.Discard(),
		}
		req := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&pod=evicted-pod-0&sm=evicted-job", nil)
		req.RemoteAddr = "127.0.0.1:54322"
		req.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec := httptest.NewRecorder()
		agent.handlePreStop(rec, req)
		if rec.Code != http.StatusOK || captures.Load() != 0 {
			t.Fatalf("expected Evicted pod skipped with 200 OK and 0 captures, got code=%d captures=%d", rec.Code, captures.Load())
		}
	})

	t.Run("stale_podLister_and_cache_miss_live_quorum_get_and_list_trigger_capture", func(t *testing.T) {
		stalePod, job, tok := newPrestopPod("stale-pod-0", "stale-job")
		livePod := stalePod.DeepCopy()
		now := metav1.Now()
		livePod.DeletionTimestamp = &now

		var captures atomic.Int32
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			captures.Add(1)
			return nil
		}

		// 1. Stale podLister has DeletionTimestamp == nil while live quorum Get has DeletionTimestamp != nil.
		agent := &HibernautAgent{
			cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:          "node-1",
			clientset:         k8sfake.NewSimpleClientset(job, livePod),
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			podLister:         newPodLister(stalePod),
			podInformerSynced: func() bool { return true },
			rt:                &fakeTestRuntime{pid: 7002},
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			capturedPods:      make(map[string]bool),
			log:               logr.Discard(),
		}
		req1 := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&pod=stale-pod-0&sm=stale-job", nil)
		req1.RemoteAddr = "127.0.0.1:54322"
		req1.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec1 := httptest.NewRecorder()
		agent.handlePreStop(rec1, req1)
		if rec1.Code != http.StatusOK || captures.Load() != 1 {
			t.Fatalf("expected stale podLister refreshed via quorum Get to capture (captures=1), got code=%d captures=%d", rec1.Code, captures.Load())
		}

		// 2. Empty podLister cache miss with pod= (quorum Get) and sm= (quorum List).
		missPod, missJob, missTok := newPrestopPod("miss-pod-0", "miss-job")
		missPod.DeletionTimestamp = &now
		captures.Store(0)
		missAgent := &HibernautAgent{
			cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:          "node-1",
			clientset:         k8sfake.NewSimpleClientset(missJob.DeepCopy(), missPod.DeepCopy()),
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			podLister:         newPodLister(), // empty informer cache
			podInformerSynced: func() bool { return true },
			rt:                &fakeTestRuntime{pid: 7003},
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			capturedPods:      make(map[string]bool),
			log:               logr.Discard(),
		}
		reqMissGet := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&pod=miss-pod-0&sm=miss-job", nil)
		reqMissGet.RemoteAddr = "127.0.0.1:54322"
		reqMissGet.Header.Set(internalauth.HeaderPrestopToken, missTok)
		recMissGet := httptest.NewRecorder()
		missAgent.handlePreStop(recMissGet, reqMissGet)
		if recMissGet.Code != http.StatusOK || captures.Load() != 1 {
			t.Fatalf("expected podLister cache miss with pod= to capture via live Get, got code=%d captures=%d", recMissGet.Code, captures.Load())
		}

		missAgent.clientset = k8sfake.NewSimpleClientset(missJob.DeepCopy(), missPod.DeepCopy())
		missAgent.capturedPods = make(map[string]bool)
		reqMissList := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=miss-job", nil)
		reqMissList.RemoteAddr = "127.0.0.1:54322"
		reqMissList.Header.Set(internalauth.HeaderPrestopToken, missTok)
		recMissList := httptest.NewRecorder()
		missAgent.handlePreStop(recMissList, reqMissList)
		if recMissList.Code != http.StatusOK || captures.Load() != 2 {
			t.Fatalf("expected podLister cache miss with sm= to capture via live List, got code=%d captures=%d", recMissList.Code, captures.Load())
		}
	})

	t.Run("liveness_probe_restart_single_quorum_get_skips_without_retry_or_latch", func(t *testing.T) {
		probePod, job, tok := newPrestopPod("probe-pod-0", "probe-job")
		var getCalls atomic.Int32
		k8sClient := k8sfake.NewSimpleClientset(job, probePod)
		k8sClient.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			getCalls.Add(1)
			return false, nil, nil
		})
		var captures atomic.Int32
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			captures.Add(1)
			return nil
		}
		agent := &HibernautAgent{
			cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:          "node-1",
			clientset:         k8sClient,
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			podLister:         newPodLister(probePod),
			podInformerSynced: func() bool { return true },
			rt:                &fakeTestRuntime{pid: 7004},
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			capturedPods:      make(map[string]bool),
			log:               logr.Discard(),
		}
		req := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&pod=probe-pod-0&sm=probe-job", nil)
		req.RemoteAddr = "127.0.0.1:54322"
		req.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec := httptest.NewRecorder()
		agent.handlePreStop(rec, req)

		if rec.Code != http.StatusOK || captures.Load() != 0 {
			t.Fatalf("expected probe restart skipped cleanly, got code=%d captures=%d", rec.Code, captures.Load())
		}
		if getCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 quorum Get on non-deleting pod (zero retry waste), got %d", getCalls.Load())
		}
		if agent.capturedPods[string(probePod.UID)] {
			t.Fatal("probe restart must not latch capturedPods")
		}
		evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonPrestopLiveGetFailed {
				t.Fatalf("unexpected %s event on clean probe skip: %+v", events.ReasonPrestopLiveGetFailed, ev)
			}
		}
	})

	t.Run("quorum_get_api_failure_has_no_token_as_proof_fallback_and_records_metric_and_event", func(t *testing.T) {
		errPod, job, tok := newPrestopPod("err-pod-0", "err-job")
		var getCalls atomic.Int32
		k8sClient := k8sfake.NewSimpleClientset(job, errPod)
		k8sClient.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			getCalls.Add(1)
			return true, nil, apierrors.NewServiceUnavailable("etcd quorum unavailable")
		})
		var captures atomic.Int32
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			captures.Add(1)
			return nil
		}
		reg := metrics.NewRegistry(false)
		agent := &HibernautAgent{
			cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:          "node-1",
			clientset:         k8sClient,
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			podLister:         newPodLister(errPod),
			podInformerSynced: func() bool { return true },
			rt:                &fakeTestRuntime{pid: 7005},
			metrics:           reg,
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			capturedPods:      make(map[string]bool),
			log:               logr.Discard(),
		}
		req := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&pod=err-pod-0&sm=err-job", nil)
		req.RemoteAddr = "127.0.0.1:54322"
		req.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec := httptest.NewRecorder()
		agent.handlePreStop(rec, req)

		if rec.Code != http.StatusOK || captures.Load() != 0 {
			t.Fatalf("NO token-as-proof fallback violation: expected 0 captures when live Get failed, got code=%d captures=%d", rec.Code, captures.Load())
		}
		if int(getCalls.Load()) != len(prestopQuorumRetryBackoffs) {
			t.Fatalf("expected %d quorum Get attempts across retry backoffs, got %d", len(prestopQuorumRetryBackoffs), getCalls.Load())
		}
		mRec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if !strings.Contains(mRec.Body.String(), "hibernaut_prestop_live_get_failures_total 1") {
			t.Fatalf("expected hibernaut_prestop_live_get_failures_total 1, got:\n%s", mRec.Body.String())
		}
		evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		sawFailEv := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonPrestopLiveGetFailed && ev.Type == corev1.EventTypeWarning {
				sawFailEv = true
				break
			}
		}
		if !sawFailEv {
			t.Fatalf("expected Warning Event %s emitted on live Get failure, got %+v", events.ReasonPrestopLiveGetFailed, evList.Items)
		}
	})
}

func TestAlpha10N8Engine1WorkersAsyncDeferSourceKill(t *testing.T) {
	ctx := context.Background()
	origSigkill := sigkillHostPIDFn
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origCgRoot := hostCgroupRootPath
	origReadST := readHostPIDStartTimeFn
	origCkpt := checkpointExecutorFn
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	t.Cleanup(func() {
		sigkillHostPIDFn = origSigkill
		resolveCgroupRootFromHostPIDFn = origResolveCg
		hostCgroupRootPath = origCgRoot
		readHostPIDStartTimeFn = origReadST
		checkpointExecutorFn = origCkpt
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
	})
	hostProcMeminfoPath = filepath.Join(t.TempDir(), "no-meminfo")
	statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("workers_async_kills_only_verified_non_init_before_finish_and_retains_init_until_post_commit", func(t *testing.T) {
		cgRoot := t.TempDir()
		cgRel := "kubepods.slice/pod-wa.slice/cri-containerd-ctr-wa-1.scope"
		cgDir := filepath.Join(cgRoot, cgRel)
		if err := os.MkdirAll(cgDir, 0o755); err != nil {
			t.Fatal(err)
		}
		freezeFile := filepath.Join(cgDir, "cgroup.freeze")
		killFile := filepath.Join(cgDir, "cgroup.kill")
		if err := os.WriteFile(freezeFile, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		hostCgroupRootPath = cgRoot

		var pidMu sync.Mutex
		startTimes := map[int]uint64{
			3001: 9001, // init
			3002: 9002, // worker 1
			3003: 9003, // worker 2
			3004: 9004, // worker 3 -> recycled before workers_async runs
		}
		cgroups := map[int]string{
			3001: cgRel,
			3002: cgRel,
			3003: cgRel,
			3004: cgRel,
		}
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			pidMu.Lock()
			defer pidMu.Unlock()
			st, ok := startTimes[pid]
			return st, ok
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			pidMu.Lock()
			defer pidMu.Unlock()
			if c, ok := cgroups[pid]; ok {
				return c, nil
			}
			return "", fmt.Errorf("no cgroup for %d", pid)
		}

		var killedMu sync.Mutex
		var killed []int
		workersKilledCh := make(chan struct{})
		sigkillHostPIDFn = func(pid int) error {
			killedMu.Lock()
			killed = append(killed, pid)
			hasWorkers := slices.Contains(killed, 3002) && slices.Contains(killed, 3003)
			killedMu.Unlock()
			if hasWorkers {
				select {
				case <-workersKilledCh:
				default:
					close(workersKilledCh)
				}
			}
			return nil
		}

		var terminateCalls atomic.Int32
		rt := &fakeTestRuntime{
			pid: 3001,
			onTerminate: func(string) error {
				terminateCalls.Add(1)
				return nil
			},
		}

		// Wrap fake GCS server so gcs-index.json upload blocks until we verify pre-commit state.
		baseGCSClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		backendURL, err := url.Parse(baseGCSClient.BaseURL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(backendURL)
		indexEnteredCh := make(chan struct{})
		releaseIndexCh := make(chan struct{})
		var indexOnce sync.Once
		gateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Query().Get("name"), "/gcs-index.json") {
				indexOnce.Do(func() { close(indexEnteredCh) })
				<-releaseIndexCh
			}
			proxy.ServeHTTP(w, r)
		}))
		t.Cleanup(gateSrv.Close)
		baseGCSClient.BaseURL = gateSrv.URL

		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			stageDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Join(stageDir, "checkpoint"), 0o755); err != nil {
				return err
			}
			_ = os.WriteFile(filepath.Join(stageDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+req.ContentUID+"\n"), 0o644)
			_ = os.WriteFile(filepath.Join(stageDir, "pstree.img"), []byte("pstree"), 0o644)
			_ = os.WriteFile(filepath.Join(stageDir, "checkpoint", "pages-1.img"), []byte("pages"), 0o644)
			if req.OnStagingDirReady != nil {
				req.OnStagingDirReady(stageDir)
			}
			if req.OnSourceStopped != nil {
				req.OnSourceStopped([]int{3001, 3002, 3003, 3004})
			}
			// Simulate PID 3004 recycling right after dump stops.
			pidMu.Lock()
			startTimes[3004] = 99999
			cgroups[3004] = "system.slice/sshd.service"
			pidMu.Unlock()
			return nil
		}

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "wa-job", Namespace: "default", UID: "uid-wa-job"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wa-pod-0",
				Namespace: "default",
				UID:       "uid-wa-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "wa-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "wa-job", UID: "uid-wa-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-wa", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}}},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-wa-1"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "wa-job", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running", "activePod": "wa-pod-0", "currentNode": "node-wa"},
			},
		}
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-wa", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:               "node-wa",
			rt:                     rt,
			clientset:              k8sfake.NewSimpleClientset(job, pod),
			dynClient:              dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			gcsClient:              baseGCSClient,
			deferSourceKill:        deferSourceKillWorkersAsync,
			activeCaptures:         make(map[string]chan struct{}),
			activeCapturePods:      make(map[string]*corev1.Pod),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
			log:                    logr.Discard(),
		}

		doneCh := make(chan struct{})
		go func() {
			defer close(doneCh)
			agent.capturePodOnce(ctx, pod, "GCESpotPreemption")
		}()

		select {
		case <-indexEnteredCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pipelined upload to reach gcs-index.json")
		}
		select {
		case <-workersKilledCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for workers_async to kill verified worker PIDs during upload tail")
		}

		// Pre-commit invariants while pipeSession.Finish is still blocked:
		killedMu.Lock()
		preCommitKilled := slices.Clone(killed)
		killedMu.Unlock()
		if !slices.Equal(preCommitKilled, []int{3002, 3003}) {
			t.Fatalf("pre-commit workers_async killed = %v, want [3002 3003] (must NEVER kill init 3001 or recycled 3004)", preCommitKilled)
		}
		if raw, _ := os.ReadFile(freezeFile); strings.TrimSpace(string(raw)) != "1" {
			t.Fatalf("cgroup.freeze modified before commit: %q", string(raw))
		}
		if _, err := os.Stat(killFile); !os.IsNotExist(err) {
			t.Fatalf("cgroup.kill written before commit: err=%v", err)
		}
		if terminateCalls.Load() != 0 {
			t.Fatalf("TerminateContainer called %d times before commit, want 0", terminateCalls.Load())
		}

		close(releaseIndexCh)
		select {
		case <-doneCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for capturePodOnce to finish after unblocking index upload")
		}

		// Post-commit invariants: init 3001 is now killed and container terminated cleanly.
		killedMu.Lock()
		postCommitKilled := slices.Clone(killed)
		killedMu.Unlock()
		if !slices.Contains(postCommitKilled, 3001) || slices.Contains(postCommitKilled, 3004) {
			t.Fatalf("post-commit killed = %v, expected 3001 killed and recycled 3004 untouched", postCommitKilled)
		}
		if terminateCalls.Load() == 0 {
			t.Fatal("expected TerminateContainer called post-commit")
		}
	})

	t.Run("init_only_layout_logs_retention_and_defers_until_post_commit", func(t *testing.T) {
		cgRoot := t.TempDir()
		cgRel := "kubepods.slice/pod-initonly.slice/cri-containerd-ctr-initonly.scope"
		_ = os.MkdirAll(filepath.Join(cgRoot, cgRel), 0o755)
		hostCgroupRootPath = cgRoot
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			if pid == 3101 {
				return 9101, true
			}
			return 0, false
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if pid == 3101 {
				return cgRel, nil
			}
			return "", fmt.Errorf("unknown pid %d", pid)
		}
		sigkillHostPIDFn = func(int) error { return nil }
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, _ *types.AgentConfig) error {
			if req.OnSourceStopped != nil {
				req.OnSourceStopped([]int{3101})
			}
			return nil
		}

		var logMu sync.Mutex
		var logLines []string
		logger := funcr.New(func(prefix, args string) {
			logMu.Lock()
			logLines = append(logLines, prefix+" "+args)
			logMu.Unlock()
		}, funcr.Options{})

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "initonly-job", Namespace: "default", UID: "uid-initonly-job"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "initonly-pod-0",
				Namespace: "default",
				UID:       "uid-initonly-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "initonly-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "initonly-job", UID: "uid-initonly-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-initonly", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}}},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-initonly"}},
			},
		}
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-initonly", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:               "node-initonly",
			rt:                     &fakeTestRuntime{pid: 3101},
			clientset:              k8sfake.NewSimpleClientset(job, pod),
			dynClient:              dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			deferSourceKill:        deferSourceKillWorkersAsync,
			activeCaptures:         make(map[string]chan struct{}),
			activeCapturePods:      make(map[string]*corev1.Pod),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
			log:                    logger,
		}
		agent.capturePodOnce(ctx, pod, "GCESpotPreemption")

		logMu.Lock()
		joined := strings.Join(logLines, "\n")
		logMu.Unlock()
		if !strings.Contains(joined, "no non-init worker targets for workers_async; retaining stopped init until post-commit") {
			t.Fatalf("expected init-only workers_async retention log message, got logs:\n%s", joined)
		}
	})
}

func TestAlpha10A9RT1AndRT2PIDIdentityAndCgroupSafety(t *testing.T) {
	origSigkill := sigkillHostPIDFn
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origCgRoot := hostCgroupRootPath
	origReadST := readHostPIDStartTimeFn
	origProcRoot := agentProcRootPath
	t.Cleanup(func() {
		sigkillHostPIDFn = origSigkill
		resolveCgroupRootFromHostPIDFn = origResolveCg
		hostCgroupRootPath = origCgRoot
		readHostPIDStartTimeFn = origReadST
		agentProcRootPath = origProcRoot
	})

	t.Run("recycled_initPID_in_neighbor_container_is_never_signaled_or_unfrozen", func(t *testing.T) {
		cgRoot := t.TempDir()
		procRoot := t.TempDir()
		hostCgroupRootPath = cgRoot
		agentProcRootPath = procRoot

		neighborCg := "kubepods.slice/pod-neighbor.slice/cri-containerd-ctr-neighbor-99.scope"
		targetCg := "kubepods.slice/pod-target.slice/cri-containerd-ctr-target-11.scope"
		if err := os.MkdirAll(filepath.Join(cgRoot, neighborCg), 0o755); err != nil {
			t.Fatal(err)
		}
		neighborFreeze := filepath.Join(cgRoot, neighborCg, "cgroup.freeze")
		neighborKill := filepath.Join(cgRoot, neighborCg, "cgroup.kill")
		if err := os.WriteFile(neighborFreeze, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		// Seed /proc/4500/cgroup pointing to neighbor container.
		if err := os.MkdirAll(filepath.Join(procRoot, "4500"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(procRoot, "4500", "cgroup"), []byte("0::/"+neighborCg+"\n"), 0o644)

		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			if pid == 4500 {
				return 8888, true // recycled starttime != recorded 1111
			}
			return 0, false
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if pid == 4500 {
				return neighborCg, nil
			}
			return "", fmt.Errorf("gone")
		}
		var killed []int
		sigkillHostPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		var logLines []string
		logger := funcr.New(func(prefix, args string) {
			logLines = append(logLines, prefix+" "+args)
		}, funcr.Options{})

		agent := &HibernautAgent{
			rt:  &fakeTestRuntime{pid: 4500},
			log: logger,
		}
		targets := []capturedHostPID{
			{pid: 4500, startTime: 1111, cgroupRel: targetCg, isInit: true},
		}
		agent.terminateStoppedCheckpointedContainer(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-target"}}, "containerd://ctr-target-11", targets, "post_commit")

		if len(killed) != 0 {
			t.Fatalf("recycled initPID was SIGKILLed: %v", killed)
		}
		if raw, _ := os.ReadFile(neighborFreeze); strings.TrimSpace(string(raw)) != "1" {
			t.Fatalf("neighbor cgroup.freeze modified: %q", string(raw))
		}
		if _, err := os.Stat(neighborKill); !os.IsNotExist(err) {
			t.Fatalf("neighbor cgroup.kill written: err=%v", err)
		}
		joined := strings.Join(logLines, "\n")
		if !strings.Contains(joined, `"verifiedKilledCount"=0`) || !strings.Contains(joined, `"hostPIDVerified"=false`) {
			t.Fatalf("expected verifiedKilledCount=0 and hostPIDVerified=false in logs, got:\n%s", joined)
		}
	})

	t.Run("sibling_pod_slice_worker_and_exited_initHostPID_verify_and_terminate_cleanly", func(t *testing.T) {
		cgRoot := t.TempDir()
		hostCgroupRootPath = cgRoot
		mainCg := "kubepods.slice/pod-shared.slice/cri-containerd-ctr-main.scope"
		sidecarCg := "kubepods.slice/pod-shared.slice/cri-containerd-ctr-sidecar.scope"
		_ = os.MkdirAll(filepath.Join(cgRoot, mainCg), 0o755)
		_ = os.MkdirAll(filepath.Join(cgRoot, sidecarCg), 0o755)

		// initHostPID 5001 already exited (ESRCH); sibling worker 5002 in shareProcessNamespace sidecar cgroup is alive.
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			if pid == 5002 {
				return 7777, true
			}
			return 0, false
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if pid == 5002 {
				return sidecarCg, nil
			}
			return "", fmt.Errorf("ESRCH")
		}

		identities, verified := captureHostPIDIdentitiesWithInit([]int{5001, 5002}, 5001)
		if !verified || len(identities) != 1 || identities[0].pid != 5002 || identities[0].cgroupRel != sidecarCg {
			t.Fatalf("expected exited init 5001 skipped while preserving verified child 5002, got verified=%v identities=%+v", verified, identities)
		}
		if !matchesCapturedHostPID(identities[0], mainCg) {
			t.Fatal("matchesCapturedHostPID rejected sibling pod-slice worker when fallbackContainerCgroup differed")
		}

		var killed []int
		sigkillHostPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		agent := &HibernautAgent{
			rt:  &fakeTestRuntime{pid: 0}, // init already reaped
			log: logr.Discard(),
		}
		agent.terminateStoppedCheckpointedContainer(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-shared"}}, "containerd://ctr-main", identities, "post_commit")
		if !slices.Equal(killed, []int{5002}) {
			t.Fatalf("expected verified sibling worker [5002] SIGKILLed even after init exited, got %v", killed)
		}
	})
}

func TestAlpha10A9RT4AndCTRL2RestoreOwnerChainVerification(t *testing.T) {
	ctx := context.Background()

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}

	t.Run("verifyRestorePodOwnerChain_handles_nil_sm_without_panic", func(t *testing.T) {
		jsObj := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata":   map[string]interface{}{"name": "nil-sm-js", "namespace": "default", "uid": "uid-js-1"},
			},
		}
		agent := &HibernautAgent{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, jsObj),
			log:       logr.Discard(),
		}
		jsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "nil-sm-js-0",
				Namespace: "default",
				Labels:    map[string]string{workload.LabelEnabled: "true", "jobset.sigs.k8s.io/jobset-name": "nil-sm-js"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "jobset.x-k8s.io/v1alpha2",
					Kind:       "JobSet",
					Name:       "nil-sm-js",
					UID:        "uid-js-1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		jsTarget, ok := workload.ResolvePodTarget(jsPod)
		if !ok {
			t.Fatal("expected JobSet pod target resolved")
		}
		if err := agent.verifyRestorePodOwnerChain(ctx, jsPod, jsTarget, nil, "01aa-snap"); err != nil {
			t.Fatalf("expected nil-sm JobSet owner check to succeed without panic, got %v", err)
		}

		standalonePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "nil-sm-pod",
				Namespace:   "default",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "train-key"},
			},
		}
		podTarget, ok := workload.ResolvePodTarget(standalonePod)
		if !ok {
			t.Fatal("expected standalone Pod target resolved")
		}
		if err := agent.verifyRestorePodOwnerChain(ctx, standalonePod, podTarget, nil, "01aa-snap"); err != nil {
			t.Fatalf("expected nil-sm standalone Pod owner check to succeed without panic, got %v", err)
		}
	})

	t.Run("positive_and_negative_live_owner_verification_across_Job_and_StatefulSet", func(t *testing.T) {
		liveJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "pos-job", Namespace: "default", UID: "uid-pos-job"},
		}
		liveSTS := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "pos-sts", Namespace: "default", UID: "uid-pos-sts"},
		}

		type ownerCase struct {
			podName    string
			apiVersion string
			kind       string
			ownerName  string
			ownerUID   string
			extraLbls  map[string]string
		}
		cases := []ownerCase{
			{podName: "pos-job-0", apiVersion: "batch/v1", kind: "Job", ownerName: "pos-job", ownerUID: "uid-pos-job", extraLbls: map[string]string{"batch.kubernetes.io/job-name": "pos-job"}},
			{podName: "pos-sts-0", apiVersion: "apps/v1", kind: "StatefulSet", ownerName: "pos-sts", ownerUID: "uid-pos-sts", extraLbls: map[string]string{workload.LabelAllowStatefulSet: "true"}},
		}

		var dynObjs []runtime.Object
		var pods []*corev1.Pod
		for _, tc := range cases {
			lbls := map[string]string{workload.LabelEnabled: "true"}
			for k, v := range tc.extraLbls {
				lbls[k] = v
			}
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      tc.podName,
					Namespace: "default",
					UID:       k8stypesUID("uid-" + tc.podName),
					Labels:    lbls,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: tc.apiVersion,
						Kind:       tc.kind,
						Name:       tc.ownerName,
						UID:        k8stypesUID(tc.ownerUID),
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
			}
			pods = append(pods, p)
			tgt, ok := workload.ResolvePodTarget(p)
			if !ok {
				t.Fatalf("ResolvePodTarget failed for %+v", tc)
			}
			dynObjs = append(dynObjs, &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": tgt.HibernautName, "namespace": "default"},
					"spec": map[string]interface{}{
						"workloadKind": tgt.WorkloadKind,
						"workloadName": tgt.WorkloadName,
					},
					"status": map[string]interface{}{
						"phase":          "Migrating",
						"lastSnapshotID": "01aa-snap-ok",
					},
				},
			})
		}

		agent := &HibernautAgent{
			clientset: k8sfake.NewSimpleClientset(liveJob, liveSTS),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...),
			log:       logr.Discard(),
		}

		for i, p := range pods {
			if err := agent.verifyAuthorizedRestoreSnapshot(ctx, p, "01aa-snap-ok"); err != nil {
				t.Fatalf("case %d (%s %s) expected authorized restore snapshot, got %v", i, cases[i].apiVersion, cases[i].kind, err)
			}
			// Forged UID must be rejected across every workload kind and APIVersion!
			badPod := p.DeepCopy()
			badPod.OwnerReferences[0].UID = "uid-forged-mismatch"
			if err := agent.verifyAuthorizedRestoreSnapshot(ctx, badPod, "01aa-snap-ok"); err == nil || !isUnauthorizedRestoreSnapshotError(err) {
				t.Fatalf("case %d (%s %s) expected forged OwnerReference UID rejected, got %v", i, cases[i].apiVersion, cases[i].kind, err)
			}
		}
	})
}

func TestAlpha10JBP01LocalSentinelPrecedesDynamicLookup(t *testing.T) {
	ctx := context.Background()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	origProcRoot := agentProcRootPath
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
		agentProcRootPath = origProcRoot
	})

	kubeletDir := t.TempDir()
	procRoot := t.TempDir()
	hostKubeletPodsDir = kubeletDir
	altHostKubeletPodsDir = ""
	agentProcRootPath = procRoot

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
	var dynGetCalls atomic.Int32
	dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		dynGetCalls.Add(1)
		return true, nil, apierrors.NewServiceUnavailable("apiserver unreachable")
	})

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "jb-pod-0",
			Namespace: "default",
			UID:       "uid-jb-pod-0",
			Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "jb-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "jb-job", UID: "uid-jb-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-jb"}},
		},
	}

	agent := &HibernautAgent{
		rt:        &fakeTestRuntime{pid: 8811},
		dynClient: dynClient,
		log:       logr.Discard(),
	}

	// 1. Kubelet host emptyDir restore-complete sentinel short-circuits BEFORE dynamic Get.
	hostSentinel := filepath.Join(kubeletDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName, podcontract.RestoreCompleteFile)
	if err := os.MkdirAll(filepath.Dir(hostSentinel), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hostSentinel, []byte("PID=123\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	already, err := agent.checkPodAlreadyRestored(ctx, pod)
	if !already || err != nil || dynGetCalls.Load() != 0 {
		t.Fatalf("expected kubelet sentinel to short-circuit with (true, nil) and 0 dynamic Gets, got already=%v err=%v dynGets=%d",
			already, err, dynGetCalls.Load())
	}

	// 2. Container rootfs /proc/<pid>/root/snapshot-control/restore-complete sentinel also short-circuits BEFORE dynamic Get.
	_ = os.Remove(hostSentinel)
	ctrSentinel := filepath.Join(procRoot, strconv.Itoa(8811), "root", podcontract.SnapshotControlMountPath, podcontract.RestoreCompleteFile)
	if err := os.MkdirAll(filepath.Dir(ctrSentinel), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ctrSentinel, []byte("PID=123\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	already2, err2 := agent.checkPodAlreadyRestored(ctx, pod)
	if !already2 || err2 != nil || dynGetCalls.Load() != 0 {
		t.Fatalf("expected container rootfs sentinel to short-circuit with (true, nil) and 0 dynamic Gets, got already=%v err=%v dynGets=%d",
			already2, err2, dynGetCalls.Load())
	}
}

func TestAlpha10BenchA93AndN8GCS1ConfigEventsAndTransports(t *testing.T) {
	ctx := context.Background()

	t.Run("resolveAgentBucketConfig_falls_back_to_GCS_LOCAL_BUCKET_and_rejects_empty", func(t *testing.T) {
		bkt, localBkt, err := resolveAgentBucketConfig("", "regional-bucket-us-central1")
		if err != nil || bkt != "regional-bucket-us-central1" || localBkt != "regional-bucket-us-central1" {
			t.Fatalf("resolveAgentBucketConfig(\"\", local) = (%q, %q, %v), want regional-bucket-us-central1", bkt, localBkt, err)
		}
		bkt2, localBkt2, err2 := resolveAgentBucketConfig("primary-bucket", "regional-bucket-us-central1")
		if err2 != nil || bkt2 != "primary-bucket" || localBkt2 != "regional-bucket-us-central1" {
			t.Fatalf("resolveAgentBucketConfig(primary, local) = (%q, %q, %v)", bkt2, localBkt2, err2)
		}
		if _, _, err3 := resolveAgentBucketConfig("", ""); err3 == nil {
			t.Fatal("expected error when both GCS_BUCKET and GCS_LOCAL_BUCKET are unset")
		}
	})

	t.Run("persistWorkloadState_failure_records_metric_and_rate_limits_warning_event", func(t *testing.T) {
		origInterval := workloadStateSyncEventMinInterval
		t.Cleanup(func() { workloadStateSyncEventMinInterval = origInterval })
		workloadStateSyncEventMinInterval = 10 * time.Minute

		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "gcs write failure", http.StatusForbidden)
		}))
		t.Cleanup(failSrv.Close)
		t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
		gcsClient := gcsstore.NewClient("state-bkt", "hibernaut")
		gcsClient.BaseURL = failSrv.URL

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ws-pod-0",
				Namespace: "default",
				UID:       "uid-ws-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ws-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "ws-job", UID: "uid-ws-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(pod)
		reg := metrics.NewRegistry(false)
		agent := &HibernautAgent{
			nodeName:              "node-ws",
			clientset:             k8sClient,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}),
			gcsClient:             gcsClient,
			metrics:               reg,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}

		agent.persistWorkloadState(ctx, pod, nil, "trainer", "01aa-snap", "state-bkt", "", "", "Migrating")
		agent.persistWorkloadState(ctx, pod, nil, "trainer", "01aa-snap", "state-bkt", "", "", "Migrating")

		mRec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if !strings.Contains(mRec.Body.String(), `hibernaut_workload_state_sync_failures_total{component="agent"} 2`) {
			t.Fatalf("expected hibernaut_workload_state_sync_failures_total{component=\"agent\"} 2, got:\n%s", mRec.Body.String())
		}
		evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		evCount := 0
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed && ev.Type == corev1.EventTypeWarning {
				evCount++
			}
		}
		if evCount != 1 {
			t.Fatalf("expected 1 rate-limited %s Warning Event across back-to-back failures, got %d", events.ReasonWorkloadStateSyncFailed, evCount)
		}

		workloadStateSyncEventMinInterval = time.Millisecond
		time.Sleep(5 * time.Millisecond)
		agent.persistWorkloadState(ctx, pod, nil, "trainer", "01aa-snap", "state-bkt", "", "", "Migrating")
		evList2, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		evCount2 := 0
		for _, ev := range evList2.Items {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed && ev.Type == corev1.EventTypeWarning {
				evCount2++
			}
		}
		if evCount2 != 2 {
			t.Fatalf("expected 2nd %s Warning Event after rate-limit window elapsed, got %d", events.ReasonWorkloadStateSyncFailed, evCount2)
		}
	})

	t.Run("transports", func(t *testing.T) {
		gcsClient := gcsstore.NewClient("startup-bkt", "hibernaut")
		kv := buildAgentGCSStartupLogKV("startup-bkt", "local-bkt", "hibernaut", gcsClient)
		found := false
		var gotTransports int
		for i := 0; i+1 < len(kv); i += 2 {
			if kv[i] == "http_transports" {
				found = true
				gotTransports, _ = kv[i+1].(int)
				break
			}
		}
		if !found || gotTransports != gcsClient.HTTPTransportCount() || gotTransports < 4 {
			t.Fatalf("expected http_transports=%d (>=4) in startup log KV, got found=%v val=%d kv=%v",
				gcsClient.HTTPTransportCount(), found, gotTransports, kv)
		}
	})

	t.Run("persistWorkloadState_decouples_canceled_caller_ctx_and_caps_shutdown_deadline", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ws-pod-cancel",
				Namespace: "default",
				UID:       "uid-ws-pod-cancel",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ws-job-cancel"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "ws-job-cancel", UID: "uid-ws-job-cancel", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(pod)
		reg := metrics.NewRegistry(false)
		agent := &HibernautAgent{
			nodeName:              "node-ws",
			clientset:             k8sClient,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}),
			gcsClient:             gcsClient,
			metrics:               reg,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}

		// 1. Nominal budget is 30s and actually persists verified WorkloadState in GCS (0 sync failures)
		//    even when caller ctx is already canceled.
		if got := agent.persistWorkloadStateTimeout(pod); got != 30*time.Second {
			t.Fatalf("expected 30s nominal persistWorkloadStateTimeout, got %v", got)
		}
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		agent.persistWorkloadState(canceledCtx, pod, nil, "trainer", "02bb-snap", "state-bkt", "", "", "Migrating")
		loadedWS, loadErr := gcsClient.WithNamespace("").LoadWorkloadState(context.Background(), "default/ws-job-cancel")
		if loadErr != nil || loadedWS == nil || loadedWS.LastSnapshotID != "02bb-snap" {
			t.Fatalf("expected verified WorkloadState object persisted in GCS, got ws=%+v err=%v", loadedWS, loadErr)
		}
		mRec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if strings.Contains(mRec.Body.String(), `hibernaut_workload_state_sync_failures_total{component="agent"}`) {
			t.Fatalf("expected 0 WorkloadState sync failures on successful persistence, metrics:\n%s", mRec.Body.String())
		}

		// 2. Active GCE preemption clamps timeout inside remaining shutdown window (with 2s floor).
		agent.preemptionDetectedAt = time.Now().Add(-100 * time.Second) // 110s - 100s - 2s = ~8s
		clamped := agent.persistWorkloadStateTimeout(pod)
		if clamped <= 2*time.Second || clamped > 10*time.Second {
			t.Fatalf("expected clamped preemption persistWorkloadStateTimeout in (2s, 10s], got %v", clamped)
		}
		agent.preemptionDetectedAt = time.Now().Add(-130 * time.Second)
		if floor := agent.persistWorkloadStateTimeout(pod); floor != 2*time.Second {
			t.Fatalf("expected 2s floor when preemption grace is exhausted, got %v", floor)
		}

		// 3. Kubelet shutdown pod DeletionTimestamp (Kubernetes apiserver sets DeletionTimestamp
		//    to the future expiration instant now + DeletionGracePeriodSeconds) clamps cleanly.
		agent.preemptionDetectedAt = time.Time{}
		futureExpiry := metav1.NewTime(time.Now().Add(9 * time.Second))
		graceSec := int64(115) // must NOT be double-added on top of DeletionTimestamp!
		shuttingPod := pod.DeepCopy()
		shuttingPod.Status.Reason = "TerminationByKubelet"
		shuttingPod.DeletionTimestamp = &futureExpiry
		shuttingPod.DeletionGracePeriodSeconds = &graceSec
		podClamped := agent.persistWorkloadStateTimeout(shuttingPod)
		if podClamped <= 2*time.Second || podClamped > 9*time.Second {
			t.Fatalf("expected pod shutdown clamped timeout in (2s, 9s] without double-adding DeletionGracePeriodSeconds, got %v", podClamped)
		}

		expiredTS := metav1.NewTime(time.Now().Add(-1 * time.Second))
		shuttingPod.DeletionTimestamp = &expiredTS
		if expiredFloor := agent.persistWorkloadStateTimeout(shuttingPod); expiredFloor != 2*time.Second {
			t.Fatalf("expected 2s floor when pod DeletionTimestamp has already expired, got %v", expiredFloor)
		}

		// 4. Agent process SIGTERM shutdown window also clamps cleanly.
		agent.processShutdownAt = time.Now().Add(-4 * time.Second) // 12s - 4s - 2s = ~6s
		procClamped := agent.persistWorkloadStateTimeout(pod)
		if procClamped <= 2*time.Second || procClamped > 8*time.Second {
			t.Fatalf("expected agent process shutdown clamped timeout in (2s, 8s], got %v", procClamped)
		}

		// 5. When SaveWorkloadState exceeds persistWorkloadStateTimeout (expired persistCtx),
		//    recordWorkloadStateSyncFailure emits WorkloadStateSyncFailed via a detached 5s context
		//    over a real HTTP kubernetes.Clientset (which enforces ctx.Err() before sending HTTP requests).
		var evMu sync.Mutex
		var capturedEvents []corev1.Event
		k8sEvSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
				var ev corev1.Event
				_ = json.NewDecoder(r.Body).Decode(&ev)
				evMu.Lock()
				capturedEvents = append(capturedEvents, ev)
				evMu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(&ev)
				return
			}
			http.NotFound(w, r)
		}))
		t.Cleanup(k8sEvSrv.Close)
		realK8sClient, kErr := kubernetes.NewForConfig(&rest.Config{
			Host:          k8sEvSrv.URL,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		})
		if kErr != nil {
			t.Fatalf("NewForConfig: %v", kErr)
		}

		stallSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
		}))
		t.Cleanup(stallSrv.Close)
		stallGCS := gcsstore.NewClient("state-bkt", "hibernaut")
		stallGCS.BaseURL = stallSrv.URL
		stallGCS.RetryMaxAttempts = 1
		agent.clientset = realK8sClient
		agent.gcsClient = stallGCS
		agent.processShutdownAt = time.Time{}
		agent.preemptionDetectedAt = time.Now().Add(-130 * time.Second) // 2s persistCtx floor
		agent.lastWorkloadStateEvAt = make(map[string]time.Time)

		agent.persistWorkloadState(context.Background(), pod, nil, "trainer", "03cc-timeout-snap", "state-bkt", "", "", "Migrating")
		evMu.Lock()
		evsSnapshot := slices.Clone(capturedEvents)
		evMu.Unlock()
		foundTimeoutEvent := false
		for _, ev := range evsSnapshot {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed && strings.Contains(ev.Message, "03cc-timeout-snap") {
				foundTimeoutEvent = true
				break
			}
		}
		if !foundTimeoutEvent {
			t.Fatalf("expected WorkloadStateSyncFailed Warning Event delivered via detached 5s context after persistCtx timeout, got events=%+v", evsSnapshot)
		}
	})
}

func k8stypesUID(s string) k8stypes.UID {
	return k8stypes.UID(s)
}
