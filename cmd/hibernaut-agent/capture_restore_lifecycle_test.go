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

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAgentCASPromoteSuspendedHop2AndWatchdogAbortRetention(t *testing.T) {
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

func TestPreemptedRestoreInterruptionsAndCap(t *testing.T) {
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
		if phase != "Resumed" || interruptions != 4 {
			t.Fatalf("expected Resumed with restoreInterruptions=4 preserved before 60s healthy window, got phase=%q interruptions=%d", phase, interruptions)
		}

		// After the 60s healthy post-restore window, ensureRunningStatus zeroes restoreInterruptions.
		livePod, err := agent.clientset.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get restored pod: %v", err)
		}
		healthyAt := time.Now().UTC().Add(-65 * time.Second)
		livePod.Annotations[annRestoreDone] = "true"
		livePod.Annotations[workload.AnnotationRestoredAt] = healthyAt.Format(time.RFC3339Nano)
		agent.mu.Lock()
		if agent.resumedAt == nil {
			agent.resumedAt = make(map[string]time.Time)
		}
		agent.resumedAt[string(livePod.UID)] = healthyAt
		agent.mu.Unlock()
		agent.ensureRunningStatus(ctx, livePod)

		healthySM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "n8-clean", metav1.GetOptions{})
		phase, _, _ = unstructured.NestedString(healthySM.Object, "status", "phase")
		interruptions, _, _ = unstructured.NestedInt64(healthySM.Object, "status", "restoreInterruptions")
		if phase != "Resumed" || interruptions != 0 {
			t.Fatalf("expected Resumed with restoreInterruptions=0 after 60s healthy window, got phase=%q interruptions=%d", phase, interruptions)
		}
	})
}

func TestPrestopQuorumRefreshAndEvictedGuard(t *testing.T) {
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

func TestWorkersAsyncDeferSourceKill(t *testing.T) {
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

func TestAgentPIDIdentityAndCgroupSafety(t *testing.T) {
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

func TestRestoreOwnerChainVerification(t *testing.T) {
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

func TestLocalSentinelPrecedesDynamicLookup(t *testing.T) {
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

func TestAgentConfigEventsAndTransports(t *testing.T) {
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

type promoteEventDeadlineRT struct {
	base http.RoundTripper
	onFn func(r *http.Request)
}

func (rt promoteEventDeadlineRT) RoundTrip(r *http.Request) (*http.Response, error) {
	if rt.onFn != nil {
		rt.onFn(r)
	}
	return rt.base.RoundTrip(r)
}

func TestPromoteCommittedCaptureWorkloadStateOrderingAndEvents(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	makePod := func(jobName, podName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       k8stypesUID("uid-" + podName),
				Labels: map[string]string{
					workload.LabelEnabled:      "true",
					workload.LabelBatchJobName: jobName,
				},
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
	makeSM := func(jobName, podName, snapID string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": jobName, "namespace": "default", "uid": "uid-sm-" + jobName},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"activePod":            podName,
					"currentNode":          "node-1",
					"inProgressSnapshotID": snapID,
					"captureDeadline":      time.Now().Add(90 * time.Second).UTC().Format(time.RFC3339),
				},
			},
		}
	}
	newEventServer := func(t *testing.T, record func(ev corev1.Event), onReq func(r *http.Request), failEventReason string) kubernetes.Interface {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
				var ev corev1.Event
				_ = json.NewDecoder(r.Body).Decode(&ev)
				if failEventReason != "" && ev.Reason == failEventReason {
					http.Error(w, "apiserver unavailable", http.StatusServiceUnavailable)
					return
				}
				record(ev)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(&ev)
				return
			}
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods") {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(&corev1.PodList{})
				return
			}
			http.NotFound(w, r)
		}))
		t.Cleanup(srv.Close)
		cfg := &rest.Config{
			Host:          srv.URL,
			ContentConfig: rest.ContentConfig{ContentType: "application/json"},
		}
		if onReq != nil {
			cfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
				return promoteEventDeadlineRT{base: rt, onFn: onReq}
			}
		}
		cs, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			t.Fatalf("NewForConfig: %v", err)
		}
		return cs
	}

	t.Run("persist_before_SnapshotSaved_and_slow_persist_uses_fresh_5s_ctx", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
		targetURL, err := url.Parse(gcsClient.BaseURL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(targetURL)

		var mu sync.Mutex
		var order []string
		var gotEvents []corev1.Event
		var eventRemaining []time.Duration
		var eventCtxErrs []error

		commitCtx, cancelCommit := context.WithCancel(ctx)
		defer cancelCommit()

		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			isStateUpload := (r.Method == http.MethodPost || r.Method == http.MethodPut) &&
				(strings.Contains(r.URL.RawQuery, "state.json") || strings.Contains(r.URL.Path, "state.json"))
			if isStateUpload {
				// Simulate a slow GCS persist outlasting commitCtx before completing.
				cancelCommit()
				time.Sleep(40 * time.Millisecond)
			}
			proxy.ServeHTTP(w, r)
			if isStateUpload {
				mu.Lock()
				order = append(order, "gcs_state_write")
				mu.Unlock()
			}
		}))
		t.Cleanup(proxySrv.Close)
		gcsClient.BaseURL = proxySrv.URL

		cs := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			order = append(order, "event:"+ev.Reason)
			gotEvents = append(gotEvents, ev)
			mu.Unlock()
		}, func(r *http.Request) {
			if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
				dl, ok := r.Context().Deadline()
				mu.Lock()
				eventCtxErrs = append(eventCtxErrs, r.Context().Err())
				if ok {
					eventRemaining = append(eventRemaining, time.Until(dl))
				} else {
					eventRemaining = append(eventRemaining, -1)
				}
				mu.Unlock()
			}
		}, "")

		pod := makePod("ord-job", "ord-pod-0")
		sm := makeSM("ord-job", "ord-pod-0", "01aa-ord")
		agent := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             cs,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			gcsClient:             gcsClient,
			metrics:               metrics.NewRegistry(false),
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}

		agent.promoteCommittedCapture(commitCtx, pod, "01aa-ord", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-2*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"})

		if commitCtx.Err() == nil {
			t.Fatal("expected commitCtx to be canceled during slow GCS persist")
		}
		mu.Lock()
		gotOrder := slices.Clone(order)
		evs := slices.Clone(gotEvents)
		rems := slices.Clone(eventRemaining)
		cErrs := slices.Clone(eventCtxErrs)
		mu.Unlock()

		writeIdx := slices.Index(gotOrder, "gcs_state_write")
		savedIdx := slices.Index(gotOrder, "event:"+events.ReasonSnapshotSaved)
		suspIdx := slices.Index(gotOrder, "event:"+events.ReasonKueueSuspended)
		if writeIdx < 0 || savedIdx < 0 || suspIdx < 0 || writeIdx >= savedIdx || writeIdx >= suspIdx {
			t.Fatalf("expected gcs_state_write strictly before SnapshotSaved and KueueSuspended, got %v", gotOrder)
		}
		for _, ev := range evs {
			if strings.Contains(ev.Message, "not ready for cross-cluster transfer") {
				t.Fatalf("unexpected non-transferable suffix on synced event %s: %q", ev.Reason, ev.Message)
			}
		}
		if len(rems) == 0 {
			t.Fatal("expected captured event request deadlines")
		}
		for i, rem := range rems {
			if cErrs[i] != nil || rem <= 0 || rem > 5*time.Second {
				t.Fatalf("event %d ctx err=%v remaining=%v, want nil and (0, 5s]", i, cErrs[i], rem)
			}
		}
		ws, lErr := gcsClient.WithNamespace("").LoadWorkloadState(ctx, "default/ord-job")
		if lErr != nil || ws == nil || ws.LastSnapshotID != "01aa-ord" || ws.SnapshotBucket != "state-bkt" {
			t.Fatalf("expected persisted WorkloadState 01aa-ord/state-bkt, got ws=%+v err=%v", ws, lErr)
		}
	})

	t.Run("failed_persist_bypasses_rate_limit_on_newSnapshotCommit_and_precedes_SnapshotSaved", func(t *testing.T) {
		origInterval := workloadStateSyncEventMinInterval
		t.Cleanup(func() { workloadStateSyncEventMinInterval = origInterval })
		workloadStateSyncEventMinInterval = 10 * time.Minute

		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "gcs forbidden", http.StatusForbidden)
		}))
		t.Cleanup(failSrv.Close)
		failGCS := gcsstore.NewClient("state-bkt", "hibernaut")
		failGCS.BaseURL = failSrv.URL
		failGCS.RetryMaxAttempts = 1

		var mu sync.Mutex
		var gotEvents []corev1.Event
		cs := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			gotEvents = append(gotEvents, ev)
			mu.Unlock()
		}, nil, "")

		pod := makePod("fail-job", "fail-pod-0")
		sm := makeSM("fail-job", "fail-pod-0", "02bb-new1")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             cs,
			dynClient:             dyn,
			gcsClient:             failGCS,
			metrics:               metrics.NewRegistry(false),
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}

		countSyncFailFor := func(snap string) int {
			mu.Lock()
			defer mu.Unlock()
			n := 0
			for _, ev := range gotEvents {
				if ev.Reason == events.ReasonWorkloadStateSyncFailed && strings.Contains(ev.Message, snap) {
					n++
				}
			}
			return n
		}
		// Two ordinary maintenance failures: only the first emits WorkloadStateSyncFailed
		// (one Event per involved ObjectRef, e.g. Hibernaut CR and owning Job).
		agent.persistWorkloadState(ctx, pod, nil, "trainer", "01aa-maint", "state-bkt", "", "", "Migrating")
		refsPerEmit := countSyncFailFor("01aa-maint")
		if refsPerEmit == 0 {
			t.Fatal("expected first maintenance failure to emit WorkloadStateSyncFailed")
		}
		agent.persistWorkloadState(ctx, pod, nil, "trainer", "01aa-maint", "state-bkt", "", "", "Migrating")
		if got := countSyncFailFor("01aa-maint"); got != refsPerEmit {
			t.Fatalf("expected second maintenance failure to be rate-limited (%d events), got %d", refsPerEmit, got)
		}

		// New snapshot commit immediately after: must bypass 10m rate limit and emit
		// WorkloadStateSyncFailed strictly before a qualified SnapshotSaved.
		agent.promoteCommittedCapture(ctx, pod, "02bb-new1", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})

		mu.Lock()
		evs := slices.Clone(gotEvents)
		mu.Unlock()
		failIdx, savedIdx := -1, -1
		for i, ev := range evs {
			if failIdx < 0 && ev.Reason == events.ReasonWorkloadStateSyncFailed && strings.Contains(ev.Message, "02bb-new1") {
				failIdx = i
			}
			if savedIdx < 0 && ev.Reason == events.ReasonSnapshotSaved && strings.Contains(ev.Message, "02bb-new1") {
				savedIdx = i
				if !strings.Contains(ev.Message, "not ready for cross-cluster transfer") {
					t.Fatalf("expected SnapshotSaved to mark failed shared sync non-transferable, got %q", ev.Message)
				}
			}
		}
		if failIdx < 0 || savedIdx < 0 || failIdx >= savedIdx {
			t.Fatalf("expected unsuppressed WorkloadStateSyncFailed before SnapshotSaved, failIdx=%d savedIdx=%d", failIdx, savedIdx)
		}

		// A second newSnapshotCommit failure also bypasses the rate limit, while a following
		// ordinary maintenance failure remains suppressed.
		agent.persistWorkloadStateWithOptions(ctx, pod, nil, "trainer", "03cc-new2", "state-bkt", "", "", "Migrating", workloadStatePersistOpts{
			newSnapshotCommit: true,
		})
		if got := countSyncFailFor("03cc-new2"); got != refsPerEmit {
			t.Fatalf("expected unsuppressed WorkloadStateSyncFailed (%d events) for second newSnapshotCommit, got %d", refsPerEmit, got)
		}
		agent.persistWorkloadState(ctx, pod, nil, "trainer", "04dd-maint", "state-bkt", "", "", "Migrating")
		if got := countSyncFailFor("04dd-maint"); got != 0 {
			t.Fatalf("expected ordinary maintenance failure after newSnapshotCommit to stay rate-limited, got %d", got)
		}

		// Even if WorkloadStateSyncFailed is dropped by the apiserver, SnapshotSaved still
		// marks the failed shared-state sync as not ready for cross-cluster transfer.
		dropPod := makePod("drop-job", "drop-pod-0")
		dropSM := makeSM("drop-job", "drop-pod-0", "04ee-drop")
		var dropEvents []corev1.Event
		dropCS := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			dropEvents = append(dropEvents, ev)
			mu.Unlock()
		}, nil, events.ReasonWorkloadStateSyncFailed)
		dropAgent := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             dropCS,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dropSM),
			gcsClient:             failGCS,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		dropAgent.promoteCommittedCapture(ctx, dropPod, "04ee-drop", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		mu.Lock()
		dEvs := slices.Clone(dropEvents)
		mu.Unlock()
		sawDropSaved := false
		for _, ev := range dEvs {
			if ev.Reason == events.ReasonSnapshotSaved {
				sawDropSaved = true
				if !strings.Contains(ev.Message, "not ready for cross-cluster transfer") {
					t.Fatalf("expected qualified SnapshotSaved when sync-failure event was dropped, got %q", ev.Message)
				}
			}
		}
		if !sawDropSaved {
			t.Fatal("expected local SnapshotSaved even when WorkloadStateSyncFailed event was dropped")
		}

		// Local-only (no gcsClient / no shared state) preserves unqualified SnapshotSaved.
		localPod := makePod("local-job", "local-pod-0")
		localSM := makeSM("local-job", "local-pod-0", "05ee-local")
		var localEvents []corev1.Event
		localCS := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			localEvents = append(localEvents, ev)
			mu.Unlock()
		}, nil, "")
		localAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: localCS,
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, localSM),
			log:       logr.Discard(),
		}
		localAgent.promoteCommittedCapture(ctx, localPod, "05ee-local", "local-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		mu.Lock()
		lEvs := slices.Clone(localEvents)
		mu.Unlock()
		sawLocalSaved := false
		for _, ev := range lEvs {
			if ev.Reason == events.ReasonWorkloadStateSyncFailed {
				t.Fatalf("unexpected WorkloadStateSyncFailed without shared state: %+v", ev)
			}
			if ev.Reason == events.ReasonSnapshotSaved {
				sawLocalSaved = true
				if strings.Contains(ev.Message, "not ready for cross-cluster transfer") {
					t.Fatalf("expected unqualified local SnapshotSaved, got %q", ev.Message)
				}
			}
		}
		if !sawLocalSaved {
			t.Fatal("expected SnapshotSaved when no shared state applies")
		}
	})

	t.Run("deleted_CR_persists_before_SnapshotSaved_and_suppresses_on_sync_failure", func(t *testing.T) {
		// (a) Deleted mirror CR + successful GCS persist emits SnapshotSaved after state.json write.
		gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
		targetURL, err := url.Parse(gcsClient.BaseURL)
		if err != nil {
			t.Fatal(err)
		}
		proxy := httputil.NewSingleHostReverseProxy(targetURL)
		var mu sync.Mutex
		var order []string
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			isStateUpload := (r.Method == http.MethodPost || r.Method == http.MethodPut) &&
				(strings.Contains(r.URL.RawQuery, "state.json") || strings.Contains(r.URL.Path, "state.json"))
			proxy.ServeHTTP(w, r)
			if isStateUpload {
				mu.Lock()
				order = append(order, "gcs_state_write")
				mu.Unlock()
			}
		}))
		t.Cleanup(proxySrv.Close)
		gcsClient.BaseURL = proxySrv.URL

		csOK := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			order = append(order, "event:"+ev.Reason)
			mu.Unlock()
		}, nil, "")
		podOK := makePod("del-ok-job", "del-ok-pod-0")
		agentOK := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             csOK,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			gcsClient:             gcsClient,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		agentOK.promoteCommittedCapture(ctx, podOK, "06ff-del-ok", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"})
		mu.Lock()
		gotOrder := slices.Clone(order)
		mu.Unlock()
		if wIdx, sIdx := slices.Index(gotOrder, "gcs_state_write"), slices.Index(gotOrder, "event:"+events.ReasonSnapshotSaved); wIdx < 0 || sIdx < 0 || wIdx >= sIdx {
			t.Fatalf("deleted CR success: expected gcs_state_write before SnapshotSaved, got %v", gotOrder)
		}

		// (b) Deleted mirror CR + failed GCS persist emits WorkloadStateSyncFailed and omits SnapshotSaved/KueueSuspended.
		failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "gcs forbidden", http.StatusForbidden)
		}))
		t.Cleanup(failSrv.Close)
		failGCS := gcsstore.NewClient("state-bkt", "hibernaut")
		failGCS.BaseURL = failSrv.URL
		failGCS.RetryMaxAttempts = 1
		var failReasons []string
		csFail := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			failReasons = append(failReasons, ev.Reason)
			mu.Unlock()
		}, nil, "")
		podFail := makePod("del-fail-job", "del-fail-pod-0")
		agentFail := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             csFail,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			gcsClient:             failGCS,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		agentFail.promoteCommittedCapture(ctx, podFail, "07aa-del-fail", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"})
		mu.Lock()
		gotFail := slices.Clone(failReasons)
		mu.Unlock()
		if !slices.Contains(gotFail, events.ReasonWorkloadStateSyncFailed) ||
			slices.Contains(gotFail, events.ReasonSnapshotSaved) ||
			slices.Contains(gotFail, events.ReasonKueueSuspended) {
			t.Fatalf("deleted CR failure: expected only WorkloadStateSyncFailed (no SnapshotSaved/KueueSuspended), got %v", gotFail)
		}
	})

	t.Run("slow_persist_disown_and_beforeDelete_use_bounded_fresh_ctx", func(t *testing.T) {
		type ctxObs struct {
			err         error
			hasDeadline bool
			remaining   time.Duration
		}
		newEventAndPodServer := func(t *testing.T, initialPod *corev1.Pod, onReq func(r *http.Request)) (kubernetes.Interface, *atomic.Int32) {
			t.Helper()
			var podMu sync.Mutex
			curPod := initialPod.DeepCopy()
			var deleteHits atomic.Int32
			podPath := "/api/v1/namespaces/" + initialPod.Namespace + "/pods/" + initialPod.Name
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
					var ev corev1.Event
					_ = json.NewDecoder(r.Body).Decode(&ev)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(&ev)
					return
				}
				if r.URL.Path == podPath {
					w.Header().Set("Content-Type", "application/json")
					switch r.Method {
					case http.MethodGet:
						podMu.Lock()
						cp := curPod.DeepCopy()
						podMu.Unlock()
						_ = json.NewEncoder(w).Encode(cp)
						return
					case http.MethodPut, http.MethodPatch:
						var next corev1.Pod
						_ = json.NewDecoder(r.Body).Decode(&next)
						podMu.Lock()
						curPod = next.DeepCopy()
						podMu.Unlock()
						_ = json.NewEncoder(w).Encode(&next)
						return
					case http.MethodDelete:
						deleteHits.Add(1)
						_ = json.NewEncoder(w).Encode(&metav1.Status{Status: metav1.StatusSuccess})
						return
					}
				}
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods") {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(&corev1.PodList{})
					return
				}
				http.NotFound(w, r)
			}))
			t.Cleanup(srv.Close)
			cfg := &rest.Config{
				Host:          srv.URL,
				ContentConfig: rest.ContentConfig{ContentType: "application/json"},
				WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
					return promoteEventDeadlineRT{base: rt, onFn: onReq}
				},
			}
			cs, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				t.Fatalf("NewForConfig: %v", err)
			}
			return cs, &deleteHits
		}
		newSlowCancelingGCS := func(t *testing.T, cancelCommit context.CancelFunc) *gcsstore.Client {
			t.Helper()
			gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
			targetURL, err := url.Parse(gcsClient.BaseURL)
			if err != nil {
				t.Fatal(err)
			}
			proxy := httputil.NewSingleHostReverseProxy(targetURL)
			proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				isStateUpload := (r.Method == http.MethodPost || r.Method == http.MethodPut) &&
					(strings.Contains(r.URL.RawQuery, "state.json") || strings.Contains(r.URL.Path, "state.json"))
				if isStateUpload {
					cancelCommit()
					time.Sleep(30 * time.Millisecond)
				}
				proxy.ServeHTTP(w, r)
			}))
			t.Cleanup(proxySrv.Close)
			gcsClient.BaseURL = proxySrv.URL
			return gcsClient
		}

		for _, tc := range []struct {
			name        string
			withHook    bool
			outerBudget time.Duration
		}{
			{name: "without_beforeDelete", withHook: false},
			{name: "with_beforeDelete", withHook: true},
			{name: "capped_by_tighter_live_outer", withHook: true, outerBudget: 2 * time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				outerCtx := ctx
				var cancelOuter context.CancelFunc
				if tc.outerBudget > 0 {
					outerCtx, cancelOuter = context.WithTimeout(ctx, tc.outerBudget)
					defer cancelOuter()
				}
				commitCtx, cancelCommit := context.WithCancel(context.WithoutCancel(outerCtx))
				defer cancelCommit()
				promoteCtx := withPostPersistOuterContext(commitCtx, outerCtx)

				gcsClient := newSlowCancelingGCS(t, cancelCommit)
				pod := makePod("disown-"+tc.name, "disown-pod-0")
				sm := makeSM("disown-"+tc.name, "disown-pod-0", "08aa-disown")
				podPath := "/api/v1/namespaces/" + pod.Namespace + "/pods/" + pod.Name

				var mu sync.Mutex
				var evObs, delObs []ctxObs
				cs, deleteHits := newEventAndPodServer(t, pod, func(r *http.Request) {
					dl, ok := r.Context().Deadline()
					obs := ctxObs{err: r.Context().Err(), hasDeadline: ok}
					if ok {
						obs.remaining = time.Until(dl)
					}
					mu.Lock()
					defer mu.Unlock()
					if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
						evObs = append(evObs, obs)
					} else if r.Method == http.MethodDelete && r.URL.Path == podPath {
						delObs = append(delObs, obs)
					}
				})

				agent := &HibernautAgent{
					cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:              "node-1",
					clientset:             cs,
					dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
					gcsClient:             gcsClient,
					lastWorkloadStateEvAt: make(map[string]time.Time),
					log:                   logr.Discard(),
				}

				var hookCalled bool
				var hookObs ctxObs
				var hook func(context.Context) bool
				if tc.withHook {
					hook = func(hookCtx context.Context) bool {
						hookCalled = true
						dl, ok := hookCtx.Deadline()
						hookObs = ctxObs{err: hookCtx.Err(), hasDeadline: ok}
						if ok {
							hookObs.remaining = time.Until(dl)
						}
						return true
					}
				}

				var podDeleted bool
				skipped, _ := agent.promoteCommittedCaptureDetailed(promoteCtx, pod, "08aa-disown", "state-bkt", "", "", "", "", "trainer",
					time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
					captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
					nil, nil, hook, &podDeleted)
				if commitCtx.Err() == nil {
					t.Fatal("expected commitCtx to be canceled during slow GCS persist")
				}
				if skipped || !podDeleted || deleteHits.Load() != 1 {
					t.Fatalf("expected pod deleted once, got skipped=%v podDeleted=%v deleteHits=%d", skipped, podDeleted, deleteHits.Load())
				}

				maxEv := 5 * time.Second
				maxHook := gangFinishCommittedBeforeDeleteTimeout
				maxDel := 10 * time.Second
				if tc.outerBudget > 0 {
					maxEv = tc.outerBudget
					maxHook = tc.outerBudget
					maxDel = tc.outerBudget
				}
				mu.Lock()
				gotEv := slices.Clone(evObs)
				gotDel := slices.Clone(delObs)
				mu.Unlock()
				if len(gotEv) == 0 {
					t.Fatal("expected at least one event request")
				}
				for i, o := range gotEv {
					if o.err != nil || !o.hasDeadline || o.remaining <= 0 || o.remaining > maxEv {
						t.Fatalf("event %d obs=%+v, want live deadline in (0, %v]", i, o, maxEv)
					}
				}
				if tc.withHook {
					if !hookCalled {
						t.Fatal("expected beforeDelete hook to be called")
					}
					if hookObs.err != nil || !hookObs.hasDeadline || hookObs.remaining <= 0 || hookObs.remaining > maxHook {
						t.Fatalf("hook obs=%+v, want live deadline in (0, %v]", hookObs, maxHook)
					}
				}
				if len(gotDel) != 1 || gotDel[0].err != nil || !gotDel[0].hasDeadline || gotDel[0].remaining <= 0 || gotDel[0].remaining > maxDel {
					t.Fatalf("delete obs=%+v, want single live deadline in (0, %v]", gotDel, maxDel)
				}
			})
		}

		t.Run("exhausted_hard_shutdown_and_gang_cut_deadlines", func(t *testing.T) {
			pod := makePod("exhaust-job", "exhaust-pod-0")
			sm := makeSM("exhaust-job", "exhaust-pod-0", "08bb-exhaust")
			cs, deleteHits := newEventAndPodServer(t, pod, nil)
			agent := &HibernautAgent{
				cfg:               &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:          "node-1",
				clientset:         cs,
				dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
				processShutdownAt: time.Now().Add(-agentProcessShutdownPersistBudget - time.Second),
				log:               logr.Discard(),
			}

			delCtx, cancelDel := agent.boundedPostPersistContext(ctx, ctx, pod, 10*time.Second)
			defer cancelDel()
			if !errors.Is(delCtx.Err(), context.DeadlineExceeded) {
				t.Fatalf("expected exhausted hard shutdown deadline on boundedPostPersistContext, got %v", delCtx.Err())
			}

			var hookErr error
			var hookCalled bool
			var podDeleted bool
			_, _ = agent.promoteCommittedCaptureDetailed(ctx, pod, "08bb-exhaust", "local-bkt", "", "", "", "", "trainer",
				time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
				captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"},
				nil, nil, func(hookCtx context.Context) bool {
					hookCalled = true
					hookErr = hookCtx.Err()
					return true
				}, &podDeleted)
			if !hookCalled || !errors.Is(hookErr, context.DeadlineExceeded) {
				t.Fatalf("expected beforeDelete to observe DeadlineExceeded, called=%v err=%v", hookCalled, hookErr)
			}
			if podDeleted || deleteHits.Load() != 0 {
				t.Fatalf("expected expired shutdown deadline to prevent pod delete, podDeleted=%v deleteHits=%d", podDeleted, deleteHits.Load())
			}

			// Past gang cut directive deadline must also clamp gangBeforeDeleteHook and withDeadlineContext.
			var reportCtxErr error
			var reportCalls atomic.Int32
			sess := &gangCutSession{
				mgr: &gangManager{
					agent: agent,
					reportFn: func(rCtx context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
						reportCalls.Add(1)
						reportCtxErr = rCtx.Err()
						return gang.RPCResponse{}, 0, rCtx.Err()
					},
				},
				st: &gangPodState{
					directive: &gang.Directive{
						Gen:          3,
						Phase:        gang.PhaseCutting,
						DeadlineUnix: time.Now().Add(-5 * time.Second).Unix(),
					},
				},
				pod:    pod,
				cutGen: 3,
			}
			cutCtx, cancelCut := sess.withDeadlineContext(ctx)
			defer cancelCut()
			if !errors.Is(cutCtx.Err(), context.DeadlineExceeded) {
				t.Fatalf("expected expired cutCtx, got %v", cutCtx.Err())
			}
			if gangBeforeDeleteHook(sess, "08bb-exhaust")(ctx) {
				t.Fatal("expected gangBeforeDeleteHook to return false on expired cut deadline")
			}
			if reportCalls.Load() != 1 || !errors.Is(reportCtxErr, context.DeadlineExceeded) {
				t.Fatalf("expected single report call with DeadlineExceeded, calls=%d err=%v", reportCalls.Load(), reportCtxErr)
			}
		})

		newDelayedPodServer := func(t *testing.T, initialPod *corev1.Pod, deleteDelay func() time.Duration, onReq func(r *http.Request)) (kubernetes.Interface, *atomic.Int32) {
			t.Helper()
			var podMu sync.Mutex
			curPod := initialPod.DeepCopy()
			var deleteCompleted atomic.Int32
			podPath := "/api/v1/namespaces/" + initialPod.Namespace + "/pods/" + initialPod.Name
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
					var ev corev1.Event
					_ = json.NewDecoder(r.Body).Decode(&ev)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusCreated)
					_ = json.NewEncoder(w).Encode(&ev)
					return
				}
				if r.URL.Path == podPath {
					w.Header().Set("Content-Type", "application/json")
					switch r.Method {
					case http.MethodGet:
						podMu.Lock()
						cp := curPod.DeepCopy()
						podMu.Unlock()
						_ = json.NewEncoder(w).Encode(cp)
						return
					case http.MethodPut, http.MethodPatch:
						var next corev1.Pod
						_ = json.NewDecoder(r.Body).Decode(&next)
						podMu.Lock()
						curPod = next.DeepCopy()
						podMu.Unlock()
						_ = json.NewEncoder(w).Encode(&next)
						return
					case http.MethodDelete:
						if deleteDelay != nil {
							if d := deleteDelay(); d > 0 {
								select {
								case <-time.After(d):
								case <-r.Context().Done():
									return
								}
							}
						}
						deleteCompleted.Add(1)
						_ = json.NewEncoder(w).Encode(&metav1.Status{Status: metav1.StatusSuccess})
						return
					}
				}
				if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pods") {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(&corev1.PodList{})
					return
				}
				http.NotFound(w, r)
			}))
			t.Cleanup(srv.Close)
			cfg := &rest.Config{
				Host:          srv.URL,
				ContentConfig: rest.ContentConfig{ContentType: "application/json"},
				WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
					return promoteEventDeadlineRT{base: rt, onFn: onReq}
				},
			}
			cs, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				t.Fatalf("NewForConfig: %v", err)
			}
			return cs, &deleteCompleted
		}

		t.Run("gang_cut_expired_5s_ago_reports_then_deletes", func(t *testing.T) {
			for _, salvaged := range []bool{false, true} {
				label := "normal"
				if salvaged {
					label = "salvaged"
				}
				t.Run(label, func(t *testing.T) {
					pod := makePod("exp5-"+label, "exp5-pod-0")
					sm := makeSM("exp5-"+label, "exp5-pod-0", "08cc-"+label)
					podPath := "/api/v1/namespaces/" + pod.Namespace + "/pods/" + pod.Name
					var (
						mu          sync.Mutex
						order       []string
						trailingObs ctxObs
						delObs      []ctxObs
					)
					cs, deleteHits := newEventAndPodServer(t, pod, func(r *http.Request) {
						if r.Method == http.MethodDelete && r.URL.Path == podPath {
							dl, ok := r.Context().Deadline()
							obs := ctxObs{err: r.Context().Err(), hasDeadline: ok}
							if ok {
								obs.remaining = time.Until(dl)
							}
							mu.Lock()
							order = append(order, "http_delete")
							delObs = append(delObs, obs)
							mu.Unlock()
						}
					})
					var gcsClient *gcsstore.Client
					if salvaged {
						gcsClient, _ = newFakeAgentGCS(t, "state-bkt", "hibernaut")
						seedAgentCommittedSnapshot(t, gcsClient, "default", "08cc-"+label, "trainer", 16)
					}
					agent := &HibernautAgent{
						cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
						nodeName:              "node-1",
						clientset:             cs,
						dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
						gcsClient:             gcsClient,
						lastWorkloadStateEvAt: make(map[string]time.Time),
						log:                   logr.Discard(),
					}
					sess := &gangCutSession{
						mgr: &gangManager{
							agent: agent,
							reportFn: func(rCtx context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
								if req.State != gang.MemberCommitted {
									t.Errorf("unexpected report state %v", req.State)
								}
								if err := rCtx.Err(); err != nil {
									mu.Lock()
									order = append(order, "hook_expired")
									mu.Unlock()
									return gang.RPCResponse{}, 0, err
								}
								dl, ok := rCtx.Deadline()
								mu.Lock()
								order = append(order, "trailing_report")
								trailingObs = ctxObs{hasDeadline: ok, remaining: time.Until(dl)}
								mu.Unlock()
								return gang.RPCResponse{OK: true}, http.StatusOK, nil
							},
						},
						st: &gangPodState{
							directive: &gang.Directive{
								Gen:          3,
								Phase:        gang.PhaseCutting,
								DeadlineUnix: time.Now().Add(-5 * time.Second).Unix(),
							},
						},
						pod:    pod,
						cutGen: 3,
					}
					intent := captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"}
					if salvaged {
						failCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
						defer cancelFail()
						if !agent.handleFailedCheckpointOrUploadWithGang(withPostPersistOuterContext(failCtx, ctx), pod, "08cc-"+label, "state-bkt", "", "", "", "", "", "trainer", "cid-1", nil, true, time.Now().Add(-time.Second), intent, errors.New("late upload err"), nil, nil, sess) {
							t.Fatal("expected salvaged commit to return true")
						}
					} else {
						var podDeleted bool
						skipped, _ := agent.promoteCommittedCaptureDetailed(ctx, pod, "08cc-"+label, "state-bkt", "", "", "", "", "trainer",
							time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "", intent, nil, nil, gangBeforeDeleteHook(sess, "08cc-"+label), &podDeleted)
						if !skipped || podDeleted {
							t.Fatalf("expected expired pre-delete hook to skip delete, skipped=%v podDeleted=%v", skipped, podDeleted)
						}
						committed, _, retryDeleted := agent.finishGangPostPersistCommit(ctx, pod, sess, "08cc-"+label, skipped)
						if !committed || !retryDeleted {
							t.Fatalf("expected trailing commit and delete, committed=%v retryDeleted=%v", committed, retryDeleted)
						}
					}
					mu.Lock()
					gotOrder := slices.Clone(order)
					gotTrail := trailingObs
					gotDel := slices.Clone(delObs)
					mu.Unlock()
					wantOrder := []string{"hook_expired", "trailing_report", "http_delete"}
					if !slices.Equal(gotOrder, wantOrder) || deleteHits.Load() != 1 {
						t.Fatalf("order=%v deleteHits=%d, want %v and 1", gotOrder, deleteHits.Load(), wantOrder)
					}
					if !gotTrail.hasDeadline || gotTrail.remaining <= 10*time.Second || gotTrail.remaining > 15*time.Second {
						t.Fatalf("trailing report obs=%+v, want unclamped deadline in (10s, 15s]", gotTrail)
					}
					if len(gotDel) != 1 || gotDel[0].err != nil || !gotDel[0].hasDeadline || gotDel[0].remaining <= 5*time.Second || gotDel[0].remaining > 10*time.Second {
						t.Fatalf("delete obs=%+v, want unclamped deadline in (5s, 10s]", gotDel)
					}
				})
			}
		})

		t.Run("gang_cut_report_accepted_before_deadline_delete_completes", func(t *testing.T) {
			dlUnix := time.Now().Unix() + 1
			if time.Until(time.Unix(dlUnix, 0)) < 500*time.Millisecond {
				dlUnix++
			}
			pod := makePod("near-dl-job", "near-dl-pod-0")
			sm := makeSM("near-dl-job", "near-dl-pod-0", "08dd-near")
			podPath := "/api/v1/namespaces/" + pod.Namespace + "/pods/" + pod.Name
			var (
				mu     sync.Mutex
				delObs []ctxObs
			)
			cs, deleteCompleted := newDelayedPodServer(t, pod, func() time.Duration {
				return max(time.Until(time.Unix(dlUnix, 0))+150*time.Millisecond, 50*time.Millisecond)
			}, func(r *http.Request) {
				if r.Method == http.MethodDelete && r.URL.Path == podPath {
					dl, ok := r.Context().Deadline()
					mu.Lock()
					delObs = append(delObs, ctxObs{err: r.Context().Err(), hasDeadline: ok, remaining: time.Until(dl)})
					mu.Unlock()
				}
			})
			agent := &HibernautAgent{
				cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:              "node-1",
				clientset:             cs,
				dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
				lastWorkloadStateEvAt: make(map[string]time.Time),
				log:                   logr.Discard(),
			}
			var acceptedBefore atomic.Bool
			sess := &gangCutSession{
				mgr: &gangManager{
					agent: agent,
					reportFn: func(rCtx context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
						if err := rCtx.Err(); err != nil {
							return gang.RPCResponse{}, 0, err
						}
						acceptedBefore.Store(time.Now().Before(time.Unix(dlUnix, 0)))
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					},
				},
				st: &gangPodState{
					directive: &gang.Directive{Gen: 4, Phase: gang.PhaseCutting, DeadlineUnix: dlUnix},
				},
				pod:    pod,
				cutGen: 4,
			}
			var podDeleted bool
			skipped, _ := agent.promoteCommittedCaptureDetailed(ctx, pod, "08dd-near", "state-bkt", "", "", "", "", "trainer",
				time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
				captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
				nil, nil, gangBeforeDeleteHook(sess, "08dd-near"), &podDeleted)
			if !acceptedBefore.Load() || skipped || !podDeleted || deleteCompleted.Load() != 1 {
				t.Fatalf("acceptedBefore=%v skipped=%v podDeleted=%v deleteCompleted=%d",
					acceptedBefore.Load(), skipped, podDeleted, deleteCompleted.Load())
			}
			if !time.Now().After(time.Unix(dlUnix, 0)) {
				t.Fatal("expected delete to finish after gang cut DeadlineUnix")
			}
			mu.Lock()
			gotDel := slices.Clone(delObs)
			mu.Unlock()
			if len(gotDel) != 1 || gotDel[0].err != nil || !gotDel[0].hasDeadline || gotDel[0].remaining <= 5*time.Second || gotDel[0].remaining > 10*time.Second {
				t.Fatalf("delete obs=%+v, want unclamped deadline in (5s, 10s]", gotDel)
			}
		})

		t.Run("salvaged_commit_400ms_fail_ctx_vs_700ms_delete", func(t *testing.T) {
			for _, withGang := range []bool{false, true} {
				label := "single"
				if withGang {
					label = "gang_retry_delete"
				}
				t.Run(label, func(t *testing.T) {
					pod := makePod("salv-"+label, "salv-pod-0")
					sm := makeSM("salv-"+label, "salv-pod-0", "08ee-"+label)
					podPath := "/api/v1/namespaces/" + pod.Namespace + "/pods/" + pod.Name
					gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
					seedAgentCommittedSnapshot(t, gcsClient, "default", "08ee-"+label, "trainer", 16)
					var (
						mu       sync.Mutex
						delObs   []ctxObs
						trailObs []ctxObs
					)
					cs, deleteCompleted := newDelayedPodServer(t, pod, func() time.Duration {
						return 700 * time.Millisecond
					}, func(r *http.Request) {
						if r.Method == http.MethodDelete && r.URL.Path == podPath {
							dl, ok := r.Context().Deadline()
							mu.Lock()
							delObs = append(delObs, ctxObs{err: r.Context().Err(), hasDeadline: ok, remaining: time.Until(dl)})
							mu.Unlock()
						}
					})
					agent := &HibernautAgent{
						cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
						nodeName:              "node-1",
						clientset:             cs,
						dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
						gcsClient:             gcsClient,
						lastWorkloadStateEvAt: make(map[string]time.Time),
						log:                   logr.Discard(),
					}
					var sess *gangCutSession
					if withGang {
						sess = &gangCutSession{
							mgr: &gangManager{
								agent: agent,
								reportFn: func(rCtx context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
									if err := rCtx.Err(); err != nil {
										return gang.RPCResponse{}, 0, err
									}
									dl, ok := rCtx.Deadline()
									mu.Lock()
									trailObs = append(trailObs, ctxObs{hasDeadline: ok, remaining: time.Until(dl)})
									mu.Unlock()
									return gang.RPCResponse{OK: true}, http.StatusOK, nil
								},
							},
							st: &gangPodState{
								directive: &gang.Directive{
									Gen:          5,
									Phase:        gang.PhaseCutting,
									DeadlineUnix: time.Now().Add(-5 * time.Second).Unix(),
								},
							},
							pod:    pod,
							cutGen: 5,
						}
					}
					failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 400*time.Millisecond)
					defer cancelFail()
					intent := captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"}
					recovered := agent.handleFailedCheckpointOrUploadWithGang(
						withPostPersistOuterContext(failStatusCtx, ctx),
						pod, "08ee-"+label, "state-bkt", "", "", "", "", "", "trainer", "cid-1",
						nil, true, time.Now().Add(-time.Second), intent, errors.New("upload timeout"), nil, nil, sess,
					)
					if !recovered || deleteCompleted.Load() != 1 {
						t.Fatalf("expected salvaged 700ms delete to complete, recovered=%v deleteCompleted=%d", recovered, deleteCompleted.Load())
					}
					if !errors.Is(failStatusCtx.Err(), context.DeadlineExceeded) {
						t.Fatalf("expected 400ms failStatusCtx to expire during 700ms delete, got %v", failStatusCtx.Err())
					}
					mu.Lock()
					gotDel := slices.Clone(delObs)
					gotTrail := slices.Clone(trailObs)
					mu.Unlock()
					if len(gotDel) != 1 || gotDel[0].err != nil || !gotDel[0].hasDeadline || gotDel[0].remaining <= 5*time.Second || gotDel[0].remaining > 10*time.Second {
						t.Fatalf("delete obs=%+v, want outer-bounded deadline in (5s, 10s]", gotDel)
					}
					if withGang && (len(gotTrail) != 1 || !gotTrail[0].hasDeadline || gotTrail[0].remaining <= 5*time.Second || gotTrail[0].remaining > 15*time.Second) {
						t.Fatalf("trailing FinishCommitted obs=%+v, want outer-bounded deadline in (5s, 15s]", gotTrail)
					}
				})
			}

			// Direct finishGangCommittedCaptureDetailed also unwraps postPersistOuterContext(ctx).
			pod := makePod("salv-direct", "salv-direct-0")
			podPath := "/api/v1/namespaces/" + pod.Namespace + "/pods/" + pod.Name
			var (
				mu     sync.Mutex
				delObs []ctxObs
			)
			cs, deleteHits := newEventAndPodServer(t, pod, func(r *http.Request) {
				if r.Method == http.MethodDelete && r.URL.Path == podPath {
					dl, ok := r.Context().Deadline()
					mu.Lock()
					delObs = append(delObs, ctxObs{err: r.Context().Err(), hasDeadline: ok, remaining: time.Until(dl)})
					mu.Unlock()
				}
			})
			agent := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:  "node-1",
				clientset: cs,
				log:       logr.Discard(),
			}
			shortCtx, cancelShort := context.WithTimeout(ctx, 400*time.Millisecond)
			defer cancelShort()
			_, _, deleted := agent.finishGangCommittedCaptureDetailed(withPostPersistOuterContext(shortCtx, ctx), ctx, nil, pod, "08ee-d", true)
			if !deleted || deleteHits.Load() != 1 {
				t.Fatalf("expected direct delete, deleted=%v hits=%d", deleted, deleteHits.Load())
			}
			mu.Lock()
			gotDel := slices.Clone(delObs)
			mu.Unlock()
			if len(gotDel) != 1 || gotDel[0].remaining <= 5*time.Second {
				t.Fatalf("expected unwrapped outer deadline > 5s, got %+v", gotDel)
			}
		})

		t.Run("pending_stop_unfloored_and_bounded_sync_warning", func(t *testing.T) {
			pod := makePod("pstop-job", "pstop-pod-0")
			sm := makeSM("pstop-job", "pstop-pod-0", "08ff-pstop")
			fixedNow := time.Date(2026, 12, 27, 1, 0, 0, 0, time.UTC)

			var (
				mu    sync.Mutex
				evObs []ctxObs
			)
			cs, _ := newEventAndPodServer(t, pod, func(r *http.Request) {
				if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/events") {
					dl, ok := r.Context().Deadline()
					mu.Lock()
					evObs = append(evObs, ctxObs{err: r.Context().Err(), hasDeadline: ok, remaining: time.Until(dl)})
					mu.Unlock()
				}
			})
			resetObs := func() []ctxObs {
				mu.Lock()
				defer mu.Unlock()
				out := slices.Clone(evObs)
				evObs = nil
				return out
			}

			agent := &HibernautAgent{
				cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:               "node-1",
				clientset:              cs,
				flexNowFn:              func() time.Time { return fixedNow },
				shutdownDetailsPending: true,
				shutdownMaxDuration:    60 * time.Second,
				shutdownRequestTime:    fixedNow.Add(-65 * time.Second),
				lastWorkloadStateEvAt:  make(map[string]time.Time),
				log:                    logr.Discard(),
			}

			// Exhausted PENDING_STOP: no 5s floor, while activePendingStopCaptureBudget stays 5s.
			if dl, ok := agent.activePendingStopDeadline(fixedNow); !ok || !dl.Equal(fixedNow.Add(-5*time.Second)) {
				t.Fatalf("exhausted activePendingStopDeadline = (%v, %v), want (%v, true)", dl, ok, fixedNow.Add(-5*time.Second))
			}
			if b, ok := agent.activePendingStopCaptureBudget(); !ok || b != minPendingStopCaptureBudget {
				t.Fatalf("activePendingStopCaptureBudget = (%v, %v), want (%v, true)", b, ok, minPendingStopCaptureBudget)
			}
			exCtx, cancelEx := agent.boundedPostPersistContext(ctx, ctx, pod, 10*time.Second)
			cancelEx()
			if !errors.Is(exCtx.Err(), context.DeadlineExceeded) {
				t.Fatalf("expected DeadlineExceeded on exhausted PENDING_STOP, got %v", exCtx.Err())
			}
			agent.recordWorkloadStateSyncFailure(ctx, pod, sm, "default/pstop-job", "08ff-pstop", errors.New("boom"), true)
			for _, o := range resetObs() {
				if !errors.Is(o.err, context.DeadlineExceeded) {
					t.Fatalf("expected expired sync warning ctx on exhausted PENDING_STOP, got %+v", o)
				}
			}

			// Sub-5s PENDING_STOP (2s remaining): no 5s floor and no 10s safety margin.
			agent.shutdownRequestTime = fixedNow.Add(-58 * time.Second)
			subCtx, cancelSub := agent.boundedPostPersistContext(ctx, ctx, pod, 10*time.Second)
			subDL, hasSubDL := subCtx.Deadline()
			subRem := time.Until(subDL)
			cancelSub()
			if !hasSubDL || subRem <= time.Second || subRem > 2*time.Second {
				t.Fatalf("sub-5s PENDING_STOP remaining=%v (ok=%v), want in (1s, 2s]", subRem, hasSubDL)
			}
			agent.recordWorkloadStateSyncFailure(ctx, pod, sm, "default/pstop-job", "08ff-pstop", errors.New("boom"), true)
			gotSub := resetObs()
			if len(gotSub) == 0 {
				t.Fatal("expected sync warning event on sub-5s PENDING_STOP")
			}
			for _, o := range gotSub {
				if o.err != nil || !o.hasDeadline || o.remaining <= 0 || o.remaining > 2*time.Second {
					t.Fatalf("sub-5s sync warning obs=%+v, want live deadline in (0, 2s]", o)
				}
			}

			// 8s remaining: no 10s safety margin trimming it to 5s.
			agent.shutdownRequestTime = fixedNow.Add(-52 * time.Second)
			eightCtx, cancelEight := agent.boundedPostPersistContext(ctx, ctx, pod, 10*time.Second)
			eightDL, hasEightDL := eightCtx.Deadline()
			eightRem := time.Until(eightDL)
			cancelEight()
			if !hasEightDL || eightRem <= 7*time.Second || eightRem > 8*time.Second {
				t.Fatalf("8s PENDING_STOP remaining=%v (ok=%v), want in (7s, 8s]", eightRem, hasEightDL)
			}

			// Clock-skew fallback uses detectedAt; spotPreempted suppresses PENDING_STOP deadline.
			agent.shutdownRequestTime = fixedNow.Add(10 * time.Second)
			agent.shutdownDetectedAt = fixedNow.Add(-57 * time.Second)
			if dl, ok := agent.activePendingStopDeadline(fixedNow); !ok || !dl.Equal(fixedNow.Add(3*time.Second)) {
				t.Fatalf("clock-skew activePendingStopDeadline = (%v, %v), want (%v, true)", dl, ok, fixedNow.Add(3*time.Second))
			}
			agent.spotPreempted = true
			if _, ok := agent.activePendingStopDeadline(fixedNow); ok {
				t.Fatal("expected spotPreempted to disable activePendingStopDeadline")
			}

			// A nearly-expired persistCtx wrapped with outer ctx does not clip sync warning to 100ms.
			agent.shutdownDetailsPending = false
			agent.spotPreempted = false
			persistCtx, cancelPersist := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancelPersist()
			agent.recordWorkloadStateSyncFailure(withPostPersistOuterContext(persistCtx, ctx), pod, sm, "default/pstop-job", "08ff-pstop", errors.New("boom"), true)
			gotOuter := resetObs()
			if len(gotOuter) == 0 {
				t.Fatal("expected sync warning event with wrapped outer ctx")
			}
			for _, o := range gotOuter {
				if o.err != nil || !o.hasDeadline || o.remaining <= 3*time.Second || o.remaining > 5*time.Second {
					t.Fatalf("wrapped sync warning obs=%+v, want live deadline in (3s, 5s]", o)
				}
			}

			// Drive persistWorkloadStateWithResult directly with an unwrapped outer ctx,
			// a failing store, and a short (2s, still-live) persistCtx derived from an
			// old preemptionDetectedAt (no hardShutdownDeadline cap): the sync warning
			// must still receive its bounded 5s deadline rather than being clipped to persistCtx.
			var delayed atomic.Bool
			failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if delayed.CompareAndSwap(false, true) {
					select {
					case <-time.After(time.Second):
					case <-r.Context().Done():
						return
					}
				}
				http.Error(w, "gcs forbidden", http.StatusForbidden)
			}))
			t.Cleanup(failSrv.Close)
			failGCS := gcsstore.NewClient("state-bkt", "hibernaut")
			failGCS.BaseURL = failSrv.URL
			failGCS.RetryMaxAttempts = 1
			agent.gcsClient = failGCS
			agent.flexStartResolved = true
			agent.isFlexStartNode = false
			agent.preemptionDetectedAt = time.Now().Add(-24 * time.Hour)
			if gotTimeout := agent.persistWorkloadStateTimeout(pod); gotTimeout != minWorkloadStatePersistTimeout {
				t.Fatalf("persistWorkloadStateTimeout = %v, want %v", gotTimeout, minWorkloadStatePersistTimeout)
			}
			saved, ok := agent.persistWorkloadStateWithResult(
				context.Background(), pod, sm, "trainer", "08ff-pstop", "state-bkt", "", "", "Migrating",
				workloadStatePersistOpts{newSnapshotCommit: true},
			)
			if ok || saved != nil {
				t.Fatalf("expected failing persistWorkloadStateWithResult, got saved=%v ok=%v", saved, ok)
			}
			gotPersist := resetObs()
			if len(gotPersist) == 0 {
				t.Fatal("expected sync warning event from failing persistWorkloadStateWithResult")
			}
			for _, o := range gotPersist {
				if o.err != nil || !o.hasDeadline || o.remaining <= 3*time.Second || o.remaining > 5*time.Second {
					t.Fatalf("persistWorkloadStateWithResult sync warning obs=%+v, want live deadline in (3s, 5s]", o)
				}
			}
		})
	})

	t.Run("selection_mismatch_emits_WorkloadStateSyncFailed_on_both_branches", func(t *testing.T) {
		origInterval := workloadStateSyncEventMinInterval
		t.Cleanup(func() { workloadStateSyncEventMinInterval = origInterval })
		workloadStateSyncEventMinInterval = 10 * time.Minute

		seedNewer := func(t *testing.T, jobName string) *gcsstore.Client {
			t.Helper()
			gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
			seedAgentCommittedSnapshot(t, gcsClient, "default", "99zz-newer", "trainer", 16)
			if missing, err := gcsClient.WithNamespace("default").SnapshotCommitIndexMissing(ctx, "99zz-newer", "trainer"); err != nil || missing {
				t.Fatalf("expected seeded 99zz-newer index to exist, missing=%v err=%v", missing, err)
			}
			if err := gcsClient.WithNamespace("").SaveWorkloadState(ctx, gcsstore.WorkloadState{
				LogicalKey:      "default/" + jobName,
				Namespace:       "default",
				ContainerName:   "trainer",
				LastSnapshotID:  "99zz-newer",
				SnapshotBucket:  "state-bkt",
				PreemptionCount: 10,
				UpdatedAt:       time.Now().Add(time.Hour).UTC(),
			}); err != nil {
				t.Fatalf("SaveWorkloadState seed: %v", err)
			}
			return gcsClient
		}

		// (a) promoteSucceeded (CR exists): bypasses rate limit and emits WorkloadStateSyncFailed
		// strictly before a qualified SnapshotSaved.
		gcsOK := seedNewer(t, "mm-ok-job")
		var mu sync.Mutex
		var okEvents []corev1.Event
		csOK := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			okEvents = append(okEvents, ev)
			mu.Unlock()
		}, nil, "")
		podOK := makePod("mm-ok-job", "mm-ok-pod-0")
		smOK := makeSM("mm-ok-job", "mm-ok-pod-0", "09aa-older")
		agentOK := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             csOK,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smOK),
			gcsClient:             gcsOK,
			lastWorkloadStateEvAt: map[string]time.Time{"default/mm-ok-job": time.Now()},
			log:                   logr.Discard(),
		}
		agentOK.promoteCommittedCapture(ctx, podOK, "09aa-older", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		mu.Lock()
		gotOK := slices.Clone(okEvents)
		mu.Unlock()
		failIdx, savedIdx := -1, -1
		for i, ev := range gotOK {
			if failIdx < 0 && ev.Reason == events.ReasonWorkloadStateSyncFailed && strings.Contains(ev.Message, "09aa-older") {
				failIdx = i
			}
			if savedIdx < 0 && ev.Reason == events.ReasonSnapshotSaved && strings.Contains(ev.Message, "09aa-older") {
				savedIdx = i
				if !strings.Contains(ev.Message, "not ready for cross-cluster transfer of this snapshot") {
					t.Fatalf("expected qualified SnapshotSaved on selection mismatch, got %q", ev.Message)
				}
			}
		}
		if failIdx < 0 || savedIdx < 0 || failIdx >= savedIdx {
			t.Fatalf("promoteSucceeded mismatch: expected WorkloadStateSyncFailed before SnapshotSaved, failIdx=%d savedIdx=%d events=%+v", failIdx, savedIdx, gotOK)
		}

		// (b) outcome != promoteSucceeded (deleted CR): bypasses rate limit, emits
		// WorkloadStateSyncFailed, and suppresses SnapshotSaved and KueueSuspended.
		gcsDel := seedNewer(t, "mm-del-job")
		var delReasons []string
		csDel := newEventServer(t, func(ev corev1.Event) {
			mu.Lock()
			delReasons = append(delReasons, ev.Reason)
			mu.Unlock()
		}, nil, "")
		podDel := makePod("mm-del-job", "mm-del-pod-0")
		agentDel := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             csDel,
			dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			gcsClient:             gcsDel,
			lastWorkloadStateEvAt: map[string]time.Time{"default/mm-del-job": time.Now()},
			log:                   logr.Discard(),
		}
		agentDel.promoteCommittedCapture(ctx, podDel, "09bb-older", "state-bkt", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 500*time.Millisecond, 512, 50, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"})
		mu.Lock()
		gotDel := slices.Clone(delReasons)
		mu.Unlock()
		if !slices.Contains(gotDel, events.ReasonWorkloadStateSyncFailed) ||
			slices.Contains(gotDel, events.ReasonSnapshotSaved) ||
			slices.Contains(gotDel, events.ReasonKueueSuspended) {
			t.Fatalf("deleted CR mismatch: expected WorkloadStateSyncFailed without SnapshotSaved/KueueSuspended, got %v", gotDel)
		}
	})

	t.Run("persistWorkloadState_trims_whitespace_lastSnapBucket_fallback", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
		pod := makePod("trim-job", "trim-pod-0")
		sm := makeSM("trim-job", "trim-pod-0", "10aa-trim")
		if err := unstructured.SetNestedField(sm.Object, " state-bkt ", "status", "snapshotBucket"); err != nil {
			t.Fatal(err)
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		ws, ok := agent.persistWorkloadStateWithResult(ctx, pod, sm, "trainer", "10aa-trim", "   ", "", "", "Migrating", workloadStatePersistOpts{
			newSnapshotCommit: true,
		})
		if !ok || ws == nil || ws.SnapshotBucket != "state-bkt" {
			t.Fatalf("expected trimmed fallback snapshotBucket=state-bkt, got ok=%v ws=%+v", ok, ws)
		}
	})
}

func k8stypesUID(s string) k8stypes.UID {
	return k8stypes.UID(s)
}
