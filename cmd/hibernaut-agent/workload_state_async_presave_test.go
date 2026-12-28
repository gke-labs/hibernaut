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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// ctxDyn models real client-go by failing requests whose context has expired.
type ctxDyn struct {
	dynamic.Interface
	onUpdateStatus func(ctx context.Context)
}

func (c ctxDyn) Resource(g schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return ctxNsRes{c.Interface.Resource(g), c.onUpdateStatus}
}

type ctxNsRes struct {
	dynamic.NamespaceableResourceInterface
	onUpdateStatus func(ctx context.Context)
}

func (r ctxNsRes) Namespace(ns string) dynamic.ResourceInterface {
	return ctxRes{r.NamespaceableResourceInterface.Namespace(ns), r.onUpdateStatus}
}

type ctxRes struct {
	dynamic.ResourceInterface
	onUpdateStatus func(ctx context.Context)
}

func (r ctxRes) Get(ctx context.Context, n string, o metav1.GetOptions, s ...string) (*unstructured.Unstructured, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.ResourceInterface.Get(ctx, n, o, s...)
}

func (r ctxRes) UpdateStatus(ctx context.Context, u *unstructured.Unstructured, o metav1.UpdateOptions) (*unstructured.Unstructured, error) {
	if r.onUpdateStatus != nil {
		r.onUpdateStatus(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.ResourceInterface.UpdateStatus(ctx, u, o)
}

func TestColdRestartStatusSurvivesStorageOutage(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	var reqs atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reqs.Add(1)
		http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	origSleep := restoreBackoffSleepFn
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

	gcs := gcsstore.NewClient("state-bkt", "hibernaut")
	gcs.BaseURL = srv.URL

	const ns, job = "default", "train"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-abc",
			Namespace: ns,
			UID:       "uid-pod-1",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": job},
			Annotations: map[string]string{
				annRestoreFrom:              "snap-S",
				"hibernaut.gke.io/injected": "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               job,
				UID:                k8stypes.UID("uid-job"),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok {
		t.Fatal("no target")
	}
	sm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": ns, "uid": "uid-cr"},
		"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job},
		"status": map[string]interface{}{
			"phase":                   "Restoring",
			"lastSnapshotID":          "snap-S",
			"snapshotBucket":          "state-bkt",
			"restoreAttempts":         int64(1),
			"activePod":               pod.Name,
			"activePodUID":            string(pod.UID),
			"currentNode":             "node-1",
			"activeRestoreSnapshotID": "snap-S",
		},
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
	var updateRem atomic.Int64
	a := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:  "node-1",
		clientset: k8sfake.NewSimpleClientset(pod),
		dynClient: ctxDyn{
			Interface: dyn,
			onUpdateStatus: func(ctx context.Context) {
				if dl, hasDL := ctx.Deadline(); hasDL {
					updateRem.Store(int64(time.Until(dl)))
				}
			},
		},
		gcsClient:             gcs,
		metrics:               metrics.NewRegistry(false),
		lastWorkloadStateEvAt: make(map[string]time.Time),
		log:                   logr.Discard(),
	}

	canceledCaller, cancelCaller := context.WithCancel(context.Background())
	cancelCaller()
	start := time.Now()
	a.handleRestoreAttemptFailureWithShutdown(canceledCaller, pod, "", "snap-S", "trainer", "5m0s",
		fmt.Errorf("GCS download failed: 503"), false, false, true, false, false)
	elapsed := time.Since(start)
	if elapsed > 18*time.Second {
		t.Fatalf("expected pre-save capped near 10s, took %s (reqs=%d)", elapsed, reqs.Load())
	}
	if reqs.Load() == 0 {
		t.Fatal("expected at least one GCS pre-save request")
	}
	if rem := time.Duration(updateRem.Load()); rem < 25*time.Second {
		t.Fatalf("expected fresh ~30s context for UpdateStatus after pre-save, got remaining %s", rem)
	}
	got, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(context.Background(), target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
	att, _, _ := unstructured.NestedInt64(got.Object, "status", "restoreAttempts")
	cold, _, _ := unstructured.NestedInt64(got.Object, "status", "coldRestartCount")
	ex, _, _ := unstructured.NestedString(got.Object, "status", "exhaustedSnapshotID")
	if phase != "Migrating (ColdRestart)" || att != 0 || cold != 1 || ex != "snap-S" {
		t.Fatalf("ColdRestart transition lost: phase=%q att=%d cold=%d exhausted=%q", phase, att, cold, ex)
	}
	if _, podErr := a.clientset.CoreV1().Pods(ns).Get(context.Background(), pod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(podErr) {
		t.Fatalf("expected pod deleted, got err=%v", podErr)
	}

	// postPreSaveContext clamps to a live shutdown deadline and never returns an already-expired context.
	a.mu.Lock()
	a.processShutdownAt = time.Now().Add(-(agentProcessShutdownPersistBudget - 6*time.Second))
	a.mu.Unlock()
	clampedCtx, cancelClamped := a.postPreSaveContext(context.Background(), pod, 30*time.Second)
	defer cancelClamped()
	dl, ok := clampedCtx.Deadline()
	if !ok || time.Until(dl) > 7*time.Second || time.Until(dl) < 4*time.Second {
		t.Fatalf("expected postPreSaveContext clamped near 6s, got ok=%v rem=%s", ok, time.Until(dl))
	}
	a.mu.Lock()
	a.processShutdownAt = time.Now().Add(-time.Minute)
	a.mu.Unlock()
	floorCtx, cancelFloor := a.postPreSaveContext(context.Background(), pod, 30*time.Second)
	defer cancelFloor()
	if floorCtx.Err() != nil {
		t.Fatalf("expected non-expired floor context after passed shutdown deadline, got %v", floorCtx.Err())
	}
	if fdl, has := floorCtx.Deadline(); !has || time.Until(fdl) < time.Second || time.Until(fdl) > 3*time.Second {
		t.Fatalf("expected ~2s floor context, got has=%v rem=%s", has, time.Until(fdl))
	}
}

func makeHealthyRestoredTestPodAndSM(t *testing.T, job, snapID, bucket string) (*corev1.Pod, *unstructured.Unstructured, workload.Target) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job + "-pod",
			Namespace: "default",
			UID:       k8stypes.UID("uid-" + job),
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": job},
			Annotations: map[string]string{
				annRestoreFrom:                snapID,
				annRestoreDone:                "true",
				"hibernaut.gke.io/injected":   "true",
				workload.AnnotationRestoredAt: time.Now().Add(-10 * time.Minute).UTC().Format(time.RFC3339Nano),
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               job,
				UID:                k8stypes.UID("uid-job-" + job),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "trainer",
				ContainerID: "containerd://cid-" + job,
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok {
		t.Fatalf("resolvePodMigrationTarget failed for %s", job)
	}
	sm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default", "uid": "uid-cr-" + job},
		"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": job},
		"status": map[string]interface{}{
			"phase":          "Resumed",
			"lastSnapshotID": snapID,
			"snapshotBucket": bucket,
			"activePod":      pod.Name,
			"activePodUID":   string(pod.UID),
			"currentNode":    "node-1",
		},
	}}
	return pod, sm, target
}

func waitActiveCapturesDone(a *HibernautAgent) {
	for {
		a.mu.Lock()
		var ch chan struct{}
		for _, c := range a.activeCaptures {
			ch = c
			break
		}
		a.mu.Unlock()
		if ch == nil {
			return
		}
		<-ch
	}
}

func TestHealthyResetAsyncDoesNotBlockPollLoopAndBacksOff(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("non_blocking_exponential_backoff_and_eviction", func(t *testing.T) {
		var reqs atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reqs.Add(1)
			http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
		}))
		defer srv.Close()
		gcs := gcsstore.NewClient("state-bkt", "hibernaut")
		gcs.BaseURL = srv.URL
		gcs.RetryMaxAttempts = 1

		var nowMu sync.Mutex
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		pod, sm, _ := makeHealthyRestoredTestPodAndSM(t, "bo-job", "snap-S", "state-bkt")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		a := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			clientset:             k8sfake.NewSimpleClientset(pod),
			dynClient:             dyn,
			gcsClient:             gcs,
			metrics:               metrics.NewRegistry(false),
			lastWorkloadStateEvAt: make(map[string]time.Time),
			flexNowFn: func() time.Time {
				nowMu.Lock()
				defer nowMu.Unlock()
				return now
			},
			log: logr.Discard(),
		}

		wantDelays := []time.Duration{
			30 * time.Second,
			60 * time.Second,
			120 * time.Second,
			240 * time.Second,
			5 * time.Minute,
			5 * time.Minute,
		}
		for i, want := range wantDelays {
			before := reqs.Load()
			start := time.Now()
			a.ensureRunningStatus(context.Background(), pod)
			if d := time.Since(start); d >= time.Second {
				t.Fatalf("attempt %d: ensureRunningStatus blocked %s", i, d)
			}
			a.waitHealthyResets()
			after := reqs.Load()
			if after <= before {
				t.Fatalf("attempt %d: expected storage request after backoff expiry (before=%d after=%d)", i, before, after)
			}
			a.mu.Lock()
			bo, ok := a.healthyResetBackoff[string(pod.UID)]
			a.mu.Unlock()
			if !ok || bo.delay != want {
				t.Fatalf("attempt %d: backoff delay = %v (ok=%v), want %v", i, bo.delay, ok, want)
			}
			// Inside backoff window, no new request is issued.
			nowMu.Lock()
			now = now.Add(want - time.Second)
			nowMu.Unlock()
			a.ensureRunningStatus(context.Background(), pod)
			a.waitHealthyResets()
			if got := reqs.Load(); got != after {
				t.Fatalf("attempt %d: expected 0 requests inside backoff window, got %d -> %d", i, after, got)
			}
			nowMu.Lock()
			now = now.Add(time.Second)
			nowMu.Unlock()
		}

		a.evictPodWorkloadStateMemo(pod)
		a.mu.Lock()
		_, hasBO := a.healthyResetBackoff[string(pod.UID)]
		a.mu.Unlock()
		if hasBO {
			t.Fatal("expected healthyResetBackoff cleared on pod delete")
		}
	})

	t.Run("poll_loop_detects_preemption_under_blocked_gcs_503", func(t *testing.T) {
		var gcsReqs atomic.Int32
		firstGCS := make(chan struct{})
		var firstOnce sync.Once
		gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "state.json") {
				gcsReqs.Add(1)
				firstOnce.Do(func() { close(firstGCS) })
			}
			http.Error(w, "backend unavailable", http.StatusServiceUnavailable)
		}))
		defer gcsSrv.Close()

		var preempted atomic.Bool
		metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/computeMetadata/v1/instance/preempted" && preempted.Load() {
				_, _ = w.Write([]byte("TRUE"))
				return
			}
			_, _ = w.Write([]byte("FALSE"))
		}))
		defer metaSrv.Close()
		origMeta := gceMetadataBaseURL
		gceMetadataBaseURL = metaSrv.URL

		gcs := gcsstore.NewClient("state-bkt", "hibernaut")
		gcs.BaseURL = gcsSrv.URL
		pod1, sm1, _ := makeHealthyRestoredTestPodAndSM(t, "pl-1", "snap-1", "state-bkt")
		pod2, sm2, _ := makeHealthyRestoredTestPodAndSM(t, "pl-2", "snap-2", "state-bkt")
		pod1.Status.ContainerStatuses = nil
		pod2.Status.ContainerStatuses = nil
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm1, sm2)
		a := &HibernautAgent{
			cfg:                   &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:              "node-1",
			nodeClass:             "cpu",
			clientset:             k8sfake.NewSimpleClientset(pod1, pod2),
			dynClient:             dyn,
			gcsClient:             gcs,
			metrics:               metrics.NewRegistry(false),
			lastWorkloadStateEvAt: make(map[string]time.Time),
			lastGCSPoolPrewarmAt:  time.Now(),
			cachedZone:            "us-central1-a",
			zoneResolved:          true,
			reconcileWakeCh:       make(chan struct{}, 1),
			log:                   logr.Discard(),
		}

		ctx, cancel := context.WithCancel(context.Background())
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			a.pollLoop(ctx)
		}()
		defer func() {
			a.markProcessShuttingDown()
			cancel()
			<-pollDone
			// Fence capturePodOnce goroutines spawned by reconcileNode that have not
			// yet registered in activeCaptures; under a.mu each either exits before
			// reading gceMetadataBaseURL or is already tracked in activeCaptures.
			a.mu.Lock()
			if a.capturedPods == nil {
				a.capturedPods = make(map[string]bool)
			}
			a.capturedPods[string(pod1.UID)] = true
			a.capturedPods[string(pod2.UID)] = true
			a.mu.Unlock()
			waitActiveCapturesDone(a)
			a.waitHealthyResets()
			gceMetadataBaseURL = origMeta
			gcsSrv.CloseClientConnections()
		}()

		select {
		case <-firstGCS:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async healthy reset to hit GCS")
		}
		flipAt := time.Now()
		preempted.Store(true)
		deadline := time.Now().Add(time.Second)
		detected := false
		for time.Now().Before(deadline) {
			a.mu.Lock()
			latched := !a.preemptionDetectedAt.IsZero()
			a.mu.Unlock()
			if latched {
				detected = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !detected {
			t.Fatalf("pollLoop failed to detect preemption within 1s during GCS 503 outage (elapsed=%s gcsReqs=%d)", time.Since(flipAt), gcsReqs.Load())
		}
	})

	t.Run("saturation_leaves_no_stuck_latch_and_shutdown_does_not_block", func(t *testing.T) {
		release := make(chan struct{})
		var entered atomic.Int32
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			entered.Add(1)
			defer inFlight.Add(-1)
			select {
			case <-release:
				http.NotFound(w, r)
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		gcs := gcsstore.NewClient("state-bkt", "hibernaut")
		gcs.BaseURL = srv.URL
		gcs.RetryMaxAttempts = 1

		var pods []*corev1.Pod
		var k8sObjs, dynObjs []runtime.Object
		for i := 0; i < healthyResetMaxConcurrency+1; i++ {
			p, sm, _ := makeHealthyRestoredTestPodAndSM(t, fmt.Sprintf("sat-%d", i), "snap-S", "state-bkt")
			pods = append(pods, p)
			k8sObjs = append(k8sObjs, p)
			dynObjs = append(dynObjs, sm)
		}
		a := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(k8sObjs...),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...),
			gcsClient: gcs,
			log:       logr.Discard(),
		}
		for _, p := range pods {
			a.ensureRunningStatus(context.Background(), p)
		}
		fifthUID := string(pods[healthyResetMaxConcurrency].UID)
		a.mu.Lock()
		_, fifthRunning := a.healthyResetInFlight[fifthUID]
		_, fifthBO := a.healthyResetBackoff[fifthUID]
		fifthDone := a.healthyResetPersisted[fifthUID]
		runningCount := len(a.healthyResetInFlight)
		a.mu.Unlock()
		if runningCount != healthyResetMaxConcurrency || fifthRunning || fifthBO || fifthDone != "" {
			t.Fatalf("unexpected saturation state: running=%d fifthRunning=%v fifthBO=%v fifthDone=%q",
				runningCount, fifthRunning, fifthBO, fifthDone)
		}
		// Release the 4 workers, then verify the 5th runs and succeeds.
		close(release)
		a.waitHealthyResets()
		if got := maxInFlight.Load(); got > healthyResetMaxConcurrency {
			t.Fatalf("max concurrent healthy resets = %d, want <= %d", got, healthyResetMaxConcurrency)
		}
		a.ensureRunningStatus(context.Background(), pods[healthyResetMaxConcurrency])
		a.waitHealthyResets()
		if got := a.healthyResetPersisted[fifthUID]; got != "snap-S" {
			t.Fatalf("expected 5th pod healthy reset persisted after capacity freed, got %q", got)
		}

		// Shutdown cancels without waiting even if a job's done channel never closes.
		stuckCtx, stuckCancel := context.WithCancel(context.Background())
		a.mu.Lock()
		a.healthyResetInFlight["stuck"] = &healthyResetJob{cancel: stuckCancel, done: make(chan struct{})}
		a.mu.Unlock()
		stopStart := time.Now()
		a.markProcessShuttingDown()
		if d := time.Since(stopStart); d > 200*time.Millisecond {
			t.Fatalf("markProcessShuttingDown blocked %s", d)
		}
		if stuckCtx.Err() == nil {
			t.Fatal("expected markProcessShuttingDown to cancel in-flight healthy reset")
		}
		a.mu.Lock()
		delete(a.healthyResetInFlight, "stuck")
		a.mu.Unlock()
	})
}

func TestHealthyResetAsyncWriteOrderRaces(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("race-0", time.Unix(1797003000, 0))
	snap2 := workload.FormatShardedSnapshotID("race-1", time.Unix(1797003100, 0))

	setup := func(t *testing.T, name string) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target) {
		t.Helper()
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, name, snap1, 0, nil)
		sm, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
		if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			PreemptionCount: 1, UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 4,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 1}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		pod.Annotations[annRestoreDone] = "true"
		pod.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-75 * time.Second).Format(time.RFC3339Nano)
		agent.recordRestoreAttemptEpoch(string(pod.UID), "sm-uid-"+name, snap1, "mk-bkt", 0, 4)
		return agent, gcsCli, pod, target
	}

	for _, mode := range []string{"security_exhaustion", "same_preemption_commit"} {
		t.Run("delayed_reset_skips_after_"+mode, func(t *testing.T) {
			agent, gcsCli, pod, target := setup(t, "dr-"+strings.ReplaceAll(mode, "_", "-"))
			// Inject the concurrent GCS write on the worker's live CR re-read (2nd Get),
			// right after the worker snapshotted the stored state and before SaveWorkloadStateWithOptions.
			var gets atomic.Int32
			agent.dynClient.(*dynamicfake.FakeDynamicClient).PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				if gets.Add(1) == 2 {
					if mode == "security_exhaustion" {
						_, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
							LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: target.WorkloadName,
							ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating (ColdRestart)",
							PreemptionCount: 1, UpdatedAt: time.Now().UTC(),
							Ext: &gcsstore.WorkloadStateExt{
								V: 2, ResetEpoch: 4,
								Slots: []gcsstore.WorkloadStateSlot{{
									SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2, Exhausted: true,
									Reason: gcsstore.WorkloadStateReasonSecurityFingerprintMismatch,
								}},
							},
						}, gcsstore.WorkloadStateSaveOptions{})
						if err != nil {
							t.Errorf("inject exhaustion: %v", err)
						}
					} else {
						_, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
							LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: target.WorkloadName,
							ContainerName: "trainer", LastSnapshotID: snap2, SnapshotBucket: "mk-bkt", Phase: "Migrating",
							PreemptionCount: 1, UpdatedAt: time.Now().UTC().Add(time.Second),
							Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 4},
						}, gcsstore.WorkloadStateSaveOptions{})
						if err != nil {
							t.Errorf("inject commit: %v", err)
						}
					}
				}
				return false, nil, nil
			})

			agent.ensureRunningStatus(ctx, pod)
			agent.waitHealthyResets()

			ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
			if err != nil || ws == nil || ws.Ext == nil {
				t.Fatalf("load state: ws=%+v err=%v", ws, err)
			}
			if ws.Ext.ResetEpoch != 4 {
				t.Fatalf("expected ResetEpoch unchanged at 4, got %d", ws.Ext.ResetEpoch)
			}
			if mode == "security_exhaustion" {
				slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
				if !ok || !slot.Exhausted || slot.Reason != gcsstore.WorkloadStateReasonSecurityFingerprintMismatch || slot.Attempts != 2 {
					t.Fatalf("expected exhaustion preserved, got ok=%v slot=%+v", ok, slot)
				}
			} else if ws.LastSnapshotID != snap2 {
				t.Fatalf("expected snap2 preserved, got %q", ws.LastSnapshotID)
			}
			agent.mu.Lock()
			latched := agent.healthyResetPersisted[string(pod.UID)]
			_, hasBO := agent.healthyResetBackoff[string(pod.UID)]
			_, hasEp := agent.restoreAttemptEpochs[string(pod.UID)]
			agent.mu.Unlock()
			if latched != "" || !hasBO || !hasEp {
				t.Fatalf("expected skipped reset unlatched with backoff and epoch intact, got latched=%q hasBO=%v hasEp=%v", latched, hasBO, hasEp)
			}
		})
	}

	t.Run("failure_handler_cancels_and_waits_before_reading_epoch", func(t *testing.T) {
		origSleep := restoreBackoffSleepFn
		restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
		t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

		agent, gcsCli, pod, target := setup(t, "cancel-before-ep")
		jobCtx, jobCancel := context.WithCancel(ctx)
		jobDone := make(chan struct{})
		job := &healthyResetJob{cancel: jobCancel, done: jobDone}
		agent.mu.Lock()
		agent.healthyResetInFlight = map[string]*healthyResetJob{string(pod.UID): job}
		agent.mu.Unlock()

		// Simulate a reset whose PUT finishes committing epoch 5 just as cancellation arrives,
		// clearing the stale cached epoch before closing jobDone.
		go func() {
			<-jobCtx.Done()
			_, sErr := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: target.WorkloadName,
				ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
				PreemptionCount: 1, UpdatedAt: time.Now().UTC(),
			}, gcsstore.WorkloadStateSaveOptions{
				BumpResetEpoch: true, ResetSnapshotID: snap1, ResetSnapshotBucket: "mk-bkt", OnlyIfExists: true,
			})
			if sErr != nil {
				t.Errorf("simulated reset commit: %v", sErr)
			}
			agent.mu.Lock()
			delete(agent.restoreAttemptEpochs, string(pod.UID))
			delete(agent.healthyResetInFlight, string(pod.UID))
			agent.mu.Unlock()
			close(jobDone)
		}()

		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "5s", errors.New("crash after reset"), true, false, true)
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load state: ws=%+v err=%v", ws, err)
		}
		if ws.Ext.ResetEpoch != 5 {
			t.Fatalf("expected epoch 5, got %d", ws.Ext.ResetEpoch)
		}
		slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
		if !ok || slot.Attempts != 1 || slot.PostRestoreCrashCount != 1 {
			t.Fatalf("expected failure charge saved at epoch 5 (not dropped as stale), got ok=%v slot=%+v", ok, slot)
		}
	})
}

func TestWarmPodRuntimeNameCacheAsyncDoesNotBlockPollLoop(t *testing.T) {
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("poll_loop_detects_preemption_under_blocked_containerd", func(t *testing.T) {
		var inFlight, maxInFlight atomic.Int32
		firstCall := make(chan struct{})
		var firstOnce sync.Once
		rt := &fakeCtxRuntimeWithName{
			Runtime: &fakeTestRuntime{pid: 123},
			fn: func(ctx context.Context, _ string) (string, error) {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				firstOnce.Do(func() { close(firstCall) })
				defer inFlight.Add(-1)
				<-ctx.Done()
				return "", ctx.Err()
			},
		}
		var preempted atomic.Bool
		metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/computeMetadata/v1/instance/preempted" && preempted.Load() {
				_, _ = w.Write([]byte("TRUE"))
				return
			}
			_, _ = w.Write([]byte("FALSE"))
		}))
		defer metaSrv.Close()
		origMeta := gceMetadataBaseURL
		gceMetadataBaseURL = metaSrv.URL

		var k8sObjs, dynObjs []runtime.Object
		captured := make(map[string]bool)
		for i := 0; i < 6; i++ {
			p, sm, _ := makeHealthyRestoredTestPodAndSM(t, fmt.Sprintf("rt-%d", i), "", "")
			delete(p.Annotations, annRestoreFrom)
			delete(p.Annotations, annRestoreDone)
			_ = unstructured.SetNestedField(sm.Object, "Running", "status", "phase")
			captured[string(p.UID)] = true
			k8sObjs = append(k8sObjs, p)
			dynObjs = append(dynObjs, sm)
		}
		a := &HibernautAgent{
			cfg:             &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:        "node-1",
			nodeClass:       "cpu",
			rt:              rt,
			clientset:       k8sfake.NewSimpleClientset(k8sObjs...),
			dynClient:       dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...),
			capturedPods:    captured,
			reconcileWakeCh: make(chan struct{}, 1),
			log:             logr.Discard(),
		}
		ctx, cancel := context.WithCancel(context.Background())
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			a.pollLoop(ctx)
		}()
		defer func() {
			a.markProcessShuttingDown()
			cancel()
			<-pollDone
			waitActiveCapturesDone(a)
			a.runtimeWarmWG.Wait()
			gceMetadataBaseURL = origMeta
		}()

		select {
		case <-firstCall:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async runtime warm call")
		}
		if got := maxInFlight.Load(); got > runtimeWarmMaxConcurrency {
			t.Fatalf("max concurrent runtime warms = %d, want <= %d", got, runtimeWarmMaxConcurrency)
		}
		preempted.Store(true)
		deadline := time.Now().Add(time.Second)
		detected := false
		for time.Now().Before(deadline) {
			a.mu.Lock()
			latched := !a.preemptionDetectedAt.IsZero()
			a.mu.Unlock()
			if latched {
				detected = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !detected {
			t.Fatal("pollLoop failed to detect preemption within 1s under blocked containerd")
		}
	})

	t.Run("dedup_retry_delay_replacement_delete_and_preemption_skip", func(t *testing.T) {
		var nowMu sync.Mutex
		now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
		var calls atomic.Int32
		var fail atomic.Bool
		fail.Store(true)
		rt := &fakeCtxRuntimeWithName{
			Runtime: &fakeTestRuntime{pid: 123},
			fn: func(_ context.Context, _ string) (string, error) {
				calls.Add(1)
				if fail.Load() {
					return "", errors.New("containerd busy")
				}
				return snapshotruntime.ExpectedContainerdRuntimeName, nil
			},
		}
		pod, _, _ := makeHealthyRestoredTestPodAndSM(t, "rw-1", "", "")
		a := &HibernautAgent{
			rt: rt,
			flexNowFn: func() time.Time {
				nowMu.Lock()
				defer nowMu.Unlock()
				return now
			},
			log: logr.Discard(),
		}

		a.warmPodRuntimeNameCacheAsync(context.Background(), pod, "trainer")
		a.runtimeWarmWG.Wait()
		if calls.Load() != 1 {
			t.Fatalf("expected 1 call, got %d", calls.Load())
		}
		// Within retry delay, skipped.
		a.warmPodRuntimeNameCacheAsync(context.Background(), pod, "trainer")
		a.runtimeWarmWG.Wait()
		if calls.Load() != 1 {
			t.Fatalf("expected retry delay to suppress call, got %d", calls.Load())
		}
		// After retry delay, succeeds and caches.
		nowMu.Lock()
		now = now.Add(runtimeWarmRetryDelay + time.Second)
		nowMu.Unlock()
		fail.Store(false)
		a.warmPodRuntimeNameCacheAsync(context.Background(), pod, "trainer")
		a.runtimeWarmWG.Wait()
		if calls.Load() != 2 || a.runtimeNameCache["cid-rw-1"] != snapshotruntime.ExpectedContainerdRuntimeName {
			t.Fatalf("expected cached runtime after retry, calls=%d cache=%v", calls.Load(), a.runtimeNameCache)
		}
		// Container replacement evicts old CID and warms new CID.
		pod2 := pod.DeepCopy()
		pod2.Status.ContainerStatuses[0].ContainerID = "containerd://cid-rw-2"
		a.warmPodRuntimeNameCacheAsync(context.Background(), pod2, "trainer")
		a.runtimeWarmWG.Wait()
		if _, oldOK := a.runtimeNameCache["cid-rw-1"]; oldOK || a.runtimeNameCache["cid-rw-2"] != snapshotruntime.ExpectedContainerdRuntimeName {
			t.Fatalf("expected old CID evicted and new CID cached, cache=%v", a.runtimeNameCache)
		}
		// Delete evicts cache and tracking.
		a.evictPodRuntimeNameCache(pod2)
		if len(a.runtimeNameCache) != 0 || len(a.runtimeWarmPodCID) != 0 || len(a.runtimeWarmRetryAfter) != 0 {
			t.Fatalf("expected all runtime warm state evicted, cache=%v podCID=%v retry=%v",
				a.runtimeNameCache, a.runtimeWarmPodCID, a.runtimeWarmRetryAfter)
		}
		// Preemption skips warming.
		a.mu.Lock()
		a.preemptionDetectedAt = time.Now()
		a.mu.Unlock()
		before := calls.Load()
		a.warmPodRuntimeNameCacheAsync(context.Background(), pod2, "trainer")
		a.runtimeWarmWG.Wait()
		if calls.Load() != before {
			t.Fatalf("expected warm skipped during preemption, calls=%d -> %d", before, calls.Load())
		}
	})
}

func TestGangRestoreFailureBlocksPreviousFallbackAndInPlaceColdRestart(t *testing.T) {
	ctx := context.Background()
	origSleep := restoreBackoffSleepFn
	origSentinel := writeControlSentinelFn
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() {
		restoreBackoffSleepFn = origSleep
		writeControlSentinelFn = origSentinel
	})

	snap0 := workload.FormatShardedSnapshotID("gang-fb-0", time.Unix(1797004000, 0))
	snap1 := workload.FormatShardedSnapshotID("gang-fb-1", time.Unix(1797004100, 0))

	setup := func(t *testing.T, name, policy string, isGang bool, attempts int64) (*HibernautAgent, *corev1.Pod, workload.Target, *atomic.Int32) {
		t.Helper()
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, name, snap1, attempts, nil)
		seedAgentCommittedSnapshot(t, gcsCli, "default", snap0, "trainer", 128)
		pod.Annotations[workload.AnnotationFallbackPolicy] = policy
		if isGang {
			pod.Annotations[gang.AnnGangID] = "gang-" + name
			pod.Annotations[gang.AnnGangIndex] = "0"
			pod.Annotations[gang.AnnGangSize] = "2"
			pod.Annotations[gang.AnnGangVIP] = "198.18.0.1"
			pod.Annotations[gang.AnnGangGen] = "2"
		}
		_, _ = agent.clientset.CoreV1().Pods("default").Update(ctx, pod, metav1.UpdateOptions{})
		sm, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(sm.Object, snap0, "status", "previousSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, "mk-bkt", "status", "previousSnapshotBucket")
		if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var dropped atomic.Int32
		agent.gangMgr = &gangManager{
			agent:      agent,
			podsRootFD: -1,
			pods:       make(map[string]*gangPodState),
			reportFn: func(_ context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
				dropped.Add(1)
				return gang.RPCResponse{Error: "unavailable"}, http.StatusServiceUnavailable, errors.New("dropped")
			},
		}
		agent.rt = &fakeTestRuntime{pid: 222}
		return agent, pod, target, &dropped
	}

	t.Run("gang_fail_preserves_snapshots_and_skips_disown_on_dropped_rpc", func(t *testing.T) {
		writeControlSentinelFn = func(int, string, []byte) error { return nil }
		agent, pod, target, dropped := setup(t, "gfb-fail", workload.FallbackFail, true, 1)
		rawErr := errors.New("criu fail 2")
		agent.handlePreRestoreFailureWithGang(ctx, pod.DeepCopy(), "cid-1", snap1, "trainer", "1s", rawErr, rawErr, false, true, false, false)
		if dropped.Load() != 1 {
			t.Fatalf("expected 1 MemberFailed attempt (dropped), got %d", dropped.Load())
		}
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		last, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		prev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
		exh, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
		if ph != "Failed" || last != snap1 || prev != snap0 || rt != "" || exh != snap1 {
			t.Fatalf("unexpected Fail CR: phase=%q last=%q prev=%q rt=%q exh=%q", ph, last, prev, rt, exh)
		}
		gotPod, err := agent.clientset.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
		if err != nil || len(gotPod.OwnerReferences) == 0 {
			t.Fatalf("expected gang pod kept and not disowned under Fail, pod=%v err=%v", gotPod, err)
		}
	})

	t.Run("gang_cold_restart_sets_exhausted_without_n_minus_1_loop", func(t *testing.T) {
		writeControlSentinelFn = func(int, string, []byte) error { return nil }
		agent, pod, target, dropped := setup(t, "gfb-cold", workload.FallbackColdRestart, true, 1)
		rawErr := errors.New("criu fail 2")
		agent.handlePreRestoreFailureWithGang(ctx, pod.DeepCopy(), "cid-1", snap1, "trainer", "1s", rawErr, rawErr, false, true, false, false)
		if dropped.Load() != 1 {
			t.Fatalf("expected 1 MemberFailed attempt (dropped), got %d", dropped.Load())
		}
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
		exh, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
		prev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		if ph != "Migrating (ColdRestart)" || rt != "" || exh != snap1 || prev != snap0 {
			t.Fatalf("unexpected ColdRestart CR: phase=%q rt=%q exh=%q prev=%q", ph, rt, exh, prev)
		}
		// A repeat failure on the same CR stays in Migrating (ColdRestart) rather than looping.
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "cid-1", snap1, "trainer", "1s", rawErr, false, false, true)
		sm2, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph2, _, _ := unstructured.NestedString(sm2.Object, "status", "phase")
		exh2, _, _ := unstructured.NestedString(sm2.Object, "status", "exhaustedSnapshotID")
		if ph2 != "Migrating (ColdRestart)" || exh2 != snap1 {
			t.Fatalf("expected Migrating (ColdRestart) preserved, got phase=%q exh=%q", ph2, exh2)
		}
	})

	for _, tc := range []struct {
		name    string
		failErr error
		addNode bool
	}{
		{
			name:    "cuinterpose",
			failErr: &compat.IncompatibleError{Mismatches: []compat.Mismatch{{Check: executor.CheckCuInterposeSHA256}}},
		},
		{
			name: "kernel_abi_skew",
			failErr: compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
				Check: compat.CheckKernelVersion, Source: "6.6.1", Target: "6.12.1",
			}}),
			addNode: true,
		},
	} {
		t.Run("gang_skips_n_minus_1_and_in_place_"+tc.name, func(t *testing.T) {
			var sentinels atomic.Int32
			writeControlSentinelFn = func(int, string, []byte) error {
				sentinels.Add(1)
				return nil
			}
			agent, pod, target, _ := setup(t, "gfb-"+strings.ReplaceAll(tc.name, "_", "-"), workload.FallbackColdRestart, true, 0)
			if tc.addNode {
				agent.cpuAgentNodeSelector = map[string]string{"hibernaut.gke.io/cpu-pool": "true"}
				_, _ = agent.clientset.CoreV1().Nodes().Create(ctx, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{
						Name:   "node-1",
						Labels: map[string]string{"hibernaut.gke.io/cpu-pool": "true"},
					},
					Status: corev1.NodeStatus{
						Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
						NodeInfo:   corev1.NodeSystemInfo{KernelVersion: "6.12.1"},
					},
				}, metav1.CreateOptions{})
			}
			agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "cid-1", snap1, "trainer", "1s", tc.failErr, false, false, true)
			if sentinels.Load() != 0 {
				t.Fatalf("expected 0 in-place cold-restart sentinel writes for gang pod, got %d", sentinels.Load())
			}
			sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
			ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
			exh, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
			if ph != "Migrating (ColdRestart)" || rt != "" || exh != snap1 {
				t.Fatalf("expected pod-recreating ColdRestart, got phase=%q rt=%q exh=%q", ph, rt, exh)
			}
			if _, err := agent.clientset.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("expected gang pod deleted for coordinated recreation, got err=%v", err)
			}
		})
	}

	t.Run("non_gang_still_falls_back_to_previous", func(t *testing.T) {
		writeControlSentinelFn = func(int, string, []byte) error { return nil }
		agent, pod, target, _ := setup(t, "sfb-ok", workload.FallbackColdRestart, false, 1)
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "cid-1", snap1, "trainer", "1s", errors.New("criu fail 2"), false, false, true)
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
		if ph != "Migrating" || rt != snap0 {
			t.Fatalf("expected non-gang fallback to %s, got phase=%q rt=%q", snap0, ph, rt)
		}
	})
}
