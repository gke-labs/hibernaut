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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestHasTerminatingPodForMigration_UsesStandbyIndexerWithoutLiveList(t *testing.T) {
	ctx := context.Background()
	standbyIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})

	var liveListCalls atomic.Int32
	k8sClient := k8sfake.NewSimpleClientset()
	k8sClient.PrependReactor("list", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		liveListCalls.Add(1)
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:                k8sClient,
		standbyPodIndexer:        standbyIdx,
		standbyPodInformerSynced: func() bool { return true },
		log:                      logr.Discard(),
	}
	// Standby controller: informersSynced is false (leader informers not running).
	ctrl.informersSynced.Store(false)

	// 1. Empty standby index returns false with 0 live Pods.List calls.
	if ctrl.hasTerminatingPodForMigration(ctx, "ml", "job-train-1") {
		t.Fatal("expected false when standby index has no pods for migration")
	}
	if liveListCalls.Load() != 0 {
		t.Fatalf("expected 0 live Pods.List calls on synced standby, got %d", liveListCalls.Load())
	}

	// 2. Deleting pod with Kueue WaitingForReplacementPods finalizer and all containers terminated
	// is treated as non-blocking with 0 live Pods.List calls.
	now := metav1.Now()
	terminatedKueuePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-1-old",
			Namespace:         "ml",
			UID:               "uid-old-1",
			DeletionTimestamp: &now,
			Finalizers:        []string{"kueue.x-k8s.io/waiting-for-replacement-pods"},
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "job-train-1",
			},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "hibernaut-init"}},
			Containers:     []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:  "hibernaut-init",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "trainer",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 143}},
			}},
		},
	}
	if err := standbyIdx.Add(terminatedKueuePod); err != nil {
		t.Fatal(err)
	}
	if ctrl.hasTerminatingPodForMigration(ctx, "ml", "job-train-1") {
		t.Fatal("expected deleting pod with all containers terminated to be non-blocking")
	}
	if liveListCalls.Load() != 0 {
		t.Fatalf("expected 0 live Pods.List calls on synced standby, got %d", liveListCalls.Load())
	}

	// 3. Deleting pod with a container still Running MUST remain blocking.
	stillRunningPod := terminatedKueuePod.DeepCopy()
	stillRunningPod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: now},
	}
	if err := standbyIdx.Update(stillRunningPod); err != nil {
		t.Fatal(err)
	}
	if !ctrl.hasTerminatingPodForMigration(ctx, "ml", "job-train-1") {
		t.Fatal("expected deleting pod with still-running container to block")
	}
	if liveListCalls.Load() != 0 {
		t.Fatalf("expected 0 live Pods.List calls on synced standby, got %d", liveListCalls.Load())
	}

	// 4. Synced standby index error must fail closed (return true) without live fallback.
	ctrl.standbyPodIndexer = failingByIndexIndexer{Indexer: standbyIdx, err: fmt.Errorf("index failure")}
	if !ctrl.hasTerminatingPodForMigration(ctx, "ml", "job-train-1") {
		t.Fatal("expected fail-closed true when synced standby index ByIndex fails")
	}
	if liveListCalls.Load() != 0 {
		t.Fatalf("expected 0 live Pods.List calls on synced index error, got %d", liveListCalls.Load())
	}

	// 5. Before initial cache sync, falls back to live Pods.List.
	ctrl.standbyPodIndexer = standbyIdx
	ctrl.standbyPodInformerSynced = func() bool { return false }
	if ctrl.hasTerminatingPodForMigration(ctx, "ml", "job-train-1") {
		t.Fatal("expected false from empty live clientset before sync")
	}
	if liveListCalls.Load() != 1 {
		t.Fatalf("expected 1 live Pods.List call before initial sync, got %d", liveListCalls.Load())
	}
}

func TestPodIsTerminatingOrActiveForMigration_ContainerStates(t *testing.T) {
	now := metav1.Now()
	base := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-a",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled:            "true",
					workload.LabelMigration: "job-w1",
				},
			},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "hibernaut-init"}},
				Containers:     []corev1.Container{{Name: "trainer"}},
			},
		}
	}

	cases := []struct {
		name     string
		mutate   func(*corev1.Pod)
		blocking bool
	}{
		{
			name: "deleting_all_containers_terminated_with_kueue_finalizer",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Finalizers = []string{"kueue.x-k8s.io/waiting-for-replacement-pods"}
				p.Status.Phase = corev1.PodRunning
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "hibernaut-init",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
			},
			blocking: false,
		},
		{
			name: "deleting_terminal_phase_failed",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodFailed
			},
			blocking: false,
		},
		{
			name: "deleting_terminal_phase_succeeded",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodSucceeded
			},
			blocking: false,
		},
		{
			name: "deleting_unstarted_empty_container_statuses",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodPending
			},
			blocking: true,
		},
		{
			name: "deleting_regular_container_still_running",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodRunning
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "hibernaut-init",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}},
				}}
			},
			blocking: true,
		},
		{
			name: "deleting_regular_container_waiting",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodRunning
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "hibernaut-init",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
				}}
			},
			blocking: true,
		},
		{
			name: "deleting_missing_second_regular_container_status",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodRunning
				p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "sidecar"})
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{{
					Name:  "hibernaut-init",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
			},
			blocking: true,
		},
		{
			name: "deleting_init_sidecar_still_running",
			mutate: func(p *corev1.Pod) {
				p.DeletionTimestamp = &now
				p.Status.Phase = corev1.PodRunning
				p.Spec.InitContainers = append(p.Spec.InitContainers, corev1.Container{Name: "log-sidecar"})
				p.Status.InitContainerStatuses = []corev1.ContainerStatus{
					{Name: "hibernaut-init", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
					{Name: "log-sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}},
				}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}},
				}}
			},
			blocking: true,
		},
		{
			name: "running_not_deleting_not_disowned",
			mutate: func(p *corev1.Pod) {
				p.Status.Phase = corev1.PodRunning
			},
			blocking: true,
		},
		{
			name: "running_disowned",
			mutate: func(p *corev1.Pod) {
				p.Status.Phase = corev1.PodRunning
				p.Annotations = map[string]string{workload.AnnotationDisownedOnPreemption: "true"}
			},
			blocking: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := base()
			tc.mutate(p)
			got := podIsTerminatingOrActiveForMigration(p, "job-w1")
			if got != tc.blocking {
				t.Fatalf("podIsTerminatingOrActiveForMigration = %v, want %v", got, tc.blocking)
			}
		})
	}
}

func TestParseAdmissionVerifyTimeoutEnv_Clamping(t *testing.T) {
	cases := []struct {
		raw       string
		want      time.Duration
		clamped   bool
		malformed bool
	}{
		{"", 8 * time.Second, false, false},
		{"8", 8 * time.Second, false, false},
		{"4", 4 * time.Second, false, false},
		{"12", 12 * time.Second, false, false},
		{"3", 4 * time.Second, true, false},
		{"0", 4 * time.Second, true, false},
		{"-2", 4 * time.Second, true, false},
		{"15", 12 * time.Second, true, false},
		{"8s", 8 * time.Second, false, true},
		{"invalid", 8 * time.Second, false, true},
	}
	for _, tc := range cases {
		got, clamped, malformed := parseAdmissionVerifyTimeoutEnv(tc.raw)
		if got != tc.want || clamped != tc.clamped || malformed != tc.malformed {
			t.Fatalf("parseAdmissionVerifyTimeoutEnv(%q) = (%v, %v, %v), want (%v, %v, %v)", tc.raw, got, clamped, malformed, tc.want, tc.clamped, tc.malformed)
		}
	}
}

func TestAdmissionVerifyContext_DeadlineClampingAndExhaustion(t *testing.T) {
	baseNow := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		admissionVerifyTimeout:       8 * time.Second,
		admissionVerifyDeadlineSlack: 1 * time.Second,
		nowFn:                        func() time.Time { return baseNow },
	}

	// Plenty of budget remaining -> capped at 8s.
	vCtx, cancel, err := ctrl.admissionVerifyContext(context.Background(), baseNow.Add(24*time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dl, ok := vCtx.Deadline()
	cancel()
	if !ok {
		t.Fatal("expected deadline on verifyCtx")
	}
	if rem := time.Until(dl); rem < 6*time.Second || rem > 9*time.Second {
		t.Fatalf("expected ~8s timeout, got remaining %v", rem)
	}

	// Tight budget remaining (3s remaining, 1s slack -> 2s timeout).
	vCtx2, cancel2, err := ctrl.admissionVerifyContext(context.Background(), baseNow.Add(3*time.Second))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	dl2, ok2 := vCtx2.Deadline()
	cancel2()
	if !ok2 {
		t.Fatal("expected deadline on tight verifyCtx")
	}
	if rem := time.Until(dl2); rem < 500*time.Millisecond || rem > 2500*time.Millisecond {
		t.Fatalf("expected ~2s clamped timeout, got remaining %v", rem)
	}

	// Exhausted budget (<= 1s slack) -> DeadlineExceeded error.
	_, cancel3, err := ctrl.admissionVerifyContext(context.Background(), baseNow.Add(1*time.Second))
	cancel3()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded when budget exhausted, got %v", err)
	}
}

func TestSnapshotSingleflightGroup_TimeoutIs12Seconds(t *testing.T) {
	if defaultSnapshotSingleflightTimeout != 12*time.Second {
		t.Fatalf("defaultSnapshotSingleflightTimeout = %v, want 12s", defaultSnapshotSingleflightTimeout)
	}
	var sf snapshotSingleflightGroup
	var gotRem time.Duration
	_, err := sf.Do(context.Background(), "k1", func(sfCtx context.Context) (interface{}, error) {
		dl, ok := sfCtx.Deadline()
		if !ok {
			return nil, fmt.Errorf("missing sfCtx deadline")
		}
		gotRem = time.Until(dl)
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("sf.Do returned error: %v", err)
	}
	if gotRem <= 10*time.Second || gotRem > 12*time.Second+100*time.Millisecond {
		t.Fatalf("expected sfCtx deadline in (10s, 12s], got %v", gotRem)
	}
}

func makeWebhookJobPodForVerifyTests(ns, jobName, podName string) (*batchv1.Job, *corev1.Pod, workload.Target) {
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: ns,
			UID:       types.UID("uid-job-" + jobName),
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: ns,
			Labels: map[string]string{
				labelEnabled: "true",
				"job-name":   jobName,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                job.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	target, _ := workload.ResolvePodTarget(pod)
	return job, pod, target
}

func TestMutatePod_TerminatingWaitBoundedByDeadline(t *testing.T) {
	ctx := context.Background()
	job, pod, target := makeWebhookJobPodForVerifyTests("ml", "bound-wait-job", "bound-wait-pod-2")
	now := metav1.Now()
	terminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "bound-wait-pod-1",
			Namespace:         "ml",
			UID:               "uid-old-running",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: target.HibernautName,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "trainer",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}},
			}},
		},
	}
	standbyIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	_ = standbyIdx.Add(terminatingPod)

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": job.Name,
			},
			"status": map[string]interface{}{
				"phase": "Pending",
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	k8sClient := k8sfake.NewSimpleClientset(job)

	ctrl := &Controller{
		clientset:                    k8sClient,
		webhookClientset:             k8sClient,
		dynClient:                    dynClient,
		webhookDynClient:             dynClient,
		standbyPodIndexer:            standbyIdx,
		standbyPodInformerSynced:     func() bool { return true },
		admissionDeadlineBudget:      24 * time.Second,
		admissionVerifyDeadlineSlack: 1 * time.Second,
		terminatingPodWaitBudget:     250 * time.Millisecond,
		log:                          logr.Discard(),
	}

	rawPod, _ := json.Marshal(pod)
	start := time.Now()
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-term-bound",
		Namespace: "ml",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	elapsed := time.Since(start)
	if !resp.Allowed {
		t.Fatalf("expected allowed response after bounded wait, got %+v", resp.Result)
	}
	if elapsed < 200*time.Millisecond || elapsed > 900*time.Millisecond {
		t.Fatalf("expected bounded terminating wait around 250ms, got %v", elapsed)
	}
}

func TestMutatePod_ConcurrentPrimaryFallbackVerifyAndPass2CacheReuse(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()

	baseGCS, _ := newFakeControllerGCS(t, "conc-bkt", "hibernaut")
	baseGCS.NamespaceIsolation = true
	upstreamBaseURL := baseGCS.BaseURL

	snapMissing := workload.FormatShardedSnapshotID("conc-job-miss", time.Unix(1796001100, 0))
	snapPrevOK := workload.FormatShardedSnapshotID("conc-job-prev", time.Unix(1796001000, 0))
	snapPrimaryOK := workload.FormatShardedSnapshotID("conc-job-ok", time.Unix(1796001200, 0))
	snapSlowPrev := workload.FormatShardedSnapshotID("conc-job-slow", time.Unix(1796001050, 0))
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "ml", snapPrevOK, "trainer")
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "ml", snapPrimaryOK, "trainer")
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "ml", snapSlowPrev, "trainer")

	var indexGets atomic.Int64
	snapMissingEntered := make(chan struct{}, 8)
	snapPrevEntered := make(chan struct{}, 8)
	releaseConcurrent := make(chan struct{})
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "gcs-index.json") {
			indexGets.Add(1)
			switch {
			case strings.Contains(r.URL.Path, snapMissing) && strings.Contains(r.URL.Path, "/trainer/"):
				select {
				case snapMissingEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseConcurrent:
				case <-r.Context().Done():
					return
				}
			case strings.Contains(r.URL.Path, snapPrevOK):
				select {
				case snapPrevEntered <- struct{}{}:
				default:
				}
				select {
				case <-releaseConcurrent:
				case <-r.Context().Done():
					return
				}
			case strings.Contains(r.URL.Path, snapSlowPrev):
				select {
				case <-time.After(2 * time.Second):
				case <-r.Context().Done():
					return
				}
			}
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, upstreamBaseURL+r.URL.RequestURI(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		_, _ = w.Write(buf.Bytes())
	}))
	defer proxySrv.Close()

	gcsCli := gcsstore.NewClient("conc-bkt", "hibernaut")
	gcsCli.BaseURL = proxySrv.URL
	gcsCli.NamespaceIsolation = true

	// Subtest 1: Concurrent primary (404 after 180ms) + previous (OK after 180ms) finishes in ~max(180ms, 180ms).
	t.Run("concurrent_rollback_runs_in_parallel", func(t *testing.T) {
		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "conc-job-rb", "conc-job-rb-pod")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
				},
				"status": map[string]interface{}{
					"phase":                  "Migrating",
					"lastSnapshotID":         snapMissing,
					"snapshotBucket":         "conc-bkt",
					"previousSnapshotID":     snapPrevOK,
					"previousSnapshotBucket": "conc-bkt",
					"containerName":          "trainer",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:                    k8sClient,
			webhookClientset:             k8sClient,
			dynClient:                    dynClient,
			webhookDynClient:             dynClient,
			gcsClient:                    gcsCli,
			localBucket:                  "conc-bkt",
			admissionDeadlineBudget:      24 * time.Second,
			admissionVerifyTimeout:       8 * time.Second,
			admissionVerifyDeadlineSlack: 1 * time.Second,
			log:                          logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		// Both lastSnapshotID and previousSnapshotID must enter GCS concurrently before either
		// is released; sequential verification would deadlock here until verify timeout.
		bothConcurrent := make(chan bool, 1)
		go func() {
			defer close(releaseConcurrent)
			timer := time.NewTimer(2 * time.Second)
			defer timer.Stop()
			gotMissing, gotPrev := false, false
			for !gotMissing || !gotPrev {
				select {
				case <-snapMissingEntered:
					gotMissing = true
				case <-snapPrevEntered:
					gotPrev = true
				case <-timer.C:
					bothConcurrent <- false
					return
				}
			}
			bothConcurrent <- true
		}()
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-conc-rb",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !<-bothConcurrent {
			t.Fatal("expected lastSnapshotID and previousSnapshotID verifications to run concurrently")
		}
		if !resp.Allowed {
			t.Fatalf("expected allowed rollback response, got %+v", resp.Result)
		}
		if !strings.Contains(string(resp.Patch), snapPrevOK) {
			t.Fatalf("expected rollback to %s in patch, got %s", snapPrevOK, string(resp.Patch))
		}
	})

	// Subtest 2: Happy path cancels slow N-1 immediately, and Pass-2 reinvocation hits positive cache with 0 GCS calls.
	t.Run("happy_path_cancels_prev_and_pass2_reuses_cache", func(t *testing.T) {
		indexGets.Store(0)
		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "conc-job-ok", "conc-job-ok-pod")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
				},
				"status": map[string]interface{}{
					"phase":                  "Migrating",
					"lastSnapshotID":         snapPrimaryOK,
					"snapshotBucket":         "conc-bkt",
					"previousSnapshotID":     snapSlowPrev,
					"previousSnapshotBucket": "conc-bkt",
					"containerName":          "trainer",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:                    k8sClient,
			webhookClientset:             k8sClient,
			dynClient:                    dynClient,
			webhookDynClient:             dynClient,
			gcsClient:                    gcsCli,
			localBucket:                  "conc-bkt",
			admissionDeadlineBudget:      24 * time.Second,
			admissionVerifyTimeout:       8 * time.Second,
			admissionVerifyDeadlineSlack: 1 * time.Second,
			log:                          logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		start := time.Now()
		resp1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-ok-pass1",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		elapsed1 := time.Since(start)
		if !resp1.Allowed || !strings.Contains(string(resp1.Patch), snapPrimaryOK) {
			t.Fatalf("Pass-1 failed: allowed=%v patch=%s res=%+v", resp1.Allowed, string(resp1.Patch), resp1.Result)
		}
		if elapsed1 >= 500*time.Millisecond {
			t.Fatalf("expected happy path to cancel slow N-1 (<500ms), took %v", elapsed1)
		}

		// Pass-2 reinvocation: must hit committed snapshot cache with ZERO additional GCS GETs.
		getsAfterPass1 := indexGets.Load()
		resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-ok-pass2",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp2.Allowed || !strings.Contains(string(resp2.Patch), snapPrimaryOK) {
			t.Fatalf("Pass-2 failed: allowed=%v patch=%s res=%+v", resp2.Allowed, string(resp2.Patch), resp2.Result)
		}
		if got := indexGets.Load(); got != getsAfterPass1 {
			t.Fatalf("expected Pass-2 reinvocation to reuse positive cache with 0 new GCS GETs, had %d -> %d", getsAfterPass1, got)
		}
	})

	// Subtest 3: Budget exhaustion returns transient InternalError (500) rather than forcing ColdRestart.
	t.Run("budget_exhaustion_returns_transient_internal_error", func(t *testing.T) {
		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "budget-job", "budget-job-pod")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapPrimaryOK,
					"snapshotBucket": "conc-bkt",
					"containerName":  "trainer",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:                    k8sClient,
			webhookClientset:             k8sClient,
			dynClient:                    dynClient,
			webhookDynClient:             dynClient,
			gcsClient:                    gcsCli,
			localBucket:                  "conc-bkt",
			admissionDeadlineBudget:      500 * time.Millisecond,
			admissionVerifyDeadlineSlack: 1 * time.Second,
			log:                          logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		budgetBefore := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			`hibernaut_workload_state_sync_failures_total{component="admission_budget"}`,
		)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-budget-exhaust",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError || resp.Result.Reason != metav1.StatusReasonInternalError {
			t.Fatalf("expected 500 InternalError on budget exhaustion, got allowed=%v result=%+v", resp.Allowed, resp.Result)
		}
		if !strings.Contains(resp.Result.Message, "deadline budget exhausted") {
			t.Fatalf("expected distinct deadline budget exhausted message, got %q", resp.Result.Message)
		}
		budgetAfter := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			`hibernaut_workload_state_sync_failures_total{component="admission_budget"}`,
		)
		if budgetAfter-budgetBefore != 1 {
			t.Fatalf("expected admission_budget metric incremented by 1, got %d -> %d", budgetBefore, budgetAfter)
		}
		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		phase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		if phase != "Migrating" {
			t.Fatalf("budget exhaustion must not force ColdRestart; got phase=%q", phase)
		}
	})
}

func TestHasTerminatingPodForMigration_StandbyDisownedPodIndexerParity(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	disownedTerminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "job-disown-old-0",
			Namespace:         "ml",
			UID:               "uid-disown-old-0",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				// hibernaut.gke.io/enabled stripped on disown; migration label retained.
				workload.LabelMigration: "job-disown",
			},
			Annotations: map[string]string{
				workload.AnnotationDisownedOnPreemption: "true",
				workload.AnnotationOriginalMigration:    "job-disown",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "trainer",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}

	standbyPrimaryIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	standbyDisownedIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	if err := standbyDisownedIdx.Add(disownedTerminatingPod); err != nil {
		t.Fatal(err)
	}

	var liveListCalls atomic.Int32
	k8sClient := k8sfake.NewSimpleClientset(disownedTerminatingPod.DeepCopy())
	k8sClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		liveListCalls.Add(1)
		return false, nil, nil
	})

	// Synced standby disowned indexer detects disowned terminating Pod with 0 live Pods.List calls.
	ctrlSynced := &Controller{
		clientset:                        k8sClient,
		webhookClientset:                 k8sClient,
		standbyPodIndexer:                standbyPrimaryIdx,
		standbyPodInformerSynced:         func() bool { return true },
		standbyDisownedPodIndexer:        standbyDisownedIdx,
		standbyDisownedPodInformerSynced: func() bool { return true },
		log:                              logr.Discard(),
	}
	if !ctrlSynced.hasTerminatingPodForMigration(ctx, "ml", "job-disown") {
		t.Fatal("expected synced standby disowned indexer to report terminating disowned Pod")
	}
	if got := liveListCalls.Load(); got != 0 {
		t.Fatalf("expected 0 live Pods.List calls when standby disowned indexer is synced, got %d", got)
	}

	// Unsynced standby disowned indexer falls back safely to live Pods.List.
	ctrlUnsynced := &Controller{
		clientset:                        k8sClient,
		webhookClientset:                 k8sClient,
		standbyPodIndexer:                standbyPrimaryIdx,
		standbyPodInformerSynced:         func() bool { return true },
		standbyDisownedPodIndexer:        standbyDisownedIdx,
		standbyDisownedPodInformerSynced: func() bool { return false },
		log:                              logr.Discard(),
	}
	if !ctrlUnsynced.hasTerminatingPodForMigration(ctx, "ml", "job-disown") {
		t.Fatal("expected unsynced standby disowned indexer to fall back to live Pods.List and report terminating Pod")
	}
	if got := liveListCalls.Load(); got == 0 {
		t.Fatal("expected live Pods.List fallback when standby disowned indexer is not yet synced")
	}
}

func TestMutatePod_ABIIncompatibleFailClosedDenyMessageAndNoGCSPrevFallback(t *testing.T) {
	ctx := context.Background()
	snapN := workload.FormatShardedSnapshotID("abi-deny-n", time.Unix(1796003100, 0))
	snapPrev := workload.FormatShardedSnapshotID("abi-deny-p", time.Unix(1796003050, 0))

	t.Run("fail_closed_abi_incompatible_deny_message_includes_snapshot_id", func(t *testing.T) {
		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "abi-fail-job", "abi-fail-pod")
		pod.Annotations = map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail}
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind":   "Job",
					"workloadName":   job.Name,
					"fallbackPolicy": workload.FallbackFail,
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"snapshotBucket":          "bkt-1",
					"incompatibleSnapshotIDs": []interface{}{snapN},
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:        k8sClient,
			webhookClientset: k8sClient,
			dynClient:        dynClient,
			webhookDynClient: dynClient,
			log:              logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-abi-fail",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden for ABI-incompatible fallback-policy=Fail, got allowed=%v result=%+v", resp.Allowed, resp.Result)
		}
		if !strings.Contains(resp.Result.Message, snapN) || !strings.Contains(resp.Result.Message, "ABI-incompatible") {
			t.Fatalf("expected deny message to include %q and ABI-incompatible wording, got %q", snapN, resp.Result.Message)
		}
	})

	t.Run("gcs_nil_prefers_compatible_previousSnapshotID_when_last_incompatible", func(t *testing.T) {
		job, pod, target := makeWebhookJobPodForVerifyTests("ml", "abi-nogcs-job", "abi-nogcs-pod")
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"snapshotBucket":          "bkt-n",
					"previousSnapshotID":      snapPrev,
					"previousSnapshotBucket":  "bkt-prev",
					"incompatibleSnapshotIDs": []interface{}{snapN},
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)
		ctrl := &Controller{
			clientset:        k8sClient,
			webhookClientset: k8sClient,
			dynClient:        dynClient,
			webhookDynClient: dynClient,
			gcsClient:        nil,
			log:              logr.Discard(),
		}
		rawPod, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-abi-nogcs",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), snapPrev) || !strings.Contains(string(resp.Patch), "bkt-prev") {
			t.Fatalf("expected gcs==nil branch to prefer compatible previousSnapshotID=%s in bkt-prev, got allowed=%v patch=%s", snapPrev, resp.Allowed, string(resp.Patch))
		}
		if strings.Contains(string(resp.Patch), snapN) {
			t.Fatalf("expected incompatible lastSnapshotID=%s excluded from patch, got %s", snapN, string(resp.Patch))
		}
	})
}
