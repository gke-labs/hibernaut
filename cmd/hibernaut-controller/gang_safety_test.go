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
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newGangSafetyListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		trainJobGVR:             "TrainJobList",
		lwsGVR:                  "LeaderWorkerSetList",
		rayClusterGVR:           "RayClusterList",
		rayJobGVR:               "RayJobList",
		computeClassGVR:         "ComputeClassList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
}

func TestDegradedLeaderRetainsCommittedGangCRsAndSnapshots(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		degrade  error
		wantPerm bool
		withPod  bool
		crPhase  string
	}{
		{name: "transient_no_pod_migrating", degrade: errors.New("nodes list timeout"), wantPerm: false, withPod: false, crPhase: "Migrating"},
		{name: "transient_pending_replacement", degrade: errors.New("nodes list timeout"), wantPerm: false, withPod: true, crPhase: "Migrating"},
		{name: "permanent_overlap_no_pod", degrade: &gangPreflightPermanentError{err: errors.New("vipCIDR overlaps")}, wantPerm: true, withPod: false, crPhase: "Running"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(gang.EnvMultiNodeEnabled, "true")
			var nowMu sync.Mutex
			now := time.Unix(1700000000, 0)
			getNow := func() time.Time {
				nowMu.Lock()
				defer nowMu.Unlock()
				return now
			}
			setNow := func(ts time.Time) {
				nowMu.Lock()
				now = ts
				nowMu.Unlock()
			}

			job, pod0 := makeIndexedGangJobAndPod("default", "train", "uid-job", 2, 0, "u-p0", "train-0-b", "", "", true)
			_, pod1 := makeIndexedGangJobAndPod("default", "train", "uid-job", 2, 1, "u-p1", "train-1-b", "", "", true)
			kubeObjs := []runtime.Object{makeTestNode("n0", "10.116.0.0/24"), job}
			if tc.withPod {
				pod0.Status.Phase = corev1.PodPending
				pod1.Status.Phase = corev1.PodPending
				kubeObjs = append(kubeObjs, pod0, pod1)
			}
			kube := k8sfake.NewSimpleClientset(kubeObjs...)

			store := newMultiBucketFakeGCS()
			srv := store.startServer(t)
			gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")

			var dynObjs []runtime.Object
			for i := 0; i < 2; i++ {
				smName := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, i)
				snapID := fmt.Sprintf("snap-g-%d", i)
				store.putRaw("primary-bkt", fmt.Sprintf("hibernaut/ns/default/%s/trainer/chunk-0", snapID), []byte("data"), now.Add(-2*time.Hour))
				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]any{
						"name":       smName,
						"namespace":  "default",
						"uid":        fmt.Sprintf("uid-sm-%d", i),
						"finalizers": []any{gcFinalizer},
					},
					"spec": map[string]any{
						"workloadKind":   workload.KindJob,
						"workloadName":   "train",
						"logicalKey":     "default/" + smName,
						"containerName":  "trainer",
						"fallbackPolicy": workload.FallbackColdRestart,
					},
					"status": map[string]any{
						"phase":          tc.crPhase,
						"lastSnapshotID": snapID,
						"snapshotBucket": "primary-bkt",
					},
				}}
				dynObjs = append(dynObjs, sm)
			}
			// Also seed a snapshot pinned solely by a local gang record (for orphan sweep Phase 1b).
			store.putRaw("primary-bkt", "hibernaut/ns/default/snap-gang-only/trainer/chunk-0", []byte("data"), now.Add(-2*time.Hour))

			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), dynObjs...)
			var crDeletes atomic.Int32
			dyn.PrependReactor("delete", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
				crDeletes.Add(1)
				return false, nil, nil
			})

			// Seed committed gang record while healthy, then degrade the leader.
			c := newTestGangController(t, kube, dyn, gcs, true)
			c.nowFn = getNow
			c.localBucket = "primary-bkt"
			c.missingDesiredPasses = make(map[string]int)
			c.missingDesiredSince = make(map[string]time.Time)
			c.lastStateHeartbeat = make(map[string]time.Time)
			c.failedSnapshotProtectedTill = make(map[string]time.Time)
			c.isLeader.Store(true)
			spec := &gang.Spec{ID: "uid-job", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 2}
			if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(_ *gang.Record) (*gang.Record, bool, error) {
				rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", false, now)
				rec.Phase = gang.PhaseSuspended
				rec.Members[0].SnapshotID = "snap-g-0"
				rec.Members[0].SnapshotBucket = "primary-bkt"
				rec.Members[0].PriorSnapshotID = "snap-gang-only"
				rec.Members[1].SnapshotID = "snap-g-1"
				rec.Members[1].SnapshotBucket = "primary-bkt"
				return rec, true, nil
			}); err != nil {
				t.Fatalf("seed gang record: %v", err)
			}

			c.recordMultiNodeInitDegraded(ctx, tc.degrade)
			if c.multiNodeActive() {
				t.Fatal("expected multiNodeActive=false while degraded")
			}
			if !c.multiNodeConfigured() || c.currentGang() == nil || c.currentGang().enabled {
				t.Fatal("expected multiNodeConfigured=true and non-nil c.gang with enabled=false")
			}
			_, perm := c.gangDegradedState()
			if perm != tc.wantPerm {
				t.Fatalf("permanent = %v, want %v", perm, tc.wantPerm)
			}

			// Pin choke remains active while degraded.
			if pinned, err := c.isSnapshotPinnedByGang(ctx, "primary-bkt", "default", "snap-gang-only"); err != nil || !pinned {
				t.Fatalf("expected degraded pin check to keep snap-gang-only pinned, got (%v, %v)", pinned, err)
			}
			if _, pinned, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, "primary-bkt", "default", "snap-gang-only"); err != nil || !pinned {
				t.Fatalf("expected guarded delete blocked while degraded, got pinned=%v err=%v", pinned, err)
			}

			// Reconcile across 4 passes spanning +120s (well past 2 passes and 60s gate).
			for _, delta := range []time.Duration{0, 30 * time.Second, 65 * time.Second, 120 * time.Second} {
				setNow(time.Unix(1700000000, 0).Add(delta))
				c.reconcileWorkloads(ctx)
			}
			if got := crDeletes.Load(); got != 0 {
				t.Fatalf("expected 0 CR deletes on degraded leader, got %d", got)
			}
			list, err := dyn.Resource(hibernautGVR).Namespace("default").List(ctx, metav1.ListOptions{})
			if err != nil || len(list.Items) != 2 {
				t.Fatalf("expected 2/2 gang CRs retained, got len=%d err=%v", len(list.Items), err)
			}
			if dels := store.deletes("primary-bkt"); len(dels) != 0 {
				t.Fatalf("expected 0 GCS deletes on degraded leader, got %v", dels)
			}
		})
	}
}

func TestDegradedMultiNodeRPCAdmissionAndBackgroundRetry(t *testing.T) {
	t.Setenv(gang.EnvMultiNodeEnabled, "true")
	t.Setenv(gang.EnvMultiNodeVIPCIDR, "198.18.0.0/24")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gangJob, gangPod := makeIndexedGangJobAndPod("default", "train", "uid-g", 2, 0, "", "train-0-a", "", "", true)
	rootOnlyPod := gangPod.DeepCopy()
	delete(rootOnlyPod.Annotations, gang.AnnMultiNode)
	singleJob, singlePod := makeIndexedGangJobAndPod("default", "solo", "uid-s", 1, 0, "", "solo-0-a", "", "", true)
	delete(singleJob.Annotations, gang.AnnMultiNode)
	delete(singleJob.Spec.Template.Annotations, gang.AnnMultiNode)
	delete(singlePod.Annotations, gang.AnnMultiNode)

	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), gangJob, singleJob)
	var failNodes atomic.Bool
	failNodes.Store(true)
	kube.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failNodes.Load() {
			return true, nil, apierrors.NewServerTimeout(schema.GroupResource{Resource: "nodes"}, "list", 1)
		}
		return false, nil, nil
	})
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds())
	c := newTestGangController(t, kube, dyn, nil, false)
	c.recordMultiNodeInitDegraded(ctx, errors.New("discover cluster IPv4 networks: timeout"))

	// Gang RPC returns 503 + RetryAfterMs while degraded (not terminal 403).
	var gotCode int
	var gotResp gang.RPCResponse
	body, _ := json.Marshal(gang.CutRequest{PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "u0", Gang: gang.ActionRef{ID: "uid-g", Index: 0, Gen: 1}})
	c.handleGangAgentActionTyped(ctx, internalauth.ActionGangCutRequest, "n0", body, func(code int, resp any, _ error, _ string, _ bool) {
		gotCode = code
		if r, ok := resp.(gang.RPCResponse); ok {
			gotResp = r
		}
	})
	if gotCode != http.StatusServiceUnavailable || gotResp.RetryAfterMs <= 0 {
		t.Fatalf("degraded RPC = (code=%d retryAfter=%d), want 503 with RetryAfterMs>0", gotCode, gotResp.RetryAfterMs)
	}

	// Transient degrade rejects opted-in gang Pods (Pod-annotated and root-only) retryably (500).
	for _, p := range []*corev1.Pod{gangPod, rootOnlyPod} {
		raw, _ := json.Marshal(p)
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Operation: admissionv1.Create,
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: raw},
		})
		if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
			t.Fatalf("expected retryable 500 for opted-in gang pod during transient degrade, got %+v", resp)
		}
	}

	// Single-node Pod remains admitted normally.
	rawSolo, _ := json.Marshal(singlePod)
	soloResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawSolo},
	})
	if !soloResp.Allowed {
		t.Fatalf("expected single-node pod admitted during transient degrade, got %+v", soloResp.Result)
	}

	// Background retry recovers cleanly while concurrent readers inspect state under -race.
	c.startMultiNodeInitRetryLoopWithBackoff(ctx, 10*time.Millisecond, 20*time.Millisecond)
	c.startMultiNodeInitRetryLoopWithBackoff(ctx, 10*time.Millisecond, 20*time.Millisecond)
	stopRead := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopRead:
				return
			default:
				_ = c.multiNodeActive()
				_ = c.multiNodeConfigured()
				_ = c.multiNodeRayActive()
				_, _ = c.gangDegradedState()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	time.Sleep(25 * time.Millisecond)
	failNodes.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !c.multiNodeActive() {
		time.Sleep(5 * time.Millisecond)
	}
	close(stopRead)
	wg.Wait()
	if !c.multiNodeActive() {
		t.Fatal("expected background retry to activate multi-node after Nodes LIST recovered")
	}
	if reason, perm := c.gangDegradedState(); reason != "" || perm {
		t.Fatalf("expected degraded state cleared, got reason=%q perm=%v", reason, perm)
	}
	// Calling startGangLoops again is a safe no-op via sync.Once.
	c.startGangLoops(ctx)

	// Permanent degrade does not start background retries.
	var permLists atomic.Int32
	permKube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"))
	permKube.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		permLists.Add(1)
		return false, nil, nil
	})
	cPerm := newTestGangController(t, permKube, dyn, nil, false)
	cPerm.recordMultiNodeInitDegraded(ctx, &gangPreflightPermanentError{err: errors.New("IPv6-only")})
	cPerm.startMultiNodeInitRetryLoopWithBackoff(ctx, 5*time.Millisecond, 10*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	if permLists.Load() != 0 || cPerm.multiNodeActive() {
		t.Fatalf("expected permanent degrade not to retry, lists=%d active=%v", permLists.Load(), cPerm.multiNodeActive())
	}
}

func TestGangPinDeferralReleasesNonGangFinalizerAndCachesScanError(t *testing.T) {
	clearBucketEnvForTest(t)
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	store := newMultiBucketFakeGCS()
	store.setFailList("peer-bkt", http.StatusForbidden)
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")

	delTS := metav1.NewTime(now.Add(-5 * time.Second)).UTC().Format(time.RFC3339)
	var dynObjs []runtime.Object
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("job-solo-%d", i)
		s1 := fmt.Sprintf("snap-%d-a", i)
		s2 := fmt.Sprintf("snap-%d-b", i)
		store.putRaw("primary-bkt", fmt.Sprintf("hibernaut/ns/default/%s/trainer/chunk-0", s1), []byte("a"), now)
		store.putRaw("primary-bkt", fmt.Sprintf("hibernaut/ns/default/%s/trainer/chunk-0", s2), []byte("b"), now)
		dynObjs = append(dynObjs, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":              name,
				"namespace":         "default",
				"uid":               fmt.Sprintf("uid-%d", i),
				"deletionTimestamp": delTS,
				"finalizers":        []any{gcFinalizer},
			},
			"spec": map[string]any{
				"workloadKind":  workload.KindJob,
				"workloadName":  fmt.Sprintf("solo-%d", i),
				"logicalKey":    "default/" + name,
				"containerName": "trainer",
			},
			"status": map[string]any{
				"phase":                  "Running",
				"lastSnapshotID":         s1,
				"snapshotBucket":         "primary-bkt",
				"previousSnapshotID":     s2,
				"previousSnapshotBucket": "primary-bkt",
			},
		}})
	}

	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), dynObjs...)
	c := newTestGangController(t, kube, dyn, gcs, true)
	c.nowFn = func() time.Time { return now }
	c.localBucket = "primary-bkt"
	c.missingDesiredPasses = make(map[string]int)
	c.missingDesiredSince = make(map[string]time.Time)
	c.lastStateHeartbeat = make(map[string]time.Time)
	c.failedSnapshotProtectedTill = make(map[string]time.Time)
	c.isLeader.Store(true)
	// Bounded queue without draining worker to verify non-blocking dropOnFull (no sync recursion).
	c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
	c.asyncDeletePending = make(map[string]bool)

	c.reconcileWorkloads(ctx)

	// 2 buckets (primary-bkt + peer-bkt) scanned at most once across all 10 snapshots.
	if got := store.gangListReqs.Load(); got > 2 {
		t.Fatalf("expected <= 1 failing scan (<= 2 bucket lists) across 10 snapshots, got %d", got)
	}
	if dels := store.deletes("primary-bkt"); len(dels) != 0 {
		t.Fatalf("expected snapshot deletes to stay fail-closed (0 deletes), got %v", dels)
	}
	if got := len(c.asyncDeleteCh); got != 4 {
		t.Fatalf("expected 4 deferred tasks enqueued up to buffer cap (dropOnFull), got %d", got)
	}
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("job-solo-%d", i)
		sm, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		if slices.Contains(sm.GetFinalizers(), gcFinalizer) {
			t.Fatalf("expected finalizer released on %s despite peer 403, got %v", name, sm.GetFinalizers())
		}
	}
	evs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawWarn := false
	for _, ev := range evs.Items {
		if ev.Type == corev1.EventTypeWarning && ev.Reason == events.ReasonGCSCleanupIncomplete {
			sawWarn = true
		}
	}
	if !sawWarn {
		t.Fatalf("expected %s Warning event for deferred snapshot delete", events.ReasonGCSCleanupIncomplete)
	}

	// Nil asyncDeleteCh must also return immediately without sync recursion.
	c.asyncDeleteCh = nil
	if c.enqueueDeferredPinnedSnapshotDelete("default", "snap-nil-ch", []string{"primary-bkt"}) {
		t.Fatal("expected enqueueDeferredPinnedSnapshotDelete=false when asyncDeleteCh is nil")
	}
}

func TestGangPinDeferralAllowsCompletedKindPodRerun(t *testing.T) {
	clearBucketEnvForTest(t)
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	store := newMultiBucketFakeGCS()
	store.setFailList("peer-bkt", http.StatusForbidden)
	store.putRaw("primary-bkt", "hibernaut/ns/default/snap-old/trainer/chunk-0", []byte("old"), now)
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bare-run-2",
			Namespace: "default",
			UID:       "uid-pod-2",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "my-bare-key",
				"hibernaut.gke.io/injected":    "true",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "n0",
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "example.invalid/t:1",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	target, ok := workload.ResolvePodTarget(pod)
	if !ok {
		t.Fatal("ResolvePodTarget failed for bare pod")
	}
	logicalKey := workload.BuildLogicalKey("default", target.HibernautName, target.ReplicaKey, "my-bare-key")
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]any{
			"name":       target.HibernautName,
			"namespace":  "default",
			"uid":        "uid-sm-1",
			"finalizers": []any{gcFinalizer},
			"annotations": map[string]any{
				workload.AnnotationWorkloadKey: "my-bare-key",
				annOwnerUID:                    "uid-pod-1",
			},
		},
		"spec": map[string]any{
			"workloadKind":   workload.KindPod,
			"workloadName":   target.WorkloadName,
			"logicalKey":     logicalKey,
			"containerName":  "trainer",
			"fallbackPolicy": workload.FallbackColdRestart,
		},
		"status": map[string]any{
			"phase":          "Completed",
			"gcCleanedUp":    false,
			"lastSnapshotID": "snap-old",
			"snapshotBucket": "primary-bkt",
			"activePod":      "bare-run-1",
			"activePodUID":   "uid-pod-1",
		},
	}}

	kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), pod)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), sm)
	c := newTestGangController(t, kube, dyn, gcs, true)
	c.nowFn = func() time.Time { return now }
	c.localBucket = "primary-bkt"
	c.missingDesiredPasses = make(map[string]int)
	c.missingDesiredSince = make(map[string]time.Time)
	c.lastStateHeartbeat = make(map[string]time.Time)
	c.failedSnapshotProtectedTill = make(map[string]time.Time)
	c.isLeader.Store(true)

	c.reconcileWorkloads(ctx)

	gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get CR: %v", err)
	}
	phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	if phase == "Completed" {
		t.Fatalf("expected KindPod rerun to leave Completed despite peer 403, got phase=%q", phase)
	}
	if dels := store.deletes("primary-bkt"); len(dels) != 0 {
		t.Fatalf("expected snap-old retained while peer returns 403, got deletes=%v", dels)
	}
}

func TestGangPinScanErrorCacheNeverCachesCallerCancel(t *testing.T) {
	clearBucketEnvForTest(t)
	now := time.Unix(1700000000, 0)
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	var block atomic.Bool
	block.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if block.Load() {
			started <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.nowFn = func() time.Time { return now }
	c.gang.pinCacheErrTTL = 30 * time.Second

	callerCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := c.isSnapshotPinnedByGangManifest(callerCtx, "snap-x")
		errCh <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("scan did not start")
	}
	cancel()
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	block.Store(false)
	close(release)
	time.Sleep(20 * time.Millisecond)

	pinned, err := c.isSnapshotPinnedByGangManifest(context.Background(), "snap-x")
	if err != nil || pinned {
		t.Fatalf("expected caller cancel not cached, got pinned=%v err=%v", pinned, err)
	}
}

func TestLWSAndTrainJobLiveCheckAndDesiredSetFailClosed(t *testing.T) {
	ctx := context.Background()
	gpuSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:      "trainer",
			Image:     "example.invalid/t:1",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
		}},
	}
	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc",
			Namespace: "ml",
			UID:       "uid-sts",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1",
				Kind:       workload.KindLeaderWorkerSet,
				Name:       "svc",
				UID:        "uid-lws",
				Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{Spec: gpuSpec},
		},
	}
	lwsSM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "sts-svc-0", "namespace": "ml", "uid": "uid-lws-sm"},
		"spec":       map[string]any{"workloadKind": workload.KindStatefulSet, "workloadName": "svc"},
	}}
	js := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       workload.KindJobSet,
		"metadata": map[string]any{
			"name":      "tj-run",
			"namespace": "ml",
			"uid":       "uid-js",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "trainer.kubeflow.org/v1alpha1",
				"kind":       workload.KindTrainJob,
				"name":       "tj-run",
				"uid":        "uid-tj",
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{map[string]any{
				"name":     "node",
				"replicas": int64(2),
				"template": map[string]any{"spec": map[string]any{"completions": int64(1), "parallelism": int64(1)}},
			}},
		},
	}}
	jsSM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": workload.ReplicaMigrationName(workload.KindJobSet, "tj-run", "node", 0, 0), "namespace": "ml", "uid": "uid-js-sm"},
		"spec":       map[string]any{"workloadKind": workload.KindJobSet, "workloadName": "tj-run"},
	}}

	errCases := []struct {
		name string
		mk   func(gr schema.GroupResource, name string) error
	}{
		{name: "server_timeout", mk: func(gr schema.GroupResource, _ string) error { return apierrors.NewServerTimeout(gr, "get", 1) }},
		{name: "forbidden", mk: func(gr schema.GroupResource, name string) error {
			return apierrors.NewForbidden(gr, name, errors.New("denied"))
		}},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			kube := k8sfake.NewSimpleClientset(lwsSTS)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), lwsSM, js, jsSM)
			dyn.PrependReactor("get", "leaderworkersets", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.mk(lwsGVR.GroupResource(), "svc")
			})
			dyn.PrependReactor("get", "trainjobs", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.mk(trainJobGVR.GroupResource(), "tj-run")
			})
			c := newTestGangController(t, kube, dyn, nil, true)
			c.missingDesiredPasses = make(map[string]int)
			c.missingDesiredSince = make(map[string]time.Time)

			if desired, err := c.isMigrationDesiredLiveInAPIServer(ctx, lwsSM); !desired || err == nil {
				t.Fatalf("LWS leader live check = (%v, %v), want (true, err)", desired, err)
			}
			if desired, err := c.isMigrationDesiredLiveInAPIServer(ctx, jsSM); !desired || err == nil {
				t.Fatalf("TrainJob JobSet live check = (%v, %v), want (true, err)", desired, err)
			}
			if _, complete, err := c.collectDesiredMigrations(ctx); complete || err == nil {
				t.Fatalf("collectDesiredMigrations (TrainJob err) = (complete=%v, err=%v), want (false, err)", complete, err)
			}

			// LWS-only desired set also marks incomplete.
			dynLWS := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), lwsSM)
			dynLWS.PrependReactor("get", "leaderworkersets", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.mk(lwsGVR.GroupResource(), "svc")
			})
			cLWS := newTestGangController(t, kube, dynLWS, nil, true)
			if _, complete, err := cLWS.collectDesiredMigrations(ctx); complete || err == nil {
				t.Fatalf("collectDesiredMigrations (LWS err) = (complete=%v, err=%v), want (false, err)", complete, err)
			}

			// Reconcile keeps both CRs intact.
			c.reconcileWorkloads(ctx)
			list, err := dyn.Resource(hibernautGVR).Namespace("ml").List(ctx, metav1.ListOptions{})
			if err != nil || len(list.Items) != 2 {
				t.Fatalf("expected both CRs retained, got len=%d err=%v", len(list.Items), err)
			}
		})
	}

	// lwsGVR Unsynced/Forbidden guard returns (true, nil) for LWS leader STS.
	for _, st := range []optionalCRDState{optionalCRDStateUnsynced, optionalCRDStateForbidden} {
		kube := k8sfake.NewSimpleClientset(lwsSTS)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), lwsSM)
		c := newTestGangController(t, kube, dyn, nil, true)
		c.optionalCRDStates = map[schema.GroupVersionResource]optionalCRDState{lwsGVR: st}
		c.informerGen.Store(1)
		c.informersSynced.Store(true)
		if desired, err := c.isMigrationDesiredLiveInAPIServer(ctx, lwsSM); !desired || err != nil {
			t.Fatalf("lwsGVR=%s: live check = (%v, %v), want (true, nil)", st, desired, err)
		}
	}

	// hasActiveGangRecordForLWSLeaderSM uses strict listing and fails closed on corrupt entry.
	corruptCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      gang.ShardName("uid-lws"),
			Namespace: "hibernaut-system",
			Labels: map[string]string{
				"app.kubernetes.io/part-of":   "gke-hibernaut",
				"app.kubernetes.io/component": "gang-state",
			},
		},
		Data: map[string]string{"bad": `{"schemaVersion":99,"id":"bad"}`},
	}
	cStrict := newTestGangController(t, k8sfake.NewSimpleClientset(corruptCM), nil, nil, true)
	if !cStrict.hasActiveGangRecordForLWSLeaderSM(ctx, "ml", "svc", "uid-lws", "sts-svc-0") {
		t.Fatal("expected hasActiveGangRecordForLWSLeaderSM to fail closed on unsupported schemaVersion")
	}
}

func TestGangRPCTransientResolverErrorReturns503(t *testing.T) {
	ctx := context.Background()
	_, pod := makeIndexedGangJobAndPod("default", "train", "uid-j", 2, 0, "u-0", "train-0-a", "node-0", "10.116.0.5", true)
	pod.Annotations["hibernaut.gke.io/injected"] = "true"
	pod.Annotations[gang.AnnGangID] = "uid-j"
	pod.Annotations[gang.AnnGangIndex] = "0"
	pod.Annotations[gang.AnnGangSize] = "2"
	pod.Annotations[gang.AnnGangVIP] = "198.18.0.1"
	pod.Annotations[gang.AnnGangGen] = "1"

	ref := gang.ActionRef{ID: "uid-j", Index: 0, Gen: 1, Rev: 2}
	cutBody, _ := json.Marshal(gang.CutRequest{PodNamespace: "default", PodName: pod.Name, ExpectedPodUID: "u-0", Gang: ref})
	commitBody, _ := json.Marshal(gang.ReportRequest{PodNamespace: "default", PodName: pod.Name, ExpectedPodUID: "u-0", Gang: ref, State: gang.MemberCommitted, SnapshotID: "snap-1"})
	openBody, _ := json.Marshal(gang.ReportRequest{PodNamespace: "default", PodName: pod.Name, ExpectedPodUID: "u-0", Gang: ref, State: gang.MemberOpen})

	for _, tc := range []struct {
		name   string
		action string
		body   []byte
	}{
		{name: "cut", action: internalauth.ActionGangCutRequest, body: cutBody},
		{name: "committed", action: internalauth.ActionGangReport, body: commitBody},
		{name: "open", action: internalauth.ActionGangReport, body: openBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := k8sfake.NewSimpleClientset(pod)
			kube.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewServerTimeout(schema.GroupResource{Group: "batch", Resource: "jobs"}, "get", 1)
			})
			c := newTestGangController(t, kube, nil, nil, true)
			var gotCode int
			var gotResp gang.RPCResponse
			c.handleGangAgentActionTyped(ctx, tc.action, "node-0", tc.body, func(code int, resp any, _ error, _ string, _ bool) {
				gotCode = code
				if r, ok := resp.(gang.RPCResponse); ok {
					gotResp = r
				}
			})
			if gotCode != http.StatusServiceUnavailable || gotResp.RetryAfterMs <= 0 {
				t.Fatalf("%s: got code=%d resp=%+v, want 503 with RetryAfterMs>0", tc.name, gotCode, gotResp)
			}
		})
	}

	// NotFound on non-terminating Pod still returns 403.
	cNF := newTestGangController(t, k8sfake.NewSimpleClientset(pod), nil, nil, true)
	var nfCode int
	cNF.handleGangAgentActionTyped(ctx, internalauth.ActionGangCutRequest, "node-0", cutBody, func(code int, _ any, _ error, _ string, _ bool) {
		nfCode = code
	})
	if nfCode != http.StatusForbidden {
		t.Fatalf("expected 403 on NotFound owner, got %d", nfCode)
	}
}

func TestHydrateAndSyncGangManifestUnverifiable(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	key := []byte("0123456789abcdef0123456789abcdef")
	store := newMultiBucketFakeGCS()
	srv := store.startServer(t)
	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	gcs.ManifestHMACKey = key
	gcs.RequireSignedManifests = true

	spec := &gang.Spec{ID: "uid-mk", Namespace: "default", RootKind: workload.KindJob, RootName: "mk", Size: 2, WKey: "default/mk"}
	objName := gcs.GangStateObjectName(spec.WKey)
	_, pod := makeIndexedGangJobAndPod("default", "mk", "uid-mk", 2, 0, "u0", "mk-0", "", "", true)

	// 1. Fresh (1h) unverifiable manifest -> retryable error + Warning naming object.
	store.putRaw("primary-bkt", objName, []byte(`{"wkey":"default/mk","gen":1}`), now.Add(-time.Hour))
	kube1 := k8sfake.NewSimpleClientset()
	c1 := newTestGangController(t, kube1, nil, gcs, true)
	c1.nowFn = func() time.Time { return now }
	if _, _, _, _, _, err := c1.hydrateGangFromBucket(ctx, pod, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false); err == nil {
		t.Fatal("expected retryable error on fresh unverifiable manifest")
	}
	evs1, _ := kube1.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if len(evs1.Items) == 0 || !strings.Contains(evs1.Items[0].Message, objName) {
		t.Fatalf("expected Warning event naming %s, got %+v", objName, evs1.Items)
	}

	// 2. 30h-old under 72h defaultMaxSnapshotAge -> still retryable error.
	store.putRaw("primary-bkt", objName, []byte(`{"wkey":"default/mk","gen":1}`), now.Add(-30*time.Hour))
	c1.defaultMaxSnapshotAge = 72 * time.Hour
	if _, _, _, _, _, err := c1.hydrateGangFromBucket(ctx, pod, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false); err == nil {
		t.Fatal("expected retryable error for 30h-old manifest under 72h defaultMaxSnapshotAge")
	}

	// 3. Expired (30h under 24h) with fallback-policy: Fail -> stays fail-closed, sync refuses overwrite.
	failPod := pod.DeepCopy()
	failPod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackFail
	failSM := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "job-mk-0", "namespace": "default"},
		"spec":       map[string]any{"fallbackPolicy": workload.FallbackFail},
	}}
	kubeFail := k8sfake.NewSimpleClientset()
	dynFail := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds(), failSM)
	cFail := newTestGangController(t, kubeFail, dynFail, gcs, true)
	cFail.nowFn = func() time.Time { return now }
	if _, _, _, _, _, err := cFail.hydrateGangFromBucket(ctx, failPod, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false); err == nil {
		t.Fatal("expected fallback-policy=Fail to reject expired unverifiable manifest")
	}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "", true, now)
	rec.Gen = 1
	rec.ManifestDirty = true
	rec.Members[0].HibernautName = "job-mk-0"
	if err := cFail.syncGangManifest(ctx, rec); err == nil {
		t.Fatal("expected syncGangManifest to refuse overwrite under fallback-policy=Fail")
	}

	// 4. Expired (30h under 24h) with ColdRestart -> GangHydrationSkipped, cold start, sync overwrites via CAS.
	kubeCold := k8sfake.NewSimpleClientset()
	cCold := newTestGangController(t, kubeCold, nil, gcs, true)
	cCold.nowFn = func() time.Time { return now }
	hyd, _, _, warn, _, err := cCold.hydrateGangFromBucket(ctx, pod, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false)
	if err != nil || hyd != nil || warn == "" {
		t.Fatalf("expected cold start with warning, got hyd=%v warn=%q err=%v", hyd, warn, err)
	}
	evsCold, _ := kubeCold.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if len(evsCold.Items) == 0 || evsCold.Items[0].Reason != gang.ReasonHydrationSkipped {
		t.Fatalf("expected %s event, got %+v", gang.ReasonHydrationSkipped, evsCold.Items)
	}
	if err := cCold.syncGangManifest(ctx, rec); err != nil {
		t.Fatalf("expected syncGangManifest to overwrite expired unverifiable manifest, got %v", err)
	}
	if loaded, _, ok, lErr := gcs.LoadGangState(ctx, spec.WKey); lErr != nil || !ok || loaded == nil {
		t.Fatalf("expected valid manifest after overwrite, got ok=%v err=%v", ok, lErr)
	}
}

func TestPinnedAsyncDeleteDropsOrphanSweepAndStopsTimerOnCancel(t *testing.T) {
	origBase := gangPinDeleteBaseDelay
	gangPinDeleteBaseDelay = 5 * time.Second
	t.Cleanup(func() { gangPinDeleteBaseDelay = origBase })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, false)
	c.asyncDeleteCtx = ctx
	c.asyncDeleteCh = make(chan asyncDeleteTask, 4)
	c.asyncDeletePending = make(map[string]bool)
	c.gangPinCheckFn = func(context.Context, string, string, string) (bool, error) {
		return true, nil
	}

	// Pinned orphan-sweep task is dropped without scheduling a retry timer.
	c.asyncDeleteWG.Add(1)
	c.asyncDeletePending["orphan-1"] = true
	c.runAsyncDeleteTask(ctx, asyncDeleteTask{
		dedupKey:    "orphan-1",
		bucket:      "bkt",
		ns:          "default",
		snapID:      "snap-orphan",
		orphanSweep: true,
	})
	c.asyncDeleteMu.Lock()
	orphanTimers := len(c.asyncDeleteRetryTimers)
	c.asyncDeleteMu.Unlock()
	if orphanTimers != 0 {
		t.Fatalf("expected 0 retry timers for pinned orphanSweep task, got %d", orphanTimers)
	}

	// Pinned non-orphan task schedules a timer, which is stopped on asyncDeleteCtx cancel.
	c.asyncDeleteWG.Add(1)
	c.asyncDeletePending["exp-1"] = true
	c.runAsyncDeleteTask(ctx, asyncDeleteTask{
		dedupKey: "exp-1",
		bucket:   "bkt",
		ns:       "default",
		snapID:   "snap-exp",
	})
	c.asyncDeleteMu.Lock()
	timersBefore := len(c.asyncDeleteRetryTimers)
	c.asyncDeleteMu.Unlock()
	if timersBefore != 1 {
		t.Fatalf("expected 1 retry timer for pinned non-orphan task, got %d", timersBefore)
	}
	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c.asyncDeleteMu.Lock()
		n := len(c.asyncDeleteRetryTimers)
		c.asyncDeleteMu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("expected retry timer stopped and cleared on asyncDeleteCtx cancellation")
}

func TestExtractAndSanitizeTrackingMetadataMultiNodeAnnotation(t *testing.T) {
	_, anns := extractTrackingMetadata(nil, map[string]string{gang.AnnMultiNode: "true"})
	if anns[gang.AnnMultiNode] != "true" {
		t.Fatalf("expected extractTrackingMetadata to keep %s, got %v", gang.AnnMultiNode, anns)
	}
	cOn := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
	if got := cOn.sanitizeTrackingAnnotations(map[string]string{gang.AnnMultiNode: "true"}); got[gang.AnnMultiNode] != "true" {
		t.Fatalf("expected multiNode-enabled sanitizeTrackingAnnotations to keep %s, got %v", gang.AnnMultiNode, got)
	}
	cOn.recordMultiNodeInitDegraded(context.Background(), errors.New("transient"))
	if got := cOn.sanitizeTrackingAnnotations(map[string]string{gang.AnnMultiNode: "true"}); got[gang.AnnMultiNode] != "true" {
		t.Fatalf("expected degraded sanitizeTrackingAnnotations to keep %s, got %v", gang.AnnMultiNode, got)
	}
	cOff := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, false)
	if got := cOff.sanitizeTrackingAnnotations(map[string]string{gang.AnnMultiNode: "true"}); got[gang.AnnMultiNode] != "" {
		t.Fatalf("expected multiNode-disabled sanitizeTrackingAnnotations to strip %s, got %v", gang.AnnMultiNode, got)
	}
}

func TestRayPodTmpRayTransientLookupReturnsRetryable500(t *testing.T) {
	ctx := context.Background()
	makePodWithTmpRay := func(privileged bool) *corev1.Pod {
		p := makeCtrlRayPod("default", "rc", "uid-rc", "worker", "workers", true, false)
		p.Spec.Volumes = append(p.Spec.Volumes, corev1.Volume{Name: "ray-logs", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}})
		p.Spec.Containers[0].VolumeMounts = append(p.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "ray-logs", MountPath: "/tmp/ray"})
		if privileged {
			p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
		}
		return p
	}

	// GetRayCluster ServerTimeout with /tmp/ray as sole bypass trigger -> 500.
	dynRC := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds())
	dynRC.PrependReactor("get", "rayclusters", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServerTimeout(rayClusterGVR.GroupResource(), "get", 1)
	})
	cRC := newTestRayGangController(t, k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24")), dynRC, true, true)
	raw, _ := json.Marshal(makePodWithTmpRay(false))
	resp := cRC.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on GetRayCluster timeout with /tmp/ray only, got %+v", resp)
	}

	// Privileged + /tmp/ray still bypasses because /tmp/ray is not the sole trigger.
	rawPriv, _ := json.Marshal(makePodWithTmpRay(true))
	respPriv := cRC.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawPriv}})
	if !respPriv.Allowed {
		t.Fatalf("expected privileged Ray pod bypassed, got %+v", respPriv.Result)
	}

	// GetRayJob ServerTimeout -> 500.
	rc := makeCtrlRayCluster("default", "rc", "uid-rc", 1, true, false)
	rc.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "rj", UID: "uid-rj", Controller: ptr.To(true),
	}})
	dynRJ := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	dynRJ.PrependReactor("get", "rayjobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServerTimeout(rayJobGVR.GroupResource(), "get", 1)
	})
	cRJ := newTestRayGangController(t, k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24")), dynRJ, true, true)
	respRJ := cRJ.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if respRJ.Allowed || respRJ.Result == nil || respRJ.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on GetRayJob timeout with /tmp/ray only, got %+v", respRJ)
	}

	// NotFound bypasses normally.
	dynNF := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds())
	cNF := newTestRayGangController(t, k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24")), dynNF, true, true)
	respNF := cNF.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if !respNF.Allowed {
		t.Fatalf("expected NotFound RayCluster with /tmp/ray to bypass, got %+v", respNF.Result)
	}
}

func TestGangPinManifestNilGCSAndStaleSingleflightRescan(t *testing.T) {
	clearBucketEnvForTest(t)
	ctx := context.Background()

	// Nil GCS client fails closed.
	cNil := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
	if pinned, err := cNil.isSnapshotPinnedByGangManifest(ctx, "snap-1"); !pinned || err == nil {
		t.Fatalf("expected nil GCS to fail closed (true, err), got (%v, %v)", pinned, err)
	}

	// Caller joining a slow in-flight scan started > negTTL ago re-scans once and sees the new pin.
	var nowMu sync.Mutex
	now := time.Unix(1700000000, 0)
	getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return now }
	setNow := func(ts time.Time) { nowMu.Lock(); now = ts; nowMu.Unlock() }

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var listCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/o") {
			n := listCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				close(firstStarted)
				<-releaseFirst
				_, _ = w.Write([]byte(`{"items":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"items":[{"name":"hibernaut/gangs/g/state.json","generation":"1"}]}`))
			return
		}
		b, _ := json.Marshal(gcsstore.GangState{
			SchemaVersion: gcsstore.GangStateSchemaVersion,
			WKey:          "g",
			Gen:           1,
			Size:          1,
			UpdatedAtUnix: getNow().Unix(),
			Members:       []gcsstore.GangStateMember{{Index: 0, SnapshotID: "snap-late", Bucket: "primary-bkt"}},
		})
		_, _ = w.Write(b)
	}))
	defer srv.Close()

	gcs := newTestGCSClientForController(t, srv.URL, "primary-bkt")
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.nowFn = getNow
	c.gang.pinCacheTTL = 2 * time.Second

	type pinRes struct {
		pinned bool
		err    error
	}
	ch1 := make(chan pinRes, 1)
	go func() {
		p, e := c.isSnapshotPinnedByGangManifest(ctx, "snap-late")
		ch1 <- pinRes{p, e}
	}()
	<-firstStarted

	// Advance clock by 5s (> 2s negTTL) before caller 2 joins the in-flight scan.
	setNow(time.Unix(1700000005, 0))
	ch2 := make(chan pinRes, 1)
	go func() {
		p, e := c.isSnapshotPinnedByGangManifest(ctx, "snap-late")
		ch2 <- pinRes{p, e}
	}()
	time.Sleep(25 * time.Millisecond)
	close(releaseFirst)

	r1 := <-ch1
	r2 := <-ch2
	if r1.err != nil || r1.pinned {
		t.Fatalf("caller 1 (own slow scan) = %+v, want (false, nil)", r1)
	}
	if r2.err != nil || !r2.pinned {
		t.Fatalf("caller 2 (stale joined scan) = %+v, want re-scan (true, nil)", r2)
	}
	if got := listCalls.Load(); got != 2 {
		t.Fatalf("expected 2 list calls (initial + 1 re-scan), got %d", got)
	}
}

func TestAdmissionNodeSelectorConflictBeforeGangCommitAndRaySlot(t *testing.T) {
	ctx := context.Background()

	// IndexedJob: 403 before gangCommitAdmit.
	job, pod := makeIndexedGangJobAndPod("default", "train", "uid-ns-job", 2, 0, "", "train-0-a", "", "", true)
	pod.Spec.NodeSelector = map[string]string{"pool": "other"}
	c := newTestGangController(t, k8sfake.NewSimpleClientset(job, makeTestNode("n0", "10.116.0.0/24")), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.agentNodeSelector = map[string]string{"pool": "gpu-only"}
	raw, _ := json.Marshal(pod)
	resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on nodeSelector conflict, got %+v", resp)
	}
	if rec, err := c.getGangRecord(ctx, "uid-ns-job"); err != nil || rec != nil {
		t.Fatalf("expected no gang record committed on 403, got rec=%+v err=%v", rec, err)
	}

	// RayCluster: 403 before gangAllocateRaySlot.
	rc := makeCtrlRayCluster("default", "rc", "uid-ns-rc", 1, true, true)
	rPod := makeCtrlRayPod("default", "rc", "uid-ns-rc", "worker", "workers", true, true)
	rPod.Spec.NodeSelector = map[string]string{"pool": "other"}
	dynR := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	cR := newTestRayGangController(t, k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24")), dynR, true, true)
	cR.agentNodeSelector = map[string]string{"pool": "gpu-only"}
	rawR, _ := json.Marshal(rPod)
	respR := cR.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawR}})
	if respR.Allowed || respR.Result == nil || respR.Result.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on Ray nodeSelector conflict, got %+v", respR)
	}
	if rec, err := cR.getGangRecord(ctx, "uid-ns-rc"); err != nil || rec != nil {
		t.Fatalf("expected no Ray gang record/slot allocated on 403, got rec=%+v err=%v", rec, err)
	}

	// Single-node GPU Pod (multi-node off): owner-mismatch bypass runs before the
	// nodeSelector 403 check, while a valid single-node Pod still gets 403.
	snJob, snPod := makeIndexedGangJobAndPod("default", "solo", "uid-sn-job", 1, 0, "", "solo-0-a", "", "", true)
	delete(snJob.Annotations, gang.AnnMultiNode)
	delete(snJob.Spec.Template.Annotations, gang.AnnMultiNode)
	delete(snPod.Annotations, gang.AnnMultiNode)
	snPod.Spec.NodeSelector = map[string]string{"pool": "other"}
	cSN := newTestGangController(t, k8sfake.NewSimpleClientset(snJob, makeTestNode("n0", "10.116.0.0/24")), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, false)
	cSN.agentNodeSelector = map[string]string{"pool": "gpu-only"}

	spoofPod := snPod.DeepCopy()
	spoofPod.OwnerReferences[0].UID = "uid-wrong-owner"
	rawSpoof, _ := json.Marshal(spoofPod)
	respSpoof := cSN.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawSpoof}})
	if !respSpoof.Allowed {
		t.Fatalf("expected single-node owner-mismatch Pod bypassed (not 403), got %+v", respSpoof)
	}
	mutSpoof := applyGangTestJSONPatch(t, spoofPod, respSpoof.Patch)
	if mutSpoof.Annotations["hibernaut.gke.io/injected"] == "true" {
		t.Fatalf("expected single-node owner-mismatch Pod not injected, got %v", mutSpoof.Annotations)
	}

	rawSN, _ := json.Marshal(snPod)
	respSN := cSN.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawSN}})
	if respSN.Allowed || respSN.Result == nil || respSN.Result.Code != http.StatusForbidden {
		t.Fatalf("expected valid single-node Pod with conflicting nodeSelector to get 403, got %+v", respSN)
	}
}

func TestRestoreDisplacedUserHostAliasesPreservesSameIPNonOverlapping(t *testing.T) {
	orig := []corev1.HostAlias{{IP: "10.0.0.1", Hostnames: []string{"worker-0", "app.internal"}}}
	kept := []corev1.HostAlias{
		{IP: "10.0.0.1", Hostnames: []string{"app.internal"}},
		{IP: "10.0.0.1", Hostnames: []string{"db.internal"}},
		{IP: "10.0.0.2", Hostnames: []string{"cache.internal"}},
	}
	got := restoreDisplacedUserHostAliases(kept, orig)
	if len(got) != 3 {
		t.Fatalf("expected 3 restored aliases, got %+v", got)
	}
	if !slices.Equal(got[0].Hostnames, []string{"worker-0", "app.internal"}) ||
		got[1].IP != "10.0.0.1" || !slices.Equal(got[1].Hostnames, []string{"db.internal"}) ||
		got[2].IP != "10.0.0.2" {
		t.Fatalf("unexpected restored aliases: %+v", got)
	}
}

func TestAdmissionPass2UnwindsGangHostAliasesAndSchedulingGatesOnSingleNodePath(t *testing.T) {
	ctx := context.Background()
	job, pod := makeIndexedGangJobAndPod("default", "train", "job-p2-unwind", 2, 0, "", "train-0-a", "", "", true)
	pod.Spec.HostAliases = []corev1.HostAlias{{IP: "10.0.0.9", Hostnames: []string{"db.internal"}}}
	kube := k8sfake.NewSimpleClientset(job, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")

	raw1, _ := json.Marshal(pod)
	resp1 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID: "req-1", Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw1},
	})
	if !resp1.Allowed {
		t.Fatalf("pass 1 failed: %+v", resp1.Result)
	}
	mut1 := applyGangTestJSONPatch(t, pod, resp1.Patch)
	mut1.Spec.SchedulingGates = []corev1.PodSchedulingGate{
		{Name: gang.SchedulingGateRestore},
		{Name: "example.com/keep"},
	}
	// Adding independent-tasks while multi-node=true remains set now triggers a
	// GangConfigConflict bypass, which must also unwind VIP hostAliases and gang-restore.
	mutConflict := mut1.DeepCopy()
	mutConflict.Annotations[annIndependentTasks] = "true"
	rawConflict, _ := json.Marshal(mutConflict)
	respConflict := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID: "req-2-conflict", Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: rawConflict},
	})
	if !respConflict.Allowed || len(respConflict.Patch) == 0 {
		t.Fatalf("pass 2 conflict failed: %+v", respConflict.Result)
	}
	mutConflictOut := applyGangTestJSONPatch(t, mutConflict, respConflict.Patch)
	if mutConflictOut.Annotations[workload.AnnotationBypassed] != "true" || mutConflictOut.Annotations["hibernaut.gke.io/injected"] != "" || mutConflictOut.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected GangConfigConflict bypass on pass 2, got %v", mutConflictOut.Annotations)
	}
	if len(mutConflictOut.Spec.HostAliases) != 1 || mutConflictOut.Spec.HostAliases[0].IP != "10.0.0.9" ||
		len(mutConflictOut.Spec.SchedulingGates) != 1 || mutConflictOut.Spec.SchedulingGates[0].Name != "example.com/keep" {
		t.Fatalf("expected conflict bypass to unwind gang aliases/gates, got aliases=%+v gates=%+v", mutConflictOut.Spec.HostAliases, mutConflictOut.Spec.SchedulingGates)
	}

	// Clearing multi-node and setting independent-tasks exercises the normal
	// single-node injected path on pass 2 without a GangConfigConflict.
	delete(job.Annotations, gang.AnnMultiNode)
	delete(job.Spec.Template.Annotations, gang.AnnMultiNode)
	if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update job: %v", err)
	}
	delete(mut1.Annotations, gang.AnnMultiNode)
	mut1.Annotations[annIndependentTasks] = "true"

	raw2, _ := json.Marshal(mut1)
	resp2 := c.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID: "req-2", Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw2},
	})
	if !resp2.Allowed || len(resp2.Patch) == 0 {
		t.Fatalf("pass 2 failed: %+v", resp2.Result)
	}
	mut2 := applyGangTestJSONPatch(t, mut1, resp2.Patch)
	if mut2.Annotations["hibernaut.gke.io/injected"] != "true" || mut2.Annotations[workload.AnnotationBypassed] == "true" || mut2.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected normal single-node injected path without gang stamp, got %v", mut2.Annotations)
	}
	vipCIDR := netip.MustParsePrefix(gang.DefaultVIPCIDR)
	for _, ha := range mut2.Spec.HostAliases {
		if ip, err := netip.ParseAddr(ha.IP); err == nil && vipCIDR.Contains(ip) {
			t.Fatalf("expected VIP hostAlias stripped on pass 2, got %+v", mut2.Spec.HostAliases)
		}
	}
	if len(mut2.Spec.HostAliases) != 1 || mut2.Spec.HostAliases[0].IP != "10.0.0.9" {
		t.Fatalf("expected user hostAlias preserved, got %+v", mut2.Spec.HostAliases)
	}
	if len(mut2.Spec.SchedulingGates) != 1 || mut2.Spec.SchedulingGates[0].Name != "example.com/keep" {
		t.Fatalf("expected gang-restore gate stripped and user gate kept, got %+v", mut2.Spec.SchedulingGates)
	}
}

func TestRecordParentTombstoneIncludesRayJob(t *testing.T) {
	c := newTestRayGangController(t, k8sfake.NewSimpleClientset(), nil, true, true)
	rj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayJob,
		"metadata": map[string]any{
			"name":      "rj-done",
			"namespace": "ml",
			"uid":       "uid-rj-done",
			"labels":    map[string]any{labelEnabled: "true"},
		},
		"status": map[string]any{
			"jobDeploymentStatus": "Complete",
			"jobStatus":           "SUCCEEDED",
		},
	}}
	c.recordParentTombstone(workload.KindRayJob, rj)
	if !c.completedWorkloadRemembered(workload.KindRayJob, "ml", "rj-done", types.UID("uid-rj-done")) {
		t.Fatal("expected succeeded RayJob completion tombstone to be recorded")
	}
}

func TestApplyGangEnvVarsAndLDPreloadRewriteAllDuplicates(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangID: "g1"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "trainer",
			Env: []corev1.EnvVar{
				{Name: "NCCL_SOCKET_IFNAME", Value: "eth0"},
				{Name: "NCCL_SOCKET_IFNAME", Value: "eth1"},
				{Name: "LD_PRELOAD", Value: "/lib/a.so"},
				{Name: "LD_PRELOAD", Value: "/lib/b.so"},
			},
		}}},
	}
	gctx := &gangAdmissionContext{
		spec:   &gang.Spec{Index: 0, Size: 2},
		vip:    "198.18.0.1",
		hasGPU: true,
	}
	warns := applyGangEnvVarsWithAliases(&pod.Spec.Containers[0], pod.Annotations, gctx, nil)
	ifWarnCount := 0
	for _, w := range warns {
		if strings.Contains(w, "NCCL_SOCKET_IFNAME") {
			ifWarnCount++
		}
	}
	if ifWarnCount != 1 {
		t.Fatalf("expected exactly 1 warning for duplicate NCCL_SOCKET_IFNAME, got %d (%v)", ifWarnCount, warns)
	}
	wantIF, ok := gangTransportDefaultValue("NCCL_SOCKET_IFNAME")
	if !ok {
		t.Fatal("missing NCCL_SOCKET_IFNAME transport default")
	}
	for _, e := range pod.Spec.Containers[0].Env {
		if e.Name == "NCCL_SOCKET_IFNAME" && e.Value != wantIF {
			t.Fatalf("expected all NCCL_SOCKET_IFNAME entries pinned to %q, got %q", wantIF, e.Value)
		}
		if e.Name == "LD_PRELOAD" && !strings.Contains(e.Value, gang.GateLibPath) {
			t.Fatalf("expected all LD_PRELOAD entries to include %q, got %q", gang.GateLibPath, e.Value)
		}
	}

	// Pass-2 unwind restores duplicate transport env entries in original order.
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
	c.stripPass1GangSpecMutations(pod)
	var restored []string
	for _, e := range pod.Spec.Containers[0].Env {
		if e.Name == "NCCL_SOCKET_IFNAME" {
			restored = append(restored, e.Value)
		}
	}
	if !slices.Equal(restored, []string{"eth0", "eth1"}) {
		t.Fatalf("expected duplicate NCCL_SOCKET_IFNAME restored as [eth0 eth1], got %v", restored)
	}
}

func TestDegradedClaimRestoreTargetAndRayOwnerUID(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0).UTC()
	delTS := metav1.NewTime(now)

	t.Run("live_raycluster_claim_and_owner_uid", func(t *testing.T) {
		t.Setenv(gang.EnvMultiNodeEnabled, "true")
		t.Setenv(gang.EnvMultiNodeRayEnabled, "true")

		rc := makeCtrlRayCluster("ml", "demo-rc", "uid-rc-1", 1, true, true)
		rj := makeCtrlRayJob("ml", "demo-rj", "uid-rj-1", rc.Object["spec"].(map[string]any), nil, false)
		target := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-rc", "workers", 1, "")

		pod := makeCtrlRayPod("ml", "demo-rc", "uid-rc-1", "worker", "workers", true, true)
		pod.Name = "demo-rc-workers-worker-a1"
		pod.UID = "pod-rc-1"
		pod.Spec.NodeName = "n1"
		pod.Labels[workload.LabelMigration] = target.HibernautName
		pod.Annotations["hibernaut.gke.io/injected"] = "true"
		pod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		pod.Annotations[workload.AnnotationGangSlot] = workload.FormatRayGangSlotAnnotation(workload.KindRayCluster, "demo-rc", "workers", 1)
		pod.Annotations[gang.AnnGangID] = "uid-rc-1"
		pod.Annotations[gang.AnnGangIndex] = "1"
		pod.Annotations[gang.AnnGangGen] = "1"

		fp := workload.ComputePodSpecFingerprint(workload.KindRayCluster, &pod.Spec)
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":      target.HibernautName,
				"namespace": "ml",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "ray.io/v1",
					"kind":       workload.KindRayCluster,
					"name":       "demo-rc",
					"uid":        "uid-rc-1",
					"controller": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind":    workload.KindRayCluster,
				"workloadName":    "demo-rc",
				"specFingerprint": fp,
			},
			"status": map[string]any{
				"phase":        "Running",
				"currentNode":  "n1",
				"activePod":    pod.Name,
				"activePodUID": string(pod.UID),
			},
		}}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc, rj, sm)
		c := newTestRayGangController(t, k8sfake.NewSimpleClientset(pod), dyn, false, false)
		c.nowFn = func() time.Time { return now }
		c.recordMultiNodeInitDegraded(ctx, errors.New("transient node list timeout"))
		if c.multiNodeRayActive() || !c.multiNodeRayConfigured() {
			t.Fatalf("expected degraded Ray configured (active=%v configured=%v)", c.multiNodeRayActive(), c.multiNodeRayConfigured())
		}

		if skipped, err := c.claimRestoreTargetScoped(ctx, "n1", "ml", pod.Name, string(pod.UID), target.HibernautName); err != nil || skipped {
			t.Fatalf("degraded live RayCluster claimRestoreTargetScoped: skipped=%v err=%v", skipped, err)
		}
		gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if tn, _, _ := unstructured.NestedString(gotSM.Object, "status", "targetNode"); tn != "n1" {
			t.Fatalf("expected targetNode=n1, got %q", tn)
		}

		rcUID, err := c.resolveLiveRayWorkloadOwnerUID(ctx, workload.Target{Namespace: "ml", WorkloadKind: workload.KindRayCluster, WorkloadName: "demo-rc"})
		if err != nil || rcUID != "uid-rc-1" {
			t.Fatalf("degraded resolveLiveRayWorkloadOwnerUID(RayCluster) = (%q, %v), want uid-rc-1", rcUID, err)
		}
		rjUID, err := c.resolveLiveRayWorkloadOwnerUID(ctx, workload.Target{Namespace: "ml", WorkloadKind: workload.KindRayJob, WorkloadName: "demo-rj"})
		if err != nil || rjUID != "uid-rj-1" {
			t.Fatalf("degraded resolveLiveRayWorkloadOwnerUID(RayJob) = (%q, %v), want uid-rj-1", rjUID, err)
		}

		if _, hasTarget, _, _, _ := c.resolvePodTargetDetailed(ctx, pod); !hasTarget {
			t.Fatal("expected degraded controller to resolve gang-stamped Ray pod target")
		}
		cOff := newTestRayGangController(t, k8sfake.NewSimpleClientset(pod), dyn, false, false)
		if uid, err := cOff.resolveLiveRayWorkloadOwnerUID(ctx, workload.Target{Namespace: "ml", WorkloadKind: workload.KindRayCluster, WorkloadName: "demo-rc"}); err != nil || uid != "" {
			t.Fatalf("disabled resolveLiveRayWorkloadOwnerUID = (%q, %v), want empty", uid, err)
		}
		if _, reason, _, err := cOff.verifyIncomingRayPodOwnerChain(ctx, target, pod, sm); err != nil || !strings.Contains(reason, "disabled") {
			t.Fatalf("expected verifyIncomingRayPodOwnerChain disabled when Ray is off, got reason=%q err=%v", reason, err)
		}
	})

	t.Run("terminating_live_rayjob_claim", func(t *testing.T) {
		t.Setenv(gang.EnvMultiNodeEnabled, "true")
		t.Setenv(gang.EnvMultiNodeRayEnabled, "true")

		rc := makeCtrlRayCluster("ml", "demo-rj-c2", "rc-c2", 1, true, true)
		liveRJ := makeCtrlRayJob("ml", "demo-rj", "rj-1", rc.Object["spec"].(map[string]any), nil, false)
		target := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayJob, "demo-rj", "workers", 1, "")

		pod := makeCtrlRayPod("ml", "demo-rj-c2", "rc-c2", "worker", "workers", true, true)
		pod.Name = "demo-rj-c2-workers-worker-h1g1"
		pod.UID = "pod-u1"
		pod.Spec.NodeName = "n1"
		pod.DeletionTimestamp = &delTS
		pod.Labels[workload.LabelMigration] = target.HibernautName
		pod.Annotations["hibernaut.gke.io/injected"] = "true"
		pod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		pod.Annotations[workload.AnnotationGangSlot] = workload.FormatRayGangSlotAnnotation(workload.KindRayJob, "demo-rj", "workers", 1)
		pod.Annotations[gang.AnnGangID] = "rj-1"
		pod.Annotations[gang.AnnGangIndex] = "1"
		pod.Annotations[gang.AnnGangGen] = "1"

		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":      target.HibernautName,
				"namespace": "ml",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "ray.io/v1",
					"kind":       workload.KindRayJob,
					"name":       "demo-rj",
					"uid":        "rj-1",
				}},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindRayJob,
				"workloadName": "demo-rj",
			},
			"status": map[string]any{
				"phase":        "Running",
				"currentNode":  "n1",
				"activePod":    pod.Name,
				"activePodUID": string(pod.UID),
			},
		}}
		k8s := k8sfake.NewSimpleClientset(pod)
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), liveRJ, sm)
		c := newTestRayGangController(t, k8s, dyn, true, true)
		c.nowFn = func() time.Time { return now }
		rec := &gang.Record{
			ID:            "rj-1",
			Namespace:     "ml",
			RootKind:      workload.KindRayJob,
			RootName:      "demo-rj",
			RootUID:       "rj-1",
			ChildRootName: "demo-rj-c2",
			ChildRootUID:  "rc-c2",
			Phase:         gang.PhaseCutting,
			Gen:           1,
			Size:          2,
			Members: map[int]*gang.MemberRecord{
				1: {Index: 1, PodUID: "pod-u1", PodName: pod.Name, NodeName: "n1"},
			},
		}
		if _, _, err := c.mutateGangRecord(ctx, "rj-1", func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
			t.Fatal(err)
		}
		c.recordMultiNodeInitDegraded(ctx, errors.New("transient node list timeout"))

		if skipped, err := c.claimRestoreTargetScoped(ctx, "n1", "ml", pod.Name, "pod-u1", target.HibernautName); err != nil || skipped {
			t.Fatalf("degraded terminating RayJob claimRestoreTargetScoped: skipped=%v err=%v", skipped, err)
		}
		if _, err := c.claimRestoreTargetScoped(ctx, "n2", "ml", pod.Name, "pod-u1", target.HibernautName); err == nil {
			t.Fatal("expected wrong-node terminating RayJob claim denied")
		}
	})

	t.Run("terminating_cross_cluster_claim", func(t *testing.T) {
		t.Setenv(gang.EnvMultiNodeEnabled, "true")
		t.Setenv(gang.EnvMultiNodeRayEnabled, "false")

		jobUID := types.UID("uid-job-mk-deg")
		isCtrl := true
		termPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "mk-job-2-old",
				Namespace:         "default",
				UID:               "u-old",
				DeletionTimestamp: &delTS,
				Labels: map[string]string{
					labelEnabled:                               "true",
					workload.LabelMigration:                    "mk-job-2",
					"batch.kubernetes.io/job-name":             "mk-job",
					"batch.kubernetes.io/job-completion-index": "2",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "mk-job-2",
					gang.AnnGangID:                   string(jobUID),
					gang.AnnGangIndex:                "2",
					gang.AnnGangGen:                  "2",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "mk-job",
					UID:                jobUID,
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "img:v1"}},
			},
		}
		fp := workload.ComputePodSpecFingerprint(workload.KindJob, &termPod.Spec)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(termPod), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c.nowFn = func() time.Time { return now }
		rec := gang.NewRecord(&gang.Spec{
			ID: jobUID, WKey: "default/mk-job", Namespace: "default",
			RootKind: workload.KindJob, RootName: "mk-job", Size: 4, SurvivorHold: true,
		}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, fp, true, now)
		rec.Gen = 2
		rec.Phase = gang.PhaseCutting
		rec.Members[2] = &gang.MemberRecord{Index: 2, PodUID: "u-old", PodName: termPod.Name, Namespace: "default", NodeName: "node-a", State: gang.MemberPlugged}
		if _, _, err := c.mutateGangRecord(ctx, jobUID, func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
			t.Fatal(err)
		}
		c.recordMultiNodeInitDegraded(ctx, errors.New("transient preflight timeout"))
		if c.multiNodeActive() || !c.multiNodeConfigured() {
			t.Fatalf("expected degraded multi-node configured (active=%v configured=%v)", c.multiNodeActive(), c.multiNodeConfigured())
		}

		if skipped, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err != nil || !skipped {
			t.Fatalf("degraded terminating cross-cluster claimRestoreTargetScoped: skipped=%v err=%v", skipped, err)
		}
		if _, err := c.claimRestoreTargetScoped(ctx, "node-b", "default", termPod.Name, "u-old", "mk-job-2"); err == nil {
			t.Fatal("expected wrong-node terminating cross-cluster claim denied")
		}
	})
}

func TestDegradedPass2UnwindIndependentTasksAndAtomicState(t *testing.T) {
	ctx := context.Background()
	const customCIDR = "198.19.0.0/24"
	t.Setenv(gang.EnvMultiNodeEnabled, "true")
	t.Setenv(gang.EnvMultiNodeRayEnabled, "true")
	t.Setenv(gang.EnvMultiNodeVIPCIDR, customCIDR)

	// 1. currentGangState returns a consistent snapshot across degraded <-> active transitions.
	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	cState := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, false)
	cState.recordMultiNodeInitDegraded(ctx, errors.New("transient timeout"))
	if g, reason, perm := cState.currentGangState(); g == nil || g.enabled || g.vipCIDR.String() != customCIDR || reason == "" || perm {
		t.Fatalf("unexpected degraded currentGangState: g=%+v reason=%q perm=%v", g, reason, perm)
	}
	var (
		stop atomic.Bool
		wg   sync.WaitGroup
		torn atomic.Bool
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			g, reason, _ := cState.currentGangState()
			if g == nil || (g.enabled && reason != "") || (!g.enabled && reason == "") {
				torn.Store(true)
				return
			}
		}
	}()
	for i := 0; i < 40; i++ {
		if err := cState.initMultiNode(ctx); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("initMultiNode: %v", err)
		}
		cState.recordMultiNodeInitDegraded(ctx, errors.New("transient timeout"))
	}
	stop.Store(true)
	wg.Wait()
	if torn.Load() {
		t.Fatal("currentGangState observed torn (enabled, degradedReason) snapshot")
	}

	// 2. Transient degrade excludes independent-tasks=true Pods from retryable rejection.
	_, indepPod := makeIndexedGangJobAndPod("default", "indep", "uid-indep", 2, 0, "", "indep-0-a", "", "", true)
	indepPod.Annotations[gang.AnnMultiNode] = "true"
	indepPod.Annotations[gang.AnnIndependentTasks] = "true"
	if gctx, dec, _, err := cState.gangValidateOptInDetailed(ctx, indepPod, captureGangRawPodShape(indepPod), false); err != nil || gctx != nil || dec != nil {
		t.Fatalf("expected independent-tasks Pod not rejected during transient degrade, got gctx=%+v dec=%+v err=%v", gctx, dec, err)
	}

	// 3. Pass-2 Ray bypass landing on a degraded replica restores Ray command/args and strips VIP-CIDR hostAliases.
	rc := makeCtrlRayCluster("default", "rc-p2", "uid-rc-p2", 1, true, true)
	rPod := makeCtrlRayPod("default", "rc-p2", "uid-rc-p2", "worker", "workers", true, true)
	rPod.Spec.HostAliases = []corev1.HostAlias{{IP: "10.0.0.9", Hostnames: []string{"db.internal"}}}
	origCmd := slices.Clone(rPod.Spec.Containers[0].Command)
	origArgs := slices.Clone(rPod.Spec.Containers[0].Args)
	dynR := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	kubeR := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	hmacKey := []byte("0123456789abcdef0123456789abcdef")

	cHealthy := newTestRayGangController(t, kubeR, dynR, true, true)
	cHealthy.gang.vipCIDR = netip.MustParsePrefix(customCIDR)
	cHealthy.prestopHMACKey = hmacKey
	raw1, _ := json.Marshal(rPod)
	resp1 := cHealthy.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID: "req-ray-1", Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw1},
	})
	if !resp1.Allowed {
		t.Fatalf("healthy Ray pass 1 failed: %+v", resp1.Result)
	}
	mut1 := applyGangTestJSONPatch(t, rPod, resp1.Patch)
	mut1.Annotations[gang.AnnIndependentTasks] = "true"

	cDeg := newTestRayGangController(t, kubeR, dynR, false, false)
	cDeg.prestopHMACKey = hmacKey
	cDeg.recordMultiNodeInitDegraded(ctx, errors.New("transient timeout"))
	raw2, _ := json.Marshal(mut1)
	resp2 := cDeg.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID: "req-ray-2", Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw2},
	})
	if !resp2.Allowed {
		t.Fatalf("degraded Ray pass 2 bypass failed: %+v", resp2.Result)
	}
	mut2 := applyGangTestJSONPatch(t, mut1, resp2.Patch)
	if !slices.Equal(mut2.Spec.Containers[0].Command, origCmd) || !slices.Equal(mut2.Spec.Containers[0].Args, origArgs) {
		t.Fatalf("expected Ray command/args restored on degraded pass 2: got cmd=%v args=%v, want cmd=%v args=%v",
			mut2.Spec.Containers[0].Command, mut2.Spec.Containers[0].Args, origCmd, origArgs)
	}
	vipPrefix := netip.MustParsePrefix(customCIDR)
	for _, ha := range mut2.Spec.HostAliases {
		if ip, err := netip.ParseAddr(ha.IP); err == nil && vipPrefix.Contains(ip) {
			t.Fatalf("expected VIP hostAlias in %s stripped on degraded pass 2, got %+v", customCIDR, mut2.Spec.HostAliases)
		}
	}
	if len(mut2.Spec.HostAliases) != 1 || mut2.Spec.HostAliases[0].IP != "10.0.0.9" {
		t.Fatalf("expected user hostAlias preserved on degraded pass 2, got %+v", mut2.Spec.HostAliases)
	}

	// 4. Malformed EnvMultiNodeVIPCIDR leaves degraded vipCIDR invalid.
	t.Setenv(gang.EnvMultiNodeVIPCIDR, "not-a-cidr")
	cBad := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, false)
	cBad.recordMultiNodeInitDegraded(ctx, &gangPreflightPermanentError{err: errors.New("bad cidr")})
	if g, _, perm := cBad.currentGangState(); g == nil || g.vipCIDR.IsValid() || !perm {
		t.Fatalf("expected invalid vipCIDR and permanent=true, got g=%+v perm=%v", g, perm)
	}
}
