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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newMockStorageServerForControllerTests(t *testing.T) (*httptest.Server, *sync.Map, *atomic.Int64) {
	t.Helper()
	objs := &sync.Map{}
	var deleteCalls atomic.Int64

	crc32cB64 := func(b []byte) string {
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
		return base64.StdEncoding.EncodeToString(sum[:])
	}
	var genSeq atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case strings.HasPrefix(path, "/upload/storage/v1/b/") && r.Method == http.MethodPost:
			name := r.URL.Query().Get("name")
			var buf []byte
			if r.Body != nil {
				b := make([]byte, 0, 1024)
				tmp := make([]byte, 1024)
				for {
					n, err := r.Body.Read(tmp)
					if n > 0 {
						b = append(b, tmp[:n]...)
					}
					if err != nil {
						break
					}
				}
				buf = b
			}
			objs.Store(name, buf)
			gen := strconv.FormatInt(genSeq.Add(1), 10)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":       name,
				"generation": gen,
				"size":       strconv.Itoa(len(buf)),
				"crc32c":     crc32cB64(buf),
			})
		case strings.HasPrefix(path, "/storage/v1/b/") && strings.Contains(path, "/o/") && r.Method == http.MethodGet:
			_, after, _ := strings.Cut(path, "/o/")
			name := strings.ReplaceAll(after, "%2F", "/")
			raw, ok := objs.Load(name)
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			data := raw.([]byte)
			if r.URL.Query().Get("alt") == "media" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":       name,
				"generation": "1",
				"size":       strconv.Itoa(len(data)),
				"crc32c":     crc32cB64(data),
			})
		case strings.HasPrefix(path, "/storage/v1/b/") && strings.HasSuffix(path, "/o") && r.Method == http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			type item struct {
				Name string `json:"name"`
				Size string `json:"size"`
			}
			var items []item
			objs.Range(func(k, v interface{}) bool {
				ks := k.(string)
				if strings.HasPrefix(ks, prefix) {
					items = append(items, item{Name: ks, Size: "12"})
				}
				return true
			})
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
		case strings.HasPrefix(path, "/storage/v1/b/") && strings.Contains(path, "/o/") && r.Method == http.MethodDelete:
			_, after, _ := strings.Cut(path, "/o/")
			name := strings.ReplaceAll(after, "%2F", "/")
			objs.Delete(name)
			deleteCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, objs, &deleteCalls
}

func newTestGCSClientForController(t *testing.T, serverURL, bucket string) *gcsstore.Client {
	t.Helper()
	t.Setenv("GCE_ACCESS_TOKEN", "test-controller-token")
	c := gcsstore.NewClient(bucket, "hibernaut")
	c.BaseURL = serverURL
	c.Protocol = gcsstore.GCSProtocolJSON
	c.AllowLoopbackEndpointForTest = true
	c.RequireSignedManifests = false
	c.RetryMaxAttempts = 1
	c.RetryBaseDelay = time.Millisecond
	return c
}

func TestMaxFallbackSnapshotsZeroAndOne(t *testing.T) {
	ctx := context.Background()
	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	gcs := newTestGCSClientForController(t, srv.URL, "ret-bkt")

	// Seed snapshot objects in mock GCS.
	snapID := "snap-ret-1"
	objs.Store("hibernaut/ns/ml/snap-ret-1/trainer/gcs-index.json", []byte(`{"contentUID":"snap-ret-1","containerName":"trainer","namespace":"ml","files":[{"relativePath":"manifest.yaml"},{"relativePath":"pstree.img"}]}`))
	objs.Store("hibernaut/ns/ml/snap-ret-1/trainer/pages-1.img.chunk0", []byte("chunk-bytes"))

	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeSM := func(name, phase, maxFallback string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": "ml",
					"uid":       "uid-" + name,
					"annotations": map[string]interface{}{
						workload.AnnotationMaxFallbackSnapshots: maxFallback,
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": name,
					"logicalKey":   "ml/" + name,
				},
				"status": map[string]interface{}{
					"phase":                 phase,
					"activePod":             name + "-pod",
					"containerName":         "trainer",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "ret-bkt",
					"lastSnapshotCreatedAt": now.Add(-5 * time.Minute).Format(time.RFC3339),
					"preemptionCount":       int64(3),
				},
			},
		}
	}

	healthyNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-healthy"}}
	preemptingNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-karpenter"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: "karpenter.sh/disrupted", Effect: corev1.TaintEffectNoSchedule}},
		},
	}

	// 1. maxFallbackSnapshots=0 while Migrating must NOT prune.
	smMig := makeSM("job-mig", "Migrating", "0")
	// 2. maxFallbackSnapshots=0 on Resumed pod whose node has karpenter.sh/disrupted taint must NOT prune.
	smPreempting := makeSM("job-preempt", "Resumed", "0")
	podPreempt := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-preempt-pod", Namespace: "ml"},
		Spec:       corev1.PodSpec{NodeName: "gpu-node-karpenter"},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		},
	}
	// 3. maxFallbackSnapshots=0 on Resumed pod that is terminating must NOT prune.
	delTS := metav1.NewTime(now)
	smTerm := makeSM("job-term", "Resumed", "0")
	podTerm := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-term-pod", Namespace: "ml", DeletionTimestamp: &delTS},
		Spec:       corev1.PodSpec{NodeName: "gpu-node-healthy"},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		},
	}
	// 4. maxFallbackSnapshots=1 (default) on healthy Resumed pod MUST retain lastSnapshotID.
	smKeep := makeSM("job-keep", "Resumed", "1")
	podKeep := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-keep-pod", Namespace: "ml"},
		Spec:       corev1.PodSpec{NodeName: "gpu-node-healthy"},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		},
	}
	// 5. maxFallbackSnapshots=0 on healthy Ready Resumed pod MUST prune snapshot, clear status, and preserve PreemptionCount in WorkloadState!
	smPrune := makeSM("job-prune", "Resumed", "0")
	podPrune := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "job-prune-pod", Namespace: "ml"},
		Spec:       corev1.PodSpec{NodeName: "gpu-node-healthy"},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		},
	}

	k8s := k8sfake.NewSimpleClientset(healthyNode, preemptingNode, podPreempt, podTerm, podKeep, podPrune)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smMig, smPreempting, smTerm, smKeep, smPrune)

	ctrl := &Controller{
		clientset:  k8s,
		dynClient:  dyn,
		gcsClient:  gcs,
		storageURI: "gs://ret-bkt/hibernaut",
		nowFn:      func() time.Time { return now },
		log:        logr.Discard(),
	}
	deleteCtx, cancelDel := context.WithCancel(ctx)
	defer cancelDel()
	ctrl.startAsyncDeleteWorkers(deleteCtx, 2)

	// Negative cases (must retain lastSnapshotID).
	for _, tc := range []struct {
		name string
		sm   *unstructured.Unstructured
		maxF string
	}{
		{"job-mig", smMig, "0"},
		{"job-preempt", smPreempting, "0"},
		{"job-term", smTerm, "0"},
		{"job-keep", smKeep, "1"},
	} {
		out := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, tc.sm, desiredMigration{
			Namespace:   "ml",
			Name:        tc.name,
			LogicalKey:  "ml/" + tc.name,
			Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: tc.maxF},
		})
		gotLast, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
		if gotLast != snapID {
			t.Fatalf("%s: expected lastSnapshotID=%q preserved, got %q", tc.name, snapID, gotLast)
		}
	}

	// Positive case: maxFallbackSnapshots=0 + healthy Resumed pod prunes snapshot!
	outPrune := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smPrune, desiredMigration{
		Namespace:   "ml",
		Name:        "job-prune",
		LogicalKey:  "ml/job-prune",
		Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
	})
	gotLast, _, _ := unstructured.NestedString(outPrune.Object, "status", "lastSnapshotID")
	gotCreatedAt, _, _ := unstructured.NestedString(outPrune.Object, "status", "lastSnapshotCreatedAt")
	gotDeleted, _, _ := unstructured.NestedInt64(outPrune.Object, "status", "gcDeletedSnapshots")
	if gotLast != "" || gotCreatedAt != "" || gotDeleted != 1 {
		t.Fatalf("job-prune: expected cleared lastSnapshotID & gcDeletedSnapshots=1, got last=%q createdAt=%q deleted=%d", gotLast, gotCreatedAt, gotDeleted)
	}

	// Wait briefly for async delete worker to remove objects from mock GCS.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && deleteCalls.Load() < 2 {
		time.Sleep(20 * time.Millisecond)
	}
	if deleteCalls.Load() < 2 {
		t.Fatalf("expected async GC to delete snapshot objects from storage, deleteCalls=%d", deleteCalls.Load())
	}

	// Verify WorkloadState was persisted with LastSnapshotID="" AND PreemptionCount=3 preserved!
	ws, err := gcs.LoadWorkloadState(ctx, "ml/job-prune")
	if err != nil || ws == nil {
		t.Fatalf("LoadWorkloadState after pruning: ws=%+v err=%v", ws, err)
	}
	if ws.LastSnapshotID != "" || ws.PreemptionCount != 3 {
		t.Fatalf("expected WorkloadState LastSnapshotID=\"\" and PreemptionCount=3, got %+v", ws)
	}
}

func TestMaxSnapshotAgeFreshExpiredColdRestartAndFail(t *testing.T) {
	ctx := context.Background()
	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	gcs := newTestGCSClientForController(t, srv.URL, "age-bkt")

	now := time.Date(2026, 11, 25, 16, 0, 0, 0, time.UTC)
	objs.Store("hibernaut/ns/ml/snap-fresh/trainer/gcs-index.json", []byte(`{"contentUID":"snap-fresh","containerName":"trainer","namespace":"ml","files":[{"relativePath":"manifest.yaml"},{"relativePath":"pstree.img"}]}`))
	objs.Store("hibernaut/ns/ml/snap-stale/trainer/gcs-index.json", []byte(`{"contentUID":"snap-stale","containerName":"trainer","namespace":"ml","files":[{"relativePath":"manifest.yaml"},{"relativePath":"pstree.img"}]}`))

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	makeSM := func(name, snapID string, age time.Duration, fb string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": "ml",
					"uid":       "uid-" + name,
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "2h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   name,
					"logicalKey":     "ml/" + name,
					"fallbackPolicy": fb,
				},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"containerName":         "trainer",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "age-bkt",
					"lastSnapshotCreatedAt": now.Add(-age).Format(time.RFC3339),
				},
			},
		}
	}

	smFresh := makeSM("pod-fresh", "snap-fresh", 30*time.Minute, workload.FallbackColdRestart)
	smStaleCold := makeSM("pod-stale-cold", "snap-stale", 4*time.Hour, workload.FallbackColdRestart)
	smStaleFail := makeSM("pod-stale-fail", "snap-stale", 4*time.Hour, workload.FallbackFail)

	k8s := k8sfake.NewSimpleClientset()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smFresh, smStaleCold, smStaleFail)
	ctrl := &Controller{
		clientset:        k8s,
		dynClient:        dyn,
		webhookClientset: k8s,
		webhookDynClient: dyn,
		gcsClient:        gcs,
		storageURI:       "gs://age-bkt/hibernaut",
		nowFn:            func() time.Time { return now },
		log:              logr.Discard(),
	}
	deleteCtx, cancelDel := context.WithCancel(ctx)
	defer cancelDel()
	ctrl.startAsyncDeleteWorkers(deleteCtx, 2)

	// 1. Fresh snapshot (30m < 2h) is NOT expired.
	_, expFresh, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smFresh, "ml", nil, nil, false)
	if expFresh {
		t.Fatal("expected 30m snapshot under maxSnapshotAge=2h to NOT expire")
	}

	// 2. Stale snapshot (4h > 2h) under ColdRestart expires, emits SnapshotExpired, increments coldRestartCount, clears snapshot, deletes from storage.
	updatedCold, expCold, failCold, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smStaleCold, "ml", nil, nil, false)
	if !expCold || failCold {
		t.Fatalf("expected stale ColdRestart to expire without failClosed, got expired=%v failClosed=%v", expCold, failCold)
	}
	coldSnap, _, _ := unstructured.NestedString(updatedCold.Object, "status", "lastSnapshotID")
	coldCount, _, _ := unstructured.NestedInt64(updatedCold.Object, "status", "coldRestartCount")
	if coldSnap != "" || coldCount != 1 {
		t.Fatalf("expected cleared lastSnapshotID and coldRestartCount=1, got snap=%q coldCount=%d", coldSnap, coldCount)
	}

	// 3. Stale snapshot (4h > 2h) under fallback-policy=Fail marks Failed and denies admission in webhook!
	podFail := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-stale-fail",
			Namespace: "ml",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:    "stale-fail",
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
				workload.AnnotationMaxSnapshotAge: "2h",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:latest",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	// Ensure target Hibernaut CR name matches podFail's resolved target!
	tgtFail, ok := workload.ResolvePodTarget(&podFail)
	if !ok {
		t.Fatal("failed to resolve podFail target")
	}
	smWebhookFail := makeSM(tgtFail.HibernautName, "snap-stale", 4*time.Hour, workload.FallbackFail)
	_, err := dyn.Resource(hibernautGVR).Namespace("ml").Create(ctx, smWebhookFail, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create smWebhookFail: %v", err)
	}
	podRaw, _ := json.Marshal(&podFail)
	review := &admissionv1.AdmissionReview{
		Request: &admissionv1.AdmissionRequest{
			UID:       "req-stale-fail",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: podRaw},
		},
	}
	resp := ctrl.mutatePod(ctx, review.Request)
	if resp == nil || resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
		t.Fatalf("expected webhook to deny expired snapshot under fallback-policy=Fail with 403, got %+v", resp)
	}
	gotFailCR, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tgtFail.HibernautName, metav1.GetOptions{})
	failPhase, _, _ := unstructured.NestedString(gotFailCR.Object, "status", "phase")
	if failPhase != "Failed" {
		t.Fatalf("expected Hibernaut phase=Failed after stale Fail expiration, got %q", failPhase)
	}

	// Verify SnapshotExpired Warning Event was emitted and async delete ran.
	evList, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	foundExpiredEvent := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonSnapshotExpired {
			foundExpiredEvent = true
			break
		}
	}
	if !foundExpiredEvent {
		t.Fatalf("expected Warning Event with Reason=%q, got %+v", events.ReasonSnapshotExpired, evList.Items)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && deleteCalls.Load() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if deleteCalls.Load() == 0 {
		t.Fatal("expected async snapshot deletion after SnapshotExpired")
	}
}

func TestRetentionHydrationAndCustomCRDOwner(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)

	t.Run("partial_expiry_clears_stale_lastSnapshotCreatedAt_when_prev_timestamp_unknown", func(t *testing.T) {
		// Reproduces bug where promoting a pre-v0.1.2 previousSnapshotID with unknown creation
		// timestamp left the expired lastSnapshotCreatedAt in status, causing the next reconcile
		// pass to erroneously expire and delete the promoted previousSnapshotID.
		gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer gcsSrv.Close()
		gcs := newTestGCSClientForController(t, gcsSrv.URL, "partial-ts-bkt")

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-partial-pre-v012",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   "Job",
					"workloadName":   "job-partial-pre-v012",
					"fallbackPolicy": "ColdRestart",
				},
				"status": map[string]interface{}{
					"phase":                     "Migrating",
					"containerName":             "trainer",
					"lastSnapshotID":            "snap-expired-n",
					"snapshotBucket":            "partial-ts-bkt",
					"lastSnapshotCreatedAt":     now.Add(-3 * time.Hour).Format(time.RFC3339),
					"previousSnapshotID":        "snap-legacy-n1",
					"previousSnapshotBucket":    "partial-ts-bkt",
					"previousSnapshotCreatedAt": "",
				},
			},
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{clientset: k8s, dynClient: dyn, gcsClient: gcs, storageURI: "gs://partial-ts-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}

		out1, exp1, fail1, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", nil, nil, false)
		if exp1 || fail1 {
			t.Fatalf("first pass expected partial promotion (exp=false, fail=false), got exp=%v fail=%v", exp1, fail1)
		}
		gotSnap, _, _ := unstructured.NestedString(out1.Object, "status", "lastSnapshotID")
		gotTS, _, _ := unstructured.NestedString(out1.Object, "status", "lastSnapshotCreatedAt")
		if gotSnap != "snap-legacy-n1" {
			t.Fatalf("expected snap-legacy-n1 promoted, got %q", gotSnap)
		}
		if gotTS != "" {
			t.Fatalf("expected stale lastSnapshotCreatedAt cleared to empty when prevCreatedAt is zero, got %q", gotTS)
		}

		// Second pass must NOT expire snap-legacy-n1!
		out2, exp2, fail2, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, out1, "ml", nil, nil, false)
		if exp2 || fail2 {
			t.Fatalf("second pass falsely expired promoted legacy snapshot: exp=%v fail=%v", exp2, fail2)
		}
		if stillSnap, _, _ := unstructured.NestedString(out2.Object, "status", "lastSnapshotID"); stillSnap != "snap-legacy-n1" {
			t.Fatalf("expected snap-legacy-n1 preserved on second pass, got %q", stillSnap)
		}
	})

	t.Run("buildHydratedHibernaut_sets_lastColdRestartReason_and_clears_clock_skewed_state", func(t *testing.T) {
		gcsSrv, objs, _ := newMockStorageServerForControllerTests(t)
		defer gcsSrv.Close()

		gcs := newTestGCSClientForController(t, gcsSrv.URL, "hyd-bkt")
		gcs.RequireSignedManifests = false
		snapID := "a1b2-snap-hyd-expired-1700000000"
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     now.Add(-2 * time.Hour),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcs.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)

		// Seed WorkloadState with UpdatedAt 10s ahead of controller clock (clock skew).
		if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/job-hyd",
			Namespace:             "ml",
			WorkloadKind:          "Job",
			WorkloadName:          "job-hyd",
			ContainerName:         "trainer",
			LastSnapshotID:        snapID,
			SnapshotBucket:        "hyd-bkt",
			LastSnapshotCreatedAt: now.Add(-2 * time.Hour).Format(time.RFC3339),
			Phase:                 "Migrating",
			PreemptionCount:       2,
			ColdRestartCount:      0,
			UpdatedAt:             now.Add(10 * time.Second),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		ctrl := &Controller{
			clientset:  k8sfake.NewSimpleClientset(),
			gcsClient:  gcs,
			storageURI: "gs://hyd-bkt/hibernaut",
			nowFn:      func() time.Time { return now },
			log:        logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "job-hyd",
			LogicalKey:     "ml/job-hyd",
			WorkloadKind:   "Job",
			WorkloadName:   "job-hyd",
			FallbackPolicy: workload.FallbackColdRestart,
			Annotations: map[string]string{
				workload.AnnotationMaxSnapshotAge: "1h",
			},
		}
		_, status, hydratedSnap, err := ctrl.buildHydratedHibernaut(ctx, dm, false, true)
		if err != nil {
			t.Fatalf("buildHydratedHibernaut: %v", err)
		}
		if hydratedSnap != "" {
			t.Fatalf("expected empty hydratedSnap on expired snapshot, got %q", hydratedSnap)
		}
		reason, _ := status["lastColdRestartReason"].(string)
		if !strings.Contains(reason, "exceeds maxSnapshotAge") {
			t.Fatalf("expected buildHydratedHibernaut status.lastColdRestartReason to mention exceeds maxSnapshotAge, got %q", reason)
		}
		wsAfter, loadErr := gcs.LoadWorkloadState(ctx, "ml/job-hyd")
		if loadErr != nil || wsAfter == nil {
			t.Fatalf("LoadWorkloadState after expiry: ws=%+v err=%v", wsAfter, loadErr)
		}
		if wsAfter.LastSnapshotID != "" {
			t.Fatalf("expected clock-skewed expired snapshot cleared from WorkloadState, got %q", wsAfter.LastSnapshotID)
		}
		if wsAfter.PreemptionCount != 2 || wsAfter.ColdRestartCount != 1 {
			t.Fatalf("expected PreemptionCount=2 ColdRestartCount=1 preserved, got %+v", wsAfter)
		}
	})

	t.Run("pruneFallbackSnapshotIfZeroOnResume_clears_clock_skewed_WorkloadState", func(t *testing.T) {
		gcsSrv, objs, _ := newMockStorageServerForControllerTests(t)
		defer gcsSrv.Close()
		gcs := newTestGCSClientForController(t, gcsSrv.URL, "prune-skew-bkt")
		gcs.RequireSignedManifests = false
		snapID := "c3d4-snap-prune-skew-1700000000"
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     now.Add(-5 * time.Minute),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcs.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)

		// GPU node agent wrote Resumed WorkloadState with clock 5s ahead of controller.
		if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/job-prune-skew",
			Namespace:             "ml",
			WorkloadKind:          "Job",
			WorkloadName:          "job-prune-skew",
			ContainerName:         "trainer",
			LastSnapshotID:        snapID,
			SnapshotBucket:        "prune-skew-bkt",
			LastSnapshotCreatedAt: now.Add(-5 * time.Minute).Format(time.RFC3339),
			Phase:                 "Resumed",
			PreemptionCount:       3,
			UpdatedAt:             now.Add(5 * time.Second),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-prune-skew",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxFallbackSnapshots: "0",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "job-prune-skew",
					"logicalKey":   "ml/job-prune-skew",
				},
				"status": map[string]interface{}{
					"phase":                 "Resumed",
					"activePod":             "job-prune-skew-pod2",
					"containerName":         "trainer",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "prune-skew-bkt",
					"lastSnapshotCreatedAt": now.Add(-5 * time.Minute).Format(time.RFC3339),
					"preemptionCount":       int64(3),
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "job-prune-skew-pod2", Namespace: "ml"},
			Spec:       corev1.PodSpec{NodeName: "gpu-node-2"},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "trainer", Ready: true},
				},
			},
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-2"}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset(pod, node)
		ctrl := &Controller{
			clientset:  k8s,
			dynClient:  dyn,
			gcsClient:  gcs,
			storageURI: "gs://prune-skew-bkt/hibernaut",
			nowFn:      func() time.Time { return now },
			log:        logr.Discard(),
		}
		ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, desiredMigration{
			Namespace:  "ml",
			Name:       "job-prune-skew",
			LogicalKey: "ml/job-prune-skew",
		})
		wsAfter, err := gcs.LoadWorkloadState(ctx, "ml/job-prune-skew")
		if err != nil || wsAfter == nil {
			t.Fatalf("LoadWorkloadState after prune: ws=%+v err=%v", wsAfter, err)
		}
		if wsAfter.LastSnapshotID != "" {
			t.Fatalf("clock-skewed pruned snapshot was resurrected in WorkloadState: %q", wsAfter.LastSnapshotID)
		}
		if wsAfter.PreemptionCount != 3 {
			t.Fatalf("expected PreemptionCount=3 preserved, got %d", wsAfter.PreemptionCount)
		}
	})

	t.Run("hibernautParentWorkload_honors_annOwnerUID_for_custom_CRD_KindPod", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "custom-job-0",
					"namespace": "ml",
					"uid":       "hib-uid-1",
					"annotations": map[string]interface{}{
						annOwnerUID: "custom-crd-uid-1",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "custom-worker-0",
				},
			},
		}
		kind, name, uid := hibernautParentWorkload(sm)
		if kind != workload.KindPod || name != "custom-worker-0" || uid != "custom-crd-uid-1" {
			t.Fatalf("hibernautParentWorkload = (%q, %q, %q), want (Pod, custom-worker-0, custom-crd-uid-1)", kind, name, uid)
		}
		otherOwnerWS := &gcsstore.WorkloadState{OwnerUID: "custom-crd-uid-2", LastSnapshotID: "snap-newer"}
		if belongsOther, _ := workloadStateBelongsToOtherOwner(sm, otherOwnerWS); !belongsOther {
			t.Fatal("expected workloadStateBelongsToOtherOwner to protect newer custom-CRD incarnation via annOwnerUID")
		}
		sameOwnerWS := &gcsstore.WorkloadState{HibernautUID: "hib-uid-1", OwnerUID: "custom-crd-uid-1"}
		if belongsOther, reason := workloadStateBelongsToOtherOwner(sm, sameOwnerWS); belongsOther {
			t.Fatalf("expected same custom-CRD owner to match, got belongsOther=true (%s)", reason)
		}
	})

	t.Run("storageSchemeAndLabel_report_S3_and_s3_for_s3_client", func(t *testing.T) {
		s3Cli := &gcsstore.Client{Provider: gcsstore.StorageProviderS3}
		gcsCli := &gcsstore.Client{Provider: gcsstore.StorageProviderGCS}
		if storageSchemeForClient(s3Cli) != "s3" || storageLabelForClient(s3Cli) != "S3" {
			t.Fatalf("expected s3/S3 for S3 client, got %q/%q", storageSchemeForClient(s3Cli), storageLabelForClient(s3Cli))
		}
		if storageSchemeForClient(gcsCli) != "gs" || storageLabelForClient(gcsCli) != "GCS" {
			t.Fatalf("expected gs/GCS for GCS client, got %q/%q", storageSchemeForClient(gcsCli), storageLabelForClient(gcsCli))
		}
	})
}

func TestControllerExplicitWorkloadKeyAndInterruptedSnapshotRotation(t *testing.T) {
	ctx := context.Background()
	ctrlTrue := true

	// 1. collectDesiredMigrations MUST preserve ExplicitWorkloadKey=true for webhook-injected
	// standalone Pods, custom-CRD Pods, and explicit-key PodGroup Pods, while keeping false
	// for default PodGroup Pods without a user-provided workload-key.
	t.Run("collectDesiredMigrations_preserves_ExplicitWorkloadKey_on_injected_KindPods", func(t *testing.T) {
		standaloneInjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "standalone-pod-1",
				Namespace: "ml",
				UID:       "uid-standalone-1",
				Labels:    map[string]string{"hibernaut.gke.io/enabled": "true"},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "my-standalone",
					workload.AnnotationWorkloadKey:   "ml/my-standalone",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "img:1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}}},
		}
		customInjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-worker-0",
				Namespace: "ml",
				UID:       "uid-custom-pod-0",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled": "true",
					workload.LabelReplicaIndex: "0",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "custom-run-0",
					workload.AnnotationWorkloadKey:   "ml/custom-run-0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "training.example.io/v1alpha1",
					Kind:       "TrainingRun",
					Name:       "custom-run",
					UID:        "uid-crd-owner-1",
					Controller: &ctrlTrue,
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "img:1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}}},
		}
		pgDefaultInjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pg-def-0",
				Namespace: "ml",
				UID:       "uid-pg-def-0",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":            "true",
					workload.LabelKueuePodGroupName:       "pg-def",
					workload.LabelKueuePodGroupTotalCount: "2",
					workload.LabelKueuePodGroupPodIndex:   "0",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "podgroup-pg-def-0",
					workload.AnnotationWorkloadKey:   "ml/podgroup-pg-def-0",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "img:1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}}},
		}
		pgExplicitInjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pg-exp-0",
				Namespace: "ml",
				UID:       "uid-pg-exp-0",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":            "true",
					workload.LabelKueuePodGroupName:       "pg-exp",
					workload.LabelKueuePodGroupTotalCount: "2",
					workload.LabelKueuePodGroupPodIndex:   "0",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "pg-custom-0",
					workload.AnnotationWorkloadKey:   "ml/pg-custom-0",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "img:1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
			}}},
		}

		k8s := k8sfake.NewSimpleClientset(standaloneInjected, customInjected, pgDefaultInjected, pgExplicitInjected)
		listKinds := map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			jobSetGVR:               "JobSetList",
			pyTorchJobGVR:           "PyTorchJobList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
			computeClassGVR:         "ComputeClassList",
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		desired, complete, err := ctrl.collectDesiredMigrations(ctx)
		if err != nil || !complete {
			t.Fatalf("collectDesiredMigrations failed: complete=%v err=%v", complete, err)
		}
		wantExplicit := map[string]bool{
			"ml/my-standalone":     true,
			"ml/custom-run-0":      true,
			"ml/podgroup-pg-def-0": false,
			"ml/pg-custom-0":       true,
		}
		for k, want := range wantExplicit {
			dm, ok := desired[k]
			if !ok {
				t.Fatalf("missing desired entry %q (got keys: %v)", k, desired)
			}
			if dm.ExplicitWorkloadKey != want {
				t.Fatalf("desired[%q].ExplicitWorkloadKey = %v, want %v", k, dm.ExplicitWorkloadKey, want)
			}
		}

		// Also verify buildDesiredMigrationFromPod matches collectDesiredMigrations on default vs explicit PodGroup Pods.
		for _, tc := range []struct {
			name string
			pod  *corev1.Pod
			want bool
		}{
			{"standalone_injected", standaloneInjected, true},
			{"custom_crd_injected", customInjected, true},
			{"podgroup_default_injected", pgDefaultInjected, false},
			{"podgroup_explicit_injected", pgExplicitInjected, true},
		} {
			tgt, ok := workload.ResolvePodTarget(tc.pod)
			if !ok {
				t.Fatalf("%s: ResolvePodTarget failed", tc.name)
			}
			dm, dmErr := ctrl.buildDesiredMigrationFromPod(ctx, tgt, tc.pod)
			if dmErr != nil {
				t.Fatalf("%s: buildDesiredMigrationFromPod error: %v", tc.name, dmErr)
			}
			if dm.ExplicitWorkloadKey != tc.want {
				t.Fatalf("%s: buildDesiredMigrationFromPod.ExplicitWorkloadKey = %v, want %v", tc.name, dm.ExplicitWorkloadKey, tc.want)
			}
		}
	})

	// 2. Interrupted Snapshot Recovery promoting a committed inProgressSnapshotID -> lastSnapshotID
	// MUST rotate lastSnapshotCreatedAt -> previousSnapshotCreatedAt and stamp the fresh snapshot's
	// CreatedAt so maxSnapshotAge does not falsely expire the brand-new promoted snapshot.
	t.Run("interrupted_snapshot_promotion_rotates_and_updates_lastSnapshotCreatedAt", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)
		tNow := t0.Add(5 * time.Hour)
		snapOld := "1111-snap-old"
		snapFresh := "2222-snap-fresh"

		// Fake GCS serving committed gcs-index.json with fresh CreatedAt = tNow for snapFresh.
		idxFresh := gcsstore.SnapshotIndex{
			ContentUID:    snapFresh,
			ContainerName: "trainer",
			Namespace:     "default",
			CreatedAt:     tNow,
			ChunkSize:     1024,
			TotalBytes:    256,
			TotalChunks:   2,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 128, Chunks: 1},
				{RelPath: "pstree.img", Size: 128, Chunks: 1},
			},
		}
		idxBytes, _ := json.Marshal(idxFresh)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.RequestURI(), snapFresh) && strings.Contains(r.URL.RequestURI(), "gcs-index.json") {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(idxBytes)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "tok-test")
		gcsCli := gcsstore.NewClient("bkt-promo", "hibernaut")
		gcsCli.BaseURL = srv.URL
		gcsCli.AllowLoopbackEndpointForTest = true
		gcsCli.RequireSignedManifests = false
		gcsCli.RetryMaxAttempts = 1

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "promo-job",
					"namespace": "default",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "4h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "promo-job",
					"logicalKey":     "default/promo-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                    "Snapshotting",
					"lastSnapshotID":           snapOld,
					"snapshotBucket":           "bkt-promo",
					"lastSnapshotCreatedAt":    t0.Format(time.RFC3339),
					"inProgressSnapshotID":     snapFresh,
					"inProgressSnapshotBucket": "bkt-promo",
					"containerName":            "trainer",
					"lastTransitionTime":       tNow.Add(-3 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return tNow },
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "default",
			Name:           "promo-job",
			LogicalKey:     "default/promo-job",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "promo-job",
			FallbackPolicy: workload.FallbackColdRestart,
			Annotations:    map[string]string{workload.AnnotationMaxSnapshotAge: "4h"},
		}
		promoted := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		gotLast, _, _ := unstructured.NestedString(promoted.Object, "status", "lastSnapshotID")
		gotLastTS, _, _ := unstructured.NestedString(promoted.Object, "status", "lastSnapshotCreatedAt")
		gotPrev, _, _ := unstructured.NestedString(promoted.Object, "status", "previousSnapshotID")
		gotPrevTS, _, _ := unstructured.NestedString(promoted.Object, "status", "previousSnapshotCreatedAt")
		if gotLast != snapFresh {
			t.Fatalf("expected lastSnapshotID=%q after promotion, got %q", snapFresh, gotLast)
		}
		if gotPrev != snapOld || gotPrevTS != t0.Format(time.RFC3339) {
			t.Fatalf("expected previousSnapshot rotated to (%q, %q), got (%q, %q)", snapOld, t0.Format(time.RFC3339), gotPrev, gotPrevTS)
		}
		if gotLastTS != tNow.Format(time.RFC3339) {
			t.Fatalf("expected lastSnapshotCreatedAt updated to %q, got %q", tNow.Format(time.RFC3339), gotLastTS)
		}
		// Brand-new promoted snapshot must NOT be expired by maxSnapshotAge=4h at tNow+10s!
		ctrl.nowFn = func() time.Time { return tNow.Add(10 * time.Second) }
		_, expired, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, promoted, "default", nil, &dm, false)
		if expired {
			t.Fatal("brand-new promoted snapshot was falsely expired due to stale lastSnapshotCreatedAt")
		}
	})
}

func TestControllerExpiredHydrationPodGroupEvictionAndWebhookDynClient(t *testing.T) {
	ctx := context.Background()

	// 1. Webhook Pod admission hydration (pod != nil) encountering an expired WorkloadState
	// snapshot must still emit Warning SnapshotExpired, clear state.json, and enqueue
	// deletion of the expired snapshot rather than dropping all cleanup side effects.
	t.Run("ensureOrCreateHibernaut_webhook_pod_expired_hydration_cleans_up", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(2 * time.Hour)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "wh-exp-bkt")
		gcsCli.RequireSignedManifests = false

		snapID := "snap-wh-expired-1"
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     t0,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
		objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk-bytes"))
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/wh-exp-job",
			Namespace:             "ml",
			WorkloadKind:          workload.KindJob,
			WorkloadName:          "wh-exp-job",
			ExplicitWorkloadKey:   true,
			LastSnapshotID:        snapID,
			SnapshotBucket:        "wh-exp-bkt",
			LastSnapshotCreatedAt: t0.Format(time.RFC3339),
			ContainerName:         "trainer",
			Phase:                 "Suspended",
			PreemptionCount:       2,
			UpdatedAt:             t0,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		k8s := k8sfake.NewSimpleClientset()
		asyncCtx, asyncCancel := context.WithCancel(ctx)
		defer asyncCancel()
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "wh-exp-job",
			LogicalKey:          "ml/wh-exp-job",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "wh-exp-job",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackColdRestart,
			Annotations: map[string]string{
				workload.AnnotationMaxSnapshotAge: "1h",
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wh-exp-job-pod-2",
				Namespace: "ml",
				UID:       types.UID("uid-wh-pod-2"),
			},
		}

		createdSM, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn, dm, pod, 5*time.Second)
		if err != nil {
			t.Fatalf("ensureOrCreateHibernautWithClientAndTimeout: %v", err)
		}
		if lastID, _, _ := unstructured.NestedString(createdSM.Object, "status", "lastSnapshotID"); lastID != "" {
			t.Fatalf("expected empty lastSnapshotID on expired hydration, got %q", lastID)
		}

		// Verify Warning SnapshotExpired event was emitted.
		evs, err := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		sawExpired := false
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonSnapshotExpired {
				sawExpired = true
			}
		}
		if !sawExpired {
			t.Fatalf("expected %s event during webhook Pod hydration of expired snapshot, got %d events", events.ReasonSnapshotExpired, len(evs.Items))
		}

		// Verify WorkloadState was cleared so the expired snapshot is not re-hydrated or pinned.
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/wh-exp-job")
		if err != nil {
			t.Fatalf("load WorkloadState: %v", err)
		}
		if ws == nil || ws.LastSnapshotID != "" {
			t.Fatalf("expected WorkloadState.LastSnapshotID cleared on webhook expired hydration, got %+v", ws)
		}

		// Verify async deletion removed the expired snapshot objects.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, ok := objs.Load("hibernaut/ns/ml/" + snapID + "/trainer/gcs-index.json"); !ok {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, ok := objs.Load("hibernaut/ns/ml/" + snapID + "/trainer/gcs-index.json"); ok {
			t.Fatalf("expected expired snapshot %s to be deleted after webhook hydration expiry", snapID)
		}
	})

	// 2. buildHydratedHibernaut: if LastSnapshotID is missing (404) and PreviousSnapshotID is
	// committed but expired by maxSnapshotAge, fallback-policy=Fail MUST fail closed (phase=Failed)
	// and ColdRestart MUST emit SnapshotExpired, clear state.json, and delete the expired prev snapshot.
	t.Run("buildHydratedHibernaut_missing_last_and_expired_previous_honors_fail_and_coldrestart", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(3 * time.Hour)

		for _, tc := range []struct {
			name      string
			policy    string
			wantPhase string
			wantCold  int64
		}{
			{name: "fail_closed", policy: workload.FallbackFail, wantPhase: "Failed", wantCold: 0},
			{name: "cold_restart", policy: workload.FallbackColdRestart, wantPhase: "Pending", wantCold: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, objs, _ := newMockStorageServerForControllerTests(t)
				defer srv.Close()
				gcsCli := newTestGCSClientForController(t, srv.URL, "prev-exp-bkt")
				gcsCli.RequireSignedManifests = false

				prevSnap := "snap-prev-expired-1"
				prevIdxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
					ContentUID:    prevSnap,
					Namespace:     "ml",
					ContainerName: "trainer",
					ChunkSize:     64 * 1024,
					TotalBytes:    16,
					TotalChunks:   2,
					CreatedAt:     t0,
					Files: []gcsstore.FileEntry{
						{RelPath: "manifest.yaml", Size: 8},
						{RelPath: "pstree.img", Size: 8},
					},
				})
				objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(prevSnap, "trainer"), prevIdxBytes)
				if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
					LogicalKey:                "ml/prev-exp-" + tc.name,
					Namespace:                 "ml",
					WorkloadKind:              workload.KindJob,
					WorkloadName:              "prev-exp-" + tc.name,
					ExplicitWorkloadKey:       true,
					LastSnapshotID:            "snap-missing-404",
					SnapshotBucket:            "prev-exp-bkt",
					PreviousSnapshotID:        prevSnap,
					PreviousSnapshotBucket:    "prev-exp-bkt",
					PreviousSnapshotCreatedAt: t0.Format(time.RFC3339),
					ContainerName:             "trainer",
					Phase:                     "Suspended",
					PreemptionCount:           2,
					UpdatedAt:                 t0,
				}); err != nil {
					t.Fatalf("seed WorkloadState: %v", err)
				}

				k8s := k8sfake.NewSimpleClientset()
				asyncCtx, asyncCancel := context.WithCancel(ctx)
				defer asyncCancel()
				ctrl := &Controller{
					clientset: k8s,
					gcsClient: gcsCli,
					nowFn:     func() time.Time { return curNow },
					log:       logr.Discard(),
				}
				ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

				dm := desiredMigration{
					Namespace:           "ml",
					Name:                "prev-exp-" + tc.name,
					LogicalKey:          "ml/prev-exp-" + tc.name,
					WorkloadKind:        workload.KindJob,
					WorkloadName:        "prev-exp-" + tc.name,
					ExplicitWorkloadKey: true,
					FallbackPolicy:      tc.policy,
					Annotations: map[string]string{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				}

				_, status, hydSnap, err := ctrl.buildHydratedHibernaut(ctx, dm, false, true)
				if err != nil {
					t.Fatalf("buildHydratedHibernaut: %v", err)
				}
				if hydSnap != "" {
					t.Fatalf("expected empty hydratedSnap, got %q", hydSnap)
				}
				if gotPhase, _ := status["phase"].(string); gotPhase != tc.wantPhase {
					t.Fatalf("phase = %q, want %q (status=%+v)", gotPhase, tc.wantPhase, status)
				}
				if gotCold, _ := status["coldRestartCount"].(int64); gotCold != tc.wantCold {
					t.Fatalf("coldRestartCount = %d, want %d", gotCold, tc.wantCold)
				}
				evs, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
				sawExpired := false
				for _, ev := range evs.Items {
					if ev.Reason == events.ReasonSnapshotExpired {
						sawExpired = true
					}
				}
				if !sawExpired {
					t.Fatalf("expected %s event when fallback previousSnapshotID expired", events.ReasonSnapshotExpired)
				}
				ws, err := gcsCli.LoadWorkloadState(ctx, "ml/prev-exp-"+tc.name)
				if err != nil {
					t.Fatalf("load WorkloadState: %v", err)
				}
				if ws == nil || ws.LastSnapshotID != "" || ws.PreviousSnapshotID != "" {
					t.Fatalf("expected WorkloadState snapshots cleared, got %+v", ws)
				}
			})
		}
	})

	// 2b. Partial hydration expiry: LastSnapshotID expired by maxSnapshotAge while
	// PreviousSnapshotID is still fresh must hydrate PreviousSnapshotID, emit SnapshotExpired
	// for the expired LastSnapshotID, promote state.json, and delete the expired LastSnapshotID.
	t.Run("buildHydratedHibernaut_partial_expiry_clears_expired_last_and_emits_event", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(2 * time.Hour)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "part-hyd-bkt")
		gcsCli.RequireSignedManifests = false

		expiredLast := "snap-hyd-expired-last"
		freshPrev := "snap-hyd-fresh-prev"
		freshCreatedAt := curNow.Add(-15 * time.Minute)
		expIdxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    expiredLast,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     t0,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		freshIdxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    freshPrev,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     freshCreatedAt,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(expiredLast, "trainer"), expIdxBytes)
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(freshPrev, "trainer"), freshIdxBytes)
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:                "ml/part-hyd-job",
			Namespace:                 "ml",
			WorkloadKind:              workload.KindJob,
			WorkloadName:              "part-hyd-job",
			ExplicitWorkloadKey:       true,
			LastSnapshotID:            expiredLast,
			SnapshotBucket:            "part-hyd-bkt",
			LastSnapshotCreatedAt:     t0.Format(time.RFC3339),
			PreviousSnapshotID:        freshPrev,
			PreviousSnapshotBucket:    "part-hyd-bkt",
			PreviousSnapshotCreatedAt: freshCreatedAt.Format(time.RFC3339),
			ContainerName:             "trainer",
			Phase:                     "Suspended",
			PreemptionCount:           2,
			UpdatedAt:                 t0,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		k8s := k8sfake.NewSimpleClientset()
		asyncCtx, asyncCancel := context.WithCancel(ctx)
		defer asyncCancel()
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "part-hyd-job",
			LogicalKey:          "ml/part-hyd-job",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "part-hyd-job",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackColdRestart,
			Annotations: map[string]string{
				workload.AnnotationMaxSnapshotAge: "1h",
			},
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "part-hyd-pod", Namespace: "ml", UID: types.UID("uid-part-hyd")}}
		createdSM, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn, dm, pod, 5*time.Second)
		if err != nil {
			t.Fatalf("ensureOrCreateHibernautWithClientAndTimeout: %v", err)
		}
		if gotLast, _, _ := unstructured.NestedString(createdSM.Object, "status", "lastSnapshotID"); gotLast != freshPrev {
			t.Fatalf("expected hydrated lastSnapshotID=%q, got %q", freshPrev, gotLast)
		}
		evs, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		sawExpired := false
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonSnapshotExpired && strings.Contains(ev.Message, expiredLast) {
				sawExpired = true
			}
		}
		if !sawExpired {
			t.Fatalf("expected %s event for expired %s during partial hydration fallback", events.ReasonSnapshotExpired, expiredLast)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/part-hyd-job")
		if err != nil {
			t.Fatalf("load WorkloadState: %v", err)
		}
		if ws == nil || ws.LastSnapshotID != freshPrev || ws.PreviousSnapshotID != "" {
			t.Fatalf("expected WorkloadState promoted to %q with empty previousSnapshotID, got %+v", freshPrev, ws)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, ok := objs.Load("hibernaut/ns/ml/" + expiredLast + "/trainer/gcs-index.json"); !ok {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, ok := objs.Load("hibernaut/ns/ml/" + expiredLast + "/trainer/gcs-index.json"); ok {
			t.Fatalf("expected expired LastSnapshotID %s deleted after partial hydration fallback", expiredLast)
		}
	})

	// 3. Partial expiry in syncScheduledTargetNode and reconcileInterruptedOrSupersededSnapshots:
	// when lastSnapshotID expires and previousSnapshotID is promoted, callers must adopt updatedSM
	// (never overwriting apiserver status back to the expired lastSnapshotID).
	t.Run("syncScheduledTargetNode_and_reconcileInterrupted_adopt_updatedSM_on_partial_expiry", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(2 * time.Hour)
		srv, _, _ := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "partial-bkt")

		makeSM := func(name string) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      name,
						"namespace": "ml",
						"uid":       "uid-" + name,
						"annotations": map[string]interface{}{
							workload.AnnotationMaxSnapshotAge: "1h",
						},
					},
					"spec": map[string]interface{}{
						"workloadKind":   workload.KindJob,
						"workloadName":   name,
						"logicalKey":     "ml/" + name,
						"fallbackPolicy": workload.FallbackColdRestart,
					},
					"status": map[string]interface{}{
						"phase":                     "Migrating",
						"containerName":             "trainer",
						"lastSnapshotID":            "snap-old-expired",
						"snapshotBucket":            "partial-bkt",
						"lastSnapshotCreatedAt":     t0.Format(time.RFC3339),
						"previousSnapshotID":        "snap-fresh-fallback",
						"previousSnapshotBucket":    "partial-bkt",
						"previousSnapshotCreatedAt": curNow.Add(-10 * time.Minute).Format(time.RFC3339),
					},
				},
			}
		}

		smSync := makeSM("partial-sync")
		smRec := makeSM("partial-rec")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smSync, smRec)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "partial-sync-pod",
				Namespace: "ml",
				UID:       types.UID("uid-partial-sync-pod"),
				Labels: map[string]string{
					labelEnabled: "true",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/migration-name": "partial-sync",
					annRestoreFrom:                    "snap-old-expired",
				},
			},
			Spec: corev1.PodSpec{
				NodeName: "gpu-node-2",
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
			},
		}
		k8s := k8sfake.NewSimpleClientset(pod)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		dmSync := desiredMigration{
			Namespace:    "ml",
			Name:         "partial-sync",
			LogicalKey:   "ml/partial-sync",
			WorkloadKind: workload.KindJob,
			WorkloadName: "partial-sync",
		}
		outSync := ctrl.syncScheduledTargetNode(ctx, smSync, dmSync)
		gotSync, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "partial-sync", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get partial-sync: %v", err)
		}
		if lastID, _, _ := unstructured.NestedString(gotSync.Object, "status", "lastSnapshotID"); lastID != "snap-fresh-fallback" {
			t.Fatalf("syncScheduledTargetNode reverted/lost promoted lastSnapshotID: got %q, want snap-fresh-fallback (returned=%q)",
				lastID, func() string {
					s, _, _ := unstructured.NestedString(outSync.Object, "status", "lastSnapshotID")
					return s
				}())
		}
		if targetNode, _, _ := unstructured.NestedString(gotSync.Object, "status", "targetNode"); targetNode != "gpu-node-2" {
			t.Fatalf("expected targetNode=gpu-node-2 preserved alongside promoted snapshot, got %q", targetNode)
		}

		dmRec := desiredMigration{
			Namespace:    "ml",
			Name:         "partial-rec",
			LogicalKey:   "ml/partial-rec",
			WorkloadKind: workload.KindJob,
			WorkloadName: "partial-rec",
		}
		outRec := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smRec, dmRec)
		if lastID, _, _ := unstructured.NestedString(outRec.Object, "status", "lastSnapshotID"); lastID != "snap-fresh-fallback" {
			t.Fatalf("reconcileInterruptedOrSupersededSnapshots returned stale lastSnapshotID=%q, want snap-fresh-fallback", lastID)
		}
	})

	// 4. listKueueEvictions must index upstream Kueue PodGroup Workloads named
	// "pod-<podGroupName>-<5hex>" (with job-uid="unknown" and no pod-group-name label)
	// under ns/pod-group/<podGroupName>, skip garbage ns/uid/unknown, and NOT index
	// single-Pod Workloads as PodGroups.
	t.Run("listKueueEvictions_indexes_upstream_podgroup_hashed_workload_name", func(t *testing.T) {
		pgWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-train-pg-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "unknown",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "old-deleted-worker-0",
							"uid":        "uid-old-worker-0",
						},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Evicted",
							"status": "True",
							"reason": "PreemptedDueToReclaimWithinCohort",
						},
					},
				},
			},
		}
		singlePodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-solo-name-dead1",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-solo-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "solo-name",
							"uid":        "uid-solo-pod",
						},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Evicted",
							"status": "True",
							"reason": "Preempted",
						},
					},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, pgWL, singlePodWL)
		ctrl := &Controller{
			dynClient: dyn,
			log:       logr.Discard(),
		}

		evictions := ctrl.listKueueEvictions(ctx)
		if _, hasUnknown := evictions["ml/uid/unknown"]; hasUnknown {
			t.Fatalf("listKueueEvictions must not index placeholder job-uid=unknown")
		}
		if _, hasSoloPG := evictions["ml/pod-group/solo-name"]; hasSoloPG {
			t.Fatalf("listKueueEvictions must not index single-Pod Workload under pod-group/solo-name")
		}
		recreatedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "new-worker-0",
				Namespace: "ml",
				UID:       types.UID("uid-new-worker-0"),
				Labels: map[string]string{
					workload.LabelKueuePodGroupName: "train-pg",
				},
			},
		}
		info := lookupKindPodKueueEviction(evictions, recreatedPod, recreatedPod.UID)
		if !info.evicted || info.reason != "PreemptedDueToReclaimWithinCohort" {
			t.Fatalf("expected recreated PodGroup Pod to match evicted pod-train-pg-a1b2c Workload, got %+v (keys=%v)", info, evictions)
		}
	})

	// 5. pruneFallbackSnapshotIfZeroOnResume must refuse to prune when livePod already carries
	// DisruptionTarget=True, TerminationTarget=True, or hibernaut.gke.io/evicted=true.
	t.Run("pruneFallbackSnapshotIfZeroOnResume_skips_evicting_pod_without_deletionTimestamp", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			pod  *corev1.Pod
		}{
			{
				name: "disruption_target",
				pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "p-disrupt", Namespace: "ml"},
					Spec:       corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
					Status: corev1.PodStatus{
						Phase:             corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
						Conditions:        []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}},
					},
				},
			},
			{
				name: "termination_target",
				pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "p-term", Namespace: "ml"},
					Spec:       corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
					Status: corev1.PodStatus{
						Phase:             corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
						Conditions:        []corev1.PodCondition{{Type: corev1.PodConditionType("TerminationTarget"), Status: corev1.ConditionTrue}},
					},
				},
			},
			{
				name: "evicted_annotation",
				pod: &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "p-evict-ann",
						Namespace:   "ml",
						Annotations: map[string]string{"hibernaut.gke.io/evicted": "true"},
					},
					Spec: corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
					Status: corev1.PodStatus{
						Phase:             corev1.PodRunning,
						ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
					},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, _, _ := newMockStorageServerForControllerTests(t)
				gcsCli := newTestGCSClientForController(t, srv.URL, "prune-race-bkt")
				node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1"}}
				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata": map[string]interface{}{
							"name":      "job-" + tc.name,
							"namespace": "ml",
							"annotations": map[string]interface{}{
								workload.AnnotationMaxFallbackSnapshots: "0",
							},
						},
						"spec": map[string]interface{}{
							"workloadKind": workload.KindJob,
							"workloadName": "job-" + tc.name,
							"logicalKey":   "ml/job-" + tc.name,
						},
						"status": map[string]interface{}{
							"phase":          "Resumed",
							"activePod":      tc.pod.Name,
							"lastSnapshotID": "snap-keep-during-eviction",
							"snapshotBucket": "prune-race-bkt",
						},
					},
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
					hibernautGVR: "HibernautList",
				}, sm)
				k8s := k8sfake.NewSimpleClientset(tc.pod, node)
				ctrl := &Controller{
					clientset: k8s,
					dynClient: dyn,
					gcsClient: gcsCli,
					log:       logr.Discard(),
				}
				dm := desiredMigration{Namespace: "ml", Name: "job-" + tc.name, LogicalKey: "ml/job-" + tc.name}
				ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)
				gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "job-"+tc.name, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("get Hibernaut: %v", err)
				}
				if lastID, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); lastID != "snap-keep-during-eviction" {
					t.Fatalf("pruneFallbackSnapshotIfZeroOnResume pruned lastSnapshotID while Pod had eviction signal %s (got %q)", tc.name, lastID)
				}
			})
		}
	})

	// 6. expireStaleSnapshotsIfNeeded must use webhookDynClient on the webhook path (pod != nil && dm == nil).
	t.Run("expireStaleSnapshotsIfNeeded_uses_webhookDynClient_on_webhook_path", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(2 * time.Hour)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "wh-client-exp",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "wh-client-exp",
					"logicalKey":     "ml/wh-client-exp",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"lastSnapshotID":        "snap-wh-client-stale",
					"snapshotBucket":        "bkt",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
				},
			},
		}
		mainDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		whDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		ctrl := &Controller{
			dynClient:        mainDyn,
			webhookDynClient: whDyn,
			nowFn:            func() time.Time { return curNow },
			log:              logr.Discard(),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "wh-pod", Namespace: "ml"}}
		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", pod, nil, false)
		if !expired || failClosed {
			t.Fatalf("expected expired=true failClosed=false, got expired=%v failClosed=%v", expired, failClosed)
		}
		gotWH, err := whDyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "wh-client-exp", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get from webhookDynClient: %v", err)
		}
		if gotLast, _, _ := unstructured.NestedString(gotWH.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected webhookDynClient CR status.lastSnapshotID cleared, got %q (returned=%+v)", gotLast, updated)
		}
		if len(mainDyn.Actions()) != 0 {
			t.Fatalf("expected main dynClient untouched on webhook path, got %d actions", len(mainDyn.Actions()))
		}
	})

	// 7. buildHydratedHibernautInMemory (dry-run) must keep zero storage/event side effects on expired WorkloadState.
	t.Run("buildHydratedHibernautInMemory_dryrun_zero_side_effects_on_expired_state", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(2 * time.Hour)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "dry-exp-bkt")
		gcsCli.RequireSignedManifests = false
		snapID := "snap-dry-expired-1"
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     t0,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/dry-exp-job",
			Namespace:             "ml",
			WorkloadKind:          workload.KindJob,
			WorkloadName:          "dry-exp-job",
			ExplicitWorkloadKey:   true,
			LastSnapshotID:        snapID,
			SnapshotBucket:        "dry-exp-bkt",
			LastSnapshotCreatedAt: t0.Format(time.RFC3339),
			ContainerName:         "trainer",
			Phase:                 "Suspended",
			UpdatedAt:             t0,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset: k8s,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "dry-exp-job",
			LogicalKey:          "ml/dry-exp-job",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "dry-exp-job",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackFail,
			Annotations:         map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}
		_, status, hydSnap, err := ctrl.buildHydratedHibernautInMemory(ctx, dm, false)
		if err != nil {
			t.Fatalf("buildHydratedHibernautInMemory: %v", err)
		}
		if hydSnap != "" || status["phase"] != "Failed" {
			t.Fatalf("expected dry-run Fail phase with empty snap, got snap=%q status=%+v", hydSnap, status)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/dry-exp-job")
		if err != nil || ws == nil || ws.LastSnapshotID != snapID {
			t.Fatalf("dry-run mutated WorkloadState: ws=%+v err=%v", ws, err)
		}
		evs, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if len(evs.Items) != 0 {
			t.Fatalf("dry-run emitted %d events, want 0", len(evs.Items))
		}
	})
}

func TestMaxSnapshotAgeFloorAndZeroForms(t *testing.T) {
	for _, tc := range []struct {
		raw    string
		want   time.Duration
		wantOK bool
	}{
		{raw: "", want: 0, wantOK: false},
		{raw: "0", want: 0, wantOK: true},
		{raw: "0s", want: 0, wantOK: true},
		{raw: "0m", want: 0, wantOK: true},
		{raw: "0h", want: 0, wantOK: true},
		{raw: "off", want: 0, wantOK: true},
		{raw: "Disabled", want: 0, wantOK: true},
		{raw: "none", want: 0, wantOK: true},
		{raw: "1m", want: time.Minute, wantOK: true},
		{raw: "90s", want: 90 * time.Second, wantOK: true},
		{raw: "1h30m", want: 90 * time.Minute, wantOK: true},
		{raw: "30s", want: 0, wantOK: false},
		{raw: "59s", want: 0, wantOK: false},
		{raw: "1ms", want: 0, wantOK: false},
		{raw: "-5m", want: 0, wantOK: false},
		{raw: "5", want: 0, wantOK: false},
		{raw: "abc", want: 0, wantOK: false},
	} {
		got, gotOK := parseMaxSnapshotAgeValue(tc.raw)
		if got != tc.want || gotOK != tc.wantOK {
			t.Errorf("parseMaxSnapshotAgeValue(%q) = (%v, %v), want (%v, %v)", tc.raw, got, gotOK, tc.want, tc.wantOK)
		}
	}

	ctrl := &Controller{log: logr.Discard()}
	workloadAnns := map[string]string{workload.AnnotationMaxSnapshotAge: "2h"}
	for _, tc := range []struct {
		podValue string
		want     time.Duration
	}{
		{podValue: "30s", want: 2 * time.Hour},
		{podValue: "0m", want: 0},
		{podValue: "45m", want: 45 * time.Minute},
	} {
		podAnns := map[string]string{workload.AnnotationMaxSnapshotAge: tc.podValue}
		if got := ctrl.effectiveMaxSnapshotAge(nil, podAnns, workloadAnns); got != tc.want {
			t.Errorf("effectiveMaxSnapshotAge(pod=%q, workload=2h) = %v, want %v", tc.podValue, got, tc.want)
		}
	}
}

// TestMaxSnapshotAgeFallbacksAndKindPodGuards reproduces and verifies:
//   - Bug 1A: expired previousSnapshotID is rejected when lastSnapshotID is fresh (both when
//     restoreTargetSnapshotID targets previousSnapshotID and when fresh lastSnapshotID is
//     uncommitted and mutatePod considers rolling back to previousSnapshotID) and omitted on hydration.
//   - Bug 1B: interrupted capture recovery (Step 2) does not roll back to an expired lastSnapshotID
//     (where preemption N+1 fails mid-capture while snapshot N is past maxSnapshotAge).
//   - Bug 1C: when both lastSnapshotID and previousSnapshotID expire while restoreTargetSnapshotID
//     targets previousSnapshotID, annExpiredSnapshotID records both IDs so an already-admitted
//     Pending Pod targeting previousSnapshotID still triggers ColdRestart instead of failing.
//   - Bug 2: listKueueEvictions and lookupKindPodKueueEviction do not falsely mark a running
//     PodGroup as evicted when an unrelated Job or single-Pod Workload shares the PodGroup name.
//   - Bug 3: shouldRetainSuspendedKindPod honors hibernaut.gke.io/purge-on-delete="true".
func TestMaxSnapshotAgeFallbacksAndKindPodGuards(t *testing.T) {
	ctx := context.Background()

	seedIndex := func(t *testing.T, objs *sync.Map, gcsCli *gcsstore.Client, ns, snapID string, createdAt time.Time) {
		t.Helper()
		idxBytes, err := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     ns,
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     createdAt,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		if err != nil {
			t.Fatalf("marshal index %s: %v", snapID, err)
		}
		objs.Store(gcsCli.WithNamespace(ns).SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
		objs.Store("hibernaut/ns/"+ns+"/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk"))
	}

	t.Run("expireStaleSnapshots_rejects_expired_previous_when_targeted_while_last_is_fresh", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		freshTime := curNow.Add(-5 * time.Minute)
		staleTime := curNow.Add(-3 * time.Hour)

		for _, tc := range []struct {
			name           string
			policy         string
			wantFailClosed bool
			wantPhase      string
			wantCold       int64
		}{
			{name: "cold_restart", policy: workload.FallbackColdRestart, wantFailClosed: false, wantPhase: "Pending", wantCold: 1},
			{name: "fail_closed", policy: workload.FallbackFail, wantFailClosed: true, wantPhase: "Failed", wantCold: 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, objs, _ := newMockStorageServerForControllerTests(t)
				defer srv.Close()
				gcsCli := newTestGCSClientForController(t, srv.URL, "age-bkt")
				gcsCli.RequireSignedManifests = false
				seedIndex(t, objs, gcsCli, "ml", "snap-fresh-n", freshTime)
				seedIndex(t, objs, gcsCli, "ml", "snap-stale-prev", staleTime)

				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata": map[string]interface{}{
							"name":      "prev-target-job",
							"namespace": "ml",
							"uid":       "uid-prev-target",
							"annotations": map[string]interface{}{
								workload.AnnotationMaxSnapshotAge: "1h",
							},
						},
						"spec": map[string]interface{}{
							"workloadKind":   workload.KindJob,
							"workloadName":   "prev-target-job",
							"logicalKey":     "ml/prev-target-job",
							"fallbackPolicy": tc.policy,
						},
						"status": map[string]interface{}{
							"phase":                     "Migrating",
							"containerName":             "trainer",
							"lastSnapshotID":            "snap-fresh-n",
							"snapshotBucket":            "age-bkt",
							"lastSnapshotCreatedAt":     freshTime.Format(time.RFC3339),
							"previousSnapshotID":        "snap-stale-prev",
							"previousSnapshotBucket":    "age-bkt",
							"previousSnapshotCreatedAt": staleTime.Format(time.RFC3339),
							"restoreTargetSnapshotID":   "snap-stale-prev",
						},
					},
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
					hibernautGVR: "HibernautList",
				}, sm)
				k8s := k8sfake.NewSimpleClientset()
				asyncCtx, asyncCancel := context.WithCancel(ctx)
				defer asyncCancel()
				ctrl := &Controller{
					clientset: k8s,
					dynClient: dyn,
					gcsClient: gcsCli,
					nowFn:     func() time.Time { return curNow },
					log:       logr.Discard(),
				}
				ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "prev-target-job-pod-2",
						Namespace: "ml",
						Annotations: map[string]string{
							workload.AnnotationFallbackPolicy: tc.policy,
							workload.AnnotationMaxSnapshotAge: "1h",
						},
					},
				}
				updated, expired, failClosed, denyMsg := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", pod, nil, false)
				if !expired {
					t.Fatalf("expected expired=true when restoreTargetSnapshotID targets expired previousSnapshotID")
				}
				if failClosed != tc.wantFailClosed {
					t.Fatalf("failClosed = %v, want %v (denyMsg=%q)", failClosed, tc.wantFailClosed, denyMsg)
				}
				gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
				gotPrev, _, _ := unstructured.NestedString(updated.Object, "status", "previousSnapshotID")
				gotRT, _, _ := unstructured.NestedString(updated.Object, "status", "restoreTargetSnapshotID")
				gotCold, _, _ := unstructured.NestedInt64(updated.Object, "status", "coldRestartCount")
				if gotPhase != tc.wantPhase || gotPrev != "" || gotRT != "" || gotCold != tc.wantCold {
					t.Fatalf("unexpected status after targeted prev expiry: phase=%q prev=%q rt=%q cold=%d", gotPhase, gotPrev, gotRT, gotCold)
				}
				if !tc.wantFailClosed {
					if !strings.Contains(updated.GetAnnotations()[annExpiredSnapshotID], "snap-stale-prev") {
						t.Fatalf("expected annExpiredSnapshotID to record snap-stale-prev, got %q", updated.GetAnnotations()[annExpiredSnapshotID])
					}
					gotExh, _, _ := unstructured.NestedString(updated.Object, "status", "exhaustedSnapshotID")
					if gotExh != "snap-fresh-n" {
						t.Fatalf("expected exhaustedSnapshotID=snap-fresh-n so failed lastSnapshotID is not retried, got %q", gotExh)
					}
				}
			})
		}
	})

	t.Run("expireStaleSnapshots_prunes_expired_previous_while_keeping_fresh_last", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		freshTime := curNow.Add(-5 * time.Minute)
		staleTime := curNow.Add(-3 * time.Hour)

		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "age-bkt")
		gcsCli.RequireSignedManifests = false
		seedIndex(t, objs, gcsCli, "ml", "snap-stale-prev", staleTime)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "prune-prev-job",
					"namespace": "ml",
					"uid":       "uid-prune-prev",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "prune-prev-job",
					"logicalKey":     "ml/prune-prev-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                     "Migrating",
					"containerName":             "trainer",
					"lastSnapshotID":            "snap-fresh-uncommitted",
					"snapshotBucket":            "age-bkt",
					"lastSnapshotCreatedAt":     freshTime.Format(time.RFC3339),
					"previousSnapshotID":        "snap-stale-prev",
					"previousSnapshotBucket":    "age-bkt",
					"previousSnapshotCreatedAt": staleTime.Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset()
		asyncCtx, asyncCancel := context.WithCancel(ctx)
		defer asyncCancel()
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", nil, nil, false)
		if expired || failClosed {
			t.Fatalf("expected expired=false failClosed=false when fresh lastSnapshotID remains, got expired=%v failClosed=%v", expired, failClosed)
		}
		gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID")
		gotPrev, _, _ := unstructured.NestedString(updated.Object, "status", "previousSnapshotID")
		if gotLast != "snap-fresh-uncommitted" || gotPrev != "" {
			t.Fatalf("expected fresh lastSnapshotID preserved and expired previousSnapshotID cleared, got last=%q prev=%q", gotLast, gotPrev)
		}
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if _, ok := objs.Load(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("snap-stale-prev", "trainer")); !ok {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if _, ok := objs.Load(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("snap-stale-prev", "trainer")); ok {
			t.Fatalf("expected expired previousSnapshotID snap-stale-prev to be deleted from storage")
		}
	})

	t.Run("expireStaleSnapshots_records_both_ids_when_both_expire_with_prev_target", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		staleLast := curNow.Add(-2 * time.Hour)
		stalePrev := curNow.Add(-4 * time.Hour)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "both-stale-job",
					"namespace": "ml",
					"uid":       "uid-both-stale",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "both-stale-job",
					"logicalKey":     "ml/both-stale-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                     "Migrating",
					"containerName":             "trainer",
					"lastSnapshotID":            "snap-stale-2",
					"lastSnapshotCreatedAt":     staleLast.Format(time.RFC3339),
					"previousSnapshotID":        "snap-stale-1",
					"previousSnapshotCreatedAt": stalePrev.Format(time.RFC3339),
					"restoreTargetSnapshotID":   "snap-stale-1",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", nil, nil, false)
		if !expired || failClosed {
			t.Fatalf("expected expired=true failClosed=false, got expired=%v failClosed=%v", expired, failClosed)
		}
		gotAnn := updated.GetAnnotations()[annExpiredSnapshotID]
		if !strings.Contains(gotAnn, "snap-stale-1") || !strings.Contains(gotAnn, "snap-stale-2") {
			t.Fatalf("expected annExpiredSnapshotID to include both snap-stale-1 and snap-stale-2, got %q", gotAnn)
		}
	})

	t.Run("interrupted_capture_recovery_refuses_rollback_to_expired_lastSnapshotID", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		staleTime := curNow.Add(-14 * 24 * time.Hour)

		for _, tc := range []struct {
			name      string
			policy    string
			wantPhase string
			wantCold  int64
		}{
			{name: "cold_restart", policy: workload.FallbackColdRestart, wantPhase: "Migrating (ColdRestart)", wantCold: 1},
			{name: "fail_closed", policy: workload.FallbackFail, wantPhase: "Failed", wantCold: 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, objs, _ := newMockStorageServerForControllerTests(t)
				defer srv.Close()
				gcsCli := newTestGCSClientForController(t, srv.URL, "int-bkt")
				gcsCli.RequireSignedManifests = false
				seedIndex(t, objs, gcsCli, "ml", "snap-2wk-old", staleTime)
				objs.Store("hibernaut/ns/ml/snap-failed-n1/trainer/pages-1.img.chunk0", []byte("partial"))
				if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
					LogicalKey:            "ml/custom-job",
					Namespace:             "ml",
					WorkloadKind:          workload.KindJob,
					WorkloadName:          "custom-job",
					LastSnapshotID:        "snap-2wk-old",
					SnapshotBucket:        "int-bkt",
					LastSnapshotCreatedAt: staleTime.Format(time.RFC3339),
					Phase:                 "Resumed",
					PreemptionCount:       1,
					UpdatedAt:             staleTime,
				}); err != nil {
					t.Fatalf("seed WorkloadState: %v", err)
				}

				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata": map[string]interface{}{
							"name":      "custom-job",
							"namespace": "ml",
							"uid":       "uid-custom",
							"annotations": map[string]interface{}{
								workload.AnnotationMaxSnapshotAge: "3h",
							},
						},
						"spec": map[string]interface{}{
							"workloadKind":   workload.KindJob,
							"workloadName":   "custom-job",
							"logicalKey":     "ml/custom-job",
							"fallbackPolicy": tc.policy,
						},
						"status": map[string]interface{}{
							"phase":                    "Snapshotting",
							"containerName":            "trainer",
							"inProgressSnapshotID":     "snap-failed-n1",
							"inProgressSnapshotBucket": "int-bkt",
							"captureDeadline":          curNow.Add(-2 * time.Minute).Format(time.RFC3339),
							"lastSnapshotID":           "snap-2wk-old",
							"snapshotBucket":           "int-bkt",
							"lastSnapshotCreatedAt":    staleTime.Format(time.RFC3339),
							"preemptionCount":          int64(2),
							"lastTransitionTime":       curNow.Add(-5 * time.Minute).Format(time.RFC3339),
						},
					},
				}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
					hibernautGVR: "HibernautList",
				}, sm)
				k8s := k8sfake.NewSimpleClientset()
				asyncCtx, asyncCancel := context.WithCancel(ctx)
				defer asyncCancel()
				ctrl := &Controller{
					clientset: k8s,
					dynClient: dyn,
					gcsClient: gcsCli,
					nowFn:     func() time.Time { return curNow },
					log:       logr.Discard(),
				}
				ctrl.startAsyncDeleteWorkers(asyncCtx, 2)

				dm := desiredMigration{
					Namespace:      "ml",
					Name:           "custom-job",
					LogicalKey:     "ml/custom-job",
					WorkloadKind:   workload.KindJob,
					WorkloadName:   "custom-job",
					FallbackPolicy: tc.policy,
					Annotations: map[string]string{
						workload.AnnotationMaxSnapshotAge: "3h",
					},
				}
				updated := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
				gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
				gotLast, _, _ := unstructured.NestedString(updated.Object, "status", "lastSnapshotID")
				gotCold, _, _ := unstructured.NestedInt64(updated.Object, "status", "coldRestartCount")
				if gotPhase != tc.wantPhase || gotLast != "" || gotCold != tc.wantCold {
					t.Fatalf("interrupted capture rolled back to expired snapshot: phase=%q last=%q cold=%d (want phase=%q last=\"\" cold=%d)",
						gotPhase, gotLast, gotCold, tc.wantPhase, tc.wantCold)
				}
				if tc.policy == workload.FallbackColdRestart {
					gotAnn := updated.GetAnnotations()[annExpiredSnapshotID]
					if !strings.Contains(gotAnn, "snap-failed-n1") || !strings.Contains(gotAnn, "snap-2wk-old") {
						t.Fatalf("expected annExpiredSnapshotID to record snap-failed-n1 and snap-2wk-old, got %q", gotAnn)
					}
				}
				ws, err := gcsCli.LoadWorkloadState(ctx, "ml/custom-job")
				if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.PreemptionCount != 2 {
					t.Fatalf("expected WorkloadState cleared with PreemptionCount=2 preserved, got %+v err=%v", ws, err)
				}
				evs, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
				sawExpired := false
				for _, ev := range evs.Items {
					if ev.Reason == events.ReasonSnapshotExpired {
						sawExpired = true
					}
				}
				if !sawExpired {
					t.Fatalf("expected Warning %s event on interrupted capture with expired fallback snapshot", events.ReasonSnapshotExpired)
				}
			})
		}
	})

	t.Run("listKueueEvictions_does_not_cross_match_foreign_job_workload_sharing_podgroup_name", func(t *testing.T) {
		foreignJobWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "train-pg",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-foreign-job",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "other-batch-job",
							"uid":        "uid-foreign-job",
						},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Evicted",
							"status": "True",
							"reason": "Preempted",
						},
					},
				},
			},
		}
		singlePodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "solo-pg",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-other-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "other-pod",
							"uid":        "uid-other-pod",
						},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Evicted",
							"status": "True",
							"reason": "Preempted",
						},
					},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, foreignJobWL, singlePodWL)
		ctrl := &Controller{dynClient: dyn, log: logr.Discard()}
		evictions := ctrl.listKueueEvictions(ctx)

		for _, pgName := range []string{"train-pg", "solo-pg"} {
			if _, leaked := evictions["ml/pod-group/"+pgName]; leaked {
				t.Fatalf("listKueueEvictions falsely indexed foreign Workload %q under pod-group/%s", pgName, pgName)
			}
			unrelatedPGPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pg-worker-0",
					Namespace: "ml",
					UID:       types.UID("uid-unrelated-pg-worker"),
					Labels: map[string]string{
						workload.LabelKueuePodGroupName: pgName,
					},
				},
			}
			if info := lookupKindPodKueueEviction(evictions, unrelatedPGPod, unrelatedPGPod.UID); info.evicted {
				t.Fatalf("lookupKindPodKueueEviction falsely matched foreign Workload %q for unrelated PodGroup pod: %+v", pgName, info)
			}
		}
	})

	t.Run("shouldRetainSuspendedKindPod_honors_purge_on_delete", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "purge-suspended-pod",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationPurgeOnDelete: "true",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "purge-suspended-pod",
				},
				"status": map[string]interface{}{
					"phase":              "Suspended",
					"kueueEvicted":       true,
					"lastSnapshotID":     "snap-1",
					"lastTransitionTime": curNow.Add(-5 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		ctrl := &Controller{
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		if ctrl.shouldRetainSuspendedKindPod(ctx, sm, curNow) {
			t.Fatalf("expected shouldRetainSuspendedKindPod to return false when hibernaut.gke.io/purge-on-delete=true")
		}
	})

	t.Run("hydration_prunes_expired_previous_snapshot_when_last_snapshot_is_fresh", func(t *testing.T) {
		curNow := time.Date(2026, 11, 27, 4, 0, 0, 0, time.UTC)
		freshTime := curNow.Add(-15 * time.Minute)
		staleTime := curNow.Add(-4 * time.Hour)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "hyd-bkt")
		gcsCli.RequireSignedManifests = false
		seedIndex(t, objs, gcsCli, "ml", "snap-hyd-fresh", freshTime)
		seedIndex(t, objs, gcsCli, "ml", "snap-hyd-stale", staleTime)
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:                "ml/hyd-job",
			Namespace:                 "ml",
			WorkloadKind:              workload.KindJob,
			WorkloadName:              "hyd-job",
			ExplicitWorkloadKey:       true,
			ContainerName:             "trainer",
			LastSnapshotID:            "snap-hyd-fresh",
			SnapshotBucket:            "hyd-bkt",
			LastSnapshotCreatedAt:     freshTime.Format(time.RFC3339),
			PreviousSnapshotID:        "snap-hyd-stale",
			PreviousSnapshotBucket:    "hyd-bkt",
			PreviousSnapshotCreatedAt: staleTime.Format(time.RFC3339),
			Phase:                     "Migrating",
			PreemptionCount:           2,
			UpdatedAt:                 freshTime,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		k8s := k8sfake.NewSimpleClientset()
		asyncCtx, asyncCancel := context.WithCancel(ctx)
		defer asyncCancel()
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.startAsyncDeleteWorkers(asyncCtx, 2)
		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "hyd-job",
			LogicalKey:          "ml/hyd-job",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "hyd-job",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackColdRestart,
			Annotations: map[string]string{
				workload.AnnotationMaxSnapshotAge: "1h",
			},
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "hyd-job-abc", Namespace: "ml", UID: types.UID("uid-hyd-job")}}
		createdSM, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dyn, dm, pod, 5*time.Second)
		if err != nil || createdSM == nil {
			t.Fatalf("ensureOrCreateHibernautWithClientAndTimeout: sm=%v err=%v", createdSM, err)
		}
		gotLast, _, _ := unstructured.NestedString(createdSM.Object, "status", "lastSnapshotID")
		gotPrev, _, _ := unstructured.NestedString(createdSM.Object, "status", "previousSnapshotID")
		if gotLast != "snap-hyd-fresh" || gotPrev != "" {
			t.Fatalf("expected hydrated Hibernaut to keep fresh lastSnapshotID and drop expired previousSnapshotID, got last=%q prev=%q", gotLast, gotPrev)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/hyd-job")
		if err != nil || ws == nil || ws.LastSnapshotID != "snap-hyd-fresh" || ws.PreviousSnapshotID != "" {
			t.Fatalf("expected hydrated WorkloadState cleanup to keep snap-hyd-fresh and clear expired PreviousSnapshotID, got %+v err=%v", ws, err)
		}
	})
}
