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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	k8syaml "sigs.k8s.io/yaml"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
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

func TestV012MaxFallbackSnapshotsZeroAndOne(t *testing.T) {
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

func TestV012MaxSnapshotAgeFreshExpiredColdRestartAndFail(t *testing.T) {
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
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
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

func TestV012KueuePodGroupEvictionAndQueueWaitRetentionBeyond60s(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC)
	var curNow time.Time
	var nowMu sync.Mutex
	curNow = now
	getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { nowMu.Lock(); curNow = ts; nowMu.Unlock() }

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
	}

	// 1. Verify matchesKueueWorkload matches KindPod via PodGroup name and Pod OwnerReference.
	wlPG := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "pod-my-pg-abc12",
				"namespace": "ml",
				"labels": map[string]interface{}{
					workload.LabelKueuePodGroupName: "my-pg",
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"},
				},
			},
		},
	}
	dmPG := desiredMigration{
		Namespace:     "ml",
		Name:          "podgroup-my-pg-0",
		WorkloadKind:  workload.KindPod,
		WorkloadName:  "pg-worker-0",
		ActivePodName: "pg-worker-0",
		ActivePodUID:  "uid-pg-pod-0",
		Labels: map[string]string{
			workload.LabelKueuePodGroupName: "my-pg",
		},
	}
	if !matchesKueueWorkload(wlPG, dmPG) {
		t.Fatal("expected matchesKueueWorkload=true for Kueue PodGroup KindPod")
	}

	// 2. Verify custom CRD OwnerReference passes verifyIncomingPodOwnerChain while ReplicaSet is rejected.
	isCtrl := true
	customPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-worker-0",
			Namespace: "ml",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:  "custom-run",
				workload.AnnotationReplicaIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ml.example.io/v1",
				Kind:       "CustomTraining",
				Name:       "custom-run",
				UID:        "uid-custom-1",
				Controller: &isCtrl,
			}},
		},
	}
	customTgt, ok := workload.ResolvePodTarget(customPod)
	if !ok {
		t.Fatal("expected customPod to resolve")
	}

	// 3. Queue-wait retention guard: Suspended/evicted KindPod CR survives +2h with NO live Pod,
	// whereas a PodSucceeded KindPod CR is GC'd promptly!
	smSuspended := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "podgroup-my-pg-0",
				"namespace":         "ml",
				"uid":               "uid-sm-susp",
				"creationTimestamp": now.Format(time.RFC3339),
				"labels": map[string]interface{}{
					workload.LabelKueuePodGroupName: "my-pg",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "pg-worker-0",
				"logicalKey":   "ml/podgroup-my-pg-0",
			},
			"status": map[string]interface{}{
				"phase":              "Suspended",
				"kueueEvicted":       true,
				"lastSnapshotID":     "snap-pg-1",
				"snapshotBucket":     "bkt",
				"lastTransitionTime": now.Format(time.RFC3339),
			},
		},
	}

	// Succeeded KindPod CR (pod exited 0 -> should NOT be retained past 60s!).
	smSucceeded := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "pod-done-run",
				"namespace":         "ml",
				"uid":               "uid-sm-done",
				"creationTimestamp": now.Format(time.RFC3339),
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "done-worker",
				"logicalKey":   "ml/done-run",
			},
			"status": map[string]interface{}{
				"phase":              "Running",
				"activePod":          "done-worker",
				"lastSnapshotID":     "snap-done-1",
				"lastTransitionTime": now.Format(time.RFC3339),
			},
		},
	}
	succeededPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "done-worker",
			Namespace:         "ml",
			CreationTimestamp: metav1.NewTime(now.Add(time.Second)),
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "pod-done-run",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "done-run",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 0},
				},
			}},
		},
	}

	k8s := k8sfake.NewSimpleClientset(succeededPod)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smSuspended, smSucceeded, wlPG)
	ctrl := &Controller{
		clientset:             k8s,
		dynClient:             dyn,
		webhookClientset:      k8s,
		webhookDynClient:      dyn,
		suspendedPodRetention: 24 * time.Hour,
		nowFn:                 getNow,
		log:                   logr.Discard(),
	}
	ctrl.informersSynced.Store(true)

	if _, spoofReason, err := ctrl.verifyIncomingPodOwnerChain(ctx, customTgt, customPod, nil); err != nil || spoofReason != "" {
		t.Fatalf("expected custom CRD owner Pod to pass verifyIncomingPodOwnerChain, got spoof=%q err=%v", spoofReason, err)
	}
	rsPod := customPod.DeepCopy()
	rsPod.OwnerReferences[0] = metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-1", UID: "uid-rs", Controller: &isCtrl}
	if _, spoofReason, _ := ctrl.verifyIncomingPodOwnerChain(ctx, customTgt, rsPod, nil); spoofReason == "" {
		t.Fatal("expected ReplicaSet-owned Pod to still be rejected by verifyIncomingPodOwnerChain")
	}

	// Run reconcileHibernautsAndGC at t=0 and again at t=+2h with empty activeMigrations (simulating >60s & >2h queue wait).
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	setNow(now.Add(2 * time.Hour))
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

	// Suspended/evicted KindPod MUST still exist with its snapshot intact!
	gotSusp, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "podgroup-my-pg-0", metav1.GetOptions{})
	if err != nil || gotSusp == nil {
		t.Fatalf("expected suspended KindPod Hibernaut CR to survive +2h queue wait, got err=%v", err)
	}
	if snap, _, _ := unstructured.NestedString(gotSusp.Object, "status", "lastSnapshotID"); snap != "snap-pg-1" {
		t.Fatalf("expected suspended KindPod snapshot intact, got %q", snap)
	}

	// Completed (PodSucceeded) KindPod MUST have been garbage-collected!
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "pod-done-run", metav1.GetOptions{}); err == nil {
		t.Fatal("expected PodSucceeded KindPod Hibernaut CR to be garbage-collected after 60s")
	}
}

func TestV012MultiKueueStockoutHoldExponentialBackoffAndReset(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 25, 20, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { nowMu.Lock(); curNow = ts; nowMu.Unlock() }

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}
	lqMK := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-mk", "namespace": "ml"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}
	lqSingle := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata":   map[string]interface{}{"name": "lq-single", "namespace": "ml"},
			"spec":       map[string]interface{}{"stopPolicy": "None"},
		},
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lqMK, lqSingle)
	ctrl := &Controller{
		dynClient:                         dyn,
		multiKueueStockoutHoldEnabled:     true,
		multiKueueStockoutHoldDuration:    45 * time.Second,
		multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
		multiKueueStockoutBackoffFactor:   2.0,
		nowFn:                             getNow,
		log:                               logr.Discard(),
	}

	dmMK := desiredMigration{
		Namespace:    "ml",
		CrossCluster: true,
		Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk"},
	}
	dmSingle := desiredMigration{
		Namespace:    "ml",
		CrossCluster: false,
		Labels:       map[string]string{workload.LabelKueueQueueName: "lq-single"},
	}

	// Single-cluster LocalQueue MUST remain completely untouched.
	if rb := ctrl.applyLocalQueueStockoutHold(ctx, dmSingle, nil); rb != nil {
		t.Fatal("expected single-cluster LocalQueue to never be held")
	}
	gotSingle, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-single", metav1.GetOptions{})
	if sp, _, _ := unstructured.NestedString(gotSingle.Object, "spec", "stopPolicy"); sp != "None" || len(gotSingle.GetAnnotations()) != 0 {
		t.Fatalf("single-cluster LocalQueue was mutated: stopPolicy=%q anns=%v", sp, gotSingle.GetAnnotations())
	}

	// MultiKueue LocalQueue geometric progression: 45s -> 90s -> 3m -> 6m -> 12m -> 15m (capped!).
	wantHolds := []time.Duration{
		45 * time.Second,
		90 * time.Second,
		3 * time.Minute,
		6 * time.Minute,
		12 * time.Minute,
		15 * time.Minute,
	}
	for i, wantDur := range wantHolds {
		ctrl.applyLocalQueueStockoutHold(ctx, dmMK, nil)
		gotLQ, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
		until, err := time.Parse(time.RFC3339, gotLQ.GetAnnotations()[annStockoutHoldUntil])
		if err != nil {
			t.Fatalf("step %d: parse hold-until: %v", i, err)
		}
		if gotDur := until.Sub(getNow()); gotDur != wantDur {
			t.Fatalf("step %d: got holdDuration=%v, want %v (anns=%v)", i, gotDur, wantDur, gotLQ.GetAnnotations())
		}
		// Advance past hold expiration and release hold (preserving streak + stamping last-released-at).
		setNow(getNow().Add(wantDur + 5*time.Second))
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		// Next stockout occurs 1 minute after release (within 15m / 2*prevHold window).
		setNow(getNow().Add(1 * time.Minute))
	}

	// Successful MultiKueue PodRunning resets the streak so the next hold starts back at 45s!
	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mk-worker-ok",
			Namespace: "ml",
			Labels:    map[string]string{workload.LabelKueueQueueName: "lq-mk"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	ctrl.maybeResetLocalQueueStockoutStreakOnPodRunning(ctx, dmMK, runningPod)
	gotReset, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
	if gotReset.GetAnnotations()[annStockoutHoldStreak] != "" {
		t.Fatalf("expected streak cleared on PodRunning, got anns=%v", gotReset.GetAnnotations())
	}
	ctrl.applyLocalQueueStockoutHold(ctx, dmMK, nil)
	gotAfterReset, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk", metav1.GetOptions{})
	untilReset, _ := time.Parse(time.RFC3339, gotAfterReset.GetAnnotations()[annStockoutHoldUntil])
	if gotDur := untilReset.Sub(getNow()); gotDur != 45*time.Second {
		t.Fatalf("expected holdDuration reset to 45s after PodRunning, got %v", gotDur)
	}
}

func TestV012ProbeOptionalCRDSkipsForbiddenAndS3ComputeClasses(t *testing.T) {
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		computeClassGVR: "ComputeClassList",
		jobSetGVR:       "JobSetList",
	})
	dyn.PrependReactor("list", "computeclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "cloud.google.com", Resource: "computeclasses"}, "", nil)
	})

	ctrlGCS := &Controller{
		dynClient: dyn,
		log:       logr.Discard(),
	}
	if ctrlGCS.probeOptionalCRDResource(context.Background(), computeClassGVR, false) {
		t.Fatal("expected probeOptionalCRDResource to return false on 403 Forbidden so optional RBAC omission never deadlocks informersSynced")
	}

	// In S3 mode, computeClassGVR must be skipped before even issuing a dynamic list call.
	dynS3 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		computeClassGVR: "ComputeClassList",
	})
	ccListed := false
	dynS3.PrependReactor("list", "computeclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
		ccListed = true
		return false, nil, nil
	})
	ctrlS3 := &Controller{
		dynClient: dynS3,
		gcsClient: &gcsstore.Client{Provider: gcsstore.StorageProviderS3, Bucket: "s3-bkt"},
		log:       logr.Discard(),
	}
	if ctrlS3.probeOptionalCRDResource(context.Background(), computeClassGVR, false) {
		t.Fatal("expected S3 controller to skip computeClassGVR watch")
	}
	if ccListed {
		t.Fatal("expected S3 controller to skip probing computeclasses API entirely")
	}
}

func TestV012AdversarialReviewHardeningRegressions(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)

	// 1. MultiKueue stockout hold streak must NOT be wiped while a hold is active,
	// must NOT be wiped by an older pre-hold Running Pod after release, and must NOT
	// double-escalate on a second concurrent stockout during the same active hold.
	t.Run("stockout_streak_guards_active_hold_and_pre_hold_running_pod", func(t *testing.T) {
		curNow := now
		getNow := func() time.Time { return curNow }
		scheme := runtime.NewScheme()
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-mk-guard", "namespace": "ml"},
				"spec":       map[string]interface{}{"stopPolicy": "None"},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		}, lq)
		ctrl := &Controller{
			dynClient:                         dyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    45 * time.Second,
			multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             getNow,
			log:                               logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "ml",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
		}

		// Hold #1 applied at T=0 -> streak="1", hold=45s.
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		// Concurrent second workload hitting stockout 5s later during the SAME active hold must NOT bump streak to 2!
		curNow = now.Add(5 * time.Second)
		if rb := ctrl.applyLocalQueueStockoutHold(ctx, dm, nil); rb != nil {
			t.Fatal("expected nil rollback when LocalQueue is already under active Hibernaut stockout hold")
		}
		gotHeld, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotHeld.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected streak to stay 1 during active hold, got %v", gotHeld.GetAnnotations())
		}

		// Pre-existing Running Pod (started at T-10m) reconciled WHILE hold is active must NOT wipe streak!
		oldStart := metav1.NewTime(now.Add(-10 * time.Minute))
		oldRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "old-running-pod",
				Namespace:         "ml",
				CreationTimestamp: oldStart,
				Labels:            map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &oldStart},
		}
		ctrl.maybeResetLocalQueueStockoutStreakOnPodRunning(ctx, dm, oldRunningPod)
		gotDuringHold, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotDuringHold.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected streak preserved while hold is active despite concurrent Running Pod, got %v", gotDuringHold.GetAnnotations())
		}

		// Release hold at T+50s, then reconcile the SAME pre-existing oldRunningPod -> streak MUST stay "1"!
		curNow = now.Add(50 * time.Second)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
		ctrl.maybeResetLocalQueueStockoutStreakOnPodRunning(ctx, dm, oldRunningPod)
		gotAfterOldPod, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotAfterOldPod.GetAnnotations()[annStockoutHoldStreak] != "1" {
			t.Fatalf("expected pre-hold Running Pod to NOT wipe streak after hold release, got %v", gotAfterOldPod.GetAnnotations())
		}

		// Brand-new Pod started strictly AFTER hold release (T+60s) reaches Running -> streak MUST reset!
		newStart := metav1.NewTime(now.Add(60 * time.Second))
		newRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "new-running-pod",
				Namespace:         "ml",
				CreationTimestamp: newStart,
				Labels:            map[string]string{workload.LabelKueueQueueName: "lq-mk-guard"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &newStart},
		}
		curNow = now.Add(65 * time.Second)
		ctrl.maybeResetLocalQueueStockoutStreakOnPodRunning(ctx, dm, newRunningPod)
		gotAfterNewPod, _ := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-guard", metav1.GetOptions{})
		if gotAfterNewPod.GetAnnotations()[annStockoutHoldStreak] != "" {
			t.Fatalf("expected post-release Running Pod to reset streak, got %v", gotAfterNewPod.GetAnnotations())
		}
	})

	// 2. pruneFallbackSnapshotIfZeroOnResume must fail closed on cordoned Unschedulable node
	// and on transient Nodes().Get error.
	t.Run("prune_max_fallback_zero_fails_closed_on_cordoned_node_and_node_get_error", func(t *testing.T) {
		srv, _, _ := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "ret-guard-bkt")
		cordonedNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-cordoned"},
			Spec:       corev1.NodeSpec{Unschedulable: true},
		}
		errNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-err"}}
		podCordoned := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-cordoned", Namespace: "ml"},
			Spec:       corev1.PodSpec{NodeName: "gpu-cordoned"},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
			},
		}
		podErr := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-err", Namespace: "ml"},
			Spec:       corev1.PodSpec{NodeName: "gpu-err"},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
			},
		}
		makeResumed := func(name, podName string) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        name,
						"namespace":   "ml",
						"annotations": map[string]interface{}{workload.AnnotationMaxFallbackSnapshots: "0"},
					},
					"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "ml/" + name},
					"status": map[string]interface{}{
						"phase":          "Resumed",
						"activePod":      podName,
						"lastSnapshotID": "snap-keep-safe",
						"snapshotBucket": "ret-guard-bkt",
					},
				},
			}
		}
		smCordoned := makeResumed("job-cordoned", "pod-cordoned")
		smErr := makeResumed("job-err", "pod-err")
		k8s := k8sfake.NewSimpleClientset(cordonedNode, errNode, podCordoned, podErr)
		k8s.PrependReactor("get", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga := action.(k8stesting.GetAction)
			if ga.GetName() == "gpu-err" {
				return true, nil, apierrors.NewInternalError(apierrors.NewServiceUnavailable("transient node get"))
			}
			return false, nil, nil
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smCordoned, smErr)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, gcsClient: gcs, storageURI: "gs://ret-guard-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}

		for _, tc := range []struct {
			name string
			sm   *unstructured.Unstructured
		}{
			{"job-cordoned", smCordoned},
			{"job-err", smErr},
		} {
			out := ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, tc.sm, desiredMigration{Namespace: "ml", Name: tc.name, LogicalKey: "ml/" + tc.name})
			gotSnap, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID")
			if gotSnap != "snap-keep-safe" {
				t.Fatalf("%s: expected fail-closed retention of snap-keep-safe, got %q", tc.name, gotSnap)
			}
		}
	})

	// 3. expireStaleSnapshotsIfNeeded must skip actively restoring snapshots, must NOT delete
	// storage objects when UpdateStatus fails with 409 Conflict, and must stamp
	// annExpiredSnapshotID on Hibernaut CR under ColdRestart!
	t.Run("expire_stale_skips_active_restore_conflict_and_stamps_expired_ann", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "exp-guard-bkt")
		objs.Store("hibernaut/ns/ml/snap-old/trainer/gcs-index.json", []byte(`{"contentUID":"snap-old","containerName":"trainer","namespace":"ml"}`))

		makeStale := func(name string, activeRestore bool) *unstructured.Unstructured {
			st := map[string]interface{}{
				"phase":                 "Migrating",
				"containerName":         "trainer",
				"lastSnapshotID":        "snap-old",
				"snapshotBucket":        "exp-guard-bkt",
				"lastSnapshotCreatedAt": now.Add(-3 * time.Hour).Format(time.RFC3339),
			}
			if activeRestore {
				st["activeRestoreSnapshotID"] = "snap-old"
				st["activeRestoreStartedAt"] = now.Add(-10 * time.Second).Format(time.RFC3339)
			}
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        name,
						"namespace":   "ml",
						"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
					},
					"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": name, "logicalKey": "ml/" + name, "fallbackPolicy": workload.FallbackColdRestart},
					"status": st,
				},
			}
		}
		smActive := makeStale("pod-active-restore", true)
		smConflict := makeStale("pod-conflict", false)
		smColdAnn := makeStale("pod-cold-ann", false)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smActive, smConflict, smColdAnn)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			if ua.GetSubresource() == "status" {
				if obj, ok := ua.GetObject().(*unstructured.Unstructured); ok && obj.GetName() == "pod-conflict" {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "pod-conflict", nil)
				}
			}
			return false, nil, nil
		})
		ctrl := &Controller{clientset: k8sfake.NewSimpleClientset(), dynClient: dyn, gcsClient: gcs, storageURI: "gs://exp-guard-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}
		delCtx, cancelDel := context.WithCancel(ctx)
		defer cancelDel()
		ctrl.startAsyncDeleteWorkers(delCtx, 2)

		// Active restore MUST NOT expire!
		if _, expired, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smActive, "ml", nil, nil, false); expired {
			t.Fatal("expected actively restoring snapshot to NOT be expired mid-restore")
		}
		// 409 Conflict on UpdateStatus MUST NOT enqueue async delete!
		_, _, _, _ = ctrl.expireStaleSnapshotsIfNeeded(ctx, smConflict, "ml", nil, nil, false)
		time.Sleep(100 * time.Millisecond)
		if deleteCalls.Load() != 0 {
			t.Fatalf("expected 0 storage deletions when UpdateStatus failed with 409 Conflict, got %d", deleteCalls.Load())
		}
		// Normal ColdRestart expiry MUST stamp annExpiredSnapshotID on Hibernaut CR metadata!
		updatedCold, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smColdAnn, "ml", nil, nil, false)
		if !expired || failClosed || updatedCold.GetAnnotations()[annExpiredSnapshotID] != "snap-old" {
			t.Fatalf("expected annExpiredSnapshotID=snap-old on ColdRestart expiry, got expired=%v failClosed=%v anns=%v", expired, failClosed, updatedCold.GetAnnotations())
		}

		// Proactive lifecycle expiry while Migrating with an unscheduled Pending Pod (spec.nodeName=="")
		// MUST expire the snapshot and stamp annExpiredSnapshotID before the Pod ever schedules!
		smPend := smColdAnn.DeepCopy()
		smPend.SetName("exp-migrating-pending-pod")
		pendPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "exp-migrating-pending-pod-2",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelMigration: "exp-migrating-pending-pod"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		dynPend := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smPend)
		ctrlPend := &Controller{
			clientset: k8sfake.NewSimpleClientset(pendPod),
			dynClient: dynPend,
			gcsClient: gcs,
			nowFn:     func() time.Time { return now },
			log:       logr.Discard(),
		}
		dmPend := desiredMigration{
			Namespace:      "ml",
			Name:           "exp-migrating-pending-pod",
			LogicalKey:     "ml/exp-migrating-pending-pod",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "exp-migrating-pending-pod",
			FallbackPolicy: workload.FallbackColdRestart,
			Annotations:    map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}
		ctrlPend.reconcileInterruptedOrSupersededSnapshots(ctx, smPend, dmPend)
		gotPend, gErr := dynPend.Resource(hibernautGVR).Namespace("ml").Get(ctx, "exp-migrating-pending-pod", metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("get proactively expired Hibernaut: %v", gErr)
		}
		gotSnap, _, _ := unstructured.NestedString(gotPend.Object, "status", "lastSnapshotID")
		if gotSnap != "" || gotPend.GetAnnotations()[annExpiredSnapshotID] != "snap-old" {
			t.Fatalf("expected proactive lifecycle expiry while Pod Pending, got lastSnapshotID=%q anns=%v", gotSnap, gotPend.GetAnnotations())
		}
	})

	// 4. Custom-CRD-owned KindPod persists annOwnerUID in buildHydratedHibernaut so
	// hasUnfinishedKueueWorkloadForHibernaut retains it even past suspendedPodRetention,
	// AND expired WorkloadState is cleared in storage during hydration!
	t.Run("custom_crd_owner_uid_retention_and_hydrated_expired_state_clear", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "hyd-bkt")
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "snap-hyd-old",
			ContainerName: "trainer",
			Namespace:     "ml",
			ChunkSize:     64 << 20,
			TotalBytes:    256,
			TotalChunks:   2,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 128, Chunks: 1},
				{RelPath: "pstree.img", Size: 128, Chunks: 1},
			},
			CreatedAt: now.Add(-5 * time.Hour),
		})
		objs.Store("hibernaut/ns/ml/snap-hyd-old/trainer/gcs-index.json", idxBytes)
		if err := gcs.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/custom-crd-0",
			Namespace:             "ml",
			WorkloadKind:          workload.KindPod,
			WorkloadName:          "custom-pod-1",
			ExplicitWorkloadKey:   true,
			ContainerName:         "trainer",
			LastSnapshotID:        "snap-hyd-old",
			SnapshotBucket:        "hyd-bkt",
			LastSnapshotCreatedAt: now.Add(-5 * time.Hour).Format(time.RFC3339),
			PreemptionCount:       2,
			UpdatedAt:             now.Add(-5 * time.Hour),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		wlCustom := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "customjob-wl-1",
					"namespace": "ml",
					"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "uid-custom-crd-999"},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, wlCustom)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcs,
			storageURI:            "gs://hyd-bkt/hibernaut",
			suspendedPodRetention: time.Minute,
			nowFn:                 func() time.Time { return now },
			log:                   logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:           "ml",
			Name:                "custom-crd-0",
			LogicalKey:          "ml/custom-crd-0",
			WorkloadKind:        workload.KindPod,
			WorkloadName:        "custom-pod-1",
			OwnerAPIVer:         "ml.example.io/v1",
			OwnerUID:            "uid-custom-crd-999",
			ActivePodName:       "custom-pod-1",
			ActivePodUID:        "uid-pod-1",
			ExplicitWorkloadKey: true,
			FallbackPolicy:      workload.FallbackColdRestart,
			Annotations:         map[string]string{workload.AnnotationMaxSnapshotAge: "1h"},
		}
		newSM, status, hydSnap, err := ctrl.buildHydratedHibernaut(ctx, dm, false, true)
		if err != nil {
			t.Fatalf("buildHydratedHibernaut: %v", err)
		}
		if hydSnap != "" || status["coldRestartCount"].(int64) != 1 {
			t.Fatalf("expected expired hydration to cold-restart cleanly, got snap=%q status=%v", hydSnap, status)
		}
		if newSM.GetAnnotations()[annOwnerUID] != "uid-custom-crd-999" {
			t.Fatalf("expected annOwnerUID=uid-custom-crd-999 on custom-CRD KindPod Hibernaut, got %v", newSM.GetAnnotations())
		}
		// Verify WorkloadState in storage cleared LastSnapshotID while preserving PreemptionCount=2!
		wsAfter, err := gcs.LoadWorkloadState(ctx, "ml/custom-crd-0")
		if err != nil || wsAfter == nil || wsAfter.LastSnapshotID != "" || wsAfter.PreemptionCount != 2 {
			t.Fatalf("expected expired WorkloadState cleared with PreemptionCount=2, got (%+v, %v)", wsAfter, err)
		}
		// Verify hasUnfinishedKueueWorkloadForHibernaut matches via annOwnerUID and retains CR even past +48h!
		_ = unstructured.SetNestedMap(newSM.Object, status, "status")
		if !ctrl.shouldRetainSuspendedKindPod(ctx, newSM, now.Add(48*time.Hour)) {
			t.Fatal("expected custom-CRD KindPod Hibernaut CR with unfinished Kueue Workload (matched via annOwnerUID) to be retained")
		}

		// Verify webhook path buildDesiredMigrationFromPod + synthesizeHibernautFromPod
		// also propagates custom-CRD OwnerUID into annOwnerUID during Pod CREATE (when pod.UID == "").
		isCtrl := true
		webhookPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-webhook-pod-0",
				Namespace: "ml",
				Labels: map[string]string{
					workload.LabelEnabled:           "true",
					workload.AnnotationWorkloadKey:  "custom-webhook-run",
					workload.AnnotationReplicaIndex: "0",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "ml.example.io/v1",
						Kind:       "CustomTrainingJob",
						Name:       "custom-webhook-run",
						UID:        "uid-webhook-crd-777",
						Controller: &isCtrl,
					},
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:test"}},
			},
		}
		target, ok := workload.ResolvePodTarget(webhookPod)
		if !ok {
			t.Fatal("expected ResolvePodTarget to accept custom-CRD webhook Pod")
		}
		synthSM, sErr := ctrl.synthesizeHibernautFromPod(ctx, target, webhookPod, true)
		if sErr != nil {
			t.Fatalf("synthesizeHibernautFromPod: %v", sErr)
		}
		if gotUID := synthSM.GetAnnotations()[annOwnerUID]; gotUID != "uid-webhook-crd-777" {
			t.Fatalf("expected webhook-synthesized Hibernaut CR to persist %s=uid-webhook-crd-777, got %q (anns=%v)",
				annOwnerUID, gotUID, synthSM.GetAnnotations())
		}
	})
}

func TestV012HibernautSpecGuardProtectsControllerAnnotations(t *testing.T) {
	helmBin := resolveHelmBinaryForAlpha11Test(t)
	_, docs, _ := renderHelmChartForAlpha11Test(t, helmBin, "../../deploy/charts/gke-hibernaut")
	vapYAML := docs["ValidatingAdmissionPolicy/hibernaut-spec-guard"]
	if vapYAML == "" {
		t.Fatal("missing ValidatingAdmissionPolicy/hibernaut-spec-guard in rendered chart")
	}

	var vapObj map[string]interface{}
	if err := k8syaml.Unmarshal([]byte(vapYAML), &vapObj); err != nil {
		t.Fatalf("unmarshal hibernaut-spec-guard: %v", err)
	}
	vals, found, err := unstructured.NestedSlice(vapObj, "spec", "validations")
	if err != nil || !found || len(vals) < 2 {
		t.Fatalf("expected >=2 validations in hibernaut-spec-guard, got len=%d err=%v", len(vals), err)
	}
	exprs := make([]string, 0, len(vals))
	for i, raw := range vals {
		e, _ := raw.(map[string]interface{})["expression"].(string)
		if strings.TrimSpace(e) == "" {
			t.Fatalf("validation[%d] expression is empty", i)
		}
		exprs = append(exprs, e)
	}

	evalAll := func(op, user string, oldObj interface{}, newObj map[string]interface{}) (bool, error) {
		for _, expr := range exprs {
			ok, err := evalK8sCELExpr(expr, map[string]interface{}{
				"request": map[string]interface{}{
					"operation": op,
					"namespace": "tester-alice",
					"userInfo":  map[string]interface{}{"username": user},
				},
				"oldObject": oldObj,
				"object":    newObj,
			})
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}

	origSpec := map[string]interface{}{
		"workloadKind":   "Pod",
		"workloadName":   "worker-0",
		"logicalKey":     "tester-alice/worker-0",
		"fallbackPolicy": "ColdRestart",
	}
	makeCR := func(anns, lbls map[string]interface{}, finalizers []interface{}) map[string]interface{} {
		md := map[string]interface{}{
			"name":      "worker-0",
			"namespace": "tester-alice",
		}
		if anns != nil {
			md["annotations"] = anns
		}
		if lbls != nil {
			md["labels"] = lbls
		}
		if finalizers != nil {
			md["finalizers"] = finalizers
		}
		return map[string]interface{}{
			"metadata": md,
			"spec":     maps.Clone(origSpec),
		}
	}

	ctrlSA := "system:serviceaccount:hibernaut-system:hibernaut-controller-sa"
	testerUser := "alice@example.com"
	baseAnns := map[string]interface{}{
		annOwnerUID:          "uid-crd-123",
		annExpiredSnapshotID: "snap-old-1",
	}
	baseLbls := map[string]interface{}{
		workload.LabelKueuePodGroupName: "pg-train",
	}

	cases := []struct {
		name      string
		op        string
		user      string
		oldObj    interface{}
		newObj    map[string]interface{}
		wantAllow bool
	}{
		{
			name:      "tester_add_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(nil, nil, nil),
			newObj:    makeCR(map[string]interface{}{annExpiredSnapshotID: "snap-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_add_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(nil, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-other", annExpiredSnapshotID: "snap-old-1"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annExpiredSnapshotID: "snap-old-1"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_wipe_all_annotations_removing_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(nil, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_spoof_max_fallback_snapshots_on_CR_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", workload.AnnotationMaxFallbackSnapshots: "0"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_mutate_kueue_pod_group_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), map[string]interface{}{workload.LabelKueuePodGroupName: "pg-hijacked"}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_kueue_pod_group_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_add_kueue_multikueue_origin_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "kueue.x-k8s.io/multikueue-origin": "spoofed-mgr"}, maps.Clone(baseLbls), nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_kueue_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-b"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_kueue_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "controller_sa_modify_kueue_annotation_allowed",
			op:        "UPDATE",
			user:      ctrlSA,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-b"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_trigger_preemption_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "hibernaut.gke.io/trigger-preemption": "true"}, maps.Clone(baseLbls), nil),
			wantAllow: true,
		},
		{
			name:      "tester_remove_trigger_preemption_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "hibernaut.gke.io/trigger-preemption": "true"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_purge_on_delete_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", workload.AnnotationPurgeOnDelete: "true"}, maps.Clone(baseLbls), nil),
			wantAllow: true,
		},
		{
			name:      "tester_remove_purge_on_delete_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", workload.AnnotationPurgeOnDelete: "true"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_purge_on_delete_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), map[string]interface{}{workload.LabelKueuePodGroupName: "pg-train", workload.AnnotationPurgeOnDelete: "true"}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_non_hibernaut_annotation_and_finalizer_clear_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), []interface{}{gcFinalizer}),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "example.com/audit-note": "ok"}, maps.Clone(baseLbls), []interface{}{}),
			wantAllow: true,
		},
		{
			name:      "controller_sa_modify_expired_snapshot_id_and_owner_uid_allowed",
			op:        "UPDATE",
			user:      ctrlSA,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-456", annExpiredSnapshotID: "snap-old-2"}, map[string]interface{}{workload.LabelKueuePodGroupName: "pg-new"}, nil),
			wantAllow: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := evalAll(tc.op, tc.user, tc.oldObj, tc.newObj)
			if err != nil {
				t.Fatalf("CEL eval failed: %v", err)
			}
			if got != tc.wantAllow {
				t.Fatalf("hibernaut-spec-guard allowed=%t, want %t", got, tc.wantAllow)
			}
		})
	}
}

func TestV012ReviewFixesReplicaIndexLabelKueuePrefixSuspendedFailExpiryPartialPromoteAndS3GC(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 26, 14, 0, 0, 0, time.UTC)

	// 1. mutatePod MUST preserve user-supplied hibernaut.gke.io/replica-index Pod label
	// (matching examples/kueue-pod-job.yaml) while stripping non-allowlisted hibernaut.gke.io/* labels.
	t.Run("mutatePod_preserves_replica_index_label_and_strips_forged_label", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		ctrl := &Controller{
			clientset:        k8s,
			dynClient:        dyn,
			webhookClientset: k8s,
			webhookDynClient: dyn,
			prestopHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
			nowFn:            func() time.Time { return now },
			log:              logr.Discard(),
		}
		pgPod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pg-train-worker-2",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled:                    "true",
					workload.LabelKueuePodGroupName: "pg-label-test",
					workload.LabelReplicaIndex:      "2",
					"hibernaut.gke.io/forged-spoof": "evil",
				},
				Annotations: map[string]string{
					workload.LabelKueuePodGroupTotalCount: "4",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch:latest",
					Command: []string{"python3", "train.py"},
				}},
			},
		}
		origTarget, ok := workload.ResolvePodTarget(&pgPod)
		if !ok {
			t.Fatal("expected pre-mutation PodGroup Pod with label replica-index=2 to resolve")
		}
		rawPod, _ := json.Marshal(&pgPod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-replica-lbl",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if resp == nil || !resp.Allowed || len(resp.Patch) == 0 {
			t.Fatalf("expected allowed mutation with patch, got %+v", resp)
		}
		var ops []map[string]interface{}
		if err := json.Unmarshal(resp.Patch, &ops); err != nil {
			t.Fatalf("unmarshal patch: %v", err)
		}
		var patchedLabels map[string]string
		for _, op := range ops {
			if op["path"] == "/metadata/labels" {
				if m, ok := op["value"].(map[string]interface{}); ok {
					patchedLabels = make(map[string]string, len(m))
					for k, v := range m {
						if s, ok := v.(string); ok {
							patchedLabels[k] = s
						}
					}
				}
			}
		}
		if patchedLabels == nil {
			t.Fatalf("expected /metadata/labels op in patch, got %s", string(resp.Patch))
		}
		if patchedLabels[workload.LabelReplicaIndex] != "2" {
			t.Fatalf("mutatePod stripped %s label! patchedLabels=%v", workload.LabelReplicaIndex, patchedLabels)
		}
		if _, forged := patchedLabels["hibernaut.gke.io/forged-spoof"]; forged {
			t.Fatalf("mutatePod failed to strip non-allowlisted hibernaut.gke.io/forged-spoof label: %v", patchedLabels)
		}
		mutatedPod := pgPod.DeepCopy()
		mutatedPod.Labels = patchedLabels
		afterTarget, ok := workload.ResolvePodTarget(mutatedPod)
		if !ok || afterTarget.HibernautName != origTarget.HibernautName || afterTarget.LogicalKey != origTarget.LogicalKey {
			t.Fatalf("post-mutation ResolvePodTarget drifted: before=%+v after=%+v (ok=%v)", origTarget, afterTarget, ok)
		}
	})

	// 2. matchesKueueWorkload blocks cross-PodGroup prefix collision ("train" vs "pod-train-v2-a1b2c").
	t.Run("matchesKueueWorkload_prevents_podgroup_prefix_collision", func(t *testing.T) {
		dmTrain := desiredMigration{
			Namespace:    "ml",
			WorkloadKind: workload.KindPod,
			WorkloadName: "worker-0",
			Labels:       map[string]string{workload.LabelKueuePodGroupName: "train"},
		}
		wlTrainV2 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata":   map[string]interface{}{"name": "pod-train-v2-a1b2c", "namespace": "ml"},
			},
		}
		wlTrainExact := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata":   map[string]interface{}{"name": "pod-train-a1b2c", "namespace": "ml"},
			},
		}
		if matchesKueueWorkload(wlTrainV2, dmTrain) {
			t.Fatal("PodGroup 'train' falsely matched Workload 'pod-train-v2-a1b2c' via prefix collision")
		}
		if !matchesKueueWorkload(wlTrainExact, dmTrain) {
			t.Fatal("PodGroup 'train' failed to match valid Workload 'pod-train-a1b2c'")
		}
	})

	// 3. Suspended 0-Pod KindPod with maxSnapshotAge + fallback-policy=Fail proactively expires,
	// retains its Failed tombstone past maxSnapshotAge, and denies delayed replacement Pods with 403!
	t.Run("suspended_kindpod_fail_policy_proactive_expiry_retains_tombstone_and_denies_delayed_pod", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "fail-tombstone-bkt")
		objs.Store("hibernaut/ns/ml/snap-fail-stale/trainer/gcs-index.json", []byte(`{"contentUID":"snap-fail-stale","containerName":"trainer","namespace":"ml"}`))

		curNow := now
		isCtrl := true
		delayedPod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "crd-worker-2",
				Namespace: "ml",
				Labels:    map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:    "crd-fail-run",
					workload.AnnotationFallbackPolicy: workload.FallbackFail,
					workload.AnnotationMaxSnapshotAge: "1h",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "ml.example.io/v1",
					Kind:       "CustomJob",
					Name:       "crd-fail-run",
					UID:        "uid-crd-fail-1",
					Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
		}
		tgt, ok := workload.ResolvePodTarget(&delayedPod)
		if !ok {
			t.Fatal("failed to resolve delayedPod target")
		}
		smSuspFail := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":              tgt.HibernautName,
					"namespace":         "ml",
					"uid":               "uid-sm-fail-tomb",
					"creationTimestamp": now.Add(-3 * time.Hour).Format(time.RFC3339),
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
						annOwnerUID:                       "uid-crd-fail-1",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   "crd-worker-1",
					"logicalKey":     tgt.LogicalKey,
					"fallbackPolicy": workload.FallbackFail,
				},
				"status": map[string]interface{}{
					"phase":                 "Suspended",
					"containerName":         "trainer",
					"lastSnapshotID":        "snap-fail-stale",
					"snapshotBucket":        "fail-tombstone-bkt",
					"lastSnapshotCreatedAt": now.Add(-2 * time.Hour).Format(time.RFC3339),
					"lastTransitionTime":    now.Add(-2 * time.Hour).Format(time.RFC3339),
				},
			},
		}
		scheme := runtime.NewScheme()
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
			jobSetGVR:               "JobSetList",
			pyTorchJobGVR:           "PyTorchJobList",
		}, smSuspFail)
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset:             k8s,
			dynClient:             dyn,
			webhookClientset:      k8s,
			webhookDynClient:      dyn,
			gcsClient:             gcs,
			storageURI:            "gs://fail-tombstone-bkt/hibernaut",
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		ctrl.informersSynced.Store(true)

		// First GC pass at T=0: proactively expires stale snapshot -> phase=Failed!
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
		got1, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tgt.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected Failed tombstone CR retained at T=0, got err=%v", err)
		}
		phase1, _, _ := unstructured.NestedString(got1.Object, "status", "phase")
		if phase1 != "Failed" {
			t.Fatalf("expected proactive expiry to set phase=Failed, got %q", phase1)
		}

		// Second GC pass at T+2h (past maxSnapshotAge=1h + 60s grace, within 24h suspendedPodRetention):
		// tombstone MUST NOT be orphan-GC'd!
		curNow = now.Add(2 * time.Hour)
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
		if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tgt.HibernautName, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected Failed tombstone CR retained past maxSnapshotAge (at T+2h), got err=%v", err)
		}

		// Delayed replacement Pod arrives at T+2h -> webhook MUST deny with 403 Forbidden!
		rawDelayed, _ := json.Marshal(&delayedPod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-delayed-fail",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawDelayed},
		})
		if resp == nil || resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusForbidden {
			t.Fatalf("expected delayed replacement Pod after Fail-policy expiry to be denied with 403, got %+v", resp)
		}
	})

	// 4. Partial expiry promotes prevSnap on dry-run, emits SnapshotExpired on live promote,
	// guards async delete on UpdateStatus 409 Conflict, and sets lastColdRestartReason on full ColdRestart expiry.
	t.Run("partial_expiry_dryrun_conflict_guard_and_lastColdRestartReason", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcs := newTestGCSClientForController(t, srv.URL, "partial-bkt")
		objs.Store("hibernaut/ns/ml/snap-stale-n/trainer/gcs-index.json", []byte(`{"contentUID":"snap-stale-n","containerName":"trainer","namespace":"ml"}`))
		objs.Store("hibernaut/ns/ml/snap-fresh-n1/trainer/gcs-index.json", []byte(`{"contentUID":"snap-fresh-n1","containerName":"trainer","namespace":"ml"}`))

		makePartialSM := func(name string) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":        name,
						"namespace":   "ml",
						"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
					},
					"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": name, "logicalKey": "ml/" + name, "fallbackPolicy": workload.FallbackColdRestart},
					"status": map[string]interface{}{
						"phase":                     "Migrating",
						"containerName":             "trainer",
						"lastSnapshotID":            "snap-stale-n",
						"snapshotBucket":            "partial-bkt",
						"lastSnapshotCreatedAt":     now.Add(-3 * time.Hour).Format(time.RFC3339),
						"previousSnapshotID":        "snap-fresh-n1",
						"previousSnapshotBucket":    "partial-bkt",
						"previousSnapshotCreatedAt": now.Add(-15 * time.Minute).Format(time.RFC3339),
					},
				},
			}
		}
		smDry := makePartialSM("job-partial-dry")
		smConflict := makePartialSM("job-partial-conflict")
		smLive := makePartialSM("job-partial-live")
		smAllCold := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "job-all-cold",
					"namespace":   "ml",
					"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "job-all-cold", "logicalKey": "ml/job-all-cold", "fallbackPolicy": workload.FallbackColdRestart},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"containerName":         "trainer",
					"lastSnapshotID":        "snap-stale-n",
					"snapshotBucket":        "partial-bkt",
					"lastSnapshotCreatedAt": now.Add(-3 * time.Hour).Format(time.RFC3339),
				},
			},
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smDry, smConflict, smLive, smAllCold)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			if ua.GetSubresource() == "status" {
				if obj, ok := ua.GetObject().(*unstructured.Unstructured); ok && obj.GetName() == "job-partial-conflict" {
					return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "job-partial-conflict", nil)
				}
			}
			return false, nil, nil
		})
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{clientset: k8s, dynClient: dyn, gcsClient: gcs, storageURI: "gs://partial-bkt/hibernaut", nowFn: func() time.Time { return now }, log: logr.Discard()}
		delCtx, cancelDel := context.WithCancel(ctx)
		defer cancelDel()
		ctrl.startAsyncDeleteWorkers(delCtx, 2)

		// Dry-run promotes prevSnap in returned copy without mutating store (expiredAll=false since prevSnap is fresh).
		outDry, expDry, failDry, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smDry, "ml", nil, nil, true)
		if expDry || failDry {
			t.Fatalf("dry-run partial expiry got exp=%v fail=%v, want false/false", expDry, failDry)
		}
		if gotSnap, _, _ := unstructured.NestedString(outDry.Object, "status", "lastSnapshotID"); gotSnap != "snap-fresh-n1" {
			t.Fatalf("expected dry-run partial expiry to promote snap-fresh-n1, got %q", gotSnap)
		}

		// 409 Conflict on partial promote MUST NOT delete snap-stale-n!
		_, _, _, _ = ctrl.expireStaleSnapshotsIfNeeded(ctx, smConflict, "ml", nil, nil, false)
		time.Sleep(100 * time.Millisecond)
		if deleteCalls.Load() != 0 {
			t.Fatalf("expected 0 async deletes when partial-expiry UpdateStatus returned 409 Conflict, got %d", deleteCalls.Load())
		}

		// Live partial promote emits SnapshotExpired event and promotes snap-fresh-n1.
		outLive, expLive, failLive, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smLive, "ml", nil, nil, false)
		if expLive || failLive {
			t.Fatalf("live partial expiry got exp=%v fail=%v, want false/false", expLive, failLive)
		}
		if gotSnap, _, _ := unstructured.NestedString(outLive.Object, "status", "lastSnapshotID"); gotSnap != "snap-fresh-n1" {
			t.Fatalf("expected live partial expiry to promote snap-fresh-n1, got %q", gotSnap)
		}
		evs, _ := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		foundPartialEv := false
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonSnapshotExpired && strings.Contains(ev.Message, "falling back to previous snapshot snap-fresh-n1") {
				foundPartialEv = true
				break
			}
		}
		if !foundPartialEv {
			t.Fatalf("expected SnapshotExpired event on partial expiry promotion, got %+v", evs.Items)
		}

		// Full ColdRestart expiry MUST populate status.lastColdRestartReason!
		outCold, expCold, failCold, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smAllCold, "ml", nil, nil, false)
		if !expCold || failCold {
			t.Fatalf("full ColdRestart expiry got exp=%v fail=%v", expCold, failCold)
		}
		coldReason, _, _ := unstructured.NestedString(outCold.Object, "status", "lastColdRestartReason")
		if !strings.Contains(coldReason, "exceeds maxSnapshotAge") {
			t.Fatalf("expected lastColdRestartReason to mention exceeds maxSnapshotAge, got %q", coldReason)
		}
	})
}

func TestV012Round3AuditRetentionHydrationAndCustomCRDOwner(t *testing.T) {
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

func TestV012Round4ReviewControllerFixes(t *testing.T) {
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
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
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
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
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
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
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
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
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

func TestV012Round5ReviewControllerFixes(t *testing.T) {
	ctx := context.Background()

	// 1. matchesKueueWorkload must NOT allow a KindPod with a forged kueue.x-k8s.io/pod-group-name
	// label to match an unrelated Job or another standalone Pod's Kueue Workload.
	t.Run("matchesKueueWorkload_blocks_podgroup_cross_workload_spoofing", func(t *testing.T) {
		victimJobWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "job-victim-train-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-victim-job",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "victim-train",
							"uid":        "uid-victim-job",
						},
					},
				},
			},
		}
		spoofAgainstJob := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-job-victim-train-a1b2c-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "attacker-pod",
			ActivePodName: "attacker-pod",
			ActivePodUID:  "uid-attacker-pod",
			OwnerUID:      "uid-attacker-pod",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "job-victim-train-a1b2c",
			},
		}
		if matchesKueueWorkload(victimJobWL, spoofAgainstJob) {
			t.Fatal("forged KindPod pod-group-name matched victim Job Workload")
		}

		victimPodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-victim-pod-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-victim-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "victim-pod",
							"uid":        "uid-victim-pod",
						},
					},
				},
			},
		}
		spoofAgainstPod := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-victim-pod-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "attacker-pod",
			ActivePodName: "attacker-pod",
			ActivePodUID:  "uid-attacker-pod",
			OwnerUID:      "uid-attacker-pod",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "victim-pod",
			},
		}
		if matchesKueueWorkload(victimPodWL, spoofAgainstPod) {
			t.Fatal("forged KindPod pod-group-name matched another standalone Pod Workload")
		}

		// Also reject even if victim single-Pod Workload omits job-uid label.
		victimPodWLNoJobUID := victimPodWL.DeepCopy()
		victimPodWLNoJobUID.SetLabels(nil)
		if matchesKueueWorkload(victimPodWLNoJobUID, spoofAgainstPod) {
			t.Fatal("forged KindPod pod-group-name matched another standalone Pod Workload without job-uid")
		}

		// Legitimate multi-pod Kueue PodGroup Workload (job-uid="unknown", wlName==pgName) must still match
		// both live and suspended replicas!
		realMultiPodPGWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "real-pg",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "unknown",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "real-pg-0",
							"uid":        "uid-real-pg-0",
						},
					},
				},
			},
		}
		dmReplica1 := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-real-pg-1",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "real-pg-1",
			ActivePodName: "real-pg-1",
			ActivePodUID:  "uid-real-pg-1",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "real-pg",
			},
		}
		if !matchesKueueWorkload(realMultiPodPGWL, dmReplica1) {
			t.Fatal("expected real multi-pod Kueue PodGroup Workload (job-uid=unknown) to match replica 1")
		}
	})

	// 2. Stale v0.1.1 CRD schema dropping lastSnapshotCreatedAt/previousSnapshotCreatedAt must emit
	// Warning StaleHibernautCRDSchema.
	t.Run("detectAndWarnStaleCRDSchema_warns_on_v012_timestamp_fields_dropped", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset: k8s,
			nowFn:     func() time.Time { return time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC) },
			log:       logr.Discard(),
		}
		desiredStatus := map[string]interface{}{
			"phase":                     "Migrating",
			"lastSnapshotID":            "snap-v012",
			"lastSnapshotCreatedAt":     "2026-11-26T11:55:00Z",
			"previousSnapshotCreatedAt": "2026-11-26T11:50:00Z",
			"crossCluster":              false,
		}
		// Simulate v0.1.1 CRD server read-back where crossCluster exists, but v0.1.2 timestamp fields were pruned.
		pruned := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-stale-crd",
					"namespace": "ml",
					"uid":       "uid-stale-crd",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-v012",
					"crossCluster":   false,
				},
			},
		}
		ctrl.detectAndWarnStaleCRDSchema(ctx, "ml", "job-stale-crd", desiredStatus, pruned)
		evList, err := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		found := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonStaleHibernautCRDSchema &&
				strings.Contains(ev.Message, "lastSnapshotCreatedAt") &&
				strings.Contains(ev.Message, "previousSnapshotCreatedAt") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected Warning %s mentioning v0.1.2 timestamp fields, got events=%v", events.ReasonStaleHibernautCRDSchema, evList.Items)
		}
	})

	// 3. Unrestored placeholder Pod (Status.Phase == PodRunning with restore-from annotation while
	// Hibernaut.status.phase == Migrating and not actively restoring) must STILL expire a stale
	// snapshot past maxSnapshotAge (whereas a running non-restore Pod must NOT expire).
	t.Run("expireStaleSnapshotsIfNeeded_expires_for_unrestored_placeholder_pod_running", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
		tExpired := t0.Add(2 * time.Minute)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "placeholder-exp-job",
					"namespace": "ml",
					"uid":       "uid-ph-exp",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1m",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "placeholder-exp-job",
					"logicalKey":     "ml/placeholder-exp-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"lastSnapshotID":        "snap-stale-ph",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
					"snapshotBucket":        "bkt-ph",
				},
			},
		}
		placeholderPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "placeholder-exp-job-abc",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelMigration: "placeholder-exp-job"},
				Annotations: map[string]string{
					annRestoreFrom:                    "snap-stale-ph",
					workload.AnnotationMaxSnapshotAge: "1m",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset(placeholderPod)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return tExpired },
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "placeholder-exp-job",
			LogicalKey:     "ml/placeholder-exp-job",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "placeholder-exp-job",
			FallbackPolicy: workload.FallbackColdRestart,
		}
		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", placeholderPod, &dm, false)
		if !expired || failClosed {
			t.Fatalf("expected unrestored placeholder Pod to expire stale snapshot under ColdRestart, got expired=%v failClosed=%v", expired, failClosed)
		}
		if gotAnn := updated.GetAnnotations()[annExpiredSnapshotID]; gotAnn != "snap-stale-ph" {
			t.Fatalf("expected annExpiredSnapshotID=snap-stale-ph stamped on CR, got %q", gotAnn)
		}

		// Also verify reconcileInterruptedOrSupersededSnapshots step 1c does not suppress proactive expiry
		// when the only Running pod is an unrestored restore-from placeholder!
		srv1c, _, _ := newMockStorageServerForControllerTests(t)
		gcs1c := newTestGCSClientForController(t, srv1c.URL, "bkt-ph")
		smStep1c := sm.DeepCopy()
		dyn1c := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smStep1c)
		k8s1c := k8sfake.NewSimpleClientset(placeholderPod.DeepCopy())
		ctrl1c := &Controller{
			clientset: k8s1c,
			dynClient: dyn1c,
			gcsClient: gcs1c,
			nowFn:     func() time.Time { return tExpired },
			log:       logr.Discard(),
		}
		after1c := ctrl1c.reconcileInterruptedOrSupersededSnapshots(ctx, smStep1c, dm)
		if gotLast, _, _ := unstructured.NestedString(after1c.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected step 1c to proactively expire stale snapshot despite unrestored placeholder PodRunning, got lastSnapshotID=%q", gotLast)
		}
		if gotAnn := after1c.GetAnnotations()[annExpiredSnapshotID]; gotAnn != "snap-stale-ph" {
			t.Fatalf("expected step 1c to stamp annExpiredSnapshotID=snap-stale-ph, got %q", gotAnn)
		}

		// Non-restore running Pod (no restore-from) must NOT expire its snapshot while running.
		smFreshRun := sm.DeepCopy()
		normalRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "normal-pod", Namespace: "ml"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if _, expNormal, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smFreshRun, "ml", normalRunningPod, &dm, true); expNormal {
			t.Fatal("non-restore Running pod must not expire snapshot")
		}
	})

	// 4. pruneFallbackSnapshotIfZeroOnResume must wait until all spec.containers report Ready=true.
	t.Run("pruneFallbackSnapshotIfZeroOnResume_waits_for_all_spec_containers", func(t *testing.T) {
		now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		srv, _, _ := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "prune-multi-bkt")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "multi-cont-job",
					"namespace":   "ml",
					"annotations": map[string]interface{}{workload.AnnotationMaxFallbackSnapshots: "0"},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "multi-cont-job",
					"logicalKey":   "ml/multi-cont-job",
				},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      "multi-cont-pod",
					"lastSnapshotID": "snap-multi-1",
					"snapshotBucket": "prune-multi-bkt",
				},
			},
		}
		partialPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "multi-cont-pod", Namespace: "ml"},
			Spec: corev1.PodSpec{
				NodeName: "node-ok",
				Containers: []corev1.Container{
					{Name: "trainer", Image: "pytorch:2.5"},
					{Name: "sidecar", Image: "busybox"},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "trainer", Ready: true},
				},
			},
		}
		okNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-ok"}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset(partialPod, okNode)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return now },
			log:       logr.Discard(),
		}
		out := ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, desiredMigration{Namespace: "ml", Name: "multi-cont-job", LogicalKey: "ml/multi-cont-job"})
		if lastID, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID"); lastID != "snap-multi-1" {
			t.Fatalf("expected lastSnapshotID preserved while only 1/2 spec.containers has ContainerStatus, got %q", lastID)
		}
	})
}

func TestV012Round6ReviewControllerFixes(t *testing.T) {
	ctx := context.Background()

	// 1. matchesKueueWorkload for KindPod must reject a stale/foreign Workload whose Pod
	// OwnerReference UID disagrees with dm.ActivePodUID (even when Pod names match).
	t.Run("matchesKueueWorkload_rejects_kindpod_stale_pod_uid_mismatch", func(t *testing.T) {
		stalePodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-worker-0-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-old-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "worker-0",
							"uid":        "uid-old-pod",
						},
					},
				},
			},
		}
		newPodDM := desiredMigration{
			Namespace:     "ml",
			Name:          "custom-worker-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "worker-0",
			ActivePodName: "worker-0",
			ActivePodUID:  "uid-new-pod",
			OwnerUID:      "uid-new-pod",
		}
		if matchesKueueWorkload(stalePodWL, newPodDM) {
			t.Fatal("matchesKueueWorkload matched stale Pod Workload despite ActivePodUID mismatch")
		}
		matchingPodDM := newPodDM
		matchingPodDM.ActivePodUID = "uid-old-pod"
		matchingPodDM.OwnerUID = "uid-old-pod"
		if !matchesKueueWorkload(stalePodWL, matchingPodDM) {
			t.Fatal("expected matchesKueueWorkload to match Pod Workload when ActivePodUID matches")
		}
	})

	// 2. Stale stockout-last-released-at left on LocalQueue during Hold #2 must NOT cause
	// Hold #3 to reset the backoff streak when Hold #3 triggers right after Hold #2 expires.
	t.Run("stockout_hold_backoff_uses_latest_reference_and_clears_stale_last_released_at", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata": map[string]interface{}{
					"name":      "lq-mk-stale",
					"namespace": "ml",
				},
				"spec": map[string]interface{}{
					"clusterQueue": "cq-mk",
					"stopPolicy":   "None",
				},
			},
		}
		listKinds := map[schema.GroupVersionResource]string{
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, lq)
		ctrl := &Controller{
			dynClient:                         dyn,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    10 * time.Minute,
			multiKueueStockoutMaxHoldDuration: 60 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             func() time.Time { return curNow },
			log:                               logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "ml",
			Name:         "mk-job",
			CrossCluster: true,
			Labels:       map[string]string{workload.LabelKueueQueueName: "lq-mk-stale"},
		}
		// Hold #1: 10m (T=0..10m), released at T=10m -> last-released-at = T+10m, streak=1.
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		curNow = t0.Add(10 * time.Minute)
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)

		// Hold #2: triggers at T=29m (within 2*10m=20m window) -> 20m (T=29m..49m), streak=2.
		curNow = t0.Add(29 * time.Minute)
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		lq2, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-stale", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get LocalQueue after hold #2: %v", err)
		}
		if got := lq2.GetAnnotations()[annStockoutLastReleasedAt]; got != "" {
			t.Fatalf("expected stale %s cleared while Hold #2 is active, got %q", annStockoutLastReleasedAt, got)
		}

		// Hold #3: triggers at T=51m (2m after Hold #2 expired at T=49m, before release runs).
		// Must escalate to 40m (streak=3), NOT reset to 10m!
		curNow = t0.Add(51 * time.Minute)
		ctrl.applyLocalQueueStockoutHold(ctx, dm, nil)
		lq3, err := dyn.Resource(kueueLocalQueueV1Beta2GVR).Namespace("ml").Get(ctx, "lq-mk-stale", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get LocalQueue after hold #3: %v", err)
		}
		if gotDur := lq3.GetAnnotations()[annStockoutPrevHoldDuration]; gotDur != "40m0s" {
			t.Fatalf("expected Hold #3 to escalate to 40m0s (streak=3), got prevHoldDuration=%q anns=%v", gotDur, lq3.GetAnnotations())
		}
		if gotStreak := lq3.GetAnnotations()[annStockoutHoldStreak]; gotStreak != "3" {
			t.Fatalf("expected Hold #3 streak=3, got %q", gotStreak)
		}

		// Direct unit test on computeStockoutHoldBackoff when both annotations exist simultaneously:
		// must take max(lastReleasedAt, holdUntil) as refTime.
		dur, streak := computeStockoutHoldBackoff(
			10*time.Minute,
			60*time.Minute,
			2.0,
			map[string]string{
				annStockoutHoldStreak:       "2",
				annStockoutPrevHoldDuration: "20m0s",
				annStockoutLastReleasedAt:   t0.Add(10 * time.Minute).Format(time.RFC3339),
				annStockoutHoldUntil:        t0.Add(49 * time.Minute).Format(time.RFC3339),
			},
			t0.Add(51*time.Minute),
		)
		if dur != 40*time.Minute || streak != 3 {
			t.Fatalf("expected computeStockoutHoldBackoff to use later holdUntil (40m, streak=3), got dur=%v streak=%d", dur, streak)
		}
	})

	// 3. Suspended KindPod with explicitWorkloadKey + maxSnapshotAge + ColdRestart and no
	// unfinished Kueue Workload must still run expireStaleSnapshotsIfNeeded (emitting
	// SnapshotExpired, clearing state.json, and deleting the snapshot) rather than falling
	// straight into preserve-on-delete orphan GC with a 7-day stale WorkloadState!
	t.Run("reconcileHibernautsAndGC_expires_suspended_explicit_key_kindpod_past_maxSnapshotAge", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		curNow := t0.Add(65 * time.Second)
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "exp-kindpod-bkt")

		snapID := "snap-custom-exp-1"
		objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/gcs-index.json", []byte(`{"contentUID":"`+snapID+`","containerName":"trainer","namespace":"ml","createdAt":"`+t0.Format(time.RFC3339)+`","files":[{"relativePath":"manifest.yaml"},{"relativePath":"pstree.img"}]}`))
		objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk-bytes"))
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "ml/custom-exp-0",
			Namespace:             "ml",
			WorkloadKind:          workload.KindPod,
			WorkloadName:          "custom-worker-0",
			ExplicitWorkloadKey:   true,
			LastSnapshotID:        snapID,
			SnapshotBucket:        "exp-kindpod-bkt",
			LastSnapshotCreatedAt: t0.Format(time.RFC3339),
			Phase:                 "Suspended",
			PreemptionCount:       1,
			UpdatedAt:             t0,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "custom-exp-0",
					"namespace":  "ml",
					"uid":        "uid-sm-custom-exp-0",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge:    "1m",
						workload.AnnotationOrphanGracePeriod: "24h",
						workload.AnnotationFallbackPolicy:    workload.FallbackColdRestart,
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        "custom-worker-0",
					"logicalKey":          "ml/custom-exp-0",
					"explicitWorkloadKey": true,
					"fallbackPolicy":      workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Suspended",
					"kueueEvicted":          true,
					"containerName":         "trainer",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "exp-kindpod-bkt",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
					"lastTransitionTime":    t0.Format(time.RFC3339),
					"preemptionCount":       int64(1),
				},
			},
		}
		listKinds := map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset:             k8s,
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}

		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		// Must have emitted Warning SnapshotExpired and cleared lastSnapshotID in CR & state.json.
		gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "custom-exp-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut after T=65s reconcile: %v", err)
		}
		if lastID, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); lastID != "" {
			t.Fatalf("expected lastSnapshotID cleared at T=65s (> 1m maxSnapshotAge), got %q", lastID)
		}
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
			t.Fatalf("expected %s event when suspended KindPod exceeds maxSnapshotAge without Kueue Workload, got %d events", events.ReasonSnapshotExpired, len(evs.Items))
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, "ml/custom-exp-0")
		if err != nil {
			t.Fatalf("load WorkloadState: %v", err)
		}
		if ws == nil || ws.LastSnapshotID != "" {
			t.Fatalf("expected WorkloadState.LastSnapshotID cleared after expiry, got %+v", ws)
		}
	})
}

func TestV012Round7ReviewControllerFixes(t *testing.T) {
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

func TestV012Round8MaxSnapshotAgeFloorAndZeroForms(t *testing.T) {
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

// TestV012Round9ControllerStorageErrorEventsNameS3Backend verifies that WorkloadState hydration
// failure Events name the configured object store (S3) instead of always saying GCS.
func TestV012Round9ControllerStorageErrorEventsNameS3Backend(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		client *gcsstore.Client
		want   string
	}{
		{name: "s3", client: &gcsstore.Client{Provider: gcsstore.StorageProviderS3, Bucket: "s3-bkt"}, want: "Failed to hydrate S3 WorkloadState (ml/s3-ev-job)"},
		{name: "gcs", client: &gcsstore.Client{Bucket: "gcs-bkt"}, want: "Failed to hydrate GCS WorkloadState (ml/s3-ev-job)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k8s := k8sfake.NewSimpleClientset()
			ctrl := &Controller{
				clientset: k8s,
				gcsClient: tc.client,
				log:       logr.Discard(),
			}
			dm := desiredMigration{
				Namespace:    "ml",
				Name:         "s3-ev-job",
				LogicalKey:   "ml/s3-ev-job",
				WorkloadKind: workload.KindJob,
				WorkloadName: "s3-ev-job",
			}
			ctrl.recordHydrationFailure(ctx, dm, nil, false, errors.New("S3 download workloads/ml/s3-ev-job/state.json status 503"))
			evs, err := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatalf("list events: %v", err)
			}
			if len(evs.Items) != 1 || evs.Items[0].Reason != events.ReasonWorkloadStateHydrationFailed {
				t.Fatalf("expected 1 %s Event, got %+v", events.ReasonWorkloadStateHydrationFailed, evs.Items)
			}
			if msg := evs.Items[0].Message; !strings.HasPrefix(msg, tc.want) {
				t.Fatalf("%s Event message = %q, want prefix %q", events.ReasonWorkloadStateHydrationFailed, msg, tc.want)
			}
		})
	}
}

// TestV012Round11MaxSnapshotAgeFallbacksAndKindPodGuards reproduces and verifies:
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
func TestV012Round11MaxSnapshotAgeFallbacksAndKindPodGuards(t *testing.T) {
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

func TestV012Round12CandidateBucketsAndResolveSnapshotCreatedAtConfinement(t *testing.T) {
	ctx := context.Background()

	// 1. candidateBuckets MUST include S3_BUCKET and comma-separated S3_ALLOWED_BUCKETS
	// while filtering unallowlisted extra buckets.
	t.Setenv("S3_BUCKET", "s3-primary-bkt")
	t.Setenv("S3_ALLOWED_BUCKETS", "s3-peer-eu, s3-peer-ap")
	ctrl := &Controller{
		localBucket: "s3-local-bkt",
		log:         logr.Discard(),
	}
	gotBuckets := ctrl.candidateBuckets("evil-unallowlisted-bkt", "s3-peer-ap")
	wantSet := map[string]bool{
		"s3-local-bkt":   true,
		"s3-primary-bkt": true,
		"s3-peer-eu":     true,
		"s3-peer-ap":     true,
	}
	for _, b := range gotBuckets {
		if b == "evil-unallowlisted-bkt" {
			t.Fatalf("candidateBuckets leaked unallowlisted extra bucket: %v", gotBuckets)
		}
		delete(wantSet, b)
	}
	if len(wantSet) != 0 {
		t.Fatalf("candidateBuckets missing expected S3 buckets %v (got %v)", wantSet, gotBuckets)
	}

	// 2. resolveSnapshotCreatedAt MUST enforce c.isAllowedBucket on snapBucket (0 HTTP probes to
	// unallowlisted buckets) and iterate candidateBuckets (including localBucket and S3_ALLOWED_BUCKETS
	// when snapBucket == "").
	bucketHits := &sync.Map{}
	tLocal := time.Date(2026, 11, 27, 5, 10, 0, 0, time.UTC)
	tPeer := time.Date(2026, 11, 27, 5, 20, 0, 0, time.UTC)

	mkIndexJSON := func(snapID string, ts time.Time) []byte {
		b, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     "ml",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     ts,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		return b
	}
	crc32cB64 := func(b []byte) string {
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli)))
		return base64.StdEncoding.EncodeToString(sum[:])
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if strings.HasPrefix(path, "/storage/v1/b/") && strings.Contains(path, "/o/") {
			rest := strings.TrimPrefix(path, "/storage/v1/b/")
			bkt, after, _ := strings.Cut(rest, "/o/")
			cntAny, _ := bucketHits.LoadOrStore(bkt, &atomic.Int64{})
			cntAny.(*atomic.Int64).Add(1)
			objName := strings.ReplaceAll(after, "%2F", "/")
			var payload []byte
			if bkt == "s3-local-bkt" && strings.Contains(objName, "snap-in-local") {
				payload = mkIndexJSON("snap-in-local", tLocal)
			} else if bkt == "s3-peer-eu" && strings.Contains(objName, "snap-in-peer") {
				payload = mkIndexJSON("snap-in-peer", tPeer)
			} else if bkt == "attacker-bkt" {
				payload = mkIndexJSON("snap-in-local", time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
			}
			if payload == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":       objName,
				"generation": "1",
				"size":       strconv.Itoa(len(payload)),
				"crc32c":     crc32cB64(payload),
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	gcsCli := newTestGCSClientForController(t, srv.URL, "s3-primary-bkt")
	ctrl.gcsClient = gcsCli

	// Passing unallowlisted "attacker-bkt" must NEVER probe attacker-bkt and must still resolve from localBucket.
	gotTS1 := ctrl.resolveSnapshotCreatedAt(ctx, "ml", nil, "snap-in-local", "attacker-bkt", "trainer", false)
	if !gotTS1.Equal(tLocal) {
		t.Fatalf("resolveSnapshotCreatedAt(snap-in-local, attacker-bkt) = %v, want %v", gotTS1, tLocal)
	}
	if v, ok := bucketHits.Load("attacker-bkt"); ok && v.(*atomic.Int64).Load() > 0 {
		t.Fatalf("resolveSnapshotCreatedAt probed unallowlisted bucket attacker-bkt %d times!", v.(*atomic.Int64).Load())
	}

	// Empty snapBucket ("") must resolve across candidateBuckets including S3_ALLOWED_BUCKETS ("s3-peer-eu").
	gotTS2 := ctrl.resolveSnapshotCreatedAt(ctx, "ml", nil, "snap-in-peer", "", "trainer", false)
	if !gotTS2.Equal(tPeer) {
		t.Fatalf("resolveSnapshotCreatedAt(snap-in-peer, \"\") = %v, want %v", gotTS2, tPeer)
	}
}

func TestV012Round12KindPodImmediateGCAndColdRestartAndPendingRetention(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 6, 0, 0, 0, time.UTC)

	seedSnapshotAndState := func(t *testing.T, objs *sync.Map, gcsCli *gcsstore.Client, ns, key, snapID string) {
		t.Helper()
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     ns,
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     curNow.Add(-30 * time.Minute),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace(ns).SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
		objs.Store("hibernaut/ns/"+ns+"/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk"))
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     key,
			Namespace:      ns,
			WorkloadKind:   workload.KindPod,
			WorkloadName:   "pod-0",
			ContainerName:  "trainer",
			LastSnapshotID: snapID,
			SnapshotBucket: gcsCli.Bucket,
			Phase:          "Suspended",
			UpdatedAt:      curNow.Add(-30 * time.Minute),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
	}

	// 1(a): Explicit `kubectl delete hibernaut` on a Suspended ownerless KindPod CR MUST delete snapshots + WorkloadState immediately.
	t.Run("explicit_delete_ownerless_kindpod_deletes_snapshot_and_state_immediately", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "kp-gc-bkt")
		seedSnapshotAndState(t, objs, gcsCli, "ml", "ml/podgroup-g1-0", "abcd-snap-kp-del-1")

		delTS := metav1.NewTime(curNow.Add(-5 * time.Second))
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "podgroup-g1-0",
					"namespace":  "ml",
					"uid":        "uid-kp-del-1",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "pod-0",
					"logicalKey":   "ml/podgroup-g1-0",
				},
				"status": map[string]interface{}{
					"phase":          "Suspended",
					"kueueEvicted":   true,
					"crossCluster":   true,
					"containerName":  "trainer",
					"lastSnapshotID": "abcd-snap-kp-del-1",
					"snapshotBucket": "kp-gc-bkt",
				},
			},
		}
		sm.SetDeletionTimestamp(&delTS)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		if deleteCalls.Load() == 0 {
			t.Fatalf("expected explicit delete on ownerless KindPod CR to delete snapshot objects immediately, got 0 delete calls")
		}
		if ws, _ := gcsCli.LoadWorkloadState(ctx, "ml/podgroup-g1-0"); ws != nil {
			t.Fatalf("expected WorkloadState deleted on explicit delete of ownerless KindPod CR, got %+v", ws)
		}
	})

	// 1(b): Single-cluster Suspended KindPod CR past orphan-grace-period MUST delete snapshots + WorkloadState immediately
	// (instead of leaking them for 7 days via shouldPreserveSnapshotsOnDelete).
	t.Run("orphan_grace_expired_single_cluster_kindpod_deletes_snapshot_and_state", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "kp-orphan-bkt")
		seedSnapshotAndState(t, objs, gcsCli, "ml", "ml/podgroup-orphan-0", "abcd-snap-kp-orphan-1")

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "podgroup-orphan-0",
					"namespace":  "ml",
					"uid":        "uid-kp-orphan-1",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						workload.AnnotationOrphanGracePeriod: "5m",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "pod-0",
					"logicalKey":   "ml/podgroup-orphan-0",
				},
				"status": map[string]interface{}{
					"phase":              "Suspended",
					"kueueEvicted":       true,
					"containerName":      "trainer",
					"lastSnapshotID":     "abcd-snap-kp-orphan-1",
					"snapshotBucket":     "kp-orphan-bkt",
					"lastTransitionTime": curNow.Add(-10 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		nowVar := curNow
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return nowVar },
			log:                   logr.Discard(),
		}
		// Pass 1 records missingDesiredSince; Pass 2 at +65s runs orphan GC.
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
		nowVar = curNow.Add(65 * time.Second)
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		if deleteCalls.Load() == 0 {
			t.Fatalf("expected orphan-grace-expired single-cluster Suspended KindPod to delete snapshot objects immediately, got 0 delete calls")
		}
		if ws, _ := gcsCli.LoadWorkloadState(ctx, "ml/podgroup-orphan-0"); ws != nil {
			t.Fatalf("expected WorkloadState deleted on orphan-grace expiry of single-cluster KindPod CR, got %+v", ws)
		}
		if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "podgroup-orphan-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected Hibernaut CR deleted after orphan-grace expiry, err=%v", err)
		}
	})

	// 2 (Item 7b3): shouldRetainSuspendedKindPod MUST retain phase == "Migrating (ColdRestart)".
	t.Run("shouldRetainSuspendedKindPod_retains_Migrating_ColdRestart", func(t *testing.T) {
		smCold := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "kp-cold", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod},
				"status": map[string]interface{}{
					"phase":              "Migrating (ColdRestart)",
					"lastTransitionTime": curNow.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		ctrl := &Controller{
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		if !ctrl.shouldRetainSuspendedKindPod(ctx, smCold, curNow) {
			t.Fatalf("expected shouldRetainSuspendedKindPod=true for phase=\"Migrating (ColdRestart)\" within retention grace")
		}
	})

	// 3 (Item 12): expireStaleSnapshotsIfNeeded on ColdRestart MUST clear kueueEvicted=false so an empty
	// "Pending" KindPod CR with no snapshots and no unfinished Kueue Workload is NOT retained for 24h.
	t.Run("expireStaleSnapshots_ColdRestart_clears_kueueEvicted_and_does_not_retain_empty_Pending_CR", func(t *testing.T) {
		staleTime := curNow.Add(-3 * time.Hour)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "kp-empty-pending",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   "pod-0",
					"logicalKey":     "ml/kp-empty-pending",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Suspended",
					"kueueEvicted":          true,
					"lastSnapshotID":        "abcd-snap-stale-kp",
					"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
					"lastTransitionTime":    staleTime.Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", nil, nil, false)
		if !expired || failClosed {
			t.Fatalf("expected expired=true failClosed=false, got expired=%v failClosed=%v", expired, failClosed)
		}
		gotKueueEvicted, _, _ := unstructured.NestedBool(updated.Object, "status", "kueueEvicted")
		if gotKueueEvicted {
			t.Fatalf("expected status.kueueEvicted cleared to false when all snapshots expire under ColdRestart")
		}
		if ctrl.shouldRetainSuspendedKindPod(ctx, updated, curNow) {
			t.Fatalf("expected shouldRetainSuspendedKindPod=false on empty Pending KindPod CR with no snapshots and no Kueue Workload")
		}
	})
}

func TestV012Round12KindPodSucceededImmediateGCAndTombstonesAndStaleActivePod(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 6, 30, 0, 0, time.UTC)
	crCreated := metav1.NewTime(curNow.Add(-20 * time.Minute))

	// 1. PodSucceeded KindPod emits Completed: true in collectDesiredMigrations and reconcileWorkloads
	// transitions Hibernaut to "Completed" and garbage-collects snapshots immediately (without waiting 60s),
	// even when status.activePod still references an earlier preempted Pod name!
	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	gcsCli := newTestGCSClientForController(t, srv.URL, "kp-done-bkt")
	idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
		ContentUID:    "abcd-snap-kp-done-1",
		Namespace:     "ml",
		ContainerName: "trainer",
		ChunkSize:     64 * 1024,
		TotalBytes:    16,
		TotalChunks:   2,
		CreatedAt:     curNow.Add(-15 * time.Minute),
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 8},
			{RelPath: "pstree.img", Size: 8},
		},
	})
	objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("abcd-snap-kp-done-1", "trainer"), idxBytes)
	objs.Store("hibernaut/ns/ml/abcd-snap-kp-done-1/trainer/pages-1.img.chunk0", []byte("chunk"))

	isFalse := false
	succeededReplacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-worker-0-replacement",
			Namespace:         "ml",
			UID:               types.UID("uid-pg-replacement"),
			CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
			Labels: map[string]string{
				workload.LabelEnabled:                 "true",
				workload.LabelKueuePodGroupName:       "train-pg",
				workload.LabelKueuePodGroupTotalCount: "1",
				workload.LabelReplicaIndex:            "0",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "kueue.x-k8s.io/v1beta2",
				Kind:       "Workload",
				Name:       "pod-train-pg-1a2b3",
				UID:        "uid-kueue-wl-train-pg",
				Controller: &isFalse,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "gpu-node-2",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   0,
						FinishedAt: metav1.NewTime(curNow.Add(-10 * time.Second)),
					},
				},
			}},
		},
	}
	target, ok := workload.ResolvePodTarget(succeededReplacementPod)
	if !ok {
		t.Fatalf("ResolvePodTarget failed on succeededReplacementPod")
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       target.HibernautName,
				"namespace":  "ml",
				"uid":        "uid-sm-kp-done",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "pg-worker-0-old-preempted",
				"logicalKey":   target.LogicalKey,
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"activePod":      succeededReplacementPod.Name,
				"containerName":  "trainer",
				"lastSnapshotID": "abcd-snap-kp-done-1",
				"snapshotBucket": "kp-done-bkt",
			},
		},
	}
	sm.SetCreationTimestamp(crCreated)

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, sm)
	k8s := k8sfake.NewSimpleClientset(succeededReplacementPod)
	ctrl := &Controller{
		clientset: k8s,
		dynClient: dyn,
		gcsClient: gcsCli,
		nowFn:     func() time.Time { return curNow },
		log:       logr.Discard(),
	}

	// Verify succeededPodForMigration matches the replacement Pod despite stale status.activePod.
	if gotPod := ctrl.succeededPodForMigration(ctx, sm, workload.KindPod, "pg-worker-0-old-preempted", ""); gotPod != succeededReplacementPod.Name {
		t.Fatalf("succeededPodForMigration with stale status.activePod = %q, want %q", gotPod, succeededReplacementPod.Name)
	}

	desired, complete, err := ctrl.collectDesiredMigrations(ctx)
	if err != nil || !complete {
		t.Fatalf("collectDesiredMigrations: complete=%v err=%v", complete, err)
	}
	dm, exists := desired["ml/"+target.HibernautName]
	if !exists || !dm.Completed {
		t.Fatalf("expected Completed: true desired entry for PodSucceeded KindPod, got exists=%v dm=%+v", exists, dm)
	}

	ctrl.reconcileWorkloads(ctx)
	gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Hibernaut after reconcileWorkloads: %v", err)
	}
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	gotCleaned, _, _ := unstructured.NestedBool(gotSM.Object, "status", "gcCleanedUp")
	if gotPhase != "Completed" || !gotCleaned || deleteCalls.Load() == 0 {
		t.Fatalf("expected immediate Completed transition and snapshot GC, got phase=%q gcCleanedUp=%v deleteCalls=%d",
			gotPhase, gotCleaned, deleteCalls.Load())
	}

	// 2. recordParentTombstone on a deleted PodSucceeded KindPod MUST record completion so <60s Pod cleanup
	// never preserves snapshots on a cross-cluster CR.
	ctrlTomb := &Controller{
		nowFn: func() time.Time { return curNow },
		log:   logr.Discard(),
	}
	ctrlTomb.recordParentTombstone(workload.KindPod, succeededReplacementPod)
	ccSM := sm.DeepCopy()
	_ = unstructured.SetNestedField(ccSM.Object, "Suspended", "status", "phase")
	_ = unstructured.SetNestedField(ccSM.Object, true, "status", "crossCluster")
	if preserve, why := ctrlTomb.shouldPreserveSnapshotsOnDelete(ctx, ccSM); preserve || why == "" {
		t.Fatalf("expected Pod tombstone to prevent preserving completed KindPod snapshots, got preserve=%v why=%q", preserve, why)
	}
}

func TestV012Round12CustomCRDKindPodPendingRelaxationAndAccelFallback(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 7, 0, 0, 0, time.UTC)
	unschedSince := metav1.NewTime(curNow.Add(-10 * time.Minute))
	isCtrl := true

	mkPendingKindPod := func(name string, withController bool, hardNodeTerm corev1.NodeSelectorRequirement) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ml",
				UID:       types.UID("uid-" + name),
				Labels: map[string]string{
					workload.LabelEnabled:   "true",
					workload.LabelMigration: "custom-crd-worker-0",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:   "custom-crd-worker-0",
					workload.AnnotationMigrationName: "custom-crd-worker-0",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer"}},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{hardNodeTerm},
							}},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: unschedSince,
				}},
			},
		}
		if withController {
			p.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: "training.example.com/v1",
				Kind:       "CustomBatchRun",
				Name:       "run-1",
				UID:        "uid-custom-run-1",
				Controller: &isCtrl,
			}}
		}
		return p
	}

	// 1. Custom-CRD-owned KindPod stuck Pending on relaxable hostname anti-affinity MUST be recreated,
	// whereas an ownerless KindPod MUST NOT be deleted and MUST emit PendingPodNotRecreated.
	t.Run("anti_affinity_relaxation_recreates_custom_crd_kindpod_and_warns_ownerless", func(t *testing.T) {
		ownedPod := mkPendingKindPod("crd-aa-pod", true, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"transient-failed-node-1"},
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "custom-crd-worker-0", "namespace": "ml", "uid": "uid-sm-aa-1"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "crd-aa-pod"},
				"status": map[string]interface{}{
					"phase":              "Migrating",
					"failedRestoreNodes": []interface{}{"transient-failed-node-1"},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset(ownedPod)
		ctrl := &Controller{
			clientset:              k8s,
			dynClient:              dyn,
			antiAffinityRelaxAfter: 30 * time.Second,
			nowFn:                  func() time.Time { return curNow },
			log:                    logr.Discard(),
		}
		dm := desiredMigration{Namespace: "ml", Name: "custom-crd-worker-0", WorkloadKind: workload.KindPod}
		updated := ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		relaxed, _, _ := unstructured.NestedBool(updated.Object, "status", "antiAffinityRelaxed")
		if !relaxed {
			t.Fatalf("expected status.antiAffinityRelaxed=true for custom-CRD KindPod")
		}
		if _, err := k8s.CoreV1().Pods("ml").Get(ctx, ownedPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected custom-CRD-owned stuck Pending KindPod to be deleted for recreation, err=%v", err)
		}

		// Ownerless KindPod must NOT be deleted and must emit PendingPodNotRecreated.
		ownerlessPod := mkPendingKindPod("bare-aa-pod", false, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"transient-failed-node-1"},
		})
		smBare := sm.DeepCopy()
		dynBare := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smBare)
		k8sBare := k8sfake.NewSimpleClientset(ownerlessPod)
		ctrlBare := &Controller{
			clientset:              k8sBare,
			dynClient:              dynBare,
			antiAffinityRelaxAfter: 30 * time.Second,
			nowFn:                  func() time.Time { return curNow },
			log:                    logr.Discard(),
		}
		ctrlBare.checkPendingAntiAffinityRelaxation(ctx, smBare, dm)
		if _, err := k8sBare.CoreV1().Pods("ml").Get(ctx, ownerlessPod.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected ownerless KindPod to remain intact, got err=%v", err)
		}
		evs, _ := k8sBare.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		sawWarn := false
		for _, ev := range evs.Items {
			if ev.Reason == reasonPendingPodNotRecreated {
				sawWarn = true
			}
		}
		if !sawWarn {
			t.Fatalf("expected %s Warning Event on ownerless KindPod", reasonPendingPodNotRecreated)
		}
	})

	// 2. Custom-CRD-owned KindPod stuck Pending on incompatibleAccelerators MUST trigger fallback + recreation,
	// whereas an ownerless KindPod MUST NOT be deleted and MUST emit PendingPodNotRecreated.
	t.Run("incompatible_accelerator_fallback_recreates_custom_crd_kindpod", func(t *testing.T) {
		ownedAccelPod := mkPendingKindPod("crd-accel-pod", true, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"nvidia-l4"},
		})
		ownedAccelPod.Annotations[annRestoreFrom] = "abcd-snap-acc-1"
		smAccel := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "custom-crd-worker-0", "namespace": "ml", "uid": "uid-sm-acc-1"},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   "crd-accel-pod",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                    "Migrating",
					"lastSnapshotID":           "abcd-snap-acc-1",
					"incompatibleAccelerators": []interface{}{"nvidia-l4"},
				},
			},
		}
		dynAccel := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smAccel)
		k8sAccel := k8sfake.NewSimpleClientset(ownedAccelPod)
		ctrlAccel := &Controller{
			clientset:                       k8sAccel,
			dynClient:                       dynAccel,
			incompatibleAccelPendingTimeout: time.Minute,
			nowFn:                           func() time.Time { return curNow },
			log:                             logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "custom-crd-worker-0",
			WorkloadKind:   workload.KindPod,
			FallbackPolicy: workload.FallbackColdRestart,
		}
		updated := ctrlAccel.checkPendingIncompatibleAcceleratorFallback(ctx, smAccel, dm)
		gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
		if gotPhase != "Migrating (ColdRestart)" {
			t.Fatalf("expected phase=\"Migrating (ColdRestart)\" for custom-CRD KindPod incompatible-accel fallback, got %q", gotPhase)
		}
		if _, err := k8sAccel.CoreV1().Pods("ml").Get(ctx, ownedAccelPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected custom-CRD-owned stuck Pending KindPod to be deleted for ColdRestart recreation, err=%v", err)
		}

		bareAccelPod := mkPendingKindPod("bare-accel-pod", false, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"nvidia-l4"},
		})
		bareAccelPod.Annotations[annRestoreFrom] = "abcd-snap-acc-1"
		smBareAcc := smAccel.DeepCopy()
		dynBareAcc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smBareAcc)
		k8sBareAcc := k8sfake.NewSimpleClientset(bareAccelPod)
		ctrlBareAcc := &Controller{
			clientset:                       k8sBareAcc,
			dynClient:                       dynBareAcc,
			incompatibleAccelPendingTimeout: time.Minute,
			nowFn:                           func() time.Time { return curNow },
			log:                             logr.Discard(),
		}
		ctrlBareAcc.checkPendingIncompatibleAcceleratorFallback(ctx, smBareAcc, dm)
		if _, err := k8sBareAcc.CoreV1().Pods("ml").Get(ctx, bareAccelPod.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected ownerless KindPod on incompatibleAccelerators to remain intact, err=%v", err)
		}
	})
}

func TestV012Round12RecordSnapshotGCScopedAndSameSecondKindPodReuse(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 8, 15, 5, 450_000_000, time.UTC)

	// 1. recordSnapshotGCScoped authorizes a node that just disowned/deleted its Pod, updates
	// gcDeletedSnapshots/gcReclaimedBytes/message without polluting targetNode or lastTransitionTime,
	// is idempotent on retries, and rejects foreign uninvolved nodes (403 Forbidden).
	t.Run("recordSnapshotGCScoped_post_disown_and_foreign_node_confinement", func(t *testing.T) {
		origLTT := "2026-11-27T08:10:00Z"
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "age-gc-job",
					"namespace":   "ml",
					"uid":         "uid-sm-rec-gc",
					"annotations": map[string]interface{}{annExpiredSnapshotID: "abcd-snap-expired-prev"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "age-gc-job"},
				"status": map[string]interface{}{
					"phase":              "Migrating (ColdRestart)",
					"currentNode":        "",
					"targetNode":         "",
					"lastTransitionTime": origLTT,
					"message":            "ColdRestart from step 0",
				},
			},
		}
		isCtrl := true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "age-gc-pod-1",
				Namespace:   "ml",
				UID:         "uid-age-gc-pod-1",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "age-gc-job"},
				Annotations: map[string]string{annRestoreFrom: "abcd-snap-expired-prev"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "age-gc-job",
					UID:                "uid-job-1",
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset(pod)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Disown and delete the Pod on node-a (just as handleRestoreAttemptFailure does).
		if _, err := ctrl.disownPodScoped(ctx, "node-a", "ml", pod.Name, string(pod.UID), true); err != nil {
			t.Fatalf("disownPodScoped: %v", err)
		}

		// Foreign node-evil MUST be rejected.
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-evil", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden error for foreign node-evil, got %v", err)
		}

		// Authorized node-a MUST succeed even though pod is gone and currentNode/targetNode are empty,
		// without modifying targetNode or lastTransitionTime.
		skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
			Reason:         "[GC: deleted 1 expired snapshot(s) abcd-snap-expired-prev (3 objects, 0.0 MiB)]",
		})
		if err != nil || skipped {
			t.Fatalf("recordSnapshotGCScoped(node-a) = (skipped=%v, err=%v), want (false, nil)", skipped, err)
		}
		// Duplicate replay MUST be idempotent (skipped=true, count stays 1).
		skipped2, err2 := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "age-gc-job",
			SnapshotIDs:    []string{"abcd-snap-expired-prev"},
			DeletedObjects: 3,
			ReclaimedBytes: 4096,
		})
		if err2 != nil || !skipped2 {
			t.Fatalf("expected duplicate replay skipped=true, got (skipped=%v, err=%v)", skipped2, err2)
		}

		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "age-gc-job", metav1.GetOptions{})
		gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
		gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
		gotTarget, _, _ := unstructured.NestedString(gotSM.Object, "status", "targetNode")
		gotLTT, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastTransitionTime")
		if gotDel != 1 || gotBytes != 4096 || gotTarget != "" || gotLTT != origLTT {
			t.Fatalf("unexpected status after recordSnapshotGCScoped: del=%d bytes=%d targetNode=%q ltt=%q (want 1, 4096, \"\", %q)",
				gotDel, gotBytes, gotTarget, gotLTT, origLTT)
		}
	})

	// 2. Same-second KindPod Run #1 completion (c.now() with sub-second nanos) followed by Run #2
	// creation (kube-apiserver RFC3339 whole-second CreationTimestamp) MUST NOT poison Run #2!
	t.Run("same_second_kindpod_recreation_clears_prior_completion_tombstone", func(t *testing.T) {
		sameSecRFC := metav1.NewTime(curNow.Truncate(time.Second))
		run2Pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0-run2",
				Namespace:         "ml",
				UID:               "uid-pg-run2",
				CreationTimestamp: sameSecRFC,
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "fast-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
			},
			Spec:   corev1.PodSpec{NodeName: "gpu-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		target, ok := workload.ResolvePodTarget(run2Pod)
		if !ok {
			t.Fatalf("ResolvePodTarget failed")
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:              "HibernautList",
			jobSetGVR:                 "JobSetList",
			pyTorchJobGVR:             "PyTorchJobList",
			kueueWorkloadV1Beta2GVR:   "WorkloadList",
			kueueWorkloadV1Beta1GVR:   "WorkloadList",
			kueueLocalQueueV1Beta2GVR: "LocalQueueList",
			kueueLocalQueueV1Beta1GVR: "LocalQueueList",
		})
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(run2Pod),
			dynClient:             dyn,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		// Run #1 completed at curNow (08:15:05.450Z).
		ctrl.rememberKindPodCompletion("ml", target.HibernautName, "", curNow)

		// Run #2 reconciles in the same second (CR created with RFC3339-truncated 08:15:05Z).
		ctrl.reconcileWorkloads(ctx)
		run2SM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Run #2 Hibernaut: %v", err)
		}
		run2SM.SetCreationTimestamp(sameSecRFC)
		_ = unstructured.SetNestedField(run2SM.Object, "Suspended", "status", "phase")
		_ = unstructured.SetNestedField(run2SM.Object, true, "status", "kueueEvicted")
		_ = unstructured.SetNestedField(run2SM.Object, "abcd-snap-run2-1", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(run2SM.Object, curNow.Format(time.RFC3339), "status", "lastTransitionTime")

		if done, why := ctrl.hibernautWorkloadCompleted(ctx, run2SM); done {
			t.Fatalf("Run #2 falsely marked completed by Run #1 tombstone: %q", why)
		}
		if !ctrl.shouldRetainSuspendedKindPod(ctx, run2SM, curNow.Add(5*time.Minute)) {
			t.Fatalf("expected Run #2 Suspended KindPod to be retained without false tombstone expiry")
		}
	})
}

func TestV012Round13KindPodCompletionSafetyKueueOwnerRefAndSecondBoundary(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 10, 10, 0, 0, time.UTC)
	isFalse := false

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	kueueWLRef := metav1.OwnerReference{
		APIVersion: "kueue.x-k8s.io/v1beta2",
		Kind:       "Workload",
		Name:       "pod-r13-pg-4f2a1",
		UID:        "uid-kueue-wl-r13",
		Controller: &isFalse,
	}

	// 1. Uninjected Pods must never trigger completion GC, succeededPodForMigration, or tombstones.
	t.Run("uninjected_pod_never_triggers_completion_or_tombstone", func(t *testing.T) {
		uninjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-uninjected-0",
				Namespace:         "ml",
				UID:               "uid-pg-uninjected",
				CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "r13-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-time.Minute))}},
				}},
			},
		}
		target, ok := workload.ResolvePodTarget(uninjected)
		if !ok {
			t.Fatalf("ResolvePodTarget failed")
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml", "uid": "uid-sm-uninj"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pg-active", "logicalKey": target.LogicalKey},
				"status":     map[string]interface{}{"phase": "Suspended", "kueueEvicted": true, "lastSnapshotID": "abcd-snap-keep"},
			},
		}
		sm.SetCreationTimestamp(metav1.NewTime(curNow.Add(-10 * time.Minute)))
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(uninjected),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		desired, complete, err := ctrl.collectDesiredMigrations(ctx)
		if err != nil || !complete {
			t.Fatalf("collectDesiredMigrations: complete=%v err=%v", complete, err)
		}
		if _, found := desired["ml/"+target.HibernautName]; found {
			t.Fatalf("uninjected Pod must not produce a Completed desired entry")
		}
		if got := ctrl.succeededPodForMigration(ctx, sm, workload.KindPod, "pg-active", ""); got != "" {
			t.Fatalf("uninjected Pod must not match succeededPodForMigration, got %q", got)
		}
		ctrl.recordParentTombstone(workload.KindPod, uninjected)
		if ctrl.completedKindPodRemembered("ml", target.HibernautName, "", sm.GetCreationTimestamp().Time) {
			t.Fatalf("uninjected Pod must not record completion tombstone")
		}
	})

	// 2. Non-controller Kueue Workload OwnerReferences on PodGroup Pods must be ignored by kindPodEffectiveOwnerUID
	// across live & succeeded reconcile loops, and must never trigger disownAndDeletePod on controllerless KindPod Pods.
	t.Run("podgroup_non_controller_kueue_ownerref_consistency_and_no_disown", func(t *testing.T) {
		pgLive := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0",
				Namespace:         "ml",
				UID:               "uid-pg-worker-0",
				CreationTimestamp: metav1.NewTime(curNow.Add(-10 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "r13-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				Annotations:     map[string]string{"hibernaut.gke.io/injected": "true"},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec:   corev1.PodSpec{NodeName: "dead-gpu-node", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if gotUID := kindPodEffectiveOwnerUID(pgLive); gotUID != "" {
			t.Fatalf("kindPodEffectiveOwnerUID on PodGroup Pod with non-controller Kueue Workload OwnerRef = %q, want empty", gotUID)
		}
		customNonCtrlPod := pgLive.DeepCopy()
		customNonCtrlPod.OwnerReferences = []metav1.OwnerReference{
			kueueWLRef,
			{APIVersion: "custom.example.io/v1", Kind: "TrainerGroup", Name: "tg-1", UID: "uid-tg-1", Controller: &isFalse},
		}
		if gotUID := kindPodEffectiveOwnerUID(customNonCtrlPod); gotUID != "uid-tg-1" {
			t.Fatalf("kindPodEffectiveOwnerUID with Kueue + custom OwnerRef = %q, want uid-tg-1", gotUID)
		}

		target, _ := workload.ResolvePodTarget(pgLive)
		deadNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "dead-gpu-node"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionUnknown,
					LastTransitionTime: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				}},
			},
		}
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "r13-bkt")
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "abcd-snap-pg-1",
			ContainerName: "trainer",
			Namespace:     "ml",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     curNow.Add(-5 * time.Minute),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("abcd-snap-pg-1", "trainer"), idxBytes)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		k8s := k8sfake.NewSimpleClientset(pgLive, deadNode)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.reconcileWorkloads(ctx)
		smLive, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut: %v", err)
		}
		if gotOwnerAnn := smLive.GetAnnotations()[annOwnerUID]; gotOwnerAnn != "" {
			t.Fatalf("PodGroup Pod with Kueue non-controller OwnerRef must not stamp annOwnerUID, got %q", gotOwnerAnn)
		}

		// Verify reconcileInterruptedOrSupersededSnapshots (Migrating source-pod cleanup) and reconcileDeadNodePods
		// do NOT disown or delete pgLive despite len(pgLive.OwnerReferences) > 0 (Kueue Workload OwnerRef)!
		_ = unstructured.SetNestedField(smLive.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(smLive.Object, pgLive.Name, "status", "activePod")
		_ = unstructured.SetNestedField(smLive.Object, "abcd-snap-pg-1", "status", "lastSnapshotID")
		smLive, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})
		ctrl.lastManagedPods = []corev1.Pod{*pgLive}
		dmLive := desiredMigration{Namespace: "ml", Name: target.HibernautName, WorkloadKind: workload.KindPod, WorkloadName: pgLive.Name}
		ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smLive, dmLive)
		ctrl.reconcileDeadNodePods(ctx, map[string]desiredMigration{"ml/" + target.HibernautName: dmLive})

		stillLivePod, gErr := k8s.CoreV1().Pods("ml").Get(ctx, pgLive.Name, metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("PodGroup Pod was erroneously deleted by controller disown path: %v", gErr)
		}
		if len(stillLivePod.OwnerReferences) != 1 || stillLivePod.OwnerReferences[0].UID != kueueWLRef.UID {
			t.Fatalf("Kueue non-controller Workload OwnerReference was stripped: %+v", stillLivePod.OwnerReferences)
		}

		// Transition pgLive to PodSucceeded -> must complete cleanly with zero annOwnerUID mismatch.
		stillLivePod.Status.Phase = corev1.PodSucceeded
		stillLivePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "trainer",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(5 * time.Second))}},
		}}
		_, _ = k8s.CoreV1().Pods("ml").UpdateStatus(ctx, stillLivePod, metav1.UpdateOptions{})
		_ = unstructured.SetNestedField(smLive.Object, "Resumed", "status", "phase")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})
		desiredDone, _, _ := ctrl.collectDesiredMigrations(ctx)
		if !desiredDone["ml/"+target.HibernautName].Completed {
			t.Fatalf("expected PodSucceeded PodGroup Pod with Kueue Workload OwnerRef to emit Completed: true")
		}
	})

	// 3. Prior Succeeded Pods left in the namespace must NEVER complete a newer checkpoint or unfinished Kueue Workload.
	t.Run("prior_succeeded_pod_guards_activePod_newer_checkpoint_and_unfinished_kueue_workload", func(t *testing.T) {
		priorPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0-run1",
				Namespace:         "ml",
				UID:               "uid-pg-run1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-8 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "guard-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				Annotations:     map[string]string{"hibernaut.gke.io/injected": "true"},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-5 * time.Minute))}},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(priorPod)
		mkSM := func(status map[string]interface{}) *unstructured.Unstructured {
			u := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      target.HibernautName,
						"namespace": "ml",
						"uid":       "uid-sm-guard",
						"labels":    map[string]interface{}{workload.LabelKueuePodGroupName: "guard-pg"},
					},
					"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pg-worker-0-run2", "logicalKey": target.LogicalKey},
					"status": status,
				},
			}
			u.SetCreationTimestamp(metav1.NewTime(curNow.Add(-10 * time.Minute)))
			return u
		}

		// (a) activePod != priorPod.Name
		smActiveMismatch := mkSM(map[string]interface{}{
			"phase":          "Suspended",
			"activePod":      "pg-worker-0-run2",
			"lastSnapshotID": "abcd-snap-r2",
		})
		dynA := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smActiveMismatch)
		ctrlA := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynA, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desA, _, _ := ctrlA.collectDesiredMigrations(ctx)
		if _, found := desA["ml/"+target.HibernautName]; found {
			t.Fatalf("(a) prior Succeeded Pod must not complete existingSM when status.activePod != p.Name")
		}
		if got := ctrlA.succeededPodForMigration(ctx, smActiveMismatch, workload.KindPod, "pg-worker-0-run2", ""); got != "" {
			t.Fatalf("(a) succeededPodForMigration matched mismatched activePod: %q", got)
		}

		// (b) Newer lastSnapshotCreatedAt / lastTransitionTime on Suspended/Migrating CR with empty activePod
		smNewerSnap := mkSM(map[string]interface{}{
			"phase":                 "Suspended",
			"kueueEvicted":          true,
			"lastSnapshotID":        "abcd-snap-r2-new",
			"lastSnapshotCreatedAt": curNow.Add(-1 * time.Minute).Format(time.RFC3339),
			"lastTransitionTime":    curNow.Add(-1 * time.Minute).Format(time.RFC3339),
		})
		dynB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smNewerSnap)
		ctrlB := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynB, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desB, _, _ := ctrlB.collectDesiredMigrations(ctx)
		if _, found := desB["ml/"+target.HibernautName]; found {
			t.Fatalf("(b) prior Succeeded Pod finished before lastSnapshotCreatedAt must not complete existingSM")
		}
		if got := ctrlB.succeededPodForMigration(ctx, smNewerSnap, workload.KindPod, "pg-worker-0-run2", ""); got != "" {
			t.Fatalf("(b) succeededPodForMigration matched Pod older than lastSnapshotCreatedAt: %q", got)
		}

		// (c) Unfinished Kueue Workload exists for existingSM
		smWithUnfinishedWL := mkSM(map[string]interface{}{
			"phase":                 "Resumed",
			"activePod":             priorPod.Name,
			"lastSnapshotID":        "abcd-snap-r1",
			"lastSnapshotCreatedAt": curNow.Add(-9 * time.Minute).Format(time.RFC3339),
		})
		unfinishedWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-guard-pg-12345",
					"namespace": "ml",
					"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "unknown"},
				},
				"status": map[string]interface{}{"conditions": []interface{}{}},
			},
		}
		dynC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smWithUnfinishedWL, unfinishedWL)
		ctrlC := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynC, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desC, _, _ := ctrlC.collectDesiredMigrations(ctx)
		if _, found := desC["ml/"+target.HibernautName]; found {
			t.Fatalf("(c) Succeeded Pod must not complete existingSM while Kueue Workload is still unfinished")
		}
		if got := ctrlC.succeededPodForMigration(ctx, smWithUnfinishedWL, workload.KindPod, priorPod.Name, ""); got != "" {
			t.Fatalf("(c) succeededPodForMigration matched while Kueue Workload is unfinished: %q", got)
		}
	})

	// 4. Second-boundary CR creation (10:00:01Z vs 10:00:00Z), UpdateFunc resync guard, and post-Completed reset.
	t.Run("second_boundary_cr_creation_and_post_completed_reset", func(t *testing.T) {
		podT0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
		crT1 := time.Date(2026, 11, 27, 10, 0, 1, 0, time.UTC)
		secPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sec-pod-1",
				Namespace:         "ml",
				UID:               "uid-sec-pod-1",
				CreationTimestamp: metav1.NewTime(podT0),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "sec-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v1"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-10 * time.Second))}},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(secPod)
		secSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml", "uid": "uid-sm-sec", "finalizers": []interface{}{gcFinalizer}},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        secPod.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     workload.ComputePodSpecFingerprint(workload.KindPod, &secPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Resumed",
					"activePodUID": string(secPod.UID),
				},
			},
		}
		secSM.SetCreationTimestamp(metav1.NewTime(crT1))

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, secSM)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(secPod),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		if got := ctrl.succeededPodForMigration(ctx, secSM, workload.KindPod, secPod.Name, ""); got != secPod.Name {
			t.Fatalf("second-boundary CR (10:00:01Z vs 10:00:00Z with matching activePodUID) rejected by succeededPodForMigration: got %q", got)
		}
		desSec, _, _ := ctrl.collectDesiredMigrations(ctx)
		if !desSec["ml/"+target.HibernautName].Completed {
			t.Fatalf("second-boundary CR rejected by collectDesiredMigrations")
		}
		ctrl.recordParentTombstone(workload.KindPod, secPod)
		if !ctrl.completedKindPodRemembered("ml", target.HibernautName, "", crT1) {
			t.Fatalf("rememberKindPodCompletion failed to clamp podCreated >= crCreated (10:00:01Z)")
		}

		// Transition secSM to Completed and admit a new KindPod run (sec-pod-2 with updated image pytorch:v2) via mutatePod:
		// must reset Completed status cleanly instead of bypassing on specFingerprint mismatch or leaving phase=Completed!
		ctrl.reconcileWorkloads(ctx)
		newRunPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "sec-pod-2",
				Namespace:   "ml",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "sec-key"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch:v2",
					Command: []string{"python", "train.py"},
				}},
			},
		}
		rawPod, _ := json.Marshal(newRunPod)
		admResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-sec-pod-2",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !admResp.Allowed || len(admResp.Patch) == 0 || strings.Contains(string(admResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected post-Completed KindPod run to reset CR and inject cleanly, got allowed=%v patch=%s", admResp.Allowed, string(admResp.Patch))
		}
		refreshedSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get refreshed Hibernaut after post-Completed admission: %v", err)
		}
		refPhase, _, _ := unstructured.NestedString(refreshedSM.Object, "status", "phase")
		if refPhase != "Pending" {
			t.Fatalf("expected refreshed Hibernaut phase=Pending after post-Completed run, got %q", refPhase)
		}
	})
}

func TestV012Round13ReconcileGCExternalFinalizerAndUpdateConflictSafety(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 11, 0, 0, 0, time.UTC)

	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	defer srv.Close()
	gcsCli := newTestGCSClientForController(t, srv.URL, "ext-fin-bkt")
	snapID := workload.FormatShardedSnapshotID("mk-pod", curNow.Add(-2*time.Hour))
	idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
		ContentUID:    snapID,
		ContainerName: "trainer",
		Namespace:     "ml",
		ChunkSize:     64 * 1024,
		TotalBytes:    16,
		TotalChunks:   2,
		CreatedAt:     curNow.Add(-2 * time.Hour),
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 8},
			{RelPath: "pstree.img", Size: 8},
		},
	})
	objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
	objs.Store("hibernaut/ns/ml/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk"))

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "mk-kindpod-cr",
				"namespace":  "ml",
				"uid":        "uid-mk-kindpod-cr",
				"finalizers": []interface{}{gcFinalizer, "external.audit.io/hold"},
			},
			"spec": map[string]interface{}{
				"workloadKind":         workload.KindPod,
				"workloadName":         "mk-pod-0",
				"logicalKey":           "ml/mk-kindpod-cr",
				"prebuiltWorkloadName": "wl-mk-pod-0",
			},
			"status": map[string]interface{}{
				"phase":          "Suspended",
				"kueueEvicted":   true,
				"crossCluster":   true,
				"containerName":  "trainer",
				"lastSnapshotID": snapID,
				"snapshotBucket": "ext-fin-bkt",
			},
		},
	}
	sm.SetCreationTimestamp(metav1.NewTime(curNow.Add(-3 * time.Hour)))

	var failFinalizerUpdate atomic.Bool
	var crDeleteCalls atomic.Int32
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, sm)
	dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "" && failFinalizerUpdate.Load() {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "mk-kindpod-cr", errors.New("simulated 409 on finalizer removal"))
		}
		return false, nil, nil
	})
	dyn.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		crDeleteCalls.Add(1)
		// Simulate real Kubernetes apiserver finalizer semantics: Delete sets DeletionTimestamp
		// instead of removing the object when an external finalizer remains.
		cur, err := dyn.Tracker().Get(hibernautGVR, "ml", "mk-kindpod-cr")
		if err == nil {
			if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
				cp := u.DeepCopy()
				delTS := metav1.NewTime(curNow)
				cp.SetDeletionTimestamp(&delTS)
				_ = dyn.Tracker().Update(hibernautGVR, cp, "ml")
				return true, nil, nil
			}
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:             k8sfake.NewSimpleClientset(),
		dynClient:             dyn,
		gcsClient:             gcsCli,
		localBucket:           "ext-fin-bkt",
		stateBucketExplicit:   true,
		storageURI:            "gs://ext-fin-bkt/hibernaut",
		orphanSweepGraceSec:   600,
		suspendedPodRetention: time.Minute,
		missingDesiredPasses:  map[string]int{"ml/mk-kindpod-cr": 3},
		missingDesiredSince:   map[string]time.Time{"ml/mk-kindpod-cr": curNow.Add(-5 * time.Minute)},
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}

	// Pass 1: finalizer Update returns 409 Conflict -> MUST NOT call Delete!
	failFinalizerUpdate.Store(true)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if crDeleteCalls.Load() != 0 {
		t.Fatalf("expected 0 Delete calls when stripping gcFinalizer fails with 409, got %d", crDeleteCalls.Load())
	}

	// Pass 2: finalizer Update succeeds (leaving external.audit.io/hold) and Delete sets DeletionTimestamp != nil.
	failFinalizerUpdate.Store(false)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	afterPass2, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "mk-kindpod-cr", metav1.GetOptions{})
	if err != nil || afterPass2.GetDeletionTimestamp() == nil {
		t.Fatalf("expected CR retained by external finalizer with DeletionTimestamp != nil, err=%v", err)
	}

	// Pass 3: CR has DeletionTimestamp != nil and ONLY external finalizer -> MUST skip storage GC completely!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if deleteCalls.Load() != 0 {
		t.Fatalf("preserved MultiKueue KindPod snapshot was destructively GC'd due to external finalizer keeping DeletionTimestamp != nil (deleteCalls=%d)", deleteCalls.Load())
	}
	ws, wsErr := gcsCli.LoadWorkloadState(ctx, "ml/mk-kindpod-cr")
	if wsErr != nil || ws == nil || ws.LastSnapshotID != snapID {
		t.Fatalf("expected preserved MultiKueue WorkloadState intact in storage, got ws=%+v err=%v", ws, wsErr)
	}
}

func TestV012Round13RecordSnapshotGC2ReplicaHAAndFencedConfinement(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 11, 30, 0, 0, time.UTC)
	isCtrl := true

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "ha-gc-job",
				"namespace":   "ml",
				"uid":         "uid-ha-gc-job",
				"annotations": map[string]interface{}{annExpiredSnapshotID: "abcd-snap-node-a-1"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "ha-gc-job"},
			"status": map[string]interface{}{
				"phase":              "Migrating (ColdRestart)",
				"gcReclaimedBytes":   int64(math.MaxInt64 - 100),
				"gcDeletedSnapshots": int64(2),
				"message":            strings.Repeat("x", 4050),
			},
		},
	}
	podNodeA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ha-gc-pod-a",
			Namespace:   "ml",
			UID:         "uid-ha-gc-pod-a",
			Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ha-gc-job"},
			Annotations: map[string]string{annRestoreFrom: "abcd-snap-node-a-1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "ha-gc-job", UID: "uid-job-ha",
				Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	k8s := k8sfake.NewSimpleClientset(podNodeA)

	// Replica 0 handles disownPodScoped; Replica 1 (empty in-memory maps!) handles recordSnapshotGCScoped.
	ctrlReplica0 := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
	ctrlReplica1 := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

	if _, err := ctrlReplica0.disownPodScoped(ctx, "node-a", "ml", podNodeA.Name, string(podNodeA.UID), true); err != nil {
		t.Fatalf("Replica 0 disownPodScoped: %v", err)
	}

	// Replica 1 must authorize node-a cleanly via CR annotation, ignore spoofed req.Reason, cap message <= 4096, and clamp int64 overflow.
	spoofReason := "SPOOFED_CALLER_REASON_" + strings.Repeat("Z", 8192)
	skipped, err := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
		PodNamespace:   "ml",
		PodName:        podNodeA.Name,
		ExpectedPodUID: string(podNodeA.UID),
		HibernautName:  "ha-gc-job",
		SnapshotIDs:    []string{"abcd-snap-node-a-1"},
		DeletedObjects: 5,
		ReclaimedBytes: 4096,
		Reason:         spoofReason,
	})
	if err != nil || skipped {
		t.Fatalf("Replica 1 recordSnapshotGCScoped(node-a) = (skipped=%v, err=%v), want (false, nil)", skipped, err)
	}

	gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ha-gc-job", metav1.GetOptions{})
	gotMsg, _, _ := unstructured.NestedString(gotSM.Object, "status", "message")
	gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
	gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
	if strings.Contains(gotMsg, "SPOOFED_CALLER_REASON") || !strings.Contains(gotMsg, "[GC: deleted 1 snapshot(s) abcd-snap-node-a-1") {
		t.Fatalf("expected server-synthesized GC note ignoring caller Reason, got %q", gotMsg)
	}
	if len(gotMsg) > maxHibernautStatusMsgLen {
		t.Fatalf("status.message length = %d, want <= %d", len(gotMsg), maxHibernautStatusMsgLen)
	}
	if gotBytes != math.MaxInt64 || gotDel != 3 {
		t.Fatalf("expected clamped MaxInt64 bytes and del=3, got bytes=%d del=%d", gotBytes, gotDel)
	}

	// Overwrite status.message and verify annRecordedGCSnapshots still deduplicates replay!
	_ = unstructured.SetNestedField(gotSM.Object, "Resumed cleanly", "status", "message")
	_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
	skippedReplay, replayErr := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
		PodNamespace:   "ml",
		HibernautName:  "ha-gc-job",
		SnapshotIDs:    []string{"abcd-snap-node-a-1"},
		DeletedObjects: 5,
		ReclaimedBytes: 4096,
	})
	if replayErr != nil || !skippedReplay {
		t.Fatalf("expected annRecordedGCSnapshots to deduplicate replay after status.message overwrite, got skipped=%v err=%v", skippedReplay, replayErr)
	}

	// Move Hibernaut CR to currentNode="node-b" with node-b's snapshots: fenced former node-a MUST be rejected
	// when attempting to forge synthetic IDs or record node-b's snapshots!
	ctrlReplica1.persistAuthorizedGCOnHibernaut(ctx, "ml", "ha-gc-job", "node-b", "abcd-snap-node-b-old")
	latestSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ha-gc-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(latestSM.Object, "node-b", "status", "currentNode")
	_ = unstructured.SetNestedField(latestSM.Object, "abcd-snap-node-b-live", "status", "lastSnapshotID")
	_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, latestSM, metav1.UpdateOptions{})

	for _, badSnap := range []string{"abcd-snap-forged-synthetic", "abcd-snap-node-b-old", "abcd-snap-node-b-live"} {
		if _, fErr := ctrlReplica1.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace:   "ml",
			HibernautName:  "ha-gc-job",
			SnapshotIDs:    []string{badSnap},
			DeletedObjects: 1,
			ReclaimedBytes: 1024,
		}); fErr == nil || !strings.Contains(fErr.Error(), "forbidden") {
			t.Fatalf("expected fenced former node-a to be forbidden for %q, got %v", badSnap, fErr)
		}
	}
}

func TestV012Round13ControllerParityFixes(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)

	// 1. hibernautRecordsKindPod returns authoritatively from synced lister without calling dynClient.Get on NotFound.
	smInAPIServerOnly := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "missing-in-lister", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod},
		},
	}
	var dynGetCalls atomic.Int32
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, smInAPIServerOnly)
	dyn.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		dynGetCalls.Add(1)
		return false, nil, nil
	})
	hibIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	syncedTrue := func() bool { return true }
	ctrl := &Controller{
		dynClient:               dyn,
		hibernautLister:         cache.NewGenericLister(hibIndexer, hibernautGVR.GroupResource()),
		hibernautInformerSynced: syncedTrue,
		nowFn:                   func() time.Time { return curNow },
		log:                     logr.Discard(),
	}
	ctrl.informersSynced.Store(true)
	if ctrl.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() != 0 {
		t.Fatalf("expected authoritative synced leader lister NotFound with 0 dynClient.Get calls, got calls=%d", dynGetCalls.Load())
	}
	ctrlStandby := &Controller{
		dynClient:                      dyn,
		standbyHibernautLister:         cache.NewGenericLister(hibIndexer, hibernautGVR.GroupResource()),
		standbyHibernautInformerSynced: syncedTrue,
		nowFn:                          func() time.Time { return curNow },
		log:                            logr.Discard(),
	}
	if ctrlStandby.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() != 0 {
		t.Fatalf("expected authoritative synced standby lister NotFound with 0 dynClient.Get calls, got calls=%d", dynGetCalls.Load())
	}
	ctrlUnsynced := &Controller{dynClient: dyn, log: logr.Discard()}
	if !ctrlUnsynced.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() == 0 {
		t.Fatalf("expected fallback dynClient.Get when listers are unsynced, calls=%d", dynGetCalls.Load())
	}

	// 2. isNodeDeletedOrConfirmedPreempted detects cloud.google.com/gke-spot-termination taint.
	spotTaintedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-term-node"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: "cloud.google.com/gke-spot-termination", Effect: corev1.TaintEffectNoSchedule}},
		},
	}
	ctrlNode := &Controller{clientset: k8sfake.NewSimpleClientset(spotTaintedNode), log: logr.Discard()}
	if !ctrlNode.isNodeDeletedOrConfirmedPreempted(ctx, "spot-term-node") {
		t.Fatalf("expected isNodeDeletedOrConfirmedPreempted=true for cloud.google.com/gke-spot-termination taint")
	}

	// 3. expireStaleSnapshotsIfNeeded: clears kueueEvicted on targeted-prevSnap ColdRestart AND preserves
	// coldRestartCount/preemptionCount within orphanGracePeriod when pod == nil without resetting the 24h clock!
	origEvictTS := curNow.Add(-90 * time.Minute).Format(time.RFC3339)
	smTargetedPrev := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "kp-exp-retain",
				"namespace":   "ml",
				"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                     "Suspended",
				"kueueEvicted":              true,
				"preemptionCount":           int64(2),
				"coldRestartCount":          int64(1),
				"lastSnapshotID":            "abcd-snap-fresh",
				"lastSnapshotCreatedAt":     curNow.Add(-10 * time.Minute).Format(time.RFC3339),
				"previousSnapshotID":        "abcd-snap-stale-prev",
				"previousSnapshotCreatedAt": curNow.Add(-2 * time.Hour).Format(time.RFC3339),
				"restoreTargetSnapshotID":   "abcd-snap-stale-prev",
				"lastTransitionTime":        origEvictTS,
			},
		},
	}
	dynExp := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, smTargetedPrev)
	ctrlExp := &Controller{
		dynClient:             dynExp,
		suspendedPodRetention: 24 * time.Hour,
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}
	updatedPrev, expired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smTargetedPrev, "ml", nil, nil, false)
	if !expired || updatedPrev == nil {
		t.Fatalf("expected targeted stale prevSnap to expire")
	}
	gotKE, _, _ := unstructured.NestedBool(updatedPrev.Object, "status", "kueueEvicted")
	gotPhase, _, _ := unstructured.NestedString(updatedPrev.Object, "status", "phase")
	gotLTT, _, _ := unstructured.NestedString(updatedPrev.Object, "status", "lastTransitionTime")
	if gotKE || gotPhase != "Migrating (ColdRestart)" || gotLTT != origEvictTS {
		t.Fatalf("targeted prevSnap ColdRestart (pod==nil): kueueEvicted=%v phase=%q ltt=%q (want false, Migrating (ColdRestart), %q)",
			gotKE, gotPhase, gotLTT, origEvictTS)
	}

	// All-snapshots-expired with pod == nil and 24h orphan grace: retained within remaining 24h window from origEvictTS,
	// and expires at origEvictTS + 24h without an extra 24h clock reset!
	smAllExp := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "kp-all-exp",
				"namespace": "ml",
				"annotations": map[string]interface{}{
					workload.AnnotationMaxSnapshotAge:    "1h",
					workload.AnnotationOrphanGracePeriod: "24h",
				},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                 "Suspended",
				"kueueEvicted":          true,
				"preemptionCount":       int64(3),
				"coldRestartCount":      int64(1),
				"lastSnapshotID":        "abcd-snap-stale-only",
				"lastSnapshotCreatedAt": curNow.Add(-2 * time.Hour).Format(time.RFC3339),
				"lastTransitionTime":    origEvictTS,
			},
		},
	}
	_, _ = dynExp.Resource(hibernautGVR).Namespace("ml").Create(ctx, smAllExp, metav1.CreateOptions{})
	updatedAll, allExpired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smAllExp, "ml", nil, nil, false)
	if !allExpired || updatedAll == nil {
		t.Fatalf("expected all snapshots to expire")
	}
	if !ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedAll, curNow.Add(2*time.Hour)) {
		t.Fatalf("expected KindPod CR retained within 24h orphanGracePeriod after maxSnapshotAge ColdRestart")
	}
	if ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedAll, curNow.Add(23*time.Hour)) {
		t.Fatalf("expected KindPod CR NOT retained past original lastTransitionTime + 24h (no extra 24h clock reset)")
	}

	// Also verify implicit orphanGracePeriod (no AnnotationOrphanGracePeriod, clamped to maxSnapshotAge=1h):
	// when snapshot was taken at -70m and Pod was evicted at -20m, ColdRestart expiry at T=0 preserves the CR
	// for the remaining 40m of the 1h grace window without resetting lastTransitionTime!
	smImplicitExp := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "kp-implicit-exp",
				"namespace":   "ml",
				"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                 "Suspended",
				"kueueEvicted":          true,
				"preemptionCount":       int64(2),
				"lastSnapshotID":        "abcd-snap-implicit",
				"lastSnapshotCreatedAt": curNow.Add(-70 * time.Minute).Format(time.RFC3339),
				"lastTransitionTime":    curNow.Add(-20 * time.Minute).Format(time.RFC3339),
			},
		},
	}
	_, _ = dynExp.Resource(hibernautGVR).Namespace("ml").Create(ctx, smImplicitExp, metav1.CreateOptions{})
	updatedImp, impExpired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smImplicitExp, "ml", nil, nil, false)
	if !impExpired || updatedImp == nil {
		t.Fatalf("expected implicit-grace stale snapshot to expire")
	}
	if !ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedImp, curNow.Add(15*time.Minute)) {
		t.Fatalf("expected KindPod CR retained within remaining 1h implicit grace window (-20m + 15m = 35m < 1h)")
	}
	if ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedImp, curNow.Add(45*time.Minute)) {
		t.Fatalf("expected KindPod CR NOT retained past original eviction + 1h (-20m + 45m = 65m > 1h)")
	}
}

func TestV012Round14AuthorizedGCConfinementAtomicDedupAndRefresh(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 13, 0, 0, 0, time.UTC)
	isCtrl := true

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	// 1A: Forged SnapshotID rejected; terminated Pods rejected; no-op / fenced calls never harvest
	// another active node's snapshots into annAuthorizedGC.
	t.Run("1A_forged_snapshotID_terminated_pod_and_fenced_harvest_blocked", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sec-1a-job", "namespace": "ml", "uid": "uid-sm-1a"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "sec-1a-job"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-a",
					"lastSnapshotID": "abcd-snap-real-a",
				},
			},
		}
		podA := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec-1a-pod-a",
				Namespace: "ml",
				UID:       "uid-pod-a",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "sec-1a-job"},
				Annotations: map[string]string{
					annRestoreFrom: "abcd-snap-real-a",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "sec-1a-job", UID: "uid-job-1a",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-a-1",
				}},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		k8s := k8sfake.NewSimpleClientset(podA)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Forged snapshot ID MUST be rejected (403 forbidden) and never written to annRestoreFrom or annAuthorizedGC.
		if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-forged-inject",
		}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden error on forged req.SnapshotID, got %v", err)
		}
		livePodAfterForge, _ := k8s.CoreV1().Pods("ml").Get(ctx, podA.Name, metav1.GetOptions{})
		if livePodAfterForge.Annotations[annRestoreFrom] != "abcd-snap-real-a" {
			t.Fatalf("forged snapshot mutated pod annRestoreFrom to %q", livePodAfterForge.Annotations[annRestoreFrom])
		}

		// Legitimate restore-done with stale Pod status (ctr-a-1, rc=0) and explicit CRI restoredContainerId (ctr-a-2)
		// omits stale rc=0 and records cid=ctr-a-2;last=ctr-a-1 so container #2 is never falsely flagged on kubelet sync.
		skippedStale, errStale := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-real-a",
		}, nil, "containerd://ctr-a-2")
		if errStale != nil || skippedStale {
			t.Fatalf("legitimate restore-done with explicit restoredCID failed: skipped=%v err=%v", skippedStale, errStale)
		}
		restoredPod, _ := k8s.CoreV1().Pods("ml").Get(ctx, podA.Name, metav1.GetOptions{})
		if gotRC := restoredPod.Annotations[workload.AnnotationRestoredContainer]; gotRC != "cid=ctr-a-2;last=ctr-a-1" {
			t.Fatalf("expected restored-container=%q for stale pod status + explicit ctr-a-2, got %q", "cid=ctr-a-2;last=ctr-a-1", gotRC)
		}
		// Bypass admission sanitization must also strip AnnotationRestoredContainer alongside AnnotationRestoredAt.
		bypassResp := ctrl.buildSanitizedBypassAdmissionResponse(restoredPod.DeepCopy(), true, "test-bypass")
		if !bypassResp.Allowed || strings.Contains(string(bypassResp.Patch), workload.AnnotationRestoredContainer) {
			t.Fatalf("expected buildSanitizedBypassAdmissionResponse to strip %s, patch=%s", workload.AnnotationRestoredContainer, string(bypassResp.Patch))
		}
		// HTTP proxy ActionMarkPodRestoreDone MUST reject syntactically unsafe RestoredContainerID (400 Bad Request).
		k8sProxy := k8sfake.NewSimpleClientset(podA.DeepCopy())
		k8sProxy.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, &authenticationv1.TokenReview{
				Status: authenticationv1.TokenReviewStatus{
					Authenticated: true,
					User: authenticationv1.UserInfo{
						Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
						Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
					},
				},
			}, nil
		})
		proxyCtrl := &Controller{
			clientset:           k8sProxy,
			dynClient:           dyn,
			podNamespace:        "hibernaut-system",
			agentServiceAccount: "hibernaut-agent-sa",
			nowFn:               func() time.Time { return curNow },
			log:                 logr.Discard(),
		}
		badCIDBody, _ := json.Marshal(internalauth.AgentActionRequest{
			Action:              internalauth.ActionMarkPodRestoreDone,
			NodeName:            "node-a",
			PodNamespace:        "ml",
			PodName:             podA.Name,
			ExpectedPodUID:      string(podA.UID),
			SnapshotID:          "abcd-snap-real-a",
			RestoredContainerID: "ctr-1;rc=99",
		})
		badCIDReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(badCIDBody))
		badCIDReq.Header.Set("Authorization", "Bearer tok-node-a")
		badCIDRec := httptest.NewRecorder()
		proxyCtrl.handleAgentAction(badCIDRec, badCIDReq)
		if badCIDRec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request for malformed RestoredContainerID, got %d: %s", badCIDRec.Code, badCIDRec.Body.String())
		}

		// Move Hibernaut CR to active node-b with node-b's new snapshot.
		smLive, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "sec-1a-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smLive.Object, "node-b", "status", "currentNode")
		_ = unstructured.SetNestedField(smLive.Object, "abcd-snap-node-b-secret", "status", "lastSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})

		// Repeat no-op ActionMarkPodRestoreDone from fenced node-a MUST NOT call Update or harvest node-b's snapshot!
		var repeatPodUpdateCalls atomic.Int32
		k8s.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			repeatPodUpdateCalls.Add(1)
			return false, nil, nil
		})
		_, errRepeat := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podA.Name, string(podA.UID), map[string]string{
			"hibernaut.gke.io/restored":   "true",
			workload.AnnotationRestoredAt: curNow.Add(time.Minute).Format(time.RFC3339Nano),
			annRestoreFrom:                "abcd-snap-real-a",
		}, nil)
		if errRepeat == nil || !strings.Contains(errRepeat.Error(), "forbidden") || repeatPodUpdateCalls.Load() != 0 {
			t.Fatalf("expected fenced repeat restore-done to be forbidden with 0 Pod Updates, got updateCalls=%d err=%v", repeatPodUpdateCalls.Load(), errRepeat)
		}

		// Direct fenced persistAuthorizedGCOnHibernautWithClient for node-a MUST NOT copy node-b's snapshots!
		ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "sec-1a-job", "node-a")

		// Already-disowned pod on node-a MUST NOT harvest node-b's snapshot on no-op disownPodScoped.
		podDisowned := podA.DeepCopy()
		podDisowned.Name = "sec-1a-pod-disowned"
		podDisowned.UID = "uid-pod-disowned"
		workload.StripControllerOwnershipKeepFinalizers(podDisowned)
		podDisowned.Annotations[workload.AnnotationOriginalMigration] = "sec-1a-job"
		podDisowned.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podDisowned, metav1.CreateOptions{})
		if _, disErr := ctrl.disownPodScoped(ctx, "node-a", "ml", podDisowned.Name, string(podDisowned.UID), false); disErr != nil || repeatPodUpdateCalls.Load() != 0 {
			t.Fatalf("expected already-disowned pod to be a no-op with 0 Pod Updates, got updateCalls=%d err=%v", repeatPodUpdateCalls.Load(), disErr)
		}

		// Fenced deleteFixedIdentityPodScoped on node-a while currentNode=node-b MUST NOT harvest node-b's snapshot!
		podSTS := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "sec-1a-sts-0",
				Namespace: "ml",
				UID:       "uid-sts-0",
				Labels: map[string]string{
					workload.LabelEnabled:                "true",
					workload.LabelAllowStatefulSet:       "true",
					"statefulset.kubernetes.io/pod-name": "sec-1a-sts-0",
				},
				Annotations: map[string]string{
					workload.AnnotationAllowStatefulSet: "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: "StatefulSet", Name: "sec-1a-sts", UID: "uid-sts",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		targetSTS, okSTS := workload.ResolvePodTarget(podSTS)
		if !okSTS || !targetSTS.FixedPodIdentity {
			t.Fatalf("expected podSTS to resolve as FixedPodIdentity, got ok=%v target=%+v", okSTS, targetSTS)
		}
		smSTS := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": targetSTS.HibernautName, "namespace": "ml", "uid": "uid-sm-sts"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "sec-1a-sts"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-b",
					"lastSnapshotID": "abcd-snap-node-b-secret",
				},
			},
		}
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Create(ctx, smSTS, metav1.CreateOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podSTS, metav1.CreateOptions{})
		if _, delErr := ctrl.deleteFixedIdentityPodScoped(ctx, "node-a", "ml", podSTS.Name, string(podSTS.UID)); delErr != nil {
			t.Fatalf("deleteFixedIdentityPodScoped: %v", delErr)
		}
		smSTSCheck, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, targetSTS.HibernautName, metav1.GetOptions{})
		authStateSTS := parsePersistedGCAuthState(smSTSCheck.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := authStateSTS.Nodes["node-a"]; ok && slices.Contains(entry.SnapshotIDs, "abcd-snap-node-b-secret") {
			t.Fatalf("fenced deleteFixedIdentityPodScoped harvested node-b snapshot into annAuthorizedGC: %+v", entry.SnapshotIDs)
		}

		smCheck, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "sec-1a-job", metav1.GetOptions{})
		authState := parsePersistedGCAuthState(smCheck.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := authState.Nodes["node-a"]; ok && slices.Contains(entry.SnapshotIDs, "abcd-snap-node-b-secret") {
			t.Fatalf("fenced node-a harvested node-b snapshot into annAuthorizedGC: %+v", entry.SnapshotIDs)
		}

		// Terminated (PodSucceeded / PodFailed) Pods MUST be rejected for patchPodAnnotationsScoped!
		for _, phase := range []corev1.PodPhase{corev1.PodSucceeded, corev1.PodFailed} {
			termPod := podA.DeepCopy()
			termPod.Name = "sec-1a-term-" + strings.ToLower(string(phase))
			termPod.UID = types.UID("uid-term-" + string(phase))
			termPod.Status.Phase = phase
			_, _ = k8s.CoreV1().Pods("ml").Create(ctx, termPod, metav1.CreateOptions{})
			if _, tErr := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", termPod.Name, string(termPod.UID), nil, []string{"hibernaut.gke.io/restored"}); tErr == nil || !strings.Contains(tErr.Error(), "forbidden") {
				t.Fatalf("expected forbidden for terminated pod phase=%s, got %v", phase, tErr)
			}
		}
	})

	// 1B: Fenced caller confinement (targetNode=node-b, expired node with annExpiredSnapshotID, terminated pod).
	t.Run("1B_fenced_recordSnapshotGC_confinement_and_no_inverted_ttl_fallback", func(t *testing.T) {
		nodeAEntry := persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-a": {
					ExpiresUnix: curNow.Add(5 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-bound-a"},
				},
				"node-expired": {
					ExpiresUnix: curNow.Add(-1 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-old-exp"},
				},
			},
			KnownIDs: []string{"abcd-snap-bound-a", "abcd-snap-target-b", "abcd-snap-later-expired"},
		}
		rawAuth, _ := json.Marshal(nodeAEntry)

		// Case 1: currentNode="" and targetNode="node-b" -> node-a is fenced strictly to abcd-snap-bound-a!
		smTargetB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "fenced-target-b",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						annAuthorizedGC:      string(rawAuth),
						annExpiredSnapshotID: "abcd-snap-later-expired",
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "fenced-target-b"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"currentNode":    "",
					"targetNode":     "node-b",
					"lastSnapshotID": "abcd-snap-target-b",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smTargetB)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-target-b",
			SnapshotIDs: []string{"abcd-snap-target-b"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("fenced node-a (targetNode=node-b) MUST be forbidden for target-b snapshot, got %v", err)
		}
		if skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-target-b",
			SnapshotIDs: []string{"abcd-snap-bound-a"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err != nil || skipped {
			t.Fatalf("fenced node-a MUST be allowed for its explicitly bound snapshot, got skipped=%v err=%v", skipped, err)
		}

		// Case 2: currentNode="" and targetNode="" with EXPIRED historical node + annExpiredSnapshotID ->
		// MUST be forbidden (no inverted-TTL !persistedNodeValid fallback)!
		smExp := smTargetB.DeepCopy()
		smExp.SetName("fenced-expired-node")
		_ = unstructured.SetNestedField(smExp.Object, "", "status", "targetNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Create(ctx, smExp, metav1.CreateOptions{})
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-expired", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-expired-node",
			SnapshotIDs: []string{"abcd-snap-later-expired"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expired historical node MUST NOT inherit annExpiredSnapshotID via inverted TTL fallback, got %v", err)
		}

		// Case 3: Terminated Pod on node-term does NOT grant live-pod GC authorization.
		termPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "term-pod", Namespace: "ml", UID: "uid-term-1b",
				Labels:      map[string]string{workload.LabelEnabled: "true", "hibernaut.gke.io/migration": "fenced-expired-node"},
				Annotations: map[string]string{annRestoreFrom: "abcd-snap-later-expired"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-term", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		ctrlTerm := &Controller{clientset: k8sfake.NewSimpleClientset(termPod), dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		if _, err := ctrlTerm.recordSnapshotGCScoped(ctx, "node-term", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "fenced-expired-node", PodName: termPod.Name, ExpectedPodUID: string(termPod.UID),
			SnapshotIDs: []string{"abcd-snap-later-expired"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("terminated Pod must not grant authorizedByLivePod, got %v", err)
		}
	})

	// 1C: Legitimate GC persisted on targetNode assignment, hydration, and >10m steady-state refresh for curCurrent.
	t.Run("1C_legitimate_gc_persisted_on_target_hydrate_and_long_run_refresh", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "gc-1c-bkt")

		snap1 := workload.FormatShardedSnapshotID("job-1c", curNow.Add(-20*time.Minute))
		snap2 := workload.FormatShardedSnapshotID("job-1c", curNow.Add(-5*time.Minute))
		for _, sid := range []string{snap1, snap2} {
			idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
				ContentUID: sid, ContainerName: "trainer", Namespace: "ml",
				ChunkSize: 64 * 1024, TotalBytes: 16, TotalChunks: 2, CreatedAt: curNow.Add(-5 * time.Minute),
				Files: []gcsstore.FileEntry{{RelPath: "manifest.yaml", Size: 8}, {RelPath: "pstree.img", Size: 8}},
			})
			objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName(sid, "trainer"), idxBytes)
		}
		ws := gcsstore.WorkloadState{
			Namespace:              "ml",
			LogicalKey:             "ml/job-1c",
			LastSnapshotID:         snap2,
			SnapshotBucket:         "gc-1c-bkt",
			PreviousSnapshotID:     snap1,
			PreviousSnapshotBucket: "gc-1c-bkt",
			ContainerName:          "trainer",
			UpdatedAt:              curNow.Add(-5 * time.Minute),
		}
		if err := gcsCli.SaveWorkloadState(ctx, ws); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		var now atomic.Value
		now.Store(curNow)
		ctrl := &Controller{
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return now.Load().(time.Time) },
			log:       logr.Discard(),
		}

		// Hydration must seed annAuthorizedGC KnownIDs with hydrated snapshot IDs.
		hydSM, _, _, _, err := ctrl.buildHydratedHibernautDeferringCleanup(ctx, desiredMigration{
			Namespace:    "ml",
			Name:         "job-1c",
			WorkloadKind: workload.KindJob,
			WorkloadName: "job-1c",
			LogicalKey:   "ml/job-1c",
		}, false, false)
		if err != nil {
			t.Fatalf("buildHydratedHibernautDeferringCleanup: %v", err)
		}
		hydState := parsePersistedGCAuthState(hydSM.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if !slices.Contains(hydState.KnownIDs, snap1) || !slices.Contains(hydState.KnownIDs, snap2) {
			t.Fatalf("expected hydrated KnownIDs to contain %q and %q, got %+v", snap1, snap2, hydState.KnownIDs)
		}

		// syncScheduledTargetNode persists targetNode AND refreshes curCurrent across >10m steady-state runs.
		podTarget := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "job-1c-pod-1", Namespace: "ml", UID: "uid-job-1c-pod-1",
				Labels: map[string]string{workload.LabelEnabled: "true", "hibernaut.gke.io/migration": "job-1c"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-holder", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		_ = unstructured.SetNestedField(hydSM.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(hydSM.Object, snap2, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(hydSM.Object, snap1, "status", "previousSnapshotID")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, hydSM)
		ctrl.dynClient = dyn
		ctrl.clientset = k8sfake.NewSimpleClientset(podTarget)

		dm1c := desiredMigration{Namespace: "ml", Name: "job-1c", WorkloadKind: workload.KindJob, WorkloadName: "job-1c"}
		updated := ctrl.syncScheduledTargetNode(ctx, hydSM, dm1c)
		stAfterTarget := parsePersistedGCAuthState(updated.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if entry, ok := stAfterTarget.Nodes["node-holder"]; !ok || !slices.Contains(entry.SnapshotIDs, snap1) {
			t.Fatalf("expected syncScheduledTargetNode to bind node-holder to %q, got %+v", snap1, entry)
		}

		// Transition to Resumed on curCurrent="node-holder" with steady-state curTarget="node-holder",
		// advance clock +6m (> half TTL, keeping curTarget == curCurrent == "node-holder" so the
		// steady-state refreshActiveHolderGCAuthIfNeeded branch executes with 0 UpdateStatus calls!),
		// then advance to +12m (> 10m original TTL!) and verify Nodes["node-holder"] stays valid!
		_ = unstructured.SetNestedField(updated.Object, "Resumed", "status", "phase")
		_ = unstructured.SetNestedField(updated.Object, "node-holder", "status", "currentNode")
		_ = unstructured.SetNestedField(updated.Object, "node-holder", "status", "targetNode")
		updated, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, updated, metav1.UpdateOptions{})

		var steadyStatusUpdates atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				steadyStatusUpdates.Add(1)
			}
			return false, nil, nil
		})
		mid := curNow.Add(6 * time.Minute)
		now.Store(mid)
		refreshedMid := ctrl.syncScheduledTargetNode(ctx, updated, dm1c)
		if steadyStatusUpdates.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls on steady-state GC lease refresh, got %d", steadyStatusUpdates.Load())
		}
		stMid := parsePersistedGCAuthState(refreshedMid.GetAnnotations()[annAuthorizedGC], mid.Unix())
		if entry, ok := stMid.Nodes["node-holder"]; !ok || entry.ExpiresUnix <= curNow.Add(10*time.Minute).Unix() {
			t.Fatalf("expected steady-state refreshActiveHolderGCAuthIfNeeded at +6m to extend lease past +10m, got %+v", entry)
		}
		later := curNow.Add(12 * time.Minute)
		now.Store(later)
		refreshed := ctrl.syncScheduledTargetNode(ctx, refreshedMid, dm1c)
		if steadyStatusUpdates.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls across steady-state refreshes, got %d", steadyStatusUpdates.Load())
		}
		stRefreshed := parsePersistedGCAuthState(refreshed.GetAnnotations()[annAuthorizedGC], later.Unix())
		if entry, ok := stRefreshed.Nodes["node-holder"]; !ok || entry.ExpiresUnix <= later.Unix() {
			t.Fatalf("expected >10m steady-state reconcile to refresh Nodes[node-holder], got %+v", entry)
		}
		// Simulate node-holder committing snap3 (evicting snap1 from active status) and moving on:
		// recordSnapshotGCScoped for evicted snap1 MUST succeed cleanly after the >10m run!
		snap3 := workload.FormatShardedSnapshotID("job-1c", later)
		_ = unstructured.SetNestedField(refreshed.Object, snap3, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(refreshed.Object, snap2, "status", "previousSnapshotID")
		_ = unstructured.SetNestedField(refreshed.Object, "", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, refreshed, metav1.UpdateOptions{})
		if skipped, gcErr := ctrl.recordSnapshotGCScoped(ctx, "node-holder", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "job-1c",
			SnapshotIDs: []string{snap1}, DeletedObjects: 2, ReclaimedBytes: 2048,
		}); gcErr != nil || skipped {
			t.Fatalf("expected refreshed node-holder GC to succeed after >10m run, got skipped=%v err=%v", skipped, gcErr)
		}
	})

	// 1D: Atomic annRecordedGCSnapshots reservation BEFORE UpdateStatus, 409 retry dedup, and [GC: deleted ...] fallback.
	t.Run("1D_atomic_gc_dedup_before_status_update_and_conflict_safety", func(t *testing.T) {
		seedAuth1D, _ := json.Marshal(persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-a": {
					ExpiresUnix: curNow.Add(5 * time.Minute).Unix(),
					SnapshotIDs: []string{"abcd-snap-old-1", "abcd-snap-msg-dedup"},
				},
			},
			KnownIDs: []string{"abcd-snap-old-1", "abcd-snap-msg-dedup"},
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "atomic-gc-job",
					"namespace":   "ml",
					"uid":         "uid-atomic-gc",
					"annotations": map[string]interface{}{annAuthorizedGC: string(seedAuth1D)},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "atomic-gc-job"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-a",
					"lastSnapshotID": "abcd-snap-live",
				},
			},
		}
		var failMetaUpdate atomic.Bool
		var statusUpdateCalls atomic.Int32
		var metaUpdateCalls atomic.Int32
		var muRV sync.Mutex
		rvSeq := 1
		sm.SetResourceVersion("1")

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			if ua.GetSubresource() == "status" {
				statusUpdateCalls.Add(1)
				return false, nil, nil
			}
			metaUpdateCalls.Add(1)
			if failMetaUpdate.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("simulated apiserver metadata outage"))
			}
			// Enforce real K8s optimistic concurrency (409 Conflict on stale ResourceVersion)!
			muRV.Lock()
			defer muRV.Unlock()
			incoming := ua.GetObject().(*unstructured.Unstructured)
			curObj, err := dyn.Tracker().Get(hibernautGVR, "ml", "atomic-gc-job")
			if err != nil {
				return true, nil, err
			}
			curU := curObj.(*unstructured.Unstructured)
			if incoming.GetResourceVersion() != curU.GetResourceVersion() {
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "atomic-gc-job", errors.New("stale resourceVersion"))
			}
			rvSeq++
			cp := incoming.DeepCopy()
			cp.SetResourceVersion(strconv.Itoa(rvSeq))
			if err := dyn.Tracker().Update(hibernautGVR, cp, "ml"); err != nil {
				return true, nil, err
			}
			return true, cp, nil
		})
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// (i) When metadata reservation fails, MUST return error and perform 0 UpdateStatus calls!
		failMetaUpdate.Store(true)
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "atomic-gc-job",
			SnapshotIDs: []string{"abcd-snap-old-1"}, DeletedObjects: 2, ReclaimedBytes: 4096,
		}); err == nil {
			t.Fatalf("expected error when atomic annRecordedGCSnapshots reservation fails")
		}
		if statusUpdateCalls.Load() != 0 {
			t.Fatalf("expected 0 UpdateStatus calls when reservation failed, got %d", statusUpdateCalls.Load())
		}

		// (ii) Concurrent HA replicas racing on the same snapshot ID -> strictly 1 count (zero double-counting)!
		failMetaUpdate.Store(false)
		var wg sync.WaitGroup
		var errs [4]error
		var skips [4]bool
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				skips[idx], errs[idx] = ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
					PodNamespace: "ml", HibernautName: "atomic-gc-job",
					SnapshotIDs: []string{"abcd-snap-old-1"}, DeletedObjects: 2, ReclaimedBytes: 4096,
				})
			}(i)
		}
		wg.Wait()
		nonSkipped := 0
		for i := 0; i < 4; i++ {
			if errs[i] != nil {
				t.Fatalf("concurrent goroutine %d returned error: %v", i, errs[i])
			}
			if !skips[i] {
				nonSkipped++
			}
		}
		if nonSkipped != 1 {
			t.Fatalf("expected exactly 1 non-skipped reservation across 4 concurrent calls, got %d", nonSkipped)
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "atomic-gc-job", metav1.GetOptions{})
		gotDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
		gotBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
		if gotDel != 1 || gotBytes != 4096 {
			t.Fatalf("concurrent dedup double-counted: del=%d bytes=%d (want 1, 4096)", gotDel, gotBytes)
		}

		// (iii) Defense-in-depth [GC: deleted ...] segment in status.message deduplicates even without annotation!
		_ = unstructured.SetNestedField(gotSM.Object, "Resumed [GC: deleted 1 snapshot(s) abcd-snap-msg-dedup (2 objects, 0.0 MiB)]", "status", "message")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
		skippedMsg, errMsg := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "atomic-gc-job",
			SnapshotIDs: []string{"abcd-snap-msg-dedup"}, DeletedObjects: 2, ReclaimedBytes: 4096,
		})
		if errMsg != nil || !skippedMsg {
			t.Fatalf("expected status.message [GC: deleted ...] defense-in-depth to deduplicate, got skipped=%v err=%v", skippedMsg, errMsg)
		}
	})
}

func TestV012Round14KindPodActivePodUIDPostCompletedReuseAndExternalFinalizers(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 14, 0, 0, 0, time.UTC)

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	// 2A: status.activePodUID populated on creation, updated across transitions, and strict binding check.
	t.Run("2A_activePodUID_lifecycle_and_binding_guards", func(t *testing.T) {
		pod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "kp-uid-pod-1",
				Namespace:         "ml",
				UID:               "uid-kp-1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-2 * time.Minute)),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "kp-uid-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v1"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		target, _ := workload.ResolvePodTarget(pod1)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		k8s := k8sfake.NewSimpleClientset(pod1)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Creation populates BOTH status.activePod and status.activePodUID.
		ctrl.reconcileWorkloads(ctx)
		sm, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get KindPod CR: %v", err)
		}
		gotActive, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		gotUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		if gotActive != pod1.Name || gotUID != string(pod1.UID) {
			t.Fatalf("expected activePod=%q activePodUID=%q on creation, got %q / %q", pod1.Name, pod1.UID, gotActive, gotUID)
		}

		// kindPodMatchesActiveSMBinding MUST NOT fall through to p.Name == activePod when UID mismatches!
		staleSameNamePod := pod1.DeepCopy()
		staleSameNamePod.UID = "uid-old-stale"
		if kindPodMatchesActiveSMBinding(staleSameNamePod, sm) {
			t.Fatalf("kindPodMatchesActiveSMBinding fell through to p.Name == activePod despite activePodUID mismatch")
		}
		if !kindPodMatchesActiveSMBinding(pod1, sm) {
			t.Fatalf("kindPodMatchesActiveSMBinding failed to match matching activePodUID")
		}

		// When both activePod and activePodUID are empty, fast-exiting Pod matching spec.workloadName matches!
		smEmptyActive := sm.DeepCopy()
		_ = unstructured.SetNestedField(smEmptyActive.Object, "", "status", "activePod")
		_ = unstructured.SetNestedField(smEmptyActive.Object, "", "status", "activePodUID")
		smEmptyActive.SetCreationTimestamp(metav1.NewTime(curNow.Add(-2*time.Minute + time.Second)))
		if !kindPodMatchesActiveSMBinding(pod1, smEmptyActive) {
			t.Fatalf("expected fast-exiting second-boundary Pod matching spec.workloadName to match when activePod/activePodUID are empty")
		}

		// Replacement pod updates activePodUID via syncScheduledTargetNode (never stays stale!).
		pod2 := pod1.DeepCopy()
		pod2.Name = "kp-uid-pod-2"
		pod2.UID = "uid-kp-2"
		pod2.Spec.NodeName = "node-2"
		pod2.Labels["hibernaut.gke.io/migration"] = target.HibernautName
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, pod1.Name, metav1.DeleteOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, pod2, metav1.CreateOptions{})
		_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, "abcd-snap-1", "status", "lastSnapshotID")
		sm, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		dm := desiredMigration{Namespace: "ml", Name: target.HibernautName, WorkloadKind: workload.KindPod, WorkloadName: pod2.Name}
		smAfterSync := ctrl.syncScheduledTargetNode(ctx, sm, dm)
		gotActive2, _, _ := unstructured.NestedString(smAfterSync.Object, "status", "activePod")
		gotUID2, _, _ := unstructured.NestedString(smAfterSync.Object, "status", "activePodUID")
		if gotActive2 != pod2.Name || gotUID2 != string(pod2.UID) {
			t.Fatalf("syncScheduledTargetNode left stale activePod/activePodUID: got %q/%q, want %q/%q", gotActive2, gotUID2, pod2.Name, pod2.UID)
		}
	})

	// 2B: Webhook race right after pod-1 PodSucceeded (before reconcile marks Completed) + reconcileWorkloads Completed reset.
	t.Run("2B_webhook_race_after_pod_succeeded_and_reconcile_post_completed_reset", func(t *testing.T) {
		pod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "race-pod-1",
				Namespace:         "ml",
				UID:               "uid-race-1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "race-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v1"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "trainer",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-1 * time.Second))},
					},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(pod1)
		smStillResumed := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       target.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-race",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        pod1.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     workload.ComputePodSpecFingerprint(workload.KindPod, &pod1.Spec),
				},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      pod1.Name,
					"activePodUID":   string(pod1.UID),
					"lastSnapshotID": "abcd-snap-run1",
				},
			},
		}
		smStillResumed.SetCreationTimestamp(metav1.NewTime(curNow.Add(-5 * time.Minute)))
		dynRace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smStillResumed)
		ctrlRace := &Controller{
			clientset: k8sfake.NewSimpleClientset(pod1),
			dynClient: dynRace,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		// New pod-2 arrives immediately after pod-1 PodSucceeded, BEFORE reconcile marks sm Completed!
		pod2Incoming := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "race-pod-2",
				Namespace:   "ml",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "race-key"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v1", Command: []string{"python", "train.py"}}}},
		}
		rawPod2, _ := json.Marshal(pod2Incoming)
		admResp := ctrlRace.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-race-pod-2",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod2},
		})
		if !admResp.Allowed {
			t.Fatalf("expected pod-2 allowed, got %+v", admResp.Result)
		}
		if strings.Contains(string(admResp.Patch), "abcd-snap-run1") {
			t.Fatalf("webhook race injected stale Run 1 snapshot abcd-snap-run1 into pod-2! patch=%s", string(admResp.Patch))
		}
		if strings.Contains(string(admResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected pod-2 cleanly injected, not bypassed: patch=%s", string(admResp.Patch))
		}

		// Now test reconcileWorkloads resetting a Completed KindPod CR:
		// (i) Fail closed when !gcCleanedUp and storage GC fails (HTTP 500)!
		var failStorageDelete atomic.Bool
		srvErr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failStorageDelete.Load() {
				http.Error(w, "injected GCS 500", http.StatusInternalServerError)
				return
			}
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"items":[]}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srvErr.Close()
		gcsErrCli := newTestGCSClientForController(t, srvErr.URL, "reset-bkt")

		run2Pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "reset-pod-run2",
				Namespace:         "ml",
				UID:               "uid-reset-run2",
				CreationTimestamp: metav1.NewTime(curNow),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "reset-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec:   corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:v2"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		resetTarget, _ := workload.ResolvePodTarget(run2Pod)
		completedRun1SM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       resetTarget.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-reset-1",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						annOwnerUID:            "uid-old-owner",
						annAuthorizedGC:        `{"nodes":{"node-1":{"expiresAt":9999999999,"snapshotIDs":["abcd-snap-r1"]}}}`,
						annRecordedGCSnapshots: "abcd-snap-r1",
						annExpiredSnapshotID:   "abcd-snap-r1-exp",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        "reset-pod-run1",
					"logicalKey":          resetTarget.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     "old-run1-fingerprint",
				},
				"status": map[string]interface{}{
					"phase":                    "Completed",
					"gcCleanedUp":              false,
					"lastSnapshotID":           "abcd-snap-r1",
					"previousSnapshotID":       "abcd-snap-r1-prev",
					"inProgressSnapshotID":     "abcd-snap-r1-wip",
					"restoreTargetSnapshotID":  "abcd-snap-r1-prev",
					"exhaustedSnapshotID":      "abcd-snap-r1",
					"activeRestoreSnapshotID":  "abcd-snap-r1",
					"activeRestoreStartedAt":   curNow.Add(-10 * time.Minute).Format(time.RFC3339),
					"preemptedNode":            "node-1",
					"failedRestoreNodes":       []interface{}{"node-bad"},
					"incompatibleRestoreNodes": []interface{}{"node-inc"},
					"incompatibleAccelerators": []interface{}{"nvidia-l4"},
					"targetAccelerator":        "nvidia-h100-80gb",
					"gcFirstFailedAt":          curNow.Add(-5 * time.Minute).Format(time.RFC3339),
					"abandonedSnapshots":       []interface{}{"abcd-snap-aband"},
					"kueueEvicted":             true,
				},
			},
		}
		dynReset := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, completedRun1SM)
		ctrlReset := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynReset,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlReset.rememberKindPodCompletion("ml", resetTarget.HibernautName, "uid-old-owner", curNow)
		ctrlReset.rememberKindPodCompletion("ml", resetTarget.HibernautName, "", curNow)

		// Pass 1: GCS fails -> MUST fail closed and stay Completed!
		failStorageDelete.Store(true)
		ctrlReset.reconcileWorkloads(ctx)
		smStillCompleted, _ := dynReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(smStillCompleted.Object, "status", "phase"); ph != "Completed" {
			t.Fatalf("expected Completed CR to stay Completed when storage GC fails, got phase=%q", ph)
		}

		// Pass 2: GCS succeeds -> must clear ALL Run 1 status/annotations, refresh spec (via delete+recreate
		// for CEL-immutable specFingerprint/workloadName), delete annOwnerUID, and clear BOTH tombstones!
		failStorageDelete.Store(false)
		ctrlReset.reconcileWorkloads(ctx)
		smRun2, err := dynReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Run 2 Hibernaut after Completed reset: %v", err)
		}
		if ph, _, _ := unstructured.NestedString(smRun2.Object, "status", "phase"); ph != "Pending" {
			t.Fatalf("expected Run 2 phase=Pending, got %q", ph)
		}
		if wName, _, _ := unstructured.NestedString(smRun2.Object, "spec", "workloadName"); wName != run2Pod.Name {
			t.Fatalf("expected Run 2 spec.workloadName=%q, got %q", run2Pod.Name, wName)
		}
		wantFP := workload.ComputePodSpecFingerprint(workload.KindPod, &run2Pod.Spec)
		if gotFP, _, _ := unstructured.NestedString(smRun2.Object, "spec", "specFingerprint"); gotFP != wantFP {
			t.Fatalf("expected Run 2 spec.specFingerprint=%q, got %q", wantFP, gotFP)
		}
		if gotAP, _, _ := unstructured.NestedString(smRun2.Object, "status", "activePod"); gotAP != run2Pod.Name {
			t.Fatalf("expected Run 2 status.activePod=%q, got %q", run2Pod.Name, gotAP)
		}
		if gotUID, _, _ := unstructured.NestedString(smRun2.Object, "status", "activePodUID"); gotUID != string(run2Pod.UID) {
			t.Fatalf("expected Run 2 status.activePodUID=%q, got %q", run2Pod.UID, gotUID)
		}
		for _, staleField := range []string{
			"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID", "restoreTargetSnapshotID",
			"exhaustedSnapshotID", "activeRestoreSnapshotID", "activeRestoreStartedAt",
			"preemptedNode", "targetAccelerator", "gcFirstFailedAt",
		} {
			if val, _, _ := unstructured.NestedString(smRun2.Object, "status", staleField); val != "" {
				t.Fatalf("expected Run 1 status.%s cleared, got %q", staleField, val)
			}
		}
		for _, annKey := range []string{annOwnerUID, annRecordedGCSnapshots, annExpiredSnapshotID} {
			if v := smRun2.GetAnnotations()[annKey]; v != "" {
				t.Fatalf("expected Run 1 annotation %s cleared, got %q", annKey, v)
			}
		}
		run2Auth := smRun2.GetAnnotations()[annAuthorizedGC]
		if strings.Contains(run2Auth, "node-1") || strings.Contains(run2Auth, "abcd-snap-r1") {
			t.Fatalf("expected Run 1 authorized-gc entries cleared, got %q", run2Auth)
		}
		if ctrlReset.completedKindPodRemembered("ml", resetTarget.HibernautName, "uid-old-owner", curNow) ||
			ctrlReset.completedKindPodRemembered("ml", resetTarget.HibernautName, "", curNow) {
			t.Fatalf("expected Run 1 completion tombstones cleared for both old and new ownerUIDs")
		}

		// (iii) In-place reset when immutable spec fields match (gcCleanedUp=true): keeps the same CR UID
		// and clears ALL Run 1 status + stale hibernaut.gke.io/* annotations (including retention overrides)!
		smSameSpec := completedRun1SM.DeepCopy()
		smSameSpec.SetUID("uid-same-spec-inplace")
		_ = unstructured.SetNestedField(smSameSpec.Object, run2Pod.Name, "spec", "workloadName")
		_ = unstructured.SetNestedField(smSameSpec.Object, run2Pod.Name, "spec", "jobName")
		_ = unstructured.SetNestedField(smSameSpec.Object, wantFP, "spec", "specFingerprint")
		_ = unstructured.SetNestedField(smSameSpec.Object, true, "status", "gcCleanedUp")
		sameAnns := smSameSpec.GetAnnotations()
		sameAnns[workload.AnnotationMaxFallbackSnapshots] = "0"
		smSameSpec.SetAnnotations(sameAnns)
		dynInPlace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smSameSpec)
		ctrlInPlace := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynInPlace,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlInPlace.reconcileWorkloads(ctx)
		smInPlaceAfter, err := dynInPlace.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get in-place reset Hibernaut: %v", err)
		}
		if smInPlaceAfter.GetUID() != "uid-same-spec-inplace" {
			t.Fatalf("expected in-place reset to preserve CR UID %q (not delete+recreate), got %q", "uid-same-spec-inplace", smInPlaceAfter.GetUID())
		}
		if ph, _, _ := unstructured.NestedString(smInPlaceAfter.Object, "status", "phase"); ph != "Pending" {
			t.Fatalf("expected in-place reset phase=Pending, got %q", ph)
		}
		for _, staleField := range []string{
			"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID", "restoreTargetSnapshotID",
			"exhaustedSnapshotID", "activeRestoreSnapshotID", "activeRestoreStartedAt",
			"preemptedNode", "targetAccelerator", "gcFirstFailedAt",
		} {
			if val, _, _ := unstructured.NestedString(smInPlaceAfter.Object, "status", staleField); val != "" {
				t.Fatalf("in-place reset left stale status.%s=%q", staleField, val)
			}
		}
		if ke, _, _ := unstructured.NestedBool(smInPlaceAfter.Object, "status", "kueueEvicted"); ke {
			t.Fatalf("in-place reset left status.kueueEvicted=true")
		}
		for _, annKey := range []string{annOwnerUID, annRecordedGCSnapshots, annExpiredSnapshotID, workload.AnnotationMaxFallbackSnapshots} {
			if v := smInPlaceAfter.GetAnnotations()[annKey]; v != "" {
				t.Fatalf("in-place reset left stale annotation %s=%q", annKey, v)
			}
		}
		inPlaceAuth := smInPlaceAfter.GetAnnotations()[annAuthorizedGC]
		if strings.Contains(inPlaceAuth, "node-1") || strings.Contains(inPlaceAuth, "abcd-snap-r1") {
			t.Fatalf("in-place reset left stale Run 1 authorized-gc entries: %q", inPlaceAuth)
		}

		// (iv) Immutable-spec Completed KindPod CR with an external finalizer: reconcileWorkloads strips ONLY
		// gcFinalizer, requests Delete (setting DeletionTimestamp so the external controller wakes up),
		// and subsequent reconcileWorkloads skips the terminating CR without mutating status!
		smExtReset := completedRun1SM.DeepCopy()
		smExtReset.SetUID("uid-ext-reset-run1")
		smExtReset.SetFinalizers([]string{gcFinalizer, "external.controller.io/hold"})
		_ = unstructured.SetNestedField(smExtReset.Object, true, "status", "gcCleanedUp")
		dynExtReset := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smExtReset)
		var extResetDeleteCalls atomic.Int32
		dynExtReset.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			extResetDeleteCalls.Add(1)
			cur, gErr := dynExtReset.Tracker().Get(hibernautGVR, "ml", resetTarget.HibernautName)
			if gErr == nil {
				if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
					cp := u.DeepCopy()
					delTS := metav1.NewTime(curNow)
					cp.SetDeletionTimestamp(&delTS)
					_ = dynExtReset.Tracker().Update(hibernautGVR, cp, "ml")
					return true, nil, nil
				}
			}
			return false, nil, nil
		})
		ctrlExtReset := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynExtReset,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlExtReset.reconcileWorkloads(ctx)
		if extResetDeleteCalls.Load() != 1 {
			t.Fatalf("expected reconcileWorkloads to request Delete once to wake external finalizer, got %d", extResetDeleteCalls.Load())
		}
		smExtResetAfter, err := dynExtReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get terminating Hibernaut with external finalizer: %v", err)
		}
		if smExtResetAfter.GetDeletionTimestamp() == nil {
			t.Fatalf("expected DeletionTimestamp != nil so external finalizer controller wakes up instead of deadlocking")
		}
		if fins := smExtResetAfter.GetFinalizers(); len(fins) != 1 || fins[0] != "external.controller.io/hold" {
			t.Fatalf("expected only external finalizer preserved, got %v", fins)
		}
		// Second reconcile pass while CR is terminating must not re-delete or mutate status.targetNode.
		ctrlExtReset.reconcileWorkloads(ctx)
		if extResetDeleteCalls.Load() != 1 {
			t.Fatalf("expected no duplicate Delete calls while CR is already terminating, got %d", extResetDeleteCalls.Load())
		}
		smExtResetPass2, _ := dynExtReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if tn, _, _ := unstructured.NestedString(smExtResetPass2.Object, "status", "targetNode"); tn != "" {
			t.Fatalf("expected terminating CR not mutated with targetNode=%q", tn)
		}
	})

	// 2C: resetStaleHibernautForRecreatedWorkload removes ONLY gcFinalizer, requests Delete to wake
	// third-party finalizer controllers (setting DeletionTimestamp), and preserves external finalizers.
	t.Run("2C_resetStaleHibernautForRecreatedWorkload_preserves_external_finalizers", func(t *testing.T) {
		smExt := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "ext-fin-recreate",
					"namespace":  "ml",
					"uid":        "uid-ext-fin-recreate",
					"finalizers": []interface{}{gcFinalizer, "external.controller.io/protect"},
				},
				"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pod-old"},
				"status": map[string]interface{}{"phase": "Completed", "gcCleanedUp": true},
			},
		}
		dynExt := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smExt)
		// Simulate real Kubernetes apiserver finalizer semantics: Delete sets DeletionTimestamp
		// while leaving the CR present until external finalizers are removed.
		var delCalls atomic.Int32
		dynExt.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			delCalls.Add(1)
			cur, gErr := dynExt.Tracker().Get(hibernautGVR, "ml", "ext-fin-recreate")
			if gErr == nil {
				if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
					cp := u.DeepCopy()
					delTS := metav1.NewTime(curNow)
					cp.SetDeletionTimestamp(&delTS)
					_ = dynExt.Tracker().Update(hibernautGVR, cp, "ml")
					return true, nil, nil
				}
			}
			return false, nil, nil
		})
		ctrlExt := &Controller{dynClient: dynExt, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		podNew := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-new", Namespace: "ml"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		_, err := ctrlExt.resetStaleHibernautForRecreatedWorkload(ctx, smExt, workload.Target{
			Namespace:     "ml",
			HibernautName: "ext-fin-recreate",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "pod-new",
			LogicalKey:    "ml/ext-fin-recreate",
		}, podNew, false)
		if err == nil || !strings.Contains(err.Error(), "external finalizers") {
			t.Fatalf("expected retryable external finalizers error, got %v", err)
		}
		if delCalls.Load() != 1 {
			t.Fatalf("expected Delete requested once to trigger external finalizer cleanup, got %d", delCalls.Load())
		}
		afterSM, getErr := dynExt.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ext-fin-recreate", metav1.GetOptions{})
		if getErr != nil {
			t.Fatalf("expected CR still present while external finalizer remains, err=%v", getErr)
		}
		if afterSM.GetDeletionTimestamp() == nil {
			t.Fatalf("expected DeletionTimestamp != nil so external finalizer controller wakes up instead of deadlocking")
		}
		fins := afterSM.GetFinalizers()
		if len(fins) != 1 || fins[0] != "external.controller.io/protect" {
			t.Fatalf("expected only external finalizer preserved (gcFinalizer removed), got %v", fins)
		}
	})

	// 3F (controller): handleMutatePod selects restoreTargetSnapshotID == previousSnapshotID even when exhaustedSnapshotID == lastSnapshotID.
	t.Run("3F_mutatePod_selects_previousSnapshotID_when_lastSnapshotID_exhausted", func(t *testing.T) {
		isCtrl := true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-fb-pod-2",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "job-fb"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "job-fb", UID: "uid-job-fb",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch:v1",
				Command: []string{"python", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}}},
		}
		jobFB := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "job-fb", Namespace: "ml", UID: "uid-job-fb"},
		}
		target, _ := workload.ResolvePodTarget(pod)
		smFB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        target.HibernautName,
					"namespace":   "ml",
					"uid":         "uid-sm-fb",
					"annotations": map[string]interface{}{annOwnerUID: "uid-job-fb"},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindJob,
					"workloadName":    "job-fb",
					"logicalKey":      target.LogicalKey,
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindJob, &pod.Spec),
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          "abcd-snap-n",
					"previousSnapshotID":      "abcd-snap-n-1",
					"restoreTargetSnapshotID": "abcd-snap-n-1",
					"exhaustedSnapshotID":     "abcd-snap-n",
				},
			},
		}
		dynFB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smFB)
		ctrlFB := &Controller{clientset: k8sfake.NewSimpleClientset(jobFB), dynClient: dynFB, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		rawPod, _ := json.Marshal(pod)
		resp := ctrlFB.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-fb-prev",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), "abcd-snap-n-1") {
			t.Fatalf("expected mutatePod to inject restore-from=abcd-snap-n-1 despite exhaustedSnapshotID==lastSnapshotID, allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
	})
}
