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
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func dynamicfakeClientForTest(scheme *runtime.Scheme, listKinds map[schema.GroupVersionResource]string, objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, objs...)
}

func TestWebhookUploadBucketOverridePropagationAndNotWritableRejection(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")

	gcsClient, gcsSrv := newFakeControllerGCS(t, "primary-bkt", "hibernaut")
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	job, pod := makeGPUJobAndPod("default", "override-job", map[string]string{
		annSnapshotBucket: "zonal-a-bkt",
	})
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		gcsClient:           gcsClient,
		localBucket:         "local-reg-bkt",
		bucketsByZone:       map[string]string{"us-central1-a": "zonal-a-bkt", "us-central1-b": "zonal-b-bkt"},
		retiredBuckets:      []string{"retired-bkt"},
		stateBucketExplicit: true,
		storageURI:          "gs://primary-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		log:                 logr.Discard(),
	}

	// 1. First-launch Pod with user-supplied snapshot-bucket in W (zonal-a-bkt):
	//    webhook stamps controller-owned hibernaut.gke.io/upload-bucket=zonal-a-bkt,
	//    strips snapshot-bucket, emits ZERO SnapshotBucketNotWritable warnings, and persists
	//    status.uploadBucketOverride on the Hibernaut CR.
	rawPod, _ := json.Marshal(pod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-writable-override",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected allowed first-launch Pod with writable snapshot-bucket, got %+v", resp.Result)
	}
	anns := extractPatchedPodAnnotations(t, resp.Patch)
	if anns[annSnapshotBucket] != "" {
		t.Fatalf("expected user snapshot-bucket stripped on first launch, got %q", anns[annSnapshotBucket])
	}
	if anns[workload.AnnotationUploadBucket] != "zonal-a-bkt" {
		t.Fatalf("expected controller-stamped upload-bucket=zonal-a-bkt, got %q", anns[workload.AnnotationUploadBucket])
	}
	if len(resp.Warnings) != 0 {
		t.Fatalf("expected zero warnings for writable snapshot-bucket, got %+v", resp.Warnings)
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "override-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotOverride, _, _ := unstructured.NestedString(sm.Object, "status", "uploadBucketOverride")
	if gotOverride != "zonal-a-bkt" {
		t.Fatalf("expected status.uploadBucketOverride=zonal-a-bkt persisted on Hibernaut CR, got %q", gotOverride)
	}

	// 2. Replacement Pod restoring a committed snapshot from a DIFFERENT bucket (peer-ro-bkt):
	//    webhook stamps snapshot-bucket=peer-ro-bkt (restore source in A) AND inherits
	//    upload-bucket=zonal-a-bkt (from status.uploadBucketOverride in W).
	snapID := "a1b2-snap-override-1700000000"
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("peer-ro-bkt"), "default", snapID, "trainer")
	_ = gcsSrv // keep referenced
	_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, snapID, "status", "lastSnapshotID")
	_ = unstructured.SetNestedField(sm.Object, "peer-ro-bkt", "status", "snapshotBucket")
	_ = unstructured.SetNestedField(sm.Object, "trainer", "status", "containerName")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, replPod := makeGPUJobAndPod("default", "override-job", nil)
	replPod.Name = "override-job-repl"
	rawRepl, _ := json.Marshal(replPod)
	respRepl := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-repl-inherit-override",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawRepl},
	})
	if !respRepl.Allowed {
		t.Fatalf("expected allowed replacement Pod, got %+v", respRepl.Result)
	}
	replAnns := extractPatchedPodAnnotations(t, respRepl.Patch)
	if replAnns[annSnapshotBucket] != "peer-ro-bkt" {
		t.Fatalf("expected replacement snapshot-bucket=peer-ro-bkt, got %q", replAnns[annSnapshotBucket])
	}
	if replAnns[workload.AnnotationUploadBucket] != "zonal-a-bkt" {
		t.Fatalf("expected replacement to inherit upload-bucket=zonal-a-bkt, got %q", replAnns[workload.AnnotationUploadBucket])
	}

	// 3. Moving zonal-a-bkt into retiredBuckets immediately stops stamping upload-bucket on new replacements
	//    while preserving restores from zonal-a-bkt (O <= A).
	ctrl.bucketsByZone = map[string]string{"us-central1-b": "zonal-b-bkt"}
	ctrl.retiredBuckets = []string{"retired-bkt", "zonal-a-bkt"}
	respAfterRetire := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-repl-after-retire",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawRepl},
	})
	if !respAfterRetire.Allowed {
		t.Fatalf("expected allowed replacement Pod after bucket retirement, got %+v", respAfterRetire.Result)
	}
	afterRetireAnns := extractPatchedPodAnnotations(t, respAfterRetire.Patch)
	if afterRetireAnns[workload.AnnotationUploadBucket] != "" {
		t.Fatalf("expected retired bucket omitted from upload-bucket on new replacement Pod, got %q", afterRetireAnns[workload.AnnotationUploadBucket])
	}

	// 4. First-launch Pod specifying retired-bkt (in O \ W) is rejected as not writable with Warning SnapshotBucketNotWritable.
	job2, podRetired := makeGPUJobAndPod("default", "retired-reject-job", map[string]string{
		annSnapshotBucket: "retired-bkt",
	})
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, job2, metav1.CreateOptions{})
	rawRetired, _ := json.Marshal(podRetired)
	respRet := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-retired-reject",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawRetired},
	})
	if !respRet.Allowed {
		t.Fatalf("expected Pod admitted with non-writable annotation stripped, got %+v", respRet.Result)
	}
	retAnns := extractPatchedPodAnnotations(t, respRet.Patch)
	if retAnns[annSnapshotBucket] != "" || retAnns[workload.AnnotationUploadBucket] != "" {
		t.Fatalf("expected non-writable retired-bkt stripped without stamping upload-bucket, got anns=%+v", retAnns)
	}
	evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	foundNotWritable := false
	for _, ev := range evs.Items {
		if ev.Reason == workload.EventReasonSnapshotBucketNotWritable && ev.Type == corev1.EventTypeWarning {
			foundNotWritable = true
			break
		}
	}
	if !foundNotWritable {
		t.Fatalf("expected Warning Event %s for retired bucket on first launch, got %+v", workload.EventReasonSnapshotBucketNotWritable, evs.Items)
	}
}

func TestOrphanSweeperFencingResumabilityBatchedConfirmAndRetiredDrain(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-1")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	baseNow := time.Unix(1796000000, 0).UTC()
	curNow := baseNow

	type mockBucketData struct {
		snaps  map[string]map[string]bool // ns -> snapID -> exists
		states map[string]gcsstore.WorkloadState
	}
	var mu sync.Mutex
	buckets := map[string]*mockBucketData{
		"primary-bkt": {snaps: map[string]map[string]bool{}, states: map[string]gcsstore.WorkloadState{}},
		"zonal-a-bkt": {snaps: map[string]map[string]bool{}, states: map[string]gcsstore.WorkloadState{}},
		"retired-bkt": {snaps: map[string]map[string]bool{}, states: map[string]gcsstore.WorkloadState{}},
		"peer-ro-1":   {snaps: map[string]map[string]bool{}, states: map[string]gcsstore.WorkloadState{}},
	}
	failListBuckets := map[string]bool{}
	var peerDeleteHits atomic.Int32

	oldTS := baseNow.Add(-2 * time.Hour).Unix()
	addSnap := func(bkt, ns, id string) {
		mu.Lock()
		defer mu.Unlock()
		if buckets[bkt].snaps[ns] == nil {
			buckets[bkt].snaps[ns] = map[string]bool{}
		}
		buckets[bkt].snaps[ns][id] = true
	}

	// Seed 5 expired orphans in zonal-a-bkt across 2 namespaces, 1 in retired-bkt, 1 in peer-ro-1.
	for i := 0; i < 5; i++ {
		ns := "ns-alpha"
		if i%2 == 1 {
			ns = "ns-beta"
		}
		addSnap("zonal-a-bkt", ns, fmt.Sprintf("a00%d-snap-zonal-%d-%d", i, i, oldTS))
	}
	livePodSnap := fmt.Sprintf("b001-snap-podref-%d", oldTS)
	addSnap("zonal-a-bkt", "ns-alpha", livePodSnap)

	retiredSnap := fmt.Sprintf("c001-snap-retired-%d", oldTS)
	addSnap("retired-bkt", "ns-alpha", retiredSnap)

	peerSnap := fmt.Sprintf("d001-snap-peer-%d", oldTS)
	addSnap("peer-ro-1", "ns-alpha", peerSnap)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/storage/v1/b/"), "/")
		if len(parts) < 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		bkt := parts[0]
		mu.Lock()
		bd := buckets[bkt]
		failList := failListBuckets[bkt]
		mu.Unlock()
		if bd == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if r.Method == http.MethodDelete {
			if bkt == "peer-ro-1" {
				peerDeleteHits.Add(1)
			}
			// Extract ns & snapID from object path: hibernaut/ns/<ns>/<snapID>/...
			objPath := strings.Join(parts[2:], "/")
			segs := strings.Split(objPath, "/")
			if len(segs) >= 4 && segs[1] == "ns" {
				mu.Lock()
				delete(bd.snaps[segs[2]], segs[3])
				mu.Unlock()
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if r.Method == http.MethodGet && parts[1] == "o" && len(parts) == 2 {
			q := r.URL.Query()
			prefix := q.Get("prefix")
			delimiter := q.Get("delimiter")
			maxResults, _ := strconv.Atoi(q.Get("maxResults"))
			if maxResults <= 0 {
				maxResults = 1000
			}
			afterKey := q.Get("pageToken")

			// WorkloadState listing
			if strings.HasPrefix(prefix, "hibernaut/workloads/") {
				mu.Lock()
				var items []map[string]string
				for k := range bd.states {
					items = append(items, map[string]string{
						"name":    "hibernaut/workloads/" + gcsstore.SanitizeLogicalKey(k) + "/state.json",
						"updated": curNow.Format(time.RFC3339Nano),
					})
				}
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
				return
			}

			if failList {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}

			// Delimited prefix listing
			if delimiter == "/" {
				var all []string
				mu.Lock()
				switch prefix {
				case "hibernaut/":
					all = []string{"hibernaut/ns/", "hibernaut/workloads/"}
				case "hibernaut/ns/":
					for ns, m := range bd.snaps {
						if len(m) > 0 {
							all = append(all, "hibernaut/ns/"+ns+"/")
						}
					}
					sort.Strings(all)
				default:
					if strings.HasPrefix(prefix, "hibernaut/ns/") {
						ns := strings.TrimSuffix(strings.TrimPrefix(prefix, "hibernaut/ns/"), "/")
						for id := range bd.snaps[ns] {
							all = append(all, prefix+id+"/")
						}
						sort.Strings(all)
					}
				}
				mu.Unlock()
				startIdx := 0
				if afterKey != "" {
					startIdx = sort.Search(len(all), func(i int) bool { return all[i] > afterKey })
				}
				end := min(startIdx+maxResults, len(all))
				var page []string
				if startIdx < len(all) {
					page = all[startIdx:end]
				}
				nextTok := ""
				if end < len(all) && len(page) > 0 {
					nextTok = page[len(page)-1]
				}
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"prefixes":      page,
					"nextPageToken": nextTok,
				})
				return
			}

			// Un-delimited snapshot object listing (for DeleteSnapshotInNamespace)
			var items []map[string]string
			if strings.HasPrefix(prefix, "hibernaut/ns/") {
				rest := strings.TrimPrefix(prefix, "hibernaut/ns/")
				segs := strings.Split(strings.TrimSuffix(rest, "/"), "/")
				if len(segs) >= 2 {
					mu.Lock()
					if bd.snaps[segs[0]][segs[1]] {
						items = append(items, map[string]string{
							"name": prefix + "trainer/gcs-index.json",
							"size": "128",
						})
					}
					mu.Unlock()
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
			return
		}

		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	// Live Pod in ns-alpha referencing livePodSnap via restore-from (must NEVER be deleted).
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "active-restore-pod",
			Namespace: "ns-alpha",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				annRestoreFrom: pendingRestorePrefix + livePodSnap,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	k8sClient := k8sfake.NewSimpleClientset(livePod)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)

	var podListsByNS sync.Map
	var hibListsByNS sync.Map
	k8sClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		la := action.(k8stesting.ListAction)
		if !strings.Contains(la.GetListRestrictions().Labels.String(), labelEnabled+"=true") {
			t.Errorf("expected label-selected live Pod list (%s=true), got %q", labelEnabled, la.GetListRestrictions().Labels.String())
		}
		ns := la.GetNamespace()
		v, _ := podListsByNS.LoadOrStore(ns, &atomic.Int32{})
		v.(*atomic.Int32).Add(1)
		return false, nil, nil
	})
	dynClient.PrependReactor("list", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ns := action.GetNamespace()
		v, _ := hibListsByNS.LoadOrStore(ns, &atomic.Int32{})
		v.(*atomic.Int32).Add(1)
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		bucketsByZone:              map[string]string{"us-central1-a": "zonal-a-bkt"},
		retiredBuckets:             []string{"retired-bkt"},
		podNamespace:               "hibernaut-system",
		podName:                    "hibernaut-controller-0",
		orphanSweepGraceSec:        600,
		orphanSweepPageSize:        2,
		orphanSweepReconcilePeriod: 5 * time.Second,
		nowFn:                      func() time.Time { return curNow },
		log:                        logr.Discard(),
	}
	ctrl.leaderTerm.Store(1)

	// 1. Stale refSnapshot (> 2 * reconcilePeriod = 10s) MUST skip deletions!
	ctrl.publishOrphanRefSnapshot(nil, nil, curNow.Add(-15*time.Second))
	if ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected runOrphanSweeperOnce to skip stale refSnapshot")
	}

	// 2. Wrong leaderTerm (deposed leader) MUST skip deletions!
	ctrl.publishOrphanRefSnapshot(nil, nil, curNow)
	if ctrl.runOrphanSweeperOnce(ctx, 999) {
		t.Fatal("expected runOrphanSweeperOnce to skip mismatched leaderTerm")
	}

	// 3. Isolate ListSnapshotRefsPage error on zonal-a-bkt while retired-bkt still sweeps cleanly!
	mu.Lock()
	failListBuckets["zonal-a-bkt"] = true
	mu.Unlock()
	if !ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected healthy runOrphanSweeperOnce to execute")
	}
	mu.Lock()
	retiredRemainingAfterPass1 := len(buckets["retired-bkt"].snaps["ns-alpha"])
	zonalRemainingAfterFail := len(buckets["zonal-a-bkt"].snaps["ns-alpha"]) + len(buckets["zonal-a-bkt"].snaps["ns-beta"])
	mu.Unlock()
	if retiredRemainingAfterPass1 != 0 {
		t.Fatalf("expected retired-bkt orphan swept despite zonal-a-bkt list error, remaining=%d", retiredRemainingAfterPass1)
	}
	if zonalRemainingAfterFail != 6 {
		t.Fatalf("expected zonal-a-bkt untouched during list error, remaining=%d", zonalRemainingAfterFail)
	}

	// 4. Clear list fault on zonal-a-bkt; reset per-cycle List counters and run pass to verify:
	//    - paginated listing cleans all 5 expired orphans across ns-alpha and ns-beta
	//    - livePodSnap stays protected
	//    - O(namespaces) batched live confirmation: <= 1 Hibernaut List and <= 1 Pod List per candidate namespace!
	//    - 0 delete calls to peer-ro-1!
	mu.Lock()
	delete(failListBuckets, "zonal-a-bkt")
	mu.Unlock()
	podListsByNS.Range(func(k, _ any) bool { podListsByNS.Delete(k); return true })
	hibListsByNS.Range(func(k, _ any) bool { hibListsByNS.Delete(k); return true })

	ctrl.publishOrphanRefSnapshot(nil, nil, curNow)
	if !ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected second sweep cycle to run")
	}
	mu.Lock()
	if !buckets["zonal-a-bkt"].snaps["ns-alpha"][livePodSnap] {
		t.Fatalf("live Pod restore-from snapshot %s was erroneously swept", livePodSnap)
	}
	if got := len(buckets["zonal-a-bkt"].snaps["ns-alpha"]) + len(buckets["zonal-a-bkt"].snaps["ns-beta"]); got != 1 {
		t.Fatalf("expected only livePodSnap remaining in zonal-a-bkt, got %d", got)
	}
	if !buckets["peer-ro-1"].snaps["ns-alpha"][peerSnap] {
		t.Fatalf("peer bucket snapshot %s was modified", peerSnap)
	}
	mu.Unlock()
	if peerDeleteHits.Load() != 0 {
		t.Fatalf("expected 0 deletes against peer-ro-1, got %d", peerDeleteHits.Load())
	}
	for _, ns := range []string{"ns-alpha", "ns-beta"} {
		if v, ok := podListsByNS.Load(ns); ok && v.(*atomic.Int32).Load() > 1 {
			t.Fatalf("expected <= 1 live Pod List for namespace %s in cycle, got %d", ns, v.(*atomic.Int32).Load())
		}
		if v, ok := hibListsByNS.Load(ns); ok && v.(*atomic.Int32).Load() > 1 {
			t.Fatalf("expected <= 1 live Hibernaut List for namespace %s in cycle, got %d", ns, v.(*atomic.Int32).Load())
		}
	}

	// 5. Retired bucket drain lifecycle:
	//    Pass 1 above deleted retiredSnap (saw 1 object during pass -> clean count = 0).
	//    Pass 2 above saw 0 objects & 0 refs -> clean count = 1 (NOT emitted yet!).
	//    Pass 3 now sees 0 objects & 0 refs -> 2 consecutive clean full passes -> emits Normal RetiredBucketDrained!
	hasDrainedEvent := func() bool {
		evs, _ := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
		for _, ev := range evs.Items {
			if ev.Reason == events.ReasonRetiredBucketDrained && ev.Type == corev1.EventTypeNormal && strings.Contains(ev.Message, "retired-bkt") {
				return true
			}
		}
		return false
	}
	if hasDrainedEvent() {
		t.Fatal("RetiredBucketDrained emitted prematurely after only 1 clean full pass")
	}
	ctrl.publishOrphanRefSnapshot(nil, nil, curNow)
	if !ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected third sweep cycle to run")
	}
	if !hasDrainedEvent() {
		t.Fatal("expected Normal Event RetiredBucketDrained after 2 consecutive clean full passes with 0 objects and 0 refs")
	}
	prom := metrics.Default().RenderText()
	if !strings.Contains(prom, `hibernaut_owned_bucket_snapshots{bucket="retired-bkt"} 0`) {
		t.Fatalf("expected hibernaut_owned_bucket_snapshots{bucket=\"retired-bkt\"} 0 in /metrics")
	}
	if !strings.Contains(prom, `hibernaut_orphan_sweep_full_passes_total{bucket="retired-bkt"}`) {
		t.Fatalf("expected hibernaut_orphan_sweep_full_passes_total for retired-bkt in /metrics")
	}
}

func TestOrphanSweeperRotationNoStarvationAndBudgetCutoffClassification(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	slowBuckets := map[string]bool{
		"rot-primary-bkt": true,
		"rot-zonal-a-bkt": true,
		"rot-zonal-b-bkt": true,
		"rot-zonal-c-bkt": true,
	}
	var slowDelayMs atomic.Int64
	slowDelayMs.Store(140)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/storage/v1/b/"), "/")
		if len(parts) < 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		bkt := parts[0]
		prefix := r.URL.Query().Get("prefix")
		if strings.HasPrefix(prefix, "hibernaut/workloads/") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		if slowBuckets[bkt] {
			delay := time.Duration(slowDelayMs.Load()) * time.Millisecond
			timer := time.NewTimer(delay)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"prefixes":[]}`))
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("rot-primary-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	k8sClient := k8sfake.NewSimpleClientset()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)
	now := time.Unix(1796100000, 0).UTC()

	// Part A: outer sweepCtx cutoff (90ms < 140ms slow bucket delay) while parentCtx is alive:
	//   - 4 slow leading buckets fill Wave 1 (limit=4), so without round-robin rotation the
	//     5th bucket (rot-retired-tail-bkt) would starve forever.
	//   - Round-robin rotation moves rot-retired-tail-bkt into Wave 1 on cycle 2 and completes
	//     its full pass cleanly.
	//   - Outer sweepCtx deadline at 0 pages MUST NOT increment hibernaut_orphan_sweep_errors_total.
	ctrl := &Controller{
		clientset: k8sClient,
		dynClient: dynClient,
		gcsClient: gcsClient,
		bucketsByZone: map[string]string{
			"us-central1-a": "rot-zonal-a-bkt",
			"us-central1-b": "rot-zonal-b-bkt",
			"us-central1-c": "rot-zonal-c-bkt",
		},
		retiredBuckets:             []string{"rot-retired-tail-bkt"},
		podNamespace:               "hibernaut-system",
		podName:                    "hibernaut-controller-0",
		orphanSweepTimeout:         90 * time.Millisecond,
		orphanListBucketTimeout:    300 * time.Millisecond,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrl.leaderTerm.Store(1)
	ctrl.publishOrphanRefSnapshot(nil, nil, now)

	errsBefore := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
	tailBefore := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="rot-retired-tail-bkt"}`)

	for i := 0; i < 3; i++ {
		if !ctrl.runOrphanSweeperOnce(ctx, 1) {
			t.Fatalf("cycle %d skipped unexpectedly", i)
		}
	}
	errsAfterOuter := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
	if errsAfterOuter != errsBefore {
		t.Fatalf("outer sweepCtx budget cutoff incremented hibernaut_orphan_sweep_errors_total (%d -> %d), want no error increment", errsBefore, errsAfterOuter)
	}
	tailAfter := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="rot-retired-tail-bkt"}`)
	if tailAfter <= tailBefore {
		t.Fatalf("expected round-robin rotation to let tail retired bucket complete a full pass (%d -> %d)", tailBefore, tailAfter)
	}

	// Part B: a genuinely hung bucket exhausting its own per-bucket timeout (60ms) at 0 pages
	// while outer sweepCtx (1s) is still alive MUST increment hibernaut_orphan_sweep_errors_total.
	ctrlHung := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		podNamespace:               "hibernaut-system",
		podName:                    "hibernaut-controller-0",
		orphanSweepTimeout:         1 * time.Second,
		orphanListBucketTimeout:    60 * time.Millisecond,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrlHung.leaderTerm.Store(1)
	ctrlHung.publishOrphanRefSnapshot(nil, nil, now)
	if !ctrlHung.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("hung bucket sweep skipped unexpectedly")
	}
	errsAfterHung := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_orphan_sweep_errors_total")
	if errsAfterHung <= errsAfterOuter {
		t.Fatalf("expected genuinely hung bucket (bktCtx timeout at 0 pages while sweepCtx alive) to increment hibernaut_orphan_sweep_errors_total (%d -> %d)", errsAfterOuter, errsAfterHung)
	}
}

func TestRetiredBucketDrainedIgnoresUploadOverrideAndRestoredPodBucket(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix := r.URL.Query().Get("prefix")
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(prefix, "hibernaut/workloads/") {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"prefixes":[]}`))
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	now := time.Unix(1796200000, 0).UTC()
	// Active CR still retains historical uploadBucketOverride and bucket names with EMPTY snapshot IDs.
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "stale-override-job",
				"namespace":  "ml",
				"uid":        "uid-stale-ov",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "stale-override-job",
			},
			"status": map[string]interface{}{
				"phase":                    "Running",
				"uploadBucketOverride":     "retired-drain-bkt",
				"snapshotBucket":           "retired-drain-bkt",
				"lastSnapshotID":           "",
				"activeRestoreSnapshotID":  "",
				"previousSnapshotBucket":   "retired-drain-bkt",
				"previousSnapshotID":       "",
				"inProgressSnapshotBucket": "retired-drain-bkt",
				"inProgressSnapshotID":     "",
			},
		},
	}
	// Running Pod still carries upload-bucket and already-restored snapshot-bucket pointing to retired-drain-bkt.
	restoredPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "stale-override-job-0",
			Namespace: "ml",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationUploadBucket: "retired-drain-bkt",
				annSnapshotBucket:               "retired-drain-bkt",
				annRestoreFrom:                  "aaaa-snap-done-1700000000",
				"hibernaut.gke.io/restored":     "true",
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	k8sClient := k8sfake.NewSimpleClientset(restoredPod)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds, sm)

	ctrl := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		retiredBuckets:             []string{"retired-drain-bkt"},
		podNamespace:               "hibernaut-system",
		podName:                    "hibernaut-controller-0",
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrl.leaderTerm.Store(1)

	// Reconcile publishes refSnapshot; verify retired-drain-bkt is NOT pinned by stale metadata.
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"ml/stale-override-job": true})
	snap := ctrl.orphanRefSnap.Load()
	if snap == nil {
		t.Fatal("expected orphanRefSnap published by reconcileHibernautsAndGC")
	}
	if snap.refBuckets["retired-drain-bkt"] {
		t.Fatalf("expected retired-drain-bkt NOT pinned by uploadBucketOverride/empty-ID bucket/restored Pod, got refBuckets=%+v", snap.refBuckets)
	}

	// Two consecutive clean full passes MUST emit RetiredBucketDrained.
	for i := 0; i < 2; i++ {
		if !ctrl.runOrphanSweeperOnce(ctx, 1) {
			t.Fatalf("sweep pass %d skipped unexpectedly", i+1)
		}
	}
	evs, _ := k8sClient.CoreV1().Events("hibernaut-system").List(ctx, metav1.ListOptions{})
	found := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonRetiredBucketDrained && ev.Type == corev1.EventTypeNormal && strings.Contains(ev.Message, "retired-drain-bkt") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected RetiredBucketDrained event after 2 clean passes, got %+v", evs.Items)
	}
}

func TestPersistUploadBucketOverrideDetectsStaleCRDSchema(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "stale-crd-ov", "namespace": "default", "uid": "uid-stale-crd"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "stale-crd-ov"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfakeClientForTest(scheme, listKinds, sm)
	// Simulate an un-upgraded v0.2.0 CRD pruning status.uploadBucketOverride on UpdateStatus.
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua, ok := action.(k8stesting.UpdateAction)
		if !ok || ua.GetSubresource() != "status" {
			return false, nil, nil
		}
		u := ua.GetObject().(*unstructured.Unstructured).DeepCopy()
		if st, ok, _ := unstructured.NestedMap(u.Object, "status"); ok && st != nil {
			delete(st, "uploadBucketOverride")
			_ = unstructured.SetNestedMap(u.Object, st, "status")
		}
		return true, u, nil
	})

	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		podNamespace:     "hibernaut-system",
		podName:          "hibernaut-controller-0",
		log:              logr.Discard(),
	}
	_ = ctrl.persistUploadBucketOverrideOnHibernaut(ctx, sm, "default", "zonal-a-bkt")

	evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	found := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonStaleHibernautCRDSchema && ev.Type == corev1.EventTypeWarning && strings.Contains(ev.Message, "uploadBucketOverride") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected Warning Event %s mentioning uploadBucketOverride when CRD prunes it, got %+v", events.ReasonStaleHibernautCRDSchema, evs.Items)
	}
}

func TestCompletionGCTargetsRecordedOwnedBucketsAndSkipMetrics(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	var mu sync.Mutex
	snapBucketsHit := map[string]int{}
	stateBucketsHit := map[string]int{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/storage/v1/b/"), "/")
		if len(parts) < 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		bkt := parts[0]
		mu.Lock()
		if strings.Contains(r.URL.RawQuery, "hibernaut%2Fworkloads%2F") || strings.Contains(r.URL.Path, "workloads") || strings.Contains(r.URL.Query().Get("prefix"), "workloads") {
			stateBucketsHit[bkt]++
		} else {
			snapBucketsHit[bkt]++
		}
		mu.Unlock()
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet && parts[1] == "o" && len(parts) == 2 {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	ctrl := &Controller{
		gcsClient:   gcsClient,
		localBucket: "local-bkt",
		bucketsByZone: map[string]string{
			"us-central1-a": "zonal-a-bkt",
			"us-central1-b": "zonal-b-bkt",
			"us-central1-c": "zonal-c-bkt",
		},
		retiredBuckets:             []string{"retired-bkt"},
		orphanSweepReconcilePeriod: 5 * time.Second,
		nowFn:                      func() time.Time { return time.Unix(1796300000, 0).UTC() },
		log:                        logr.Discard(),
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "gc-target-job", "namespace": "ml", "uid": "uid-gc-t"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "gc-target-job"},
			"status": map[string]interface{}{
				"phase":                  "Completed",
				"lastSnapshotID":         "1111-snap-cur-1700000000",
				"snapshotBucket":         "zonal-a-bkt",
				"previousSnapshotID":     "2222-snap-peer-1700000000",
				"previousSnapshotBucket": "peer-ro-bkt",
			},
		},
	}

	if _, _, err := ctrl.deleteSnapshotsForMigrationCheckedExcept(ctx, sm, nil); err != nil {
		t.Fatalf("deleteSnapshotsForMigrationCheckedExcept err: %v", err)
	}
	mu.Lock()
	if snapBucketsHit["zonal-a-bkt"] == 0 {
		mu.Unlock()
		t.Fatalf("expected recorded owned bucket zonal-a-bkt targeted during completion GC, hits=%+v", snapBucketsHit)
	}
	for _, untouched := range []string{"primary-bkt", "local-bkt", "zonal-b-bkt", "zonal-c-bkt", "retired-bkt", "peer-ro-bkt"} {
		if snapBucketsHit[untouched] != 0 {
			mu.Unlock()
			t.Fatalf("expected untouched bucket %q to receive 0 snapshot GC calls, got %d (all=%+v)", untouched, snapBucketsHit[untouched], snapBucketsHit)
		}
	}
	mu.Unlock()

	if _, err := ctrl.deleteOwnedWorkloadStateCollectingForeign(ctx, gcsClient, sm, "ml/gc-target-job", true); err != nil {
		t.Fatalf("deleteOwnedWorkloadStateCollectingForeign err: %v", err)
	}
	mu.Lock()
	for _, expectedStateBkt := range []string{"primary-bkt", "local-bkt", "retired-bkt"} {
		if stateBucketsHit[expectedStateBkt] == 0 {
			mu.Unlock()
			t.Fatalf("expected owned state bucket %q checked for WorkloadState GC, hits=%+v", expectedStateBkt, stateBucketsHit)
		}
	}
	for _, nonStateBkt := range []string{"zonal-a-bkt", "zonal-b-bkt", "zonal-c-bkt", "peer-ro-bkt"} {
		if stateBucketsHit[nonStateBkt] != 0 {
			mu.Unlock()
			t.Fatalf("expected non-state bucket %q to receive 0 WorkloadState GC calls, got %d (all=%+v)", nonStateBkt, stateBucketsHit[nonStateBkt], stateBucketsHit)
		}
	}
	mu.Unlock()

	// Verify hibernaut_orphan_sweep_skipped_total increments on skip paths.
	ctrl.leaderTerm.Store(1)
	now := ctrl.now()
	staleBefore := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_skipped_total{reason="stale_ref_snapshot"}`)
	termBefore := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_skipped_total{reason="leader_term_mismatch"}`)

	ctrl.publishOrphanRefSnapshot(nil, nil, now.Add(-30*time.Second))
	if ctrl.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected stale refSnapshot skip")
	}
	ctrl.publishOrphanRefSnapshot(nil, nil, now)
	if ctrl.runOrphanSweeperOnce(ctx, 2) {
		t.Fatal("expected leader_term_mismatch skip")
	}
	prom := metrics.Default().RenderText()
	staleAfter := parseLabeledPrometheusMetricValue(prom, `hibernaut_orphan_sweep_skipped_total{reason="stale_ref_snapshot"}`)
	termAfter := parseLabeledPrometheusMetricValue(prom, `hibernaut_orphan_sweep_skipped_total{reason="leader_term_mismatch"}`)
	if staleAfter != staleBefore+1 {
		t.Fatalf("expected stale_ref_snapshot skip counter +1, got %d -> %d", staleBefore, staleAfter)
	}
	if termAfter != termBefore+1 {
		t.Fatalf("expected leader_term_mismatch skip counter +1, got %d -> %d", termBefore, termAfter)
	}
}

func TestSweepLiveConfirmCacheContextIsolationFromCancelledBucketCtx(t *testing.T) {
	// Serve real Kubernetes Pod List over HTTP so a cancelled request context fails immediately
	// inside net/http, verifying sweepLiveConfirmCache derives confirmCtx from cycle baseCtx
	// instead of the caller's per-bucket bktCtx.
	var listCalls atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		listCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(corev1.PodList{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"},
			Items: []corev1.Pod{{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "live-restore-pod",
					Namespace:   "ns-iso",
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{annRestoreFrom: "aaaa-snap-iso-1700000000"},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}},
		})
	}))
	defer apiSrv.Close()

	realKube, err := kubernetes.NewForConfig(&rest.Config{Host: apiSrv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &Controller{
		clientset: realKube,
		log:       logr.Discard(),
	}

	liveConfirm := newSweepLiveConfirmCache(ctrl, context.Background(), time.Unix(1796400000, 0).UTC())
	cancelledBktCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// First caller passes an already-cancelled bktCtx; confirmCtx uses healthy baseCtx and succeeds!
	isRef, confirmErr := liveConfirm.isReferenced(cancelledBktCtx, "ns-iso", "aaaa-snap-iso-1700000000")
	if confirmErr || !isRef {
		t.Fatalf("expected healthy baseCtx to confirm live pod despite cancelled caller bktCtx, got isRef=%v confirmErr=%v", isRef, confirmErr)
	}
	// Sibling caller reuses the memoized result without poisoning or issuing a second List.
	isRef2, confirmErr2 := liveConfirm.isReferenced(context.Background(), "ns-iso", "bbbb-snap-unreferenced-1700000000")
	if confirmErr2 || isRef2 {
		t.Fatalf("expected memoized unreferenced result (false, false), got isRef=%v confirmErr=%v", isRef2, confirmErr2)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 live Pod List call, got %d", listCalls.Load())
	}
}

func TestSaveOrphanCursorFencedAgainstDeposedLeaderTerm(t *testing.T) {
	ctrl := &Controller{log: logr.Discard()}
	ctrl.leaderTerm.Store(1)
	// Leadership transitions to term 2 and resets sweeper state.
	ctrl.leaderTerm.Store(2)
	ctrl.resetOrphanSweeperState()

	// Deposed term-1 goroutine attempts to persist a stale cursor.
	emit := ctrl.saveOrphanCursor("zonal-a-bkt", orphanBucketCursor{
		pageToken: "stale-tok-term-1",
		inPass:    true,
	}, false, false, nil, 1, true)
	if emit {
		t.Fatal("deposed leader term must not emit drained event")
	}
	ctrl.orphanSweepMu.Lock()
	gotLen := len(ctrl.orphanCursors)
	ctrl.orphanSweepMu.Unlock()
	if gotLen != 0 {
		t.Fatalf("expected deposed leader cursor save rejected (0 stored cursors), got %d", gotLen)
	}

	// Current term-2 leader CAN save its cursor.
	ctrl.saveOrphanCursor("zonal-a-bkt", orphanBucketCursor{
		pageToken: "fresh-tok-term-2",
		inPass:    true,
	}, false, false, nil, 2, true)
	ctrl.orphanSweepMu.Lock()
	cur := ctrl.orphanCursors["zonal-a-bkt"]
	ctrl.orphanSweepMu.Unlock()
	if cur == nil || cur.pageToken != "fresh-tok-term-2" {
		t.Fatalf("expected current term-2 cursor saved, got %+v", cur)
	}
}

func TestOrphanSweeperResetsStuckInvalidPageToken(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	now := time.Unix(1796500000, 0).UTC()
	oldTS := now.Add(-2 * time.Hour).Unix()
	snaps := []string{
		fmt.Sprintf("a001-snap-tok-1-%d", oldTS),
		fmt.Sprintf("a002-snap-tok-2-%d", oldTS),
		fmt.Sprintf("a003-snap-tok-3-%d", oldTS),
	}

	var tokenErrStatus atomic.Int32 // 0 = healthy, 400 = invalid token, 500 = server error
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		prefix := q.Get("prefix")
		if strings.HasPrefix(prefix, "hibernaut/workloads/") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		tok := q.Get("pageToken")
		if tok != "" {
			if status := int(tokenErrStatus.Load()); status != 0 {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"error":"invalid page token"}`))
				return
			}
		}
		if q.Get("delimiter") == "/" {
			var page []string
			nextTok := ""
			switch prefix {
			case "hibernaut/":
				page = []string{"hibernaut/ns/"}
			case "hibernaut/ns/":
				page = []string{"hibernaut/ns/ns-tok/"}
			case "hibernaut/ns/ns-tok/":
				start := 0
				if tok != "" {
					start, _ = strconv.Atoi(tok)
				}
				if start < len(snaps) {
					page = []string{prefix + snaps[start] + "/"}
					if start+1 < len(snaps) {
						nextTok = strconv.Itoa(start + 1)
					}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"prefixes":      page,
				"nextPageToken": nextTok,
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("tok-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	k8sClient := k8sfake.NewSimpleClientset()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)

	// Case A: HTTP 400 on non-empty pageToken immediately resets cursor so next healthy cycle finishes cleanly.
	ctrl400 := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		orphanSweepGraceSec:        600,
		orphanSweepPageSize:        1,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrl400.leaderTerm.Store(1)
	ctrl400.publishOrphanRefSnapshot(nil, nil, now)
	tokenErrStatus.Store(http.StatusBadRequest)
	if !ctrl400.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected HTTP 400 sweep cycle to run")
	}
	ctrl400.orphanSweepMu.Lock()
	cur400 := ctrl400.orphanCursors["tok-bkt"]
	ctrl400.orphanSweepMu.Unlock()
	if cur400 != nil && cur400.pageToken != "" {
		t.Fatalf("expected HTTP 400 invalid pageToken to reset cursor pageToken immediately, got %+v", cur400)
	}
	tokenErrStatus.Store(0)
	passBefore := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="tok-bkt"}`)
	if !ctrl400.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected recovery cycle after HTTP 400 reset to run")
	}
	passAfter := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="tok-bkt"}`)
	if passAfter != passBefore+1 {
		t.Fatalf("expected full pass completion after HTTP 400 token reset (%d -> %d)", passBefore, passAfter)
	}

	// Case B: 3 consecutive HTTP 500s on non-empty pageToken preserve token for attempts 1-2 and reset on attempt 3.
	ctrl500 := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		orphanSweepGraceSec:        600,
		orphanSweepPageSize:        1,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrl500.leaderTerm.Store(1)
	ctrl500.publishOrphanRefSnapshot(nil, nil, now)
	tokenErrStatus.Store(http.StatusInternalServerError)

	for attempt := 1; attempt <= 2; attempt++ {
		if !ctrl500.runOrphanSweeperOnce(ctx, 1) {
			t.Fatalf("HTTP 500 attempt %d skipped", attempt)
		}
		ctrl500.orphanSweepMu.Lock()
		c := ctrl500.orphanCursors["tok-bkt"]
		ctrl500.orphanSweepMu.Unlock()
		if c == nil || c.pageToken == "" || c.consecutiveTokenErrors != attempt {
			t.Fatalf("attempt %d: expected non-empty pageToken preserved with consecutiveTokenErrors=%d, got %+v", attempt, attempt, c)
		}
	}
	// 3rd consecutive error resets cursor.
	if !ctrl500.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("HTTP 500 attempt 3 skipped")
	}
	ctrl500.orphanSweepMu.Lock()
	c3 := ctrl500.orphanCursors["tok-bkt"]
	ctrl500.orphanSweepMu.Unlock()
	if c3 != nil && c3.pageToken != "" {
		t.Fatalf("attempt 3: expected cursor pageToken reset after 3 consecutive errors, got %+v", c3)
	}
	tokenErrStatus.Store(0)
	passBefore500 := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="tok-bkt"}`)
	if !ctrl500.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("recovery cycle after 3x HTTP 500 reset skipped")
	}
	passAfter500 := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_full_passes_total{bucket="tok-bkt"}`)
	if passAfter500 != passBefore500+1 {
		t.Fatalf("expected full pass completion after 3x HTTP 500 cursor reset (%d -> %d)", passBefore500, passAfter500)
	}
}

func TestOrphanSweeperDisownedPodDoesNotPinSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const (
		snapLive     = "aaaa-snap-live-1700000000"
		snapDisowned = "bbbb-snap-disowned-1700000000"
	)
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-live",
			Namespace: "ns-dis",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				annRestoreFrom: snapLive,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	disownedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-disowned",
			Namespace: "ns-dis",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationDisownedOnPreemption: "true",
				annRestoreFrom:                          snapDisowned,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	k8sClient := k8sfake.NewSimpleClientset(livePod, disownedPod)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)
	now := time.Unix(1796600000, 0).UTC()

	// 1. Informer path: non-disowned Pod pins snapLive; disowned Pod does NOT pin snapDisowned.
	ctrlInformer := &Controller{
		clientset:    k8sClient,
		dynClient:    dynClient,
		podNamespace: "hibernaut-system",
		log:          logr.Discard(),
	}
	ctrlInformer.startLeaderInformers(ctx)
	waitForInformersReadyForTest(t, ctrlInformer)

	if !ctrlInformer.isSnapshotReferencedInInformers("ns-dis", snapLive, now) {
		t.Fatal("expected live non-disowned Pod to pin snapLive in informer index")
	}
	if ctrlInformer.isSnapshotReferencedInInformers("ns-dis", snapDisowned, now) {
		t.Fatal("expected disowned Pod NOT to pin snapDisowned in informer index")
	}

	// 2. Direct batched live confirmation path (without informers): same v0.2.0 parity contract.
	ctrlLive := &Controller{
		clientset: k8sClient,
		dynClient: dynClient,
		log:       logr.Discard(),
	}
	lc := newSweepLiveConfirmCache(ctrlLive, ctx, now)
	if ref, cerr := lc.isReferenced(ctx, "ns-dis", snapLive); cerr || !ref {
		t.Fatalf("expected live non-disowned Pod to pin snapLive in batched live confirmation, got ref=%v err=%v", ref, cerr)
	}
	if ref, cerr := lc.isReferenced(ctx, "ns-dis", snapDisowned); cerr || ref {
		t.Fatalf("expected disowned Pod NOT to pin snapDisowned in batched live confirmation, got ref=%v err=%v", ref, cerr)
	}
}

func TestOrphanSweeperDeposedAsyncDeleteAbortAndLiveConfirmError(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	t.Setenv("GCS_ALLOWED_BUCKETS", "")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	now := time.Unix(1796700000, 0).UTC()
	oldTS := now.Add(-2 * time.Hour).Unix()
	snapID := fmt.Sprintf("e001-snap-confirm-%d", oldTS)

	var deleteCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deleteCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		q := r.URL.Query()
		prefix := q.Get("prefix")
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(prefix, "hibernaut/workloads/") {
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		if q.Get("delimiter") == "/" {
			var page []string
			switch prefix {
			case "hibernaut/":
				page = []string{"hibernaut/ns/"}
			case "hibernaut/ns/":
				page = []string{"hibernaut/ns/ns-err/"}
			case "hibernaut/ns/ns-err/":
				page = []string{prefix + snapID + "/"}
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"prefixes": page})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"items": []map[string]string{{"name": prefix + "trainer/gcs-index.json", "size": "64"}},
		})
	}))
	defer srv.Close()

	gcsClient := gcsstore.NewClient("confirm-bkt", "hibernaut")
	gcsClient.BaseURL = srv.URL
	gcsClient.AllowLoopbackEndpointForTest = true
	gcsClient.RetryMaxAttempts = 1
	gcsClient.RetryBaseDelay = time.Millisecond

	k8sClient := k8sfake.NewSimpleClientset()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfakeClientForTest(scheme, listKinds)

	// Part A: Deposed leader asyncDeleteTask MUST abort before calling GCS Delete.
	ctrlDeposed := &Controller{
		clientset:          k8sClient,
		dynClient:          dynClient,
		gcsClient:          gcsClient,
		asyncDeleteCh:      make(chan asyncDeleteTask, 4),
		asyncDeletePending: make(map[string]bool),
		log:                logr.Discard(),
	}
	ctrlDeposed.leaderTerm.Store(1)
	enq, full := ctrlDeposed.enqueueAsyncOrphanSweepDeleteWithStatus(ctx, "confirm-bkt", "ns-err", snapID, nil, 1, true)
	if !enq || full {
		t.Fatalf("expected async orphan delete enqueued, got enq=%v full=%v", enq, full)
	}
	// Leadership lost before worker dequeues the task.
	ctrlDeposed.leaderTerm.Store(2)
	task := <-ctrlDeposed.asyncDeleteCh
	ctrlDeposed.runAsyncDeleteTask(ctx, task)
	if deleteCalls.Load() != 0 {
		t.Fatalf("expected deposed leader asyncDeleteTask to issue 0 GCS deletes, got %d", deleteCalls.Load())
	}

	// Part B: Live confirmation API error fails closed (returns referenced=true, confirmErr=true),
	// increments hibernaut_orphan_sweep_candidates_total{bucket="confirm-bkt",result="confirm_error"},
	// and issues 0 GCS deletes.
	dynErrClient := dynamicfakeClientForTest(scheme, listKinds)
	dynErrClient.PrependReactor("list", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("apiserver list timeout"))
	})
	ctrlErr := &Controller{
		clientset:                  k8sClient,
		dynClient:                  dynErrClient,
		gcsClient:                  gcsClient,
		orphanSweepGraceSec:        600,
		orphanSweepReconcilePeriod: 10 * time.Second,
		nowFn:                      func() time.Time { return now },
		log:                        logr.Discard(),
	}
	ctrlErr.leaderTerm.Store(1)
	ctrlErr.publishOrphanRefSnapshot(nil, nil, now)

	lc := newSweepLiveConfirmCache(ctrlErr, ctx, now)
	if ref, cerr := lc.isReferenced(ctx, "ns-err", snapID); !ref || !cerr {
		t.Fatalf("expected live confirmation API error to fail closed (true, true), got ref=%v cerr=%v", ref, cerr)
	}
	errMetricBefore := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_candidates_total{bucket="confirm-bkt",result="confirm_error"}`)
	if !ctrlErr.runOrphanSweeperOnce(ctx, 1) {
		t.Fatal("expected sweep cycle under live confirm error to run")
	}
	errMetricAfter := parseLabeledPrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_orphan_sweep_candidates_total{bucket="confirm-bkt",result="confirm_error"}`)
	if errMetricAfter != errMetricBefore+1 {
		t.Fatalf("expected confirm_error candidate counter +1, got %d -> %d", errMetricBefore, errMetricAfter)
	}
	if deleteCalls.Load() != 0 {
		t.Fatalf("expected 0 GCS deletes when live confirmation fails, got %d", deleteCalls.Load())
	}
}
