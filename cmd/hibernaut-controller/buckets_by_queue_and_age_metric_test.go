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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestControllerBucketsByQueueSetsAndAdmission(t *testing.T) {
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("S3_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_BUCKETS_BY_QUEUE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	gcsCli, _ := newFakeControllerGCS(t, "primary-bkt", "hibernaut")
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	jobOK, podOK := makeGPUJobAndPod("team-a", "job-queue-ok", map[string]string{
		annSnapshotBucket: "queue-a-bkt",
	})
	jobPeer, podPeer := makeGPUJobAndPod("team-a", "job-queue-peer", map[string]string{
		annSnapshotBucket: "peer-ro-bkt",
	})
	kc := k8sfake.NewSimpleClientset(jobOK, jobPeer)
	dyn := dynamicfakeClientForTest(scheme, listKinds)
	ctrl := &Controller{
		clientset:        kc,
		webhookClientset: kc,
		dynClient:        dyn,
		webhookDynClient: dyn,
		gcsClient:        gcsCli,
		localBucket:      "local-bkt",
		bucketsByZone: map[string]string{
			"us-central1-a": "zonal-a-bkt",
		},
		bucketsByQueue: map[string]string{
			"team-a/train-lq": "queue-a-bkt",
			"shared-lq":       "queue-shared-bkt",
		},
		retiredBuckets:      []string{"retired-bkt"},
		stateBucketExplicit: true,
		storageURI:          "gs://primary-bkt/hibernaut",
		initImage:           "example.com/hibernaut:v0.2.1@sha256:" + strings.Repeat("a", 64),
		podNamespace:        "hibernaut-system",
		prestopHMACKey:      []byte(strings.Repeat("k", 32)),
		log:                 logr.Discard(),
	}

	// Verify W <= O <= A and peer/orphan-sweep exclusion.
	for _, b := range []string{"primary-bkt", "local-bkt", "zonal-a-bkt", "queue-a-bkt", "queue-shared-bkt"} {
		if !ctrl.isWritableBucket(b) || !ctrl.isOwnedBucket(b) || !ctrl.isAllowedBucket(b) {
			t.Fatalf("expected %q in W, O, and A", b)
		}
	}
	if ctrl.isWritableBucket("retired-bkt") || !ctrl.isOwnedBucket("retired-bkt") {
		t.Fatal("retired-bkt must be in O \\ W")
	}
	if ctrl.isWritableBucket("peer-ro-bkt") || ctrl.isOwnedBucket("peer-ro-bkt") || !ctrl.isAllowedBucket("peer-ro-bkt") {
		t.Fatal("peer-ro-bkt must stay strictly in A \\ O (never owned/swept)")
	}
	if slices.Contains(ctrl.ownedBucketList(), "peer-ro-bkt") {
		t.Fatal("ownedBucketList (orphan-sweep target) must exclude peer-ro-bkt")
	}
	if !slices.Contains(ctrl.ownedBucketList(), "queue-a-bkt") {
		t.Fatal("ownedBucketList must include queue-a-bkt")
	}
	if slices.Contains(ctrl.workloadStateOwnedBucketList(), "queue-a-bkt") {
		t.Fatal("workloadStateOwnedBucketList must remain {primary, local} U retiredBuckets")
	}

	// First-launch admission accepts queue-a-bkt as writable and rejects peer-ro-bkt.
	admit := func(podObj interface{}) map[string]string {
		t.Helper()
		raw, err := json.Marshal(podObj)
		if err != nil {
			t.Fatal(err)
		}
		resp := ctrl.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
			UID:       "req-1",
			Namespace: "team-a",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		})
		if !resp.Allowed {
			t.Fatalf("admission denied: %+v", resp.Result)
		}
		return extractPatchedPodAnnotations(t, resp.Patch)
	}
	okAnns := admit(podOK)
	if got := okAnns[workload.AnnotationUploadBucket]; got != "queue-a-bkt" {
		t.Fatalf("queue bucket upload-bucket = %q, want queue-a-bkt", got)
	}
	peerAnns := admit(podPeer)
	if got := peerAnns[workload.AnnotationUploadBucket]; got != "" {
		t.Fatalf("peer bucket must be rejected, got upload-bucket=%q", got)
	}

	// S3 mode ignores bucketsByQueue defense-in-depth.
	ctrl.gcsClient.Provider = gcsstore.StorageProviderS3
	if ctrl.isWritableBucket("queue-a-bkt") {
		t.Fatal("expected S3 mode to ignore bucketsByQueue")
	}
}

func TestControllerLastSnapshotAgeGaugeLifecycle(t *testing.T) {
	ctx := context.Background()
	metrics.Default().EnableControllerMetrics()
	metrics.Default().ClearLastSnapshotAges()
	t.Cleanup(func() { metrics.Default().ClearLastSnapshotAges() })

	base := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	curNow := base.Add(120 * time.Second)

	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	})
	makeSM := func(ns, name, phase, snapID string, createdAt time.Time) *unstructured.Unstructured {
		st := map[string]interface{}{"phase": phase}
		if snapID != "" {
			st["lastSnapshotID"] = snapID
		}
		if !createdAt.IsZero() {
			st["lastSnapshotCreatedAt"] = createdAt.UTC().Format(time.RFC3339)
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"namespace": ns, "name": name},
				"status":     st,
			},
		}
	}
	for _, sm := range []*unstructured.Unstructured{
		makeSM("team-a", "active-with-snap", "Running", "abcd-snap-1", base),
		makeSM("team-a", "active-no-snap", "Running", "", time.Time{}),
		makeSM("team-a", "completed-cr", "Completed", "abcd-snap-2", base),
		makeSM("team-a", "failed-cr", "Failed", "abcd-snap-3", base),
	} {
		if _, err := dyn.Resource(hibernautGVR).Namespace("team-a").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	ctrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(),
		dynClient: dyn,
		nowFn:     func() time.Time { return curNow },
		log:       logr.Discard(),
	}
	active := map[string]bool{
		"team-a/active-with-snap": true,
		"team-a/active-no-snap":   true,
		"team-a/completed-cr":     true,
		"team-a/failed-cr":        true,
	}
	ctrl.reconcileHibernautsAndGC(ctx, active)

	body := metrics.Default().RenderText()
	if !strings.Contains(body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="active-with-snap"} 120.00`) {
		t.Fatalf("expected age 120.00 for active-with-snap, got:\n%s", body)
	}
	for _, excluded := range []string{"active-no-snap", "completed-cr", "failed-cr"} {
		if strings.Contains(body, excluded) {
			t.Fatalf("expected %s omitted from hibernaut_last_snapshot_age_seconds", excluded)
		}
	}

	// Advance clock -> gauge updates.
	curNow = curNow.Add(30 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, active)
	body = metrics.Default().RenderText()
	if !strings.Contains(body, `hibernaut_last_snapshot_age_seconds{namespace="team-a",name="active-with-snap"} 150.00`) {
		t.Fatalf("expected updated age 150.00, got:\n%s", body)
	}

	// Delete CR -> gauge series is removed.
	if err := dyn.Resource(hibernautGVR).Namespace("team-a").Delete(ctx, "active-with-snap", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	delete(active, "team-a/active-with-snap")
	ctrl.reconcileHibernautsAndGC(ctx, active)
	body = metrics.Default().RenderText()
	if strings.Contains(body, `name="active-with-snap"`) {
		t.Fatalf("expected deleted CR series removed, got:\n%s", body)
	}

	// Canceled ctx (e.g. leadership lost mid-pass) must NOT republish cleared ages.
	if _, err := dyn.Resource(hibernautGVR).Namespace("team-a").Create(ctx, makeSM("team-a", "active-after-cancel", "Running", "abcd-snap-4", base), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	active["team-a/active-after-cancel"] = true
	metrics.Default().ClearLastSnapshotAges()
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	ctrl.reconcileHibernautsAndGC(canceledCtx, active)
	body = metrics.Default().RenderText()
	if strings.Contains(body, `name="active-after-cancel"`) {
		t.Fatalf("expected canceled ctx not to republish cleared ages, got:\n%s", body)
	}
}
