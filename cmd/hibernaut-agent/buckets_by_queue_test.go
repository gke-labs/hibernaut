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
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestSelectUploadBucketBucketsByQueuePrecedenceAndSets(t *testing.T) {
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("S3_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_BUCKETS_BY_QUEUE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")

	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	agent := &HibernautAgent{
		gcsClient:   gcsCli,
		localBucket: "local-bkt",
		bucketsByZone: map[string]string{
			"us-central1-a": "zonal-a-bkt",
		},
		bucketsByQueue: map[string]string{
			"team-a/shared-q": "queue-ns-bkt",
			"shared-q":        "queue-bare-bkt",
		},
		retiredBuckets: []string{"retired-bkt"},
		zoneResolved:   true,
		cachedZone:     "us-central1-a",
		log:            logr.Discard(),
	}

	// W <= O <= A invariants.
	for _, b := range []string{"primary-bkt", "local-bkt", "zonal-a-bkt", "queue-ns-bkt", "queue-bare-bkt"} {
		if !agent.isWritableBucket(b) || !agent.isOwnedBucket(b) || !agent.allowedBuckets()[b] {
			t.Fatalf("expected %q in W, O, and A", b)
		}
	}
	if agent.isWritableBucket("retired-bkt") || !agent.isOwnedBucket("retired-bkt") || !agent.allowedBuckets()["retired-bkt"] {
		t.Fatal("retired-bkt must be in O \\ W and A")
	}
	if agent.isWritableBucket("peer-ro-bkt") || agent.isOwnedBucket("peer-ro-bkt") || !agent.allowedBuckets()["peer-ro-bkt"] {
		t.Fatal("peer-ro-bkt must be in A \\ O")
	}
	if got := agent.sanitizeWritableBucket("peer-ro-bkt"); got != "primary-bkt" {
		t.Fatalf("sanitizeWritableBucket(peer) = %q, want primary-bkt", got)
	}

	// 1. Controller-stamped upload-bucket in W beats ns/queue.
	podOverride := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "team-a",
			Name:        "p-override",
			Labels:      map[string]string{workload.LabelKueueQueueName: "shared-q"},
			Annotations: map[string]string{workload.AnnotationUploadBucket: "zonal-a-bkt"},
		},
	}
	if got := agent.selectUploadBucket(podOverride); got != "zonal-a-bkt" {
		t.Fatalf("override = %q, want zonal-a-bkt", got)
	}

	// 2. Exact ns/queue beats bare queue, zone, local, bucket.
	podNSQueue := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-a",
			Name:      "p-nsq",
			Labels:    map[string]string{workload.LabelKueueQueueName: "shared-q"},
		},
	}
	if got := agent.selectUploadBucket(podNSQueue); got != "queue-ns-bkt" {
		t.Fatalf("ns/queue = %q, want queue-ns-bkt", got)
	}

	// 3. Bare queue beats zone, local, bucket (and stays honored when use-local-bucket=false).
	podBareQueue := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "team-b",
			Name:        "p-bareq",
			Labels:      map[string]string{workload.LabelKueueQueueName: "shared-q"},
			Annotations: map[string]string{annUseLocalBucket: "false"},
		},
	}
	if got := agent.selectUploadBucket(podBareQueue); got != "queue-bare-bkt" {
		t.Fatalf("bare queue = %q, want queue-bare-bkt", got)
	}

	// 4. Queue inherited from Hibernaut CR label when absent from Pod.
	podNoLabel := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "p-nolbl"}}
	sm := &unstructured.Unstructured{}
	sm.SetNamespace("team-a")
	sm.SetLabels(map[string]string{workload.LabelKueueQueueName: "shared-q"})
	if got := agent.selectUploadBucketForHibernaut(podNoLabel, sm); got != "queue-ns-bkt" {
		t.Fatalf("sm queue = %q, want queue-ns-bkt", got)
	}

	// 5. Queue label containing '/' cannot spoof another namespace.
	podSpoof := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-b",
			Name:      "p-spoof",
			Labels:    map[string]string{workload.LabelKueueQueueName: "team-a/shared-q"},
		},
	}
	if got := agent.selectUploadBucket(podSpoof); got != "zonal-a-bkt" {
		t.Fatalf("spoofed queue = %q, want zonal-a-bkt", got)
	}

	// 6. Unmatched queue falls through: zone -> local -> bucket.
	podOtherQ := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-b",
			Name:      "p-otherq",
			Labels:    map[string]string{workload.LabelKueueQueueName: "other-q"},
		},
	}
	if got := agent.selectUploadBucket(podOtherQ); got != "zonal-a-bkt" {
		t.Fatalf("zone fallback = %q, want zonal-a-bkt", got)
	}
	agent.cachedZone = "us-central1-c"
	if got := agent.selectUploadBucket(podOtherQ); got != "local-bkt" {
		t.Fatalf("local fallback = %q, want local-bkt", got)
	}
	podOtherQ.Annotations = map[string]string{annUseLocalBucket: "false"}
	if got := agent.selectUploadBucket(podOtherQ); got != "primary-bkt" {
		t.Fatalf("primary fallback = %q, want primary-bkt", got)
	}

	// 7. S3 mode ignores bucketsByQueue defense-in-depth.
	agent.gcsClient.Provider = gcsstore.StorageProviderS3
	agent.cachedZone = "us-central1-c"
	if got := agent.selectUploadBucket(podNSQueue); got != "local-bkt" {
		t.Fatalf("s3 mode = %q, want local-bkt (ignoring bucketsByQueue)", got)
	}
}
