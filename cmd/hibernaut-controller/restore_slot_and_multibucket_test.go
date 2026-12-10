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
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeRestoreSlotTestPod(ns, name, uid, node, snapID string, gpus int64) *corev1.Pod {
	res := corev1.ResourceRequirements{}
	if gpus > 0 {
		res.Limits = corev1.ResourceList{
			"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI),
		}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ns,
			UID:         types.UID(uid),
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{annRestoreFrom: snapID},
		},
		Spec: corev1.PodSpec{
			NodeName: node,
			Containers: []corev1.Container{{
				Name:      "trainer",
				Resources: res,
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
}

func TestRestoreSlotPerNodeCappingAndMultiNodeFairness(t *testing.T) {
	ctx := context.Background()
	curNow := time.Unix(1795000000, 0).UTC()

	var objs []runtime.Object
	for i := 0; i < 8; i++ {
		objs = append(objs, makeRestoreSlotTestPod(
			"default",
			fmt.Sprintf("n1-pod-%d", i),
			fmt.Sprintf("uid-n1-%d", i),
			"node-1",
			fmt.Sprintf("a1b2-snap-n1-%d", i),
			1,
		))
	}
	objs = append(objs,
		makeRestoreSlotTestPod("default", "n2-big", "uid-n2", "node-2", "c3d4-snap-n2", 8),
		makeRestoreSlotTestPod("default", "n3-small", "uid-n3", "node-3", "e5f6-snap-n3", 1),
		makeRestoreSlotTestPod("default", "n4-big", "uid-n4", "node-4", "789a-snap-n4", 8),
	)

	ctrl := &Controller{
		clientset:                k8sfake.NewSimpleClientset(objs...),
		podNamespace:             "hibernaut-system",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return curNow },
		log:                      logr.Discard(),
	}

	// 1. Acquire 8x 1-GPU restores on node-1 (25 Gbps each = 200 Gbps raw).
	// Aggregate charge for node-1 MUST cap at min(sum(node_leases), 80) = 80 Gbps,
	// rather than charging 200 Gbps and starving all other nodes.
	expectedNode1Used := []float64{25, 50, 75, 80, 80, 80, 80, 80}
	for i := 0; i < 8; i++ {
		resp := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{
				PodNamespace: "default",
				PodName:      fmt.Sprintf("n1-pod-%d", i),
				SnapshotID:   fmt.Sprintf("a1b2-snap-n1-%d", i),
			},
			PodUID:   fmt.Sprintf("uid-n1-%d", i),
			GPUCount: 1,
		})
		if !resp.Granted {
			t.Fatalf("node-1 pod %d should be granted, got %+v", i, resp)
		}
		if resp.UsedGbps != expectedNode1Used[i] {
			t.Fatalf("node-1 pod %d UsedGbps = %.1f, want %.1f", i, resp.UsedGbps, expectedNode1Used[i])
		}
	}

	// 2. Multi-node fairness: node-2 (8-GPU = 80 Gbps) and node-3 (1-GPU = 25 Gbps)
	// MUST both be granted concurrently alongside node-1 (80 + 80 + 25 = 185 <= 200).
	r2 := ctrl.acquireRestoreSlotScoped(ctx, "node-2", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n2-big", SnapshotID: "c3d4-snap-n2"},
		PodUID:             "uid-n2",
		GPUCount:           8,
	})
	if !r2.Granted || r2.UsedGbps != 160 {
		t.Fatalf("expected node-2 8-GPU granted (used=160), got %+v", r2)
	}
	r3 := ctrl.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n3-small", SnapshotID: "e5f6-snap-n3"},
		PodUID:             "uid-n3",
		GPUCount:           1,
	})
	if !r3.Granted || r3.UsedGbps != 185 {
		t.Fatalf("expected node-3 1-GPU granted (used=185), got %+v", r3)
	}

	// 3. node-4 (8-GPU = 80 Gbps) exceeds remaining budget (185 + 80 > 200) and queues.
	r4 := ctrl.acquireRestoreSlotScoped(ctx, "node-4", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n4-big", SnapshotID: "789a-snap-n4"},
		PodUID:             "uid-n4",
		GPUCount:           8,
	})
	if r4.Granted || !r4.WaveActive {
		t.Fatalf("expected node-4 queued at 185/200 Gbps, got %+v", r4)
	}

	// 4. Releasing 4 pods on node-1 leaves 4x 25 = 100 Gbps raw -> still capped at 80 (total 185).
	// Releasing the 5th pod drops node-1 to 3x 25 = 75 Gbps (total 180).
	for i := 0; i < 4; i++ {
		rel := ctrl.releaseRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: fmt.Sprintf("n1-pod-%d", i), SnapshotID: fmt.Sprintf("a1b2-snap-n1-%d", i)},
			PodUID:             fmt.Sprintf("uid-n1-%d", i),
		})
		if rel.UsedGbps != 185 {
			t.Fatalf("after releasing %d pods on node-1, UsedGbps = %.1f, want 185", i+1, rel.UsedGbps)
		}
	}
	rel5 := ctrl.releaseRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n1-pod-4", SnapshotID: "a1b2-snap-n1-4"},
		PodUID:             "uid-n1-4",
	})
	if rel5.UsedGbps != 180 {
		t.Fatalf("after releasing 5th pod on node-1, UsedGbps = %.1f, want 180", rel5.UsedGbps)
	}

	// 5. Marginal delta check: with 180/200 Gbps used (node-1 at 75 Gbps), re-acquiring a 4th pod
	// on node-1 only adds 5 Gbps marginal (min(100,80)-75), NOT 25 Gbps!
	// Temporarily lower budget to 186 so raw 180+25=205 would fail, while capped 180+5=185 succeeds.
	ctrl.regionalEgressBudgetGbps = 186
	rMarginal := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n1-pod-4", SnapshotID: "a1b2-snap-n1-4"},
		PodUID:             "uid-n1-4",
		GPUCount:           1,
	})
	if !rMarginal.Granted || rMarginal.UsedGbps != 185 {
		t.Fatalf("expected 4th pod on node-1 to admit with 5 Gbps marginal delta (185 <= 186), got %+v", rMarginal)
	}

	// 6. Release all remaining node-1 leases and restore budget to 200 -> node-4 acquires cleanly.
	ctrl.regionalEgressBudgetGbps = 200
	for i := 4; i < 8; i++ {
		ctrl.releaseRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: fmt.Sprintf("n1-pod-%d", i), SnapshotID: fmt.Sprintf("a1b2-snap-n1-%d", i)},
			PodUID:             fmt.Sprintf("uid-n1-%d", i),
		})
	}
	r4Retry := ctrl.acquireRestoreSlotScoped(ctx, "node-4", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "n4-big", SnapshotID: "789a-snap-n4"},
		PodUID:             "uid-n4",
		GPUCount:           8,
	})
	if !r4Retry.Granted || r4Retry.UsedGbps != 185 {
		t.Fatalf("expected node-4 to acquire after node-1 released all leases (used=185), got %+v", r4Retry)
	}
}

func TestRestoreSlotZeroGPUFloorAndSnapshotBytesScaling(t *testing.T) {
	ctx := context.Background()
	curNow := time.Unix(1795001000, 0).UTC()

	// 1. Unit checks on estimateZeroGPURestoreGbps formula.
	const gib = int64(1024 * 1024 * 1024)
	cases := []struct {
		name      string
		bytes     int64
		nodeCap   float64
		wantMin   float64
		wantMax   float64
		wantExact float64
	}{
		{name: "zero bytes uses 10 Gbps floor", bytes: 0, nodeCap: 80, wantExact: 10.0},
		{name: "4 GiB uses 10 Gbps floor", bytes: 4 * gib, nodeCap: 80, wantExact: 10.0},
		{name: "16 GiB uses 10 Gbps floor", bytes: 16 * gib, nodeCap: 80, wantExact: 10.0},
		{name: "64 GiB scales above floor", bytes: 64 * gib, nodeCap: 80, wantMin: 35.0, wantMax: 38.0},
		{name: "111 GiB scales proportionally", bytes: 111 * gib, nodeCap: 80, wantMin: 62.0, wantMax: 65.0},
		{name: "250 GiB caps at node restore Gbps", bytes: 250 * gib, nodeCap: 80, wantExact: 80.0},
	}
	for _, tc := range cases {
		got := estimateZeroGPURestoreGbps(tc.bytes, tc.nodeCap)
		if tc.wantExact > 0 {
			if math.Abs(got-tc.wantExact) > 1e-6 {
				t.Fatalf("%s: got %.4f Gbps, want %.4f", tc.name, got, tc.wantExact)
			}
		} else if got < tc.wantMin || got > tc.wantMax {
			t.Fatalf("%s: got %.4f Gbps, want in [%.1f, %.1f]", tc.name, got, tc.wantMin, tc.wantMax)
		}
	}

	// 2. End-to-end 0-GPU floor throttling across 21 distinct nodes (200 Gbps budget / 10 Gbps floor = 20 max).
	var objs []runtime.Object
	for i := 0; i < 21; i++ {
		objs = append(objs, makeRestoreSlotTestPod(
			"default",
			fmt.Sprintf("cpu-small-%d", i),
			fmt.Sprintf("uid-cpu-small-%d", i),
			fmt.Sprintf("cpu-node-%d", i),
			fmt.Sprintf("1111-snap-cpu-%d", i),
			0,
		))
	}
	objs = append(objs,
		makeRestoreSlotTestPod("default", "cpu-big-0", "uid-cpu-big-0", "big-node-0", "2222-snap-big-0", 0),
		makeRestoreSlotTestPod("default", "cpu-big-1", "uid-cpu-big-1", "big-node-1", "2222-snap-big-1", 0),
		makeRestoreSlotTestPod("default", "cpu-big-2", "uid-cpu-big-2", "big-node-2", "2222-snap-big-2", 0),
		makeRestoreSlotTestPod("default", "gpu-1", "uid-gpu-1", "gpu-node-1", "3333-snap-gpu-1", 1),
		makeRestoreSlotTestPod("default", "gpu-8", "uid-gpu-8", "gpu-node-8", "3333-snap-gpu-8", 8),
	)

	ctrl := &Controller{
		clientset:                k8sfake.NewSimpleClientset(objs...),
		podNamespace:             "hibernaut-system",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return curNow },
		log:                      logr.Discard(),
	}

	for i := 0; i < 20; i++ {
		resp := ctrl.acquireRestoreSlotScoped(ctx, fmt.Sprintf("cpu-node-%d", i), workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{
				PodNamespace: "default",
				PodName:      fmt.Sprintf("cpu-small-%d", i),
				SnapshotID:   fmt.Sprintf("1111-snap-cpu-%d", i),
			},
			PodUID:   fmt.Sprintf("uid-cpu-small-%d", i),
			GPUCount: 0,
		})
		if !resp.Granted || resp.UsedGbps != float64((i+1)*10) {
			t.Fatalf("0-GPU node %d: expected granted with used=%.1f, got %+v", i, float64((i+1)*10), resp)
		}
	}
	// 21st distinct 0-GPU node MUST be throttled (200 + 10 > 200), preventing restore storms.
	rStorm := ctrl.acquireRestoreSlotScoped(ctx, "cpu-node-20", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "cpu-small-20", SnapshotID: "1111-snap-cpu-20"},
		PodUID:             "uid-cpu-small-20",
		GPUCount:           0,
	})
	if rStorm.Granted || !rStorm.WaveActive {
		t.Fatalf("expected 21st 0-GPU node to be deferred at 200/200 Gbps budget, got %+v", rStorm)
	}

	// Expire all leases before testing large snapshotBytes scaling + GPU pricing preservation.
	curNow = curNow.Add(181 * time.Second)

	// 3. Large 0-GPU snapshotBytes scaling via snapshotIndexCache (111 GiB -> ~63.57 Gbps).
	largeBytes := 111 * gib
	wantLargeGbps := estimateZeroGPURestoreGbps(largeBytes, 80)
	for i := 0; i < 3; i++ {
		snapID := fmt.Sprintf("2222-snap-big-%d", i)
		ctrl.snapshotIndexCache.PutWithBytes(snapshotIndexCacheKey{
			bucket:             "bkt-0",
			namespace:          "default",
			contentUID:         snapID,
			preferredContainer: "trainer",
			hmacKeyID:          "h",
		}, "trainer", "bkt-0", largeBytes, curNow)
	}

	// With budget=150: two 111 GiB 0-GPU nodes (~127.1 Gbps) fit, third (~190.7 Gbps > 150) queues.
	ctrl.regionalEgressBudgetGbps = 150
	b0 := ctrl.acquireRestoreSlotScoped(ctx, "big-node-0", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "cpu-big-0", SnapshotID: "2222-snap-big-0"},
		PodUID:             "uid-cpu-big-0",
	})
	b1 := ctrl.acquireRestoreSlotScoped(ctx, "big-node-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "cpu-big-1", SnapshotID: "2222-snap-big-1"},
		PodUID:             "uid-cpu-big-1",
	})
	b2 := ctrl.acquireRestoreSlotScoped(ctx, "big-node-2", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "cpu-big-2", SnapshotID: "2222-snap-big-2"},
		PodUID:             "uid-cpu-big-2",
	})
	if !b0.Granted || math.Abs(b0.UsedGbps-wantLargeGbps) > 1e-6 {
		t.Fatalf("big-node-0: got %+v, want granted at %.4f Gbps", b0, wantLargeGbps)
	}
	if !b1.Granted || math.Abs(b1.UsedGbps-2*wantLargeGbps) > 1e-6 {
		t.Fatalf("big-node-1: got %+v, want granted at %.4f Gbps", b1, 2*wantLargeGbps)
	}
	if b2.Granted {
		t.Fatalf("big-node-2: expected queued when 3x large 0-GPU snapshots exceed 150 Gbps budget, got %+v", b2)
	}

	// 4. Existing GPU pod pricing preserved (1-GPU = 25 Gbps, 8-GPU = 80 Gbps).
	curNow = curNow.Add(181 * time.Second)
	ctrl.regionalEgressBudgetGbps = 200
	g1 := ctrl.acquireRestoreSlotScoped(ctx, "gpu-node-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "gpu-1", SnapshotID: "3333-snap-gpu-1"},
		PodUID:             "uid-gpu-1",
		GPUCount:           1,
	})
	g8 := ctrl.acquireRestoreSlotScoped(ctx, "gpu-node-8", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "gpu-8", SnapshotID: "3333-snap-gpu-8"},
		PodUID:             "uid-gpu-8",
		GPUCount:           8,
	})
	if !g1.Granted || g1.UsedGbps != defaultSmallPodRestoreGbps {
		t.Fatalf("expected 1-GPU pod priced at %.1f Gbps, got %+v", defaultSmallPodRestoreGbps, g1)
	}
	if !g8.Granted || g8.UsedGbps != defaultSmallPodRestoreGbps+80 {
		t.Fatalf("expected 8-GPU pod priced at 80 Gbps (total 105), got %+v", g8)
	}
}

func makeSignedSnapshotIndexJSON(t *testing.T, ns, snapID, container string, totalBytes int64, hmacKey []byte) []byte {
	t.Helper()
	idx := gcsstore.SnapshotIndex{
		ContentUID:    snapID,
		ContainerName: container,
		Namespace:     ns,
		ChunkSize:     64 * 1024,
		TotalBytes:    totalBytes,
		TotalChunks:   1,
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 16},
			{RelPath: "pstree.img", Size: 16},
			{RelPath: "checkpoint/pages-1.img", Size: 16},
		},
		CreatedAt: time.Unix(1795002000, 0).UTC(),
	}
	if len(hmacKey) > 0 {
		sig, err := gcsstore.ComputeSnapshotIndexHMAC(idx, hmacKey)
		if err != nil {
			t.Fatalf("ComputeSnapshotIndexHMAC: %v", err)
		}
		idx.HMACKeyID = gcsstore.DeriveHMACKeyID(hmacKey)
		idx.HMACSHA256 = sig
	}
	raw, err := json.Marshal(idx)
	if err != nil {
		t.Fatalf("marshal SnapshotIndex: %v", err)
	}
	return raw
}

func parseFakeGCSBucketAndObject(r *http.Request) (string, string) {
	// Handles /storage/v1/b/<bucket>/o/<escaped-object>
	const marker = "/storage/v1/b/"
	p := r.URL.EscapedPath()
	i := strings.Index(p, marker)
	if i < 0 {
		return "", ""
	}
	rest := p[i+len(marker):]
	parts := strings.SplitN(rest, "/o/", 2)
	if len(parts) != 2 {
		return parts[0], ""
	}
	obj, err := url.PathUnescape(parts[1])
	if err != nil {
		obj = parts[1]
	}
	return parts[0], obj
}

func TestMultiBucketMissingSnapshotIndexCompletesUnderBudget(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	peers := make([]string, 0, 11)
	for i := 1; i <= 11; i++ {
		peers = append(peers, fmt.Sprintf("peer-bkt-%02d", i))
	}
	t.Setenv("GCS_ALLOWED_BUCKETS", strings.Join(peers, ","))

	var totalGets atomic.Int64
	var failBucket atomic.Value
	failBucket.Store("")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalGets.Add(1)
		bkt, _ := parseFakeGCSBucketAndObject(r)
		// Simulate realistic 200ms cross-continent RTT per GET.
		select {
		case <-time.After(200 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		if fb, _ := failBucket.Load().(string); fb != "" && bkt == fb {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	hmacKey := []byte("0123456789abcdef0123456789abcdef")
	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RequireSignedManifests = true
	gcsCli.ManifestHMACKey = hmacKey

	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "primary-bkt",
		log:         logr.Discard(),
	}

	// 1. Missing gcs-index.json across 12 buckets and 5 candidate container names:
	// Sequential probing would run 60 * 200ms = 12s and hit 4s verifyCtx DeadlineExceeded.
	// Priority-first + bounded-parallel fan-out MUST return terminal (false, nil) well under 4s.
	verifyCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	start := time.Now()
	cand, bkt, ok, err := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		verifyCtx, "ml-ns", nil, "dead-missing-snap", "custom-app",
	)
	elapsed := time.Since(start)
	if ok || err != nil || cand != "" || bkt != "" {
		t.Fatalf("expected clean terminal not-found (false, nil), got cand=%q bkt=%q ok=%v err=%v (elapsed=%s)", cand, bkt, ok, err, elapsed)
	}
	if elapsed >= 2500*time.Millisecond {
		t.Fatalf("12-bucket missing index lookup took %s, want well under 4s budget (<2.5s)", elapsed)
	}
	if totalGets.Load() < 12 {
		t.Fatalf("expected all 12 buckets probed, got %d GETs", totalGets.Load())
	}

	// 2. Transient 503 on one peer bucket while 11 buckets return 404 MUST return transient error (fail-closed).
	failBucket.Store("peer-bkt-07")
	ctx503, cancel503 := context.WithTimeout(context.Background(), 3500*time.Millisecond)
	defer cancel503()
	_, _, ok503, err503 := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		ctx503, "ml-ns", nil, "dead-transient-snap", "trainer",
	)
	if ok503 || err503 == nil {
		t.Fatalf("expected fail-closed transient error when peer-bkt-07 returns 503, got ok=%v err=%v", ok503, err503)
	}
}

func TestMultiBucketFoundInPeerBucketCancelsRemainingProbes(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	peers := make([]string, 0, 11)
	for i := 1; i <= 11; i++ {
		peers = append(peers, fmt.Sprintf("peer-bkt-%02d", i))
	}
	t.Setenv("GCS_ALLOWED_BUCKETS", strings.Join(peers, ","))

	hmacKey := []byte("0123456789abcdef0123456789abcdef")
	snapID := workload.FormatShardedSnapshotID("peer-hit-job-0", time.Unix(1795002100, 0))
	validIndex := makeSignedSnapshotIndexJSON(t, "team-a", snapID, "trainer", 64*1024*1024*1024, hmacKey)
	wrongNSIndex := makeSignedSnapshotIndexJSON(t, "team-b", snapID, "trainer", 16, hmacKey)

	var canceledProbes atomic.Int64
	var peerHitGets atomic.Int64
	var primaryGets atomic.Int64
	var mu sync.Mutex
	seenBuckets := make(map[string]bool)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bkt, obj := parseFakeGCSBucketAndObject(r)
		mu.Lock()
		seenBuckets[bkt] = true
		mu.Unlock()
		if bkt == "primary-bkt" {
			primaryGets.Add(1)
			http.NotFound(w, r)
			return
		}
		if bkt == "peer-bkt-02" {
			// Cross-namespace index in peer-bkt-02 MUST be rejected while peer-bkt-05 succeeds.
			if strings.HasSuffix(obj, "/"+snapID+"/trainer/gcs-index.json") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(wrongNSIndex)
				return
			}
			http.NotFound(w, r)
			return
		}
		if bkt == "peer-bkt-05" {
			if strings.HasSuffix(obj, "/"+snapID+"/trainer/gcs-index.json") {
				peerHitGets.Add(1)
				select {
				case <-time.After(40 * time.Millisecond):
				case <-r.Context().Done():
					canceledProbes.Add(1)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(validIndex)
				return
			}
			http.NotFound(w, r)
			return
		}
		// Other peer buckets simulate very slow cross-continent responses (3s) to verify cancellation.
		select {
		case <-time.After(3 * time.Second):
			http.NotFound(w, r)
		case <-r.Context().Done():
			canceledProbes.Add(1)
		}
	}))
	defer srv.Close()

	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RequireSignedManifests = true
	gcsCli.ManifestHMACKey = hmacKey

	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "primary-bkt",
		log:         logr.Discard(),
	}

	verifyCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	start := time.Now()
	cand, bkt, ok, err := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		verifyCtx, "team-a", nil, snapID, "trainer",
	)
	elapsed := time.Since(start)
	if !ok || err != nil || cand != "trainer" || bkt != "peer-bkt-05" {
		t.Fatalf("expected hit in peer-bkt-05/trainer, got cand=%q bkt=%q ok=%v err=%v (elapsed=%s)", cand, bkt, ok, err, elapsed)
	}
	if elapsed >= 1500*time.Millisecond {
		t.Fatalf("expected fast return after peer-bkt-05 hit (not waiting 3s for slow peers), took %s", elapsed)
	}
	if primaryGets.Load() == 0 {
		t.Fatal("expected primary-bkt probed first before peer fan-out")
	}
	// Verify snapshotIndexCache also cached TotalBytes for 0-GPU restore pricing (namespace-filtered).
	if tb, hit := ctrl.snapshotIndexCache.GetTotalBytesBySnapshotID("team-a", snapID, ctrl.now()); !hit || tb != 64*1024*1024*1024 {
		t.Fatalf("expected cached TotalBytes=64GiB for team-a/%s, got hit=%v bytes=%d", snapID, hit, tb)
	}
	if tb, hit := ctrl.snapshotIndexCache.GetTotalBytesBySnapshotID("team-b", snapID, ctrl.now()); hit || tb != 0 {
		t.Fatalf("expected cross-namespace GetTotalBytesBySnapshotID miss for team-b/%s, got hit=%v bytes=%d", snapID, hit, tb)
	}
	// Wait briefly for slow server handlers to observe context cancellation.
	deadline := time.Now().Add(500 * time.Millisecond)
	for canceledProbes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if canceledProbes.Load() == 0 {
		t.Fatal("expected slow sibling peer bucket probes to be canceled after peer-bkt-05 hit")
	}
	// Subsequent call hits LRU cache with zero extra HTTP GETs.
	beforeGets := peerHitGets.Load()
	cand2, bkt2, ok2, err2 := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		verifyCtx, "team-a", nil, snapID, "trainer",
	)
	if !ok2 || err2 != nil || cand2 != "trainer" || bkt2 != "peer-bkt-05" || peerHitGets.Load() != beforeGets {
		t.Fatalf("expected LRU cache hit without extra GETs, got cand=%q bkt=%q ok=%v err=%v gets=%d->%d",
			cand2, bkt2, ok2, err2, beforeGets, peerHitGets.Load())
	}
}

func TestRestoreSlotZeroGPUNonBlockingBudgetNegativeCacheRenewalAndSmallPodClamp(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	curNow := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)

	var gcsGets atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gcsGets.Add(1)
		// Simulate slow 1.5s GCS backend so we verify the 300ms lookup cap falls back
		// cleanly to the 10 Gbps floor well under the 2s standby forwarding timeout.
		select {
		case <-time.After(1500 * time.Millisecond):
			http.NotFound(w, r)
		case <-r.Context().Done():
			return
		}
	}))
	defer srv.Close()

	gcsCli := gcsstore.NewClient("slow-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL

	podZero := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cpu-miss-pod",
			Namespace: "ns-alpha",
			UID:       "uid-cpu-miss",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				annRestoreFrom: "aaaa-snap-miss-1",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-cpu-1",
			Containers: []corev1.Container{{Name: "app", Image: "python:3.12"}},
		},
	}
	podSmallGPU := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-clamp-pod",
			Namespace: "ns-alpha",
			UID:       "uid-gpu-clamp",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				annRestoreFrom: "bbbb-snap-gpu-1",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-low-cap",
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.5",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(podZero, podSmallGPU)
	ctrl := &Controller{
		clientset:                k8sClient,
		gcsClient:                gcsCli,
		localBucket:              "slow-bkt",
		podNamespace:             "hibernaut-system",
		log:                      logr.Discard(),
		nowFn:                    func() time.Time { return curNow },
		regionalEgressBudgetGbps: 100,
		estimatedNodeRestoreGbps: 80,
	}

	// 1. First acquire on cache miss MUST return well under 2s standby budget (~300ms cap)
	//    and price at the 10 Gbps 0-GPU floor.
	start := time.Now()
	r1 := ctrl.acquireRestoreSlotScoped(ctx, "node-cpu-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			PodNamespace: "ns-alpha",
			PodName:      "cpu-miss-pod",
			SnapshotID:   "aaaa-snap-miss-1",
		},
		PodUID:   "uid-cpu-miss",
		GPUCount: 0,
	})
	elapsed1 := time.Since(start)
	if !r1.Granted || r1.UsedGbps != defaultZeroGPURestoreFloorGbps {
		t.Fatalf("expected 0-GPU miss granted at 10 Gbps floor, got %+v", r1)
	}
	if elapsed1 >= 1200*time.Millisecond {
		t.Fatalf("0-GPU slow GCS lookup took %s, want bounded <=300ms timeout (well under 2s standby budget)", elapsed1)
	}
	getsAfterFirst := gcsGets.Load()
	if getsAfterFirst == 0 {
		t.Fatal("expected initial cache miss to probe GCS once")
	}

	// 2. Active lease renewal (even after 60s negative cache expires) MUST skip GCS lookup completely.
	curNow = curNow.Add(65 * time.Second)
	renewResp := ctrl.acquireRestoreSlotScoped(ctx, "node-cpu-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			PodNamespace: "ns-alpha",
			PodName:      "cpu-miss-pod",
			SnapshotID:   "aaaa-snap-miss-1",
		},
		PodUID:   "uid-cpu-miss",
		GPUCount: 0,
	})
	if !renewResp.Granted || renewResp.UsedGbps != defaultZeroGPURestoreFloorGbps {
		t.Fatalf("expected renewal granted at 10 Gbps, got %+v", renewResp)
	}
	if gcsGets.Load() != getsAfterFirst {
		t.Fatalf("expected active lease renewal to skip GCS lookup, GETs went %d -> %d", getsAfterFirst, gcsGets.Load())
	}

	// 3. Re-triggering lookup after release within 60s negative-cache window MUST hit negative cache with 0 GETs.
	curNow = curNow.Add(181 * time.Second) // expire lease
	_ = ctrl.resolveZeroGPUSnapshotBytes(ctx, "ns-alpha", podZero, "aaaa-snap-miss-1")
	getsAfterMiss := gcsGets.Load()
	negStart := time.Now()
	if b := ctrl.resolveZeroGPUSnapshotBytes(ctx, "ns-alpha", podZero, "aaaa-snap-miss-1"); b != 0 {
		t.Fatalf("expected negative cached 0 bytes, got %d", b)
	}
	if time.Since(negStart) > 50*time.Millisecond || gcsGets.Load() != getsAfterMiss {
		t.Fatalf("expected negative cache hit with 0 extra GCS GETs (gets %d -> %d)", getsAfterMiss, gcsGets.Load())
	}

	// 4. Small-Pod pricing (1 <= GPU < 8) clamps to min(defaultSmallPodRestoreGbps, nodeCap).
	ctrl.estimatedNodeRestoreGbps = 15
	clamped := ctrl.resolveRequestedRestoreGbps(ctx, "node-low-cap", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			PodNamespace: "ns-alpha",
			PodName:      "gpu-clamp-pod",
			SnapshotID:   "bbbb-snap-gpu-1",
		},
		PodUID:   "uid-gpu-clamp",
		GPUCount: 1,
	})
	if clamped != 15 {
		t.Fatalf("expected 1-GPU pod clamped to nodeCap=15 Gbps, got %.1f", clamped)
	}
}

func TestMultiBucketPriorityBucketsProbedSequentiallyInOrder(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	t.Setenv("GCS_ALLOWED_BUCKETS", "recorded-slow-bkt,missing-recorded-bkt,peer-fast-bkt")

	hmacKey := []byte("0123456789abcdef0123456789abcdef")
	snapID := "cccc-snap-prio-1"
	validJSON := makeSignedSnapshotIndexJSON(t, "team-a", snapID, "trainer", 8<<30, hmacKey)

	var primaryHits atomic.Int64
	var peerHits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bkt, obj := parseFakeGCSBucketAndObject(r)
		if !strings.HasSuffix(obj, "/trainer/gcs-index.json") {
			http.NotFound(w, r)
			return
		}
		switch bkt {
		case "recorded-slow-bkt":
			// Slower than primary-bkt and peer-fast-bkt, but highest priority!
			time.Sleep(80 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(validJSON)
		case "primary-bkt":
			primaryHits.Add(1)
			time.Sleep(5 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(validJSON)
		case "peer-fast-bkt":
			peerHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(validJSON)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RequireSignedManifests = true
	gcsCli.ManifestHMACKey = hmacKey

	ctrl := &Controller{
		gcsClient:   gcsCli,
		localBucket: "primary-bkt",
		log:         logr.Discard(),
	}

	// Passing recorded-slow-bkt ahead of primary-bkt as priority extraBucket:
	// recorded-slow-bkt MUST win sequentially without racing primary-bkt or peer-fast-bkt.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cand, bkt, ok, err := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		ctx, "team-a", nil, snapID, "trainer", "recorded-slow-bkt",
	)
	if !ok || err != nil || cand != "trainer" || bkt != "recorded-slow-bkt" {
		t.Fatalf("expected highest-priority recorded-slow-bkt to win, got cand=%q bkt=%q ok=%v err=%v", cand, bkt, ok, err)
	}
	if primaryHits.Load() != 0 || peerHits.Load() != 0 {
		t.Fatalf("expected lower-priority buckets not probed when recorded-slow-bkt matched, primary=%d peer=%d",
			primaryHits.Load(), peerHits.Load())
	}

	// When extraBucket 404s, primary-bkt (second priority bucket) MUST win sequentially before peer-fast-bkt.
	ctrl.snapshotIndexCache.InvalidateSnapshot(snapID)
	cand2, bkt2, ok2, err2 := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
		ctx, "team-a", nil, snapID, "trainer", "missing-recorded-bkt",
	)
	if !ok2 || err2 != nil || cand2 != "trainer" || bkt2 != "primary-bkt" {
		t.Fatalf("expected primary-bkt to win sequentially over peer-fast-bkt, got cand=%q bkt=%q ok=%v err=%v", cand2, bkt2, ok2, err2)
	}
	if peerHits.Load() != 0 {
		t.Fatalf("expected peer-fast-bkt not probed when primary-bkt matched, peer=%d", peerHits.Load())
	}
}
