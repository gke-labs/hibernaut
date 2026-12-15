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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAgentMultiZoneBucketAlgebraAndUploadPrecedence(t *testing.T) {
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-zone-a",
			Labels: map[string]string{
				"topology.kubernetes.io/zone": "us-central1-a",
			},
		},
	})

	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	agent := &HibernautAgent{
		nodeName:       "node-zone-a",
		clientset:      k8sClient,
		gcsClient:      gcsCli,
		localBucket:    "local-reg-bkt",
		bucketsByZone:  map[string]string{"us-central1-a": "zonal-a-bkt", "us-central1-b": "zonal-b-bkt"},
		retiredBuckets: []string{"retired-drain-bkt"},
		log:            logr.Discard(),
	}

	// Verify strict W <= O <= A membership.
	for _, b := range []string{"primary-bkt", "local-reg-bkt", "zonal-a-bkt", "zonal-b-bkt"} {
		if !agent.isWritableBucket(b) || !agent.isOwnedBucket(b) || !agent.isAllowedBucket(b) {
			t.Fatalf("expected %q in W, O, and A", b)
		}
	}
	if agent.isWritableBucket("retired-drain-bkt") {
		t.Fatal("retired bucket must NOT be writable")
	}
	if !agent.isOwnedBucket("retired-drain-bkt") || !agent.isAllowedBucket("retired-drain-bkt") {
		t.Fatal("retired bucket must remain owned (O) and restorable (A)")
	}
	if agent.isWritableBucket("peer-ro-bkt") || agent.isOwnedBucket("peer-ro-bkt") {
		t.Fatal("peer bucket must NOT be writable or owned")
	}
	if !agent.isAllowedBucket("peer-ro-bkt") {
		t.Fatal("peer bucket must be restorable (A)")
	}

	// sanitizeWritableBucket strictly confines uploads to W while sanitizeAllowedBucket allows restores from A.
	if got := agent.sanitizeWritableBucket("zonal-b-bkt"); got != "zonal-b-bkt" {
		t.Fatalf("expected zonal-b-bkt writable, got %q", got)
	}
	for _, nonWritable := range []string{"retired-drain-bkt", "peer-ro-bkt", "evil-third-bkt"} {
		if got := agent.sanitizeWritableBucket(nonWritable); got != "primary-bkt" {
			t.Fatalf("sanitizeWritableBucket(%q) = %q, want fallback primary-bkt", nonWritable, got)
		}
	}
	if got := agent.sanitizeAllowedBucket("peer-ro-bkt"); got != "peer-ro-bkt" {
		t.Fatalf("expected peer-ro-bkt allowed for restores, got %q", got)
	}
	if got := agent.sanitizeAllowedBucket("retired-drain-bkt"); got != "retired-drain-bkt" {
		t.Fatalf("expected retired-drain-bkt allowed for restores, got %q", got)
	}

	if got := agent.resolveNodeZone(context.Background()); got != "us-central1-a" {
		t.Fatalf("resolveNodeZone() = %q, want us-central1-a", got)
	}

	// Precedence 1: controller-stamped upload-bucket override (when in W) beats zonal bucket.
	podOverride := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pod-override",
			Namespace:   "default",
			Annotations: map[string]string{workload.AnnotationUploadBucket: "zonal-b-bkt"},
		},
	}
	if got := agent.selectUploadBucket(podOverride); got != "zonal-b-bkt" {
		t.Fatalf("selectUploadBucket(override in W) = %q, want zonal-b-bkt", got)
	}

	// Non-writable upload-bucket override (e.g. retired or peer) is ignored; falls through to zonal bucket.
	podRetiredOverride := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pod-retired-override",
			Namespace:   "default",
			Annotations: map[string]string{workload.AnnotationUploadBucket: "retired-drain-bkt"},
		},
	}
	if got := agent.selectUploadBucket(podRetiredOverride); got != "zonal-a-bkt" {
		t.Fatalf("selectUploadBucket(retired override) = %q, want zonal-a-bkt", got)
	}

	// Precedence 2: bucketsByZone[zone] selected by cached node zone label.
	podDefault := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-default", Namespace: "default"},
	}
	if got := agent.selectUploadBucket(podDefault); got != "zonal-a-bkt" {
		t.Fatalf("selectUploadBucket(default in us-central1-a) = %q, want zonal-a-bkt", got)
	}

	// use-local-bucket=false bypasses both bucketsByZone and localBucket -> primary gcs.bucket.
	podNoLocal := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pod-no-local",
			Namespace:   "default",
			Annotations: map[string]string{annUseLocalBucket: "false"},
		},
	}
	if got := agent.selectUploadBucket(podNoLocal); got != "primary-bkt" {
		t.Fatalf("selectUploadBucket(use-local-bucket=false) = %q, want primary-bkt", got)
	}

	// Precedence 3: unmapped zone falls back to localBucket -> primary.
	agentUnmapped := &HibernautAgent{
		nodeName:      "node-zone-c",
		cachedZone:    "us-central1-c",
		zoneResolved:  true,
		gcsClient:     gcsCli,
		localBucket:   "local-reg-bkt",
		bucketsByZone: map[string]string{"us-central1-a": "zonal-a-bkt"},
		log:           logr.Discard(),
	}
	if got := agentUnmapped.selectUploadBucket(podDefault); got != "local-reg-bkt" {
		t.Fatalf("selectUploadBucket(unmapped zone) = %q, want local-reg-bkt", got)
	}
	agentUnmapped.localBucket = ""
	if got := agentUnmapped.selectUploadBucket(podDefault); got != "primary-bkt" {
		t.Fatalf("selectUploadBucket(unmapped zone, no localBucket) = %q, want primary-bkt", got)
	}

	// uploadClientForPodAndBucket rejects peer bucket and writes to primary writable bucket.
	upCli := agent.uploadClientForPodAndBucket(podDefault, "peer-ro-bkt")
	if upCli.Bucket != "primary-bkt" {
		t.Fatalf("uploadClientForPodAndBucket(peer-ro-bkt) targeted %q, want primary-bkt", upCli.Bucket)
	}
}

func TestAgentSelectUploadBucketIsStrictlyCacheOnly(t *testing.T) {
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")

	var metaHits atomic.Int32
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		metaHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("projects/123/zones/us-central1-a"))
	}))
	defer metaSrv.Close()
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = metaSrv.URL
	defer func() { gceMetadataBaseURL = origMeta }()

	k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-cold",
			Labels: map[string]string{"topology.kubernetes.io/zone": "us-central1-a"},
		},
	})
	agent := &HibernautAgent{
		nodeName:      "node-cold",
		clientset:     k8sClient,
		gcsClient:     gcsstore.NewClient("primary-bkt", "hibernaut"),
		localBucket:   "local-reg-bkt",
		bucketsByZone: map[string]string{"us-central1-a": "zonal-a-bkt"},
		log:           logr.Discard(),
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"}}
	if got := agent.selectUploadBucket(pod); got != "local-reg-bkt" {
		t.Fatalf("cold-cache selectUploadBucket = %q, want local-reg-bkt", got)
	}
	if len(k8sClient.Actions()) != 0 {
		t.Fatalf("expected 0 Kubernetes API calls from selectUploadBucket, got %v", k8sClient.Actions())
	}
	if metaHits.Load() != 0 {
		t.Fatalf("expected 0 metadata HTTP calls from selectUploadBucket, got %d", metaHits.Load())
	}

	// Once warmed via resolveNodeZone, selectUploadBucket uses the cached zonal bucket with no new calls.
	if z := agent.resolveNodeZone(context.Background()); z != "us-central1-a" {
		t.Fatalf("resolveNodeZone = %q, want us-central1-a", z)
	}
	actionsAfterWarm := len(k8sClient.Actions())
	if got := agent.selectUploadBucket(pod); got != "zonal-a-bkt" {
		t.Fatalf("warm-cache selectUploadBucket = %q, want zonal-a-bkt", got)
	}
	if len(k8sClient.Actions()) != actionsAfterWarm || metaHits.Load() != 0 {
		t.Fatalf("expected zero extra calls after warm-up, actions=%d->%d metaHits=%d", actionsAfterWarm, len(k8sClient.Actions()), metaHits.Load())
	}
}

func TestAgentResolveNodeZoneMetadataFallbackAndCaching(t *testing.T) {
	var metaHits atomic.Int32
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/computeMetadata/v1/instance/zone" && r.Header.Get("Metadata-Flavor") == "Google" {
			metaHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("projects/123456789/zones/europe-west4-b"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer metaSrv.Close()

	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = metaSrv.URL
	defer func() { gceMetadataBaseURL = origMeta }()

	// Node without zone label falls back to GCE metadata and caches the zone.
	k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-no-label"},
	})
	agent := &HibernautAgent{
		nodeName:  "node-no-label",
		clientset: k8sClient,
		log:       logr.Discard(),
	}
	z1 := agent.resolveNodeZone(context.Background())
	z2 := agent.resolveNodeZone(context.Background())
	if z1 != "europe-west4-b" || z2 != "europe-west4-b" {
		t.Fatalf("expected cached europe-west4-b from GCE metadata fallback, got z1=%q z2=%q", z1, z2)
	}
	if hits := metaHits.Load(); hits != 1 {
		t.Fatalf("expected GCE metadata zone endpoint hit exactly once (cached), got %d", hits)
	}
}

func TestAgentReadyzSeccompReadinessGate(t *testing.T) {
	tmp := t.TempDir()
	// Make a regular file at blockerPath so MkdirAll/write inside it fails (Cloud Build UID 0 safe!).
	blockerFile := filepath.Join(tmp, "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("block"), 0o600); err != nil {
		t.Fatal(err)
	}

	agent := &HibernautAgent{
		requireSeccompReady: true,
		seccompDirOverride:  filepath.Join(blockerFile, "profiles"),
		log:                 logr.Discard(),
	}

	// Before seccomp profile can be written, /readyz MUST return 503.
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	agent.handleReadyz(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 before seccomp profile installed, got %d (%q)", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "seccomp") {
		t.Fatalf("expected seccomp failure detail in 503 body, got %q", rr.Body.String())
	}

	// Once seccomp dir is writable, /readyz lazily installs profile and returns 200.
	validDir := filepath.Join(tmp, "seccomp")
	agent.seccompDirOverride = validDir
	rr2 := httptest.NewRecorder()
	agent.handleReadyz(rr2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rr2.Code != http.StatusOK {
		t.Fatalf("expected /readyz 200 after seccomp profile installed, got %d (%q)", rr2.Code, rr2.Body.String())
	}
	if !agent.seccompReady.Load() {
		t.Fatal("expected seccompReady flag latched true after install")
	}
	expectedPath := filepath.Join(validDir, internalauth.SeccompProfileFileName)
	if _, err := os.Stat(expectedPath); err != nil {
		t.Fatalf("expected seccomp profile written to %s: %v", expectedPath, err)
	}

	// GPU-agent path (nodeClass == "") with requireSeccompReady=true enforces the exact same gate.
	gpuAgent := &HibernautAgent{
		nodeClass:           "",
		requireSeccompReady: true,
		seccompDirOverride:  filepath.Join(blockerFile, "gpu-profiles"),
		log:                 logr.Discard(),
	}
	rrGPUFail := httptest.NewRecorder()
	gpuAgent.handleReadyz(rrGPUFail, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rrGPUFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected GPU agent /readyz 503 when seccomp dir blocked, got %d (%q)", rrGPUFail.Code, rrGPUFail.Body.String())
	}
	gpuValidDir := filepath.Join(tmp, "gpu-seccomp")
	gpuAgent.seccompDirOverride = gpuValidDir
	rrGPUOK := httptest.NewRecorder()
	gpuAgent.handleReadyz(rrGPUOK, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rrGPUOK.Code != http.StatusOK {
		t.Fatalf("expected GPU agent /readyz 200 once seccomp dir writable, got %d (%q)", rrGPUOK.Code, rrGPUOK.Body.String())
	}
	if _, err := os.Stat(filepath.Join(gpuValidDir, internalauth.SeccompProfileFileName)); err != nil {
		t.Fatalf("expected GPU agent seccomp profile installed: %v", err)
	}
}

func TestAgentResolveNodeZoneTransientFailureRetryAndLatch(t *testing.T) {
	var failMetadata atomic.Bool
	failMetadata.Store(true)
	var metaHits atomic.Int32
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/computeMetadata/v1/instance/zone" && r.Header.Get("Metadata-Flavor") == "Google" {
			metaHits.Add(1)
			if failMetadata.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("projects/123456789/zones/us-central1-ai1a"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer metaSrv.Close()

	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = metaSrv.URL
	defer func() { gceMetadataBaseURL = origMeta }()

	var failNodeGet atomic.Bool
	failNodeGet.Store(true)
	var nodeHits atomic.Int32
	k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-transient"},
	})
	k8sClient.PrependReactor("get", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		nodeHits.Add(1)
		if failNodeGet.Load() {
			return true, nil, apierrors.NewServiceUnavailable("apiserver warming up")
		}
		return false, nil, nil
	})

	baseNow := time.Unix(1799000000, 0).UTC()
	curNow := baseNow
	agent := &HibernautAgent{
		nodeName:          "node-transient",
		clientset:         k8sClient,
		bucketsByZone:     map[string]string{"us-central1-ai1a": "zonal-ai1a-bkt"},
		zoneRetryCooldown: 30 * time.Second,
		zoneNowFn:         func() time.Time { return curNow },
		log:               logr.Discard(),
	}

	// First attempt fails on both Node GET and metadata: returns "" without permanently latching.
	if z := agent.resolveNodeZone(context.Background()); z != "" {
		t.Fatalf("expected empty zone during transient failure, got %q", z)
	}
	if nodeHits.Load() != 1 || metaHits.Load() != 1 {
		t.Fatalf("expected 1 node hit and 1 metadata hit on initial failure, got node=%d meta=%d", nodeHits.Load(), metaHits.Load())
	}

	// Within the 30s cooldown, repeated lookups return "" without hammering API or metadata.
	curNow = baseNow.Add(15 * time.Second)
	if z := agent.resolveNodeZone(context.Background()); z != "" {
		t.Fatalf("expected empty zone during cooldown, got %q", z)
	}
	if nodeHits.Load() != 1 || metaHits.Load() != 1 {
		t.Fatalf("expected zero retries during cooldown, got node=%d meta=%d", nodeHits.Load(), metaHits.Load())
	}

	// Once metadata recovers and cooldown elapses, retry resolves and permanently latches the zone.
	failNodeGet.Store(false)
	failMetadata.Store(false)
	curNow = baseNow.Add(31 * time.Second)
	if z := agent.resolveNodeZone(context.Background()); z != "us-central1-ai1a" {
		t.Fatalf("expected resolved zone us-central1-ai1a after cooldown retry, got %q", z)
	}
	if nodeHits.Load() != 2 || metaHits.Load() != 2 {
		t.Fatalf("expected 2 node hits and 2 metadata hits after recovery, got node=%d meta=%d", nodeHits.Load(), metaHits.Load())
	}

	// Subsequent lookups return the latched zone with zero further API/metadata calls.
	curNow = baseNow.Add(5 * time.Minute)
	if z := agent.resolveNodeZone(context.Background()); z != "us-central1-ai1a" {
		t.Fatalf("expected latched zone us-central1-ai1a, got %q", z)
	}
	if nodeHits.Load() != 2 || metaHits.Load() != 2 {
		t.Fatalf("expected latched zone to incur zero further lookups, got node=%d meta=%d", nodeHits.Load(), metaHits.Load())
	}
}

func TestAgentFailedCaptureCleanupConfinementToOwnedBuckets(t *testing.T) {
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCS_BUCKET", "")
	t.Setenv("GCS_LOCAL_BUCKET", "")
	t.Setenv("GCS_BUCKETS_BY_ZONE", "")
	t.Setenv("GCS_RETIRED_BUCKETS", "")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")

	var peerAnyHits atomic.Int32
	var primaryDeleteHits atomic.Int32
	var zonalDeleteHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/storage/v1/b/"), "/")
		if len(parts) < 2 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		bkt := parts[0]
		if bkt == "peer-ro-bkt" {
			peerAnyHits.Add(1)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method == http.MethodDelete {
			if bkt == "primary-bkt" {
				primaryDeleteHits.Add(1)
			}
			if bkt == "zonal-a-bkt" {
				zonalDeleteHits.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == http.MethodGet && parts[1] == "o" && len(parts) == 2 {
			prefix := r.URL.Query().Get("prefix")
			items := []map[string]string{}
			if bkt == "zonal-a-bkt" && strings.Contains(prefix, "a1b2-snap-owned-1700000000") {
				items = append(items, map[string]string{
					"name": prefix + "trainer/chunk-0.zst",
					"size": "256",
				})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"items": items})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	gcsCli := gcsstore.NewClient("primary-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL
	gcsCli.AllowLoopbackEndpointForTest = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.RetryBaseDelay = time.Millisecond

	k8sClient := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{
		nodeName:      "node-zone-a",
		clientset:     k8sClient,
		gcsClient:     gcsCli,
		bucketsByZone: map[string]string{"us-central1-a": "zonal-a-bkt"},
		cachedZone:    "us-central1-a",
		zoneResolved:  true,
		log:           logr.Discard(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train-pod", Namespace: "default"},
		Spec:       corev1.PodSpec{NodeName: "node-zone-a"},
	}

	// Non-owned peer bucket: MUST produce 0 requests to peer-ro-bkt and 0 redirected deletes to primary-bkt.
	agent.handleFailedCheckpointOrUploadWithSourceState(
		context.Background(), pod,
		"c3d4-snap-peer-1700000000", "peer-ro-bkt",
		"", "", "", "", "", "trainer", "", nil, false,
		time.Now(), captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "preemption"}, errors.New("upload checksum error"),
		nil, nil,
	)
	if peerAnyHits.Load() != 0 {
		t.Fatalf("expected 0 GCS requests to non-owned peer-ro-bkt on failed capture cleanup, got %d", peerAnyHits.Load())
	}
	if primaryDeleteHits.Load() != 0 {
		t.Fatalf("expected 0 redirected DELETEs to primary-bkt when failedBucket is peer-ro-bkt, got %d", primaryDeleteHits.Load())
	}

	// Owned zonal bucket: partial uncommitted objects MUST be cleaned up in zonal-a-bkt.
	agent.handleFailedCheckpointOrUploadWithSourceState(
		context.Background(), pod,
		"a1b2-snap-owned-1700000000", "zonal-a-bkt",
		"", "", "", "", "", "trainer", "", nil, false,
		time.Now(), captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "preemption"}, errors.New("upload checksum error"),
		nil, nil,
	)
	if zonalDeleteHits.Load() == 0 {
		t.Fatalf("expected partial uncommitted snapshot cleanup DELETEs against owned zonal-a-bkt, got 0")
	}
	if peerAnyHits.Load() != 0 {
		t.Fatalf("expected 0 GCS requests to peer-ro-bkt overall, got %d", peerAnyHits.Load())
	}
}
