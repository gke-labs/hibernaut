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
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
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
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type captureErrorLogSink struct {
	mu     sync.Mutex
	errors []string
}

func (s *captureErrorLogSink) Init(logr.RuntimeInfo) {}
func (s *captureErrorLogSink) Enabled(int) bool      { return true }
func (s *captureErrorLogSink) Info(int, string, ...interface{}) {
}
func (s *captureErrorLogSink) Error(err error, msg string, _ ...interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := msg
	if err != nil {
		entry += ": " + err.Error()
	}
	s.errors = append(s.errors, entry)
}
func (s *captureErrorLogSink) WithValues(...interface{}) logr.LogSink { return s }
func (s *captureErrorLogSink) WithName(string) logr.LogSink           { return s }
func (s *captureErrorLogSink) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.errors)
}

func TestHydrationFailClosedWebhookAndReconcile(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	baseGCS, _ := newFakeControllerGCS(t, "mk-state-bkt", "hibernaut")
	baseGCS.NamespaceIsolation = true
	parsedBaseURL, err := url.Parse(baseGCS.BaseURL)
	if err != nil {
		t.Fatalf("url.Parse(baseGCS.BaseURL): %v", err)
	}
	revProxy := httputil.NewSingleHostReverseProxy(parsedBaseURL)

	savedSnap := workload.FormatShardedSnapshotID("mk-job-0", time.Unix(1797000100, 0))
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", savedSnap, "trainer")

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:    "trainer",
			Image:   "pytorch:2.5",
			Command: []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
			},
		}},
	}
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &podSpec)
	if err := baseGCS.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:           "default/mk-job",
		Namespace:            "default",
		WorkloadKind:         workload.KindJob,
		WorkloadName:         "mk-job",
		PrebuiltWorkloadName: "job-mk-job-abc",
		SpecFingerprint:      specFP,
		ContainerName:        "trainer",
		LastSnapshotID:       savedSnap,
		SnapshotBucket:       "mk-state-bkt",
		Phase:                "Migrating",
		PreemptionCount:      2,
		UpdatedAt:            time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(mk-job): %v", err)
	}

	// Fault-injecting proxy in front of fake GCS:
	// 0 = healthy, 1 = 403 on state.json, 2 = 503 on state.json, 3 = timeout on state.json, 4 = 503 on gcs-index.json
	var faultMode atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isStateObj := strings.Contains(r.URL.Path, "state.json") || strings.Contains(r.URL.RawQuery, "state.json")
		isIndexObj := strings.Contains(r.URL.Path, "gcs-index.json") || strings.Contains(r.URL.RawQuery, "gcs-index.json")
		switch faultMode.Load() {
		case 1:
			if isStateObj {
				http.Error(w, "forbidden reading state.json", http.StatusForbidden)
				return
			}
		case 2:
			if isStateObj {
				http.Error(w, "service unavailable reading state.json", http.StatusServiceUnavailable)
				return
			}
		case 3:
			if isStateObj {
				select {
				case <-time.After(2 * time.Second):
					w.WriteHeader(http.StatusGatewayTimeout)
				case <-r.Context().Done():
				}
				return
			}
		case 4:
			if isIndexObj {
				http.Error(w, "service unavailable verifying gcs-index.json", http.StatusServiceUnavailable)
				return
			}
		}
		revProxy.ServeHTTP(w, r)
	}))
	defer proxySrv.Close()

	gcsCli := gcsstore.NewClient("mk-state-bkt", "hibernaut")
	gcsCli.BaseURL = proxySrv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1

	mkJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mk-job",
			Namespace: "default",
			UID:       "uid-mk-job",
			Labels: map[string]string{
				labelEnabled:                        "true",
				workload.LabelKueuePrebuiltWorkload: "job-mk-job-abc",
			},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						labelEnabled:                        "true",
						workload.LabelKueuePrebuiltWorkload: "job-mk-job-abc",
					},
				},
				Spec: podSpec,
			},
		},
	}
	freshJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fresh-404-job",
			Namespace: "default",
			UID:       "uid-fresh-404-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       podSpec,
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(mkJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	curNow := time.Date(2026, 11, 11, 16, 0, 0, 0, time.UTC)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsCli,
		stateBucketExplicit: true,
		localBucket:         "mk-state-bkt",
		storageURI:          "gs://mk-state-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	mkPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mk-job-0",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                        "true",
				"batch.kubernetes.io/job-name":      "mk-job",
				workload.LabelKueuePrebuiltWorkload: "job-mk-job-abc",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "mk-job",
				UID:                "uid-mk-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawMKPod, _ := json.Marshal(mkPod)

	baseHydrateMetrics := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)

	// 1. Verify BOTH webhook and reconcile fail closed (no Pending CR created!) across 403, 503, timeout, and snapshot-verify 503.
	for idx, fm := range []struct {
		name string
		mode int32
	}{
		{name: "403 Forbidden on state.json", mode: 1},
		{name: "503 ServiceUnavailable on state.json", mode: 2},
		{name: "DeadlineExceeded timeout on state.json", mode: 3},
		{name: "503 ServiceUnavailable on gcs-index.json verification", mode: 4},
	} {
		faultMode.Store(fm.mode)
		curNow = curNow.Add(15 * time.Minute)

		callCtx := ctx
		var cancel context.CancelFunc
		if fm.mode == 3 {
			callCtx, cancel = context.WithTimeout(ctx, 350*time.Millisecond)
		}
		resp := ctrl.mutatePod(callCtx, &admissionv1.AdmissionRequest{
			UID:       types.UID("req-mk-" + fm.name),
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawMKPod},
		})
		if cancel != nil {
			cancel()
		}
		if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
			t.Fatalf("webhook (%s): expected Allowed=false HTTP 500, got allowed=%v result=%+v", fm.name, resp.Allowed, resp.Result)
		}
		if sm, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "mk-job", metav1.GetOptions{}); !apierrors.IsNotFound(gErr) || sm != nil {
			t.Fatalf("webhook (%s): expected NO Pending Hibernaut CR created, got sm=%+v err=%v", fm.name, sm, gErr)
		}

		// Also verify reconcile path (ensureOrCreateHibernautWithHydrationTimeout / reconcileWorkloads) fails closed without creating a CR.
		curNow = curNow.Add(15 * time.Minute)
		recCtx := ctx
		var recCancel context.CancelFunc
		if fm.mode == 3 {
			recCtx, recCancel = context.WithTimeout(ctx, 350*time.Millisecond)
		}
		ctrl.reconcileWorkloads(recCtx)
		if recCancel != nil {
			recCancel()
		}
		if sm, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "mk-job", metav1.GetOptions{}); !apierrors.IsNotFound(gErr) || sm != nil {
			t.Fatalf("reconcile (%s): expected NO Pending Hibernaut CR created, got sm=%+v err=%v", fm.name, sm, gErr)
		}

		wantCount := baseHydrateMetrics + uint64((idx+1)*2)
		gotCount := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)
		if gotCount < wantCount {
			t.Fatalf("%s: expected hydrate failure metric >= %d, got %d", fm.name, wantCount, gotCount)
		}
	}

	evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foundHydrateEvent := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonWorkloadStateHydrationFailed && ev.InvolvedObject.Name == "mk-job" {
			foundHydrateEvent = true
			break
		}
	}
	if !foundHydrateEvent {
		t.Fatalf("expected Warning Event with Reason=%s on Job/mk-job, got events=%+v", events.ReasonWorkloadStateHydrationFailed, evList.Items)
	}

	// 2. Once transient GCS error clears (mode=0), MultiKueue progress is preserved (hydrates savedSnap in Migrating, NEVER wiped to step 0!).
	faultMode.Store(0)
	respOK := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-mk-recovered",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawMKPod},
	})
	if !respOK.Allowed {
		t.Fatalf("expected recovered Pod admission to succeed, got result=%+v", respOK.Result)
	}
	if !strings.Contains(string(respOK.Patch), savedSnap) {
		t.Fatalf("expected recovered MultiKueue Pod patch to inject restore-from=%s, got patch=%s", savedSnap, string(respOK.Patch))
	}
	hydratedCR, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "mk-job", metav1.GetOptions{})
	if err != nil || hydratedCR == nil {
		t.Fatalf("expected hydrated Hibernaut CR mk-job after recovery: %v", err)
	}
	if gotSnap, _, _ := unstructured.NestedString(hydratedCR.Object, "status", "lastSnapshotID"); gotSnap != savedSnap {
		t.Fatalf("expected hydrated lastSnapshotID=%q, got %q", savedSnap, gotSnap)
	}

	// 3. Reconcile path on HTTP 404 (fresh workload with no state.json) creates Pending CR cleanly.
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, freshJob, metav1.CreateOptions{})
	ctrl.reconcileWorkloads(ctx)
	freshCR, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "fresh-404-job", metav1.GetOptions{})
	if err != nil || freshCR == nil {
		t.Fatalf("expected reconcile on 404 WorkloadState to create Pending Hibernaut CR fresh-404-job: %v", err)
	}
	if ph, _, _ := unstructured.NestedString(freshCR.Object, "status", "phase"); ph != "Pending" {
		t.Fatalf("expected fresh-404-job phase=Pending, got %q", ph)
	}
}

func TestNonIndexedIndependentTasksJobBypass(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	nonIndexedMode := batchv1.NonIndexedCompletion
	indexedMode := batchv1.IndexedCompletion

	nonIndexedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "nonindexed-array",
			Namespace:   "default",
			UID:         "uid-nonindexed-array",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{annIndependentTasks: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism:    ptr.To(int32(2)),
			Completions:    ptr.To(int32(2)),
			CompletionMode: &nonIndexedMode,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{annIndependentTasks: "true"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Command:   []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
					}},
				},
			},
		},
	}

	indexedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "indexed-array",
			Namespace:   "default",
			UID:         "uid-indexed-array",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{annIndependentTasks: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism:    ptr.To(int32(2)),
			Completions:    ptr.To(int32(2)),
			CompletionMode: &indexedMode,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{annIndependentTasks: "true"},
				},
				Spec: nonIndexedJob.Spec.Template.Spec,
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(nonIndexedJob, indexedJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		storageURI:     "gs://test-bkt/hibernaut",
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		log:            logr.Discard(),
	}

	// 1. Reconcile skips CR creation for NonIndexed multi-pod Job, emits MultiNodeUnsupported, and creates per-index CRs for Indexed Job.
	ctrl.reconcileWorkloads(ctx)
	if sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "nonindexed-array", metav1.GetOptions{}); !apierrors.IsNotFound(err) || sm != nil {
		t.Fatalf("expected NO Hibernaut CR for NonIndexed independent-tasks multi-pod Job, got sm=%+v err=%v", sm, err)
	}
	for _, wantIdxCR := range []string{"indexed-array", "indexed-array-1"} {
		if sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, wantIdxCR, metav1.GetOptions{}); err != nil || sm == nil {
			t.Fatalf("expected Hibernaut CR %s for Indexed independent-tasks Job, got err=%v", wantIdxCR, err)
		}
	}

	// 2. Webhook bypasses NonIndexed independent-tasks Pod (even when pod.Annotations carries independent-tasks=true!) and emits MultiNodeUnsupported.
	ctrl.multiNodeWarned = nil
	nonIndexedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "nonindexed-array-abcde",
			Namespace:   "default",
			Labels:      map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "nonindexed-array"},
			Annotations: map[string]string{annIndependentTasks: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "nonindexed-array", UID: "uid-nonindexed-array", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: nonIndexedJob.Spec.Template.Spec,
	}
	rawNonIndexed, _ := json.Marshal(nonIndexedPod)
	respBypass := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-nonindexed",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawNonIndexed},
	})
	if !respBypass.Allowed {
		t.Fatalf("expected NonIndexed multi-pod Job Pod to be bypassed (Allowed=true), got result=%+v", respBypass.Result)
	}
	if !strings.Contains(string(respBypass.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected bypassed=true patch on NonIndexed independent-tasks Job Pod, got patch=%s", string(respBypass.Patch))
	}
	if len(respBypass.Warnings) == 0 || !strings.Contains(respBypass.Warnings[0], "spec.completionMode: Indexed") {
		t.Fatalf("expected warning mentioning spec.completionMode: Indexed, got %+v", respBypass.Warnings)
	}

	evs, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foundIndexedMsg := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonMultiNodeUnsupported && ev.InvolvedObject.Name == "nonindexed-array" && strings.Contains(ev.Message, "spec.completionMode: Indexed") {
			foundIndexedMsg = true
			break
		}
	}
	if !foundIndexedMsg {
		t.Fatalf("expected MultiNodeUnsupported Warning Event mentioning spec.completionMode: Indexed on nonindexed-array, got %+v", evs.Items)
	}

	// 3. Webhook mutates Indexed independent-tasks Pod (completion-index=1) normally.
	indexedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "indexed-array-1-xyz",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "indexed-array",
				workload.LabelCompletionIndex:  "1",
			},
			Annotations: map[string]string{annIndependentTasks: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "indexed-array", UID: "uid-indexed-array", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: indexedJob.Spec.Template.Spec,
	}
	rawIndexed, _ := json.Marshal(indexedPod)
	respIdx := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-indexed-1",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawIndexed},
	})
	if !respIdx.Allowed || strings.Contains(string(respIdx.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected Indexed independent-tasks Pod to be mutated (not bypassed), got patch=%s warnings=%v", string(respIdx.Patch), respIdx.Warnings)
	}
}

func TestControllerHMACKeySecretPrecedenceOverEnv(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "startup-env-key-v1-0123456789abcd")
	t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "startup-env-key-v0-00000000000000")
	t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "true")

	gcsClient, _ := newFakeControllerGCS(t, "hmac-rot-bkt", "hibernaut")
	gcsClient.SetManifestHMACKeys(
		[]byte("startup-env-key-v1-0123456789abcd"),
		[]byte("startup-env-key-v0-00000000000000"),
		true,
	)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      internalauth.InternalAuthSecretName,
			Namespace: "hibernaut-system",
		},
		Data: map[string][]byte{
			internalauth.SecretKeyPrestopHMAC:          []byte("prestop-v2-key-0123456789abcdef"),
			internalauth.SecretKeyManifestHMAC:         []byte("live-secret-key-v2-fedcba98765432"),
			internalauth.SecretKeyPreviousManifestHMAC: []byte("startup-env-key-v1-0123456789abcd"),
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(secret)
	ctrl := &Controller{
		clientset:      k8sClient,
		gcsClient:      gcsClient,
		podNamespace:   "hibernaut-system",
		prestopHMACKey: []byte("prestop-v1-key"),
		log:            logr.Discard(),
	}

	// Sign a state file with v1 before live rotation.
	v1Signer := cloneGCSClientForReload(gcsClient)
	v1Signer.SetManifestHMACKeys([]byte("startup-env-key-v1-0123456789abcd"), nil, true)
	if err := v1Signer.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/v1-signed",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "v1-signed",
		LastSnapshotID: "snap-v1-1797000001",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(v1): %v", err)
	}

	// Sign a state file with retired v0.
	v0Signer := cloneGCSClientForReload(gcsClient)
	v0Signer.SetManifestHMACKeys([]byte("startup-env-key-v0-00000000000000"), nil, true)
	if err := v0Signer.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/v0-signed",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "v0-signed",
		LastSnapshotID: "snap-v0-1797000000",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(v0): %v", err)
	}

	// 1. Live Secret reload MUST promote live-secret-key-v2 (and previous=v1) despite static startup env vars!
	ctrl.reloadAuthKeysFromSecret(ctx)
	activeGCS := ctrl.currentGCSClient()
	if activeGCS == gcsClient {
		t.Fatal("expected reloadAuthKeysFromSecret to swap in a cloned *gcsstore.Client without mutating base client in place")
	}
	if string(activeGCS.ManifestHMACKey) != "live-secret-key-v2-fedcba98765432" {
		t.Fatalf("expected live Secret manifest-hmac-key to take precedence over startup env var, got %q", string(activeGCS.ManifestHMACKey))
	}
	if string(activeGCS.PreviousManifestHMACKey) != "startup-env-key-v1-0123456789abcd" {
		t.Fatalf("expected live Secret previous-manifest-hmac-key=v1, got %q", string(activeGCS.PreviousManifestHMACKey))
	}

	// Controller writes new WorkloadState signed with v2; v2-only verifier accepts it!
	if err := activeGCS.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/v2-signed",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "v2-signed",
		LastSnapshotID: "snap-v2-1797000002",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(v2): %v", err)
	}
	v2OnlyVerifier := cloneGCSClientForReload(activeGCS)
	v2OnlyVerifier.SetManifestHMACKeys([]byte("live-secret-key-v2-fedcba98765432"), nil, true)
	if _, err := v2OnlyVerifier.LoadWorkloadState(ctx, "default/v2-signed"); err != nil {
		t.Fatalf("expected v2-only verifier to accept WorkloadState signed after Secret rotation: %v", err)
	}

	// Active controller verifies both v2 and previous=v1, while rejecting retired v0!
	if _, err := activeGCS.LoadWorkloadState(ctx, "default/v1-signed"); err != nil {
		t.Fatalf("expected rotated controller to verify previous key v1: %v", err)
	}
	if _, err := activeGCS.LoadWorkloadState(ctx, "default/v0-signed"); err == nil {
		t.Fatal("expected rotated controller to reject retired startup env key v0")
	}

	// 2. Retiring previous-manifest-hmac-key from the live Secret revokes v1 without resurrecting env v0!
	secret.Data[internalauth.SecretKeyPreviousManifestHMAC] = nil
	if _, err := k8sClient.CoreV1().Secrets("hibernaut-system").Update(ctx, secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctrl.reloadAuthKeysFromSecret(ctx)
	postRetireGCS := ctrl.currentGCSClient()
	if len(postRetireGCS.PreviousManifestHMACKey) != 0 {
		t.Fatalf("expected retired previous-manifest-hmac-key to be empty, got %q", string(postRetireGCS.PreviousManifestHMACKey))
	}
	if _, err := postRetireGCS.LoadWorkloadState(ctx, "default/v1-signed"); err == nil {
		t.Fatal("expected retired v1 key to be rejected once removed from live Secret")
	}
}

func TestObservabilityAndColdCacheCapacityAdvisor(t *testing.T) {
	ctx := context.Background()

	// 1. Cold-cache GCE Capacity Advisor failure logs structured error and increments hibernaut_capacity_advisor_errors_total.
	var failAdv atomic.Bool
	failAdv.Store(true)
	advSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("proj-test"))
		case "/computeMetadata/v1/instance/attributes/cluster-location":
			_, _ = w.Write([]byte("us-central1"))
		case "/compute/beta/projects/proj-test/regions/us-central1/advice/capacity":
			if failAdv.Load() {
				http.Error(w, "capacity advisor outage", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"recommendations":[{"scores":{"obtainability":0.9,"uptimeScore":0.8},"estimatedUptime":"7200s","shards":[{"zone":"zones/us-central1-a"}]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer advSrv.Close()

	sink := &captureErrorLogSink{}
	ca := NewCapacityAdvisor(true, func(context.Context) (string, error) { return "tok", nil }, logr.New(sink))
	ca.computeBaseURL = advSrv.URL
	ca.metadataURL = advSrv.URL

	beforeCAErrs := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_capacity_advisor_errors_total")
	if scores := ca.RecommendZones(ctx, []string{"a3-highgpu-1g"}); len(scores) != 0 {
		t.Fatalf("expected nil scores on cold-cache failure, got %+v", scores)
	}
	if scores := ca.RecommendZones(ctx, []string{"a3-highgpu-1g"}); len(scores) != 0 {
		t.Fatalf("expected nil scores on second cold-cache failure, got %+v", scores)
	}
	afterCAErrs := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_capacity_advisor_errors_total")
	if afterCAErrs != beforeCAErrs+2 {
		t.Fatalf("expected hibernaut_capacity_advisor_errors_total to increment by 2 across 2 cold-cache failures, got %d -> %d", beforeCAErrs, afterCAErrs)
	}
	if sink.Count() != 1 {
		t.Fatalf("expected cold-cache Capacity Advisor error log to be rate-limited to 1 entry within window, got %d", sink.Count())
	}

	// Populate cache, expire TTL, then fail upstream -> serves stale cache without incrementing cold-cache error counter.
	failAdv.Store(false)
	warmScores := ca.RecommendZones(ctx, []string{"a3-highgpu-1g"})
	if len(warmScores) != 1 || warmScores[0].Zone != "us-central1-a" {
		t.Fatalf("expected warm zone score us-central1-a, got %+v", warmScores)
	}
	ca.mu.Lock()
	for k, ent := range ca.cache {
		ent.expiresAt = time.Now().Add(-time.Second)
		ca.cache[k] = ent
	}
	ca.mu.Unlock()
	failAdv.Store(true)
	staleScores := ca.RecommendZones(ctx, []string{"a3-highgpu-1g"})
	if len(staleScores) != 1 || staleScores[0].Zone != "us-central1-a" {
		t.Fatalf("expected stale cache fallback, got %+v", staleScores)
	}
	if got := parsePrometheusMetricValue(metrics.Default().RenderText(), "hibernaut_capacity_advisor_errors_total"); got != afterCAErrs {
		t.Fatalf("expected stale-cache fallback not to increment cold-cache error counter, got %d -> %d", afterCAErrs, got)
	}

	// 2. configureControllerRestConfig and configureWebhookRestConfig wrap K8s client HTTP transport cleanly.
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/missing") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer apiSrv.Close()

	ctrlCfg := &rest.Config{Host: apiSrv.URL}
	configureControllerRestConfig(ctrlCfg)
	whCfg := &rest.Config{Host: apiSrv.URL}
	configureWebhookRestConfig(whCfg)

	beforeCtrl2xx := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_k8s_client_requests_total{component="controller",status_class="2xx"}`)
	beforeWH404 := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_k8s_client_requests_total{component="webhook",status_class="404"}`)

	ctrlHTTP := &http.Client{Transport: ctrlCfg.WrapTransport(http.DefaultTransport)}
	resp1, err := ctrlHTTP.Get(apiSrv.URL + "/api/v1/pods")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp1.Body.Close()

	whHTTP := &http.Client{Transport: whCfg.WrapTransport(http.DefaultTransport)}
	resp2, err := whHTTP.Get(apiSrv.URL + "/missing")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()

	rendered := metrics.Default().RenderText()
	if got := parsePrometheusMetricValue(rendered, `hibernaut_k8s_client_requests_total{component="controller",status_class="2xx"}`); got != beforeCtrl2xx+1 {
		t.Fatalf("expected controller 2xx k8s request metric +1, got %d -> %d", beforeCtrl2xx, got)
	}
	if got := parsePrometheusMetricValue(rendered, `hibernaut_k8s_client_requests_total{component="webhook",status_class="404"}`); got != beforeWH404+1 {
		t.Fatalf("expected webhook 404 k8s request metric +1, got %d -> %d", beforeWH404, got)
	}
}

func TestStaleAndUnsyncedInformerGCSafety(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 11, 18, 0, 0, 0, time.UTC)
	oldSnapTS := curNow.Add(-2 * time.Hour)

	gcsClient, _ := newFakeControllerGCS(t, "gc-safe-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true

	snapLiveCR := workload.FormatShardedSnapshotID("live-cr-job-0", oldSnapTS)
	snapLaggingJob := workload.FormatShardedSnapshotID("lag-job-0", oldSnapTS)
	snapStateRef := workload.FormatShardedSnapshotID("mk-peer-job-0", oldSnapTS)
	snapTrueOrphan := workload.FormatShardedSnapshotID("true-orphan-0", oldSnapTS)

	for _, s := range []string{snapLiveCR, snapLaggingJob, snapStateRef, snapTrueOrphan} {
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", s, "trainer")
	}

	// Active WorkloadState in GCS protecting snapStateRef across clusters.
	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/mk-peer-job",
		Namespace:      "default",
		WorkloadKind:   workload.KindJob,
		WorkloadName:   "mk-peer-job",
		ContainerName:  "trainer",
		LastSnapshotID: snapStateRef,
		SnapshotBucket: "gc-safe-bkt",
		Phase:          "Migrating",
		UpdatedAt:      curNow,
	}); err != nil {
		t.Fatalf("SaveWorkloadState(mk-peer-job): %v", err)
	}

	// Live Job in apiserver (omitted from stale jobLister!) + its Hibernaut CR.
	liveLagJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lag-job",
			Namespace: "default",
			UID:       "uid-lag-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch:2.5",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	lagSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "lag-job",
				"namespace":  "default",
				"uid":        "uid-sm-lag",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"logicalKey":   "default/lag-job",
				"workloadKind": "Job",
				"workloadName": "lag-job",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapLaggingJob,
				"snapshotBucket": "gc-safe-bkt",
				"containerName":  "trainer",
			},
		},
	}
	// Live Hibernaut CR in apiserver (omitted from stale hibernautLister!) referencing snapLiveCR.
	liveOnlySM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "live-cr-job",
				"namespace": "default",
				"uid":       "uid-sm-live",
			},
			"spec": map[string]interface{}{
				"logicalKey":   "default/live-cr-job",
				"workloadKind": "Job",
				"workloadName": "live-cr-job",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapLiveCR,
				"snapshotBucket": "gc-safe-bkt",
				"containerName":  "trainer",
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(liveLagJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lagSM, liveOnlySM)

	// Build stale in-memory listers: jobIndexer is EMPTY (missing liveLagJob!), hibIndexer has ONLY lagSM (missing liveOnlySM!).
	podIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{podByMigrationIndex: podMigrationIndexFunc})
	jobIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	hibIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = hibIndexer.Add(lagSM)

	var syncedFlag atomic.Bool
	ctrl := &Controller{
		clientset:               k8sClient,
		dynClient:               dynClient,
		gcsClient:               gcsClient,
		localBucket:             "gc-safe-bkt",
		stateBucketExplicit:     true,
		storageURI:              "gs://gc-safe-bkt/hibernaut",
		orphanSweepGraceSec:     600,
		podLister:               corelisters.NewPodLister(podIndexer),
		podIndexer:              podIndexer,
		podInformerSynced:       syncedFlag.Load,
		jobLister:               batchlisters.NewJobLister(jobIndexer),
		jobInformerSynced:       syncedFlag.Load,
		hibernautLister:         cache.NewGenericLister(hibIndexer, hibernautGVR.GroupResource()),
		hibernautInformerSynced: syncedFlag.Load,
		nowFn:                   func() time.Time { return curNow },
		log:                     logr.Discard(),
	}
	ctrl.informerGen.Store(1)

	snapExists := func(snapID string) bool {
		_, err := gcsClient.WithNamespace("default").VerifySnapshotCommitted(ctx, snapID, "trainer")
		return err == nil
	}

	// 1. Informer caches NOT synced (syncedFlag=false, informersSynced=false) -> even snapTrueOrphan MUST NOT be deleted!
	ctrl.informersSynced.Store(false)
	syncedFlag.Store(false)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	ctrl.sweepOrphanSnapshots(ctx, map[string]bool{})
	for _, s := range []string{snapLiveCR, snapLaggingJob, snapStateRef, snapTrueOrphan} {
		if !snapExists(s) {
			t.Fatalf("unsynced informer guard failed: snapshot %s was deleted while informers were not synced", s)
		}
	}

	// Also verify when informersSynced=true but individual InformerSynced returns false -> still refuses GC!
	ctrl.informersSynced.Store(true)
	syncedFlag.Store(false)
	ctrl.sweepOrphanSnapshots(ctx, map[string]bool{})
	if !snapExists(snapTrueOrphan) {
		t.Fatal("expected sweepOrphanSnapshots to refuse deletion when podInformerSynced() == false")
	}

	// 2. Informers synced=true, but caches are STALE (missing liveLagJob and liveOnlySM):
	// Run >2 passes across >60s -> live API double-checks MUST protect snapLaggingJob, snapLiveCR, and snapStateRef,
	// while deleting ONLY genuinely unreferenced snapTrueOrphan!
	syncedFlag.Store(true)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	curNow = curNow.Add(75 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if !ctrl.runOrphanSweeperOnce(ctx, ctrl.leaderTerm.Load()) {
		t.Fatal("expected decoupled orphan sweeper to run after reconcile published refSnapshot")
	}
	ctrl.WaitAsyncDeletes()

	if !snapExists(snapLaggingJob) {
		t.Fatal("stale jobLister caused GC of snapLaggingJob despite live Job existing in apiserver")
	}
	if !snapExists(snapLiveCR) {
		t.Fatal("stale hibernautLister caused orphan GC of snapLiveCR despite live Hibernaut CR existing in apiserver")
	}
	if !snapExists(snapStateRef) {
		t.Fatal("orphan GC deleted snapStateRef despite active GCS WorkloadState reference")
	}
	if snapExists(snapTrueOrphan) {
		t.Fatal("expected genuinely unreferenced expired snapTrueOrphan to be garbage-collected once informers synced")
	}
}

func TestTesterNamespaceKueueAndCollectDebugDryRun(t *testing.T) {
	repoRoot := filepath.Join("..", "..")

	// 1. setup-tester-namespace.sh --with-kueue grants workload delete + localqueue read and renders LocalQueue.
	setupScript := filepath.Join(repoRoot, "hack", "setup-tester-namespace.sh")
	helpOut, err := exec.Command("bash", setupScript, "--help").CombinedOutput()
	if err != nil {
		t.Fatalf("setup-tester-namespace.sh --help failed: %v\n%s", err, string(helpOut))
	}
	if !strings.Contains(string(helpOut), "--with-kueue") || !strings.Contains(string(helpOut), "--cluster-queue") {
		t.Fatalf("expected --with-kueue and --cluster-queue in --help:\n%s", string(helpOut))
	}

	kueueOut, err := exec.Command("bash", setupScript, "--ldap", "alice", "--email", "alice@example.com", "--with-kueue", "--dry-run").CombinedOutput()
	if err != nil {
		t.Fatalf("setup-tester-namespace.sh --with-kueue --dry-run failed: %v\n%s", err, string(kueueOut))
	}
	rendered := string(kueueOut)
	assertCompleteK8sYAMLDocuments(t, "setup-tester-namespace --with-kueue", rendered, false)
	if !strings.Contains(rendered, `resources: ["workloads"]`) || !strings.Contains(rendered, `verbs: ["get", "list", "watch", "delete"]`) {
		t.Fatalf("expected kueue workloads get/list/watch/delete rule in --with-kueue output:\n%s", rendered)
	}
	if !strings.Contains(rendered, `resources: ["localqueues"]`) || !strings.Contains(rendered, "kind: LocalQueue") || !strings.Contains(rendered, "clusterQueue: cq-hibernaut") {
		t.Fatalf("expected LocalQueue -> cq-hibernaut in --with-kueue output:\n%s", rendered)
	}

	// Custom --cluster-queue override.
	customOut, err := exec.Command("bash", setupScript, "--ldap", "bob", "--email", "bob@example.com", "--with-kueue", "--cluster-queue", "cq-spot-h100", "--dry-run").CombinedOutput()
	if err != nil || !strings.Contains(string(customOut), "clusterQueue: cq-spot-h100") {
		t.Fatalf("expected custom clusterQueue cq-spot-h100, err=%v out=\n%s", err, string(customOut))
	}

	// 2. collect-debug.sh --dry-run prints accurate output archive path & label selectors without creating files.
	collectScript := filepath.Join(repoRoot, "hack", "collect-debug.sh")
	tmpDir := t.TempDir()
	targetTar := filepath.Join(tmpDir, "nested-not-created", "hb-dryrun.tar.gz")
	dryOut, err := exec.Command("bash", collectScript, "--dry-run", "--namespace", "tester-alice", "--workload", "demo-job", "--output", targetTar).CombinedOutput()
	if err != nil {
		t.Fatalf("collect-debug.sh --dry-run failed: %v\n%s", err, string(dryOut))
	}
	dryStr := string(dryOut)
	for _, want := range []string{
		targetTar,
		"app=hibernaut-controller",
		"app in (hibernaut-agent,hibernaut-agent-cpu)",
		"tester-alice",
		"demo-job",
	} {
		if !strings.Contains(dryStr, want) {
			t.Fatalf("expected collect-debug.sh --dry-run output to contain %q:\n%s", want, dryStr)
		}
	}
	if _, statErr := os.Stat(filepath.Dir(targetTar)); !os.IsNotExist(statErr) {
		t.Fatalf("expected collect-debug.sh --dry-run to create zero files/directories, statErr=%v", statErr)
	}
}

func TestHydrationMissingLastSnapshotFallbackCases(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	gcsClient, _ := newFakeControllerGCS(t, "mk-fallback-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true

	validPrevSnap := workload.FormatShardedSnapshotID("case-c-job-0", time.Unix(1797100100, 0))
	missingLastSnapC := workload.FormatShardedSnapshotID("case-c-job-0", time.Unix(1797100200, 0))
	missingLastSnapD := workload.FormatShardedSnapshotID("case-d-job-0", time.Unix(1797100300, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", validPrevSnap, "trainer")

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:    "trainer",
			Image:   "pytorch:2.5",
			Command: []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
			},
		}},
	}
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &podSpec)

	// Case (c): WorkloadState 200 with LastSnapshotID 404 on gcs-index.json + valid PreviousSnapshotID -> hydrates Migrating on PreviousSnapshotID.
	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:             "default/case-c-job",
		Namespace:              "default",
		WorkloadKind:           workload.KindJob,
		WorkloadName:           "case-c-job",
		SpecFingerprint:        specFP,
		ContainerName:          "trainer",
		LastSnapshotID:         missingLastSnapC,
		SnapshotBucket:         "mk-fallback-bkt",
		PreviousSnapshotID:     validPrevSnap,
		PreviousSnapshotBucket: "mk-fallback-bkt",
		Phase:                  "Migrating",
		PreemptionCount:        3,
		UpdatedAt:              time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(case-c-job): %v", err)
	}

	// Case (d): WorkloadState 200 with LastSnapshotID 404 on gcs-index.json + empty PreviousSnapshotID -> starts cleanly as Pending.
	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:      "default/case-d-job",
		Namespace:       "default",
		WorkloadKind:    workload.KindJob,
		WorkloadName:    "case-d-job",
		SpecFingerprint: specFP,
		ContainerName:   "trainer",
		LastSnapshotID:  missingLastSnapD,
		SnapshotBucket:  "mk-fallback-bkt",
		Phase:           "Migrating",
		PreemptionCount: 1,
		UpdatedAt:       time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(case-d-job): %v", err)
	}

	makeJob := func(name string, uid types.UID) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       uid,
				Labels:    map[string]string{labelEnabled: "true"},
			},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec:       podSpec,
				},
			},
		}
	}

	jobC := makeJob("case-c-job", "uid-case-c")
	jobD := makeJob("case-d-job", "uid-case-d")
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(jobC, jobD)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		localBucket:         "mk-fallback-bkt",
		storageURI:          "gs://mk-fallback-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		log:                 logr.Discard(),
	}

	podC := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "case-c-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "case-c-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "case-c-job", UID: "uid-case-c", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawPodC, _ := json.Marshal(podC)
	respC := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-case-c",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPodC},
	})
	if !respC.Allowed {
		t.Fatalf("Case (c): expected Pod admission to succeed on valid PreviousSnapshotID, got %+v", respC.Result)
	}
	if !strings.Contains(string(respC.Patch), validPrevSnap) || strings.Contains(string(respC.Patch), missingLastSnapC) {
		t.Fatalf("Case (c): expected patch to inject restore-from=%s (not missing %s), got patch=%s", validPrevSnap, missingLastSnapC, string(respC.Patch))
	}
	crC, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "case-c-job", metav1.GetOptions{})
	if err != nil || crC == nil {
		t.Fatalf("Case (c): expected hydrated Hibernaut CR case-c-job: %v", err)
	}
	if ph, _, _ := unstructured.NestedString(crC.Object, "status", "phase"); ph != "Migrating" {
		t.Fatalf("Case (c): expected phase=Migrating, got %q", ph)
	}
	if gotSnap, _, _ := unstructured.NestedString(crC.Object, "status", "lastSnapshotID"); gotSnap != validPrevSnap {
		t.Fatalf("Case (c): expected lastSnapshotID=%q, got %q", validPrevSnap, gotSnap)
	}

	podD := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "case-d-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "case-d-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "case-d-job", UID: "uid-case-d", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawPodD, _ := json.Marshal(podD)
	respD := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-case-d",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPodD},
	})
	if !respD.Allowed {
		t.Fatalf("Case (d): expected clean Pending Pod admission, got %+v", respD.Result)
	}
	if strings.Contains(string(respD.Patch), `"restore-from"`) || strings.Contains(string(respD.Patch), missingLastSnapD) {
		t.Fatalf("Case (d): expected fresh step-0 launch without restore-from, got patch=%s", string(respD.Patch))
	}
	crD, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "case-d-job", metav1.GetOptions{})
	if err != nil || crD == nil {
		t.Fatalf("Case (d): expected Pending Hibernaut CR case-d-job: %v", err)
	}
	if ph, _, _ := unstructured.NestedString(crD.Object, "status", "phase"); ph != "Pending" {
		t.Fatalf("Case (d): expected phase=Pending, got %q", ph)
	}
	if gotSnap, _, _ := unstructured.NestedString(crD.Object, "status", "lastSnapshotID"); gotSnap != "" {
		t.Fatalf("Case (d): expected empty lastSnapshotID, got %q", gotSnap)
	}
}

func TestPreExistingHibernautTransientVerifyFailClosed(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	baseGCS, _ := newFakeControllerGCS(t, "f2-bkt", "hibernaut")
	baseGCS.NamespaceIsolation = true
	parsedURL, err := url.Parse(baseGCS.BaseURL)
	if err != nil {
		t.Fatal(err)
	}
	revProxy := httputil.NewSingleHostReverseProxy(parsedURL)

	snapNMinus1 := workload.FormatShardedSnapshotID("f2-job-0", time.Unix(1797200100, 0))
	snapN := workload.FormatShardedSnapshotID("f2-job-0", time.Unix(1797200200, 0))
	snapUncommitted := workload.FormatShardedSnapshotID("f2-job-0", time.Unix(1797200300, 0))
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapNMinus1, "trainer")
	seedCommittedSnapshotInFakeGCS(t, baseGCS, "default", snapN, "trainer")

	// Fault modes:
	// 0 = healthy
	// 1 = 503 on snapN ONLY (snapNMinus1 returns 200 to prove we NEVER roll back N -> N-1 on transient error!)
	// 2 = timeout on snapN
	// 3 = 503 on snapNMinus1
	var faultMode atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		full := r.URL.Path + "?" + r.URL.RawQuery
		switch faultMode.Load() {
		case 1:
			if strings.Contains(full, snapN) {
				http.Error(w, "transient 503 on snapN", http.StatusServiceUnavailable)
				return
			}
		case 2:
			if strings.Contains(full, snapN) {
				select {
				case <-time.After(2 * time.Second):
					w.WriteHeader(http.StatusGatewayTimeout)
				case <-r.Context().Done():
				}
				return
			}
		case 3:
			if strings.Contains(full, snapNMinus1) {
				http.Error(w, "transient 503 on snapNMinus1", http.StatusServiceUnavailable)
				return
			}
		}
		revProxy.ServeHTTP(w, r)
	}))
	defer proxySrv.Close()

	gcsCli := gcsstore.NewClient("f2-bkt", "hibernaut")
	gcsCli.BaseURL = proxySrv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RetryMaxAttempts = 1

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:    "trainer",
			Image:   "pytorch:2.5",
			Command: []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
			},
		}},
	}
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &podSpec)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "f2-job",
			Namespace: "default",
			UID:       "uid-f2-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       podSpec,
			},
		},
	}

	preExistingSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "f2-job",
				"namespace": "default",
				"uid":       "uid-sm-f2",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion":         "batch/v1",
						"kind":               "Job",
						"name":               "f2-job",
						"uid":                "uid-f2-job",
						"controller":         true,
						"blockOwnerDeletion": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":    "Job",
				"workloadName":    "f2-job",
				"jobName":         "f2-job",
				"logicalKey":      "default/f2-job",
				"fallbackPolicy":  "ColdRestart",
				"specFingerprint": specFP,
			},
			"status": map[string]interface{}{
				"phase":                  "Migrating",
				"containerName":          "trainer",
				"lastSnapshotID":         snapN,
				"snapshotBucket":         "f2-bkt",
				"previousSnapshotID":     snapNMinus1,
				"previousSnapshotBucket": "f2-bkt",
			},
		},
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, preExistingSM)
	var curNowNano atomic.Int64
	curNowNano.Store(time.Date(2026, 11, 11, 18, 0, 0, 0, time.UTC).UnixNano())
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		gcsClient:      gcsCli,
		localBucket:    "f2-bkt",
		storageURI:     "gs://f2-bkt/hibernaut",
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		nowFn:          func() time.Time { return time.Unix(0, curNowNano.Load()).UTC() },
		log:            logr.Discard(),
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "f2-job-repl",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "f2-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "f2-job", UID: "uid-f2-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawPod, _ := json.Marshal(pod)

	beforeMetric := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)

	// 1. Transient 503 on snapN with fallbackPolicy=ColdRestart -> Allowed=false (500), NO rollback to snapNMinus1, NO ColdRestart!
	faultMode.Store(1)
	resp503 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-f2-503",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if resp503.Allowed || resp503.Result == nil || resp503.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 deny on transient 503 under fallbackPolicy=ColdRestart, got allowed=%v result=%+v", resp503.Allowed, resp503.Result)
	}
	if len(resp503.Patch) != 0 {
		t.Fatalf("expected no rollback mutation patch on transient lastSnapshotID error, got %s", string(resp503.Patch))
	}
	if smAfter503, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "f2-job", metav1.GetOptions{}); gErr == nil {
		if ph, _, _ := unstructured.NestedString(smAfter503.Object, "status", "phase"); ph != "Migrating" {
			t.Fatalf("expected Hibernaut to remain in Migrating on transient 503, got phase=%q", ph)
		}
	}
	after503Metric := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)
	if after503Metric < beforeMetric+1 {
		t.Fatalf("expected hydrate sync failure counter increment, got %d -> %d", beforeMetric, after503Metric)
	}

	evs, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foundEvent := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonWorkloadStateHydrationFailed {
			foundEvent = true
			break
		}
	}
	if !foundEvent {
		t.Fatalf("expected %s Warning Event on transient snapshot verification error, got %+v", events.ReasonWorkloadStateHydrationFailed, evs.Items)
	}

	// 2. Timeout on snapN -> Allowed=false (500).
	faultMode.Store(2)
	curNowNano.Add(int64(15 * time.Minute))
	shortCtx, cancelShort := context.WithTimeout(ctx, 250*time.Millisecond)
	respTimeout := ctrl.mutatePod(shortCtx, &admissionv1.AdmissionRequest{
		UID:       "req-f2-timeout",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	cancelShort()
	if respTimeout.Allowed || respTimeout.Result == nil || respTimeout.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 deny on timeout under fallbackPolicy=ColdRestart, got allowed=%v result=%+v", respTimeout.Allowed, respTimeout.Result)
	}

	// 3. Confirmed 404 on lastSnapshotID + transient 503 on previousSnapshotID -> Allowed=false (500), NOT ColdRestart!
	faultMode.Store(3)
	curNowNano.Add(int64(15 * time.Minute))
	sm404N, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "f2-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(sm404N.Object, snapUncommitted, "status", "lastSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm404N, metav1.UpdateOptions{})
	respPrev503 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-f2-prev503",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if respPrev503.Allowed || respPrev503.Result == nil || respPrev503.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 deny when previousSnapshotID fallback hits 503, got allowed=%v result=%+v", respPrev503.Allowed, respPrev503.Result)
	}

	// 4. Standalone restoreTargetSnapshotID == previousSnapshotID hitting 503 under ColdRestart -> Allowed=false (500), NOT ColdRestart!
	_ = unstructured.SetNestedField(sm404N.Object, snapN, "status", "lastSnapshotID")
	_ = unstructured.SetNestedField(sm404N.Object, snapNMinus1, "status", "restoreTargetSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm404N, metav1.UpdateOptions{})
	respTargetPrev503 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-f2-target-prev503",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if respTargetPrev503.Allowed || respTargetPrev503.Result == nil || respTargetPrev503.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 deny when standalone restoreTargetSnapshotID=previousSnapshotID hits 503, got allowed=%v result=%+v", respTargetPrev503.Allowed, respTargetPrev503.Result)
	}

	// 5. Restore healthy mode with restoreTargetSnapshotID cleared -> admits Pod restoring snapN!
	_ = unstructured.SetNestedField(sm404N.Object, "", "status", "restoreTargetSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm404N, metav1.UpdateOptions{})
	faultMode.Store(0)
	respRecovered := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-f2-ok",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !respRecovered.Allowed || !strings.Contains(string(respRecovered.Patch), snapN) {
		t.Fatalf("expected recovered Pod admission to restore snapN=%s, got allowed=%v patch=%s", snapN, respRecovered.Allowed, string(respRecovered.Patch))
	}
}

func TestEnsureHibernautUpdateStatusRetryAndCleanup(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")

	gcsClient, _ := newFakeControllerGCS(t, "f3-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true
	savedSnap := workload.FormatShardedSnapshotID("f3-job-0", time.Unix(1797300100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", savedSnap, "trainer")

	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:    "trainer",
			Image:   "pytorch:2.5",
			Command: []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
			},
		}},
	}
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &podSpec)
	for _, jobName := range []string{"f3-conflict-job", "f3-fail-job"} {
		if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:      "default/" + jobName,
			Namespace:       "default",
			WorkloadKind:    workload.KindJob,
			WorkloadName:    jobName,
			SpecFingerprint: specFP,
			ContainerName:   "trainer",
			LastSnapshotID:  savedSnap,
			SnapshotBucket:  "f3-bkt",
			Phase:           "Migrating",
			UpdatedAt:       time.Now().UTC(),
		}); err != nil {
			t.Fatalf("SaveWorkloadState(%s): %v", jobName, err)
		}
	}

	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)

	var conflictCount atomic.Int32
	dynClient.PrependReactor("create", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		u := ca.GetObject().(*unstructured.Unstructured).DeepCopy()
		// Simulate real CRD /status subresource stripping .status on Create.
		delete(u.Object, "status")
		if u.GetUID() == "" {
			u.SetUID(types.UID("uid-" + u.GetName()))
		}
		if err := dynClient.Tracker().Create(hibernautGVR, u, ca.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, u, nil
	})
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		ua := action.(k8stesting.UpdateAction)
		u := ua.GetObject().(*unstructured.Unstructured)
		if u.GetName() == "f3-conflict-job" && conflictCount.Add(1) == 1 {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), u.GetName(), errors.New("simulated 409 on UpdateStatus"))
		}
		if u.GetName() == "f3-fail-job" {
			return true, nil, apierrors.NewServiceUnavailable("simulated permanent apiserver outage on UpdateStatus")
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		localBucket:         "f3-bkt",
		storageURI:          "gs://f3-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		log:                 logr.Discard(),
	}

	// 1. 409 Conflict on UpdateStatus retries and persists hydrated status cleanly.
	dmConflict := desiredMigration{
		Namespace:       "default",
		Name:            "f3-conflict-job",
		LogicalKey:      "default/f3-conflict-job",
		WorkloadKind:    workload.KindJob,
		WorkloadName:    "f3-conflict-job",
		OwnerAPIVer:     "batch/v1",
		OwnerUID:        "uid-job-conflict",
		FallbackPolicy:  "ColdRestart",
		SpecFingerprint: specFP,
	}
	createdOK, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dmConflict, nil, 2*time.Second)
	if err != nil || createdOK == nil {
		t.Fatalf("expected UpdateStatus 409 retry to succeed, got err=%v", err)
	}
	if conflictCount.Load() != 2 {
		t.Fatalf("expected 2 UpdateStatus attempts (1 conflict + 1 success), got %d", conflictCount.Load())
	}
	if ph, _, _ := unstructured.NestedString(createdOK.Object, "status", "phase"); ph != "Migrating" {
		t.Fatalf("expected hydrated phase=Migrating after 409 retry, got %q", ph)
	}
	if gotSnap, _, _ := unstructured.NestedString(createdOK.Object, "status", "lastSnapshotID"); gotSnap != savedSnap {
		t.Fatalf("expected hydrated lastSnapshotID=%q, got %q", savedSnap, gotSnap)
	}

	// 2. Permanent UpdateStatus failure cleans up uninitialized CR (stripping finalizers), records hydration failure, and returns error.
	beforeHydFail := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)
	dmFail := desiredMigration{
		Namespace:       "default",
		Name:            "f3-fail-job",
		LogicalKey:      "default/f3-fail-job",
		WorkloadKind:    workload.KindJob,
		WorkloadName:    "f3-fail-job",
		OwnerAPIVer:     "batch/v1",
		OwnerUID:        "uid-job-fail",
		FallbackPolicy:  "ColdRestart",
		SpecFingerprint: specFP,
	}
	badCR, err := ctrl.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dmFail, nil, 2*time.Second)
	if err == nil || badCR != nil || !strings.Contains(err.Error(), "persist hydrated Hibernaut status") {
		t.Fatalf("expected error from permanent UpdateStatus failure, got cr=%+v err=%v", badCR, err)
	}
	if leftover, gErr := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "f3-fail-job", metav1.GetOptions{}); !apierrors.IsNotFound(gErr) || leftover != nil {
		t.Fatalf("expected uninitialized Hibernaut CR f3-fail-job to be deleted on permanent UpdateStatus failure, got cr=%+v err=%v", leftover, gErr)
	}
	afterHydFail := parsePrometheusMetricValue(metrics.Default().RenderText(), `hibernaut_workload_state_sync_failures_total{component="hydrate"}`)
	if afterHydFail < beforeHydFail+1 {
		t.Fatalf("expected hydrate sync failure counter to increment on permanent UpdateStatus error, got %d -> %d", beforeHydFail, afterHydFail)
	}

	// 3. mutatePod returns HTTP 500 if another replica's CR still has empty status.phase after the 600ms poll loop.
	uninitJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "f3-uninit-job", Namespace: "default", UID: "uid-uninit-job", Labels: map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)), Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       podSpec,
			},
		},
	}
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, uninitJob, metav1.CreateOptions{})
	uninitSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "f3-uninit-job",
				"namespace": "default",
				"uid":       "uid-sm-uninit",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1", "kind": "Job", "name": "f3-uninit-job", "uid": "uid-uninit-job", "controller": true, "blockOwnerDeletion": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job", "workloadName": "f3-uninit-job", "jobName": "f3-uninit-job",
				"logicalKey": "default/f3-uninit-job", "specFingerprint": specFP,
			},
		},
	}
	if _, err := dynClient.Tracker().Get(hibernautGVR, "default", "f3-uninit-job"); apierrors.IsNotFound(err) {
		_ = dynClient.Tracker().Add(uninitSM)
	}
	uninitPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "f3-uninit-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "f3-uninit-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "f3-uninit-job", UID: "uid-uninit-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: podSpec,
	}
	rawUninitPod, _ := json.Marshal(uninitPod)
	respUninit := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-f3-uninit",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawUninitPod},
	})
	if respUninit.Allowed || respUninit.Result == nil || respUninit.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 when Hibernaut status.phase remains empty across poll window, got allowed=%v result=%+v", respUninit.Allowed, respUninit.Result)
	}
}

func TestCustomHMACSecretTransientErrorAndRestartPreservation(t *testing.T) {
	ctx := context.Background()

	t.Run("custom HIBERNAUT_MANIFEST_HMAC_SECRET_NAME survives transient 503 and retires previousKey without env resurrection", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME", "custom-hmac-secret")
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_SECRET_KEY", "active-hmac")
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY", "prev-hmac")
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "bootstrap-env-v1-00000000000000")
		t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "bootstrap-env-v0-00000000000000")
		t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "true")

		internalSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "hibernaut-system"},
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC:          []byte("internal-prestop-key"),
				internalauth.SecretKeyManifestHMAC:         []byte("wrong-internal-auth-manifest-key"),
				internalauth.SecretKeyPreviousManifestHMAC: []byte("wrong-internal-auth-prev-key"),
			},
		}
		customSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "custom-hmac-secret", Namespace: "hibernaut-system"},
			Data: map[string][]byte{
				"active-hmac": []byte("custom-primary-v2-key-1234567890"),
				"prev-hmac":   []byte("custom-prev-v1-key-1234567890123"),
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(internalSec, customSec)
		var failCustom503 atomic.Bool
		k8sClient.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga := action.(k8stesting.GetAction)
			if ga.GetName() == "custom-hmac-secret" && failCustom503.Load() {
				return true, nil, apierrors.NewServiceUnavailable("transient apiserver 503 reading custom secret")
			}
			return false, nil, nil
		})

		gcsClient, _ := newFakeControllerGCS(t, "f4-custom-bkt", "hibernaut")
		gcsClient.SetManifestHMACKeys([]byte("wrong-internal-auth-manifest-key"), nil, true)
		ctrl := &Controller{
			clientset:    k8sClient,
			gcsClient:    gcsClient,
			podNamespace: "hibernaut-system",
			log:          logr.Discard(),
		}

		// 1. Synchronous startup reload activates custom-hmac-secret at t=0s.
		ctrl.reloadAuthKeysFromSecret(ctx)
		if got := string(ctrl.currentGCSClient().ManifestHMACKey); got != "custom-primary-v2-key-1234567890" {
			t.Fatalf("expected custom primary HMAC key, got %q", got)
		}
		if gotPrev := string(ctrl.currentGCSClient().PreviousManifestHMACKey); gotPrev != "custom-prev-v1-key-1234567890123" {
			t.Fatalf("expected custom previous HMAC key, got %q", gotPrev)
		}

		// 2. Transient 503 on custom-hmac-secret MUST NOT clobber to hibernaut-internal-auth or env!
		failCustom503.Store(true)
		ctrl.reloadAuthKeysFromSecret(ctx)
		if got := string(ctrl.currentGCSClient().ManifestHMACKey); got != "custom-primary-v2-key-1234567890" {
			t.Fatalf("transient 503 clobbered active custom HMAC key to %q", got)
		}
		if gotPrev := string(ctrl.currentGCSClient().PreviousManifestHMACKey); gotPrev != "custom-prev-v1-key-1234567890123" {
			t.Fatalf("transient 503 clobbered custom previous HMAC key to %q", gotPrev)
		}

		// 3. Clearing prev-hmac on custom-hmac-secret retires old key without resurrecting env or internal-auth!
		failCustom503.Store(false)
		delete(customSec.Data, "prev-hmac")
		if _, err := k8sClient.CoreV1().Secrets("hibernaut-system").Update(ctx, customSec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		ctrl.reloadAuthKeysFromSecret(ctx)
		if gotPrev := ctrl.currentGCSClient().PreviousManifestHMACKey; len(gotPrev) != 0 {
			t.Fatalf("expected empty PreviousManifestHMACKey after retiring prev-hmac on custom Secret, got %q", string(gotPrev))
		}
		if resolvedPrev := resolvePreviousManifestHMACKey(ctx, k8sClient, "hibernaut-system"); len(resolvedPrev) != 0 {
			t.Fatalf("expected resolvePreviousManifestHMACKey to return empty slice after custom Secret retirement, got %q", string(resolvedPrev))
		}
	})

	t.Run("ensureSharedControllerSecrets preserves live-rotated hibernaut-internal-auth across restart and retires previousKey", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME", "")
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "boot-env-v1-0123456789abcdef0123")
		t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "boot-env-v0-00000000000000000000")
		t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "true")

		k8sClient := k8sfake.NewSimpleClientset()
		// Initial deploy seeds v1 from HIBERNAUT_MANIFEST_HMAC_KEY.
		_, _, _, bootKey, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
		if err != nil || string(bootKey) != "boot-env-v1-0123456789abcdef0123" {
			t.Fatalf("initial bootstrap failed: key=%q err=%v", string(bootKey), err)
		}

		// Operator live-rotates hibernaut-internal-auth in etcd to v2 (previous=v1) without changing Deployment env vars.
		sec, err := k8sClient.CoreV1().Secrets("hibernaut-system").Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		sec.Data[internalauth.SecretKeyManifestHMAC] = []byte("live-rotated-v2-fedcba9876543210")
		sec.Data[internalauth.SecretKeyPreviousManifestHMAC] = []byte("boot-env-v1-0123456789abcdef0123")
		if _, err := k8sClient.CoreV1().Secrets("hibernaut-system").Update(ctx, sec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}

		// Controller pod restarts while HIBERNAUT_MANIFEST_HMAC_KEY is still v1: MUST preserve v2 in etcd and return v2!
		_, _, _, restartKey, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
		if err != nil {
			t.Fatalf("restart ensureSharedControllerSecrets failed: %v", err)
		}
		if string(restartKey) != "live-rotated-v2-fedcba9876543210" {
			t.Fatalf("expected ensureSharedControllerSecrets on restart to return live-rotated v2, got %q", string(restartKey))
		}
		afterRestartSec, err := k8sClient.CoreV1().Secrets("hibernaut-system").Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := string(afterRestartSec.Data[internalauth.SecretKeyManifestHMAC]); got != "live-rotated-v2-fedcba9876543210" {
			t.Fatalf("restart overwrote live-rotated manifest-hmac-key in etcd to %q", got)
		}
		if gotPrev := string(resolvePreviousManifestHMACKey(ctx, k8sClient, "hibernaut-system")); gotPrev != "boot-env-v1-0123456789abcdef0123" {
			t.Fatalf("expected previous key v1 after restart, got %q", gotPrev)
		}

		// Operator retires previous-manifest-hmac-key from hibernaut-internal-auth -> neither reload nor restart resurrects env v0!
		delete(afterRestartSec.Data, internalauth.SecretKeyPreviousManifestHMAC)
		if _, err := k8sClient.CoreV1().Secrets("hibernaut-system").Update(ctx, afterRestartSec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if gotPrev := resolvePreviousManifestHMACKey(ctx, k8sClient, "hibernaut-system"); len(gotPrev) != 0 {
			t.Fatalf("expected resolvePreviousManifestHMACKey to return empty after retirement (not env v0), got %q", string(gotPrev))
		}
		_ = schema.GroupResource{}
	})
}
