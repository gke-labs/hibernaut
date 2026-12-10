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
	"strconv"
	"strings"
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
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestNodeSetNeverQueriedByController(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	foreignNodeSetGVR := schema.GroupVersionResource{Group: "foreign.example.io", Version: "v1", Resource: "nodesets"}
	slinkyV99BypassedGVR := schema.GroupVersionResource{Group: "slinky.slurm.net", Version: "v99", Resource: "nodesets"}

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		slinkyV99BypassedGVR:    "NodeSetList",
		foreignNodeSetGVR:       "NodeSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	bypassedForeignPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foreign-mpi-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "foreign.example.io/v1",
				Kind:               "NodeSet",
				Name:               "foreign-mpi",
				UID:                "uid-foreign-ns",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "mpi", Image: "ubuntu:24.04"}},
		},
	}
	bypassedSlinkyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bypassed-slurm-0",
			Namespace: "slurm",
			Labels:    map[string]string{labelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "slinky.slurm.net/v99",
				Kind:               "NodeSet",
				Name:               "bypassed-slurm",
				UID:                "uid-bypassed-slurm",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "slurmd", Image: "ubuntu:24.04"}},
		},
	}
	healthyJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "healthy-train-job",
			Namespace: "default",
			UID:       "uid-healthy-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
				}}},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(bypassedForeignPod, bypassedSlinkyPod, healthyJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)

	var nodeSetQueries atomic.Int32
	dynClient.PrependReactor("list", "nodesets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		nodeSetQueries.Add(1)
		gvr := action.GetResource()
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: gvr.Group, Resource: gvr.Resource}, "", errors.New("forbidden nodesets"))
	})

	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		stateBucketExplicit: true,
		storageURI:          "gs://wave1-bkt/hibernaut",
		log:                 logr.Discard(),
	}

	desired, complete, err := ctrl.collectDesiredMigrations(ctx)
	if err != nil || !complete {
		t.Fatalf("expected collectDesiredMigrations to succeed without stalling, got complete=%v err=%v", complete, err)
	}
	if _, ok := desired["default/healthy-train-job"]; !ok {
		t.Fatalf("expected healthy-train-job in desired migrations, got %+v", desired)
	}
	if nodeSetQueries.Load() != 0 {
		t.Fatalf("expected 0 dynamic list queries to nodesets, got %d", nodeSetQueries.Load())
	}

	ctrl.reconcileWorkloads(ctx)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "healthy-train-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected healthy-train-job Hibernaut CR to be created by reconcileWorkloads: %v", err)
	}
	if nodeSetQueries.Load() != 0 {
		t.Fatalf("expected 0 nodesets queries after full reconcileWorkloads, got %d", nodeSetQueries.Load())
	}
}

func TestOrphanSweepNeverDeletesPeerAllowedBuckets(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCS_BUCKET", "shared-state-bkt")
	t.Setenv("GCS_LOCAL_BUCKET", "local-usc1-bkt")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-region-bucket")

	srv, gcsState := newGatedMultiBucketGCSServer(t)
	gcsClient := gcsstore.NewClient("shared-state-bkt", "hibernaut")
	gcsClient.RequireSignedManifests = false
	gcsClient.BaseURL = srv.URL
	gcsClient.ChunkSize = 256 * 1024
	gcsClient.Concurrency = 4
	gcsClient.RetryMaxAttempts = 1

	curNow := time.Now().UTC().Truncate(time.Second)
	oldTS := curNow.Add(-3 * time.Hour)

	orphanEff := workload.FormatShardedSnapshotID("orphan-eff-0", oldTS)
	orphanLocal := workload.FormatShardedSnapshotID("orphan-local-0", oldTS)
	peerReferencedInEff := workload.FormatShardedSnapshotID("peer-ref-eff-0", oldTS)
	orphanPeer := workload.FormatShardedSnapshotID("orphan-peer-0", oldTS)

	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("shared-state-bkt"), "default", orphanEff, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("shared-state-bkt"), "default", peerReferencedInEff, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("local-usc1-bkt"), "default", orphanLocal, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("peer-region-bucket"), "default", orphanPeer, "trainer")

	// Seed a WorkloadState in peer-region-bucket referencing peerReferencedInEff in shared-state-bkt.
	if err := gcsClient.WithBucket("peer-region-bucket").SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/peer-migrating-job",
		Namespace:      "default",
		WorkloadKind:   "Job",
		WorkloadName:   "peer-migrating-job",
		ContainerName:  "trainer",
		LastSnapshotID: peerReferencedInEff,
		SnapshotBucket: "shared-state-bkt",
		Phase:          "Migrating",
		UpdatedAt:      curNow,
	}); err != nil {
		t.Fatalf("SaveWorkloadState in peer-region-bucket: %v", err)
	}

	ctrl := &Controller{
		clientset:           k8sfake.NewSimpleClientset(),
		gcsClient:           gcsClient,
		localBucket:         "local-usc1-bkt",
		stateBucketExplicit: true,
		storageURI:          "gs://shared-state-bkt/hibernaut",
		podNamespace:        "hibernaut-system",
		podName:             "hibernaut-controller-0",
		orphanSweepGraceSec: 600,
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	ctrl.sweepOrphanSnapshots(ctx, nil)

	if gcsState.hasSnapshot("shared-state-bkt", orphanEff) {
		t.Fatalf("expected unreferenced expired snapshot %s in effectiveBucket to be swept", orphanEff)
	}
	if gcsState.hasSnapshot("local-usc1-bkt", orphanLocal) {
		t.Fatalf("expected unreferenced expired snapshot %s in localBucket to be swept", orphanLocal)
	}
	if !gcsState.hasSnapshot("shared-state-bkt", peerReferencedInEff) {
		t.Fatalf("expected snapshot %s referenced by peer-region-bucket WorkloadState to remain protected", peerReferencedInEff)
	}
	if !gcsState.hasSnapshot("peer-region-bucket", orphanPeer) {
		t.Fatalf("unreferenced snapshot %s in peer GCS_ALLOWED_BUCKETS bucket peer-region-bucket was deleted", orphanPeer)
	}
}

func TestRecreatedFailedJobPreservesSnapshotAcrossOrphanSweep(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	baseNow := time.Unix(1792000000, 0).UTC()
	curNow := baseNow

	gcsClient, gcsSrv := newFakeControllerGCS(t, "failed-recreate-bkt", "hibernaut")
	snapFailed := workload.FormatShardedSnapshotID("failed-train-0", baseNow.Add(-2*time.Hour))
	snapFailedPrev := workload.FormatShardedSnapshotID("failed-train-0", baseNow.Add(-3*time.Hour))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapFailed, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapFailedPrev, "trainer")

	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:         "default/failed-train",
		Namespace:          "default",
		WorkloadKind:       "Job",
		WorkloadName:       "failed-train",
		ContainerName:      "trainer",
		LastSnapshotID:     snapFailed,
		PreviousSnapshotID: snapFailedPrev,
		SnapshotBucket:     "failed-recreate-bkt",
		Phase:              "Failed",
		UpdatedAt:          baseNow.Add(-10 * time.Minute),
	}); err != nil {
		t.Fatalf("SaveWorkloadState: %v", err)
	}

	// Stale Hibernaut CR from the old failed Job UID (never visited by reconcileHibernautsAndGC before recreation).
	staleFailedSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "failed-train",
				"namespace":  "default",
				"uid":        "uid-stale-failed-sm",
				"finalizers": []interface{}{gcFinalizer},
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "failed-train",
						"uid":        "uid-old-failed-job",
					},
				},
			},
			"spec": map[string]interface{}{
				"logicalKey":     "default/failed-train",
				"workloadKind":   "Job",
				"workloadName":   "failed-train",
				"fallbackPolicy": "Fail",
			},
			"status": map[string]interface{}{
				"phase":                  "Failed",
				"lastSnapshotID":         snapFailed,
				"previousSnapshotID":     snapFailedPrev,
				"snapshotBucket":         "failed-recreate-bkt",
				"previousSnapshotBucket": "failed-recreate-bkt",
				"containerName":          "trainer",
				"lastRestoreFailureTime": baseNow.Add(-10 * time.Minute).Format(time.RFC3339),
				"lastTransitionTime":     baseNow.Add(-10 * time.Minute).Format(time.RFC3339),
			},
		},
	}

	recreatedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "failed-train",
			Namespace: "default",
			UID:       "uid-new-recreated-job",
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(recreatedJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, staleFailedSM)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		localBucket:         "failed-recreate-bkt",
		stateBucketExplicit: true,
		storageURI:          "gs://failed-recreate-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		failedSnapshotTTL:   24 * time.Hour,
		orphanSweepGraceSec: 600,
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}
	ctrl.startAsyncDeleteWorkers(ctx, 2)

	recreatedPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "failed-train-0",
			Namespace: "default",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "failed-train",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "failed-train",
				UID:                "uid-new-recreated-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch/pytorch:2.5.1",
				Command: []string{"python", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	rawPod, err := json.Marshal(recreatedPod)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Recreating the Job triggers resetStaleHibernautForRecreatedWorkload (deleting WorkloadState and old SM).
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected recreated Job Pod admission to succeed, got %+v", resp)
	}

	// 2. Subsequent sweepOrphanSnapshots within failedSnapshotTTL MUST preserve both failed snapshots.
	curNow = baseNow.Add(1 * time.Hour)
	ctrl.sweepOrphanSnapshots(ctx, nil)
	if !gcsSrv.hasSnapshotIndex("failed-recreate-bkt", "hibernaut", "default", snapFailed, "trainer") ||
		!gcsSrv.hasSnapshotIndex("failed-recreate-bkt", "hibernaut", "default", snapFailedPrev, "trainer") {
		t.Fatalf("failed snapshots (%s, %s) were deleted by sweepOrphanSnapshots within failedSnapshotTTL after Job recreation", snapFailed, snapFailedPrev)
	}

	// 3. Once failedSnapshotTTL expires (+25h), sweepOrphanSnapshots reclaims both snapshots cleanly.
	curNow = baseNow.Add(25 * time.Hour)
	ctrl.sweepOrphanSnapshots(ctx, nil)
	ctrl.WaitAsyncDeletes()
	if gcsSrv.hasSnapshotIndex("failed-recreate-bkt", "hibernaut", "default", snapFailed, "trainer") ||
		gcsSrv.hasSnapshotIndex("failed-recreate-bkt", "hibernaut", "default", snapFailedPrev, "trainer") {
		t.Fatalf("expected failed snapshots to expire and be swept after 24h failedSnapshotTTL")
	}
}

func TestEnsureSharedControllerSecretsRetryOnConflict(t *testing.T) {
	ctx := context.Background()

	t.Run("retries 409 Conflict on hibernaut-internal-auth Update and preserves winning replica prestop-hmac-key", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "")
		// Pre-seed hibernaut-internal-auth without prestop-hmac-key (e.g. Helm-created Secret) so both replicas enter the Update branch.
		preExistingAuth := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:            internalauth.InternalAuthSecretName,
				Namespace:       "hibernaut-system",
				ResourceVersion: "1",
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{
				internalauth.SecretKeyManifestHMAC: []byte("initial-manifest-hmac-key"),
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(preExistingAuth)

		var injectedConflict atomic.Bool
		k8sClient.PrependReactor("update", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd, ok := action.(k8stesting.UpdateAction)
			if !ok {
				return false, nil, nil
			}
			sec, ok := upd.GetObject().(*corev1.Secret)
			if !ok || sec.Name != internalauth.InternalAuthSecretName {
				return false, nil, nil
			}
			if injectedConflict.CompareAndSwap(false, true) {
				// Simulate a winning concurrent controller replica writing "winner-prestop-hmac-key".
				winnerSec := &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:            internalauth.InternalAuthSecretName,
						Namespace:       "hibernaut-system",
						ResourceVersion: "2",
					},
					Type: corev1.SecretTypeOpaque,
					Data: map[string][]byte{
						internalauth.SecretKeyPrestopHMAC:  []byte("winner-prestop-hmac-key"),
						internalauth.SecretKeyManifestHMAC: []byte("initial-manifest-hmac-key"),
					},
				}
				if err := k8sClient.Tracker().Update(corev1.SchemeGroupVersion.WithResource("secrets"), winnerSec, "hibernaut-system"); err != nil {
					t.Errorf("failed to update fake tracker with winning secret: %v", err)
				}
				return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "", Resource: "secrets"}, internalauth.InternalAuthSecretName, errors.New("optimistic concurrency conflict"))
			}
			return false, nil, nil
		})

		_, caPEM, prestopKey, manifestKey, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
		if err != nil {
			t.Fatalf("expected ensureSharedControllerSecrets to succeed after retrying 409 Conflict, got: %v", err)
		}
		if !injectedConflict.Load() {
			t.Fatal("expected 409 Conflict reactor to trigger on first Secrets.Update")
		}
		if string(prestopKey) != "winner-prestop-hmac-key" {
			t.Fatalf("expected winning replica prestop-hmac-key %q to be preserved and returned, got %q", "winner-prestop-hmac-key", string(prestopKey))
		}
		if string(manifestKey) != "initial-manifest-hmac-key" {
			t.Fatalf("expected manifest-hmac-key %q to be preserved, got %q", "initial-manifest-hmac-key", string(manifestKey))
		}

		stored, err := k8sClient.CoreV1().Secrets("hibernaut-system").Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get stored %s: %v", internalauth.InternalAuthSecretName, err)
		}
		if string(stored.Data[internalauth.SecretKeyPrestopHMAC]) != "winner-prestop-hmac-key" {
			t.Fatalf("expected stored secret to retain winner-prestop-hmac-key, got %q", string(stored.Data[internalauth.SecretKeyPrestopHMAC]))
		}
		if len(caPEM) == 0 || string(stored.Data[internalauth.SecretKeyCACert]) != string(caPEM) {
			t.Fatal("expected stored secret to also persist updated ca.crt on retry")
		}
	})

	t.Run("returns error instead of unpersisted random key when Secrets.Update fails permanently", func(t *testing.T) {
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "")
		preExistingAuth := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.InternalAuthSecretName,
				Namespace: "hibernaut-system",
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{},
		}
		k8sClient := k8sfake.NewSimpleClientset(preExistingAuth)
		k8sClient.PrependReactor("update", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd, ok := action.(k8stesting.UpdateAction)
			if ok {
				if sec, isSec := upd.GetObject().(*corev1.Secret); isSec && sec.Name == internalauth.InternalAuthSecretName {
					return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "", Resource: "secrets"}, internalauth.InternalAuthSecretName, errors.New("rbac update denied"))
				}
			}
			return false, nil, nil
		})

		_, _, prestopKey, _, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
		if err == nil || !strings.Contains(err.Error(), internalauth.InternalAuthSecretName) || len(prestopKey) != 0 {
			t.Fatalf("expected non-nil error and nil prestopKey on failed Update, got prestopKey=%q err=%v", string(prestopKey), err)
		}
	})
}

func TestWorkloadIdentityAudienceAllowlistHardening(t *testing.T) {
	t.Setenv("GCP_WORKLOAD_IDENTITY_POOL", "https://custom-pool.internal.example/v1/pool")
	t.Setenv("GCP_WORKLOAD_IDENTITY_PROVIDER", "https://custom-prov.internal.example/v1/prov")

	allowed := []string{
		"my-proj.svc.id.goog",
		"my-proj-123.svc.id.goog",
		"my-proj.svc.id.goog/gke-oidc-provider",
		"example.com:my-proj.svc.id.goog",
		"identitynamespace:my-proj.svc.id.goog:https://container.googleapis.com/v1/projects/my-proj/locations/us-central1/clusters/c1",
		"identitynamespace:example.com:my-proj.svc.id.goog:https://container.googleapis.com/v1/projects/my-proj/locations/us-central1/clusters/c1",
		"//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/my-pool/providers/my-provider",
		"https://iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/my-pool/providers/my-provider",
		"https://custom-pool.internal.example/v1/pool",
		"https://custom-prov.internal.example/v1/prov",
	}
	for _, aud := range allowed {
		if !isAllowedWorkloadIdentityAudience(aud) {
			t.Errorf("expected legitimate WIF audience %q to be allowed", aud)
		}
	}

	rejected := []string{
		"",
		"https://evil.example.com/.svc.id.goog/x",
		"https://evil.example.com/my-proj.svc.id.goog",
		"http://my-proj.svc.id.goog",
		"https://my-proj.svc.id.goog/x",
		"//evil.example.com/.svc.id.goog/x",
		"//evil.example.com/my-proj.svc.id.goog",
		"evil.example.com/.svc.id.goog",
		".svc.id.goog",
		"my-proj.svc.id.goog/",
		"identitynamespace:https://evil.example.com/.svc.id.goog:https://container.googleapis.com/v1/x",
		"identitynamespace:evil.example.com:https://kubernetes.default.svc",
		"identitynamespace:my-proj.svc.id.goog:",
		"//iam.googleapis.com/",
		"https://iam.googleapis.com/",
		"http://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
		"https://kubernetes.default.svc",
		"https://kubernetes.default.svc.cluster.local",
		"my-proj.svc.id.goog extra",
	}
	for _, aud := range rejected {
		if isAllowedWorkloadIdentityAudience(aud) {
			t.Errorf("expected spoofed/non-WIF audience %q to be rejected", aud)
		}
	}
}

func readPrometheusCounterMetric(t *testing.T, metricName string) float64 {
	t.Helper()
	metrics.Default().EnableControllerMetrics()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metrics.Default().Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics returned status %d", rec.Code)
	}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, metricName+" ") {
			rawVal := strings.TrimSpace(strings.TrimPrefix(line, metricName+" "))
			fields := strings.Fields(rawVal)
			if len(fields) == 0 {
				t.Fatalf("malformed metric line %q", line)
			}
			val, err := strconv.ParseFloat(fields[0], 64)
			if err != nil {
				t.Fatalf("parse metric %s value %q: %v", metricName, fields[0], err)
			}
			return val
		}
	}
	t.Fatalf("metric %s not found in /metrics output:\n%s", metricName, rec.Body.String())
	return 0
}

func TestOrphanSweepPeerBucketFailureAbortsAllDeletions(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCS_BUCKET", "shared-state-bkt")
	t.Setenv("GCS_LOCAL_BUCKET", "local-usc1-bkt")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-region-bucket")

	baseSrv, gcsState := newGatedMultiBucketGCSServer(t)
	var failPeerBucket atomic.Bool
	var deleteCalls atomic.Int32
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete || strings.HasPrefix(r.URL.Path, "/batch") {
			deleteCalls.Add(1)
		}
		if failPeerBucket.Load() && (strings.Contains(r.URL.Path, "/b/peer-region-bucket/") || strings.Contains(r.URL.RawQuery, "peer-region-bucket")) {
			http.Error(w, "simulated peer allowed bucket failure", http.StatusInternalServerError)
			return
		}
		baseSrv.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(proxySrv.Close)

	gcsClient := gcsstore.NewClient("shared-state-bkt", "hibernaut")
	gcsClient.BaseURL = proxySrv.URL
	gcsClient.ChunkSize = 256 * 1024
	gcsClient.Concurrency = 4
	gcsClient.RetryMaxAttempts = 1

	curNow := time.Now().UTC().Truncate(time.Second)
	oldTS := curNow.Add(-3 * time.Hour)

	orphanEff := workload.FormatShardedSnapshotID("peer-err-eff-0", oldTS)
	orphanLocal := workload.FormatShardedSnapshotID("peer-err-local-0", oldTS)
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("shared-state-bkt"), "default", orphanEff, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("local-usc1-bkt"), "default", orphanLocal, "trainer")

	k8sClient := k8sfake.NewSimpleClientset()
	ctrl := &Controller{
		clientset:           k8sClient,
		gcsClient:           gcsClient,
		localBucket:         "local-usc1-bkt",
		stateBucketExplicit: true,
		storageURI:          "gs://shared-state-bkt/hibernaut",
		podNamespace:        "hibernaut-system",
		podName:             "hibernaut-controller-0",
		orphanSweepGraceSec: 600,
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	deleteCalls.Store(0)
	failPeerBucket.Store(true)
	beforeErrors := readPrometheusCounterMetric(t, "hibernaut_orphan_sweep_errors_total")

	ctrl.sweepOrphanSnapshots(ctx, nil)

	afterErrors := readPrometheusCounterMetric(t, "hibernaut_orphan_sweep_errors_total")
	if afterErrors != beforeErrors+1 {
		t.Fatalf("expected hibernaut_orphan_sweep_errors_total to increment by 1 (before=%v after=%v)", beforeErrors, afterErrors)
	}
	if deleteCalls.Load() != 0 {
		t.Fatalf("expected zero DeleteSnapshot calls when peer bucket ReferencedWorkloadSnapshots fails, got %d", deleteCalls.Load())
	}
	if !gcsState.hasSnapshot("shared-state-bkt", orphanEff) {
		t.Fatalf("fail-closed violation: snapshot %s in effectiveBucket was deleted despite peer bucket failure", orphanEff)
	}
	if !gcsState.hasSnapshot("local-usc1-bkt", orphanLocal) {
		t.Fatalf("fail-closed violation: snapshot %s in localBucket was deleted despite peer bucket failure", orphanLocal)
	}
}
