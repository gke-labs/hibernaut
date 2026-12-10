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
	"errors"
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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestProbeOptionalCRDSkipsForbiddenAndS3ComputeClasses(t *testing.T) {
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

func TestReplicaIndexLabelKueuePrefixSuspendedFailExpiryPartialPromoteAndS3GC(t *testing.T) {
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
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:latest",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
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

// TestControllerStorageErrorEventsNameS3Backend verifies that WorkloadState hydration
// failure Events name the configured object store (S3) instead of always saying GCS.
func TestControllerStorageErrorEventsNameS3Backend(t *testing.T) {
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

func TestCandidateBucketsAndResolveSnapshotCreatedAtConfinement(t *testing.T) {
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
