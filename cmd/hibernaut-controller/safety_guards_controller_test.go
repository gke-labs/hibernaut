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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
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
	batchv1listers "k8s.io/client-go/listers/batch/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type capturedLogEntry struct {
	msg string
	kvs []any
}

type capturingLogSink struct {
	mu      *sync.Mutex
	entries *[]capturedLogEntry
	prefix  []any
}

func newCapturingLogger() (logr.Logger, *sync.Mutex, *[]capturedLogEntry) {
	mu := &sync.Mutex{}
	entries := &[]capturedLogEntry{}
	return logr.New(&capturingLogSink{mu: mu, entries: entries}), mu, entries
}

func (s *capturingLogSink) Init(logr.RuntimeInfo) {}
func (s *capturingLogSink) Enabled(int) bool      { return true }
func (s *capturingLogSink) Info(_ int, msg string, keysAndValues ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	combined := append([]any(nil), s.prefix...)
	combined = append(combined, keysAndValues...)
	*s.entries = append(*s.entries, capturedLogEntry{msg: msg, kvs: combined})
}
func (s *capturingLogSink) Error(err error, msg string, keysAndValues ...any) {
	s.Info(0, msg, append([]any{"error", err}, keysAndValues...)...)
}
func (s *capturingLogSink) WithValues(keysAndValues ...any) logr.LogSink {
	return &capturingLogSink{
		mu:      s.mu,
		entries: s.entries,
		prefix:  append(append([]any(nil), s.prefix...), keysAndValues...),
	}
}
func (s *capturingLogSink) WithName(string) logr.LogSink { return s }

func decodePatchedPodAffinity(t *testing.T, patch []byte) *corev1.Affinity {
	t.Helper()
	var ops []patchOp
	if err := json.Unmarshal(patch, &ops); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	for _, op := range ops {
		if op.Path == "/spec/affinity" {
			raw, err := json.Marshal(op.Value)
			if err != nil {
				t.Fatalf("marshal affinity: %v", err)
			}
			var aff corev1.Affinity
			if err := json.Unmarshal(raw, &aff); err != nil {
				t.Fatalf("unmarshal affinity: %v", err)
			}
			return &aff
		}
	}
	return nil
}

func decodePatchedInitContainerNames(t *testing.T, patch []byte) []string {
	t.Helper()
	var ops []patchOp
	if err := json.Unmarshal(patch, &ops); err != nil {
		t.Fatalf("unmarshal patch: %v", err)
	}
	var names []string
	for _, op := range ops {
		if op.Path == "/spec/initContainers" {
			raw, _ := json.Marshal(op.Value)
			var ics []corev1.Container
			if err := json.Unmarshal(raw, &ics); err == nil {
				for _, ic := range ics {
					names = append(names, ic.Name)
				}
			}
		}
	}
	return names
}

func makeGPUJobAndPod(ns, name string, podAnns map[string]string) (*batchv1.Job, *corev1.Pod) {
	uid := types.UID("uid-" + name)
	spec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:      "trainer",
			Image:     "pytorch:2.5",
			Command:   []string{"python3", "train.py"},
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
		}},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       uid,
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       spec,
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name + "-0",
			Namespace:   ns,
			Labels:      map[string]string{labelEnabled: "true", workload.LabelBatchJobName: name},
			Annotations: podAnns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               name,
				UID:                uid,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: spec,
	}
	return job, pod
}

func TestOwnedAndAllowedBucketConsolidationAndFirstLaunchStrip(t *testing.T) {
	t.Setenv("GCS_BUCKET", "shared-state-bkt")
	t.Setenv("GCS_LOCAL_BUCKET", "local-usc1-bkt")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-euw4-bkt, local-usc1-bkt, peer-usw1-bkt")
	t.Setenv("S3_BUCKET", "")
	t.Setenv("S3_ALLOWED_BUCKETS", "")

	ctrl := &Controller{
		localBucket: "local-usc1-bkt",
		storageURI:  "gs://shared-state-bkt/hibernaut",
		log:         logr.Discard(),
	}

	owned := ctrl.ownedBucketList()
	if !slices.Equal(owned, []string{"shared-state-bkt", "local-usc1-bkt"}) {
		t.Fatalf("ownedBucketList() = %v, want [shared-state-bkt local-usc1-bkt]", owned)
	}
	peers := ctrl.peerAllowedBucketList()
	if !slices.Equal(peers, []string{"peer-euw4-bkt", "peer-usw1-bkt"}) {
		t.Fatalf("peerAllowedBucketList() = %v, want [peer-euw4-bkt peer-usw1-bkt]", peers)
	}
	allowed := ctrl.allowedBuckets()
	for b := range ctrl.ownedBuckets() {
		if !allowed[b] {
			t.Fatalf("owned <= allowed invariant violated for owned bucket %q", b)
		}
	}
	if !ctrl.isOwnedBucket("shared-state-bkt") || !ctrl.isOwnedBucket("local-usc1-bkt") {
		t.Fatal("expected shared-state-bkt and local-usc1-bkt to be owned")
	}
	if ctrl.isOwnedBucket("peer-euw4-bkt") {
		t.Fatal("peer bucket in GCS_ALLOWED_BUCKETS must never be owned")
	}
	if !ctrl.isAllowedBucket("peer-euw4-bkt") || ctrl.isAllowedBucket("untrusted-bkt") {
		t.Fatal("isAllowedBucket mismatch for peer/untrusted buckets")
	}

	// Verify first-launch Pod strips user-supplied snapshot-bucket and emits Warning Event,
	// while Pass-2 reinvocation does not emit a duplicate warning.
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	job, pod := makeGPUJobAndPod("default", "bucket-strip-job", map[string]string{
		annSnapshotBucket: "peer-euw4-bkt",
	})
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl.clientset = k8sClient
	ctrl.webhookClientset = k8sClient
	ctrl.dynClient = dynClient
	ctrl.webhookDynClient = dynClient
	ctrl.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")

	rawPod, _ := json.Marshal(pod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-first-launch-strip",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected allowed first-launch Pod, got %+v", resp.Result)
	}
	patchedAnns := extractPatchedPodAnnotations(t, resp.Patch)
	if patchedAnns[annSnapshotBucket] != "" {
		t.Fatalf("expected user-supplied snapshot-bucket stripped on first launch, got %q", patchedAnns[annSnapshotBucket])
	}
	if len(resp.Warnings) == 0 || !strings.Contains(strings.Join(resp.Warnings, " "), annSnapshotBucket) {
		t.Fatalf("expected admission warning for stripped snapshot-bucket, got %+v", resp.Warnings)
	}
	evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	foundEv := false
	for _, ev := range evs.Items {
		if ev.Reason == workload.EventReasonSnapshotBucketNotWritable && ev.Type == corev1.EventTypeWarning {
			foundEv = true
			break
		}
	}
	if !foundEv {
		t.Fatalf("expected Warning Event %s, got %+v", workload.EventReasonSnapshotBucketNotWritable, evs.Items)
	}

	// Pass-2 reinvocation with controller-stamped Pass-1 annotations (including valid HMAC marker)
	// must not trigger a spurious snapshot-bucket warning even if a restore bucket is present.
	pass2Pod := pod.DeepCopy()
	pass2Pod.Annotations = make(map[string]string, len(patchedAnns)+1)
	for k, v := range patchedAnns {
		pass2Pod.Annotations[k] = v
	}
	pass2Pod.Annotations[annSnapshotBucket] = "local-usc1-bkt"
	rawPass2, _ := json.Marshal(pass2Pod)
	respPass2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-pass2-reinvoke",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPass2},
	})
	if !respPass2.Allowed {
		t.Fatalf("expected Pass-2 reinvocation allowed, got %+v", respPass2.Result)
	}
	for _, w := range respPass2.Warnings {
		if strings.Contains(w, annSnapshotBucket) {
			t.Fatalf("Pass-2 reinvocation emitted spurious snapshot-bucket warning: %q", w)
		}
	}
}

func TestWebhookFallbackConfigNameAndPatchTarget(t *testing.T) {
	if webhookConfigName != "z-hibernaut-webhook" {
		t.Fatalf("webhookConfigName = %q, want %q", webhookConfigName, "z-hibernaut-webhook")
	}
	ctx := context.Background()
	k8sClient := k8sfake.NewSimpleClientset(&admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "z-hibernaut-webhook"},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: "mutate.hibernaut.gke.io",
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				CABundle: []byte("old-ca"),
			},
		}},
	})
	ctrl := &Controller{
		clientset: k8sClient,
		log:       logr.Discard(),
	}
	if err := ctrl.patchWebhookCABundle(ctx, []byte("new-ca-bundle")); err != nil {
		t.Fatalf("patchWebhookCABundle failed: %v", err)
	}
	updated, err := k8sClient.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(ctx, "z-hibernaut-webhook", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get z-hibernaut-webhook: %v", err)
	}
	if string(updated.Webhooks[0].ClientConfig.CABundle) != "new-ca-bundle" {
		t.Fatalf("CABundle = %q, want new-ca-bundle", string(updated.Webhooks[0].ClientConfig.CABundle))
	}
}

func TestHostGPURestoreFaultHardAvoidTTLAndAntiAffinityRelaxation(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	job, pod := makeGPUJobAndPod("default", "gpu-fault-job", nil)
	snapID := workload.FormatShardedSnapshotID("gpu-fault-job-0", curNow.Add(-2*time.Minute))

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "gpu-fault-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "gpu-fault-job", "uid": string(job.UID),
					"controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "gpu-fault-job",
			},
			"status": map[string]interface{}{
				"phase":               "Migrating",
				"lastSnapshotID":      snapID,
				"snapshotBucket":      "fault-bkt",
				"antiAffinityRelaxed": true,
				"hostFaultRestoreNodes": []interface{}{
					map[string]interface{}{
						"node":      "node-bad-gpu",
						"reason":    workload.FailureReasonHostGPURestoreFault,
						"expiresAt": curNow.Add(15 * time.Minute).Format(time.RFC3339),
					},
				},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:             k8sClient,
		webhookClientset:      k8sClient,
		dynClient:             dynClient,
		webhookDynClient:      dynClient,
		localBucket:           "fault-bkt",
		storageURI:            "gs://fault-bkt/hibernaut",
		prestopHMACKey:        []byte("0123456789abcdef0123456789abcdef"),
		hostFaultNodeAvoidTTL: 15 * time.Minute,
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}

	rawPod, _ := json.Marshal(pod)
	// 1. Unexpired hostFaultRestoreNodes entry MUST be hard-avoided even when antiAffinityRelaxed=true.
	respActive := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-host-fault-active",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !respActive.Allowed {
		t.Fatalf("expected allowed restore pod, got %+v", respActive.Result)
	}
	aff := decodePatchedPodAffinity(t, respActive.Patch)
	if aff == nil || aff.NodeAffinity == nil || aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("expected RequiredDuringSchedulingIgnoredDuringExecution nodeAffinity for host-GPU fault, got %+v", aff)
	}
	foundBadNode := false
	for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn && slices.Contains(expr.Values, "node-bad-gpu") {
				foundBadNode = true
			}
		}
	}
	if !foundBadNode {
		t.Fatalf("expected node-bad-gpu in RequiredDuringSchedulingIgnoredDuringExecution, got %+v", aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
	}

	// 2. Pending anti-affinity relaxation MUST NOT relax active hostFaultRestoreNodes hard affinity.
	pendingPod := pod.DeepCopy()
	pendingPod.Name = "gpu-fault-job-pending"
	pendingPod.CreationTimestamp = metav1.NewTime(curNow.Add(-5 * time.Minute))
	pendingPod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionFalse,
			Reason:             corev1.PodReasonUnschedulable,
			LastTransitionTime: metav1.NewTime(curNow.Add(-5 * time.Minute)),
		}},
	}
	pendingPod.Annotations = map[string]string{
		annRestoreFrom:              snapID,
		"hibernaut.gke.io/injected": "true",
	}
	pendingPod.Spec.Affinity = aff
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, pendingPod, metav1.CreateOptions{})
	dm := desiredMigration{Namespace: "default", Name: "gpu-fault-job", WorkloadKind: workload.KindJob, WorkloadName: "gpu-fault-job"}
	ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
	if _, gErr := k8sClient.CoreV1().Pods("default").Get(ctx, pendingPod.Name, metav1.GetOptions{}); gErr != nil {
		t.Fatalf("checkPendingAntiAffinityRelaxation must not delete Pending pod whose only hard hostname anti-affinity is an active hostFaultRestoreNode: %v", gErr)
	}
	_ = k8sClient.CoreV1().Pods("default").Delete(ctx, pendingPod.Name, metav1.DeleteOptions{})

	// 3. After TTL expires, node-bad-gpu is no longer hard-avoided.
	curNow = curNow.Add(16 * time.Minute)
	respExpired := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-host-fault-expired",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	affExp := decodePatchedPodAffinity(t, respExpired.Patch)
	if affExp != nil && affExp.NodeAffinity != nil && affExp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		for _, term := range affExp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == "kubernetes.io/hostname" && slices.Contains(expr.Values, "node-bad-gpu") {
					t.Fatalf("expired hostFaultRestoreNode node-bad-gpu must not remain hard-avoided: %+v", expr)
				}
			}
		}
	}

	// 4. Hard-avoid derives SOLELY from status.hostFaultRestoreNodes (never widened by failedRestoreNodes).
	baseNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	rawActive := []interface{}{
		map[string]interface{}{
			"node":      "node-xid79",
			"reason":    workload.FailureReasonHostGPURestoreFault,
			"expiresAt": baseNow.Add(10 * time.Minute).Format(time.RFC3339),
		},
	}
	got := ctrl.resolveActiveHostFaultAvoidNodes(rawActive, baseNow)
	if !slices.Equal(got, []string{"node-xid79"}) {
		t.Fatalf("resolveActiveHostFaultAvoidNodes(active within TTL) = %v, want [node-xid79]", got)
	}
	gotAfterTTL := ctrl.resolveActiveHostFaultAvoidNodes(rawActive, baseNow.Add(15*time.Minute))
	if len(gotAfterTTL) != 0 {
		t.Fatalf("resolveActiveHostFaultAvoidNodes(after TTL) = %v, want empty", gotAfterTTL)
	}

	// Verify failedRestoreNodes + failureReason alone without status.hostFaultRestoreNodes does NOT hard-avoid.
	smFailedOnly := sm.DeepCopy()
	_ = unstructured.SetNestedField(smFailedOnly.Object, []interface{}{"node-soft-only"}, "status", "failedRestoreNodes")
	_ = unstructured.SetNestedField(smFailedOnly.Object, workload.FailureReasonHostGPURestoreFault, "status", "failureReason")
	_ = unstructured.SetNestedField(smFailedOnly.Object, []interface{}{}, "status", "hostFaultRestoreNodes")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smFailedOnly, metav1.UpdateOptions{})
	respSoftOnly := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-host-fault-soft-only",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if affSoft := decodePatchedPodAffinity(t, respSoftOnly.Patch); affSoft != nil &&
		affSoft.NodeAffinity != nil &&
		affSoft.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		for _, term := range affSoft.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == "kubernetes.io/hostname" && slices.Contains(expr.Values, "node-soft-only") {
					t.Fatalf("failedRestoreNodes must not be widened into hard requiredAvoidNodes: %+v", expr)
				}
			}
		}
	}
}

func TestControllerColdRestartInheritsActiveHostFaultAvoidNodesAndExpires(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 15, 11, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	job, pod := makeGPUJobAndPod("default", "cold-restart-fault-job", nil)
	snapID := workload.FormatShardedSnapshotID("cold-restart-fault-job-0", curNow.Add(-2*time.Minute))

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "cold-restart-fault-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "cold-restart-fault-job", "uid": string(job.UID),
					"controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]interface{}{
				"workloadKind":   workload.KindJob,
				"workloadName":   "cold-restart-fault-job",
				"fallbackPolicy": workload.FallbackColdRestart,
			},
			"status": map[string]interface{}{
				"phase":                    "Running (ColdRestart)",
				"lastSnapshotID":           snapID,
				"exhaustedSnapshotID":      snapID,
				"snapshotBucket":           "fault-bkt",
				"antiAffinityRelaxed":      true,
				"incompatibleRestoreNodes": []interface{}{"node-old-driver"},
				"incompatibleAccelerators": []interface{}{"nvidia-l4"},
				"hostFaultRestoreNodes": []interface{}{
					map[string]interface{}{
						"node":      "node-dead-gpu",
						"reason":    workload.FailureReasonRepeatSameNodeRestoreFailure,
						"expiresAt": curNow.Add(15 * time.Minute).Format(time.RFC3339),
					},
				},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:             k8sClient,
		webhookClientset:      k8sClient,
		dynClient:             dynClient,
		webhookDynClient:      dynClient,
		localBucket:           "fault-bkt",
		storageURI:            "gs://fault-bkt/hibernaut",
		prestopHMACKey:        []byte("0123456789abcdef0123456789abcdef"),
		hostFaultNodeAvoidTTL: 15 * time.Minute,
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}

	rawPod, _ := json.Marshal(pod)
	// 1. ColdRestart Pod (restoreTarget == "") MUST inherit unexpired hostFaultRestoreNodes as hard
	// requiredAvoidNodes even when antiAffinityRelaxed == true, without inheriting warm-restore-only
	// incompatibleRestoreNodes or incompatibleAccelerators.
	respCold := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-cold-host-fault-active",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !respCold.Allowed {
		t.Fatalf("expected allowed ColdRestart pod, got %+v", respCold.Result)
	}
	mutatedCold := applyAdmissionPodPatchForTest(t, pod, respCold.Patch)
	if mutatedCold.Annotations[annRestoreFrom] != "" {
		t.Fatalf("expected ColdRestart pod to omit %s, got %q", annRestoreFrom, mutatedCold.Annotations[annRestoreFrom])
	}
	aff := mutatedCold.Spec.Affinity
	if aff == nil || aff.NodeAffinity == nil || aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("expected RequiredDuringSchedulingIgnoredDuringExecution nodeAffinity on ColdRestart pod, got %+v", aff)
	}
	foundDeadNode := false
	for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn {
				if slices.Contains(expr.Values, "node-dead-gpu") {
					foundDeadNode = true
				}
				if slices.Contains(expr.Values, "node-old-driver") {
					t.Fatalf("ColdRestart pod must not inherit warm-restore-only incompatibleRestoreNodes: %+v", expr)
				}
			}
			if expr.Key == "cloud.google.com/gke-accelerator" && expr.Operator == corev1.NodeSelectorOpNotIn {
				t.Fatalf("ColdRestart pod must not inherit warm-restore-only incompatibleAccelerators: %+v", expr)
			}
		}
	}
	if !foundDeadNode {
		t.Fatalf("expected node-dead-gpu hard-avoided on ColdRestart pod, got %+v", aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
	}

	// 2. While hostFaultRestoreNodes is unexpired, checkPendingAntiAffinityRelaxation MUST NOT delete
	// a Pending ColdRestart Pod carrying that hard hostname anti-affinity.
	pendingCold := mutatedCold.DeepCopy()
	pendingCold.Name = "cold-restart-fault-job-pending"
	pendingCold.UID = "uid-cold-pending-1"
	pendingCold.CreationTimestamp = metav1.NewTime(curNow.Add(-5 * time.Minute))
	pendingCold.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type:               corev1.PodScheduled,
			Status:             corev1.ConditionFalse,
			Reason:             corev1.PodReasonUnschedulable,
			LastTransitionTime: metav1.NewTime(curNow.Add(-5 * time.Minute)),
		}},
	}
	_, err := k8sClient.CoreV1().Pods("default").Create(ctx, pendingCold, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dm := desiredMigration{Namespace: "default", Name: "cold-restart-fault-job", WorkloadKind: workload.KindJob, WorkloadName: "cold-restart-fault-job"}
	ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
	if _, gErr := k8sClient.CoreV1().Pods("default").Get(ctx, pendingCold.Name, metav1.GetOptions{}); gErr != nil {
		t.Fatalf("checkPendingAntiAffinityRelaxation must not delete Pending ColdRestart pod before hostFaultRestoreNodes TTL expires: %v", gErr)
	}

	// 3. After TTL expires, checkPendingAntiAffinityRelaxation DOES recreate the stuck Pending ColdRestart
	// pod even when failedRestoreNodes is empty and antiAffinityRelaxed was false.
	smResetRelax := sm.DeepCopy()
	_ = unstructured.SetNestedField(smResetRelax.Object, false, "status", "antiAffinityRelaxed")
	smResetRelax, err = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smResetRelax, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	curNow = curNow.Add(16 * time.Minute)
	ctrl.checkPendingAntiAffinityRelaxation(ctx, smResetRelax, dm)
	if _, gErr := k8sClient.CoreV1().Pods("default").Get(ctx, pendingCold.Name, metav1.GetOptions{}); gErr == nil {
		t.Fatalf("expected checkPendingAntiAffinityRelaxation to delete stuck Pending ColdRestart pod after hostFaultRestoreNodes TTL expired")
	}

	// 4. After TTL expires, a newly admitted ColdRestart Pod no longer hard-avoids node-dead-gpu.
	respExpired := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-cold-host-fault-expired",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !respExpired.Allowed {
		t.Fatalf("expected allowed ColdRestart pod after TTL expiry, got %+v", respExpired.Result)
	}
	if affExp := decodePatchedPodAffinity(t, respExpired.Patch); affExp != nil &&
		affExp.NodeAffinity != nil &&
		affExp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		for _, term := range affExp.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == "kubernetes.io/hostname" && slices.Contains(expr.Values, "node-dead-gpu") {
					t.Fatalf("expired hostFaultRestoreNode node-dead-gpu must not remain hard-avoided on ColdRestart pod: %+v", expr)
				}
			}
		}
	}
}

func TestMultiKueueStockoutHoldStreakDecayWindowScaling(t *testing.T) {
	for _, tc := range []struct {
		name         string
		evictAfter   time.Duration
		prevHold     time.Duration
		wantDecayWin time.Duration
	}{
		{name: "floor_45m_for_10m_evict", evictAfter: 10 * time.Minute, prevHold: 45 * time.Second, wantDecayWin: 45 * time.Minute},
		{name: "exact_45m_for_15m_evict", evictAfter: 15 * time.Minute, prevHold: 45 * time.Second, wantDecayWin: 45 * time.Minute},
		{name: "3x_evict_dominates_at_20m", evictAfter: 20 * time.Minute, prevHold: 45 * time.Second, wantDecayWin: 60 * time.Minute},
		{name: "2x_prev_hold_dominates_at_30m", evictAfter: 10 * time.Minute, prevHold: 30 * time.Minute, wantDecayWin: 60 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := computeStockoutHoldDecayWindow(tc.evictAfter, tc.prevHold); got != tc.wantDecayWin {
				t.Fatalf("computeStockoutHoldDecayWindow(%s, %s) = %s, want %s", tc.evictAfter, tc.prevHold, got, tc.wantDecayWin)
			}
		})
	}

	base := 45 * time.Second
	maxHold := 15 * time.Minute
	releasedAt := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	anns := map[string]string{
		annStockoutHoldStreak:       "2",
		annStockoutPrevHoldDuration: "45s",
		annStockoutLastReleasedAt:   releasedAt.Format(time.RFC3339),
	}

	// 10m evictAfter -> 45m decay window: at +44m streak continues to 3 (45s * 2^2 = 180s), at +46m decays to 1.
	durIn, streakIn := computeStockoutHoldBackoffWithEvictAfter(base, maxHold, 2.0, 10*time.Minute, anns, releasedAt.Add(44*time.Minute))
	if streakIn != 3 || durIn != 3*time.Minute {
		t.Fatalf("at +44m (10m evictAfter): got dur=%s streak=%d, want 3m streak=3", durIn, streakIn)
	}
	durOut, streakOut := computeStockoutHoldBackoffWithEvictAfter(base, maxHold, 2.0, 10*time.Minute, anns, releasedAt.Add(46*time.Minute))
	if streakOut != 1 || durOut != base {
		t.Fatalf("at +46m (10m evictAfter): got dur=%s streak=%d, want %s streak=1", durOut, streakOut, base)
	}

	// 20m evictAfter -> 60m decay window: at +59m streak continues to 3, at +61m decays to 1.
	durIn20, streakIn20 := computeStockoutHoldBackoffWithEvictAfter(base, maxHold, 2.0, 20*time.Minute, anns, releasedAt.Add(59*time.Minute))
	if streakIn20 != 3 || durIn20 != 3*time.Minute {
		t.Fatalf("at +59m (20m evictAfter): got dur=%s streak=%d, want 3m streak=3", durIn20, streakIn20)
	}
	durOut20, streakOut20 := computeStockoutHoldBackoffWithEvictAfter(base, maxHold, 2.0, 20*time.Minute, anns, releasedAt.Add(61*time.Minute))
	if streakOut20 != 1 || durOut20 != base {
		t.Fatalf("at +61m (20m evictAfter): got dur=%s streak=%d, want %s streak=1", durOut20, streakOut20, base)
	}

	// End-to-end applyLocalQueueStockoutHold honors dm's 20m stockout-evict-after annotation.
	ctx := context.Background()
	curNow := releasedAt.Add(55 * time.Minute)
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)
	lq := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata": map[string]interface{}{
				"name":      "gpu-lq",
				"namespace": "default",
				"annotations": map[string]interface{}{
					annStockoutHoldStreak:       "2",
					annStockoutPrevHoldDuration: "45s",
					annStockoutLastReleasedAt:   releasedAt.Format(time.RFC3339),
				},
			},
			"spec": map[string]interface{}{
				"clusterQueue": "gpu-cq",
				"stopPolicy":   "None",
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lq)
	ctrl := &Controller{
		clientset:                         k8sfake.NewSimpleClientset(),
		dynClient:                         dynClient,
		multiKueueStockoutHoldEnabled:     true,
		multiKueueStockoutHoldDuration:    45 * time.Second,
		multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
		multiKueueStockoutBackoffFactor:   2.0,
		nowFn:                             func() time.Time { return curNow },
		log:                               logr.Discard(),
	}
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "mk-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "mk-job",
		CrossCluster: true,
		Annotations:  map[string]string{workload.AnnotationStockoutEvict: "20m"},
	}
	wl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "wl-mk-job", "namespace": "default"},
			"spec":     map[string]interface{}{"queueName": "gpu-lq"},
		},
	}
	if revert := ctrl.applyLocalQueueStockoutHold(ctx, dm, wl); revert == nil {
		t.Fatal("expected applyLocalQueueStockoutHold to succeed")
	}
	updatedLQ, err := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "gpu-lq", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get updated LocalQueue: %v", err)
	}
	if gotStreak := updatedLQ.GetAnnotations()[annStockoutHoldStreak]; gotStreak != "3" {
		t.Fatalf("expected persisted streak=3 at +55m under 20m evictAfter, got %q", gotStreak)
	}
	if gotPrev := updatedLQ.GetAnnotations()[annStockoutPrevHoldDuration]; gotPrev != "3m0s" {
		t.Fatalf("expected persisted prevHold=3m0s, got %q", gotPrev)
	}
}

func TestAgentActionForbiddenMetricsStructuredLogAndRedaction(t *testing.T) {
	// 1. Direct secret redaction coverage across JWT, Bearer, OAuth, and key=value secrets.
	// Assemble synthetic credential tokens at runtime so secret scanners never match literal fixtures.
	dummyJWTHeader := strings.Join([]string{"ey", "JhbGciOiJSUzI1NiJ9"}, "")
	dummyJWTPayload := strings.Join([]string{"ey", "JzdWIiOiJhZ2VudCJ9"}, "")
	dummyJWT := strings.Join([]string{dummyJWTHeader, dummyJWTPayload, "sig1234567890"}, ".")
	dummyOAuth := strings.Join([]string{"ya29", "a0AfB_byC1234567890"}, ".")
	rawSecretMsg := fmt.Sprintf("auth failed Bearer %s token=my-top-secret-tok %s secret=s3cr3tVal password=hunter2", dummyJWT, dummyOAuth)
	redacted := redactSecretsForLog(rawSecretMsg)
	for _, leaked := range []string{dummyJWTHeader, "my-top-secret-tok", dummyOAuth, "s3cr3tVal", "hunter2"} {
		if strings.Contains(redacted, leaked) {
			t.Fatalf("redactSecretsForLog leaked secret %q in output %q", leaked, redacted)
		}
	}

	// 2. End-to-end handleAgentAction HTTP 403 paths emit structured log + bounded Prometheus counter.
	ctx := context.Background()
	k8sClient := k8sfake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "victim-pod",
			Namespace: "default",
			UID:       "uid-victim",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: corev1.PodSpec{NodeName: "node-other"},
	})
	dummyAuthJWTHeader := strings.Join([]string{"ey", "JhbGciOiJIUzI1NiJ9"}, "")
	dummyAuthJWTPayload := strings.Join([]string{"ey", "J0b2tlbiI6InNlY3JldCJ9"}, "")
	dummyAuthJWT := strings.Join([]string{dummyAuthJWTHeader, dummyAuthJWTPayload, "deadbeef1234567890"}, ".")
	var allowAuth sync.Map
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		tr := ca.GetObject().(*authenticationv1.TokenReview).DeepCopy()
		if _, ok := allowAuth.Load(tr.Spec.Token); ok {
			tr.Status.Authenticated = true
			tr.Status.User = authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra: map[string]authenticationv1.ExtraValue{
					"authentication.kubernetes.io/node-name": {"node-caller"},
				},
			}
		} else {
			tr.Status.Authenticated = false
			tr.Status.Error = fmt.Sprintf("invalid Bearer %s token=raw-auth-secret", dummyAuthJWT)
		}
		return true, tr, nil
	})

	logger, logMu, logEntries := newCapturingLogger()
	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		nowFn:               func() time.Time { return time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC) },
		log:                 logger,
	}

	postAction := func(tok string, payload internalauth.AgentActionRequest) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/internal/agent-action", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, req)
		return rec
	}

	// (a) Unauthenticated request with attacker-chosen unknown action -> 403, bounded action="unknown", secret redacted.
	recAuth := postAction("bad-jwt-token", internalauth.AgentActionRequest{
		Action:   "attacker-high-cardinality-action-12345",
		NodeName: "node-caller",
	})
	if recAuth.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on auth failure, got %d body=%s", recAuth.Code, recAuth.Body.String())
	}

	// (b) Authenticated caller attempting disownPod on pod owned by another node -> 403 node_scope.
	allowAuth.Store("valid-agent-tok", true)
	recScope := postAction("valid-agent-tok", internalauth.AgentActionRequest{
		Action:         internalauth.ActionDisownPod,
		NodeName:       "node-caller",
		PodNamespace:   "default",
		PodName:        "victim-pod",
		ExpectedPodUID: "uid-victim",
	})
	if recScope.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-node disownPod, got %d body=%s", recScope.Code, recScope.Body.String())
	}
	if gotHdr := recScope.Header().Get(agentActionDenyHeader); gotHdr != agentActionDenyNodeScope {
		t.Fatalf("expected %s=%q on cross-node disownPod, got %q", agentActionDenyHeader, agentActionDenyNodeScope, gotHdr)
	}

	// (c) Authenticated caller attempting mintWIToken with disallowed audience embedding secret -> 403 invalid_request + redacted.
	recAud := postAction("valid-agent-tok", internalauth.AgentActionRequest{
		Action:   internalauth.ActionMintWIToken,
		NodeName: "node-caller",
		Audience: "https://evil.example.com/?token=leaked-aud-secret",
	})
	if recAud.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on disallowed WI audience, got %d body=%s", recAud.Code, recAud.Body.String())
	}

	// (d) Unauthenticated request with oversized (>253 chars) free-form fields containing control chars
	// and embedded secrets must truncate to <= 253 chars, strip control chars, and redact secrets.
	oversizedNode := "node-\r\ninjected-" + strings.Repeat("a", 300) + "-token=unauth-field-secret"
	recOversized := postAction("bad-jwt-token", internalauth.AgentActionRequest{
		Action:        internalauth.ActionDisownPod,
		NodeName:      oversizedNode,
		PodNamespace:  "ns-\nforged",
		PodName:       "pod-" + strings.Repeat("b", 300),
		HibernautName: "hib-" + strings.Repeat("c", 300),
	})
	if recOversized.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on oversized unauthenticated request, got %d", recOversized.Code)
	}

	// (e) Leader-forwarded 403 on standby logs the leader's typed reason without incrementing Prometheus counter on standby.
	beforeFwdFenced := parsePrometheusMetricValue(
		metrics.Default().RenderText(),
		fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyFenced),
	)
	ctrl.recordAndLogAgentActionForbidden(
		workload.ActionAcquireRestoreSlot,
		classifyAgentActionForbiddenReason(false, nil, agentActionDenyFenced),
		"node-caller", "node-caller", "default", "victim-pod", "mig-1",
		"forbidden: leader denied slot",
		true,
	)

	_ = ctx
	rendered := metrics.Default().RenderText()
	for _, wantLine := range []string{
		`hibernaut_agent_action_forbidden_total{action="unknown",reason="auth_failed"}`,
		fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason="node_scope"}`, internalauth.ActionDisownPod),
		fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason="invalid_request"}`, internalauth.ActionMintWIToken),
	} {
		if !strings.Contains(rendered, wantLine) {
			t.Fatalf("expected Prometheus metric %q in output:\n%s", wantLine, rendered)
		}
	}
	afterFwdFenced := parsePrometheusMetricValue(
		rendered,
		fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyFenced),
	)
	if afterFwdFenced != beforeFwdFenced {
		t.Fatalf("standby must not double-count leader-forwarded 403s: before=%d after=%d", beforeFwdFenced, afterFwdFenced)
	}
	if strings.Contains(rendered, `reason="leader_forwarded"`) {
		t.Fatalf("standby must never emit legacy reason=\"leader_forwarded\":\n%s", rendered)
	}
	if strings.Contains(rendered, "attacker-high-cardinality-action-12345") {
		t.Fatalf("unbounded attacker action leaked into Prometheus metrics:\n%s", rendered)
	}

	logMu.Lock()
	entries := append([]capturedLogEntry(nil), (*logEntries)...)
	logMu.Unlock()
	if len(entries) < 5 {
		t.Fatalf("expected >= 5 structured 403 log entries, got %d", len(entries))
	}
	joinedLogs := fmt.Sprintf("%+v", entries)
	for _, secret := range []string{"raw-auth-secret", dummyAuthJWTHeader, "leaked-aud-secret", "unauth-field-secret"} {
		if strings.Contains(joinedLogs, secret) {
			t.Fatalf("secret %q leaked into structured 403 logs: %s", secret, joinedLogs)
		}
	}
	for _, entry := range entries {
		for i := 0; i+1 < len(entry.kvs); i += 2 {
			key, _ := entry.kvs[i].(string)
			val, ok := entry.kvs[i+1].(string)
			if !ok {
				continue
			}
			switch key {
			case "requestedNode", "namespace", "pod", "hibernaut":
				if len(val) > maxUntrustedAgentActionLogFieldLen {
					t.Fatalf("logged field %s exceeded max length %d: len=%d", key, maxUntrustedAgentActionLogFieldLen, len(val))
				}
				if strings.ContainsAny(val, "\r\n\t") {
					t.Fatalf("logged field %s retained control characters: %q", key, val)
				}
			}
		}
	}
}

func TestWorkloadKeyCollisionAdmissionLayer1AndReconcileLayer2(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	makeKeyPod := func(name, uid, key, replica string, phase corev1.PodPhase) *corev1.Pod {
		anns := map[string]string{workload.AnnotationWorkloadKey: key}
		if replica != "" {
			anns[workload.AnnotationReplicaIndex] = replica
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "ml",
				UID:         types.UID(uid),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: anns,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Command:   []string{"python3", "train.py"},
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
	}

	pod0 := makeKeyPod("run-pod-0", "uid-pod-0", "shared-run", "", corev1.PodRunning)
	target, ok := workload.ResolvePodTarget(pod0)
	if !ok {
		t.Fatal("ResolvePodTarget failed for pod0")
	}
	pod0.Labels[workload.LabelMigration] = target.HibernautName
	pod0.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName

	podIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		podByMigrationIndex: podMigrationIndexFunc,
	})
	if err := podIndexer.Add(pod0); err != nil {
		t.Fatal(err)
	}

	k8sClient := k8sfake.NewSimpleClientset(pod0)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:         k8sClient,
		webhookClientset:  k8sClient,
		dynClient:         dynClient,
		webhookDynClient:  dynClient,
		podIndexer:        podIndexer,
		podInformerSynced: func() bool { return true },
		prestopHMACKey:    []byte("0123456789abcdef0123456789abcdef"),
		nowFn:             func() time.Time { return curNow },
		log:               logr.Discard(),
	}
	ctrl.informersSynced.Store(true)

	// Layer 1: incoming newcomer targeting same migrationName is bypassed with WorkloadKeyCollision.
	pod1 := makeKeyPod("run-pod-1", "uid-pod-1", "shared-run", "", corev1.PodPending)
	rawPod1, _ := json.Marshal(pod1)
	respCol := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-col-1",
		Namespace: "ml",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod1},
	})
	if !respCol.Allowed || !strings.Contains(string(respCol.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected newcomer colliding pod to be fail-open bypassed, got allowed=%v patch=%s", respCol.Allowed, string(respCol.Patch))
	}
	evs, _ := k8sClient.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawColEv := false
	for _, ev := range evs.Items {
		if ev.Reason == workload.EventReasonWorkloadKeyCollision && ev.Type == corev1.EventTypeWarning {
			sawColEv = true
			break
		}
	}
	if !sawColEv {
		t.Fatalf("expected Warning Event %s on Layer 1 collision, events=%+v", workload.EventReasonWorkloadKeyCollision, evs.Items)
	}

	// Negative Layer 1 checks: terminal, terminating, disowned, bypassed, and distinct replica-index Pods do NOT collide.
	for _, tc := range []struct {
		name  string
		mutFn func(*corev1.Pod)
	}{
		{name: "succeeded", mutFn: func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }},
		{name: "failed", mutFn: func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }},
		{name: "terminating", mutFn: func(p *corev1.Pod) { ts := metav1.NewTime(curNow); p.DeletionTimestamp = &ts }},
		{name: "disowned", mutFn: func(p *corev1.Pod) { p.Annotations[workload.AnnotationDisownedOnPreemption] = "true" }},
		{name: "bypassed", mutFn: func(p *corev1.Pod) { p.Annotations[workload.AnnotationBypassed] = "true" }},
	} {
		t.Run("non_colliding_"+tc.name, func(t *testing.T) {
			p := pod0.DeepCopy()
			tc.mutFn(p)
			if err := podIndexer.Update(p); err != nil {
				t.Fatal(err)
			}
			colliding, _, _ := ctrl.detectWorkloadKeyCollisionAtAdmission(ctx, "ml", target.HibernautName, pod1)
			if colliding {
				t.Fatalf("existing %s Pod must not trigger WorkloadKeyCollision", tc.name)
			}
		})
	}
	// Distinct replica-index on existing vs incoming must not collide.
	pRep0 := pod0.DeepCopy()
	pRep0.Annotations[workload.AnnotationReplicaIndex] = "0"
	_ = podIndexer.Update(pRep0)
	_, _ = k8sClient.CoreV1().Pods("ml").Update(ctx, pRep0, metav1.UpdateOptions{})
	pRep1 := pod1.DeepCopy()
	pRep1.Annotations[workload.AnnotationReplicaIndex] = "1"
	if colliding, _, _ := ctrl.detectWorkloadKeyCollisionAtAdmission(ctx, "ml", target.HibernautName, pRep1); colliding {
		t.Fatal("distinct replica-index Pods must not trigger WorkloadKeyCollision")
	}

	// Restore pod0 in clientset and indexer for Layer 2 tests.
	_, _ = k8sClient.CoreV1().Pods("ml").Update(ctx, pod0, metav1.UpdateOptions{})

	// Layer 2: reconcileWorkloadKeyCollision sets status.collision=true + status.collisionPods on multi-Pod collision
	// (including when one Pod lacks replica-index and another sets replica-index on the same migrationName)
	// and clears both once resolved back to a single active Pod.
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "run-pod-0"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}
	_, err := dynClient.Resource(hibernautGVR).Namespace("ml").Create(ctx, sm, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod0Active := pod0.DeepCopy()
	pod1Active := makeKeyPod("run-pod-1", "uid-pod-1", "shared-run", "1", corev1.PodRunning)
	pod1Active.Labels[workload.LabelMigration] = target.HibernautName
	pod1Active.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName
	_ = podIndexer.Update(pod0Active)
	_ = podIndexer.Add(pod1Active)

	dm := desiredMigration{Namespace: "ml", Name: target.HibernautName, WorkloadKind: workload.KindPod, WorkloadName: "run-pod-0"}
	updatedSM := ctrl.reconcileWorkloadKeyCollision(ctx, sm, dm)
	colFlag, _, _ := unstructured.NestedBool(updatedSM.Object, "status", "collision")
	colPods, _, _ := unstructured.NestedStringSlice(updatedSM.Object, "status", "collisionPods")
	if !colFlag || !slices.Equal(colPods, []string{"run-pod-0", "run-pod-1"}) {
		t.Fatalf("Layer 2 collision status = (collision=%v pods=%v), want (true [run-pod-0 run-pod-1])", colFlag, colPods)
	}

	// Distinct non-empty replica-index values on both active Pods clear the collision.
	pod0Indexed := pod0Active.DeepCopy()
	pod0Indexed.Annotations[workload.AnnotationReplicaIndex] = "0"
	_ = podIndexer.Update(pod0Indexed)
	distinctSM := ctrl.reconcileWorkloadKeyCollision(ctx, updatedSM, dm)
	if cf, _, _ := unstructured.NestedBool(distinctSM.Object, "status", "collision"); cf {
		t.Fatal("expected distinct non-empty replica-index Pods to clear Layer 2 collision")
	}
	_ = podIndexer.Update(pod0Active)
	updatedSM = ctrl.reconcileWorkloadKeyCollision(ctx, distinctSM, dm)

	// Resolve collision: pod1 completes -> status.collision clears to false and collisionPods=[].
	pod1Done := pod1Active.DeepCopy()
	pod1Done.Status.Phase = corev1.PodSucceeded
	_ = podIndexer.Update(pod1Done)
	clearedSM := ctrl.reconcileWorkloadKeyCollision(ctx, updatedSM, dm)
	colFlagAfter, _, _ := unstructured.NestedBool(clearedSM.Object, "status", "collision")
	colPodsAfter, _, _ := unstructured.NestedStringSlice(clearedSM.Object, "status", "collisionPods")
	if colFlagAfter || len(colPodsAfter) != 0 {
		t.Fatalf("expected cleared collision status after resolution, got collision=%v pods=%v", colFlagAfter, colPodsAfter)
	}
}

func TestMultiWorkerLWSAndNNodesAdmissionBypass(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "lws-sts",
			Namespace:   "default",
			UID:         "uid-lws-sts",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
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
	job, baseJobPod := makeGPUJobAndPod("default", "nnodes-job", nil)
	k8sClient := k8sfake.NewSimpleClientset(sts, job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		prestopHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
		log:              logr.Discard(),
	}

	makeSTSPod := func(name string, extraLabels map[string]string, env []corev1.EnvVar) *corev1.Pod {
		lbls := map[string]string{labelEnabled: "true"}
		for k, v := range extraLabels {
			lbls[k] = v
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				Labels:      lbls,
				Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "lws-sts", UID: sts.UID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Env:       env,
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			},
		}
	}

	// 1. LWS label size=2 on StatefulSet-owned Pod -> MultiNodeUnsupported bypass.
	pLWSLabel := makeSTSPod("lws-sts-0", map[string]string{workload.LabelLWSSize: "2"}, nil)
	raw1, _ := json.Marshal(pLWSLabel)
	resp1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw1}})
	if !resp1.Allowed || !strings.Contains(string(resp1.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected LWS size=2 StatefulSet pod bypassed, got allowed=%v patch=%s", resp1.Allowed, string(resp1.Patch))
	}

	// 2. LWS_GROUP_SIZE=4 env on StatefulSet-owned Pod -> MultiNodeUnsupported bypass.
	pLWSEnv := makeSTSPod("lws-sts-1", nil, []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "4"}})
	raw2, _ := json.Marshal(pLWSEnv)
	resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw2}})
	if !resp2.Allowed || !strings.Contains(string(resp2.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected LWS_GROUP_SIZE=4 pod bypassed, got allowed=%v patch=%s", resp2.Allowed, string(resp2.Patch))
	}

	// 3. Single-worker LWS (size=1, LWS_GROUP_SIZE=1) -> admitted normally.
	pLWSOne := makeSTSPod("lws-sts-single", map[string]string{workload.LabelLWSSize: "1"}, []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "1"}})
	raw3, _ := json.Marshal(pLWSOne)
	resp3 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw3}})
	if !resp3.Allowed || strings.Contains(string(resp3.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected single-worker LWS size=1 pod admitted, got allowed=%v patch=%s", resp3.Allowed, string(resp3.Patch))
	}

	// 4. --nnodes=2, --nnodes 4, and shell-wrapped --nnodes=2 -> MultiNodeUnsupported bypass.
	for _, tc := range []struct {
		name string
		cmd  []string
		args []string
	}{
		{name: "equals_form", cmd: []string{"torchrun"}, args: []string{"--nnodes=2", "train.py"}},
		{name: "split_form", cmd: []string{"torchrun"}, args: []string{"--nnodes", "4", "train.py"}},
		{name: "shell_inline", cmd: []string{"sh", "-c", "torchrun --nnodes=2 --nproc_per_node=8 train.py"}},
	} {
		t.Run("nnodes_"+tc.name, func(t *testing.T) {
			p := baseJobPod.DeepCopy()
			p.Spec.Containers[0].Command = tc.cmd
			p.Spec.Containers[0].Args = tc.args
			raw, _ := json.Marshal(p)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("%s: expected MultiNodeUnsupported bypass, got allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
		})
	}

	// 5. Negative: --nnodes=1 is single-node and MUST be admitted normally.
	pSingle := baseJobPod.DeepCopy()
	pSingle.Spec.Containers[0].Command = []string{"torchrun"}
	pSingle.Spec.Containers[0].Args = []string{"--nnodes=1", "train.py"}
	job.Spec.Template.Spec = pSingle.Spec
	_, _ = k8sClient.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{})
	rawSingle, _ := json.Marshal(pSingle)
	respSingle := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawSingle}})
	if !respSingle.Allowed || strings.Contains(string(respSingle.Patch), workload.AnnotationBypassed) {
		t.Fatalf("expected --nnodes=1 pod admitted cleanly, got allowed=%v patch=%s", respSingle.Allowed, string(respSingle.Patch))
	}

	evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawMulti := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonMultiNodeUnsupported {
			sawMulti = true
			break
		}
	}
	if !sawMulti {
		t.Fatalf("expected Warning Event %s, events=%+v", events.ReasonMultiNodeUnsupported, evs.Items)
	}
}

func TestRDMAUnsupportedAndNonRDMACoexistence(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// 1. RDMA Pods are fail-open bypassed with RDMAUnsupported Warning Event.
	for _, tc := range []struct {
		name  string
		mutFn func(*corev1.Pod)
	}{
		{
			name: "rdma_hca_limit",
			mutFn: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["rdma/hca"] = resource.MustParse("1")
			},
		},
		{
			name: "gke_rdma_network_resource",
			mutFn: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["networking.gke.io.networks/rdma-0"] = resource.MustParse("1")
			},
		},
		{
			name: "dev_infiniband_mount",
			mutFn: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "ib", MountPath: "/dev/infiniband"}}
			},
		},
		{
			name: "gke_rdma_interfaces_annotation",
			mutFn: func(p *corev1.Pod) {
				p.Annotations = map[string]string{"networking.gke.io/interfaces": `[{"interfaceName":"eth1","network":"rdma-0"}]`}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, pod := makeGPUJobAndPod("default", "rdma-"+strings.ReplaceAll(tc.name, "_", "-"), nil)
			tc.mutFn(pod)
			k8sClient := k8sfake.NewSimpleClientset(job)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
			ctrl := &Controller{
				clientset:        k8sClient,
				webhookClientset: k8sClient,
				dynClient:        dynClient,
				webhookDynClient: dynClient,
				prestopHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
				log:              logr.Discard(),
			}
			raw, _ := json.Marshal(pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("%s: expected RDMAUnsupported bypass, got allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
			evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
			sawEv := false
			for _, ev := range evs.Items {
				if ev.Reason == workload.EventReasonRDMAUnsupported {
					sawEv = true
					break
				}
			}
			if !sawEv {
				t.Fatalf("%s: expected Warning Event %s, events=%+v", tc.name, workload.EventReasonRDMAUnsupported, evs.Items)
			}
		})
	}

	// 2. CRITICAL negative: non-RDMA 1-GPU Pod on RDMA-capable node (a3-ultragpu-8g / H200) MUST NOT be bypassed
	// and MUST warm-restore normally!
	job, nonRDMAPod := makeGPUJobAndPod("default", "non-rdma-a3u-job", nil)
	nonRDMAPod.Spec.NodeSelector = map[string]string{
		"cloud.google.com/gke-accelerator": "nvidia-h200-141gb",
		"node.kubernetes.io/instance-type": "a3-ultragpu-8g",
	}
	job.Spec.Template.Spec = nonRDMAPod.Spec
	snapID := workload.FormatShardedSnapshotID("non-rdma-a3u-job-0", curNow.Add(-1*time.Minute))
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "non-rdma-a3u-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "non-rdma-a3u-job", "uid": string(job.UID),
					"controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "non-rdma-a3u-job"},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapID,
				"snapshotBucket": "a3u-bkt",
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		localBucket:      "a3u-bkt",
		storageURI:       "gs://a3u-bkt/hibernaut",
		prestopHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}
	raw, _ := json.Marshal(nonRDMAPod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
	if !resp.Allowed || strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
		t.Fatalf("non-RDMA 1-GPU Pod on a3-ultragpu-8g must NOT be bypassed: allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
	}
	anns := extractPatchedPodAnnotations(t, resp.Patch)
	if anns[annRestoreFrom] != snapID {
		t.Fatalf("expected non-RDMA 1-GPU Pod on a3-ultragpu-8g to warm-restore snapshot %q, got %q", snapID, anns[annRestoreFrom])
	}
}

func TestRayUnsupportedIncludingK8sJobModeSubmitter(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// 1. Direct ray.io/node-type label + RayCluster ownerReference bypass.
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "ray_label_worker",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "ray-worker-0",
					Namespace:   "default",
					Labels:      map[string]string{labelEnabled: "true", workload.LabelRayNodeType: "worker"},
					Annotations: map[string]string{workload.AnnotationWorkloadKey: "ray-worker"},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "ray-worker",
					Image:     "rayproject/ray:2.40",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}}},
			},
		},
		{
			name: "raycluster_owner",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "ray-head-0",
					Namespace:   "default",
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{workload.AnnotationWorkloadKey: "ray-head"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: "my-ray", UID: "uid-rc", Controller: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "ray-head",
					Image:     "rayproject/ray:2.40",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k8sClient := k8sfake.NewSimpleClientset()
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
			ctrl := &Controller{
				clientset:        k8sClient,
				webhookClientset: k8sClient,
				dynClient:        dynClient,
				webhookDynClient: dynClient,
				log:              logr.Discard(),
			}
			raw, _ := json.Marshal(tc.pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("%s: expected RayUnsupported bypass, got allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
			if len(resp.Warnings) == 0 || !strings.Contains(resp.Warnings[0], "batch/v1 Job") {
				t.Fatalf("%s: expected RayUnsupported guidance pointing to standalone batch/v1 Job, got %+v", tc.name, resp.Warnings)
			}
			evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
			sawEv := false
			for _, ev := range evs.Items {
				if ev.Reason == workload.EventReasonRayUnsupported && strings.Contains(ev.Message, "batch/v1 Job") {
					sawEv = true
					break
				}
			}
			if !sawEv {
				t.Fatalf("%s: expected Warning Event %s pointing to batch/v1 Job, events=%+v", tc.name, workload.EventReasonRayUnsupported, evs.Items)
			}
		})
	}

	// 2. K8sJobMode submitter batch/v1 Job whose OwnerReference points to a RayJob (via apiserver AND informer cache).
	submitterJob, submitterPod := makeGPUJobAndPod("default", "rayjob-submitter-abc", nil)
	submitterJob.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "my-rayjob", UID: "uid-rayjob-1", Controller: ptr.To(true),
	}}
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("k8s_job_mode_submitter_cached=%v", cached), func(t *testing.T) {
			k8sClient := k8sfake.NewSimpleClientset(submitterJob)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
			ctrl := &Controller{
				clientset:        k8sClient,
				webhookClientset: k8sClient,
				dynClient:        dynClient,
				webhookDynClient: dynClient,
				log:              logr.Discard(),
			}
			if cached {
				jobIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
				if err := jobIdx.Add(submitterJob); err != nil {
					t.Fatal(err)
				}
				ctrl.jobLister = batchv1listers.NewJobLister(jobIdx)
				ctrl.jobInformerSynced = func() bool { return true }
				ctrl.informersSynced.Store(true)
			}
			raw, _ := json.Marshal(submitterPod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("expected RayJob K8sJobMode submitter bypassed, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
			}
			// Reconciler collectDesiredMigrations must also skip the RayJob-owned batch/v1 Job.
			desired, _, _ := ctrl.collectDesiredMigrations(ctx)
			if len(desired) != 0 {
				t.Fatalf("expected collectDesiredMigrations to skip RayJob-owned batch/v1 Job, got %+v", desired)
			}
		})
	}

	// 3. Negative: standalone batch/v1 Job running single-node Ray MUST be admitted normally.
	singleRayJob, singleRayPod := makeGPUJobAndPod("default", "standalone-single-ray", nil)
	singleRayPod.Spec.Containers[0].Command = []string{"sh", "-c", "ray start --head && python3 train.py"}
	singleRayJob.Spec.Template.Spec = singleRayPod.Spec
	k8sClient := k8sfake.NewSimpleClientset(singleRayJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		prestopHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
		log:              logr.Discard(),
	}
	rawSingle, _ := json.Marshal(singleRayPod)
	respSingle := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawSingle}})
	if !respSingle.Allowed || strings.Contains(string(respSingle.Patch), workload.AnnotationBypassed) {
		t.Fatalf("standalone batch/v1 Job running single-node Ray must be admitted cleanly, got allowed=%v patch=%s", respSingle.Allowed, string(respSingle.Patch))
	}
}

func TestCPUOnlyAndTPUAdmissionPredicate(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	cpuSel := map[string]string{"hibernaut-enabled": "true"}

	makeCPUJobAndPod := func(name string, nodeSel map[string]string, resLimits corev1.ResourceList) (*batchv1.Job, *corev1.Pod) {
		uid := types.UID("uid-" + name)
		spec := corev1.PodSpec{
			NodeSelector: nodeSel,
			Containers: []corev1.Container{{
				Name:      "worker",
				Image:     "python:3.12",
				Command:   []string{"python3", "run.py"},
				Resources: corev1.ResourceRequirements{Limits: resLimits},
			}},
		}
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: uid, Labels: map[string]string{labelEnabled: "true"}},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Template:    corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}}, Spec: spec},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-0",
				Namespace: "default",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: name},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: name, UID: uid,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: spec,
		}
		return job, pod
	}

	makeNodeIndexer := func(nodes ...*corev1.Node) cache.Indexer {
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		for _, n := range nodes {
			if err := idx.Add(n); err != nil {
				t.Fatal(err)
			}
		}
		return idx
	}

	readyCPUNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-node-nfd",
			Labels: map[string]string{
				"hibernaut-enabled":      "true",
				"nvidia.com/gpu.present": "false",
			},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}

	// 1. TPU Pod is ALWAYS bypassed with TPUUnsupported even when CPU selector + Ready CPU node exist.
	t.Run("tpu_always_bypassed", func(t *testing.T) {
		job, pod := makeCPUJobAndPod("tpu-job", nil, corev1.ResourceList{"google.com/tpu": resource.MustParse("4")})
		k8sClient := k8sfake.NewSimpleClientset(job)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:            k8sClient,
			webhookClientset:     k8sClient,
			dynClient:            dynClient,
			webhookDynClient:     dynClient,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(readyCPUNode)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected TPU Pod bypassed, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		sawEv := false
		for _, ev := range evs.Items {
			if ev.Reason == workload.EventReasonTPUUnsupported {
				sawEv = true
				break
			}
		}
		if !sawEv {
			t.Fatalf("expected Warning Event %s, events=%+v", workload.EventReasonTPUUnsupported, evs.Items)
		}
	})

	// 2. 0-GPU Pod bypassed when HIBERNAUT_CPU_AGENT_NODE_SELECTOR is unset.
	t.Run("cpu_bypassed_when_selector_unset", func(t *testing.T) {
		job, pod := makeCPUJobAndPod("cpu-unset-job", nil, nil)
		k8sClient := k8sfake.NewSimpleClientset(job)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:        k8sClient,
			webhookClientset: k8sClient,
			dynClient:        dynClient,
			webhookDynClient: dynClient,
			log:              logr.Discard(),
		}
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected CPUOnlyUnsupported bypass when selector unset, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		evs, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		sawEv := false
		for _, ev := range evs.Items {
			if ev.Reason == workload.EventReasonCPUOnlyUnsupported {
				sawEv = true
				break
			}
		}
		if !sawEv {
			t.Fatalf("expected Warning Event %s, events=%+v", workload.EventReasonCPUOnlyUnsupported, evs.Items)
		}
	})

	// 3. No ComputeClass: NEVER issues a live apiserver Nodes().List; empty cache bypasses even when clientset has a Ready CPU node.
	t.Run("cpu_no_cc_cache_only_never_lists_apiserver", func(t *testing.T) {
		job, pod := makeCPUJobAndPod("cpu-empty-cache-job", nil, nil)
		k8sClient := k8sfake.NewSimpleClientset(job, readyCPUNode)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:            k8sClient,
			webhookClientset:     k8sClient,
			dynClient:            dynClient,
			webhookDynClient:     dynClient,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer()),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected bypass when node informer cache is empty, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		for _, act := range k8sClient.Actions() {
			if act.GetVerb() == "list" && act.GetResource().Resource == "nodes" {
				t.Fatalf("webhook must NEVER issue live apiserver Nodes().List, got action %+v", act)
			}
		}
	})

	// 4. No ComputeClass: matching GPU or TPU node in cache does NOT satisfy non-GPU/non-TPU predicate.
	t.Run("cpu_no_cc_rejects_gpu_and_tpu_nodes", func(t *testing.T) {
		gpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "gpu-node-labeled",
				Labels: map[string]string{"hibernaut-enabled": "true", "nvidia.com/gpu.present": "true"},
			},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		tpuNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "tpu-node-labeled",
				Labels: map[string]string{"hibernaut-enabled": "true", "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice"},
			},
			Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		job, pod := makeCPUJobAndPod("cpu-only-gpu-cached", nil, nil)
		k8sClient := k8sfake.NewSimpleClientset(job)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:            k8sClient,
			webhookClientset:     k8sClient,
			dynClient:            dynClient,
			webhookDynClient:     dynClient,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(gpuNode, tpuNode)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected bypass when only GPU/TPU nodes match selector, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
	})

	// 5. No ComputeClass: >= 1 Ready non-GPU/non-TPU node in cache -> ADMITTED with hibernaut-control-init +
	// effectiveCPUSelector + accelerator/gpu.present NotIn ["true"]/tpu DoesNotExist affinity.
	t.Run("cpu_no_cc_admits_and_injects_cpu_affinity", func(t *testing.T) {
		job, pod := makeCPUJobAndPod("cpu-admitted-job", nil, nil)
		k8sClient := k8sfake.NewSimpleClientset(job)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:            k8sClient,
			webhookClientset:     k8sClient,
			dynClient:            dynClient,
			webhookDynClient:     dynClient,
			agentNodeSelector:    map[string]string{"pool": "gpu-only"},
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(readyCPUNode)),
			nodeInformerSynced:   func() bool { return true },
			prestopHMACKey:       []byte("0123456789abcdef0123456789abcdef"),
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected CPU Pod admitted, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		ics := decodePatchedInitContainerNames(t, resp.Patch)
		if !slices.Contains(ics, "hibernaut-control-init") || slices.Contains(ics, "hibernaut-cuinterpose-init") {
			t.Fatalf("expected hibernaut-control-init (without cuinterpose), got initContainers=%v", ics)
		}
		aff := decodePatchedPodAffinity(t, resp.Patch)
		if aff == nil || aff.NodeAffinity == nil || aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
			t.Fatalf("expected required nodeAffinity on non-ComputeClass CPU Pod, got %+v", aff)
		}
		exprs := aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions
		wantExpr := func(key string, op corev1.NodeSelectorOperator, vals []string) bool {
			for _, e := range exprs {
				if e.Key == key && e.Operator == op && slices.Equal(e.Values, vals) {
					return true
				}
			}
			return false
		}
		if !wantExpr("hibernaut-enabled", corev1.NodeSelectorOpIn, []string{"true"}) ||
			!wantExpr("cloud.google.com/gke-accelerator", corev1.NodeSelectorOpDoesNotExist, nil) ||
			!wantExpr("nvidia.com/gpu.present", corev1.NodeSelectorOpNotIn, []string{"true"}) ||
			!wantExpr("cloud.google.com/gke-tpu-accelerator", corev1.NodeSelectorOpDoesNotExist, nil) {
			t.Fatalf("missing expected CPU affinity expressions, got %+v", exprs)
		}
	})

	// 6. ComputeClass path: valid strictly CPU-only ComputeClass with nodePoolAutoCreation.enabled=true and 0 nodes in cache
	// -> ADMITTED with NO extra nodeAffinity (NAP 0->1 safe!).
	t.Run("cpu_valid_computeclass_nap_0_to_1", func(t *testing.T) {
		validCC := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "cloud.google.com/v1",
				"kind":       "ComputeClass",
				"metadata":   map[string]interface{}{"name": "hibernaut-cpu-spot"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
					"nodePoolConfig": map[string]interface{}{
						"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"},
					},
					"priorities": []interface{}{
						map[string]interface{}{"machineFamily": "n2d", "spot": true},
					},
				},
			},
		}
		job, pod := makeCPUJobAndPod("cpu-cc-valid-job", map[string]string{"cloud.google.com/compute-class": "hibernaut-cpu-spot"}, nil)
		k8sClient := k8sfake.NewSimpleClientset(job)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, validCC)
		ctrl := &Controller{
			clientset:            k8sClient,
			webhookClientset:     k8sClient,
			dynClient:            dynClient,
			webhookDynClient:     dynClient,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer()),
			nodeInformerSynced:   func() bool { return true },
			prestopHMACKey:       []byte("0123456789abcdef0123456789abcdef"),
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected valid CPU ComputeClass Pod admitted on 0->1 path, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		if aff := decodePatchedPodAffinity(t, resp.Patch); aff != nil {
			t.Fatalf("verified CPU ComputeClass must NOT inject extra nodeAffinity on cold start (breaks NAP 0->1), got %+v", aff)
		}
	})

	// 7. ComputeClass path rejects GPU priority, TPU priority, missing autoCreation, missing label, or accelerator machineFamily.
	for _, tc := range []struct {
		name string
		spec map[string]interface{}
	}{
		{
			name: "missing_autocreation",
			spec: map[string]interface{}{
				"nodePoolAutoCreation": map[string]interface{}{"enabled": false},
				"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
				"priorities":           []interface{}{map[string]interface{}{"machineFamily": "n2d"}},
			},
		},
		{
			name: "missing_selector_label",
			spec: map[string]interface{}{
				"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
				"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"other": "val"}},
				"priorities":           []interface{}{map[string]interface{}{"machineFamily": "n2d"}},
			},
		},
		{
			name: "gpu_priority",
			spec: map[string]interface{}{
				"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
				"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
				"priorities":           []interface{}{map[string]interface{}{"gpu": map[string]interface{}{"type": "nvidia-l4", "count": int64(1)}}},
			},
		},
		{
			name: "tpu_priority",
			spec: map[string]interface{}{
				"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
				"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
				"priorities":           []interface{}{map[string]interface{}{"tpu": map[string]interface{}{"type": "tpu-v5-lite-podslice"}}},
			},
		},
		{
			name: "accelerator_machine_family",
			spec: map[string]interface{}{
				"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
				"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
				"priorities":           []interface{}{map[string]interface{}{"machineFamily": "g2"}},
			},
		},
	} {
		t.Run("cpu_invalid_cc_"+tc.name, func(t *testing.T) {
			ccName := "cc-" + strings.ReplaceAll(tc.name, "_", "-")
			ccObj := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "cloud.google.com/v1",
					"kind":       "ComputeClass",
					"metadata":   map[string]interface{}{"name": ccName},
					"spec":       tc.spec,
				},
			}
			job, pod := makeCPUJobAndPod("job-"+ccName, map[string]string{"cloud.google.com/compute-class": ccName}, nil)
			k8sClient := k8sfake.NewSimpleClientset(job)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, ccObj)
			ctrl := &Controller{
				clientset:            k8sClient,
				webhookClientset:     k8sClient,
				dynClient:            dynClient,
				webhookDynClient:     dynClient,
				cpuAgentNodeSelector: cpuSel,
				nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(readyCPUNode)),
				nodeInformerSynced:   func() bool { return true },
				log:                  logr.Discard(),
			}
			ctrl.informersSynced.Store(true)
			raw, _ := json.Marshal(pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("%s: expected CPUOnlyUnsupported bypass for invalid ComputeClass, got allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
		})
	}
}

func TestRecordSnapshotGCAuthorizesActiveHostFaultNode(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "gc-fault-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "gc-fault-job"},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "a1b2-snap-100",
				"hostFaultRestoreNodes": []interface{}{
					map[string]interface{}{
						"node":      "node-host-fault",
						"reason":    workload.FailureReasonHostGPURestoreFault,
						"expiresAt": curNow.Add(10 * time.Minute).Format(time.RFC3339),
					},
				},
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}
	// An unauthorized node is rejected at the node-authorization gate, while a node recorded
	// in active status.hostFaultRestoreNodes passes the node-authorization gate cleanly.
	_, errUnauth := ctrl.recordSnapshotGCScoped(ctx, "node-unlisted", internalauth.AgentActionRequest{
		PodNamespace:   "default",
		HibernautName:  "gc-fault-job",
		SnapshotID:     "a1b2-snap-100",
		DeletedObjects: 1,
		ReclaimedBytes: 1024,
	})
	if errUnauth == nil || !strings.Contains(errUnauth.Error(), "not authorized to record snapshot GC") {
		t.Fatalf("expected unlisted node to fail node-authorization gate, got err=%v", errUnauth)
	}
	_, errHostFault := ctrl.recordSnapshotGCScoped(ctx, "node-host-fault", internalauth.AgentActionRequest{
		PodNamespace:   "default",
		HibernautName:  "gc-fault-job",
		SnapshotID:     "a1b2-snap-100",
		DeletedObjects: 1,
		ReclaimedBytes: 1024,
	})
	if errHostFault != nil && strings.Contains(errHostFault.Error(), "not authorized to record snapshot GC") {
		t.Fatalf("expected active hostFaultRestoreNode to pass node-authorization gate, got err=%v", errHostFault)
	}
}

func TestStandbyInformersAndLayer1LiveConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	raySubmitterJob, _ := makeGPUJobAndPod("default", "standby-ray-job", nil)
	raySubmitterJob.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "standby-rj", UID: "uid-rj", Controller: ptr.To(true),
	}}
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "standby-cpu-node",
			Labels:        map[string]string{"hibernaut-enabled": "true", "nvidia.com/gpu.present": "false"},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Images:     []corev1.ContainerImage{{Names: []string{"gcr.io/heavy-image:latest"}}},
		},
	}
	existingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "standby-key-0",
			Namespace: "ml",
			UID:       "uid-standby-0",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "standby-key",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.5",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	target, ok := workload.ResolvePodTarget(existingPod)
	if !ok {
		t.Fatal("ResolvePodTarget failed for existingPod")
	}
	existingPod.Labels[workload.LabelMigration] = target.HibernautName
	existingPod.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName

	k8sClient := k8sfake.NewSimpleClientset(raySubmitterJob, cpuNode, existingPod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:            k8sClient,
		webhookClientset:     k8sClient,
		dynClient:            dynClient,
		webhookDynClient:     dynClient,
		cpuAgentNodeSelector: map[string]string{"hibernaut-enabled": "true"},
		log:                  logr.Discard(),
	}

	// 1. Before any informer syncs, admission collision lookup skips fail-open with ZERO live Pods.List calls.
	k8sClient.ClearActions()
	incomingPod := existingPod.DeepCopy()
	incomingPod.Name = "standby-key-1"
	incomingPod.UID = "uid-standby-1"
	if colliding, _, _ := ctrl.detectWorkloadKeyCollisionAtAdmission(ctx, "ml", target.HibernautName, incomingPod); colliding {
		t.Fatal("unsynced pod index must skip fail-open")
	}
	for _, act := range k8sClient.Actions() {
		if act.GetVerb() == "list" && act.GetResource().Resource == "pods" {
			t.Fatalf("admission must NEVER issue live namespace Pods.List when unsynced: %+v", act)
		}
	}

	// 2. Start standby informers (leader informersSynced remains false) and verify all 3 standby caches work.
	ctrl.startStandbyParentTombstoneInformers(ctx)
	if ctrl.listersReady() {
		t.Fatal("expected leader listersReady() to remain false on standby replica")
	}
	if cachedJob := ctrl.getCachedJobReadOnly("default", "standby-ray-job"); cachedJob == nil {
		t.Fatal("expected standby job lister to serve getCachedJobReadOnly")
	}
	if !ctrl.hasMatchingReadyCPUAgentNodeInCache(map[string]string{"hibernaut-enabled": "true"}, nil) {
		t.Fatal("expected standby node lister to satisfy hasMatchingReadyCPUAgentNodeInCache")
	}
	cachedNode := ctrl.getCachedNodeReadOnly("standby-cpu-node")
	if cachedNode == nil || len(cachedNode.Status.Images) != 0 || len(cachedNode.ManagedFields) != 0 {
		t.Fatalf("expected standby node informer transform to strip Images and ManagedFields, got %+v", cachedNode)
	}

	// 3. Standby Layer 1 lookup hits standby podByMigrationIndex with ZERO live Pods.List and confirms via single Pods.Get.
	k8sClient.ClearActions()
	if colliding, colName, _ := ctrl.detectWorkloadKeyCollisionAtAdmission(ctx, "ml", target.HibernautName, incomingPod); !colliding || colName != "standby-key-0" {
		t.Fatalf("expected standby Layer 1 collision against standby-key-0, got colliding=%v name=%q", colliding, colName)
	}
	var podListCount, podGetCount int
	for _, act := range k8sClient.Actions() {
		if act.GetResource().Resource == "pods" {
			switch act.GetVerb() {
			case "list":
				podListCount++
			case "get":
				podGetCount++
			}
		}
	}
	if podListCount != 0 || podGetCount != 1 {
		t.Fatalf("expected 0 Pods.List and 1 live confirmation Pods.Get, got list=%d get=%d", podListCount, podGetCount)
	}

	// 4. Informer watch-lag safety: stale cache still holds existingPod Running, while live apiserver shows it
	//    disowned / Failed / deleted -> live Pods.Get prevents false-positive WorkloadKeyCollision bypass!
	staleIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{podByMigrationIndex: podMigrationIndexFunc})
	if err := staleIndexer.Add(existingPod.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"disowned", "failed", "deleted"} {
		t.Run("watch_lag_"+mode, func(t *testing.T) {
			liveClient := k8sfake.NewSimpleClientset()
			switch mode {
			case "disowned":
				p := existingPod.DeepCopy()
				p.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
				_, _ = liveClient.CoreV1().Pods("ml").Create(ctx, p, metav1.CreateOptions{})
			case "failed":
				p := existingPod.DeepCopy()
				p.Status.Phase = corev1.PodFailed
				_, _ = liveClient.CoreV1().Pods("ml").Create(ctx, p, metav1.CreateOptions{})
			case "deleted":
				// Not present in apiserver (NotFound).
			}
			lagCtrl := &Controller{
				clientset:                liveClient,
				webhookClientset:         liveClient,
				standbyPodIndexer:        staleIndexer,
				standbyPodInformerSynced: func() bool { return true },
				log:                      logr.Discard(),
			}
			if colliding, _, _ := lagCtrl.detectWorkloadKeyCollisionAtAdmission(ctx, "ml", target.HibernautName, incomingPod); colliding {
				t.Fatalf("watch_lag_%s: stale informer cache must NOT falsely bypass legitimate replacement Pod", mode)
			}
		})
	}
}

func TestSyncScheduledTargetNodeNonTerminalRebindExcludesFailed(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	for _, phase := range []string{"Running", "Resumed", "Running (ColdRestart)"} {
		t.Run("rebinds_after_crash_in_"+phase, func(t *testing.T) {
			oldPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "train-job-old",
					Namespace: "default",
					UID:       "uid-old",
					Labels:    map[string]string{labelEnabled: "true", workload.LabelMigration: "train-job"},
				},
				Spec:   corev1.PodSpec{NodeName: "node-1"},
				Status: corev1.PodStatus{Phase: corev1.PodFailed},
			}
			newPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "train-job-new",
					Namespace:         "default",
					UID:               "uid-new",
					CreationTimestamp: metav1.NewTime(curNow),
					Labels:            map[string]string{labelEnabled: "true", workload.LabelMigration: "train-job"},
				},
				Spec:   corev1.PodSpec{NodeName: "node-2"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": "train-job", "namespace": "default"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "train-job"},
					"status": map[string]interface{}{
						"phase":        phase,
						"currentNode":  "node-1",
						"targetNode":   "node-2",
						"activePod":    "train-job-old",
						"activePodUID": "uid-old",
					},
				},
			}
			k8sClient := k8sfake.NewSimpleClientset(oldPod, newPod)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
			ctrl := &Controller{
				clientset:        k8sClient,
				webhookClientset: k8sClient,
				dynClient:        dynClient,
				webhookDynClient: dynClient,
				nowFn:            func() time.Time { return curNow },
				log:              logr.Discard(),
			}
			dm := desiredMigration{Namespace: "default", Name: "train-job", WorkloadKind: workload.KindJob, WorkloadName: "train-job"}
			updated := ctrl.syncScheduledTargetNode(ctx, sm, dm)
			gotPod, _, _ := unstructured.NestedString(updated.Object, "status", "activePod")
			gotUID, _, _ := unstructured.NestedString(updated.Object, "status", "activePodUID")
			if gotPod != "train-job-new" || gotUID != "uid-new" {
				t.Fatalf("phase=%s: expected rebind to (train-job-new, uid-new), got (%q, %q)", phase, gotPod, gotUID)
			}
		})
	}

	// Negative 1: When old bound Pod is still live Running (not terminal/deleting/disowned), MUST NOT rebind.
	t.Run("does_not_rebind_when_old_pod_still_live", func(t *testing.T) {
		oldLive := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "train-job-old", Namespace: "default", UID: "uid-old"},
			Spec:       corev1.PodSpec{NodeName: "node-1"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		newPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-new",
				Namespace: "default",
				UID:       "uid-new",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelMigration: "train-job"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-2"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "train-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "train-job"},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "",
					"targetNode":   "node-2",
					"activePod":    "train-job-old",
					"activePodUID": "uid-old",
				},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(oldLive, newPod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{clientset: k8sClient, dynClient: dynClient, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		dm := desiredMigration{Namespace: "default", Name: "train-job", WorkloadKind: workload.KindJob, WorkloadName: "train-job"}
		updated := ctrl.syncScheduledTargetNode(ctx, sm, dm)
		gotPod, _, _ := unstructured.NestedString(updated.Object, "status", "activePod")
		if gotPod != "train-job-old" {
			t.Fatalf("must not rebind while old pod is still live Running; got activePod=%q", gotPod)
		}
	})

	// Negative 2: Terminal phase=Failed MUST NEVER be rebound.
	t.Run("excludes_terminal_failed_phase", func(t *testing.T) {
		newPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-new",
				Namespace: "default",
				UID:       "uid-new",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelMigration: "train-job"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-2"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "train-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "train-job"},
				"status": map[string]interface{}{
					"phase":        "Failed",
					"activePod":    "train-job-old",
					"activePodUID": "uid-old",
				},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(newPod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		ctrl := &Controller{clientset: k8sClient, dynClient: dynClient, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		dm := desiredMigration{Namespace: "default", Name: "train-job", WorkloadKind: workload.KindJob, WorkloadName: "train-job"}
		updated := ctrl.syncScheduledTargetNode(ctx, sm, dm)
		gotPod, _, _ := unstructured.NestedString(updated.Object, "status", "activePod")
		if gotPod != "train-job-old" {
			t.Fatalf("terminal Failed phase must never rebind activePod; got %q", gotPod)
		}
	})
}

func TestStaleCRDSchemaDetectsNewStatusFieldsAndCollisionUpdate(t *testing.T) {
	for _, key := range []string{"hostFaultRestoreNodes", "collision", "collisionPods"} {
		if !slices.Contains(rc15RequiredStatusSchemaKeys, key) {
			t.Fatalf("rc15RequiredStatusSchemaKeys missing %q: %v", key, rc15RequiredStatusSchemaKeys)
		}
	}

	ctx := context.Background()
	curNow := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "col-0", Namespace: "ml", UID: "uid-col-0",
			Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: "col-mig"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "col-1", Namespace: "ml", UID: "uid-col-1",
			Labels: map[string]string{labelEnabled: "true", workload.LabelMigration: "col-mig"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "col-mig", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "col-0"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(pod0, pod1)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	// Simulate an un-upgraded CRD pruning collision and collisionPods on UpdateStatus.
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua := action.(k8stesting.UpdateAction)
		if ua.GetSubresource() != "status" {
			return false, nil, nil
		}
		pruned := ua.GetObject().(*unstructured.Unstructured).DeepCopy()
		if st, ok, _ := unstructured.NestedMap(pruned.Object, "status"); ok && st != nil {
			delete(st, "collision")
			delete(st, "collisionPods")
			_ = unstructured.SetNestedMap(pruned.Object, st, "status")
		}
		return true, pruned, nil
	})
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}
	dm := desiredMigration{Namespace: "ml", Name: "col-mig", WorkloadKind: workload.KindPod, WorkloadName: "col-0"}
	ctrl.reconcileWorkloadKeyCollision(ctx, sm, dm)

	evs, _ := k8sClient.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	sawStaleCRD := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonStaleHibernautCRDSchema && strings.Contains(ev.Message, "collision") {
			sawStaleCRD = true
			break
		}
	}
	if !sawStaleCRD {
		t.Fatalf("expected Warning Event %s when CRD prunes collision fields, events=%+v", events.ReasonStaleHibernautCRDSchema, evs.Items)
	}
}

func TestDesiredMigrationsStaticZeroGPUGateAndGCSyntheticMetadata(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	gpuJob, _ := makeGPUJobAndPod("default", "gpu-keep-job", nil)
	cpuJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cpu-only-job",
			Namespace: "default",
			UID:       "uid-cpu-only-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Parallelism: ptr.To(int32(1)),
			Completions: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "worker", Image: "python:3.12"}},
				},
			},
		},
	}

	// 1. When HIBERNAUT_CPU_AGENT_NODE_SELECTOR is unset, desired_migrations skips 0-GPU workloads
	//    while retaining GPU workloads.
	k8sClient := k8sfake.NewSimpleClientset(gpuJob, cpuJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrlUnset := &Controller{clientset: k8sClient, dynClient: dynClient, log: logr.Discard()}
	desUnset, _, err := ctrlUnset.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations(unset): %v", err)
	}
	if _, ok := desUnset["default/gpu-keep-job"]; !ok {
		t.Fatalf("expected GPU job in desired migrations, got %+v", desUnset)
	}
	if _, ok := desUnset["default/cpu-only-job"]; ok {
		t.Fatalf("expected 0-GPU job skipped when HIBERNAUT_CPU_AGENT_NODE_SELECTOR is unset, got %+v", desUnset)
	}

	// 2. When HIBERNAUT_CPU_AGENT_NODE_SELECTOR IS configured, desired_migrations retains 0-GPU workloads
	//    even when 0 CPU nodes are currently cached (for example scaled to zero during Kueue suspension).
	ctrlSet := &Controller{
		clientset:            k8sClient,
		dynClient:            dynClient,
		cpuAgentNodeSelector: map[string]string{"hibernaut-enabled": "true"},
		log:                  logr.Discard(),
	}
	desSet, _, err := ctrlSet.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations(set): %v", err)
	}
	if _, ok := desSet["default/cpu-only-job"]; !ok {
		t.Fatalf("expected 0-GPU job retained in desired migrations when cpuAgentNodeSelector is configured (even with 0 cached nodes), got %+v", desSet)
	}

	// 3. gc.go workloadStillExists propagates Annotations and OwnerReferences onto synthetic Pods
	//    across Job, StatefulSet, JobSet, and PyTorchJob.
	rdmaJob, _ := makeGPUJobAndPod("default", "gc-rdma-job", nil)
	rdmaJob.Spec.Template.Annotations = map[string]string{"networking.gke.io/interfaces": `[{"interfaceName":"eth1","network":"rdma-0"}]`}
	rayOwnerJob, _ := makeGPUJobAndPod("default", "gc-ray-job", nil)
	rayOwnerJob.OwnerReferences = []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "rj-1", UID: "uid-rj-1", Controller: ptr.To(true)}}
	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "gc-lws-sts",
			Namespace:   "default",
			UID:         "uid-gc-lws-sts",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true", workload.LabelLWSSize: "2"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}}},
			},
		},
	}
	rdmaJS := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":        "gc-rdma-js",
				"namespace":   "default",
				"labels":      map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{"networking.gke.io/rdma": "true"},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "trainer",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"template": map[string]interface{}{
									"spec": map[string]interface{}{
										"containers": []interface{}{map[string]interface{}{
											"name":      "trainer",
											"resources": map[string]interface{}{"limits": map[string]interface{}{"nvidia.com/gpu": "1"}},
										}},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	rdmaPTJ := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       "PyTorchJob",
			"metadata": map[string]interface{}{
				"name":        "gc-rdma-ptj",
				"namespace":   "default",
				"labels":      map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{"networking.gke.io/rdma": "true"},
			},
			"spec": map[string]interface{}{
				"pytorchReplicaSpecs": map[string]interface{}{
					"Master": map[string]interface{}{
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"containers": []interface{}{map[string]interface{}{
									"name":      "pytorch",
									"resources": map[string]interface{}{"limits": map[string]interface{}{"nvidia.com/gpu": "1"}},
								}},
							},
						},
					},
				},
			},
		},
	}

	gcK8s := k8sfake.NewSimpleClientset(rdmaJob, rayOwnerJob, lwsSTS)
	gcDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, rdmaJS, rdmaPTJ)
	gcCtrl := &Controller{clientset: gcK8s, dynClient: gcDyn, log: logr.Discard()}
	for _, tc := range []struct {
		kind   string
		wlName string
		smName string
	}{
		{kind: workload.KindJob, wlName: "gc-rdma-job", smName: "gc-rdma-job"},
		{kind: workload.KindJob, wlName: "gc-ray-job", smName: "gc-ray-job"},
		{kind: workload.KindStatefulSet, wlName: "gc-lws-sts", smName: workload.FixedPodMigrationName(workload.KindStatefulSet, "gc-lws-sts-0")},
		{kind: workload.KindJobSet, wlName: "gc-rdma-js", smName: workload.ReplicaMigrationName(workload.KindJobSet, "gc-rdma-js", "trainer", 0, 0)},
		{kind: workload.KindPyTorchJob, wlName: "gc-rdma-ptj", smName: workload.ReplicaMigrationName(workload.KindPyTorchJob, "gc-rdma-ptj", "master", 0, 0)},
	} {
		smObj := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": tc.smName, "namespace": "default"},
				"spec":     map[string]interface{}{"workloadKind": tc.kind, "workloadName": tc.wlName},
			},
		}
		exists, gErr := gcCtrl.isMigrationDesiredLiveInAPIServer(ctx, smObj)
		if gErr != nil || exists {
			t.Fatalf("isMigrationDesiredLiveInAPIServer(%s/%s) = (%v, %v), want (false, nil)", tc.kind, tc.wlName, exists, gErr)
		}
	}
}

func TestZeroGPUControllerSkewAndMachineFamilySteering(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	cpuSel := map[string]string{"hibernaut-enabled": "true"}

	makeNode := func(name, family, kernel string, lbls map[string]string, alloc corev1.ResourceList) *corev1.Node {
		nodeLabels := map[string]string{
			"kubernetes.io/hostname": name,
			"kubernetes.io/arch":     "amd64",
			"kubernetes.io/os":       "linux",
		}
		if family != "" {
			nodeLabels[workload.LabelMachineFamily] = family
		}
		for k, v := range lbls {
			nodeLabels[k] = v
		}
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: nodeLabels},
			Status: corev1.NodeStatus{
				NodeInfo:    corev1.NodeSystemInfo{KernelVersion: kernel},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Allocatable: alloc,
			},
		}
	}
	makeNodeIndexer := func(nodes ...*corev1.Node) cache.Indexer {
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		for _, n := range nodes {
			_ = idx.Add(n)
		}
		return idx
	}

	t.Run("checkPoolKernelDriverCompatScoped_zero_gpu_kernel_only_and_ignores_gpu_tpu_unlabeled", func(t *testing.T) {
		cpuMismatch := makeNode("e2-cpu-1", "e2", "6.12.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		unlabeledSys := makeNode("sys-node-1", "e2", "6.8.0-gke", map[string]string{"cloud.google.com/gke-nodepool": "default-pool"}, nil)
		gpuMatch := makeNode("g2-gpu-1", "g2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true", "cloud.google.com/gke-accelerator": "nvidia-l4"}, corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")})
		tpuMatch := makeNode("tpu-node-1", "ct5lp", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true", "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice"}, corev1.ResourceList{"google.com/tpu": resource.MustParse("4")})
		cpuPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "cpu-pod-0", Namespace: "default", UID: "uid-cpu-pod-0"},
			Spec: corev1.PodSpec{
				NodeName:   "e2-cpu-1",
				Containers: []corev1.Container{{Name: "worker", Image: "python:3.12"}},
			},
		}

		cs := k8sfake.NewSimpleClientset(cpuMismatch, unlabeledSys, gpuMatch, tpuMatch, cpuPod)
		ctrl := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(cpuMismatch, unlabeledSys, gpuMatch, tpuMatch)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)

		// All Ready labeled CPU nodes mismatch kernel -> true (unlabeled, GPU, and TPU nodes are ignored).
		skewed, err := ctrl.checkPoolKernelDriverCompatScoped(ctx, "e2-cpu-1", internalauth.AgentActionRequest{
			Action:           internalauth.ActionCheckPoolKernelDriverCompat,
			PodNamespace:     "default",
			PodName:          "cpu-pod-0",
			ExpectedPodUID:   "uid-cpu-pod-0",
			WantKernel:       "6.8.0-gke",
			WantDriver:       "570.124.06",
			CallerNodeKernel: "6.12.0-gke",
			CallerNodeDriver: "580.82.07",
		})
		if err != nil || !skewed {
			t.Fatalf("expected 0-GPU kernel skew=true, got skewed=%v err=%v", skewed, err)
		}

		// Matching kernel with mismatched GPU driver -> false (never fails on GPU driver skew).
		skewedDriverOnly, err := ctrl.checkPoolKernelDriverCompatScoped(ctx, "e2-cpu-1", internalauth.AgentActionRequest{
			Action:           internalauth.ActionCheckPoolKernelDriverCompat,
			PodNamespace:     "default",
			PodName:          "cpu-pod-0",
			ExpectedPodUID:   "uid-cpu-pod-0",
			WantKernel:       "6.12.0-gke",
			WantDriver:       "570.124.06",
			CallerNodeKernel: "6.12.0-gke",
			CallerNodeDriver: "580.82.07",
		})
		if err != nil || skewedDriverOnly {
			t.Fatalf("expected 0-GPU driver-only skew=false, got skewed=%v err=%v", skewedDriverOnly, err)
		}

		// Adding a Ready labeled CPU node with matching kernel -> false.
		cpuCompat := makeNode("n2-cpu-2", "n2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		ctrl.nodeLister = corev1listers.NewNodeLister(makeNodeIndexer(cpuMismatch, cpuCompat, unlabeledSys, gpuMatch, tpuMatch))
		skewedMixed, err := ctrl.checkPoolKernelDriverCompatScoped(ctx, "e2-cpu-1", internalauth.AgentActionRequest{
			Action:           internalauth.ActionCheckPoolKernelDriverCompat,
			PodNamespace:     "default",
			PodName:          "cpu-pod-0",
			ExpectedPodUID:   "uid-cpu-pod-0",
			WantKernel:       "6.8.0-gke",
			CallerNodeKernel: "6.12.0-gke",
		})
		if err != nil || skewedMixed {
			t.Fatalf("expected 0-GPU kernel skew=false with compatible peer CPU node, got skewed=%v err=%v", skewedMixed, err)
		}
	})

	t.Run("heterogeneous_e2_n2_n2d_source_family_steering_and_cross_vendor_e2_retry_fallback", func(t *testing.T) {
		e2Intel1 := makeNode("e2-intel-1", "e2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		e2AMD1 := makeNode("e2-amd-1", "e2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		e2Intel2 := makeNode("e2-intel-2", "e2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		n2Node := makeNode("n2-node-1", "n2", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)
		n2dNode := makeNode("n2d-node-1", "n2d", "6.8.0-gke", map[string]string{"hibernaut-enabled": "true"}, nil)

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cpu-hetero-job",
				Namespace: "default",
				UID:       "uid-cpu-hetero-job",
				Labels:    map[string]string{labelEnabled: "true"},
			},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyOnFailure,
						Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12", Command: []string{"python3", "run.py"}}},
					},
				},
			},
		}
		makeRestorePod := func(name string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: "default",
					Labels: map[string]string{
						labelEnabled:                   "true",
						"batch.kubernetes.io/job-name": job.Name,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: job.Name, UID: job.UID, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyOnFailure,
					Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12", Command: []string{"python3", "run.py"}}},
				},
			}
		}

		extractAffinity := func(t *testing.T, patchBytes []byte) *corev1.Affinity {
			t.Helper()
			var ops []struct {
				Op    string          `json:"op"`
				Path  string          `json:"path"`
				Value json.RawMessage `json:"value"`
			}
			if err := json.Unmarshal(patchBytes, &ops); err != nil {
				t.Fatalf("unmarshal patch: %v", err)
			}
			for _, op := range ops {
				if op.Path == "/spec/affinity" {
					var aff corev1.Affinity
					if err := json.Unmarshal(op.Value, &aff); err != nil {
						t.Fatalf("unmarshal affinity: %v", err)
					}
					return &aff
				}
			}
			return nil
		}

		// 1. Cold start: zero machine-family preference injected.
		smCold := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
					"workloadUID":  string(job.UID),
					"logicalKey":   "default/" + job.Name,
				},
				"status": map[string]interface{}{"phase": "Pending"},
			},
		}
		runningPod := makeRestorePod("cpu-hetero-job-orig")
		runningPod.UID = "uid-orig"
		runningPod.Spec.NodeName = "e2-intel-1"
		runningPod.Status.Phase = corev1.PodRunning

		cs := k8sfake.NewSimpleClientset(job, e2Intel1, e2AMD1, e2Intel2, n2Node, n2dNode)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smCold)
		ctrl := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(e2Intel1, e2AMD1, e2Intel2, n2Node, n2dNode)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)
		ctrl.recordNodeMachineFamily(e2Intel1)

		rawCold, _ := json.Marshal(makeRestorePod("cpu-hetero-job-cold"))
		coldResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawCold}})
		if !coldResp.Allowed || strings.Contains(string(coldResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected cold start mutated (not bypassed), allowed=%v patch=%s", coldResp.Allowed, string(coldResp.Patch))
		}
		if aff := extractAffinity(t, coldResp.Patch); aff != nil && aff.NodeAffinity != nil {
			for _, term := range aff.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
				for _, expr := range term.Preference.MatchExpressions {
					if expr.Key == workload.LabelMachineFamily {
						t.Fatalf("cold start must not inject machine-family preference, got %+v", term)
					}
				}
			}
		}

		// Now simulate runningPod scheduled on e2-intel-1, syncScheduledTargetNode records source family,
		// then delete runningPod and remove e2-intel-1 from node cache (Spot VM preemption + deletion).
		_, _ = cs.CoreV1().Pods("default").Create(ctx, runningPod, metav1.CreateOptions{})
		_ = ctrl.syncScheduledTargetNode(ctx, smCold, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		_ = cs.CoreV1().Pods("default").Delete(ctx, runningPod.Name, metav1.DeleteOptions{})
		ctrl.nodeLister = corev1listers.NewNodeLister(makeNodeIndexer(e2AMD1, e2Intel2, n2Node, n2dNode))

		// 2. Attempt 1 restore: soft machine-family=e2 preference (Weight 90), NOT Required.
		smRestore1, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		_ = unstructured.SetNestedField(smRestore1.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(smRestore1.Object, "snap-e2-intel-1", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(smRestore1.Object, "e2-intel-1", "status", "preemptedNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smRestore1, metav1.UpdateOptions{})

		rawR1, _ := json.Marshal(makeRestorePod("cpu-hetero-job-r1"))
		r1Resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawR1}})
		if !r1Resp.Allowed {
			t.Fatalf("attempt 1 denied: %+v", r1Resp.Result)
		}
		aff1 := extractAffinity(t, r1Resp.Patch)
		if aff1 == nil || aff1.NodeAffinity == nil {
			t.Fatalf("expected nodeAffinity on restore attempt 1, patch=%s", string(r1Resp.Patch))
		}
		foundE2Pref := false
		for _, term := range aff1.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
			for _, expr := range term.Preference.MatchExpressions {
				if expr.Key == workload.LabelMachineFamily && expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"e2"}) && term.Weight == workload.PreferredSourceMachineFamilyWeight {
					foundE2Pref = true
				}
			}
		}
		if !foundE2Pref {
			t.Fatalf("expected soft machine-family=e2 preference on attempt 1 even after e2-intel-1 deleted, got %+v", aff1.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
		}
		// Verify cross-family fallback (n2/n2d) is NEVER deadlocked by RequiredDuringSchedulingIgnoredDuringExecution.
		for _, fallbackNode := range []*corev1.Node{n2Node, n2dNode} {
			for _, reqTerm := range aff1.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				if !workload.EvaluateNodeSelectorTermMatch(fallbackNode, reqTerm) {
					t.Fatalf("cross-family fallback node %s blocked by Required term %+v", fallbackNode.Name, reqTerm)
				}
			}
		}

		// 3. Attempt 2 retry after cross-vendor e2-amd-1 CPUFeatures failure clears preemptedNode/currentNode
		//    and records e2-amd-1 in status.incompatibleRestoreNodes.
		smRestore2, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		_ = unstructured.SetNestedField(smRestore2.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(smRestore2.Object, "snap-e2-intel-1", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(smRestore2.Object, "", "status", "preemptedNode")
		_ = unstructured.SetNestedField(smRestore2.Object, "", "status", "currentNode")
		_ = unstructured.SetNestedStringSlice(smRestore2.Object, []string{"e2-amd-1"}, "status", "incompatibleRestoreNodes")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smRestore2, metav1.UpdateOptions{})

		rawR2, _ := json.Marshal(makeRestorePod("cpu-hetero-job-r2"))
		r2Resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawR2}})
		if !r2Resp.Allowed {
			t.Fatalf("attempt 2 denied: %+v", r2Resp.Result)
		}
		aff2 := extractAffinity(t, r2Resp.Patch)
		if aff2 == nil || aff2.NodeAffinity == nil || aff2.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
			t.Fatalf("expected required+preferred nodeAffinity on attempt 2, patch=%s", string(r2Resp.Patch))
		}
		// e2-amd-1 MUST be hard-excluded; e2-intel-2 and n2/n2d MUST remain schedulable.
		reqTerms := aff2.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(reqTerms) == 0 {
			t.Fatal("expected non-empty required nodeSelectorTerms on attempt 2")
		}
		if workload.EvaluateNodeSelectorTermMatch(e2AMD1, reqTerms[0]) {
			t.Fatalf("expected incompatible node e2-amd-1 to be excluded by required affinity %+v", reqTerms[0])
		}
		if !workload.EvaluateNodeSelectorTermMatch(e2Intel2, reqTerms[0]) {
			t.Fatalf("expected compatible same-family node e2-intel-2 to satisfy required affinity %+v", reqTerms[0])
		}
		if !workload.EvaluateNodeSelectorTermMatch(n2Node, reqTerms[0]) {
			t.Fatalf("expected cross-family fallback node n2-node-1 to satisfy required affinity %+v", reqTerms[0])
		}
		// Soft machine-family=e2 preference MUST still be preserved on attempt 2 even after preemptedNode was cleared!
		foundE2PrefR2 := false
		for _, term := range aff2.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
			for _, expr := range term.Preference.MatchExpressions {
				if expr.Key == workload.LabelMachineFamily && expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"e2"}) {
					foundE2PrefR2 = true
				}
			}
		}
		if !foundE2PrefR2 {
			t.Fatalf("expected soft machine-family=e2 preference preserved on attempt 2 after preemptedNode cleared, got %+v", aff2.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
		}
	})
}

func TestCycle1CPUAdmissionHydrationGateAndHAFamilySteering(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	cpuSel := map[string]string{"hibernaut-enabled": "true"}

	makeNode := func(name, family string, lbls map[string]string, alloc corev1.ResourceList) *corev1.Node {
		nodeLabels := map[string]string{
			"kubernetes.io/hostname": name,
			"kubernetes.io/arch":     "amd64",
			"kubernetes.io/os":       "linux",
		}
		if family != "" {
			nodeLabels[workload.LabelMachineFamily] = family
		}
		for k, v := range lbls {
			nodeLabels[k] = v
		}
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: nodeLabels},
			Status: corev1.NodeStatus{
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Allocatable: alloc,
			},
		}
	}
	makeNodeIndexer := func(nodes ...*corev1.Node) cache.Indexer {
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
		for _, n := range nodes {
			_ = idx.Add(n)
		}
		return idx
	}
	makeJobAndPod := func(name string, spec corev1.PodSpec, extraLabels map[string]string) (*batchv1.Job, *corev1.Pod) {
		lbls := map[string]string{labelEnabled: "true"}
		for k, v := range extraLabels {
			lbls[k] = v
		}
		podLbls := map[string]string{
			labelEnabled:                   "true",
			"batch.kubernetes.io/job-name": name,
		}
		for k, v := range extraLabels {
			podLbls[k] = v
		}
		uid := types.UID("uid-" + name)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       uid,
				Labels:    lbls,
			},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: lbls},
					Spec:       spec,
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-0",
				Namespace: "default",
				Labels:    podLbls,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               name,
					UID:                uid,
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: spec,
		}
		return job, pod
	}
	extractAffinity := func(t *testing.T, patchBytes []byte) *corev1.Affinity {
		t.Helper()
		var ops []struct {
			Op    string          `json:"op"`
			Path  string          `json:"path"`
			Value json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(patchBytes, &ops); err != nil {
			t.Fatalf("unmarshal patch: %v", err)
		}
		for _, op := range ops {
			if op.Path == "/spec/affinity" {
				var aff corev1.Affinity
				if err := json.Unmarshal(op.Value, &aff); err != nil {
					t.Fatalf("unmarshal affinity: %v", err)
				}
				return &aff
			}
		}
		return nil
	}

	t.Run("U1_and_A1_static_and_pool_bypasses_vs_GPU_job_preservation", func(t *testing.T) {
		readyCPUNode := makeNode("cpu-pool-1", "n2d", map[string]string{
			"hibernaut-enabled": "true",
			"pool":              "hibernaut-cpu",
		}, nil)

		// #18 H1 repros + initContainer GPU + MIG + A1 GPU Job.
		accelSelectorJob, accelSelectorPod := makeJobAndPod("cpu-gke-accel", corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			NodeSelector:  map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}, nil)
		otherPoolJob, otherPoolPod := makeJobAndPod("cpu-other-pool", corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			NodeSelector:  map[string]string{"pool": "other-cpu-pool"},
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}, nil)
		draJob, draPod := makeJobAndPod("cpu-dra-claims", corev1.PodSpec{
			RestartPolicy:  corev1.RestartPolicyOnFailure,
			ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu-dra"}},
			Containers:     []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}, nil)
		initGPUJob, initGPUPod := makeJobAndPod("cpu-init-gpu", corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			InitContainers: []corev1.Container{{
				Name:  "init-gpu",
				Image: "busybox",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
			Containers: []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}, nil)
		migJob, migPod := makeJobAndPod("cpu-mig", corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			Containers: []corev1.Container{{
				Name:  "worker",
				Image: "python:3.12",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1")},
				},
			}},
		}, nil)
		// A1: Real GPU Job carrying nvidia.com/gpu=1 + gke-accelerator + resourceClaims MUST stay desired, admitted, and GC-retained!
		gpuJob, gpuPod := makeJobAndPod("real-gpu-job", corev1.PodSpec{
			RestartPolicy:  corev1.RestartPolicyOnFailure,
			NodeSelector:   map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
			ResourceClaims: []corev1.PodResourceClaim{{Name: "gpu-dra"}},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}},
		}, nil)
		// Valid 0-GPU Job matching readyCPUNode.
		validCPUJob, validCPUPod := makeJobAndPod("valid-cpu-job", corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}, nil)

		cs := k8sfake.NewSimpleClientset(readyCPUNode, accelSelectorJob, otherPoolJob, draJob, initGPUJob, migJob, gpuJob, validCPUJob)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
		ctrl := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(readyCPUNode)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)

		// All 5 unsupported 0-GPU Pods MUST be bypassed cleanly with ZERO CR created.
		for _, tc := range []struct {
			name string
			pod  *corev1.Pod
		}{
			{"gke_accelerator_selector", accelSelectorPod},
			{"other_cpu_pool_selector", otherPoolPod},
			{"dra_resourceClaims", draPod},
			{"initContainer_gpu", initGPUPod},
			{"mig_resource", migPod},
		} {
			raw, _ := json.Marshal(tc.pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("case %s: expected clean bypass, allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
			jobName := tc.pod.Labels["batch.kubernetes.io/job-name"]
			if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("case %s: expected ZERO orphan Hibernaut CR created, got err=%v", tc.name, err)
			}
		}

		// Valid 0-GPU Pod MUST be mutated AND carry U3 required amd64 + linux nodeAffinity.
		rawValid, _ := json.Marshal(validCPUPod)
		validResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawValid}})
		if !validResp.Allowed || strings.Contains(string(validResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("valid 0-GPU pod must be admitted and mutated, allowed=%v patch=%s", validResp.Allowed, string(validResp.Patch))
		}
		aff := extractAffinity(t, validResp.Patch)
		if aff == nil || aff.NodeAffinity == nil || aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
			t.Fatalf("expected required nodeAffinity injected on valid 0-GPU pod, patch=%s", string(validResp.Patch))
		}
		var sawArchAMD64, sawOSLinux bool
		for _, term := range aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			for _, expr := range term.MatchExpressions {
				if expr.Key == "kubernetes.io/arch" && expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"amd64"}) {
					sawArchAMD64 = true
				}
				if expr.Key == "kubernetes.io/os" && expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"linux"}) {
					sawOSLinux = true
				}
			}
		}
		if !sawArchAMD64 || !sawOSLinux {
			t.Fatalf("U3 violation: expected kubernetes.io/arch=amd64 and kubernetes.io/os=linux in non-CC 0-GPU affinity, got %+v", aff.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
		}

		// A1: Real GPU Pod MUST be admitted + desired in collectDesiredMigrations + retained by GC!
		rawGPU, _ := json.Marshal(gpuPod)
		gpuResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawGPU}})
		if !gpuResp.Allowed || strings.Contains(string(gpuResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("A1 violation: GPU Job with gke-accelerator + resourceClaims must be admitted, allowed=%v patch=%s", gpuResp.Allowed, string(gpuResp.Patch))
		}
		desired, _, err := ctrl.collectDesiredMigrations(ctx)
		if err != nil {
			t.Fatalf("collectDesiredMigrations: %v", err)
		}
		if _, ok := desired["default/real-gpu-job"]; !ok {
			t.Fatal("A1 violation: GPU Job missing from collectDesiredMigrations")
		}
		for _, skippedName := range []string{"default/cpu-gke-accel", "default/cpu-dra-claims", "default/cpu-init-gpu", "default/cpu-mig"} {
			if _, ok := desired[skippedName]; ok {
				t.Fatalf("U1a violation: statically bypassed 0-GPU Job %s must not appear in collectDesiredMigrations", skippedName)
			}
		}
		// other-cpu-pool is non-static (cluster-capacity/node-selector intersection), so it stays in desired
		// for GC retention, while reconcileWorkloads creates ZERO orphan CR via checkZeroGPUNewCRGate.
		if _, ok := desired["default/cpu-other-pool"]; !ok {
			t.Fatal("expected non-static cpu-other-pool to remain in desired map for GC safety")
		}
		ctrl.reconcileWorkloads(ctx)
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "cpu-other-pool", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected reconcileWorkloads to create ZERO orphan CR for cpu-other-pool, got err=%v", err)
		}
		gpuSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "real-gpu-job", metav1.GetOptions{})
		if err != nil || gpuSM == nil {
			t.Fatalf("expected GPU Hibernaut CR to exist, err=%v", err)
		}
		if exists, gErr := ctrl.isMigrationDesiredLiveInAPIServer(ctx, gpuSM); gErr != nil || !exists {
			t.Fatalf("A1 violation: GPU Job CR must be GC-retained (exists=%v, err=%v)", exists, gErr)
		}
	})

	t.Run("U3_ARM64_ComputeClass_c4a_n4a_t2a_bypassed", func(t *testing.T) {
		for _, fam := range []string{"c4a", "n4a", "t2a"} {
			ccName := "arm64-" + fam
			ccObj := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "cloud.google.com/v1",
					"kind":       "ComputeClass",
					"metadata":   map[string]interface{}{"name": ccName},
					"spec": map[string]interface{}{
						"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
						"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
						"priorities":           []interface{}{map[string]interface{}{"machineFamily": fam}},
					},
				},
			}
			job, pod := makeJobAndPod("job-"+fam, corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyOnFailure,
				NodeSelector:  map[string]string{"cloud.google.com/compute-class": ccName},
				Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12"}},
			}, nil)
			cs := k8sfake.NewSimpleClientset(job)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, ccObj)
			ctrl := &Controller{
				clientset:            cs,
				webhookClientset:     cs,
				dynClient:            dyn,
				webhookDynClient:     dyn,
				cpuAgentNodeSelector: cpuSel,
				nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer()),
				nodeInformerSynced:   func() bool { return true },
				log:                  logr.Discard(),
			}
			ctrl.informersSynced.Store(true)
			raw, _ := json.Marshal(pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("ARM64 CC %s: expected CPUOnlyUnsupported bypass, allowed=%v patch=%s", fam, resp.Allowed, string(resp.Patch))
			}
			if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("ARM64 CC %s: expected 0 orphan CR created, err=%v", fam, err)
			}
		}
	})

	t.Run("H1_H2_A2_zero_ready_nodes_continuation_hydration_zero_orphan_and_GC_retention", func(t *testing.T) {
		gcsCli, _ := newFakeControllerGCS(t, "cpu-mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true

		cpuSpec := corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12", Command: []string{"python3", "train.py"}}},
		}

		// 1. #17 H1: Existing owner-matched non-terminal CR with lastSnapshotID AND one with inProgressSnapshotID.
		lastSnapJob, lastSnapPod := makeJobAndPod("cont-lastsnap", cpuSpec, nil)
		inProgJob, inProgPod := makeJobAndPod("cont-inprog", cpuSpec, nil)
		// 2. #17 H2: Brand-new 0-GPU Job with NO CR and NO GCS checkpoint during 0-Ready-node outage.
		brandNewJob, brandNewPod := makeJobAndPod("brand-new-0nodes", cpuSpec, nil)
		// 3. A2: MultiKueue / CR-loss 0-GPU Job with NO CR, 0 Ready nodes, AND committed GCS WorkloadState.
		mkJob, mkPod := makeJobAndPod("mk-cpu-cont", cpuSpec, map[string]string{
			workload.LabelKueuePrebuiltWorkload: "job-mk-cpu-cont",
		})
		savedSnap := workload.FormatShardedSnapshotID("mk-cpu-cont-0", time.Unix(1797000200, 0))
		seedCommittedSnapshotInFakeGCS(t, gcsCli, "default", savedSnap, "worker")
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:           "default/mk-cpu-cont",
			Namespace:            "default",
			WorkloadKind:         workload.KindJob,
			WorkloadName:         mkJob.Name,
			PrebuiltWorkloadName: "job-mk-cpu-cont",
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindJob, &cpuSpec),
			ContainerName:        "worker",
			LastSnapshotID:       savedSnap,
			SnapshotBucket:       "cpu-mk-bkt",
			Phase:                "Migrating",
			UpdatedAt:            time.Now().UTC(),
		}); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}

		smLastSnap := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": lastSnapJob.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": lastSnapJob.Name,
					"workloadUID":  string(lastSnapJob.UID),
					"logicalKey":   "default/" + lastSnapJob.Name,
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-existing-1",
				},
			},
		}
		smInProg := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": inProgJob.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": inProgJob.Name,
					"workloadUID":  string(inProgJob.UID),
					"logicalKey":   "default/" + inProgJob.Name,
				},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": "snap-inflight-1",
				},
			},
		}

		cs := k8sfake.NewSimpleClientset(lastSnapJob, inProgJob, brandNewJob, mkJob)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smLastSnap, smInProg)
		ctrl := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			gcsClient:            gcsCli,
			stateBucketExplicit:  true,
			localBucket:          "cpu-mk-bkt",
			storageURI:           "gs://cpu-mk-bkt/hibernaut",
			cpuAgentNodeSelector: cpuSel,
			// 0 Ready CPU nodes in cache!
			nodeLister:         corev1listers.NewNodeLister(makeNodeIndexer()),
			nodeInformerSynced: func() bool { return true },
			log:                logr.Discard(),
		}
		ctrl.informersSynced.Store(true)

		// #17 H1: Existing CRs with lastSnapshotID or inProgressSnapshotID MUST be admitted for warm restore even with 0 Ready CPU nodes.
		for _, tc := range []struct {
			name string
			pod  *corev1.Pod
		}{
			{"existing_lastSnapshotID", lastSnapPod},
			{"existing_inProgressSnapshotID", inProgPod},
		} {
			raw, _ := json.Marshal(tc.pod)
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed || strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
				t.Fatalf("#17 H1 violation (%s): expected warm continuation admission with 0 Ready CPU nodes, allowed=%v patch=%s", tc.name, resp.Allowed, string(resp.Patch))
			}
		}

		// #17 H2: Brand-new 0-GPU Pod with no checkpoint during 0-Ready-node outage MUST bypass with 0 CR created.
		rawNew, _ := json.Marshal(brandNewPod)
		newResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawNew}})
		if !newResp.Allowed || !strings.Contains(string(newResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("#17 H2 violation: expected brand-new 0-GPU pod bypassed with 0 Ready CPU nodes, allowed=%v patch=%s", newResp.Allowed, string(newResp.Patch))
		}
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, brandNewJob.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("#17 H2 violation: webhook must not create orphan CR for brand-new bypassed 0-GPU pod, err=%v", err)
		}

		// A2: MultiKueue 0-GPU Pod with committed GCS checkpoint during 0-Ready-node outage MUST hydrate CR and admit for warm restore!
		rawMK, _ := json.Marshal(mkPod)
		mkResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawMK}})
		if !mkResp.Allowed || strings.Contains(string(mkResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("A2 violation: hydrated MultiKueue 0-GPU pod must be admitted for warm restore with 0 Ready CPU nodes, allowed=%v patch=%s", mkResp.Allowed, string(mkResp.Patch))
		}
		mkSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, mkJob.Name, metav1.GetOptions{})
		if err != nil || mkSM == nil {
			t.Fatalf("A2 violation: expected hydrated Hibernaut CR created for mk-cpu-cont, err=%v", err)
		}
		if gotSnap, _, _ := unstructured.NestedString(mkSM.Object, "status", "lastSnapshotID"); gotSnap != savedSnap {
			t.Fatalf("A2 violation: expected hydrated lastSnapshotID=%q, got %q", savedSnap, gotSnap)
		}
		if !strings.Contains(string(mkResp.Patch), savedSnap) {
			t.Fatalf("A2 violation: expected restore-from patch carrying %q, got %s", savedSnap, string(mkResp.Patch))
		}

		// Reconcile pass during 0-Ready-node outage:
		// - brand-new-0nodes MUST NOT create an orphan CR (and emits CPUOnlyUnsupported Warning Event).
		// - existing CRs (cont-lastsnap, cont-inprog, mk-cpu-cont) MUST remain GC-retained (ZERO deletions).
		// - Also delete mk-cpu-cont CR and confirm reconcileWorkloads alone re-hydrates it from GCS!
		_ = dyn.Resource(hibernautGVR).Namespace("default").Delete(ctx, mkJob.Name, metav1.DeleteOptions{})
		ctrl.reconcileWorkloads(ctx)

		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, brandNewJob.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("#17 H2 violation: reconcileWorkloads created orphan CR for brand-new-0nodes, err=%v", err)
		}
		rehydratedMK, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, mkJob.Name, metav1.GetOptions{})
		if err != nil || rehydratedMK == nil {
			t.Fatalf("A2 violation: reconcileWorkloads failed to hydrate mk-cpu-cont during 0-Ready-node outage, err=%v", err)
		}
		for _, keepName := range []string{lastSnapJob.Name, inProgJob.Name, mkJob.Name} {
			keptSM, gErr := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, keepName, metav1.GetOptions{})
			if gErr != nil || keptSM == nil {
				t.Fatalf("GC violation: existing CR %s was deleted during 0-Ready-node outage (err=%v)", keepName, gErr)
			}
			if live, lErr := ctrl.isMigrationDesiredLiveInAPIServer(ctx, keptSM); lErr != nil || !live {
				t.Fatalf("GC violation: isMigrationDesiredLiveInAPIServer(%s) = (%v, %v), want (true, nil)", keepName, live, lErr)
			}
		}
		evList, _ := cs.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		sawCPUUnsupportedEvent := false
		for _, ev := range evList.Items {
			if ev.Reason == workload.EventReasonCPUOnlyUnsupported && ev.InvolvedObject.Name == brandNewJob.Name {
				sawCPUUnsupportedEvent = true
			}
		}
		if !sawCPUUnsupportedEvent {
			t.Fatalf("expected CPUOnlyUnsupported Warning Event for brand-new-0nodes, got events: %+v", evList.Items)
		}
	})

	t.Run("U4b_HA_source_machine_family_persistence_anti_overwrite_failover_and_clear", func(t *testing.T) {
		e2Intel1 := makeNode("e2-intel-1", "e2", map[string]string{"hibernaut-enabled": "true"}, nil)
		e2AMD1 := makeNode("e2-amd-1", "e2", map[string]string{"hibernaut-enabled": "true"}, nil)
		n2Node := makeNode("n2-node-1", "n2", map[string]string{"hibernaut-enabled": "true"}, nil)

		cpuSpec := corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		}
		job, restorePodTemplate := makeJobAndPod("ha-family-job", cpuSpec, nil)
		runningPod := restorePodTemplate.DeepCopy()
		runningPod.Name = "ha-family-job-orig"
		runningPod.UID = "uid-orig"
		runningPod.Spec.NodeName = "e2-intel-1"
		runningPod.Status.Phase = corev1.PodRunning

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": job.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": job.Name,
					"workloadUID":  string(job.UID),
					"logicalKey":   "default/" + job.Name,
				},
				"status": map[string]interface{}{"phase": "Running"},
			},
		}

		cs := k8sfake.NewSimpleClientset(job, runningPod, e2Intel1, e2AMD1, n2Node)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		leader := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(e2Intel1, e2AMD1, n2Node)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		leader.informersSynced.Store(true)
		leader.recordNodeMachineFamily(e2Intel1)

		// 1. Leader persists hibernaut.gke.io/source-machine-family=e2 on CR via Update (never Patch).
		dyn.ClearActions()
		_ = leader.syncScheduledTargetNode(ctx, sm, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		var metaUpdates, patchCalls int
		for _, act := range dyn.Actions() {
			if act.GetResource().Resource == "hibernauts" && act.GetSubresource() == "" {
				switch act.GetVerb() {
				case "update":
					metaUpdates++
				case "patch":
					patchCalls++
				}
			}
		}
		if patchCalls != 0 || metaUpdates == 0 {
			t.Fatalf("expected metadata Update(s) and 0 Patch calls on hibernauts, got updates=%d patches=%d", metaUpdates, patchCalls)
		}
		persistedSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if got := persistedSM.GetAnnotations()[workload.AnnotationSourceMachineFamily]; got != "e2" {
			t.Fatalf("expected CR annotation %s=e2, got %q", workload.AnnotationSourceMachineFamily, got)
		}

		// 2. Second syncScheduledTargetNode with unchanged family MUST issue ZERO metadata Updates.
		dyn.ClearActions()
		_ = leader.syncScheduledTargetNode(ctx, persistedSM, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		for _, act := range dyn.Actions() {
			if act.GetResource().Resource == "hibernauts" && act.GetSubresource() == "" && act.GetVerb() == "update" {
				t.Fatalf("expected 0 redundant metadata Updates when source-machine-family unchanged, got %+v", act)
			}
		}

		// 3. Anti-overwrite guard: during restore retries (restoreInterruptions > 0) or unrestored placeholder on n2-node-1,
		//    source-machine-family MUST remain "e2" (never clobbered to "n2").
		placeholderPod := runningPod.DeepCopy()
		placeholderPod.Name = "ha-family-job-r1"
		placeholderPod.UID = "uid-r1"
		placeholderPod.Spec.NodeName = "n2-node-1"
		placeholderPod.Annotations = map[string]string{"hibernaut.gke.io/restore-from": "snap-e2-1"}
		_ = cs.CoreV1().Pods("default").Delete(ctx, runningPod.Name, metav1.DeleteOptions{})
		_, _ = cs.CoreV1().Pods("default").Create(ctx, placeholderPod, metav1.CreateOptions{})
		_ = unstructured.SetNestedField(persistedSM.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(persistedSM.Object, "snap-e2-1", "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(persistedSM.Object, int64(2), "status", "restoreInterruptions")
		persistedSM, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, persistedSM, metav1.UpdateOptions{})
		leader.recordNodeMachineFamily(n2Node)
		_ = leader.syncScheduledTargetNode(ctx, persistedSM, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		afterRetrySM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if got := afterRetrySM.GetAnnotations()[workload.AnnotationSourceMachineFamily]; got != "e2" {
			t.Fatalf("expected source-machine-family=e2 preserved during restoreInterruptions>0 / placeholder, got %q", got)
		}

		// 4. Standby replica failover: completely empty in-memory maps AND source node e2-intel-1 deleted from cluster.
		//    Webhook MUST still inject soft machine-family=e2 Weight 90 from CR annotation!
		_ = cs.CoreV1().Pods("default").Delete(ctx, placeholderPod.Name, metav1.DeleteOptions{})
		_ = unstructured.SetNestedField(afterRetrySM.Object, "", "status", "preemptedNode")
		_ = unstructured.SetNestedField(afterRetrySM.Object, "", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, afterRetrySM, metav1.UpdateOptions{})

		standby := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(makeNodeIndexer(e2AMD1, n2Node)),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		standby.informersSynced.Store(true)
		rawR2, _ := json.Marshal(restorePodTemplate)
		r2Resp := standby.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawR2}})
		if !r2Resp.Allowed {
			t.Fatalf("standby mutatePod denied: %+v", r2Resp.Result)
		}
		aff := extractAffinity(t, r2Resp.Patch)
		if aff == nil || aff.NodeAffinity == nil {
			t.Fatalf("expected nodeAffinity on standby restore, patch=%s", string(r2Resp.Patch))
		}
		foundE2 := false
		for _, term := range aff.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
			for _, expr := range term.Preference.MatchExpressions {
				if expr.Key == workload.LabelMachineFamily && expr.Operator == corev1.NodeSelectorOpIn && slices.Equal(expr.Values, []string{"e2"}) && term.Weight == workload.PreferredSourceMachineFamilyWeight {
					foundE2 = true
				}
			}
		}
		if !foundE2 {
			t.Fatalf("U4b violation: standby replica with empty memory must read source-machine-family=e2 from CR annotation, got %+v", aff.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution)
		}

		// 5. Cold start clears stale source-machine-family annotation from CR.
		coldSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		_ = unstructured.SetNestedField(coldSM.Object, "Migrating (ColdRestart)", "status", "phase")
		_ = unstructured.SetNestedField(coldSM.Object, "snap-e2-1", "status", "exhaustedSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, coldSM, metav1.UpdateOptions{})
		rawCold, _ := json.Marshal(restorePodTemplate)
		coldResp := standby.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawCold}})
		if !coldResp.Allowed {
			t.Fatalf("cold restart mutatePod denied: %+v", coldResp.Result)
		}
		afterColdSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if got := afterColdSM.GetAnnotations()[workload.AnnotationSourceMachineFamily]; got != "" {
			t.Fatalf("expected cold start to clear source-machine-family CR annotation, got %q", got)
		}

		// 6. Terminal phase clears stale annotation on syncScheduledTargetNode (and issues 0 updates once cleared).
		afterColdSM.SetAnnotations(map[string]string{workload.AnnotationSourceMachineFamily: "e2"})
		afterColdSM, _ = dyn.Resource(hibernautGVR).Namespace("default").Update(ctx, afterColdSM, metav1.UpdateOptions{})
		_ = unstructured.SetNestedField(afterColdSM.Object, "Completed", "status", "phase")
		afterColdSM, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, afterColdSM, metav1.UpdateOptions{})
		_ = leader.syncScheduledTargetNode(ctx, afterColdSM, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		termSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, job.Name, metav1.GetOptions{})
		if got := termSM.GetAnnotations()[workload.AnnotationSourceMachineFamily]; got != "" {
			t.Fatalf("expected terminal Completed phase to clear source-machine-family CR annotation, got %q", got)
		}
		dyn.ClearActions()
		_ = leader.syncScheduledTargetNode(ctx, termSM, desiredMigration{Namespace: "default", Name: job.Name, WorkloadKind: workload.KindJob})
		for _, act := range dyn.Actions() {
			if act.GetVerb() == "update" {
				t.Fatalf("expected 0 updates on terminal CR once source-machine-family already cleared, got %+v", act)
			}
		}
	})
}

func TestCycle2IneligibleComputeClassStaticBypassAndNilLookupPreservation(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	cpuSel := map[string]string{"hibernaut-enabled": "true"}

	makeJobAndPod := func(name, ccName string, extraLabels map[string]string) (*batchv1.Job, *corev1.Pod) {
		lbls := map[string]string{labelEnabled: "true"}
		for k, v := range extraLabels {
			lbls[k] = v
		}
		podLbls := map[string]string{
			labelEnabled:                   "true",
			"batch.kubernetes.io/job-name": name,
		}
		for k, v := range extraLabels {
			podLbls[k] = v
		}
		spec := corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			NodeSelector:  map[string]string{"cloud.google.com/compute-class": ccName},
			Containers:    []corev1.Container{{Name: "worker", Image: "python:3.12", Command: []string{"python3", "train.py"}}},
		}
		uid := types.UID("uid-" + name)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: uid, Labels: lbls},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Template:    corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: lbls}, Spec: spec},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name + "-0",
				Namespace: "default",
				Labels:    podLbls,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: name, UID: uid, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: spec,
		}
		return job, pod
	}

	t.Run("fetched_ineligible_GPU_and_ARM64_ComputeClass_bypasses_statically_with_zero_GCS_reads_even_with_existing_CR_or_WorkloadState", func(t *testing.T) {
		gpuCC := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "cloud.google.com/v1",
				"kind":       "ComputeClass",
				"metadata":   map[string]interface{}{"name": "hibernaut-spot-l4"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
					"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
					"priorities":           []interface{}{map[string]interface{}{"gpu": map[string]interface{}{"type": "nvidia-l4", "count": int64(1)}}},
				},
			},
		}
		armCC := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "cloud.google.com/v1",
				"kind":       "ComputeClass",
				"metadata":   map[string]interface{}{"name": "arm64-c4a"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
					"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
					"priorities":           []interface{}{map[string]interface{}{"machineFamily": "c4a"}},
				},
			},
		}

		// 1. First launch against a counting GCS server that returns 503 if ever hit:
		//    must bypass immediately with 0 GCS requests and 0 hibernauts Gets/Creates.
		var gcsHits atomic.Int32
		gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gcsHits.Add(1)
			http.Error(w, "unexpected GCS call on statically ineligible ComputeClass", http.StatusServiceUnavailable)
		}))
		t.Cleanup(gcsSrv.Close)
		countingGCS := gcsstore.NewClient("cc-bkt", "hibernaut")
		countingGCS.BaseURL = gcsSrv.URL
		countingGCS.NamespaceIsolation = true
		countingGCS.RetryMaxAttempts = 1

		firstJob, firstPod := makeJobAndPod("cpu-on-gpu-cc-first", "hibernaut-spot-l4", nil)
		cs1 := k8sfake.NewSimpleClientset(firstJob)
		dyn1 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, gpuCC, armCC)
		ctrl1 := &Controller{
			clientset:            cs1,
			webhookClientset:     cs1,
			dynClient:            dyn1,
			webhookDynClient:     dyn1,
			gcsClient:            countingGCS,
			stateBucketExplicit:  true,
			localBucket:          "cc-bkt",
			storageURI:           "gs://cc-bkt/hibernaut",
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl1.informersSynced.Store(true)

		dyn1.ClearActions()
		rawFirst, _ := json.Marshal(firstPod)
		respFirst := ctrl1.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawFirst}})
		if !respFirst.Allowed || !strings.Contains(string(respFirst.Patch), workload.AnnotationBypassed) {
			t.Fatalf("first launch on ineligible GPU CC: expected clean bypass, allowed=%v patch=%s", respFirst.Allowed, string(respFirst.Patch))
		}
		if gcsHits.Load() != 0 {
			t.Fatalf("expected 0 GCS RPCs on first launch of ineligible GPU CC, got %d", gcsHits.Load())
		}
		for _, act := range dyn1.Actions() {
			if act.GetResource().Resource == "hibernauts" {
				t.Fatalf("expected 0 hibernauts API calls on statically ineligible CC first launch, got %+v", act)
			}
		}

		// 2. Existing active owner-matched CR with lastSnapshotID != "" on ARM64 ComputeClass:
		//    must STILL bypass immediately (never inject non-CC amd64/hibernaut-enabled affinity).
		contJob, contPod := makeJobAndPod("cpu-on-arm-cc-cont", "arm64-c4a", nil)
		existingSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": contJob.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": contJob.Name,
					"workloadUID":  string(contJob.UID),
					"logicalKey":   "default/" + contJob.Name,
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-arm-1",
				},
			},
		}
		cs2 := k8sfake.NewSimpleClientset(contJob)
		dyn2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, gpuCC, armCC, existingSM)
		ctrl2 := &Controller{
			clientset:            cs2,
			webhookClientset:     cs2,
			dynClient:            dyn2,
			webhookDynClient:     dyn2,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl2.informersSynced.Store(true)

		rawCont, _ := json.Marshal(contPod)
		respCont := ctrl2.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawCont}})
		if !respCont.Allowed || !strings.Contains(string(respCont.Patch), workload.AnnotationBypassed) {
			t.Fatalf("existing CR on fetched ineligible ARM64 CC must bypass cleanly, allowed=%v patch=%s", respCont.Allowed, string(respCont.Patch))
		}
		if strings.Contains(string(respCont.Patch), "restore-from") {
			t.Fatalf("bypassed ARM64 CC pod must not receive restore-from, patch=%s", string(respCont.Patch))
		}

		// 3. Committed GCS WorkloadState on fetched ineligible GPU ComputeClass (MultiKueue / reconcile):
		//    checkZeroGPUNewCRGate must STILL skip CR creation (0 orphan CRs created).
		fakeGCS, _ := newFakeControllerGCS(t, "cc-mk-bkt", "hibernaut")
		fakeGCS.NamespaceIsolation = true
		mkJob, mkPod := makeJobAndPod("cpu-on-gpu-cc-mk", "hibernaut-spot-l4", map[string]string{
			workload.LabelKueuePrebuiltWorkload: "job-cpu-on-gpu-cc-mk",
		})
		savedSnap := workload.FormatShardedSnapshotID("cpu-on-gpu-cc-mk-0", time.Unix(1797000300, 0))
		seedCommittedSnapshotInFakeGCS(t, fakeGCS, "default", savedSnap, "worker")
		if err := fakeGCS.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:           "default/" + mkJob.Name,
			Namespace:            "default",
			WorkloadKind:         workload.KindJob,
			WorkloadName:         mkJob.Name,
			PrebuiltWorkloadName: "job-cpu-on-gpu-cc-mk",
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindJob, &mkPod.Spec),
			ContainerName:        "worker",
			LastSnapshotID:       savedSnap,
			SnapshotBucket:       "cc-mk-bkt",
			Phase:                "Migrating",
			UpdatedAt:            time.Now().UTC(),
		}); err != nil {
			t.Fatalf("SaveWorkloadState: %v", err)
		}
		cs3 := k8sfake.NewSimpleClientset(mkJob)
		dyn3 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, gpuCC, armCC)
		ctrl3 := &Controller{
			clientset:            cs3,
			webhookClientset:     cs3,
			dynClient:            dyn3,
			webhookDynClient:     dyn3,
			gcsClient:            fakeGCS,
			stateBucketExplicit:  true,
			localBucket:          "cc-mk-bkt",
			storageURI:           "gs://cc-mk-bkt/hibernaut",
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl3.informersSynced.Store(true)

		ctrl3.reconcileWorkloads(ctx)
		if _, err := dyn3.Resource(hibernautGVR).Namespace("default").Get(ctx, mkJob.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("reconcileWorkloads must not create CR for fetched ineligible GPU CC even with WorkloadState, err=%v", err)
		}
	})

	t.Run("nil_ComputeClass_lookup_preserves_active_continuation_warm_restore_and_bypasses_brand_new_pod", func(t *testing.T) {
		// Simulate standby transient ComputeClass lookup failure (returning error -> ccObj == nil).
		contJob, contPod := makeJobAndPod("cpu-cc-transient-cont", "hibernaut-spot-cpu", nil)
		newJob, newPod := makeJobAndPod("cpu-cc-transient-new", "hibernaut-spot-cpu", nil)
		existingSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": contJob.Name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": contJob.Name,
					"workloadUID":  string(contJob.UID),
					"logicalKey":   "default/" + contJob.Name,
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-cc-cont-1",
				},
			},
		}
		cs := k8sfake.NewSimpleClientset(contJob, newJob)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, existingSM)
		dyn.PrependReactor("get", "computeclasses", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("transient apiserver timeout")
		})
		ctrl := &Controller{
			clientset:            cs,
			webhookClientset:     cs,
			dynClient:            dyn,
			webhookDynClient:     dyn,
			cpuAgentNodeSelector: cpuSel,
			nodeLister:           corev1listers.NewNodeLister(cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})),
			nodeInformerSynced:   func() bool { return true },
			log:                  logr.Discard(),
		}
		ctrl.informersSynced.Store(true)

		// Active continuation Pod with lastSnapshotID MUST preserve warm restore when CC lookup returns nil.
		rawCont, _ := json.Marshal(contPod)
		respCont := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawCont}})
		if !respCont.Allowed || strings.Contains(string(respCont.Patch), workload.AnnotationBypassed) || !strings.Contains(string(respCont.Patch), "snap-cc-cont-1") {
			t.Fatalf("transient nil CC lookup must preserve active continuation warm restore, allowed=%v patch=%s", respCont.Allowed, string(respCont.Patch))
		}

		// Brand-new Pod with no CR and no checkpoint still bypasses cleanly with 0 CR created.
		rawNew, _ := json.Marshal(newPod)
		respNew := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawNew}})
		if !respNew.Allowed || !strings.Contains(string(respNew.Patch), workload.AnnotationBypassed) {
			t.Fatalf("brand-new Pod with nil CC lookup must bypass cleanly, allowed=%v patch=%s", respNew.Allowed, string(respNew.Patch))
		}
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, newJob.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected 0 orphan CR created for brand-new Pod on nil CC lookup, err=%v", err)
		}
	})
}

func TestCycle2SyncScheduledTargetNodeRVConcurrencyGuard(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	nodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-a",
			Labels: map[string]string{
				"kubernetes.io/hostname":    "node-a",
				"kubernetes.io/arch":        "amd64",
				"kubernetes.io/os":          "linux",
				"hibernaut-enabled":         "true",
				workload.LabelMachineFamily: "e2",
			},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	nodeB := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-b",
			Labels: map[string]string{
				"kubernetes.io/hostname":    "node-b",
				"kubernetes.io/arch":        "amd64",
				"kubernetes.io/os":          "linux",
				"hibernaut-enabled":         "true",
				workload.LabelMachineFamily: "n2",
			},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	podA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rv-job-0",
			Namespace: "default",
			UID:       "uid-rv-pod-a",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "rv-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "rv-job", UID: "uid-rv-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "worker", Image: "python:3.12"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// Simulate an RV-enforcing apiserver:
	// - staleSM snapshot held by reconcile is RV=1 (currentNode="node-x", targetNode="").
	// - live apiserver object already advanced to RV=2 by an agent setting currentNode="node-b".
	// syncScheduledTargetNode MUST attempt UpdateStatus with RV=1 -> rejected 409 Conflict ->
	// NEVER bump RV via metadata persist first and NEVER overwrite live currentNode="node-b" with "".
	staleSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":            "rv-job",
				"namespace":       "default",
				"resourceVersion": "1",
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "rv-job",
				"logicalKey":   "default/rv-job",
			},
			"status": map[string]interface{}{
				"phase":       "Running",
				"currentNode": "node-x",
				"targetNode":  "",
			},
		},
	}
	liveSM := staleSM.DeepCopy()
	liveSM.SetResourceVersion("2")
	_ = unstructured.SetNestedField(liveSM.Object, "node-b", "status", "currentNode")

	cs := k8sfake.NewSimpleClientset(nodeA, nodeB, podA)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, liveSM)

	var rvMu sync.Mutex
	curRV := 2
	var conflictCount atomic.Int32
	dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction)
		uObj := upd.GetObject().(*unstructured.Unstructured)
		rvMu.Lock()
		defer rvMu.Unlock()
		wantRV := fmt.Sprintf("%d", curRV)
		if uObj.GetResourceVersion() != wantRV {
			conflictCount.Add(1)
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, uObj.GetName(), fmt.Errorf("stale resourceVersion %q != %q", uObj.GetResourceVersion(), wantRV))
		}
		curRV++
		uObj.SetResourceVersion(fmt.Sprintf("%d", curRV))
		return false, nil, nil
	})

	nodeIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	_ = nodeIdx.Add(nodeA)
	_ = nodeIdx.Add(nodeB)
	ctrl := &Controller{
		clientset:            cs,
		webhookClientset:     cs,
		dynClient:            dyn,
		webhookDynClient:     dyn,
		cpuAgentNodeSelector: map[string]string{"hibernaut-enabled": "true"},
		nodeLister:           corev1listers.NewNodeLister(nodeIdx),
		nodeInformerSynced:   func() bool { return true },
		log:                  logr.Discard(),
	}
	ctrl.informersSynced.Store(true)
	ctrl.recordNodeMachineFamily(nodeA)
	ctrl.recordNodeMachineFamily(nodeB)

	_ = ctrl.syncScheduledTargetNode(ctx, staleSM, desiredMigration{Namespace: "default", Name: "rv-job", WorkloadKind: workload.KindJob})

	if conflictCount.Load() == 0 {
		t.Fatal("expected stale UpdateStatus with RV=1 to hit 409 Conflict instead of bypassing optimistic concurrency")
	}
	afterSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "rv-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get hibernaut: %v", err)
	}
	gotCurrent, _, _ := unstructured.NestedString(afterSM.Object, "status", "currentNode")
	if gotCurrent != "node-b" {
		t.Fatalf("concurrent agent status.currentNode=node-b was clobbered to %q", gotCurrent)
	}
	if afterSM.GetResourceVersion() != "2" {
		t.Fatalf("expected live RV to remain 2 after rejected stale sync, got %q", afterSM.GetResourceVersion())
	}
}
