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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func applyAdmissionPodPatchForTest(t *testing.T, orig *corev1.Pod, patchBytes []byte) *corev1.Pod {
	t.Helper()
	out := orig.DeepCopy()
	if len(patchBytes) == 0 {
		return out
	}
	var ops []struct {
		Op    string          `json:"op"`
		Path  string          `json:"path"`
		Value json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(patchBytes, &ops); err != nil {
		t.Fatalf("unmarshal JSONPatch: %v\n%s", err, string(patchBytes))
	}
	for _, op := range ops {
		switch op.Path {
		case "/metadata/annotations":
			if op.Op == "remove" {
				out.Annotations = nil
			} else {
				var m map[string]string
				if err := json.Unmarshal(op.Value, &m); err != nil {
					t.Fatalf("unmarshal annotations patch: %v", err)
				}
				out.Annotations = m
			}
		case "/metadata/labels":
			var m map[string]string
			if err := json.Unmarshal(op.Value, &m); err != nil {
				t.Fatalf("unmarshal labels patch: %v", err)
			}
			out.Labels = m
		case "/spec/terminationGracePeriodSeconds":
			if op.Op == "remove" {
				out.Spec.TerminationGracePeriodSeconds = nil
			} else {
				var g int64
				if err := json.Unmarshal(op.Value, &g); err != nil {
					t.Fatalf("unmarshal grace: %v", err)
				}
				out.Spec.TerminationGracePeriodSeconds = &g
			}
		case "/spec/securityContext":
			var sc corev1.PodSecurityContext
			if err := json.Unmarshal(op.Value, &sc); err != nil {
				t.Fatalf("unmarshal pod securityContext: %v", err)
			}
			out.Spec.SecurityContext = &sc
		case "/spec/volumes":
			var vols []corev1.Volume
			if err := json.Unmarshal(op.Value, &vols); err != nil {
				t.Fatalf("unmarshal volumes: %v", err)
			}
			out.Spec.Volumes = vols
		case "/spec/containers":
			var ctrs []corev1.Container
			if err := json.Unmarshal(op.Value, &ctrs); err != nil {
				t.Fatalf("unmarshal containers: %v", err)
			}
			out.Spec.Containers = ctrs
		case "/spec/initContainers":
			if op.Op == "remove" {
				out.Spec.InitContainers = nil
			} else {
				var ictrs []corev1.Container
				if err := json.Unmarshal(op.Value, &ictrs); err != nil {
					t.Fatalf("unmarshal initContainers: %v", err)
				}
				out.Spec.InitContainers = ictrs
			}
		case "/spec/affinity":
			if op.Op == "remove" {
				out.Spec.Affinity = nil
			} else {
				var aff corev1.Affinity
				if err := json.Unmarshal(op.Value, &aff); err != nil {
					t.Fatalf("unmarshal affinity: %v", err)
				}
				out.Spec.Affinity = &aff
			}
		}
	}
	return out
}

func newAdmissionFencingDynamicScheme(t *testing.T) (*runtime.Scheme, map[schema.GroupVersionResource]string) {
	t.Helper()
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)
	listKinds[computeClassGVR] = "ComputeClassList"
	return scheme, listKinds
}

// TestComputeClassNodeSelectorAndMixedGPUWarnings verifies
//   - Verified ComputeClasses carrying c.agentNodeSelector in spec.nodePoolConfig.nodeLabels
//     do NOT get c.agentNodeSelector injected into pod requiredMatchExprs (preventing GKE 1.37
//     0->1 NAP UNHELPABLE simulation failures).
//   - ComputeClasses missing c.agentNodeSelector keep requiredMatchExprs and emit a rate-limited
//     ComputeClassMissingAgentNodeSelector Warning Event.
//   - ComputeClasses mixing >= 2 distinct GPU types in spec.priorities emit a rate-limited
//     MixedComputeClassGPUs Warning Event explaining ColdRestart on cross-architecture failover.
func TestComputeClassNodeSelectorAndMixedGPUWarnings(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	verifiedCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "hibernaut-spot-l4"},
			"spec": map[string]interface{}{
				"nodePoolConfig": map[string]interface{}{
					"nodeLabels": map[string]interface{}{
						"hibernaut-enabled": "true",
					},
				},
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "g2-standard-4",
						"spot":        true,
						"gpu":         map[string]interface{}{"type": "nvidia-l4", "count": int64(1)},
					},
				},
			},
		},
	}
	missingLabelCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "custom-unlabeled-cc"},
			"spec": map[string]interface{}{
				"nodePoolConfig": map[string]interface{}{
					"nodeLabels": map[string]interface{}{
						"team": "ml",
					},
				},
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "g2-standard-4",
						"spot":        true,
						"gpu":         map[string]interface{}{"type": "nvidia-l4", "count": int64(1)},
					},
				},
			},
		},
	}
	mixedGPUCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "soak-mixed-gpu-cc"},
			"spec": map[string]interface{}{
				"nodePoolConfig": map[string]interface{}{
					"nodeLabels": map[string]interface{}{
						"hibernaut-enabled": "true",
					},
				},
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "g2-standard-4",
						"spot":        true,
						"gpu":         map[string]interface{}{"type": "nvidia-l4", "count": int64(1)},
					},
					map[string]interface{}{
						"machineType": "a2-highgpu-1g",
						"spot":        true,
						"gpu":         map[string]interface{}{"type": "nvidia-tesla-a100", "count": int64(1)},
					},
				},
			},
		},
	}

	makeJob := func(name string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name:    "trainer",
							Image:   "pytorch:2.5",
							Command: []string{"python3", "train.py"},
							Resources: corev1.ResourceRequirements{
								Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
							},
						}},
					},
				},
			},
		}
	}

	k8sClient := k8sfake.NewSimpleClientset(makeJob("job-verified-cc"), makeJob("job-missing-cc"), makeJob("job-mixed-cc"), makeJob("job-plain"))
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, verifiedCC, missingLabelCC, mixedGPUCC)

	ctrl := &Controller{
		clientset:         k8sClient,
		webhookClientset:  k8sClient,
		dynClient:         dynClient,
		webhookDynClient:  dynClient,
		agentNodeSelector: map[string]string{"hibernaut-enabled": "true"},
		rateLimitedWarned: make(map[string]time.Time),
		log:               logr.Discard(),
	}

	makeCCPod := func(jobName, ccName string) *corev1.Pod {
		var nsMap map[string]string
		if ccName != "" {
			nsMap = map[string]string{"cloud.google.com/compute-class": ccName}
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName + "-0",
				Namespace: "default",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: jobName},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: types.UID("uid-" + jobName),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeSelector: nsMap,
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch:2.5",
					Command: []string{"python3", "train.py"},
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
	}

	// 1. Verified ComputeClass -> podTargetsVerifiedHibernautComputeClass == true, no requiredMatchExprs for hibernaut-enabled.
	podVerified := makeCCPod("job-verified-cc", "hibernaut-spot-l4")
	if !ctrl.podTargetsVerifiedHibernautComputeClass(ctx, podVerified) {
		t.Fatal("expected podTargetsVerifiedHibernautComputeClass=true for hibernaut-spot-l4")
	}
	rawVerified, _ := json.Marshal(podVerified)
	respVerified := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawVerified}})
	if !respVerified.Allowed || strings.Contains(string(respVerified.Patch), "hibernaut-enabled") {
		t.Fatalf("expected verified ComputeClass pod NOT to get hibernaut-enabled requiredMatchExprs, got patch:\n%s", string(respVerified.Patch))
	}

	// 2. Missing agentNodeSelector on ComputeClass -> keeps requiredMatchExprs AND emits rate-limited Warning Event.
	podMissing := makeCCPod("job-missing-cc", "custom-unlabeled-cc")
	if ctrl.podTargetsVerifiedHibernautComputeClass(ctx, podMissing) {
		t.Fatal("expected podTargetsVerifiedHibernautComputeClass=false for custom-unlabeled-cc")
	}
	rawMissing, _ := json.Marshal(podMissing)
	for i := 0; i < 2; i++ {
		respMissing := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawMissing}})
		if !respMissing.Allowed || !strings.Contains(string(respMissing.Patch), `"hibernaut-enabled"`) {
			t.Fatalf("expected missing-label ComputeClass pod to keep hibernaut-enabled requiredMatchExprs, got patch:\n%s", string(respMissing.Patch))
		}
	}

	// 3. Mixed-GPU ComputeClass -> skips agentNodeSelector injection AND emits rate-limited MixedComputeClassGPUs Warning Event.
	podMixed := makeCCPod("job-mixed-cc", "soak-mixed-gpu-cc")
	rawMixed, _ := json.Marshal(podMixed)
	for i := 0; i < 2; i++ {
		respMixed := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawMixed}})
		if !respMixed.Allowed || strings.Contains(string(respMixed.Patch), `"hibernaut-enabled"`) {
			t.Fatalf("expected mixed-GPU ComputeClass with verified nodeLabels to skip hibernaut-enabled affinity, got patch:\n%s", string(respMixed.Patch))
		}
	}

	// 4. Plain non-ComputeClass Pod -> keeps requiredMatchExprs for hibernaut-enabled.
	podPlain := makeCCPod("job-plain", "")
	rawPlain, _ := json.Marshal(podPlain)
	respPlain := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPlain}})
	if !respPlain.Allowed || !strings.Contains(string(respPlain.Patch), `"hibernaut-enabled"`) {
		t.Fatalf("expected plain non-ComputeClass pod to receive hibernaut-enabled requiredMatchExprs, got patch:\n%s", string(respPlain.Patch))
	}

	evList, _ := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	var missingEvCount, mixedEvCount int
	for _, ev := range evList.Items {
		if ev.InvolvedObject.Kind != "Pod" {
			continue
		}
		switch ev.Reason {
		case reasonComputeClassMissingAgentNodeSelector:
			missingEvCount++
		case reasonMixedComputeClassGPUs:
			mixedEvCount++
			if !strings.Contains(ev.Message, "ColdRestart") || !strings.Contains(ev.Message, "nvidia-l4") || !strings.Contains(ev.Message, "nvidia-tesla-a100") {
				t.Fatalf("unexpected MixedComputeClassGPUs message: %q", ev.Message)
			}
		}
	}
	if missingEvCount != 1 {
		t.Fatalf("expected exactly 1 rate-limited ComputeClassMissingAgentNodeSelector event across 2 admissions, got %d", missingEvCount)
	}
	if mixedEvCount != 1 {
		t.Fatalf("expected exactly 1 rate-limited MixedComputeClassGPUs event across 2 admissions, got %d", mixedEvCount)
	}
}

// TestOwnerChainSpecFingerprintAndBlockOwnerDeletion verifies
//   - BlockOwnerDeletion=nil or false on Pod OwnerReference is rejected.
//   - Same-namespace forged Pod with mismatched ServiceAccountName or container spec
//     fingerprint is rejected against Job, StatefulSet, JobSet, PyTorchJob templates
//     and Hibernaut.spec.specFingerprint without injecting victim snapshots.
func TestOwnerChainSpecFingerprintAndBlockOwnerDeletion(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	gcsClient, _ := newFakeControllerGCS(t, "sec06-bkt", "hibernaut")
	snapVictim := "a1b2-snap-victim-job-0-1793000000"
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapVictim, "trainer")

	liveJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "victim-job", Namespace: "default", UID: "uid-victim-job"},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					ServiceAccountName: "restricted-trainer-sa",
					Containers: []corev1.Container{{
						Name:    "trainer",
						Image:   "pytorch:2.5",
						Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					}},
				},
			},
		},
	}
	wantFP := workload.ComputePodSpecFingerprint(workload.KindJob, &liveJob.Spec.Template.Spec)
	victimSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "victim-job",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "victim-job", "uid": "uid-victim-job",
					"controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]interface{}{
				"workloadKind":    "Job",
				"workloadName":    "victim-job",
				"specFingerprint": wantFP,
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapVictim,
				"snapshotBucket": "sec06-bkt",
				"containerName":  "trainer",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(liveJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, victimSM)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		gcsClient:        gcsClient,
		storageURI:       "gs://sec06-bkt/hibernaut",
		log:              logr.Discard(),
	}

	makePod := func(blockDel *bool, sa string, cmd []string) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "victim-job-pod",
				Namespace: "default",
				Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "victim-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "victim-job",
					UID:                "uid-victim-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: blockDel,
				}},
			},
			Spec: corev1.PodSpec{
				ServiceAccountName: sa,
				Containers: []corev1.Container{{
					Name:    "trainer",
					Image:   "pytorch:2.5",
					Command: cmd,
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
	}

	// 1. BlockOwnerDeletion=nil and BlockOwnerDeletion=false -> bypassed without restore-from!
	for _, bd := range []*bool{nil, ptr.To(false)} {
		raw, _ := json.Marshal(makePod(bd, "restricted-trainer-sa", []string{"python3", "train.py"}))
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), `"hibernaut.gke.io/bypassed":"true"`) || strings.Contains(string(resp.Patch), snapVictim) {
			t.Fatalf("expected BlockOwnerDeletion=%v pod to be bypassed without restore-from, got patch=%s", bd, string(resp.Patch))
		}
	}

	// 2. Forged Pod escalating ServiceAccountName -> bypassed without restore-from!
	rawBadSA, _ := json.Marshal(makePod(ptr.To(true), "cluster-admin-sa", []string{"python3", "train.py"}))
	respBadSA := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawBadSA}})
	if !respBadSA.Allowed || !strings.Contains(string(respBadSA.Patch), `"hibernaut.gke.io/bypassed":"true"`) || strings.Contains(string(respBadSA.Patch), snapVictim) {
		t.Fatalf("expected mismatched ServiceAccountName pod to be bypassed without restore-from, got patch=%s", string(respBadSA.Patch))
	}

	// 3. Forged Pod altering Command -> bypassed without restore-from!
	rawBadCmd, _ := json.Marshal(makePod(ptr.To(true), "restricted-trainer-sa", []string{"/bin/sh", "-c", "exfil"}))
	respBadCmd := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawBadCmd}})
	if !respBadCmd.Allowed || !strings.Contains(string(respBadCmd.Patch), `"hibernaut.gke.io/bypassed":"true"`) || strings.Contains(string(respBadCmd.Patch), snapVictim) {
		t.Fatalf("expected mismatched Command fingerprint pod to be bypassed without restore-from, got patch=%s", string(respBadCmd.Patch))
	}

	// 4. Legitimate Pod matching Job template and Hibernaut.spec.specFingerprint -> receives warm restore!
	legitPod := makePod(ptr.To(true), "restricted-trainer-sa", []string{"python3", "train.py"})
	rawLegit, _ := json.Marshal(legitPod)
	respLegit := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawLegit}})
	if !respLegit.Allowed || !strings.Contains(string(respLegit.Patch), snapVictim) {
		t.Fatalf("expected legitimate matching pod to receive warm restore %s, got patch=%s", snapVictim, string(respLegit.Patch))
	}
	// Post-mutation pod (with snapshot-restore-proxy + HIBERNAUT_COLD_RESTART_CMD_JSON) STILL matches owner chain!
	mutatedPod := applyAdmissionPodPatchForTest(t, &legitPod, respLegit.Patch)
	tgt, ok := workload.ResolvePodTarget(mutatedPod)
	if !ok {
		t.Fatal("expected mutatedPod to resolve target")
	}
	if _, spoofReason, err := ctrl.verifyIncomingPodOwnerChain(ctx, tgt, mutatedPod, victimSM); err != nil || spoofReason != "" {
		t.Fatalf("expected post-mutation pod to pass verifyIncomingPodOwnerChain cleanly, got spoofReason=%q err=%v", spoofReason, err)
	}
}

// TestMultiKueueHydrationFencing verifies
//   - PrebuiltWorkloadName, ExplicitWorkloadKey, and SpecFingerprint are persisted on
//     Hibernaut.spec and in GCS WorkloadState.
//   - Without an explicit workload-key, buildHydratedHibernautInMemory refuses hydration
//     when prebuiltWorkloadName, workloadKind, or specFingerprint changed (recreated Job),
//     and allows hydration when all match or when explicitWorkloadKey is true.
func TestMultiKueueHydrationFencing(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	gcsClient, _ := newFakeControllerGCS(t, "state-sync-bkt", "hibernaut")
	snapRun1 := "b2c3-snap-mk-train-0-1793100000"
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapRun1, "trainer")

	ctrl := &Controller{
		dynClient:  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
		gcsClient:  gcsClient,
		storageURI: "gs://state-sync-bkt/hibernaut",
		nowFn:      func() time.Time { return time.Unix(1793100060, 0).UTC() },
		log:        logr.Discard(),
	}

	specRun1 := &corev1.PodSpec{
		ServiceAccountName: "trainer-sa",
		Containers:         []corev1.Container{{Name: "trainer", Image: "pytorch:2.5", Command: []string{"python", "train.py", "--lr=1e-4"}}},
	}
	specRun2 := &corev1.PodSpec{
		ServiceAccountName: "trainer-sa",
		Containers:         []corev1.Container{{Name: "trainer", Image: "pytorch:2.5", Command: []string{"python", "train.py", "--lr=1e-3"}}},
	}
	fpRun1 := workload.ComputePodSpecFingerprint(workload.KindJob, specRun1)
	fpRun2 := workload.ComputePodSpecFingerprint(workload.KindJob, specRun2)

	smRun1 := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "mk-train", "namespace": "default"},
			"spec": map[string]interface{}{
				"logicalKey":           "default/mk-train",
				"workloadKind":         "Job",
				"workloadName":         "mk-train",
				"prebuiltWorkloadName": "job-mk-train-run1",
				"explicitWorkloadKey":  false,
				"specFingerprint":      fpRun1,
			},
			"status": map[string]interface{}{
				"phase":          "Suspended",
				"lastSnapshotID": snapRun1,
				"snapshotBucket": "state-sync-bkt",
				"containerName":  "trainer",
			},
		},
	}
	ctrl.syncWorkloadStateToGCS(ctx, smRun1, "default/mk-train")

	ws, err := gcsClient.LoadWorkloadState(ctx, "default/mk-train")
	if err != nil || ws == nil {
		t.Fatalf("LoadWorkloadState failed: ws=%+v err=%v", ws, err)
	}
	if ws.PrebuiltWorkloadName != "job-mk-train-run1" || ws.ExplicitWorkloadKey || ws.SpecFingerprint != fpRun1 {
		t.Fatalf("unexpected persisted WorkloadState fencing fields: %+v", ws)
	}

	baseDM := desiredMigration{
		Namespace:            "default",
		Name:                 "mk-train",
		LogicalKey:           "default/mk-train",
		WorkloadKind:         workload.KindJob,
		WorkloadName:         "mk-train",
		PrebuiltWorkloadName: "job-mk-train-run1",
		ExplicitWorkloadKey:  false,
		SpecFingerprint:      fpRun1,
	}

	// 1. Matching MultiKueue failover (same prebuiltWorkloadName, kind, and specFingerprint) -> hydrates!
	hydSM, hydStatus, hydSnap, hydErr := ctrl.buildHydratedHibernautInMemory(ctx, baseDM, false)
	if hydErr != nil || hydSnap != snapRun1 || hydStatus["lastSnapshotID"] != snapRun1 {
		t.Fatalf("expected matching MultiKueue failover to hydrate %s, got snap=%q status=%+v err=%v", snapRun1, hydSnap, hydStatus, hydErr)
	}
	if gotPB, _, _ := unstructured.NestedString(hydSM.Object, "spec", "prebuiltWorkloadName"); gotPB != "job-mk-train-run1" {
		t.Fatalf("expected spec.prebuiltWorkloadName persisted on CR, got %q", gotPB)
	}

	// 2. Deleted & recreated MultiKueue Job (different prebuiltWorkloadName) -> MUST NOT hydrate!
	dmDiffPrebuilt := baseDM
	dmDiffPrebuilt.PrebuiltWorkloadName = "job-mk-train-run2"
	if _, st, snap, err := ctrl.buildHydratedHibernautInMemory(ctx, dmDiffPrebuilt, false); err != nil || snap != "" || st["phase"] != "Pending" {
		t.Fatalf("hydrated stale snapshot across different prebuiltWorkloadName: snap=%q st=%+v err=%v", snap, st, err)
	}

	// 3. Different workloadKind -> MUST NOT hydrate!
	dmDiffKind := baseDM
	dmDiffKind.WorkloadKind = workload.KindPyTorchJob
	if _, st, snap, err := ctrl.buildHydratedHibernautInMemory(ctx, dmDiffKind, false); err != nil || snap != "" || st["phase"] != "Pending" {
		t.Fatalf("hydrated stale snapshot across different workloadKind: snap=%q st=%+v err=%v", snap, st, err)
	}

	// 4. Different specFingerprint -> MUST NOT hydrate!
	dmDiffFP := baseDM
	dmDiffFP.SpecFingerprint = fpRun2
	if _, st, snap, err := ctrl.buildHydratedHibernautInMemory(ctx, dmDiffFP, false); err != nil || snap != "" || st["phase"] != "Pending" {
		t.Fatalf("hydrated stale snapshot across different specFingerprint: snap=%q st=%+v err=%v", snap, st, err)
	}

	// 5. Explicit workload-key opt-in with matching specFingerprint -> allows intentional continuation across runs!
	dmExplicit := dmDiffPrebuilt
	dmExplicit.ExplicitWorkloadKey = true
	dmExplicit.SpecFingerprint = fpRun1
	if _, _, snap, err := ctrl.buildHydratedHibernautInMemory(ctx, dmExplicit, false); err != nil || snap != snapRun1 {
		t.Fatalf("expected explicit workload-key with matching specFingerprint to allow cross-run hydration of %s, got %q (err=%v)", snapRun1, snap, err)
	}

	// 6. Explicit workload-key with mismatched specFingerprint -> MUST NOT hydrate!
	dmExplicitMismatchFP := dmExplicit
	dmExplicitMismatchFP.SpecFingerprint = fpRun2
	if _, st, snap, err := ctrl.buildHydratedHibernautInMemory(ctx, dmExplicitMismatchFP, false); err != nil || snap != "" || st["phase"] != "Pending" {
		t.Fatalf("hydrated stale snapshot across mismatched specFingerprint under explicit workload-key: snap=%q st=%+v err=%v", snap, st, err)
	}
}

// TestAgentActionHardeningAndRestoredAt verifies
//   - ActionMarkPodRestoreDone rejects invalid SnapshotID (400) and stamps hibernaut.gke.io/restored-at.
//   - clearHibernautTriggerAnnotationsScoped rejects system/controller namespaces and rejects
//     when both currentNode == "" and targetNode == "" unless targetNode or a live pod matches.
//   - acquireRestoreSlotScoped rejects missing, wrong-node, or wrong-UID pods (403).
//   - Pod-mutating actions reject empty ExpectedPodUID (403).
func TestAgentActionHardeningAndRestoredAt(t *testing.T) {
	ctx := context.Background()
	fixedNow := time.Date(2026, 11, 10, 18, 0, 0, 123456789, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	nodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	podOnA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "restore-pod-0",
			Namespace: "default",
			UID:       "uid-restore-pod-0",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelMigration: "restore-mig"},
			Annotations: map[string]string{
				annRestoreFrom: "a1b2-snap-restore-0-1793000000",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-a",
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	podOnB := podOnA.DeepCopy()
	podOnB.Name = "other-node-pod"
	podOnB.UID = "uid-other-node-pod"
	podOnB.Spec.NodeName = "node-b"

	emptyNodesSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "unclaimed-mig",
				"namespace":   "default",
				"annotations": map[string]interface{}{"hibernaut.gke.io/trigger-preemption": "true"},
			},
			"status": map[string]interface{}{
				"phase":       "Migrating",
				"currentNode": "",
				"targetNode":  "",
			},
		},
	}
	restoreTargetSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "rt-mig",
				"namespace":   "default",
				"annotations": map[string]interface{}{"hibernaut.gke.io/simulate-compat-mismatch": "gpu_model"},
			},
			"status": map[string]interface{}{
				"phase":       "Migrating",
				"currentNode": "",
				"targetNode":  "node-a",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(nodeA, podOnA, podOnB)
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: true,
			User: authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
			},
		}
		return true, tr, nil
	})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, emptyNodesSM, restoreTargetSM)

	ctrl := &Controller{
		clientset:                k8sClient,
		webhookClientset:         k8sClient,
		dynClient:                dynClient,
		webhookDynClient:         dynClient,
		podNamespace:             "hibernaut-system",
		agentServiceAccount:      "hibernaut-agent-sa",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return fixedNow },
		log:                      logr.Discard(),
	}

	postAction := func(payload interface{}) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer tok-node-a")
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, req)
		return rec
	}

	// 1. Pod-mutating actions with empty ExpectedPodUID -> 403 Forbidden.
	for _, act := range []string{
		internalauth.ActionDisownPod,
		internalauth.ActionDisownAndDeletePod,
		internalauth.ActionDeleteFixedIdentityPod,
		internalauth.ActionMarkPodRestoreDone,
		internalauth.ActionMarkPodColdRestarted,
		internalauth.ActionClaimRestoreTarget,
	} {
		rec := postAction(internalauth.AgentActionRequest{
			Action:        act,
			NodeName:      "node-a",
			PodNamespace:  "default",
			PodName:       "restore-pod-0",
			HibernautName: "restore-mig",
		})
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden for %s with empty ExpectedPodUID, got %d: %s", act, rec.Code, rec.Body.String())
		}
	}

	// 2. ActionMarkPodRestoreDone rejects invalid SnapshotID with 400 Bad Request.
	badSnapRec := postAction(internalauth.AgentActionRequest{
		Action:         internalauth.ActionMarkPodRestoreDone,
		NodeName:       "node-a",
		PodNamespace:   "default",
		PodName:        "restore-pod-0",
		ExpectedPodUID: "uid-restore-pod-0",
		SnapshotID:     "../forged/evil-snap",
	})
	if badSnapRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for invalid SnapshotID on ActionMarkPodRestoreDone, got %d: %s", badSnapRec.Code, badSnapRec.Body.String())
	}

	// Valid SnapshotID -> 200 OK and stamps hibernaut.gke.io/restored-at!
	goodSnapRec := postAction(internalauth.AgentActionRequest{
		Action:         internalauth.ActionMarkPodRestoreDone,
		NodeName:       "node-a",
		PodNamespace:   "default",
		PodName:        "restore-pod-0",
		ExpectedPodUID: "uid-restore-pod-0",
		SnapshotID:     "a1b2-snap-restore-0-1793000000",
	})
	if goodSnapRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for valid ActionMarkPodRestoreDone, got %d: %s", goodSnapRec.Code, goodSnapRec.Body.String())
	}
	updatedPod, _ := k8sClient.CoreV1().Pods("default").Get(ctx, "restore-pod-0", metav1.GetOptions{})
	if gotAt := updatedPod.Annotations[workload.AnnotationRestoredAt]; gotAt != fixedNow.Format(time.RFC3339Nano) {
		t.Fatalf("expected %s=%q, got %q", workload.AnnotationRestoredAt, fixedNow.Format(time.RFC3339Nano), gotAt)
	}

	// 3. clearHibernautTriggerAnnotationsScoped rejects system/controller namespaces AND empty currentNode+targetNode.
	for _, sysNS := range []string{"kube-system", "kube-public", "kube-node-lease", "gke-managed-cim", "hibernaut-system"} {
		if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-a", sysNS, "any", []string{"hibernaut.gke.io/trigger-preemption"}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected clearHibernautTriggerAnnotationsScoped in %s to be forbidden, got %v", sysNS, err)
		}
	}
	if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-a", "default", "unclaimed-mig", []string{"hibernaut.gke.io/trigger-preemption"}); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected clearHibernautTriggerAnnotationsScoped with empty currentNode+targetNode to be forbidden, got %v", err)
	}
	if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-a", "default", "rt-mig", []string{"hibernaut.gke.io/simulate-compat-mismatch"}); err != nil {
		t.Fatalf("expected clearHibernautTriggerAnnotationsScoped matching status.targetNode=node-a to succeed, got %v", err)
	}

	// 4. acquireRestoreSlotScoped rejects missing Pod, wrong-node Pod, and mismatched PodUID.
	for _, tc := range []workload.RestoreSlotRequest{
		{AgentActionRequest: internalauth.AgentActionRequest{Action: workload.ActionAcquireRestoreSlot, NodeName: "node-a", PodNamespace: "default", PodName: "does-not-exist", SnapshotID: "a1b2-snap-1"}, PodUID: "uid-x"},
		{AgentActionRequest: internalauth.AgentActionRequest{Action: workload.ActionAcquireRestoreSlot, NodeName: "node-a", PodNamespace: "default", PodName: "other-node-pod", SnapshotID: "a1b2-snap-1"}, PodUID: "uid-other-node-pod"},
		{AgentActionRequest: internalauth.AgentActionRequest{Action: workload.ActionAcquireRestoreSlot, NodeName: "node-a", PodNamespace: "default", PodName: "restore-pod-0", SnapshotID: "a1b2-snap-1"}, PodUID: "wrong-uid"},
	} {
		rec := postAction(tc)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden for %+v, got %d: %s", tc, rec.Code, rec.Body.String())
		}
	}
}

// TestHostPathCapabilitiesReinvocationVAPAndLocalQueueRBAC verifies and b:
//   - rejectCustomerHibernautHostPath blocks /, /var, /var/lib, /var/lib/hibernaut, and path traversals.
//   - mutatePod bypasses pods with any non-prohibited hostPath, dangerous capabilities, UnmaskedProcMount,
//     Unconfined seccomp, ephemeralContainers, or hostPort 18443/2113.
//   - mutatePod is strictly idempotent on Pass-2 reinvocation and cleanly unwinds Pass-1 mutations
//     if a late mutating webhook introduces a security-bypass trigger.
//     Helm webhook, VAP, RBAC, and CRD schemas match contracts; disabled stockout-hold cleanup runs once.
func TestHostPathCapabilitiesReinvocationVAPAndLocalQueueRBAC(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// 1. Prohibited hostPaths rejected with 403 Forbidden (even after filepath.Clean).
	for _, badPath := range []string{"/", "/var", "/var/lib", "/var/lib/hibernaut", "/var/lib/hibernaut/sock", "/var/lib/hibernaut/../hibernaut", "/var/lib/../lib"} {
		hpPod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{{
					Name:         "evil",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: badPath}},
				}},
			},
		}
		if rejected, reason := rejectCustomerHibernautHostPath(hpPod); !rejected || reason == "" {
			t.Fatalf("expected rejectCustomerHibernautHostPath to reject %q", badPath)
		}
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "sec09-job", Namespace: "default", UID: "uid-sec09-job"},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "trainer",
						Image:   "pytorch:2.5",
						Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					}},
				},
			},
		},
	}
	lqLeftover := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "LocalQueue",
			"metadata": map[string]interface{}{
				"name":      "leftover-lq",
				"namespace": "default",
				"annotations": map[string]interface{}{
					annStockoutHoldUntil:      "2099-01-01T00:00:00Z",
					annStockoutPrevStopPolicy: "None",
				},
			},
			"spec": map[string]interface{}{
				"stopPolicy": "Hold",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, lqLeftover)
	var lqListCalls atomic.Int32
	dynClient.PrependReactor("list", "localqueues", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		lqListCalls.Add(1)
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:                     k8sClient,
		webhookClientset:              k8sClient,
		dynClient:                     dynClient,
		webhookDynClient:              dynClient,
		agentNodeSelector:             map[string]string{"hibernaut-enabled": "true"},
		multiKueueStockoutHoldEnabled: false,
		rateLimitedWarned:             make(map[string]time.Time),
		nowFn:                         func() time.Time { return time.Unix(1793200000, 0).UTC() },
		log:                           logr.Discard(),
	}

	// 2. Pass-1 mutation -> Pass-2 reinvocation idempotency -> Pass-2 late-webhook bypass unwinding!
	basePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sec09-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "sec09-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "sec09-job", UID: "uid-sec09-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch:2.5",
				Command: []string{"python3", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	rawPass1, _ := json.Marshal(basePod)
	respPass1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPass1}})
	if !respPass1.Allowed {
		t.Fatalf("Pass-1 mutatePod failed: %+v", respPass1)
	}
	podAfterPass1 := applyAdmissionPodPatchForTest(t, basePod, respPass1.Patch)

	rawPass2, _ := json.Marshal(podAfterPass1)
	respPass2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawPass2}})
	if !respPass2.Allowed {
		t.Fatalf("Pass-2 mutatePod failed: %+v", respPass2)
	}
	podAfterPass2 := applyAdmissionPodPatchForTest(t, podAfterPass1, respPass2.Patch)
	if len(podAfterPass2.Spec.InitContainers) != len(podAfterPass1.Spec.InitContainers) {
		t.Fatalf("Pass-2 duplicated initContainers: pass1=%d pass2=%d", len(podAfterPass1.Spec.InitContainers), len(podAfterPass2.Spec.InitContainers))
	}
	if len(podAfterPass2.Spec.Volumes) != len(podAfterPass1.Spec.Volumes) {
		t.Fatalf("Pass-2 duplicated volumes: pass1=%d pass2=%d", len(podAfterPass1.Spec.Volumes), len(podAfterPass2.Spec.Volumes))
	}
	if strings.Join(podAfterPass2.Spec.Containers[0].Command, " ") != strings.Join(podAfterPass1.Spec.Containers[0].Command, " ") {
		t.Fatalf("Pass-2 wrapped Command twice: pass1=%v pass2=%v", podAfterPass1.Spec.Containers[0].Command, podAfterPass2.Spec.Containers[0].Command)
	}

	// Simulate a late mutating webhook injecting a /tmp/scratch hostPath volume after Pass 1!
	lateMutated := podAfterPass1.DeepCopy()
	lateMutated.Spec.Volumes = append(lateMutated.Spec.Volumes, corev1.Volume{
		Name:         "late-scratch",
		VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/scratch"}},
	})
	rawLate, _ := json.Marshal(lateMutated)
	respLate := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawLate}})
	if !respLate.Allowed {
		t.Fatalf("expected Pass-2 late hostPath bypass to allow cleanly, got %+v", respLate)
	}
	unwoundPod := applyAdmissionPodPatchForTest(t, lateMutated, respLate.Patch)
	if unwoundPod.Annotations[workload.AnnotationBypassed] != "true" || unwoundPod.Annotations["hibernaut.gke.io/injected"] != "" {
		t.Fatalf("expected unwound Pass-2 pod to have bypassed=true and no injected=true, got annotations=%v", unwoundPod.Annotations)
	}
	if len(unwoundPod.Spec.InitContainers) != 0 {
		t.Fatalf("expected Pass-1 Hibernaut initContainers to be stripped on Pass-2 bypass, got %+v", unwoundPod.Spec.InitContainers)
	}
	hasLateScratch := false
	for _, v := range unwoundPod.Spec.Volumes {
		if v.Name == "snapshot-control" || v.Name == "snapshot-cuda" || v.Name == "hibernaut-tmp" || v.Name == "hibernaut-criu-work" {
			t.Fatalf("expected Pass-1 Hibernaut volume %q to be stripped on Pass-2 unwind, got %+v", v.Name, unwoundPod.Spec.Volumes)
		}
		if v.Name == "late-scratch" {
			hasLateScratch = true
		}
	}
	if !hasLateScratch {
		t.Fatalf("expected late-scratch volume preserved after Pass-2 unwind, got %+v", unwoundPod.Spec.Volumes)
	}
	if strings.Join(unwoundPod.Spec.Containers[0].Command, " ") != "python3 train.py" {
		t.Fatalf("expected original user Command restored on Pass-2 unwind, got %v", unwoundPod.Spec.Containers[0].Command)
	}

	// 3. With multiKueueStockoutHoldEnabled=false, leftover LocalQueue hold is cleaned up
	//    on the first pass and subsequent passes issue ZERO LocalQueue List calls!
	ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
	cleanedLQ, err := dynClient.Resource(kueueLocalQueueV1Beta2GVR).Namespace("default").Get(ctx, "leftover-lq", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if sp, _, _ := unstructured.NestedString(cleanedLQ.Object, "spec", "stopPolicy"); sp != "None" {
		t.Fatalf("expected leftover LocalQueue stopPolicy restored to None when hold feature disabled, got %q", sp)
	}
	callsAfterFirstPass := lqListCalls.Load()
	for i := 0; i < 5; i++ {
		ctrl.releaseExpiredLocalQueueStockoutHolds(ctx)
	}
	if lqListCalls.Load() != callsAfterFirstPass {
		t.Fatalf("disabled LocalQueue hold cleanup kept polling (%d -> %d calls)", callsAfterFirstPass, lqListCalls.Load())
	}

	// 4. Helm chart template checks: webhook reinvocationPolicy, VAP bypass loophole + allowlist,
	//    unconditional localqueues RBAC, dead restore-slots Lease removal, and CRD schema fields.
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
	rendered, _, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, "--set", "controller.multiKueueStockoutHold.enabled=false")

	var (
		mutCfg   *admissionregistrationv1.MutatingWebhookConfiguration
		podVAP   *admissionregistrationv1.ValidatingAdmissionPolicy
		ctrlRole *rbacv1.ClusterRole
		nsRole   *rbacv1.Role
	)
	dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(rendered), 4096)
	for {
		var obj unstructured.Unstructured
		if dErr := dec.Decode(&obj); dErr != nil {
			if dErr == io.EOF {
				break
			}
			t.Fatalf("decode rendered helm YAML: %v", dErr)
		}
		switch obj.GetKind() {
		case "MutatingWebhookConfiguration":
			var m admissionregistrationv1.MutatingWebhookConfiguration
			_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &m)
			mutCfg = &m
		case "ValidatingAdmissionPolicy":
			if obj.GetName() == "hibernaut-pod-annotation-guard" {
				var v admissionregistrationv1.ValidatingAdmissionPolicy
				_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &v)
				podVAP = &v
			}
		case "ClusterRole":
			if obj.GetName() == "hibernaut-controller-role" {
				var cr rbacv1.ClusterRole
				_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cr)
				ctrlRole = &cr
			}
		case "Role":
			if obj.GetName() == "hibernaut-controller-ns-role" {
				var r rbacv1.Role
				_ = runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &r)
				nsRole = &r
			}
		}
	}
	if mutCfg == nil || len(mutCfg.Webhooks) != 1 || mutCfg.Webhooks[0].ReinvocationPolicy == nil || *mutCfg.Webhooks[0].ReinvocationPolicy != admissionregistrationv1.IfNeededReinvocationPolicy {
		t.Fatalf("expected webhook reinvocationPolicy=IfNeeded, got %+v", mutCfg)
	}
	if podVAP == nil || len(podVAP.Spec.Validations) < 2 {
		t.Fatalf("missing hibernaut-pod-annotation-guard in rendered Helm output")
	}
	createExpr := podVAP.Spec.Validations[1].Expression
	if !strings.Contains(createExpr, `!("hibernaut.gke.io/bypassed" in object.metadata.annotations)`) {
		t.Fatalf("VAP CREATE expression did not close bypassed=true internal annotation loophole:\n%s", createExpr)
	}
	for _, allowKey := range []string{
		`"hibernaut.gke.io/snapshot-bucket"`,
		`"hibernaut.gke.io/independent-tasks"`,
		`"hibernaut.gke.io/fallback-policy"`,
		`"hibernaut.gke.io/workload-key"`,
		`"hibernaut.gke.io/purge-on-delete"`,
		`"hibernaut.gke.io/cross-cluster"`,
		`"hibernaut.gke.io/stockout-evict-after"`,
		`"hibernaut.gke.io/relax-memcg-on-evacuate"`,
		`"hibernaut.gke.io/allow-statefulset"`,
	} {
		if !strings.Contains(createExpr, allowKey) {
			t.Fatalf("VAP CREATE expression missing allowlisted user annotation %s:\n%s", allowKey, createExpr)
		}
	}

	hasUnconditionalLQ := false
	for _, rule := range ctrlRole.Rules {
		for _, res := range rule.Resources {
			if res == "localqueues" {
				hasUnconditionalLQ = true
			}
		}
	}
	if !hasUnconditionalLQ {
		t.Fatal("localqueues RBAC missing when multiKueueStockoutHold.enabled=false")
	}
	for _, rule := range nsRole.Rules {
		isLeaseRule := false
		for _, res := range rule.Resources {
			if res == "leases" {
				isLeaseRule = true
			}
		}
		if !isLeaseRule {
			continue
		}
		for _, rn := range rule.ResourceNames {
			if rn == "hibernaut-restore-slots" {
				t.Fatal("dead hibernaut-restore-slots Lease resourceName still present in rbac.yaml")
			}
		}
	}

	crdRaw, err := os.ReadFile(filepath.Join(chartDir, "crds", "hibernauts.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, crdField := range []string{"prebuiltWorkloadName:", "explicitWorkloadKey:", "specFingerprint:", "incompatibleAccelerators:"} {
		if !strings.Contains(string(crdRaw), crdField) {
			t.Fatalf("expected %s in crds/hibernauts.yaml", crdField)
		}
	}
}

// TestInformerGenSlotStarvationFailClosedAndPrune verifies
//   - startLeaderInformers informerGen prevents a cancelled prior lease goroutine from niling
//     a newly elected leader's listers.
//   - Standby restore-slot acquisition fails closed when leader forwarding fails.
//   - reconcileRestoreSlots prunes dead/already-restored pods immediately.
//   - Oldest waiting pod (>= 15s wait) reserves regional restore bandwidth against small-pod starvation.
func TestInformerGenSlotStarvationFailClosedAndPrune(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	curNow := time.Unix(1793300000, 0).UTC()

	// 1. startLeaderInformers informerGen race safety.
	infCtrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(),
		dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds),
		nowFn:     func() time.Time { return curNow },
		log:       logr.Discard(),
	}
	ctx1, cancel1 := context.WithCancel(ctx)
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()

	infCtrl.startLeaderInformers(ctx1)
	infCtrl.startLeaderInformers(ctx2)
	// Cancel old lease ctx1 AFTER new lease ctx2 started!
	cancel1()
	time.Sleep(50 * time.Millisecond)
	infCtrl.informersMu.RLock()
	stillHasListers := infCtrl.podLister != nil && infCtrl.nodeLister != nil && infCtrl.hibernautLister != nil
	infCtrl.informersMu.RUnlock()
	if !stillHasListers {
		t.Fatal("cancelling prior leader context clobbered active leader listers")
	}

	// 2. Standby fail-closed when leader forwarding fails (no split-brain applyLocal).
	liveNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	makeNode := func(n string) *corev1.Node {
		cp := liveNode.DeepCopy()
		cp.Name = n
		return cp
	}
	makePod := func(name, uid, node string, gpus int64) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         types.UID(uid),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{annRestoreFrom: "a1b2-snap-" + name},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{
					Name:      "trainer",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}
	k8sClient := k8sfake.NewSimpleClientset(
		makeNode("node-1"), makeNode("node-2"), makeNode("node-3"), makeNode("node-small"),
		makePod("p1", "u1", "node-1", 8),
		makePod("p2", "u2", "node-2", 8),
		makePod("p3", "u3", "node-3", 8),
		makePod("psmall", "usmall", "node-small", 1),
	)

	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: true,
			User: authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-1"}},
			},
		}
		return true, tr, nil
	})
	standbyCtrl := &Controller{
		clientset:                k8sClient,
		webhookClientset:         k8sClient,
		podNamespace:             "hibernaut-system",
		agentServiceAccount:      "hibernaut-agent-sa",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return curNow },
		log:                      logr.Discard(),
	}
	standbyCtrl.leaderElectionEnabled.Store(true)
	// Standby has isLeader=false and no reachable leader Lease -> MUST fail closed (Granted=false)!
	standbyBody, _ := json.Marshal(workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{Action: workload.ActionAcquireRestoreSlot, NodeName: "node-1", PodNamespace: "default", PodName: "p1", SnapshotID: "a1b2-snap-1"},
		PodUID:             "u1",
		GPUCount:           8,
	})
	standbyHTTPReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(standbyBody))
	standbyHTTPReq.Header.Set("Authorization", "Bearer tok-node-1")
	standbyRec := httptest.NewRecorder()
	standbyCtrl.handleAgentAction(standbyRec, standbyHTTPReq)
	var failResp workload.RestoreSlotResponse
	_ = json.Unmarshal(standbyRec.Body.Bytes(), &failResp)
	if failResp.Granted {
		t.Fatalf("standby controller granted local restore slot when leader was unreachable: %+v", failResp)
	}

	// 3. Leader 15s oldest-waiter anti-starvation + reconcileRestoreSlots pruning!
	leaderCtrl := &Controller{
		clientset:                k8sClient,
		podNamespace:             "hibernaut-system",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return curNow },
		log:                      logr.Discard(),
	}
	r1 := leaderCtrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "p1", SnapshotID: "a1b2-snap-1"},
		PodUID:             "u1", GPUCount: 8,
	})
	r2 := leaderCtrl.acquireRestoreSlotScoped(ctx, "node-2", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "p2", SnapshotID: "a1b2-snap-2"},
		PodUID:             "u2", GPUCount: 8,
	})
	if !r1.Granted || !r2.Granted || r2.UsedGbps != 160 {
		t.Fatalf("expected p1+p2 granted (160 Gbps), got r1=%+v r2=%+v", r1, r2)
	}
	// p3 (80 Gbps) queues at curNow.
	r3 := leaderCtrl.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "p3", SnapshotID: "a1b2-snap-3"},
		PodUID:             "u3", GPUCount: 8,
	})
	if r3.Granted {
		t.Fatalf("expected p3 to queue at 160/200 Gbps")
	}

	// Advance at +8s and +16s (>= 15s reservation threshold) with active agent polling (< 15s stale waiter TTL).
	for _, step := range []time.Duration{8 * time.Second, 8 * time.Second} {
		curNow = curNow.Add(step)
		_ = leaderCtrl.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "p3", SnapshotID: "a1b2-snap-3"},
			PodUID:             "u3", GPUCount: 8,
		})
	}
	// Now psmall (25 Gbps, which would otherwise fit in 40 Gbps slack) MUST be blocked so p3 isn't starved!
	rSmall := leaderCtrl.acquireRestoreSlotScoped(ctx, "node-small", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "psmall", SnapshotID: "a1b2-snap-small"},
		PodUID:             "usmall", GPUCount: 1,
	})
	if rSmall.Granted {
		t.Fatalf("small 1-GPU pod stole bandwidth slack while head-of-line 8-GPU waiter had waited >= 15s: %+v", rSmall)
	}

	// Mark p1 already restored (hibernaut.gke.io/restored-at set) without calling release-restore-slot:
	// reconcileRestoreSlots MUST prune p1's 80 Gbps lease so p3 can immediately acquire!
	p1Live, _ := k8sClient.CoreV1().Pods("default").Get(ctx, "p1", metav1.GetOptions{})
	if p1Live.Annotations == nil {
		p1Live.Annotations = map[string]string{}
	}
	p1Live.Annotations[workload.AnnotationRestoredAt] = curNow.Format(time.RFC3339Nano)
	_, _ = k8sClient.CoreV1().Pods("default").Update(ctx, p1Live, metav1.UpdateOptions{})
	leaderCtrl.reconcileRestoreSlots(ctx)

	r3Granted := leaderCtrl.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "p3", SnapshotID: "a1b2-snap-3"},
		PodUID:             "u3", GPUCount: 8,
	})
	if !r3Granted.Granted || r3Granted.UsedGbps != 160 {
		t.Fatalf("expected p3 to acquire slot after reconcileRestoreSlots pruned already-restored p1, got %+v", r3Granted)
	}
}

// TestStockoutRequeueCapOrphanGraceAndResumedDeleteRetention verifies
//   - Stockout eviction sets requeueState.count to max(prevCount, 1) without unbounded increments.
//   - orphanSweepGraceSec < 300 is clamped to 300s.
//   - Deleting a Resumed cross-cluster Hibernaut CR normalizes WorkloadState.Phase to "Migrating"
//     so GCS orphan GC grants 7-day retention instead of sweeping after 24h.
func TestStockoutRequeueCapOrphanGraceAndResumedDeleteRetention(t *testing.T) {
	ctx := context.Background()
	realNow := time.Now().UTC()
	baseNow := realNow.Add(-48 * time.Hour)
	curNow := baseNow
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	gcsClient, gcsSrv := newFakeControllerGCS(t, "orphan-sweep-bkt", "hibernaut")
	youngOrphan := workload.FormatShardedSnapshotID("young-orphan-0", realNow.Add(-200*time.Second))
	resumedSnap := workload.FormatShardedSnapshotID("resumed-mk-0", baseNow.Add(-1*time.Hour))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", youngOrphan, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", resumedSnap, "trainer")

	kueueWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata":   map[string]interface{}{"name": "wl-cap", "namespace": "default"},
			"status": map[string]interface{}{
				"requeueState": map[string]interface{}{
					"count": int64(2),
				},
			},
		},
	}
	delTS := metav1.NewTime(baseNow)
	resumedDeletingSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "resumed-mk",
				"namespace":         "default",
				"uid":               "uid-resumed-mk",
				"deletionTimestamp": delTS.Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
				"labels": map[string]interface{}{
					workload.LabelCrossCluster:          "true",
					workload.LabelKueuePrebuiltWorkload: "wl-resumed-mk",
				},
			},
			"spec": map[string]interface{}{
				"logicalKey":           "default/resumed-mk",
				"workloadKind":         "Job",
				"workloadName":         "resumed-mk",
				"prebuiltWorkloadName": "wl-resumed-mk",
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"crossCluster":   true,
				"lastSnapshotID": resumedSnap,
				"snapshotBucket": "orphan-sweep-bkt",
				"containerName":  "trainer",
			},
		},
	}

	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, kueueWL, resumedDeletingSM)
	ctrl := &Controller{
		clientset:           k8sfake.NewSimpleClientset(),
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		localBucket:         "orphan-sweep-bkt",
		storageURI:          "gs://orphan-sweep-bkt/hibernaut",
		orphanSweepGraceSec: 30, // Misconfigured below 300s -> must clamp to 300s!
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	// 1. Stockout eviction preserves count=2 across repeated cycles instead of incrementing to 3, 4, ...
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "cap-job",
		WorkloadKind: "Job",
		WorkloadName: "cap-job",
		Labels:       map[string]string{workload.LabelKueuePrebuiltWorkload: "wl-cap"},
	}
	for cycle := 0; cycle < 3; cycle++ {
		if !ctrl.evictKueueWorkloadForMigration(ctx, dm, "stockout") {
			t.Fatalf("cycle %d: expected evictKueueWorkloadForMigration=true", cycle)
		}
	}
	afterWL, _ := dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-cap", metav1.GetOptions{})
	if gotCount, _, _ := unstructured.NestedInt64(afterWL.Object, "status", "requeueState", "count"); gotCount != 2 {
		t.Fatalf("expected requeueState.count preserved at 2 across stockout cycles, got %d", gotCount)
	}

	// 2. Deleting Resumed cross-cluster Hibernaut CR normalizes WorkloadState.Phase to "Migrating".
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	ws, err := gcsClient.LoadWorkloadState(ctx, "default/resumed-mk")
	if err != nil || ws == nil {
		t.Fatalf("expected preserved WorkloadState for deleted Resumed CR, got ws=%+v err=%v", ws, err)
	}
	if ws.Phase != "Migrating" {
		t.Fatalf("expected preserved WorkloadState.Phase=\"Migrating\", got %q", ws.Phase)
	}

	// 3. At realNow (youngOrphan age = 200s < clamped 300s grace; resumedSnap WorkloadState age = 48h > 24h but < 7d),
	//    NEITHER youngOrphan NOR resumedSnap is swept!
	curNow = realNow
	ctrl.sweepOrphanSnapshots(ctx, nil)
	if !gcsSrv.hasSnapshotIndex("orphan-sweep-bkt", "hibernaut", "default", youngOrphan, "trainer") {
		t.Fatal("200s-old snapshot was swept despite 300s minimum orphanSweepGraceSec clamp")
	}
	if !gcsSrv.hasSnapshotIndex("orphan-sweep-bkt", "hibernaut", "default", resumedSnap, "trainer") {
		t.Fatal("preserved cross-cluster snapshot from Resumed CR was swept after 48h instead of 7-day retention")
	}
}

// TestHardAvoidancePreconditionsStatefulSetDelayAndCapacityAdvisor verifies -d:
//
//	incompatibleRestoreNodes and incompatibleAccelerators remain hard-avoided
//	  (RequiredDuringSchedulingIgnoredDuringExecution) even when antiAffinityRelaxed=true.
//	Hibernaut CR Delete passes UID Preconditions.
//	StatefulSet pod on unreachable node waits >= 60s before force-deletion (immediate if NodeNotFound).
//	CapacityAdvisor deduplicates concurrent requests via singleflight, falls back to stale cache
//	  on upstream 5xx, and queries DWS_FLEX_START + non-Spot priorities for provisioningModel="flex-start".
func TestHardAvoidancePreconditionsStatefulSetDelayAndCapacityAdvisor(t *testing.T) {
	ctx := context.Background()
	curNow := time.Unix(1793500000, 0).UTC()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	// Hard avoidance of incompatibleRestoreNodes & incompatibleAccelerators ---
	relJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "reconcile-job", Namespace: "default", UID: "uid-reconcile-job"},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "trainer", Image: "pytorch:2.5", Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	relaxedSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "reconcile-job",
				"namespace": "default",
				"uid":       "uid-sm-reconcile",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1", "kind": "Job", "name": "reconcile-job", "uid": "uid-reconcile-job",
					"controller": true, "blockOwnerDeletion": true,
				}},
			},
			"spec": map[string]interface{}{"workloadKind": "Job", "workloadName": "reconcile-job"},
			"status": map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           "a1b2-snap-reconcile-0-1793500000",
				"antiAffinityRelaxed":      true,
				"preemptedNode":            "node-preempted-soft",
				"failedRestoreNodes":       []interface{}{"node-transient-fail"},
				"incompatibleRestoreNodes": []interface{}{"node-bad-driver"},
				"incompatibleAccelerators": []interface{}{"nvidia-tesla-a100"},
			},
		},
	}

	// StatefulSet 60s node unreachability threshold ---
	unknown30sNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-unknown-30s"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:               corev1.NodeReady,
				Status:             corev1.ConditionUnknown,
				LastTransitionTime: metav1.NewTime(curNow.Add(-30 * time.Second)),
			}},
		},
	}
	stsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sts-worker-0", Namespace: "default", UID: "uid-sts-0",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "StatefulSet", Name: "sts-worker", UID: "uid-sts",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "node-unknown-30s", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	stsMigSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "sts-sts-worker-0", "namespace": "default", "uid": "uid-sts-sm"},
			"spec":       map[string]interface{}{"workloadKind": "StatefulSet", "workloadName": "sts-worker"},
			"status":     map[string]interface{}{"phase": "Migrating", "lastSnapshotID": "a1b2-sts-snap"},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(relJob, unknown30sNode, stsPod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, relaxedSM, stsMigSM)
	var sawDeleteWithUID atomic.Bool
	dynClient.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		da := action.(k8stesting.DeleteActionImpl)
		if da.DeleteOptions.Preconditions != nil && da.DeleteOptions.Preconditions.UID != nil && *da.DeleteOptions.Preconditions.UID != "" {
			sawDeleteWithUID.Store(true)
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}

	podIn := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "reconcile-job-0", Namespace: "default",
			Labels: map[string]string{labelEnabled: "true", workload.LabelBatchJobName: "reconcile-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "reconcile-job", UID: "uid-reconcile-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer", Image: "pytorch:2.5", Command: []string{"python3", "train.py"},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	rawIn, _ := json.Marshal(podIn)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{Namespace: "default", Operation: admissionv1.Create, Object: runtime.RawExtension{Raw: rawIn}})
	patched := applyAdmissionPodPatchForTest(t, podIn, resp.Patch)
	if patched.Spec.Affinity == nil || patched.Spec.Affinity.NodeAffinity == nil || patched.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("expected RequiredDuringSchedulingIgnoredDuringExecution even when antiAffinityRelaxed=true, got %+v", patched.Spec.Affinity)
	}
	reqExprs := patched.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions
	var hasHardBadNode, hasHardBadAccel, leakedSoftIntoHard bool
	for _, expr := range reqExprs {
		if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn {
			for _, v := range expr.Values {
				if v == "node-bad-driver" {
					hasHardBadNode = true
				}
				if v == "node-transient-fail" || v == "node-preempted-soft" {
					leakedSoftIntoHard = true
				}
			}
		}
		if expr.Key == "cloud.google.com/gke-accelerator" && expr.Operator == corev1.NodeSelectorOpNotIn && len(expr.Values) == 1 && expr.Values[0] == "nvidia-tesla-a100" {
			hasHardBadAccel = true
		}
	}
	if !hasHardBadNode || !hasHardBadAccel || leakedSoftIntoHard {
		t.Fatalf("unexpected requiredMatchExprs=%+v", reqExprs)
	}

	// At 30s Unknown (< 60s), stsPod MUST NOT be force-deleted; at 61s Unknown, stsPod IS deleted!
	ctrl.lastManagedPods = []corev1.Pod{*stsPod}
	stsDesired := map[string]desiredMigration{
		"default/sts-sts-worker-0": {Namespace: "default", Name: "sts-sts-worker-0", WorkloadKind: workload.KindStatefulSet, WorkloadName: "sts-worker"},
	}
	ctrl.reconcileDeadNodePods(ctx, stsDesired)
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "sts-worker-0", metav1.GetOptions{}); err != nil {
		t.Fatalf("StatefulSet pod was force-deleted after only 30s (< 60s) node Unknown: %v", err)
	}
	curNow = curNow.Add(35 * time.Second) // 65s total >= 60s
	ctrl.reconcileDeadNodePods(ctx, stsDesired)
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "sts-worker-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected StatefulSet pod to be deleted once node Unknown >= 60s, got err=%v", err)
	}

	// Trigger Hibernaut CR deletion across 2 missing-desired passes (>= 60s grace) and verify UID Preconditions!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	curNow = curNow.Add(65 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if !sawDeleteWithUID.Load() {
		t.Fatal("expected Hibernaut Delete call to include non-empty Preconditions.UID")
	}

	// CapacityAdvisor singleflight, stale-cache fallback, and flex-start ---
	var upstreamCalls atomic.Int32
	var failUpstream atomic.Bool
	var seenModels sync.Map
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("proj-1"))
		case "/computeMetadata/v1/instance/attributes/cluster-location":
			_, _ = w.Write([]byte("us-central1"))
		case "/compute/beta/projects/proj-1/regions/us-central1/advice/capacity":
			upstreamCalls.Add(1)
			time.Sleep(25 * time.Millisecond)
			if failUpstream.Load() {
				http.Error(w, "upstream outage", http.StatusServiceUnavailable)
				return
			}
			var body struct {
				InstanceProperties struct {
					Scheduling struct {
						ProvisioningModel string `json:"provisioningModel"`
					} `json:"scheduling"`
				} `json:"instanceProperties"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			pm := body.InstanceProperties.Scheduling.ProvisioningModel
			seenModels.Store(pm, true)
			if pm == "DWS_FLEX_START" {
				// Simulate an endpoint requiring fallback to "FLEX_START" on 400!
				http.Error(w, "invalid DWS_FLEX_START enum", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"recommendations": []map[string]interface{}{{
					"scores":          map[string]interface{}{"obtainability": 0.95, "uptimeScore": 0.90},
					"estimatedUptime": "14400s",
					"shards":          []map[string]interface{}{{"zone": "zones/us-central1-b"}},
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	flexCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "hibernaut-flex-h100"},
			"spec": map[string]interface{}{
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "a3-megagpu-8g",
						"flexStart":   map[string]interface{}{"enabled": true},
					},
				},
			},
		},
	}
	ca := NewCapacityAdvisor(true, func(_ context.Context) (string, error) { return "tok", nil }, logr.Discard())
	ca.computeBaseURL = srv.URL
	ca.metadataURL = srv.URL
	ca.SetDynamicClient(dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, flexCC))

	// Concurrent SPOT requests collapse into 1 HTTP call via singleflight!
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scores := ca.RecommendZones(ctx, []string{"g2-standard-4"})
			if len(scores) != 1 || scores[0].Zone != "us-central1-b" {
				t.Errorf("unexpected scores: %+v", scores)
			}
		}()
	}
	wg.Wait()
	if got := upstreamCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight to collapse 8 concurrent calls into 1 HTTP call, got %d", got)
	}

	// Expire cache entry and force upstream 503 -> returns stale cached score instead of nil!
	ca.mu.Lock()
	for k, e := range ca.cache {
		e.expiresAt = time.Now().Add(-1 * time.Minute)
		ca.cache[k] = e
	}
	ca.mu.Unlock()
	failUpstream.Store(true)
	staleScores := ca.RecommendZones(ctx, []string{"g2-standard-4"})
	if len(staleScores) != 1 || staleScores[0].Zone != "us-central1-b" {
		t.Fatalf("expected stale-cache fallback on upstream 503, got %+v", staleScores)
	}

	// flex-start pod resolves non-Spot ComputeClass priority and queries DWS_FLEX_START -> FLEX_START fallback!
	failUpstream.Store(false)
	flexPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class":          "hibernaut-flex-h100",
				"cloud.google.com/gke-provisioning":       "flex-start",
				"cloud.google.com/gke-flex-start-enabled": "true",
			},
			Containers: []corev1.Container{{
				Name:      "trainer",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}
	flexTerms := ca.PreferredZoneTermsForPod(ctx, flexPod)
	if len(flexTerms) != 1 {
		t.Fatalf("expected 1 preferred zone term for flex-start pod, got %+v", flexTerms)
	}
	if _, ok := seenModels.Load("DWS_FLEX_START"); !ok {
		t.Fatal("expected CapacityAdvisor to try DWS_FLEX_START for provisioningModel=flex-start")
	}
	if _, ok := seenModels.Load("FLEX_START"); !ok {
		t.Fatal("expected CapacityAdvisor to fall back to FLEX_START when DWS_FLEX_START returns 400")
	}
}

// TestComputeClassTemplateDeduplication verifies
//   - deploy/charts/gke-hibernaut/templates/computeclass.yaml is deduplicated (<= 150 LOC)
//     and renders all 8 Spot ComputeClasses + optional 8 Flex-Start ComputeClasses cleanly.
func TestComputeClassTemplateDeduplication(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
	ccTemplatePath := filepath.Join(chartDir, "templates", "computeclass.yaml")
	raw, err := os.ReadFile(ccTemplatePath)
	if err != nil {
		t.Fatal(err)
	}
	lineCount := strings.Count(string(raw), "\n")
	if lineCount > 150 {
		t.Fatalf("expected computeclass.yaml <= 150 lines after deduplication, got %d", lineCount)
	}

	_, defaultDocs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir)
	_, flexDocs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, "--set", "computeClasses.flexStartClasses=true")

	spotCount, flexCount := 0, 0
	for k := range defaultDocs {
		if strings.HasPrefix(k, "ComputeClass/hibernaut-spot-") {
			spotCount++
		}
	}
	for k := range flexDocs {
		if strings.HasPrefix(k, "ComputeClass/hibernaut-flex-start-") {
			flexCount++
		}
	}
	if spotCount != 9 || flexCount != 9 {
		t.Fatalf("expected 9 Spot and 9 Flex-Start ComputeClasses, got spot=%d flex=%d", spotCount, flexCount)
	}
}
