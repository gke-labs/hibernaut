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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAdmissionAndDesiredMigrationsRuntimeClassGuard(t *testing.T) {
	ctx := context.Background()
	makePod := func(rc *string, pass1Injected bool) *corev1.Pod {
		anns := map[string]string{
			"hibernaut.gke.io/enabled": "true",
		}
		if pass1Injected {
			anns["hibernaut.gke.io/injected"] = "true"
			anns[workload.AnnotationMigrationName] = "job-train-1"
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "train-1-abc",
				Namespace:   "default",
				UID:         types.UID("pod-uid-1"),
				Labels:      map[string]string{"hibernaut.gke.io/enabled": "true"},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "train-1",
					UID:                types.UID("job-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: rc,
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
	}

	ctrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(),
		log:       logr.Discard(),
	}

	// Pass 1: gvisor and nvidia are bypassed by default with warning and sanitized annotations.
	for _, rc := range []string{"gvisor", "nvidia", "kata"} {
		t.Run("pass1_bypass_"+rc, func(t *testing.T) {
			pod := makePod(ptr.To(rc), false)
			raw, err := json.Marshal(pod)
			if err != nil {
				t.Fatalf("marshal pod: %v", err)
			}
			resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
				UID:       types.UID("req-" + rc),
				Namespace: "default",
				Name:      pod.Name,
				Operation: admissionv1.Create,
				Object:    runtime.RawExtension{Raw: raw},
			})
			if !resp.Allowed {
				t.Fatalf("expected fail-open bypass Allowed=true for runtimeClassName=%s", rc)
			}
			if len(resp.Warnings) == 0 || !strings.Contains(strings.Join(resp.Warnings, ";"), rc) {
				t.Fatalf("expected RuntimeClassUnsupported warning mentioning %q, got %v", rc, resp.Warnings)
			}
			if !strings.Contains(string(resp.Patch), "bypassed") {
				t.Fatalf("expected bypass annotation patch for %s, got %s", rc, string(resp.Patch))
			}
			if reason, _ := ctrl.detectSlurmOrPrivilegedBypass(pod); reason != workload.EventReasonRuntimeClassUnsupported {
				t.Fatalf("expected desired_migrations bypass reason %q for %s, got %q", workload.EventReasonRuntimeClassUnsupported, rc, reason)
			}
		})
	}

	// Pass 2 (IfNeeded reinvocation): runtimeClassName mutated from runc to gvisor with a valid
	// signed Pass-1 nonce strips injected annotations and unwinds Pass-1 spec mutations including
	// Hibernaut-owned seccompProfile on containers and sidecar initContainers.
	t.Run("pass2_reinvoke_strips_injected_annotations", func(t *testing.T) {
		now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
		hmacKey := []byte("0123456789abcdef0123456789abcdef")
		pass2Ctrl := &Controller{
			clientset:      k8sfake.NewSimpleClientset(),
			log:            logr.Discard(),
			prestopHMACKey: hmacKey,
			nowFn:          func() time.Time { return now },
		}
		pod := makePod(ptr.To("gvisor"), true)
		pod.Annotations[internalauth.AnnPrestopNonce] = internalauth.SignPass1ReinvocationNonce(
			hmacKey, now.Unix(), "aabbccddeeff0011", "default", pod.Name, "", false,
		)
		hibSeccomp := &corev1.SeccompProfile{
			Type:             corev1.SeccompProfileTypeLocalhost,
			LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
		}
		always := corev1.ContainerRestartPolicyAlways
		pod.Spec.InitContainers = []corev1.Container{
			{Name: "hibernaut-control-init", Image: "hibernaut:test"},
			{
				Name:            "user-sidecar",
				Image:           "busybox:latest",
				RestartPolicy:   &always,
				SecurityContext: &corev1.SecurityContext{SeccompProfile: hibSeccomp.DeepCopy()},
			},
		}
		pod.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{SeccompProfile: hibSeccomp.DeepCopy()}
		pod.Spec.Containers[0].Env = []corev1.EnvVar{
			{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath},
			{Name: "USER_KEEP", Value: "1"},
		}
		pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
			{Name: "snapshot-control", MountPath: "/snapshot-control"},
			{Name: "user-data", MountPath: "/data"},
		}
		pod.Spec.Volumes = []corev1.Volume{
			{Name: "snapshot-control", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: "user-data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatalf("marshal pod: %v", err)
		}
		resp := pass2Ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       types.UID("req-pass2"),
			Namespace: "default",
			Name:      pod.Name,
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		})
		if !resp.Allowed {
			t.Fatalf("expected Allowed=true on Pass 2 bypass")
		}
		var ops []struct {
			Op    string          `json:"op"`
			Path  string          `json:"path"`
			Value json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(resp.Patch, &ops); err != nil {
			t.Fatalf("unmarshal patch: %v", err)
		}
		byPath := make(map[string]json.RawMessage, len(ops))
		for _, op := range ops {
			byPath[op.Path] = op.Value
		}
		var patchedAnns map[string]string
		if rawAnns, ok := byPath["/metadata/annotations"]; !ok || json.Unmarshal(rawAnns, &patchedAnns) != nil {
			t.Fatalf("expected /metadata/annotations patch, got %s", string(resp.Patch))
		}
		if patchedAnns[workload.AnnotationBypassed] != "true" ||
			patchedAnns["hibernaut.gke.io/injected"] != "" ||
			patchedAnns[workload.AnnotationMigrationName] != "" ||
			patchedAnns[internalauth.AnnPrestopNonce] != "" {
			t.Fatalf("unexpected Pass 2 patched annotations: %+v", patchedAnns)
		}
		var patchedInits []corev1.Container
		if rawInits, ok := byPath["/spec/initContainers"]; !ok || json.Unmarshal(rawInits, &patchedInits) != nil {
			t.Fatalf("expected /spec/initContainers unwind patch, got %s", string(resp.Patch))
		}
		if len(patchedInits) != 1 || patchedInits[0].Name != "user-sidecar" {
			t.Fatalf("expected only user-sidecar remaining after unwind, got %+v", patchedInits)
		}
		if patchedInits[0].SecurityContext == nil || patchedInits[0].SecurityContext.SeccompProfile == nil ||
			patchedInits[0].SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Fatalf("expected sidecar seccompProfile restored to RuntimeDefault, got %+v", patchedInits[0].SecurityContext)
		}
		var patchedCtrs []corev1.Container
		if rawCtrs, ok := byPath["/spec/containers"]; !ok || json.Unmarshal(rawCtrs, &patchedCtrs) != nil {
			t.Fatalf("expected /spec/containers unwind patch, got %s", string(resp.Patch))
		}
		if len(patchedCtrs) != 1 {
			t.Fatalf("expected 1 container, got %d", len(patchedCtrs))
		}
		c0 := patchedCtrs[0]
		if c0.SecurityContext == nil || c0.SecurityContext.SeccompProfile == nil ||
			c0.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Fatalf("expected container seccompProfile restored to RuntimeDefault, got %+v", c0.SecurityContext)
		}
		envNames := make([]string, 0, len(c0.Env))
		for _, e := range c0.Env {
			envNames = append(envNames, e.Name)
		}
		if !slices.Equal(envNames, []string{"USER_KEEP"}) {
			t.Fatalf("expected only USER_KEEP env after unwind, got %v", envNames)
		}
		mountNames := make([]string, 0, len(c0.VolumeMounts))
		for _, m := range c0.VolumeMounts {
			mountNames = append(mountNames, m.Name)
		}
		if !slices.Equal(mountNames, []string{"user-data"}) {
			t.Fatalf("expected only user-data mount after unwind, got %v", mountNames)
		}
		var patchedVols []corev1.Volume
		if rawVols, ok := byPath["/spec/volumes"]; !ok || json.Unmarshal(rawVols, &patchedVols) != nil {
			t.Fatalf("expected /spec/volumes unwind patch, got %s", string(resp.Patch))
		}
		if len(patchedVols) != 1 || patchedVols[0].Name != "user-data" {
			t.Fatalf("expected only user-data volume after unwind, got %+v", patchedVols)
		}
	})

	// Default allowed ("runc") and opted-in custom runtime pass desired_migrations check.
	if reason, _ := ctrl.detectSlurmOrPrivilegedBypass(makePod(ptr.To("runc"), false)); reason != "" {
		t.Fatalf("expected runc allowed, got reason=%q", reason)
	}
	ctrlOptIn := &Controller{
		clientset:             k8sfake.NewSimpleClientset(),
		log:                   logr.Discard(),
		allowedRuntimeClasses: []string{"custom-runc"},
	}
	if reason, _ := ctrlOptIn.detectSlurmOrPrivilegedBypass(makePod(ptr.To("custom-runc"), false)); reason != "" {
		t.Fatalf("expected opted-in custom-runc allowed, got reason=%q", reason)
	}
	if reason, _ := ctrlOptIn.detectSlurmOrPrivilegedBypass(makePod(ptr.To("other-runc"), false)); reason != workload.EventReasonRuntimeClassUnsupported {
		t.Fatalf("expected non-opted-in runtime rejected, got reason=%q", reason)
	}
}

func TestPodHasHardHostnameNotInCovering(t *testing.T) {
	makeAffinityPod := func(terms ...corev1.NodeSelectorTerm) *corev1.Pod {
		return &corev1.Pod{
			Spec: corev1.PodSpec{
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: terms,
						},
					},
				},
			},
		}
	}
	notIn := func(vals ...string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   vals,
		}
	}

	if podHasHardHostnameNotInCovering(nil, []string{"n1"}) {
		t.Fatal("expected false for nil pod")
	}
	if podHasHardHostnameNotInCovering(&corev1.Pod{}, []string{"n1"}) {
		t.Fatal("expected false for pod without affinity")
	}
	pCovered := makeAffinityPod(
		corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{notIn("n1", "n2")}},
		corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{notIn("n1"), notIn("n2", "n3")}},
	)
	if !podHasHardHostnameNotInCovering(pCovered, []string{"n1", "n2"}) {
		t.Fatal("expected true when every required term excludes all nodes")
	}
	pPartialTerm := makeAffinityPod(
		corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{notIn("n1", "n2")}},
		corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{notIn("n1")}},
	)
	if podHasHardHostnameNotInCovering(pPartialTerm, []string{"n1", "n2"}) {
		t.Fatal("expected false when a second OR term misses n2")
	}
}

func TestCPUCrossFamilyPendingNodeFallback(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	runCase := func(t *testing.T, policy string, unschedAge time.Duration, withGPU bool) (*unstructured.Unstructured, []corev1.Event, bool) {
		t.Helper()
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-cpu-train",
					"namespace": "default",
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "cpu-train",
					"fallbackPolicy": policy,
				},
				"status": map[string]interface{}{
					"phase":                    "Migrating",
					"lastSnapshotID":           "snap-1",
					"restoreAttempts":          int64(2),
					"restoreInterruptions":     int64(1),
					"incompatibleRestoreNodes": []interface{}{"node-n2d-1", "node-n2d-2"},
				},
			},
		}
		limits := corev1.ResourceList{}
		if withGPU {
			limits["nvidia.com/gpu"] = resource.MustParse("1")
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cpu-train-xyz",
				Namespace: "default",
				UID:       types.UID("pod-cpu-1"),
				Labels: map[string]string{
					labelEnabled:            "true",
					workload.LabelMigration: "job-cpu-train",
				},
				Annotations: map[string]string{
					workload.AnnotationMigrationName: "job-cpu-train",
					annRestoreFrom:                   "snap-1",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "cpu-train",
					UID:                types.UID("job-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "kubernetes.io/hostname",
									Operator: corev1.NodeSelectorOpNotIn,
									Values:   []string{"node-n2d-1", "node-n2d-2"},
								}},
							}},
						},
					},
				},
				Containers: []corev1.Container{{
					Name:      "main",
					Image:     "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{Limits: limits},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: metav1.NewTime(now.Add(-unschedAge)),
				}},
			},
		}
		kc := k8sfake.NewSimpleClientset(pod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{
			clientset: kc,
			dynClient: dc,
			log:       logr.Discard(),
			nowFn:     func() time.Time { return now },
		}
		dm := desiredMigration{
			Namespace:      "default",
			Name:           "job-cpu-train",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "cpu-train",
			FallbackPolicy: policy,
		}
		ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
		gotSM, err := dc.Resource(hibernautGVR).Namespace("default").Get(ctx, "job-cpu-train", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get hibernaut: %v", err)
		}
		_, podErr := kc.CoreV1().Pods("default").Get(ctx, "cpu-train-xyz", metav1.GetOptions{})
		evList, err := kc.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		return gotSM, evList.Items, podErr != nil
	}
	hasWarningEvent := func(evs []corev1.Event, reason string) bool {
		for _, ev := range evs {
			if ev.Type == corev1.EventTypeWarning && ev.Reason == reason {
				return true
			}
		}
		return false
	}

	t.Run("cold_restart_after_3m", func(t *testing.T) {
		gotSM, evs, _ := runCase(t, "ColdRestart", 3*time.Minute+5*time.Second, false)
		phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if phase != "Migrating (ColdRestart)" {
			t.Fatalf("expected Migrating (ColdRestart), got %q", phase)
		}
		reason, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastColdRestartReason")
		if reason != failureReasonIncompatibleRestoreNodeUnschedulable {
			t.Fatalf("expected lastColdRestartReason=%q, got %q", failureReasonIncompatibleRestoreNodeUnschedulable, reason)
		}
		if !hasWarningEvent(evs, failureReasonIncompatibleRestoreNodeUnschedulable) {
			t.Fatalf("expected Warning event reason %q, got %+v", failureReasonIncompatibleRestoreNodeUnschedulable, evs)
		}
		attempts, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreInterruptions")
		nodes, _, _ := unstructured.NestedStringSlice(gotSM.Object, "status", "incompatibleRestoreNodes")
		if attempts != 0 || intr != 0 || len(nodes) != 0 {
			t.Fatalf("expected cleared attempts/interruptions/nodes, got attempts=%d intr=%d nodes=%v", attempts, intr, nodes)
		}
	})

	t.Run("fail_policy_after_3m", func(t *testing.T) {
		gotSM, evs, _ := runCase(t, "Fail", 3*time.Minute+5*time.Second, false)
		phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if phase != "Failed" {
			t.Fatalf("expected Failed, got %q", phase)
		}
		fr, _, _ := unstructured.NestedString(gotSM.Object, "status", "failureReason")
		if fr != failureReasonIncompatibleRestoreNodeUnschedulable {
			t.Fatalf("expected failureReason=%q, got %q", failureReasonIncompatibleRestoreNodeUnschedulable, fr)
		}
		if !hasWarningEvent(evs, failureReasonIncompatibleRestoreNodeUnschedulable) {
			t.Fatalf("expected Warning event reason %q, got %+v", failureReasonIncompatibleRestoreNodeUnschedulable, evs)
		}
		attempts, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreInterruptions")
		nodes, _, _ := unstructured.NestedStringSlice(gotSM.Object, "status", "incompatibleRestoreNodes")
		if attempts != 0 || intr != 0 || len(nodes) != 0 {
			t.Fatalf("expected cleared attempts/interruptions/nodes, got attempts=%d intr=%d nodes=%v", attempts, intr, nodes)
		}
	})

	t.Run("below_3m_does_not_fire", func(t *testing.T) {
		gotSM, _, _ := runCase(t, "ColdRestart", 2*time.Minute+30*time.Second, false)
		phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if phase != "Migrating" {
			t.Fatalf("expected phase to remain Migrating below 3m, got %q", phase)
		}
	})

	t.Run("gpu_pod_excluded", func(t *testing.T) {
		gotSM, _, _ := runCase(t, "ColdRestart", 10*time.Minute, true)
		phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if phase != "Migrating" {
			t.Fatalf("expected GPU pod excluded from CPU hostname-only fallback, got %q", phase)
		}
	})

	t.Run("gpu_incompat_accel_cold_restart_preserves_attempts", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "job-gpu-train", "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "gpu-train",
					"fallbackPolicy": "ColdRestart",
				},
				"status": map[string]interface{}{
					"phase":                    "Migrating",
					"lastSnapshotID":           "snap-gpu-1",
					"restoreAttempts":          int64(2),
					"restoreInterruptions":     int64(1),
					"incompatibleAccelerators": []interface{}{"nvidia-l4"},
				},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "gpu-train-xyz",
				Namespace: "default",
				UID:       types.UID("pod-gpu-1"),
				Labels: map[string]string{
					labelEnabled:            "true",
					workload.LabelMigration: "job-gpu-train",
				},
				Annotations: map[string]string{
					workload.AnnotationMigrationName: "job-gpu-train",
					annRestoreFrom:                   "snap-gpu-1",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "gpu-train",
					UID:                types.UID("job-gpu-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "cloud.google.com/gke-accelerator",
									Operator: corev1.NodeSelectorOpNotIn,
									Values:   []string{"nvidia-l4"},
								}},
							}},
						},
					},
				},
				Containers: []corev1.Container{{
					Name:  "main",
					Image: "ubuntu:24.04",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: metav1.NewTime(now.Add(-5 * time.Minute)),
				}},
			},
		}
		kc := k8sfake.NewSimpleClientset(pod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{
			clientset: kc,
			dynClient: dc,
			log:       logr.Discard(),
			nowFn:     func() time.Time { return now },
		}
		dm := desiredMigration{
			Namespace:      "default",
			Name:           "job-gpu-train",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "gpu-train",
			FallbackPolicy: "ColdRestart",
		}
		ctrl.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)
		gotSM, err := dc.Resource(hibernautGVR).Namespace("default").Get(ctx, "job-gpu-train", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get hibernaut: %v", err)
		}
		phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if phase != "Migrating (ColdRestart)" {
			t.Fatalf("expected Migrating (ColdRestart), got %q", phase)
		}
		attempts, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreInterruptions")
		if attempts != 2 || intr != 1 {
			t.Fatalf("expected GPU incompatible-accelerator fallback to preserve attempts=2 intr=1, got %d / %d", attempts, intr)
		}
		evList, _ := kc.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if !hasWarningEvent(evList.Items, reasonIncompatibleAcceleratorFallback) {
			t.Fatalf("expected GPU fallback event reason %q, got %+v", reasonIncompatibleAcceleratorFallback, evList.Items)
		}
	})
}
