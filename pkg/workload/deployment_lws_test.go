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

package workload

import (
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

func TestDeploymentMigrationNameAndEligibility(t *testing.T) {
	if got := DeploymentMigrationName("my-app"); got != "deploy-my-app" {
		t.Fatalf("DeploymentMigrationName(my-app) = %q, want deploy-my-app", got)
	}
	longName := strings.Repeat("a", 80)
	gotLong := DeploymentMigrationName(longName)
	if len(gotLong) > 63 || !strings.HasPrefix(gotLong, "deploy-") {
		t.Fatalf("DeploymentMigrationName(long) = %q (len=%d), want deploy-* len<=63", gotLong, len(gotLong))
	}
	if DeploymentMigrationName(longName) == DeploymentMigrationName(strings.Repeat("a", 79)+"b") {
		t.Fatalf("expected hash suffix to disambiguate long Deployment names")
	}
	if ReplicaMigrationName(KindDeployment, "my-app", "", 0, 0) != "deploy-my-app" {
		t.Fatalf("ReplicaMigrationName(Deployment) mismatch")
	}

	intZero := intstr.FromInt32(0)
	intOne := intstr.FromInt32(1)
	pctZero := intstr.FromString("0%")
	pct25 := intstr.FromString("25%")
	cases := []struct {
		name     string
		replicas *int32
		strategy appsv1.DeploymentStrategy
		want     bool
	}{
		{"nil_replicas_recreate", nil, appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, true},
		{"zero_replicas_recreate", ptr.To[int32](0), appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, true},
		{"one_replica_recreate", ptr.To[int32](1), appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, true},
		{"two_replicas_recreate", ptr.To[int32](2), appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, false},
		{"negative_replicas_recreate", ptr.To[int32](-1), appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}, false},
		{"rolling_maxsurge_0", ptr.To[int32](1), appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &intZero}}, true},
		{"empty_strategy_maxsurge_0pct", ptr.To[int32](1), appsv1.DeploymentStrategy{RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &pctZero}}, true},
		{"rolling_maxsurge_1", ptr.To[int32](1), appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &intOne}}, false},
		{"rolling_maxsurge_25pct", ptr.To[int32](1), appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType, RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &pct25}}, false},
		{"rolling_nil_params", ptr.To[int32](1), appsv1.DeploymentStrategy{Type: appsv1.RollingUpdateDeploymentStrategyType}, false},
		{"empty_default_strategy", ptr.To[int32](1), appsv1.DeploymentStrategy{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dep := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
				Spec:       appsv1.DeploymentSpec{Replicas: tc.replicas, Strategy: tc.strategy},
			}
			got, reason := IsEligibleHibernateDeployment(dep)
			if got != tc.want {
				t.Fatalf("IsEligibleHibernateDeployment = %v (%q), want %v", got, reason, tc.want)
			}
		})
	}
}

func TestResolveDeploymentPodTargetStripAndPreserve(t *testing.T) {
	rsRef := metav1.OwnerReference{
		APIVersion:         "apps/v1",
		Kind:               KindReplicaSet,
		Name:               "demo-abc123",
		UID:                "uid-rs-1",
		Controller:         ptr.To(true),
		BlockOwnerDeletion: ptr.To(true),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo-abc123-xyz",
			Namespace: "ml",
			Labels: map[string]string{
				LabelEnabled:         "true",
				LabelPodTemplateHash: "abc123",
			},
			Annotations: map[string]string{
				AnnotationMigrationName: "deploy-demo",
			},
			OwnerReferences: []metav1.OwnerReference{rsRef},
		},
	}
	// Pure ResolvePodTarget stays false for raw ReplicaSet Pods so callers must validate Deployment eligibility.
	if _, ok := ResolvePodTarget(pod); ok {
		t.Fatal("expected pure ResolvePodTarget to return false for raw ReplicaSet-owned Pod")
	}
	tgt, ok := ResolveDeploymentPodTarget(pod, "demo")
	if !ok || tgt.HibernautName != "deploy-demo" || tgt.WorkloadKind != KindDeployment || tgt.WorkloadName != "demo" || tgt.FixedPodIdentity {
		t.Fatalf("unexpected ResolveDeploymentPodTarget result: ok=%v tgt=%+v", ok, tgt)
	}
	changed, _ := StripControllerOwnershipKeepFinalizers(pod)
	if !changed {
		t.Fatal("expected StripControllerOwnershipKeepFinalizers to modify Deployment Pod")
	}
	if _, exists := pod.Labels[LabelPodTemplateHash]; exists {
		t.Fatal("expected pod-template-hash label stripped on disown")
	}
	if pod.Labels[LabelMigration] != "deploy-demo" {
		t.Fatalf("expected LabelMigration preserved as deploy-demo, got %q", pod.Labels[LabelMigration])
	}

	makeSM := func(kueueEvicted, crossCluster bool, phase string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"spec": map[string]interface{}{
					"workloadKind": KindDeployment,
					"workloadName": "demo",
				},
				"status": map[string]interface{}{
					"lastSnapshotID": "abcd-snap-demo-1",
					"phase":          phase,
					"kueueEvicted":   kueueEvicted,
					"crossCluster":   crossCluster,
				},
			},
		}
	}
	if ShouldPreserveSnapshotOnDelete(makeSM(false, false, "Suspended")) {
		t.Fatal("hibernated Deployment CR must not preserve snapshots after CR delete without crossCluster")
	}
	if ShouldPreserveSnapshotOnDelete(makeSM(true, false, "Suspended")) {
		t.Fatal("Deployment CR must not preserve snapshots solely via kueueEvicted without crossCluster")
	}
	if !ShouldPreserveSnapshotOnDelete(makeSM(false, true, "Suspended")) {
		t.Fatal("cross-cluster Deployment CR should preserve snapshot on delete")
	}
	if !IsDeploymentHibernateOptedOut(map[string]string{AnnotationHibernateOnScaleZero: "false"}) {
		t.Fatal("expected hibernate opt-out true for false")
	}
	if IsDeploymentHibernateOptedOut(map[string]string{AnnotationHibernateOnScaleZero: "true"}) {
		t.Fatal("expected hibernate opt-out false for true")
	}
}

func TestNativeSingleWorkerLWSResolution(t *testing.T) {
	stsOwner := func(name string) metav1.OwnerReference {
		return metav1.OwnerReference{
			APIVersion:         "apps/v1",
			Kind:               KindStatefulSet,
			Name:               name,
			UID:                "uid-sts",
			Controller:         ptr.To(true),
			BlockOwnerDeletion: ptr.To(true),
		}
	}
	basePod := func(stsName, podName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				Labels: map[string]string{
					LabelEnabled:            "true",
					LabelLWSName:            "vllm-single",
					LabelStatefulSetPodName: podName,
				},
				OwnerReferences: []metav1.OwnerReference{stsOwner(stsName)},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "vllm", Image: "vllm:latest"}}},
		}
	}

	// Size=1 via label with explicit group-index, NO allow-statefulset required.
	pLabel := basePod("vllm-single", "vllm-single-2")
	pLabel.Labels[LabelLWSSize] = "1"
	pLabel.Labels[LabelLWSGroupIndex] = "2"
	tgt, ok := ResolvePodTarget(pLabel)
	if !ok || tgt.HibernautName != "lws-vllm-single-2" || tgt.WorkloadKind != KindStatefulSet || !tgt.FixedPodIdentity {
		t.Fatalf("label size=1 got ok=%v tgt=%+v", ok, tgt)
	}

	// Size=1 via annotation with fallback ordinal from pod name.
	pAnn := basePod("vllm-single", "vllm-single-0")
	pAnn.Annotations = map[string]string{LabelLWSSize: "1"}
	tgt, ok = ResolvePodTarget(pAnn)
	if !ok || tgt.HibernautName != "lws-vllm-single-0" {
		t.Fatalf("annotation size=1 got ok=%v tgt=%+v", ok, tgt)
	}

	// Size=1 via LWS_GROUP_SIZE env.
	pEnv := basePod("vllm-single-1", "vllm-single-1-0")
	pEnv.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "1"}}
	tgt, ok = ResolvePodTarget(pEnv)
	if !ok || tgt.HibernautName != "lws-vllm-single-1" {
		t.Fatalf("env size=1 got ok=%v tgt=%+v", ok, tgt)
	}

	// Explicit allow-statefulset: "true" keeps legacy sts-<pod> naming for v0.2.0 compatibility.
	pLegacy := pLabel.DeepCopy()
	pLegacy.Annotations = map[string]string{AnnotationAllowStatefulSet: "true"}
	tgt, ok = ResolvePodTarget(pLegacy)
	if !ok || tgt.HibernautName != "sts-vllm-single-2" || tgt.WorkloadKind != KindStatefulSet {
		t.Fatalf("allow-statefulset single-worker LWS got ok=%v tgt=%+v, want sts-vllm-single-2", ok, tgt)
	}

	// Conflicting size=1 label and LWS_GROUP_SIZE=4 must be rejected.
	pConflict := pLabel.DeepCopy()
	pConflict.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "4"}}
	if _, ok := ResolvePodTarget(pConflict); ok {
		t.Fatal("expected conflicting size=1 + LWS_GROUP_SIZE=4 rejected")
	}

	// Size=2 must remain bypassed.
	pMulti := pLabel.DeepCopy()
	pMulti.Labels[LabelLWSSize] = "2"
	if _, ok := ResolvePodTarget(pMulti); ok {
		t.Fatal("expected size=2 rejected")
	}

	// Spoofed leaderworkerset.sigs.k8s.io/name unrelated to StatefulSet name must be rejected without allow-statefulset.
	pSpoof := basePod("other-sts", "other-sts-0")
	pSpoof.Labels[LabelLWSSize] = "1"
	if _, ok := ResolvePodTarget(pSpoof); ok {
		t.Fatal("expected mismatched StatefulSet name rejected for native LWS")
	}

	// Direct LeaderWorkerSet owner in hasBlockedOwnerForCustomPod allows size=1 and blocks size=2.
	pDirectSingle := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lws-direct-0",
			Labels: map[string]string{
				LabelLWSName:       "my-lws",
				LabelLWSSize:       "1",
				LabelLWSGroupIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1",
				Kind:       KindLeaderWorkerSet,
				Name:       "my-lws",
			}},
		},
	}
	if hasBlockedOwnerForCustomPod(pDirectSingle, "my-lws") {
		t.Fatal("expected single-worker direct LWS owner allowed in hasBlockedOwnerForCustomPod")
	}
	pDirectMulti := pDirectSingle.DeepCopy()
	pDirectMulti.Labels[LabelLWSSize] = "2"
	if !hasBlockedOwnerForCustomPod(pDirectMulti, "my-lws") {
		t.Fatal("expected multi-worker direct LWS owner blocked in hasBlockedOwnerForCustomPod")
	}

	// StatefulSet helper for desired migrations and GC.
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "vllm-single"},
		Spec: appsv1.StatefulSetSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{LabelLWSName: "vllm-single"},
					Annotations: map[string]string{LabelLWSSize: "1"},
				},
			},
		},
	}
	if name, ok := LWSMigrationNameForStatefulSetOrdinal(sts, 1); !ok || name != "lws-vllm-single-1" {
		t.Fatalf("LWSMigrationNameForStatefulSetOrdinal = (%q, %v), want (lws-vllm-single-1, true)", name, ok)
	}
	stsLegacy := sts.DeepCopy()
	stsLegacy.Spec.Template.Annotations[AnnotationAllowStatefulSet] = "true"
	if name, ok := LWSMigrationNameForStatefulSetOrdinal(stsLegacy, 1); ok {
		t.Fatalf("expected LWSMigrationNameForStatefulSetOrdinal false when allow-statefulset=true, got %q", name)
	}
}
