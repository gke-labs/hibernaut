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
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestPodRequestsGPUs(t *testing.T) {
	cpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "cpu-worker",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("4"),
					},
				},
			}},
		},
	}
	if PodRequestsGPUs(cpuPod) {
		t.Fatalf("expected CPU-only pod to return false")
	}

	gpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
					},
				},
			}},
		},
	}
	if !PodRequestsGPUs(gpuPod) {
		t.Fatalf("expected 8-GPU pod to return true")
	}
}

func TestResolvePodTargetAcrossFrameworks(t *testing.T) {
	isCtrl := true

	// 1. JobSet Pod.
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job-42-worker-0-0-abcde",
			Namespace: "ml-batch",
			Labels: map[string]string{
				LabelEnabled:           "true",
				LabelJobSetName:        "train-job-42",
				LabelReplicatedJobName: "worker",
				LabelJobIndex:          "0",
				LabelBatchJobName:      "train-job-42-worker-0",
				LabelCompletionIndex:   "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               KindJob,
				Name:               "train-job-42-worker-0",
				UID:                "uid-child-job-0",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
	}
	jsTarget, ok := ResolvePodTarget(jsPod)
	if !ok {
		t.Fatalf("expected JobSet pod to resolve")
	}
	wantName := ReplicaMigrationName(KindJobSet, "train-job-42", "worker", 0, 0)
	if jsTarget.HibernautName != wantName || jsTarget.HibernautName != "train-job-42-worker-0" {
		t.Fatalf("got HibernautName %q, want %q", jsTarget.HibernautName, wantName)
	}
	if jsTarget.WorkloadKind != KindJobSet || jsTarget.WorkloadName != "train-job-42" {
		t.Fatalf("unexpected JobSet workload owner: %+v", jsTarget)
	}
	if jsTarget.LogicalKey != "ml-batch/train-job-42-worker-0" {
		t.Fatalf("unexpected LogicalKey %q", jsTarget.LogicalKey)
	}
	// Verify webhook-injected workload-key annotation resolves idempotently on agent side.
	jsPod.Annotations = map[string]string{AnnotationWorkloadKey: jsTarget.LogicalKey}
	jsTargetInjected, ok := ResolvePodTarget(jsPod)
	if !ok || jsTargetInjected.LogicalKey != jsTarget.LogicalKey {
		t.Fatalf("expected idempotent LogicalKey %q after webhook annotation, got %q", jsTarget.LogicalKey, jsTargetInjected.LogicalKey)
	}

	// 2. Kubeflow PyTorchJob Pod.
	ptjPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama3-finetune-master-0",
			Namespace: "ml-team",
			Labels: map[string]string{
				LabelEnabled:             "true",
				LabelPyTorchJobName:      "llama3-finetune",
				LabelPyTorchReplicaType:  "Master",
				LabelPyTorchReplicaIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "kubeflow.org/v1",
				Kind:               KindPyTorchJob,
				Name:               "llama3-finetune",
				UID:                "uid-ptj-1",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
	}
	ptjTarget, ok := ResolvePodTarget(ptjPod)
	if !ok {
		t.Fatalf("expected PyTorchJob pod to resolve")
	}
	if ptjTarget.HibernautName != "llama3-finetune-master-0" || ptjTarget.WorkloadKind != KindPyTorchJob {
		t.Fatalf("unexpected PyTorchJob target: %+v", ptjTarget)
	}
	if ptjTarget.LogicalKey != "ml-team/llama3-finetune-master-0" {
		t.Fatalf("unexpected PyTorchJob LogicalKey %q", ptjTarget.LogicalKey)
	}

	// 3. Standalone batch/v1 Job Pod.
	jobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spot-train-9x8z1",
			Namespace: "default",
			Labels: map[string]string{
				LabelEnabled:      "true",
				LabelBatchJobName: "spot-train",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               KindJob,
				Name:               "spot-train",
				UID:                "uid-job-1",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
	}
	jobTarget, ok := ResolvePodTarget(jobPod)
	if !ok {
		t.Fatalf("expected Job pod to resolve")
	}
	if jobTarget.HibernautName != "spot-train" || jobTarget.WorkloadKind != KindJob {
		t.Fatalf("unexpected Job target: %+v", jobTarget)
	}
}

func TestShouldPreserveSnapshotOnDelete(t *testing.T) {
	makeSM := func(prebuilt string, crossCluster bool, phase, snap string, kueueEvicted bool) *unstructured.Unstructured {
		specMap := map[string]interface{}{}
		if prebuilt != "" {
			specMap["prebuiltWorkloadName"] = prebuilt
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{
					"name":      "train-js-trainer-0",
					"namespace": "default",
				},
				"spec": specMap,
				"status": map[string]interface{}{
					"phase":          phase,
					"lastSnapshotID": snap,
					"kueueEvicted":   kueueEvicted,
					"crossCluster":   crossCluster,
				},
			},
		}
	}

	// Standalone user deletion while Running -> must NOT preserve (must purge GCS).
	smStandalone := makeSM("", false, "Running", "snap-1", false)
	if ShouldPreserveSnapshotOnDelete(smStandalone) {
		t.Fatalf("expected standalone Running deletion to purge GCS")
	}

	// Single-cluster Kueue JobSet deleted after completion while Resumed -> must purge GCS.
	smSingleKueueDone := makeSM("", false, "Resumed", "snap-1", false)
	smSingleKueueDone.SetLabels(map[string]string{LabelKueueQueueName: "batch-lq"})
	if ShouldPreserveSnapshotOnDelete(smSingleKueueDone) {
		t.Fatalf("expected single-cluster Resumed JobSet deletion (not evicted) to purge GCS")
	}

	// MultiKueue worker mirror evicted/deleted while Migrating -> MUST preserve for Cluster B!
	smMultiKueue := makeSM("jobset-train-js-abc", false, "Migrating", "snap-1", false)
	if !ShouldPreserveSnapshotOnDelete(smMultiKueue) {
		t.Fatalf("expected MultiKueue Migrating mirror deletion to preserve GCS snapshot")
	}

	// MultiKueue worker mirror evicted/deleted while Resumed -> MUST preserve for Cluster B!
	smMultiKueueResumed := makeSM("jobset-train-js-abc", false, "Resumed", "snap-1", false)
	if !ShouldPreserveSnapshotOnDelete(smMultiKueueResumed) {
		t.Fatalf("expected MultiKueue Resumed mirror deletion to preserve GCS snapshot")
	}

	// Controller-verified status.crossCluster=true -> MUST preserve!
	smCrossCluster := makeSM("", true, "Running", "snap-1", false)
	if !ShouldPreserveSnapshotOnDelete(smCrossCluster) {
		t.Fatalf("expected status.crossCluster=true to preserve GCS snapshot")
	}

	// User-writable CR annotations/labels without controller-owned spec/status -> MUST NOT preserve!
	smPoisonedCR := makeSM("", false, "Running", "snap-1", false)
	smPoisonedCR.SetAnnotations(map[string]string{
		AnnotationCrossCluster:     "true",
		AnnotationKueuePreempted:   "true",
		LabelKueuePrebuiltWorkload: "spoof-wl",
	})
	smPoisonedCR.SetLabels(map[string]string{
		LabelCrossCluster:          "true",
		LabelKueuePrebuiltWorkload: "spoof-wl",
		LabelKueueQueueName:        "batch-lq",
	})
	if ShouldPreserveSnapshotOnDelete(smPoisonedCR) {
		t.Fatalf("expected user-writable Hibernaut CR annotations/labels to be ignored on delete")
	}

	// Completed MultiKueue mirror -> MUST purge GCS!
	smMultiKueueCompleted := makeSM("jobset-train-js-abc", true, "Completed", "snap-1", false)
	if ShouldPreserveSnapshotOnDelete(smMultiKueueCompleted) {
		t.Fatalf("expected Completed MultiKueue workload to purge GCS snapshot")
	}
}

func TestBuildLogicalKeyRejectsCrossNamespaceAndTraversal(t *testing.T) {
	// Same-namespace bare key and prefixed key are accepted.
	if got := BuildLogicalKey("team-a", "train-job", "", "shared-run"); got != "team-a/shared-run" {
		t.Fatalf("expected same-namespace bare key team-a/shared-run, got %q", got)
	}
	if got := BuildLogicalKey("team-a", "train-job", "worker-0", "team-a/shared-run"); got != "team-a/shared-run/worker-0" {
		t.Fatalf("expected same-namespace prefixed key team-a/shared-run/worker-0, got %q", got)
	}

	// Cross-namespace and path-traversal overrides are rejected back to defaultKey.
	for _, bad := range []string{
		"victim-ns/victim-job",
		"team-b/shared-run/worker-0",
		"team-a/",
		"/victim-job",
		"../victim-ns/victim-job",
		"team-a/../victim-ns/victim-job",
		"foo..bar",
		"team-a//double-slash",
	} {
		if got := BuildLogicalKey("team-a", "train-job", "worker-0", bad); got != "team-a/train-job" {
			t.Fatalf("BuildLogicalKey(%q) = %q, want fallback defaultKey team-a/train-job", bad, got)
		}
	}
}

func TestFormatShardedSnapshotIDAndGPUCount(t *testing.T) {
	now := time.Unix(1793201234, 0)
	re := regexp.MustCompile(`^[0-9a-f]{4}-snap-trainer-0-1793201234$`)

	prefixes := make(map[string]struct{}, 64)
	for i := 0; i < 64; i++ {
		id := FormatShardedSnapshotID("trainer-0", now)
		if !re.MatchString(id) {
			t.Fatalf("FormatShardedSnapshotID(%d) = %q, want match %s", i, id, re.String())
		}
		if !IsSnapshotIDPrefix(id) {
			t.Fatalf("expected IsSnapshotIDPrefix(%q) == true", id)
		}
		parts := strings.Split(id, "-")
		ts, err := strconv.ParseInt(parts[len(parts)-1], 10, 64)
		if err != nil || ts != 1793201234 {
			t.Fatalf("expected trailing unix timestamp 1793201234 in %q, got %d (%v)", id, ts, err)
		}
		prefixes[id[:4]] = struct{}{}
	}
	if len(prefixes) < 32 {
		t.Fatalf("expected random 4-hex prefix diversity across 64 calls, got only %d distinct prefixes", len(prefixes))
	}
	if !IsSnapshotIDPrefix("snap-legacy-pod-1793200000") {
		t.Fatalf("expected legacy snap-* prefix to remain recognized")
	}
	if IsSnapshotIDPrefix("zzzz-snap-bad-1793200000") || IsSnapshotIDPrefix("other-object") {
		t.Fatalf("expected non-hex or non-snapshot prefix to return false")
	}

	pod8 := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "c1",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
						},
					},
				},
			},
		},
	}
	if got := PodGPUCount(pod8); got != 8 {
		t.Fatalf("PodGPUCount = %d, want 8", got)
	}
}

func TestResolvePodTargetStatefulSetAndUnsupportedOwners(t *testing.T) {
	isCtrl := true

	// 1. Slinky NodeSet Pod is NOT resolved by ResolvePodTarget (Slurm is unsupported in v0.1.0).
	slinkyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "slurm-worker-gpu-0",
			Namespace: "slurm",
			Labels: map[string]string{
				LabelEnabled: "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "slinky.slurm.net/v1alpha1",
				Kind:       "NodeSet",
				Name:       "slurm-worker-gpu",
				UID:        "uid-ns-1",
				Controller: &isCtrl,
			}},
		},
	}
	if _, ok := ResolvePodTarget(slinkyPod); ok {
		t.Fatalf("expected Slinky NodeSet pod NOT to resolve in ResolvePodTarget")
	}

	// 2. StatefulSet WITHOUT allow-statefulset is rejected with clear reason.
	stsUnopted := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-sts-1",
			Namespace: "ml",
			Labels:    map[string]string{LabelEnabled: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               KindStatefulSet,
				Name:               "trainer-sts",
				UID:                "uid-sts-1",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
	}
	if _, ok := ResolvePodTarget(stsUnopted); ok {
		t.Fatalf("expected StatefulSet without allow-statefulset to be rejected")
	}
	unsupported, kind, name, reason := DetectUnsupportedPodOwner(stsUnopted)
	if !unsupported || kind != KindStatefulSet || name != "trainer-sts" || !strings.Contains(reason, AnnotationAllowStatefulSet) {
		t.Fatalf("unexpected DetectUnsupportedPodOwner for unopted StatefulSet: %v %q %q %q", unsupported, kind, name, reason)
	}

	// 3. StatefulSet WITH allow-statefulset: "true" resolves per-ordinal with FixedPodIdentity=true.
	stsOpted := stsUnopted.DeepCopy()
	stsOpted.Annotations = map[string]string{AnnotationAllowStatefulSet: "true"}
	stsTarget, ok := ResolvePodTarget(stsOpted)
	if !ok {
		t.Fatalf("expected opted-in StatefulSet pod to resolve")
	}
	if stsTarget.HibernautName != "sts-trainer-sts-1" || stsTarget.WorkloadKind != KindStatefulSet || !stsTarget.FixedPodIdentity {
		t.Fatalf("unexpected StatefulSet target: %+v", stsTarget)
	}
	if stsTarget.LogicalKey != "ml/sts-trainer-sts-1" {
		t.Fatalf("unexpected StatefulSet LogicalKey %q", stsTarget.LogicalKey)
	}
	// StripControllerTracking must be a no-op on FixedPodIdentity StatefulSet pods.
	StripControllerTracking(stsOpted)
	if len(stsOpted.OwnerReferences) != 1 || stsOpted.Labels[LabelEnabled] != "true" {
		t.Fatalf("expected StripControllerTracking to preserve FixedPodIdentity StatefulSet pod metadata")
	}

	// Controller OwnerReference with empty UID must be ignored so forged empty-UID refs never resolve.
	emptyUIDPod := stsOpted.DeepCopy()
	emptyUIDPod.OwnerReferences[0].UID = ""
	if _, ok := ResolvePodTarget(emptyUIDPod); ok {
		t.Fatalf("expected OwnerReference with empty UID to be rejected by ResolvePodTarget")
	}

	// 4. Deployment/ReplicaSet, DaemonSet, LeaderWorkerSet, and bare Pod without workload-key are rejected.
	for _, tc := range []struct {
		name      string
		pod       *corev1.Pod
		wantKind  string
		wantMatch string
	}{
		{
			name: "ReplicaSet",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					GenerateName: "web-7f8d9c-",
					Namespace:    "default",
					Labels:       map[string]string{LabelEnabled: "true"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1",
						Kind:       "ReplicaSet",
						Name:       "web-7f8d9c",
						Controller: &isCtrl,
					}},
				},
			},
			wantKind:  "ReplicaSet",
			wantMatch: "stateless replicas",
		},
		{
			name: "DaemonSet",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					GenerateName: "node-agent-",
					Namespace:    "kube-system",
					Labels:       map[string]string{LabelEnabled: "true"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1",
						Kind:       "DaemonSet",
						Name:       "node-agent",
						Controller: &isCtrl,
					}},
				},
			},
			wantKind:  "DaemonSet",
			wantMatch: "node-pinned DaemonSet",
		},
		{
			name: "BarePodNoKey",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "naked-train",
					Namespace: "default",
					Labels:    map[string]string{LabelEnabled: "true"},
				},
			},
			wantKind:  KindPod,
			wantMatch: AnnotationWorkloadKey,
		},
	} {
		if _, ok := ResolvePodTarget(tc.pod); ok {
			t.Fatalf("%s: expected ResolvePodTarget to return false", tc.name)
		}
		unsup, gotKind, _, gotReason := DetectUnsupportedPodOwner(tc.pod)
		if !unsup || gotKind != tc.wantKind || !strings.Contains(gotReason, tc.wantMatch) {
			t.Fatalf("%s: unexpected DetectUnsupportedPodOwner = (%v, %q, %q), want kind %q containing %q",
				tc.name, unsup, gotKind, gotReason, tc.wantKind, tc.wantMatch)
		}
	}

	// 5. Standalone Pod WITH explicit same-namespace workload-key resolves idempotently even after webhook stamps ns/key.
	bareWithKey := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "manual-train-pod",
			Namespace:   "research",
			Labels:      map[string]string{LabelEnabled: "true"},
			Annotations: map[string]string{AnnotationWorkloadKey: "exp-42"},
		},
	}
	podTarget1, ok := ResolvePodTarget(bareWithKey)
	if !ok || podTarget1.HibernautName != "exp-42" || podTarget1.LogicalKey != "research/exp-42" {
		t.Fatalf("unexpected standalone workload-key target: %+v (ok=%v)", podTarget1, ok)
	}
	bareWithKey.Annotations[AnnotationWorkloadKey] = podTarget1.LogicalKey
	podTarget2, ok := ResolvePodTarget(bareWithKey)
	if !ok || podTarget2.HibernautName != "exp-42" || podTarget2.LogicalKey != "research/exp-42" {
		t.Fatalf("expected idempotent standalone target after webhook stamp, got %+v (ok=%v)", podTarget2, ok)
	}
}

func TestResolvePodTargetRejectsForgedLabelsAndPreservesLabelMigrationOnDisown(t *testing.T) {
	isCtrl := true
	notCtrl := false

	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "ForgedJobLabelWithoutOwnerRef",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "forged-job-pod",
					Namespace:   "default",
					Labels:      map[string]string{LabelEnabled: "true", LabelBatchJobName: "victim-job"},
					Annotations: map[string]string{AnnotationWorkloadKey: "victim-job"},
				},
			},
		},
		{
			name: "ForgedJobLabelNonControllerOwnerRef",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-nonctrl-job-pod",
					Namespace: "default",
					Labels:    map[string]string{LabelEnabled: "true", LabelBatchJobName: "victim-job"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1",
						Kind:       KindJob,
						Name:       "victim-job",
						Controller: &notCtrl,
					}},
				},
			},
		},
		{
			name: "ForgedJobLabelMismatchedOwnerName",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-mismatch-job-pod",
					Namespace: "default",
					Labels:    map[string]string{LabelEnabled: "true", LabelBatchJobName: "victim-job"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1",
						Kind:       KindJob,
						Name:       "attacker-job",
						Controller: &isCtrl,
					}},
				},
			},
		},
		{
			name: "ForgedJobSetLabelsWithoutChildJobOwnerRef",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-js-pod",
					Namespace: "default",
					Labels: map[string]string{
						LabelEnabled:           "true",
						LabelJobSetName:        "victim-js",
						LabelReplicatedJobName: "worker",
						LabelJobIndex:          "0",
					},
				},
			},
		},
		{
			name: "ForgedJobSetLabelsWithUnrelatedJobOwnerRef",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-js-unrelated-job",
					Namespace: "default",
					Labels: map[string]string{
						LabelEnabled:           "true",
						LabelJobSetName:        "victim-js",
						LabelReplicatedJobName: "worker",
						LabelJobIndex:          "0",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1",
						Kind:       KindJob,
						Name:       "other-js-worker-0",
						Controller: &isCtrl,
					}},
				},
			},
		},
		{
			name: "ForgedPyTorchJobLabelsWithoutOwnerRef",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "forged-ptj-pod",
					Namespace: "default",
					Labels: map[string]string{
						LabelEnabled:        "true",
						LabelPyTorchJobName: "victim-ptj",
					},
				},
			},
		},
	} {
		if got, ok := ResolvePodTarget(tc.pod); ok {
			t.Fatalf("%s: expected ResolvePodTarget to reject forged pod, got %+v", tc.name, got)
		}
		unsup, _, _, reason := DetectUnsupportedPodOwner(tc.pod)
		if !unsup || strings.TrimSpace(reason) == "" {
			t.Fatalf("%s: expected DetectUnsupportedPodOwner to report unsupported forged pod, got (%v, %q)", tc.name, unsup, reason)
		}
	}

	// Verify StripControllerTracking preserves/backfills LabelMigration while stripping LabelEnabled,
	// and disowned source pods do not mis-resolve as standalone KindPod workloads via workload-key.
	disownPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-js-worker-0-abc",
			Namespace: "default",
			Labels: map[string]string{
				LabelEnabled:           "true",
				LabelJobSetName:        "train-js",
				LabelReplicatedJobName: "worker",
				LabelJobIndex:          "0",
				LabelBatchJobName:      "train-js-worker-0",
			},
			Annotations: map[string]string{
				AnnotationMigrationName: "train-js-worker-0",
				AnnotationWorkloadKey:   "default/train-js-worker-0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       KindJob,
				Name:       "train-js-worker-0",
				Controller: &isCtrl,
			}},
			Finalizers: []string{"batch.kubernetes.io/job-tracking", "custom/keep"},
		},
	}
	disownPod.Annotations[AnnotationDisownedOnPreemption] = "true"
	StripControllerTracking(disownPod)
	if len(disownPod.OwnerReferences) != 0 {
		t.Fatalf("expected OwnerReferences stripped, got %+v", disownPod.OwnerReferences)
	}
	if disownPod.Labels[LabelEnabled] != "" {
		t.Fatalf("expected LabelEnabled stripped, got %q", disownPod.Labels[LabelEnabled])
	}
	if disownPod.Labels[LabelMigration] != "train-js-worker-0" {
		t.Fatalf("expected LabelMigration=train-js-worker-0 preserved/backfilled, got %q", disownPod.Labels[LabelMigration])
	}
	if _, ok := ResolvePodTarget(disownPod); ok {
		t.Fatalf("expected disowned pod not to re-resolve as standalone KindPod")
	}
}

func TestIsSlurmPodAndHasPrivilegedContainer(t *testing.T) {
	if isSlurm, detail := IsSlurmPod(nil); isSlurm || detail != "" {
		t.Fatalf("expected nil pod IsSlurmPod=(false, \"\"), got (%v, %q)", isSlurm, detail)
	}
	if isPriv, cname := HasPrivilegedContainer(nil); isPriv || cname != "" {
		t.Fatalf("expected nil pod HasPrivilegedContainer=(false, \"\"), got (%v, %q)", isPriv, cname)
	}

	privFalse := false
	privTrue := true
	nonSlurmPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pytorch-worker-0",
			Labels: map[string]string{LabelReplicatedJobName: "worker", "app.kubernetes.io/name": "pytorch"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       KindJob,
				Name:       "pytorch-worker-0",
			}},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{
				Name:            "init-weights",
				Command:         []string{"/bin/sh", "-c"},
				Args:            []string{"echo ready"},
				SecurityContext: &corev1.SecurityContext{Privileged: &privFalse},
			}},
			Containers: []corev1.Container{{
				Name:    "trainer",
				Command: []string{"python3"},
				Args:    []string{"train.py"},
			}},
		},
	}
	if isSlurm, detail := IsSlurmPod(nonSlurmPod); isSlurm {
		t.Fatalf("expected non-Slurm PyTorch/JobSet pod to return false, got detail=%q", detail)
	}
	if isPriv, cname := HasPrivilegedContainer(nonSlurmPod); isPriv {
		t.Fatalf("expected non-privileged pod to return false, got cname=%q", cname)
	}

	slurmCases := []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "ownerReference Kind NodeSet",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{{Kind: "NodeSet", Name: "gpu-spot"}},
				},
			},
		},
		{
			name: "ownerReference APIVersion slinky.slurm.net",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					OwnerReferences: []metav1.OwnerReference{{APIVersion: "slinky.slurm.net/v1beta1", Kind: "SlurmNode", Name: "gpu-0"}},
				},
			},
		},
		{
			name: "label prefix nodeset.slinky.slurm.net/",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"nodeset.slinky.slurm.net/pod-name": "gpu-spot-0"},
				},
			},
		},
		{
			name: "label prefix slurm.gke.io/",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"slurm.gke.io/partition": "a3"},
				},
			},
		},
		{
			name: "label prefix k8s-bridge.x-k8s.io/",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"k8s-bridge.x-k8s.io/slurm-job-id": "42"},
				},
			},
		},
		{
			name: "label app.kubernetes.io/name=slurmd",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app.kubernetes.io/name": "slurmd"},
				},
			},
		},
		{
			name: "label jobset.sigs.k8s.io/replicatedjob-name=slurmd",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{LabelReplicatedJobName: "slurmd"},
				},
			},
		},
		{
			name: "container named slurmd",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "slurmd", Image: "slurmd:26.05"}},
				},
			},
		},
		{
			name: "secondary container named slurmstepd",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "helper", Image: "busybox"},
						{Name: "slurmstepd", Image: "slurmd:26.05"},
					},
				},
			},
		},
		{
			name: "initContainer named slurmd",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{Name: "slurmd", Image: "slurmd:26.05"}},
					Containers:     []corev1.Container{{Name: "worker", Image: "ubuntu"}},
				},
			},
		},
		{
			name: "container Command[0] basename slurmd",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "compute", Command: []string{"/usr/sbin/slurmd", "-D"}}},
				},
			},
		},
		{
			name: "initContainer Args[0] basename slurmd",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{Name: "boot", Args: []string{"/opt/slurm/sbin/slurmd"}}},
					Containers:     []corev1.Container{{Name: "compute", Image: "ubuntu"}},
				},
			},
		},
	}
	for _, tc := range slurmCases {
		t.Run(tc.name, func(t *testing.T) {
			ok, detail := IsSlurmPod(tc.pod)
			if !ok || strings.TrimSpace(detail) == "" {
				t.Fatalf("expected IsSlurmPod(%s) == (true, non-empty), got (%v, %q)", tc.name, ok, detail)
			}
		})
	}

	privMainPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "sidecar"},
				{Name: "priv-worker", SecurityContext: &corev1.SecurityContext{Privileged: &privTrue}},
			},
		},
	}
	if ok, cname := HasPrivilegedContainer(privMainPod); !ok || cname != "priv-worker" {
		t.Fatalf("expected HasPrivilegedContainer=(true, \"priv-worker\"), got (%v, %q)", ok, cname)
	}

	privInitPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{
				{Name: "priv-sysctl", SecurityContext: &corev1.SecurityContext{Privileged: &privTrue}},
			},
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}
	if ok, cname := HasPrivilegedContainer(privInitPod); !ok || cname != "priv-sysctl" {
		t.Fatalf("expected HasPrivilegedContainer=(true, \"priv-sysctl\"), got (%v, %q)", ok, cname)
	}
}

func TestSEC06BlockOwnerDeletionRequiredAndSpecFingerprintInvariance(t *testing.T) {
	isCtrl := true
	blockFalse := false

	validPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-worker-0",
			Namespace: "ml",
			Labels: map[string]string{
				LabelEnabled:      "true",
				LabelBatchJobName: "job-worker",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               KindJob,
				Name:               "job-worker",
				UID:                "uid-job-worker",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			ServiceAccountName: "default",
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "gcr.io/ml/pytorch:2.5",
				Command: []string{"python3", "train.py"},
				Args:    []string{"--epochs=10"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
					},
				},
			}},
		},
	}
	if _, ok := FindControllerOwnerRef(validPod, KindJob); !ok {
		t.Fatal("expected FindControllerOwnerRef to accept controller=true + blockOwnerDeletion=true")
	}
	if _, ok := ResolvePodTarget(validPod); !ok {
		t.Fatal("expected ResolvePodTarget to accept valid controller-owned pod")
	}

	nilBlockPod := validPod.DeepCopy()
	nilBlockPod.OwnerReferences[0].BlockOwnerDeletion = nil
	if _, ok := FindControllerOwnerRef(nilBlockPod, KindJob); ok {
		t.Fatal("expected FindControllerOwnerRef to reject BlockOwnerDeletion=nil")
	}
	if _, ok := ResolvePodTarget(nilBlockPod); ok {
		t.Fatal("expected ResolvePodTarget to reject BlockOwnerDeletion=nil")
	}

	falseBlockPod := validPod.DeepCopy()
	falseBlockPod.OwnerReferences[0].BlockOwnerDeletion = &blockFalse
	if _, ok := FindControllerOwnerRef(falseBlockPod, KindJob); ok {
		t.Fatal("expected FindControllerOwnerRef to reject BlockOwnerDeletion=false")
	}
	if _, ok := ResolvePodTarget(falseBlockPod); ok {
		t.Fatal("expected ResolvePodTarget to reject BlockOwnerDeletion=false")
	}

	// Verify ComputePodSpecFingerprint matches across Job template (empty SA), cold-start cuinterpose pod,
	// and warm-restore snapshot-restore-proxy pod, while detecting SA/image/command tampering.
	jobTemplateSpec := validPod.Spec.DeepCopy()
	jobTemplateSpec.ServiceAccountName = ""
	baseFP := ComputePodSpecFingerprint(KindJob, jobTemplateSpec)
	if baseFP == "" {
		t.Fatal("expected non-empty fingerprint")
	}
	if got := ComputePodSpecFingerprint(KindJob, &validPod.Spec); got != baseFP {
		t.Fatalf("expected default SA pod fingerprint %q to match empty-SA template %q", got, baseFP)
	}

	coldMutated := validPod.Spec.DeepCopy()
	coldMutated.InitContainers = []corev1.Container{{Name: "hibernaut-cuinterpose-init", Image: "init:v1"}}
	coldMutated.Containers[0].Command = []string{
		"/tmp/snapshot-cuda/cuinterpose-launch", "--library", "/tmp/snapshot-cuda/libcuinterpose.so", "--",
		"python3", "train.py",
	}
	coldMutated.Containers[0].Env = []corev1.EnvVar{{
		Name:  "HIBERNAUT_COLD_RESTART_CMD_JSON",
		Value: `["/tmp/snapshot-cuda/cuinterpose-launch","--library","/tmp/snapshot-cuda/libcuinterpose.so","--","python3","train.py","--epochs=10"]`,
	}}
	if got := ComputePodSpecFingerprint(KindJob, coldMutated); got != baseFP {
		t.Fatalf("expected cold-mutated pod fingerprint %q to equal base %q", got, baseFP)
	}

	warmMutated := coldMutated.DeepCopy()
	warmMutated.Containers[0].Command = []string{"/snapshot-control/snapshot-restore-proxy"}
	warmMutated.Containers[0].Args = nil
	if got := ComputePodSpecFingerprint(KindJob, warmMutated); got != baseFP {
		t.Fatalf("expected warm-mutated pod fingerprint %q to equal base %q", got, baseFP)
	}

	hijackSA := validPod.Spec.DeepCopy()
	hijackSA.ServiceAccountName = "cluster-admin-sa"
	if got := ComputePodSpecFingerprint(KindJob, hijackSA); got == baseFP {
		t.Fatal("expected different ServiceAccountName to alter fingerprint")
	}
	hijackCmd := validPod.Spec.DeepCopy()
	hijackCmd.Containers[0].Args = []string{"--exfiltrate"}
	if got := ComputePodSpecFingerprint(KindJob, hijackCmd); got == baseFP {
		t.Fatal("expected tampered container args to alter fingerprint")
	}
}

func TestSEC09PodRequiresSecurityBypass(t *testing.T) {
	cleanPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Ports: []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 8080}},
			}},
		},
	}
	if bypass, reason := PodRequiresSecurityBypass(cleanPod); bypass {
		t.Fatalf("expected clean pod not to bypass, got %q", reason)
	}

	unmasked := corev1.UnmaskedProcMount
	cases := []struct {
		name   string
		mutate func(p *corev1.Pod)
	}{
		{
			name: "hostPath volume",
			mutate: func(p *corev1.Pod) {
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "host-mnt",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/mnt/ssd"}},
				}}
			},
		},
		{
			name: "CAP_SYS_ADMIN on container",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"CAP_SYS_ADMIN"}},
				}
			},
		},
		{
			name: "SYS_PTRACE without CAP prefix on initContainer",
			mutate: func(p *corev1.Pod) {
				p.Spec.InitContainers = []corev1.Container{{
					Name: "debug-init",
					SecurityContext: &corev1.SecurityContext{
						Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SYS_PTRACE"}},
					},
				}}
			},
		},
		{
			name: "CAP_SYS_RAWIO",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"CAP_SYS_RAWIO"}},
				}
			},
		},
		{
			name: "DAC_READ_SEARCH",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"DAC_READ_SEARCH"}},
				}
			},
		},
		{
			name: "ALL capabilities",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"ALL"}},
				}
			},
		},
		{
			name: "UnmaskedProcMount",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					ProcMount: &unmasked,
				}
			},
		},
		{
			name: "Pod SeccompProfile Unconfined",
			mutate: func(p *corev1.Pod) {
				p.Spec.SecurityContext = &corev1.PodSecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
				}
			},
		},
		{
			name: "Container SeccompProfile Unconfined",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeUnconfined},
				}
			},
		},
		{
			name: "ephemeralContainers present",
			mutate: func(p *corev1.Pod) {
				p.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
					EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debugger", Image: "busybox"},
				}}
			},
		},
		{
			name: "hostPort 18443",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 18443}}
			},
		},
		{
			name: "hostPort 2113",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].Ports = []corev1.ContainerPort{{ContainerPort: 8080, HostPort: 2113}}
			},
		},
		{
			name: "shareProcessNamespace true",
			mutate: func(p *corev1.Pod) {
				tr := true
				p.Spec.ShareProcessNamespace = &tr
			},
		},
		{
			name: "volumeMount at /etc",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "shared-etc", MountPath: "/etc"}}
			},
		},
		{
			name: "volumeMount at /etc/ld.so.preload",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "preload", MountPath: "/etc/ld.so.preload"}}
			},
		},
		{
			name: "initContainer volumeMount at /etc/ld.so.conf.d/custom.conf",
			mutate: func(p *corev1.Pod) {
				p.Spec.InitContainers = []corev1.Container{{
					Name:         "init-cfg",
					Image:        "busybox",
					VolumeMounts: []corev1.VolumeMount{{Name: "ldconf", MountPath: "/etc/ld.so.conf.d/custom.conf"}},
				}}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := cleanPod.DeepCopy()
			tc.mutate(p)
			bypass, reason := PodRequiresSecurityBypass(p)
			if !bypass || strings.TrimSpace(reason) == "" {
				t.Fatalf("expected PodRequiresSecurityBypass(%s)=(true, non-empty), got (%v, %q)", tc.name, bypass, reason)
			}
		})
	}

	for _, allowedMount := range []string{"/etc/localtime", "/etc/ssl/certs", "/etc/ssl/certs/ca-certificates.crt", "/etc/pki/tls", "/workspace"} {
		t.Run("allowed mount "+allowedMount, func(t *testing.T) {
			p := cleanPod.DeepCopy()
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "cfg", MountPath: allowedMount, ReadOnly: true}}
			if bypass, reason := PodRequiresSecurityBypass(p); bypass {
				t.Fatalf("expected harmless mount %q to be allowed, got bypass=(%v, %q)", allowedMount, bypass, reason)
			}
		})
	}
}

func TestREL02HasExplicitWorkloadKeyIgnoresWebhookDefault(t *testing.T) {
	injectedDefault := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "team-a",
			Name:      "train-job-abcde",
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				AnnotationMigrationName:     "train-job",
				AnnotationWorkloadKey:       "team-a/train-job",
				AnnotationFallbackPolicy:    FallbackColdRestart,
			},
		},
	}
	if HasExplicitWorkloadKey(injectedDefault) {
		t.Fatal("expected HasExplicitWorkloadKey=false when webhook stamped default <ns>/<migration-name> annotation")
	}

	injectedCustomAnn := injectedDefault.DeepCopy()
	injectedCustomAnn.Annotations[AnnotationWorkloadKey] = "team-a/custom-logical-key"
	if !HasExplicitWorkloadKey(injectedCustomAnn) {
		t.Fatal("expected HasExplicitWorkloadKey=true when annotation carries non-default custom workload-key")
	}

	injectedCustomLabel := injectedDefault.DeepCopy()
	injectedCustomLabel.Labels = map[string]string{LabelWorkloadKey: "custom-label-key"}
	if !HasExplicitWorkloadKey(injectedCustomLabel) {
		t.Fatal("expected HasExplicitWorkloadKey=true when label carries explicit workload-key")
	}
}

func TestRC11SEC1LoaderConfigAndTmpMountBypass(t *testing.T) {
	roTrue := true
	roFalse := false

	for _, unsafePath := range []string{
		"/",
		"/etc",
		"/etc/ld.so.preload",
		"/etc/ld.so.cache",
		"/etc/ld.so.conf",
		"/etc/ld.so.conf.d",
		"/etc/ld.so.conf.d/00-nvidia.conf",
		"/etc/ld.so.custom",
		"etc/ld.so.conf",
	} {
		if !IsUnsafeLoaderConfigMountPath(unsafePath) {
			t.Fatalf("expected IsUnsafeLoaderConfigMountPath(%q)=true", unsafePath)
		}
	}
	for _, safePath := range []string{
		"",
		"/etc/localtime",
		"/etc/ssl/certs",
		"/etc/ssl/certs/ca-certificates.crt",
		"/etc/pki/tls",
		"/etc/hosts",
		"/etc/resolv.conf",
		"/workspace",
	} {
		if IsUnsafeLoaderConfigMountPath(safePath) {
			t.Fatalf("expected IsUnsafeLoaderConfigMountPath(%q)=false", safePath)
		}
	}

	if got := HibernautTmpVolumeName(0); got != "hibernaut-tmp" {
		t.Fatalf("HibernautTmpVolumeName(0)=%q, want hibernaut-tmp", got)
	}
	if got := HibernautTmpVolumeName(1); got != "hibernaut-tmp-1" {
		t.Fatalf("HibernautTmpVolumeName(1)=%q, want hibernaut-tmp-1", got)
	}
	if !IsHibernautTmpVolumeName("hibernaut-tmp") || !IsHibernautTmpVolumeName("hibernaut-tmp-0") || !IsHibernautTmpVolumeName("hibernaut-tmp-2") {
		t.Fatal("expected IsHibernautTmpVolumeName to accept hibernaut-tmp and hibernaut-tmp-<idx>")
	}
	if IsHibernautTmpVolumeName("user-tmp") || IsHibernautTmpVolumeName("hibernaut-tmp-foo") || IsHibernautTmpVolumeName("hibernaut-tmp--1") {
		t.Fatal("expected IsHibernautTmpVolumeName to reject non-matching names")
	}

	bypassCases := []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "user emptyDir at /tmp",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "scratch-tmp",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "scratch-tmp", MountPath: "/tmp"}},
					}},
				},
			},
		},
		{
			name: "user PVC beneath /tmp/foo",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name: "pvc-tmp",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-pvc"},
						},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "pvc-tmp", MountPath: "/tmp/foo"}},
					}},
				},
			},
		},
		{
			name: "user ConfigMap spoofed as hibernaut-tmp",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name: "hibernaut-tmp",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "evil-cm"}},
						},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/tmp"}},
					}},
				},
			},
		},
		{
			name: "user Secret at /tmp/secrets",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "sec-vol",
						VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "my-sec"}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "sec-vol", MountPath: "/tmp/secrets"}},
					}},
				},
			},
		},
		{
			name: "shared hibernaut-tmp across two readOnlyRootFilesystem containers",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-tmp",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{
						{
							Name:            "trainer",
							Image:           "pytorch:2.5",
							SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
							VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/tmp"}},
						},
						{
							Name:            "sidecar",
							Image:           "busybox",
							SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
							VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/tmp"}},
						},
					},
				},
			},
		},
		{
			name: "hibernaut-tmp shared with initContainer at /workspace",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-tmp",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					InitContainers: []corev1.Container{{
						Name:         "prep",
						Image:        "busybox",
						VolumeMounts: []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/workspace"}},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/tmp"}},
					}},
				},
			},
		},
		{
			name: "hibernaut-tmp on container with readOnlyRootFilesystem=false",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-tmp",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roFalse},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp", MountPath: "/tmp"}},
					}},
				},
			},
		},
		{
			name: "snapshot-cuda mounted writable on main container",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-cuda",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda", ReadOnly: false}},
					}},
				},
			},
		},
		{
			name: "volumeMount at /etc/ld.so.conf.d directory",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "ldconf",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "ldconf", MountPath: "/etc/ld.so.conf.d"}},
					}},
				},
			},
		},
	}

	for _, tc := range bypassCases {
		t.Run(tc.name, func(t *testing.T) {
			bypass, reason := PodRequiresSecurityBypass(tc.pod)
			if !bypass || strings.TrimSpace(reason) == "" {
				t.Fatalf("expected PodRequiresSecurityBypass(%s)=(true, non-empty), got (%v, %q)", tc.name, bypass, reason)
			}
		})
	}

	unmutatedMultiRO := &corev1.Pod{
		Spec: corev1.PodSpec{
			ServiceAccountName: "trainer-sa",
			Volumes: []corev1.Volume{{
				Name:         "ca-certs",
				VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "certs"}}},
			}},
			Containers: []corev1.Container{
				{
					Name:            "trainer",
					Image:           "pytorch:2.5",
					Command:         []string{"python3", "train.py"},
					SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
					VolumeMounts:    []corev1.VolumeMount{{Name: "ca-certs", MountPath: "/etc/ssl/certs", ReadOnly: true}},
				},
				{
					Name:            "metrics-sidecar",
					Image:           "exporter:1.0",
					Command:         []string{"/exporter"},
					SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
				},
			},
		},
	}
	if bypass, reason := PodRequiresSecurityBypass(unmutatedMultiRO); bypass {
		t.Fatalf("expected unmutated multi-container readOnlyRootFilesystem pod with /etc/ssl/certs not to bypass, got %q", reason)
	}

	mutatedMultiRO := unmutatedMultiRO.DeepCopy()
	mutatedMultiRO.Spec.Volumes = append(mutatedMultiRO.Spec.Volumes,
		corev1.Volume{Name: "snapshot-control", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
		corev1.Volume{Name: "snapshot-cuda", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
		corev1.Volume{Name: "hibernaut-tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "hibernaut-tmp-1", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "hibernaut-criu-work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "hibernaut-criu-work-1", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)
	mutatedMultiRO.Spec.InitContainers = []corev1.Container{{
		Name:  "hibernaut-cuinterpose-init",
		Image: "init:v1",
		VolumeMounts: []corev1.VolumeMount{
			{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda"},
			{Name: "snapshot-control", MountPath: "/snapshot-control"},
		},
	}}
	mutatedMultiRO.Spec.Containers[0].Command = []string{
		"/tmp/snapshot-cuda/cuinterpose-launch", "--library", "/tmp/snapshot-cuda/libcuinterpose.so", "--",
		"python3", "train.py",
	}
	mutatedMultiRO.Spec.Containers[0].VolumeMounts = append(mutatedMultiRO.Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: "snapshot-control", MountPath: "/snapshot-control"},
		corev1.VolumeMount{Name: "hibernaut-tmp", MountPath: "/tmp"},
		corev1.VolumeMount{Name: "hibernaut-criu-work", MountPath: "/var/criu-work"},
		corev1.VolumeMount{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda", ReadOnly: true},
	)
	mutatedMultiRO.Spec.Containers[1].VolumeMounts = append(mutatedMultiRO.Spec.Containers[1].VolumeMounts,
		corev1.VolumeMount{Name: "hibernaut-tmp-1", MountPath: "/tmp"},
		corev1.VolumeMount{Name: "hibernaut-criu-work-1", MountPath: "/var/criu-work"},
	)

	if bypass, reason := PodRequiresSecurityBypass(mutatedMultiRO); bypass {
		t.Fatalf("expected webhook-mutated multi-container readOnlyRootFilesystem GPU pod not to bypass on reconcile/agent check, got %q", reason)
	}

	fpBefore := ComputePodSpecFingerprint(KindJob, &unmutatedMultiRO.Spec)
	fpAfter := ComputePodSpecFingerprint(KindJob, &mutatedMultiRO.Spec)
	if fpBefore == "" || fpBefore != fpAfter {
		t.Fatalf("ComputePodSpecFingerprint changed across per-container hibernaut-tmp* mutation: before=%q after=%q", fpBefore, fpAfter)
	}
}

func TestP01ReservedHibernautMountAndVolumeIsolation(t *testing.T) {
	roTrue := true
	roFalse := false
	sidecarAlways := corev1.ContainerRestartPolicyAlways

	// 1. PodHasReservedHibernautMountOrVolume on unmutated Pods / PodTemplateSpecs.
	reservedVolNames := []string{
		"hibernaut-tmp",
		"hibernaut-tmp-0",
		"hibernaut-tmp-1",
		"hibernaut-tmp-custom",
		"hibernaut-criu-work",
		"hibernaut-criu-work-0",
		"hibernaut-criu-work-1",
		"snapshot-control",
		"snapshot-cuda",
		"hibernaut-cuinterpose",
		"spot-bin",
	}
	for _, vName := range reservedVolNames {
		unmounted := &corev1.Pod{
			Spec: corev1.PodSpec{
				Volumes:    []corev1.Volume{{Name: vName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		if has, reason := PodHasReservedHibernautMountOrVolume(unmounted); !has || reason == "" {
			t.Fatalf("expected unmounted reserved volume %q to be rejected by PodHasReservedHibernautMountOrVolume, got (%v, %q)", vName, has, reason)
		}
		mountedNonTmp := &corev1.Pod{
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{{Name: vName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
				Containers: []corev1.Container{{
					Name:         "trainer",
					Image:        "pytorch:2.5",
					VolumeMounts: []corev1.VolumeMount{{Name: vName, MountPath: "/mnt/shared"}},
				}},
			},
		}
		if has, reason := PodHasReservedHibernautMountOrVolume(mountedNonTmp); !has || reason == "" {
			t.Fatalf("expected reserved volume %q mounted at /mnt/shared to be rejected, got (%v, %q)", vName, has, reason)
		}
	}

	reservedPaths := []string{
		"/tmp",
		"/tmp/sub",
		"/var",
		"/var/criu-work",
		"/var/criu-work/sub",
		"/snapshot-control",
		"/snapshot-control/sub",
		"/spot-bin",
		"/spot-bin/sub",
	}
	for _, mPath := range reservedPaths {
		for _, role := range []string{"Container", "InitContainer", "EphemeralContainer"} {
			p := &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes:    []corev1.Volume{{Name: "user-vol", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
					Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
				},
			}
			vm := corev1.VolumeMount{Name: "user-vol", MountPath: mPath}
			switch role {
			case "Container":
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{vm}
			case "InitContainer":
				p.Spec.InitContainers = []corev1.Container{{Name: "user-init", Image: "busybox", VolumeMounts: []corev1.VolumeMount{vm}}}
			case "EphemeralContainer":
				p.Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg", Image: "busybox", VolumeMounts: []corev1.VolumeMount{vm}}}}
			}
			if has, reason := PodHasReservedHibernautMountOrVolume(p); !has || reason == "" {
				t.Fatalf("expected %s mount at %q to be rejected by PodHasReservedHibernautMountOrVolume, got (%v, %q)", role, mPath, has, reason)
			}
		}
	}

	allowedUnmutated := &corev1.Pod{
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
				{Name: "var-log", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "dshm", MountPath: "/dev/shm"},
					{Name: "var-log", MountPath: "/var/log/app"},
				},
			}},
		},
	}
	if has, reason := PodHasReservedHibernautMountOrVolume(allowedUnmutated); has {
		t.Fatalf("expected dshm + /var/log/app unmutated pod to be allowed, got %q", reason)
	}
	if bypass, reason := PodRequiresSecurityBypass(allowedUnmutated); bypass {
		t.Fatalf("expected dshm + /var/log/app pod not to trigger PodRequiresSecurityBypass, got %q", reason)
	}

	// 2. PodRequiresSecurityBypass on /var, /var/criu-work, /snapshot-control, /spot-bin, snapshot-cuda, and sidecars.
	secBypassCases := []struct {
		name string
		pod  *corev1.Pod
	}{
		{
			name: "user volume mounted at /var covering /var/criu-work",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes:    []corev1.Volume{{Name: "var-vol", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
					Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5", VolumeMounts: []corev1.VolumeMount{{Name: "var-vol", MountPath: "/var"}}}},
				},
			},
		},
		{
			name: "hibernaut-criu-work backed by ConfigMap",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-criu-work",
						VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "evil-cm"}}},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-criu-work", MountPath: "/var/criu-work"}},
					}},
				},
			},
		},
		{
			name: "hibernaut-criu-work backed by Memory emptyDir instead of default medium",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-criu-work",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-criu-work", MountPath: "/var/criu-work"}},
					}},
				},
			},
		},
		{
			name: "hibernaut-criu-work shared across containers[0] and containers[1]",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-criu-work",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{
						{
							Name:            "trainer",
							Image:           "pytorch:2.5",
							SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
							VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-criu-work", MountPath: "/var/criu-work"}},
						},
						{
							Name:            "sidecar",
							Image:           "busybox",
							SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
							VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-criu-work", MountPath: "/mnt/shared"}},
						},
					},
				},
			},
		},
		{
			name: "hibernaut-criu-work mounted with subPath or readOnly or roRoot=false",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-criu-work",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:            "trainer",
						Image:           "pytorch:2.5",
						SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roFalse},
						VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-criu-work", MountPath: "/var/criu-work"}},
					}},
				},
			},
		},
		{
			name: "snapshot-control mounted on containers[1]",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-control",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{
						{Name: "trainer", Image: "pytorch:2.5", VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}}},
						{Name: "sidecar", Image: "busybox", VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/mnt/ctrl"}}},
					},
				},
			},
		},
		{
			name: "snapshot-control mounted on user initContainer",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-control",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					InitContainers: []corev1.Container{{
						Name:         "user-init",
						Image:        "busybox",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
					}},
				},
			},
		},
		{
			name: "snapshot-control mounted on native sidecar initContainer impersonating hibernaut-restore-init",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-control",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					InitContainers: []corev1.Container{{
						Name:          "hibernaut-restore-init",
						Image:         "busybox",
						RestartPolicy: &sidecarAlways,
						VolumeMounts:  []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
					}},
				},
			},
		},
		{
			name: "snapshot-cuda mounted on containers[1] at /mnt/cuda",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-cuda",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
					}},
					InitContainers: []corev1.Container{{
						Name:         "hibernaut-cuinterpose-init",
						Image:        "init:v1",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda"}},
					}},
					Containers: []corev1.Container{
						{Name: "trainer", Image: "pytorch:2.5", VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda", ReadOnly: true}}},
						{Name: "sidecar", Image: "busybox", VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-cuda", MountPath: "/mnt/cuda", ReadOnly: true}}},
					},
				},
			},
		},
		{
			name: "snapshot-cuda with default disk medium instead of Memory",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "snapshot-cuda",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-cuda", MountPath: "/tmp/snapshot-cuda", ReadOnly: true}},
					}},
				},
			},
		},
		{
			name: "hibernaut-cuinterpose reserved volume name",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-cuinterpose",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}},
					}},
					Containers: []corev1.Container{{
						Name:         "trainer",
						Image:        "pytorch:2.5",
						VolumeMounts: []corev1.VolumeMount{{Name: "hibernaut-cuinterpose", MountPath: "/tmp/snapshot-cuda", ReadOnly: true}},
					}},
				},
			},
		},
		{
			name: "sidecar mounting hibernaut-tmp at /mnt/anything",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{
						Name:         "hibernaut-tmp-1",
						VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
					}},
					Containers: []corev1.Container{
						{Name: "trainer", Image: "pytorch:2.5"},
						{
							Name:            "sidecar",
							Image:           "busybox",
							SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: &roTrue},
							VolumeMounts:    []corev1.VolumeMount{{Name: "hibernaut-tmp-1", MountPath: "/mnt/anything"}},
						},
					},
				},
			},
		},
	}
	for _, tc := range secBypassCases {
		t.Run(tc.name, func(t *testing.T) {
			if bypass, reason := PodRequiresSecurityBypass(tc.pod); !bypass || strings.TrimSpace(reason) == "" {
				t.Fatalf("expected PodRequiresSecurityBypass(%s)=(true, non-empty), got (%v, %q)", tc.name, bypass, reason)
			}
		})
	}

	// Legitimate warm-restore mutated pod (hibernaut-restore-init + containers[0] mounting snapshot-control).
	warmMutatedOK := &corev1.Pod{
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "snapshot-control",
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}},
			InitContainers: []corev1.Container{{
				Name:         "hibernaut-restore-init",
				Image:        "init:v1",
				VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
			}},
			Containers: []corev1.Container{{
				Name:         "trainer",
				Image:        "pytorch:2.5",
				VolumeMounts: []corev1.VolumeMount{{Name: "snapshot-control", MountPath: "/snapshot-control"}},
			}},
		},
	}
	if bypass, reason := PodRequiresSecurityBypass(warmMutatedOK); bypass {
		t.Fatalf("expected legitimate warm-restore pod with hibernaut-restore-init not to bypass, got %q", reason)
	}
}

func TestTwoPhaseStripControllerOwnershipAndJobTrackingFinalizer(t *testing.T) {
	isCtrl := true
	now := metav1.Now()
	zeroGrace := int64(0)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:                       "spot-job-abcde",
			Namespace:                  "default",
			DeletionTimestamp:          &now,
			DeletionGracePeriodSeconds: &zeroGrace,
			Labels: map[string]string{
				LabelEnabled:                         "true",
				LabelBatchJobName:                    "spot-job",
				LabelLegacyJobName:                   "spot-job",
				"controller-uid":                     "uid-job-1",
				"batch.kubernetes.io/controller-uid": "uid-job-1",
				LabelJobSetName:                      "js-parent",
				"jobset.sigs.k8s.io/coordinator":     "spot-job-0",
				"training.kubeflow.org/job-role":     "master",
				"app":                                "keep-me",
			},
			Annotations: map[string]string{
				AnnotationMigrationName: "spot-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               KindJob,
				Name:               "spot-job",
				UID:                "uid-job-1",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
			Finalizers: []string{JobTrackingFinalizer, "custom/keep"},
		},
	}

	if gotJob := ParentBatchJobName(pod); gotJob != "spot-job" {
		t.Fatalf("ParentBatchJobName = %q, want spot-job", gotJob)
	}

	// Phase 1: strip OwnerReferences and controller-tracking labels while preserving job-tracking finalizer.
	changed, hadJobTracking := StripControllerOwnershipKeepFinalizers(pod)
	if !changed || !hadJobTracking {
		t.Fatalf("expected changed=true and hadJobTracking=true, got changed=%v hadJobTracking=%v", changed, hadJobTracking)
	}
	if len(pod.OwnerReferences) != 0 {
		t.Fatalf("expected OwnerReferences stripped in Phase 1, got %+v", pod.OwnerReferences)
	}
	if !slices.Equal(pod.Finalizers, []string{JobTrackingFinalizer, "custom/keep"}) {
		t.Fatalf("Phase 1 must preserve Finalizers intact, got %v", pod.Finalizers)
	}
	if pod.Labels[LabelMigration] != "spot-job" || pod.Labels["app"] != "keep-me" {
		t.Fatalf("expected LabelMigration and user label preserved, got %+v", pod.Labels)
	}
	for _, k := range []string{
		LabelEnabled, LabelBatchJobName, LabelLegacyJobName,
		"controller-uid", "batch.kubernetes.io/controller-uid",
		LabelJobSetName, "jobset.sigs.k8s.io/coordinator", "training.kubeflow.org/job-role",
	} {
		if _, exists := pod.Labels[k]; exists {
			t.Fatalf("expected controller label %q stripped in Phase 1, still present in %+v", k, pod.Labels)
		}
	}

	// Idempotent re-call after Phase 1: changed=false, hadJobTracking=true.
	changedAgain, hadJobTrackingAgain := StripControllerOwnershipKeepFinalizers(pod)
	if changedAgain || !hadJobTrackingAgain {
		t.Fatalf("expected second Phase 1 call to report changed=false hadJobTracking=true, got (%v, %v)", changedAgain, hadJobTrackingAgain)
	}

	// Phase 2: remove batch.kubernetes.io/job-tracking while preserving non-Job finalizers.
	if !StripJobTrackingFinalizer(pod) {
		t.Fatal("expected StripJobTrackingFinalizer to return true")
	}
	if !slices.Equal(pod.Finalizers, []string{"custom/keep"}) {
		t.Fatalf("expected only custom/keep finalizer after Phase 2, got %v", pod.Finalizers)
	}
	if StripJobTrackingFinalizer(pod) {
		t.Fatal("expected StripJobTrackingFinalizer to return false when already stripped")
	}

	// FixedPodIdentity StatefulSet pod must never be mutated by either phase.
	stsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-sts-0",
			Namespace: "default",
			Labels: map[string]string{
				LabelEnabled:            "true",
				LabelAllowStatefulSet:   "true",
				LabelStatefulSetPodName: "trainer-sts-0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               KindStatefulSet,
				Name:               "trainer-sts",
				UID:                "uid-sts",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
			Finalizers: []string{JobTrackingFinalizer},
		},
	}
	if c1, h1 := StripControllerOwnershipKeepFinalizers(stsPod); c1 || h1 {
		t.Fatalf("expected FixedPodIdentity Phase 1 to be no-op, got (%v, %v)", c1, h1)
	}
	if StripJobTrackingFinalizer(stsPod) {
		t.Fatal("expected FixedPodIdentity Phase 2 to be no-op")
	}
	if len(stsPod.OwnerReferences) != 1 || !slices.Equal(stsPod.Finalizers, []string{JobTrackingFinalizer}) {
		t.Fatalf("expected FixedPodIdentity pod untouched, got owners=%+v finalizers=%v", stsPod.OwnerReferences, stsPod.Finalizers)
	}
}
