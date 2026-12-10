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
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestIsNumericDriverVersion(t *testing.T) {
	valid := []string{
		"580.82.07",
		"580.82",
		"570.124.06",
		"535.183.01.02",
		" 580.82.07 ",
	}
	for _, v := range valid {
		if !IsNumericDriverVersion(v) {
			t.Fatalf("IsNumericDriverVersion(%q) = false, want true", v)
		}
	}

	invalid := []string{
		"",
		"   ",
		"default",
		"latest",
		"disabled",
		"580",
		"580.",
		".82",
		"580..82",
		"580.82-rc1",
		"r580.82",
		"580.82.a7",
	}
	for _, v := range invalid {
		if IsNumericDriverVersion(v) {
			t.Fatalf("IsNumericDriverVersion(%q) = true, want false", v)
		}
	}
}

func TestExtractNodeKernelAndDriverVersionRejectsGKEChannelLabels(t *testing.T) {
	// 1. Standard GKE GPU node carrying channel label "default" or "latest" without NVML annotation -> driver must be ""!
	for _, channel := range []string{"default", "latest", "disabled"} {
		gkeNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name: "gke-gpu-pool-1",
				Labels: map[string]string{
					"cloud.google.com/gke-accelerator":        "nvidia-l4",
					"cloud.google.com/gke-gpu-driver-version": channel,
				},
			},
			Status: corev1.NodeStatus{
				NodeInfo: corev1.NodeSystemInfo{KernelVersion: "6.8.0-1021-gke"},
			},
		}
		gotKernel, gotDriver := ExtractNodeKernelAndDriverVersion(gkeNode, "other-node", "", "580.82.07")
		if gotKernel != "6.8.0-1021-gke" {
			t.Fatalf("kernel = %q, want 6.8.0-1021-gke", gotKernel)
		}
		if gotDriver != "" {
			t.Fatalf("channel label %q was misparsed as numeric driver %q", channel, gotDriver)
		}
	}

	// 2. Same GKE node once hibernaut-agent reports observed NVML driver via annotation -> returns numeric driver!
	annotatedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gke-gpu-pool-1",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator":        "nvidia-l4",
				"cloud.google.com/gke-gpu-driver-version": "default",
			},
			Annotations: map[string]string{
				AnnotationObservedGPUDriverVersion: "570.124.06",
			},
		},
		Status: corev1.NodeStatus{
			NodeInfo: corev1.NodeSystemInfo{KernelVersion: "6.8.0-1021-gke"},
		},
	}
	if _, gotDriver := ExtractNodeKernelAndDriverVersion(annotatedNode, "other-node", "", ""); gotDriver != "570.124.06" {
		t.Fatalf("expected observed annotation driver 570.124.06, got %q", gotDriver)
	}

	// 3. Numeric cloud.google.com/gke-gpu-driver-version or nvidia.com/cuda.driver.{major,minor,rev} labels work.
	cudaSplitNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gke-gpu-pool-2",
			Labels: map[string]string{
				"feature.node.kubernetes.io/kernel-version.full": "6.18.0-cos",
				"cloud.google.com/gke-gpu-driver-version":        "latest",
				"nvidia.com/cuda.driver.major":                   "580",
				"nvidia.com/cuda.driver.minor":                   "82",
				"nvidia.com/cuda.driver.rev":                     "07",
			},
		},
	}
	k, d := ExtractNodeKernelAndDriverVersion(cudaSplitNode, "", "", "")
	if k != "6.18.0-cos" || d != "580.82.07" {
		t.Fatalf("got kernel=%q driver=%q, want 6.18.0-cos / 580.82.07", k, d)
	}

	// 4. Caller fallback applies only on callerNode and only when numeric.
	callerBlank := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "caller-node"}}
	if ck, cd := ExtractNodeKernelAndDriverVersion(callerBlank, "caller-node", "6.8.0", "default"); ck != "6.8.0" || cd != "" {
		t.Fatalf("expected non-numeric callerDriver rejected, got kernel=%q driver=%q", ck, cd)
	}
	if ck, cd := ExtractNodeKernelAndDriverVersion(callerBlank, "caller-node", "6.8.0", "580.82.07"); ck != "6.8.0" || cd != "580.82.07" {
		t.Fatalf("expected numeric callerDriver accepted, got kernel=%q driver=%q", ck, cd)
	}
}

func TestNodeMatchingAndEvaluateClusterWideKernelOrDriverSkew(t *testing.T) {
	makeGPUNode := func(name, accel, gkeDriverLabel, observedAnnDriver, kernel string, ready, unsched bool, extraLabels map[string]string) *corev1.Node {
		lbls := map[string]string{
			"cloud.google.com/gke-accelerator":        accel,
			"cloud.google.com/gke-gpu-driver-version": gkeDriverLabel,
		}
		for k, v := range extraLabels {
			lbls[k] = v
		}
		var anns map[string]string
		if observedAnnDriver != "" {
			anns = map[string]string{AnnotationObservedGPUDriverVersion: observedAnnDriver}
		}
		condStatus := corev1.ConditionFalse
		if ready {
			condStatus = corev1.ConditionTrue
		}
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Labels:      lbls,
				Annotations: anns,
			},
			Spec: corev1.NodeSpec{Unschedulable: unsched},
			Status: corev1.NodeStatus{
				NodeInfo:    corev1.NodeSystemInfo{KernelVersion: kernel},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: condStatus}},
				Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			},
		}
	}

	ccObj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "hibernaut-spot-l4"},
			"spec": map[string]interface{}{
				"nodePoolConfig": map[string]interface{}{
					"nodeLabels": map[string]interface{}{
						"hibernaut.gke.io/pool": "spot-gpu",
					},
				},
				"priorities": []interface{}{
					map[string]interface{}{
						"gpu": map[string]interface{}{"type": "nvidia-l4", "count": int64(1)},
					},
				},
			},
		},
	}
	if gotTypes := ExtractComputeClassGPUTypes(ccObj); !slices.Equal(gotTypes, []string{"nvidia-l4"}) {
		t.Fatalf("ExtractComputeClassGPUTypes = %v, want [nvidia-l4]", gotTypes)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class": "hibernaut-spot-l4",
			},
			Affinity: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key:      "cloud.google.com/gke-accelerator",
								Operator: corev1.NodeSelectorOpIn,
								Values:   []string{"nvidia-l4"},
							}},
						}},
					},
				},
			},
		},
	}

	// Scenario A: Rolling driver upgrade in progress.
	// node-upgraded (caller) has NVML 580.82.07; peer node-old carries GKE label "default" and observed NVML 570.124.06!
	// Checkpoint wants 570.124.06 -> must return FALSE so Pod reschedules onto compatible peer node-old instead of ColdRestart!
	nodeUpgraded := makeGPUNode("node-upgraded", "nvidia-l4", "default", "580.82.07", "6.8.0-1021-gke", true, false, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	nodeCompatiblePeer := makeGPUNode("node-old", "nvidia-l4", "default", "570.124.06", "6.8.0-1021-gke", true, false, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{nodeUpgraded, nodeCompatiblePeer},
		pod, ccObj,
		"6.8.0-1021-gke", "570.124.06",
		"node-upgraded", "6.8.0-1021-gke", "580.82.07",
		nil, nil,
	) {
		t.Fatal("expected AllNodesMismatch=false when compatible peer node-old (570.124.06) is Ready")
	}

	// Scenario B: Peer node has only GKE channel label "default" and has NOT yet reported NVML driver.
	// Unknown peer driver must NOT be treated as a known mismatch!
	nodeUnreportedPeer := makeGPUNode("node-unreported", "nvidia-l4", "default", "", "6.8.0-1021-gke", true, false, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{nodeUpgraded, nodeUnreportedPeer},
		pod, ccObj,
		"6.8.0-1021-gke", "570.124.06",
		"node-upgraded", "6.8.0-1021-gke", "580.82.07",
		nil, nil,
	) {
		t.Fatal("expected AllNodesMismatch=false when peer node carries only channel label 'default' without numeric driver")
	}

	// Scenario C: All Ready matching GPU nodes have reported upgraded NVML driver 580.82.07 (via annotation or extraObservedDrivers),
	// while an unready/cordoned or different-GPU node still has 570.124.06 -> must return TRUE for immediate ColdRestart fast-fail!
	nodePeerUpgradedInMem := makeGPUNode("node-peer-2", "nvidia-l4", "latest", "", "6.8.0-1021-gke", true, false, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	nodeCordonedOld := makeGPUNode("node-cordoned", "nvidia-l4", "default", "570.124.06", "6.8.0-1021-gke", true, true, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	nodeOtherAccel := makeGPUNode("node-h100", "nvidia-h100-80gb", "default", "570.124.06", "6.8.0-1021-gke", true, false, map[string]string{"hibernaut.gke.io/pool": "spot-gpu"})
	if !EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{nodeUpgraded, nodePeerUpgradedInMem, nodeCordonedOld, nodeOtherAccel},
		pod, ccObj,
		"6.8.0-1021-gke", "570.124.06",
		"node-upgraded", "6.8.0-1021-gke", "580.82.07",
		map[string]string{"node-peer-2": "580.82.07"}, nil,
	) {
		t.Fatal("expected AllNodesMismatch=true when all Ready matching L4 nodes report 580.82.07 vs checkpoint 570.124.06")
	}
}

func TestEvaluateClusterWideKernelSkewZeroGPU(t *testing.T) {
	cpuSel := map[string]string{"hibernaut-enabled": "true", "team": "ml"}
	makeNode := func(name, kernel string, ready, unsched bool, lbls map[string]string, alloc corev1.ResourceList) *corev1.Node {
		condStatus := corev1.ConditionFalse
		if ready {
			condStatus = corev1.ConditionTrue
		}
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: lbls,
			},
			Spec: corev1.NodeSpec{Unschedulable: unsched},
			Status: corev1.NodeStatus{
				NodeInfo:    corev1.NodeSystemInfo{KernelVersion: kernel},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: condStatus}},
				Allocatable: alloc,
			},
		}
	}

	cpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-job-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				},
			}},
		},
	}

	cpuMismatch1 := makeNode("cpu-1", "6.12.0-gke", true, false,
		map[string]string{"hibernaut-enabled": "true", "team": "ml", "nvidia.com/gpu.present": "false"}, nil)
	cpuMismatch2 := makeNode("cpu-2", "6.12.0-gke", true, false,
		map[string]string{"hibernaut-enabled": "true", "team": "ml"}, nil)
	cpuMatch := makeNode("cpu-match", "6.8.0-gke", true, false,
		map[string]string{"hibernaut-enabled": "true", "team": "ml"}, nil)
	unlabeledSystemMatch := makeNode("kube-sys-1", "6.8.0-gke", true, false,
		map[string]string{"cloud.google.com/gke-nodepool": "default-pool"}, nil)
	gpuNodeMatch := makeNode("gpu-1", "6.8.0-gke", true, false,
		map[string]string{"hibernaut-enabled": "true", "team": "ml", "cloud.google.com/gke-accelerator": "nvidia-l4"},
		corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")})
	tpuNodeMatch := makeNode("tpu-1", "6.8.0-gke", true, false,
		map[string]string{"hibernaut-enabled": "true", "team": "ml", "cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice"},
		corev1.ResourceList{"google.com/tpu": resource.MustParse("4")})
	cordonedCPUMatch := makeNode("cpu-cordoned", "6.8.0-gke", true, true,
		map[string]string{"hibernaut-enabled": "true", "team": "ml"}, nil)

	// 1. All Ready labeled CPU nodes mismatch kernel, while unlabeled kube-system, GPU, TPU, and cordoned CPU nodes match kernel -> TRUE.
	if !EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{cpuMismatch1, cpuMismatch2, unlabeledSystemMatch, gpuNodeMatch, tpuNodeMatch, cordonedCPUMatch},
		cpuPod, nil,
		"6.8.0-gke", "", "cpu-1", "6.12.0-gke", "", nil, cpuSel,
	) {
		t.Fatal("expected 0-GPU kernel skew=true when all Ready labeled CPU nodes mismatch kernel (ignoring unlabeled/GPU/TPU/cordoned nodes)")
	}

	// 2. One Ready labeled CPU node matches kernel -> FALSE even when GPU driver values differ.
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{cpuMismatch1, cpuMatch},
		cpuPod, nil,
		"6.8.0-gke", "570.124.06", "cpu-1", "6.12.0-gke", "580.82.07",
		map[string]string{"cpu-match": "580.82.07"}, cpuSel,
	) {
		t.Fatal("expected 0-GPU kernel skew=false when a compatible Ready labeled CPU node exists")
	}

	// 3. Matching kernel + mismatched GPU driver on 0-GPU Pod -> FALSE (never fails on GPU driver skew).
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{cpuMatch},
		cpuPod, nil,
		"6.8.0-gke", "570.124.06", "cpu-match", "6.8.0-gke", "580.82.07",
		map[string]string{"cpu-match": "580.82.07"}, cpuSel,
	) {
		t.Fatal("expected 0-GPU Pod to never fail on GPU driver skew when kernel matches")
	}

	// 4. Empty wantKernel with mismatched wantDriver on 0-GPU Pod -> FALSE.
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{cpuMismatch1},
		cpuPod, nil,
		"", "570.124.06", "cpu-1", "6.12.0-gke", "580.82.07",
		nil, cpuSel,
	) {
		t.Fatal("expected 0-GPU Pod with empty wantKernel to return false regardless of wantDriver")
	}

	// 5. Empty cpuAgentNodeSelector -> FALSE (never matches unlabeled or kube-system nodes).
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{cpuMismatch1, unlabeledSystemMatch},
		cpuPod, nil,
		"6.8.0-gke", "", "cpu-1", "6.12.0-gke", "", nil, nil,
	) {
		t.Fatal("expected 0-GPU Pod with empty cpuAgentNodeSelector to fail closed (false)")
	}

	// 6. Zero Ready labeled CPU nodes (only GPU/TPU/unlabeled nodes exist) -> FALSE.
	if EvaluateClusterWideKernelOrDriverSkew(
		[]*corev1.Node{unlabeledSystemMatch, gpuNodeMatch, tpuNodeMatch},
		cpuPod, nil,
		"6.8.0-gke", "", "", "", "", nil, cpuSel,
	) {
		t.Fatal("expected 0-GPU Pod with zero Ready labeled CPU nodes to return false")
	}
}

func TestExtractNodeMachineFamilyAndCPURestorePreference(t *testing.T) {
	nodeLabel := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "n2d-node-1",
			Labels: map[string]string{LabelMachineFamily: "N2D"},
		},
	}
	if got := ExtractNodeMachineFamily(nodeLabel); got != "n2d" {
		t.Fatalf("ExtractNodeMachineFamily(label) = %q, want n2d", got)
	}

	nodeInstType := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "e2-node-1",
			Labels: map[string]string{"node.kubernetes.io/instance-type": "e2-standard-8"},
		},
	}
	if got := ExtractNodeMachineFamily(nodeInstType); got != "e2" {
		t.Fatalf("ExtractNodeMachineFamily(instance-type) = %q, want e2", got)
	}

	cpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}
	term, ok := BuildCPURestoreMachineFamilyPreference(cpuPod, "E2")
	if !ok {
		t.Fatal("expected BuildCPURestoreMachineFamilyPreference to return a soft term for 0-GPU Pod")
	}
	if term.Weight != PreferredSourceMachineFamilyWeight ||
		len(term.Preference.MatchExpressions) != 1 ||
		term.Preference.MatchExpressions[0].Key != LabelMachineFamily ||
		term.Preference.MatchExpressions[0].Operator != corev1.NodeSelectorOpIn ||
		!slices.Equal(term.Preference.MatchExpressions[0].Values, []string{"e2"}) {
		t.Fatalf("unexpected preference term: %+v", term)
	}

	// Accelerator family must never be emitted as CPU restore preference.
	if _, ok := BuildCPURestoreMachineFamilyPreference(cpuPod, "g2"); ok {
		t.Fatal("expected accelerator machine family g2 to be skipped for CPU restore preference")
	}

	// GPU Pod must not get CPU machine-family preference.
	gpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}
	if _, ok := BuildCPURestoreMachineFamilyPreference(gpuPod, "n2"); ok {
		t.Fatal("expected GPU Pod to skip CPU machine-family preference")
	}

	// Pod already pinning machine-family or instance-type skips redundant preference.
	pinnedPod := cpuPod.DeepCopy()
	pinnedPod.Spec.NodeSelector = map[string]string{LabelMachineFamily: "n2"}
	if _, ok := BuildCPURestoreMachineFamilyPreference(pinnedPod, "e2"); ok {
		t.Fatal("expected Pod with explicit machine-family nodeSelector to skip preference injection")
	}
}
