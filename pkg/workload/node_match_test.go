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
		nil,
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
		nil,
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
		map[string]string{"node-peer-2": "580.82.07"},
	) {
		t.Fatal("expected AllNodesMismatch=true when all Ready matching L4 nodes report 580.82.07 vs checkpoint 570.124.06")
	}
}
