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
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	// AnnotationObservedGPUDriverVersion records the numeric NVML GPU driver version
	// reported by hibernaut-agent on a GPU node (for example, "580.82.07") so HA
	// controller replicas can evaluate cluster-wide driver skew even when standard GKE
	// node labels carry channel names such as "default" or "latest".
	AnnotationObservedGPUDriverVersion = "hibernaut.gke.io/observed-gpu-driver-version"
)

// IsNumericDriverVersion reports whether v is a numeric version-shaped string
// matching ^\d+\.\d+(?:\.\d+)*$ (for example, "580.82.07" or "580.82"), strictly
// rejecting non-version channel names such as "default", "latest", or "disabled".
func IsNumericDriverVersion(v string) bool {
	s := strings.TrimSpace(v)
	if s == "" {
		return false
	}
	parts := strings.Split(s, ".")
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
	}
	return true
}

func firstNumericDriverCandidate(candidates ...string) string {
	for _, raw := range candidates {
		trimmed := strings.TrimSpace(raw)
		if IsNumericDriverVersion(trimmed) {
			return trimmed
		}
	}
	return ""
}

// ExtractNodeKernelAndDriverVersion extracts the Linux kernel version and numeric
// NVIDIA GPU driver version for node. Channel-shaped label values (such as
// cloud.google.com/gke-gpu-driver-version="default" or "latest") are ignored.
func ExtractNodeKernelAndDriverVersion(node *corev1.Node, callerNode, callerKernel, callerDriver string) (kernel, driver string) {
	if node == nil {
		return "", ""
	}
	cleanCallerNode := strings.TrimSpace(callerNode)

	kernel = strings.TrimSpace(node.Status.NodeInfo.KernelVersion)
	if kernel == "" && node.Labels != nil {
		kernel = strings.TrimSpace(node.Labels["feature.node.kubernetes.io/kernel-version.full"])
	}
	if kernel == "" && cleanCallerNode != "" && node.Name == cleanCallerNode {
		kernel = strings.TrimSpace(callerKernel)
	}

	var combinedCudaLabel string
	if node.Labels != nil {
		maj := strings.TrimSpace(node.Labels["nvidia.com/cuda.driver.major"])
		min := strings.TrimSpace(node.Labels["nvidia.com/cuda.driver.minor"])
		rev := strings.TrimSpace(node.Labels["nvidia.com/cuda.driver.rev"])
		if maj != "" && min != "" {
			if rev != "" {
				combinedCudaLabel = maj + "." + min + "." + rev
			} else {
				combinedCudaLabel = maj + "." + min
			}
		}
		driver = firstNumericDriverCandidate(
			node.Labels["nvidia.com/cuda.driver-version.full"],
			node.Labels["hibernaut.gke.io/driver-version"],
			node.Labels["cloud.google.com/gke-gpu-driver-version"],
			combinedCudaLabel,
		)
	}
	if driver == "" && node.Annotations != nil {
		driver = firstNumericDriverCandidate(
			node.Annotations[AnnotationObservedGPUDriverVersion],
			node.Annotations["hibernaut.gke.io/driver-version"],
			node.Annotations["nvidia.com/gpu-driver-version"],
		)
	}
	if driver == "" && cleanCallerNode != "" && node.Name == cleanCallerNode {
		driver = firstNumericDriverCandidate(callerDriver)
	}
	return kernel, driver
}

// IsNodeReadySchedulableGPUNode reports whether node is Ready, schedulable, not
// terminating, and advertises NVIDIA GPU capacity/allocatable or a GKE accelerator label.
func IsNodeReadySchedulableGPUNode(node *corev1.Node) bool {
	if node == nil || node.DeletionTimestamp != nil || node.Spec.Unschedulable {
		return false
	}
	ready := false
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue {
			ready = true
			break
		}
	}
	if !ready {
		return false
	}
	if q, ok := node.Status.Allocatable[corev1.ResourceName("nvidia.com/gpu")]; ok && q.Value() > 0 {
		return true
	}
	if q, ok := node.Status.Capacity[corev1.ResourceName("nvidia.com/gpu")]; ok && q.Value() > 0 {
		return true
	}
	if node.Labels != nil &&
		(strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"]) != "" ||
			strings.EqualFold(strings.TrimSpace(node.Labels["nvidia.com/gpu.present"]), "true")) {
		return true
	}
	return false
}

// EvaluateNodeSelectorTermMatch reports whether node satisfies a Kubernetes NodeSelectorTerm.
func EvaluateNodeSelectorTermMatch(node *corev1.Node, term corev1.NodeSelectorTerm) bool {
	if node == nil {
		return false
	}
	for _, req := range term.MatchFields {
		if req.Key != "metadata.name" {
			continue
		}
		switch req.Operator {
		case corev1.NodeSelectorOpIn:
			if !slices.Contains(req.Values, node.Name) {
				return false
			}
		case corev1.NodeSelectorOpNotIn:
			if slices.Contains(req.Values, node.Name) {
				return false
			}
		}
	}
	for _, req := range term.MatchExpressions {
		val, exists := "", false
		if node.Labels != nil {
			val, exists = node.Labels[req.Key]
		}
		switch req.Operator {
		case corev1.NodeSelectorOpIn:
			if !exists || !slices.Contains(req.Values, val) {
				return false
			}
		case corev1.NodeSelectorOpNotIn:
			if exists && slices.Contains(req.Values, val) {
				return false
			}
		case corev1.NodeSelectorOpExists:
			if !exists {
				return false
			}
		case corev1.NodeSelectorOpDoesNotExist:
			if exists {
				return false
			}
		case corev1.NodeSelectorOpGt:
			if !exists || len(req.Values) != 1 {
				return false
			}
			gotInt, err1 := strconv.Atoi(strings.TrimSpace(val))
			wantInt, err2 := strconv.Atoi(strings.TrimSpace(req.Values[0]))
			if err1 != nil || err2 != nil || gotInt <= wantInt {
				return false
			}
		case corev1.NodeSelectorOpLt:
			if !exists || len(req.Values) != 1 {
				return false
			}
			gotInt, err1 := strconv.Atoi(strings.TrimSpace(val))
			wantInt, err2 := strconv.Atoi(strings.TrimSpace(req.Values[0]))
			if err1 != nil || err2 != nil || gotInt >= wantInt {
				return false
			}
		}
	}
	return true
}

// ExtractComputeClassGPUTypes returns the deduplicated gpu.type values from a
// cloud.google.com/v1 ComputeClass unstructured object's spec.priorities list.
func ExtractComputeClassGPUTypes(ccObj *unstructured.Unstructured) []string {
	if ccObj == nil {
		return nil
	}
	priorities, found, err := unstructured.NestedSlice(ccObj.Object, "spec", "priorities")
	if err != nil || !found {
		return nil
	}
	var out []string
	seen := make(map[string]bool)
	for _, rawP := range priorities {
		pm, ok := rawP.(map[string]interface{})
		if !ok {
			continue
		}
		gpuMap, ok := pm["gpu"].(map[string]interface{})
		if !ok {
			continue
		}
		t, _ := gpuMap["type"].(string)
		t = strings.TrimSpace(t)
		if t != "" && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// NodeMatchesPodAndComputeClass reports whether node satisfies pod's nodeSelector,
// ComputeClass selector/labels/GPU types, and required nodeAffinity terms.
func NodeMatchesPodAndComputeClass(node *corev1.Node, pod *corev1.Pod, ccObj *unstructured.Unstructured) bool {
	if node == nil {
		return false
	}
	if pod == nil {
		return true
	}
	ccName := ""
	if pod.Spec.NodeSelector != nil {
		ccName = strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
		for k, wantVal := range pod.Spec.NodeSelector {
			if k == "cloud.google.com/compute-class" {
				continue
			}
			if node.Labels == nil || node.Labels[k] != wantVal {
				return false
			}
		}
	}
	if ccName != "" {
		nodeCC := ""
		if node.Labels != nil {
			nodeCC = strings.TrimSpace(node.Labels["cloud.google.com/compute-class"])
		}
		if nodeCC != "" {
			if nodeCC != ccName {
				return false
			}
		} else if ccObj != nil {
			nodeLabelsCfg, _, _ := unstructured.NestedStringMap(ccObj.Object, "spec", "nodePoolConfig", "nodeLabels")
			for k, wantVal := range nodeLabelsCfg {
				if node.Labels == nil || node.Labels[k] != wantVal {
					return false
				}
			}
			gpuTypes := ExtractComputeClassGPUTypes(ccObj)
			if len(gpuTypes) > 0 {
				nodeAccel := ""
				if node.Labels != nil {
					nodeAccel = strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"])
				}
				if !slices.Contains(gpuTypes, nodeAccel) {
					return false
				}
			}
		} else {
			return false
		}
	}
	if pod.Spec.Affinity != nil &&
		pod.Spec.Affinity.NodeAffinity != nil &&
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(terms) > 0 {
			anyTerm := false
			for _, t := range terms {
				if EvaluateNodeSelectorTermMatch(node, t) {
					anyTerm = true
					break
				}
			}
			if !anyTerm {
				return false
			}
		}
	}
	return true
}

// EvaluateClusterWideKernelOrDriverSkew reports whether at least one Ready GPU node
// matches pod and ccObj AND every such node has a known kernel mismatch against
// wantKernel or a known numeric GPU driver mismatch against wantDriver.
// Nodes whose GPU driver version is unknown (for example, carrying only GKE's
// channel label "default" before agent NVML reporting) are treated as potentially
// compatible so mixed-upgrade pools never falsely trigger ColdRestart.
func EvaluateClusterWideKernelOrDriverSkew(
	nodes []*corev1.Node,
	pod *corev1.Pod,
	ccObj *unstructured.Unstructured,
	wantKernel, wantDriver, callerNode, callerKernel, callerDriver string,
	extraObservedDrivers map[string]string,
) bool {
	wantKernel = strings.TrimSpace(wantKernel)
	wantDriver = strings.TrimSpace(wantDriver)
	if wantDriver != "" && !IsNumericDriverVersion(wantDriver) {
		wantDriver = ""
	}
	if wantKernel == "" && wantDriver == "" {
		return false
	}
	cleanCallerNode := strings.TrimSpace(callerNode)
	matchedReady := 0
	for _, n := range nodes {
		if !IsNodeReadySchedulableGPUNode(n) || !NodeMatchesPodAndComputeClass(n, pod, ccObj) {
			continue
		}
		matchedReady++
		nKernel, nDriver := ExtractNodeKernelAndDriverVersion(n, cleanCallerNode, callerKernel, callerDriver)
		if cleanCallerNode != "" && n.Name == cleanCallerNode && IsNumericDriverVersion(callerDriver) {
			// Prefer live caller NVML driver over a potentially stale annotation on callerNode.
			nDriver = strings.TrimSpace(callerDriver)
		}
		if nDriver == "" && len(extraObservedDrivers) > 0 {
			if obs := strings.TrimSpace(extraObservedDrivers[n.Name]); IsNumericDriverVersion(obs) {
				nDriver = obs
			}
		}
		kernelMismatch := wantKernel != "" && nKernel != "" && nKernel != wantKernel
		driverMismatch := wantDriver != "" && nDriver != "" && nDriver != wantDriver
		if !kernelMismatch && !driverMismatch {
			return false
		}
	}
	return matchedReady > 0
}
