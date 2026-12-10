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
	"fmt"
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

	// LabelMachineFamily is the standard GKE node label naming the GCE machine family
	// (for example, "e2", "n2", "n2d", "c4d").
	LabelMachineFamily = "cloud.google.com/machine-family"

	// AnnotationSourceMachineFamily is an optional metadata annotation carrying the
	// source GCE machine family for a 0-GPU restore when known.
	AnnotationSourceMachineFamily = "hibernaut.gke.io/source-machine-family"

	// PreferredSourceMachineFamilyWeight steers 0-GPU restore Pods toward the source
	// GCE machine family with a soft preference strictly below the hard/soft node
	// avoidance weight (100) so cross-family fallback never deadlocks.
	PreferredSourceMachineFamilyWeight int32 = 90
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

// IsNodeReadySchedulableNonAcceleratorNode reports whether node is Ready, schedulable, not
// terminating, has zero GPU or TPU capacity/allocatable/accelerator labels (allowing
// nvidia.com/gpu.present="false" set by NFD on CPU-only nodes), and is amd64/linux when
// kubernetes.io/arch or kubernetes.io/os labels are present.
func IsNodeReadySchedulableNonAcceleratorNode(node *corev1.Node) bool {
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
	for _, resName := range []corev1.ResourceName{"nvidia.com/gpu", "google.com/tpu"} {
		if q, ok := node.Status.Allocatable[resName]; ok && q.Value() > 0 {
			return false
		}
		if q, ok := node.Status.Capacity[resName]; ok && q.Value() > 0 {
			return false
		}
	}
	if node.Labels != nil {
		if strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"]) != "" {
			return false
		}
		if strings.EqualFold(strings.TrimSpace(node.Labels["nvidia.com/gpu.present"]), "true") {
			return false
		}
		if strings.TrimSpace(node.Labels["cloud.google.com/gke-tpu-accelerator"]) != "" {
			return false
		}
		if strings.TrimSpace(node.Labels["cloud.google.com/gke-tpu-topology"]) != "" {
			return false
		}
		arch := strings.TrimSpace(node.Labels["kubernetes.io/arch"])
		if arch == "" {
			arch = strings.TrimSpace(node.Labels["beta.kubernetes.io/arch"])
		}
		if arch != "" && !strings.EqualFold(arch, "amd64") {
			return false
		}
		osName := strings.TrimSpace(node.Labels["kubernetes.io/os"])
		if osName == "" {
			osName = strings.TrimSpace(node.Labels["beta.kubernetes.io/os"])
		}
		if osName != "" && !strings.EqualFold(osName, "linux") {
			return false
		}
	}
	return true
}

// NodeMatchesLabels reports whether node carries every key=value pair in selector.
// An empty selector returns false so callers never match unlabeled or kube-system nodes.
func NodeMatchesLabels(node *corev1.Node, selector map[string]string) bool {
	if node == nil || len(selector) == 0 || node.Labels == nil {
		return false
	}
	for k, want := range selector {
		if got, ok := node.Labels[k]; !ok || got != want {
			return false
		}
	}
	return true
}

// ExtractNodeMachineFamily extracts the normalized lowercase GCE machine family
// from node labels (for example, "e2", "n2", "n2d", "c4d"), checking
// cloud.google.com/machine-family first and falling back to the instance-type prefix.
func ExtractNodeMachineFamily(node *corev1.Node) string {
	if node == nil || node.Labels == nil {
		return ""
	}
	if mf := strings.ToLower(strings.TrimSpace(node.Labels[LabelMachineFamily])); mf != "" {
		return mf
	}
	for _, key := range []string{"node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type"} {
		mt := strings.ToLower(strings.TrimSpace(node.Labels[key]))
		if mt == "" {
			continue
		}
		if idx := strings.IndexByte(mt, '-'); idx > 0 {
			return mt[:idx]
		}
		return mt
	}
	return ""
}

// BuildCPURestoreMachineFamilyPreference builds a soft PreferredSchedulingTerm
// steering a 0-GPU restore Pod back onto sourceFamily in heterogeneous CPU fleets
// (for example, e2/n2/n2d) without deadlocking cross-family fallback if sourceFamily
// is unavailable or all source-family nodes are marked incompatible.
func BuildCPURestoreMachineFamilyPreference(pod *corev1.Pod, sourceFamily string) (corev1.PreferredSchedulingTerm, bool) {
	if pod != nil && PodRequestsGPUs(pod) {
		return corev1.PreferredSchedulingTerm{}, false
	}
	fam := strings.ToLower(strings.TrimSpace(sourceFamily))
	if fam == "" || IsAcceleratorMachineFamilyOrType(fam, "") || IsARM64MachineFamilyOrType(fam, "") {
		return corev1.PreferredSchedulingTerm{}, false
	}
	if pod != nil && pod.Spec.NodeSelector != nil {
		if strings.TrimSpace(pod.Spec.NodeSelector[LabelMachineFamily]) != "" ||
			strings.TrimSpace(pod.Spec.NodeSelector["node.kubernetes.io/instance-type"]) != "" {
			return corev1.PreferredSchedulingTerm{}, false
		}
	}
	return corev1.PreferredSchedulingTerm{
		Weight: PreferredSourceMachineFamilyWeight,
		Preference: corev1.NodeSelectorTerm{
			MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key:      LabelMachineFamily,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{fam},
			}},
		},
	}, true
}

// IsAcceleratorMachineFamilyOrType reports whether a GCE machineFamily or machineType
// corresponds to a GPU or TPU VM family (for example a2/a3/a4/a4x/g2/g4 or ct4p/ct5l/ct5p/ct6e/tpu*).
func IsAcceleratorMachineFamilyOrType(machineFamily, machineType string) bool {
	check := func(raw string) bool {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			return false
		}
		if strings.Contains(s, "gpu") || strings.Contains(s, "tpu") || strings.Contains(s, "nvidia") {
			return true
		}
		family := s
		if idx := strings.IndexByte(s, '-'); idx >= 0 {
			family = s[:idx]
		}
		switch family {
		case "a2", "a3", "a4", "a4x", "g2", "g4", "ct4p", "ct5l", "ct5lp", "ct5p", "ct6e", "v4", "v5e", "v5p", "v6e", "v7x":
			return true
		}
		if strings.HasPrefix(family, "a2") || strings.HasPrefix(family, "a3") || strings.HasPrefix(family, "a4") ||
			strings.HasPrefix(family, "g2") || strings.HasPrefix(family, "g4") {
			return true
		}
		if strings.HasPrefix(family, "ct") && len(family) >= 3 && family[2] >= '0' && family[2] <= '9' {
			return true
		}
		if len(family) >= 2 && family[0] == 'v' && family[1] >= '0' && family[1] <= '9' {
			return true
		}
		return false
	}
	return check(machineFamily) || check(machineType)
}

// IsARM64MachineFamilyOrType reports whether a GCE machineFamily or machineType
// corresponds to an ARM64 VM family (c4a, n4a, t2a), which is unsupported for
// amd64-only CPU checkpointing.
func IsARM64MachineFamilyOrType(machineFamily, machineType string) bool {
	check := func(raw string) bool {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			return false
		}
		if strings.Contains(s, "arm64") {
			return true
		}
		family := s
		if idx := strings.IndexByte(s, '-'); idx >= 0 {
			family = s[:idx]
		}
		switch family {
		case "c4a", "n4a", "t2a":
			return true
		}
		return strings.HasPrefix(family, "c4a") || strings.HasPrefix(family, "n4a") || strings.HasPrefix(family, "t2a")
	}
	return check(machineFamily) || check(machineType)
}

func isGKEAutoSystemNodeLabel(key string) bool {
	switch key {
	case "cloud.google.com/gke-spot",
		"cloud.google.com/gke-provisioning",
		"kubernetes.io/os",
		"kubernetes.io/arch":
		return true
	}
	return false
}

func isAcceleratorFieldName(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	switch k {
	case "gpu", "gpus", "tpu", "tpus", "accelerator", "accelerators",
		"gpudriverversion", "gpusharingconfig", "gpupartitionsize",
		"gpudirectstrategy", "tpudriverversion", "tputopology":
		return true
	}
	return strings.HasPrefix(k, "gpu") || strings.HasPrefix(k, "tpu")
}

func hasNonEmptyNodepoolsValue(v interface{}) bool {
	if v == nil {
		return false
	}
	switch np := v.(type) {
	case []interface{}:
		return len(np) > 0
	case []string:
		return len(np) > 0
	case string:
		return strings.TrimSpace(np) != ""
	default:
		return true
	}
}

func validateCPUOnlyPriorityObject(ccName, fieldPath string, obj map[string]interface{}) (bool, string) {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, pk := range keys {
		pv := obj[pk]
		if pv == nil {
			continue
		}
		if strings.EqualFold(pk, "nodepools") && hasNonEmptyNodepoolsValue(pv) {
			return false, fmt.Sprintf("ComputeClass %q %s targets existing nodepools which do not inherit spec.nodePoolConfig.nodeLabels", ccName, fieldPath)
		}
		if isAcceleratorFieldName(pk) {
			return false, fmt.Sprintf("ComputeClass %q %s configures GPU/TPU accelerators (%s)", ccName, fieldPath, pk)
		}
		if strings.EqualFold(pk, "machineFamily") || strings.EqualFold(pk, "machineType") || strings.EqualFold(pk, "podFamily") {
			val, _ := pv.(string)
			if IsAcceleratorMachineFamilyOrType(val, val) {
				return false, fmt.Sprintf("ComputeClass %q %s uses accelerator %s %q", ccName, fieldPath, pk, strings.TrimSpace(val))
			}
			if IsARM64MachineFamilyOrType(val, val) {
				return false, fmt.Sprintf("ComputeClass %q %s uses ARM64 %s %q (only amd64 Linux CPU nodes are supported)", ccName, fieldPath, pk, strings.TrimSpace(val))
			}
		}
		if nested, ok := pv.(map[string]interface{}); ok {
			if okNested, reason := validateCPUOnlyPriorityObject(ccName, fieldPath+"."+pk, nested); !okNested {
				return false, reason
			}
		}
	}
	return true, ""
}

// ValidateCPUOnlyComputeClass verifies that ccObj is eligible for 0-GPU/0-TPU Pod admission:
// (1) spec.nodePoolAutoCreation.enabled == true,
// (2) spec.nodePoolConfig.nodeLabels declares every key=value in effectiveCPUSelector
// and carries no GPU/TPU accelerator labels, and
// (3) spec, spec.nodePoolConfig, spec.priorityDefaults, and spec.priorities are strictly
// CPU-only (zero gpu/tpu/accelerator fields, zero existing nodepools targets, and zero
// accelerator machineFamily/machineType/podFamily).
func ValidateCPUOnlyComputeClass(ccObj *unstructured.Unstructured, effectiveCPUSelector map[string]string) (bool, string) {
	if ccObj == nil {
		return false, "ComputeClass object not found"
	}
	if len(effectiveCPUSelector) == 0 {
		return false, "HIBERNAUT_CPU_AGENT_NODE_SELECTOR is not configured"
	}
	specMap, specFound, specErr := unstructured.NestedMap(ccObj.Object, "spec")
	if specErr != nil || !specFound {
		return false, fmt.Sprintf("ComputeClass %q has missing or invalid spec", ccObj.GetName())
	}
	specKeys := make([]string, 0, len(specMap))
	for k := range specMap {
		specKeys = append(specKeys, k)
	}
	slices.Sort(specKeys)
	for _, k := range specKeys {
		if specMap[k] != nil && isAcceleratorFieldName(k) {
			return false, fmt.Sprintf("ComputeClass %q spec configures GPU/TPU accelerators (%s)", ccObj.GetName(), k)
		}
	}
	autoCreate, autoFound, autoErr := unstructured.NestedBool(ccObj.Object, "spec", "nodePoolAutoCreation", "enabled")
	if autoErr != nil || !autoFound || !autoCreate {
		return false, fmt.Sprintf("ComputeClass %q does not have spec.nodePoolAutoCreation.enabled=true", ccObj.GetName())
	}
	if npcMap, npcFound, npcErr := unstructured.NestedMap(ccObj.Object, "spec", "nodePoolConfig"); npcErr != nil {
		return false, fmt.Sprintf("ComputeClass %q has invalid spec.nodePoolConfig", ccObj.GetName())
	} else if npcFound {
		npcKeys := make([]string, 0, len(npcMap))
		for k := range npcMap {
			npcKeys = append(npcKeys, k)
		}
		slices.Sort(npcKeys)
		for _, k := range npcKeys {
			if npcMap[k] != nil && isAcceleratorFieldName(k) {
				return false, fmt.Sprintf("ComputeClass %q spec.nodePoolConfig configures GPU/TPU accelerators (%s)", ccObj.GetName(), k)
			}
		}
	}
	nodeLabels, _, lblErr := unstructured.NestedStringMap(ccObj.Object, "spec", "nodePoolConfig", "nodeLabels")
	if lblErr != nil {
		return false, fmt.Sprintf("ComputeClass %q has invalid spec.nodePoolConfig.nodeLabels", ccObj.GetName())
	}
	if strings.TrimSpace(nodeLabels["cloud.google.com/gke-accelerator"]) != "" ||
		strings.TrimSpace(nodeLabels["cloud.google.com/gke-tpu-accelerator"]) != "" ||
		strings.TrimSpace(nodeLabels["cloud.google.com/gke-tpu-topology"]) != "" ||
		strings.TrimSpace(nodeLabels["cloud.google.com/gke-gpu-driver-version"]) != "" ||
		strings.EqualFold(strings.TrimSpace(nodeLabels["nvidia.com/gpu.present"]), "true") {
		return false, fmt.Sprintf("ComputeClass %q spec.nodePoolConfig.nodeLabels declares GPU/TPU accelerator labels", ccObj.GetName())
	}
	if arch := strings.TrimSpace(nodeLabels["kubernetes.io/arch"]); arch != "" && !strings.EqualFold(arch, "amd64") {
		return false, fmt.Sprintf("ComputeClass %q spec.nodePoolConfig.nodeLabels pins unsupported arch %q (only amd64 is supported)", ccObj.GetName(), arch)
	}
	if osName := strings.TrimSpace(nodeLabels["kubernetes.io/os"]); osName != "" && !strings.EqualFold(osName, "linux") {
		return false, fmt.Sprintf("ComputeClass %q spec.nodePoolConfig.nodeLabels pins unsupported os %q (only linux is supported)", ccObj.GetName(), osName)
	}
	keys := make([]string, 0, len(effectiveCPUSelector))
	for k := range effectiveCPUSelector {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var missing []string
	for _, k := range keys {
		wantVal := effectiveCPUSelector[k]
		if isGKEAutoSystemNodeLabel(k) {
			if k == "kubernetes.io/arch" && !strings.EqualFold(strings.TrimSpace(wantVal), "amd64") {
				return false, fmt.Sprintf("ComputeClass %q cannot satisfy non-amd64 selector %s=%s", ccObj.GetName(), k, wantVal)
			}
			if k == "kubernetes.io/os" && !strings.EqualFold(strings.TrimSpace(wantVal), "linux") {
				return false, fmt.Sprintf("ComputeClass %q cannot satisfy non-linux selector %s=%s", ccObj.GetName(), k, wantVal)
			}
			continue
		}
		if gotVal, ok := nodeLabels[k]; !ok || gotVal != wantVal {
			missing = append(missing, fmt.Sprintf("%s=%s", k, wantVal))
		}
	}
	if len(missing) > 0 {
		return false, fmt.Sprintf("ComputeClass %q spec.nodePoolConfig.nodeLabels is missing CPU agent selector (%s)", ccObj.GetName(), strings.Join(missing, ", "))
	}
	if defaultsMap, found, err := unstructured.NestedMap(ccObj.Object, "spec", "priorityDefaults"); err != nil {
		return false, fmt.Sprintf("ComputeClass %q has invalid spec.priorityDefaults", ccObj.GetName())
	} else if found && len(defaultsMap) > 0 {
		if ok, reason := validateCPUOnlyPriorityObject(ccObj.GetName(), "spec.priorityDefaults", defaultsMap); !ok {
			return false, reason
		}
	}
	priorities, found, err := unstructured.NestedSlice(ccObj.Object, "spec", "priorities")
	if err != nil || !found || len(priorities) == 0 {
		return false, fmt.Sprintf("ComputeClass %q spec.priorities must declare at least one strictly CPU-only priority", ccObj.GetName())
	}
	for idx, rawP := range priorities {
		pm, ok := rawP.(map[string]interface{})
		if !ok {
			return false, fmt.Sprintf("ComputeClass %q spec.priorities[%d] has unexpected non-object entry", ccObj.GetName(), idx)
		}
		if okP, reason := validateCPUOnlyPriorityObject(ccObj.GetName(), fmt.Sprintf("spec.priorities[%d]", idx), pm); !okP {
			return false, reason
		}
	}
	return true, ""
}

func containsFold(values []string, target string) bool {
	for _, v := range values {
		if strings.EqualFold(strings.TrimSpace(v), target) {
			return true
		}
	}
	return false
}

func containerRequestsAnyNVIDIAResource(res corev1.ResourceRequirements) (corev1.ResourceName, string, bool) {
	checkList := func(rl corev1.ResourceList) (corev1.ResourceName, string, bool) {
		if len(rl) == 0 {
			return "", "", false
		}
		keys := make([]string, 0, len(rl))
		for k := range rl {
			keys = append(keys, string(k))
		}
		slices.Sort(keys)
		for _, ks := range keys {
			if strings.HasPrefix(strings.ToLower(ks), "nvidia.com/") {
				q := rl[corev1.ResourceName(ks)]
				if !q.IsZero() && q.Value() > 0 {
					return corev1.ResourceName(ks), q.String(), true
				}
			}
		}
		return "", "", false
	}
	if name, qty, ok := checkList(res.Limits); ok {
		return name, qty, true
	}
	return checkList(res.Requests)
}

func nodeSelectorTermConflictsWithCPUAgent(term corev1.NodeSelectorTerm, effectiveCPUSelector map[string]string) (bool, string) {
	for _, req := range term.MatchExpressions {
		switch req.Key {
		case "cloud.google.com/gke-accelerator",
			"cloud.google.com/gke-tpu-accelerator",
			"cloud.google.com/gke-tpu-topology",
			"cloud.google.com/gke-gpu-driver-version":
			if req.Operator == corev1.NodeSelectorOpExists {
				return true, fmt.Sprintf("required nodeAffinity pins accelerator label %s", req.Key)
			}
			if req.Operator == corev1.NodeSelectorOpIn && len(req.Values) > 0 {
				allNonEmpty := true
				for _, v := range req.Values {
					if strings.TrimSpace(v) == "" {
						allNonEmpty = false
						break
					}
				}
				if allNonEmpty {
					return true, fmt.Sprintf("required nodeAffinity pins accelerator label %s=%v", req.Key, req.Values)
				}
			}
		case "nvidia.com/gpu.present":
			if req.Operator == corev1.NodeSelectorOpIn && len(req.Values) > 0 && !containsFold(req.Values, "false") {
				return true, fmt.Sprintf("required nodeAffinity pins nvidia.com/gpu.present=%v", req.Values)
			}
		case "kubernetes.io/arch", "beta.kubernetes.io/arch":
			if req.Operator == corev1.NodeSelectorOpIn && len(req.Values) > 0 && !containsFold(req.Values, "amd64") {
				return true, fmt.Sprintf("required nodeAffinity pins unsupported arch %s=%v (only amd64 is supported)", req.Key, req.Values)
			}
			if req.Operator == corev1.NodeSelectorOpNotIn && containsFold(req.Values, "amd64") {
				return true, fmt.Sprintf("required nodeAffinity excludes amd64 via %s", req.Key)
			}
		case "kubernetes.io/os", "beta.kubernetes.io/os":
			if req.Operator == corev1.NodeSelectorOpIn && len(req.Values) > 0 && !containsFold(req.Values, "linux") {
				return true, fmt.Sprintf("required nodeAffinity pins unsupported os %s=%v (only linux is supported)", req.Key, req.Values)
			}
			if req.Operator == corev1.NodeSelectorOpNotIn && containsFold(req.Values, "linux") {
				return true, fmt.Sprintf("required nodeAffinity excludes linux via %s", req.Key)
			}
		case LabelMachineFamily, "node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type":
			if req.Operator == corev1.NodeSelectorOpIn && len(req.Values) > 0 {
				allUnsupported := true
				for _, v := range req.Values {
					if !IsAcceleratorMachineFamilyOrType(v, v) && !IsARM64MachineFamilyOrType(v, v) {
						allUnsupported = false
						break
					}
				}
				if allUnsupported {
					return true, fmt.Sprintf("required nodeAffinity pins unsupported accelerator/ARM64 machine %s=%v", req.Key, req.Values)
				}
			}
		}
		if wantVal, has := effectiveCPUSelector[req.Key]; has {
			switch req.Operator {
			case corev1.NodeSelectorOpIn:
				if !slices.Contains(req.Values, wantVal) {
					return true, fmt.Sprintf("required nodeAffinity %s In %v conflicts with HIBERNAUT_CPU_AGENT_NODE_SELECTOR %s=%q", req.Key, req.Values, req.Key, wantVal)
				}
			case corev1.NodeSelectorOpNotIn:
				if slices.Contains(req.Values, wantVal) {
					return true, fmt.Sprintf("required nodeAffinity %s NotIn %v conflicts with HIBERNAUT_CPU_AGENT_NODE_SELECTOR %s=%q", req.Key, req.Values, req.Key, wantVal)
				}
			case corev1.NodeSelectorOpDoesNotExist:
				return true, fmt.Sprintf("required nodeAffinity %s DoesNotExist conflicts with HIBERNAUT_CPU_AGENT_NODE_SELECTOR %s=%q", req.Key, req.Key, wantVal)
			}
		}
	}
	return false, ""
}

// EvaluateZeroGPUStaticBypass evaluates purely static, cache-independent fail-open bypass
// rules for 0-GPU Pods. It ALWAYS returns (false, "") when pod is nil, has no containers,
// or requests regular container GPUs (PodRequestsGPUs(pod) == true), so GPU workloads
// (including GPU workloads with non-GPU DRA claims or gke-accelerator selectors) are never
// bypassed by CPU-only rules.
func EvaluateZeroGPUStaticBypass(pod *corev1.Pod, effectiveCPUSelector map[string]string) (bool, string) {
	if pod == nil || len(pod.Spec.Containers) == 0 || PodRequestsGPUs(pod) {
		return false, ""
	}
	if len(effectiveCPUSelector) == 0 {
		return true, "Pod requests 0 nvidia.com/gpu and CPU-only checkpointing is not configured (HIBERNAUT_CPU_AGENT_NODE_SELECTOR unset); bypassing Hibernaut mutation"
	}
	if len(pod.Spec.ResourceClaims) > 0 {
		return true, "Pod requests 0 nvidia.com/gpu and declares spec.resourceClaims (DRA device claims are not supported on CPU-only nodes); bypassing Hibernaut mutation"
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if len(c.Resources.Claims) > 0 {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and container %q declares resource claims (DRA claims are not supported on CPU-only nodes); bypassing Hibernaut mutation", c.Name)
		}
		if resName, qty, ok := containerRequestsAnyNVIDIAResource(c.Resources); ok {
			return true, fmt.Sprintf("Pod requests %s=%s in container %q without nvidia.com/gpu (MIG/extended NVIDIA resources are not supported on CPU-only nodes); bypassing Hibernaut mutation", resName, qty, c.Name)
		}
	}
	for i := range pod.Spec.InitContainers {
		ic := &pod.Spec.InitContainers[i]
		if len(ic.Resources.Claims) > 0 {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and initContainer %q declares resource claims (DRA claims are not supported on CPU-only nodes); bypassing Hibernaut mutation", ic.Name)
		}
		if resName, qty, ok := containerRequestsAnyNVIDIAResource(ic.Resources); ok {
			return true, fmt.Sprintf("Pod requests %s=%s in initContainer %q while regular containers request 0 nvidia.com/gpu (initContainer NVIDIA resources are not supported on CPU-only nodes); bypassing Hibernaut mutation", resName, qty, ic.Name)
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		ec := &pod.Spec.EphemeralContainers[i]
		if len(ec.Resources.Claims) > 0 {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and ephemeralContainer %q declares resource claims (DRA claims are not supported on CPU-only nodes); bypassing Hibernaut mutation", ec.Name)
		}
		if resName, qty, ok := containerRequestsAnyNVIDIAResource(ec.Resources); ok {
			return true, fmt.Sprintf("Pod requests %s=%s in ephemeralContainer %q while regular containers request 0 nvidia.com/gpu (ephemeralContainer NVIDIA resources are not supported on CPU-only nodes); bypassing Hibernaut mutation", resName, qty, ec.Name)
		}
	}
	if pod.Spec.NodeSelector != nil {
		selKeys := make([]string, 0, len(effectiveCPUSelector))
		for k := range effectiveCPUSelector {
			selKeys = append(selKeys, k)
		}
		slices.Sort(selKeys)
		for _, k := range selKeys {
			wantVal := effectiveCPUSelector[k]
			if existingVal, exists := pod.Spec.NodeSelector[k]; exists && existingVal != wantVal {
				return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and its nodeSelector %s=%q conflicts with HIBERNAUT_CPU_AGENT_NODE_SELECTOR %s=%q; bypassing Hibernaut mutation", k, existingVal, k, wantVal)
			}
		}
		if v := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-accelerator"]); v != "" {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins GPU nodeSelector cloud.google.com/gke-accelerator=%q; bypassing Hibernaut mutation", v)
		}
		if strings.EqualFold(strings.TrimSpace(pod.Spec.NodeSelector["nvidia.com/gpu.present"]), "true") {
			return true, "Pod requests 0 nvidia.com/gpu and pins GPU nodeSelector nvidia.com/gpu.present=true; bypassing Hibernaut mutation"
		}
		if v := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-gpu-driver-version"]); v != "" {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins GPU driver nodeSelector cloud.google.com/gke-gpu-driver-version=%q; bypassing Hibernaut mutation", v)
		}
		if v := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-tpu-accelerator"]); v != "" {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins TPU nodeSelector cloud.google.com/gke-tpu-accelerator=%q; bypassing Hibernaut mutation", v)
		}
		if v := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-tpu-topology"]); v != "" {
			return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins TPU nodeSelector cloud.google.com/gke-tpu-topology=%q; bypassing Hibernaut mutation", v)
		}
		for _, archKey := range []string{"kubernetes.io/arch", "beta.kubernetes.io/arch"} {
			if v := strings.TrimSpace(pod.Spec.NodeSelector[archKey]); v != "" && !strings.EqualFold(v, "amd64") {
				return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins unsupported arch %s=%q (only amd64 is supported); bypassing Hibernaut mutation", archKey, v)
			}
		}
		for _, osKey := range []string{"kubernetes.io/os", "beta.kubernetes.io/os"} {
			if v := strings.TrimSpace(pod.Spec.NodeSelector[osKey]); v != "" && !strings.EqualFold(v, "linux") {
				return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins unsupported os %s=%q (only linux is supported); bypassing Hibernaut mutation", osKey, v)
			}
		}
		for _, machKey := range []string{LabelMachineFamily, "node.kubernetes.io/instance-type", "beta.kubernetes.io/instance-type"} {
			if v := strings.TrimSpace(pod.Spec.NodeSelector[machKey]); v != "" {
				if IsAcceleratorMachineFamilyOrType(v, v) {
					return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins accelerator machine %s=%q; bypassing Hibernaut mutation", machKey, v)
				}
				if IsARM64MachineFamilyOrType(v, v) {
					return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and pins ARM64 machine %s=%q (only amd64 Linux CPU nodes are supported); bypassing Hibernaut mutation", machKey, v)
				}
			}
		}
	}
	if pod.Spec.Affinity != nil &&
		pod.Spec.Affinity.NodeAffinity != nil &&
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(terms) > 0 {
			allConflict := true
			firstReason := ""
			for _, term := range terms {
				conflict, reason := nodeSelectorTermConflictsWithCPUAgent(term, effectiveCPUSelector)
				if !conflict {
					allConflict = false
					break
				}
				if firstReason == "" {
					firstReason = reason
				}
			}
			if allConflict {
				return true, fmt.Sprintf("Pod requests 0 nvidia.com/gpu and %s; bypassing Hibernaut mutation", firstReason)
			}
		}
	}
	return false, ""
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

// EvaluateClusterWideKernelOrDriverSkew reports whether every matching Ready node
// in the cluster has an incompatible kernel (and, for GPU Pods, numeric GPU driver).
//
// For GPU Pods (PodRequestsGPUs(pod) == true), it evaluates Ready schedulable GPU
// nodes matching pod and ccObj against wantKernel and numeric wantDriver; nodes
// whose GPU driver version is unknown (for example, carrying only GKE's channel
// label "default" before agent NVML reporting) are treated as potentially compatible
// so mixed-upgrade pools never falsely trigger ColdRestart.
//
// For 0-GPU Pods (PodRequestsGPUs(pod) == false), it performs a kernel-only check
// across Ready schedulable non-GPU/non-TPU nodes matching both cpuAgentNodeSelector
// and pod/ccObj, ignoring GPU driver skew and returning false if wantKernel is empty
// or cpuAgentNodeSelector is empty (never matching unlabeled/kube-system or GPU/TPU nodes).
func EvaluateClusterWideKernelOrDriverSkew(
	nodes []*corev1.Node,
	pod *corev1.Pod,
	ccObj *unstructured.Unstructured,
	wantKernel, wantDriver, callerNode, callerKernel, callerDriver string,
	extraObservedDrivers map[string]string,
	cpuAgentNodeSelector map[string]string,
) bool {
	wantKernel = strings.TrimSpace(wantKernel)
	cleanCallerNode := strings.TrimSpace(callerNode)
	if !PodRequestsGPUs(pod) {
		if wantKernel == "" || len(cpuAgentNodeSelector) == 0 {
			return false
		}
		matchedReady := 0
		for _, n := range nodes {
			if !IsNodeReadySchedulableNonAcceleratorNode(n) ||
				!NodeMatchesLabels(n, cpuAgentNodeSelector) ||
				!NodeMatchesPodAndComputeClass(n, pod, ccObj) {
				continue
			}
			matchedReady++
			nKernel, _ := ExtractNodeKernelAndDriverVersion(n, cleanCallerNode, callerKernel, "")
			if cleanCallerNode != "" && n.Name == cleanCallerNode && strings.TrimSpace(callerKernel) != "" {
				nKernel = strings.TrimSpace(callerKernel)
			}
			kernelMismatch := nKernel != "" && nKernel != wantKernel
			if !kernelMismatch {
				return false
			}
		}
		return matchedReady > 0
	}

	wantDriver = strings.TrimSpace(wantDriver)
	if wantDriver != "" && !IsNumericDriverVersion(wantDriver) {
		wantDriver = ""
	}
	if wantKernel == "" && wantDriver == "" {
		return false
	}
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
