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
	"errors"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
)

func TestHostGPURestoreFaultClassificationAndTTL(t *testing.T) {
	positive := []string{
		"cuda-checkpoint failed: CUDA_ERROR_NOT_SUPPORTED (801)",
		"kernel: NVRM: Xid (PCI:0000:00:05): 79, GPU has fallen off the bus",
		"restore aborted due to Xid 79 on device 0",
		"host telemetry reported Xid: 79",
		"NVML_ERROR_GPU_IS_LOST during device probe",
		"CUDA_ERROR_NO_DEVICE",
		"CUDA_ERROR_ECC_UNCORRECTABLE",
	}
	for _, msg := range positive {
		if !IsHostGPURestoreFaultError(errors.New(msg)) {
			t.Fatalf("expected IsHostGPURestoreFaultError=true for %q", msg)
		}
	}
	negative := []string{
		"",
		"context deadline exceeded downloading chunk",
		"criu restore exited 1: missing mount",
		"CUDA_ERROR_OUT_OF_MEMORY",
		"CUDA_ERROR_DEVICES_UNAVAILABLE",
		"CUDA_ERROR_NOT_SUPPORTED: host driver does not support CUDA checkpointing",
		"cuCheckpointProcess returned CUDA_ERROR_NOT_SUPPORTED on driver 535",
		"cuda-checkpoint: symbol lookup error: CUDA_ERROR_NOT_SUPPORTED",
		"cuCheckpointProcess failed with CUDA_ERROR_NO_DEVICE",
	}
	for _, msg := range negative {
		if IsHostGPURestoreFaultMessage(msg) {
			t.Fatalf("expected IsHostGPURestoreFaultMessage=false for %q", msg)
		}
	}

	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	if got := ClampHostFaultNodeAvoidTTL(0); got != DefaultHostFaultNodeAvoidTTL {
		t.Fatalf("ClampHostFaultNodeAvoidTTL(0) = %v, want %v", got, DefaultHostFaultNodeAvoidTTL)
	}
	if got := ClampHostFaultNodeAvoidTTL(5 * time.Second); got != MinHostFaultNodeAvoidTTL {
		t.Fatalf("ClampHostFaultNodeAvoidTTL(5s) = %v, want %v", got, MinHostFaultNodeAvoidTTL)
	}
	if got := ClampHostFaultNodeAvoidTTL(24 * time.Hour); got != MaxHostFaultNodeAvoidTTL {
		t.Fatalf("ClampHostFaultNodeAvoidTTL(24h) = %v, want %v", got, MaxHostFaultNodeAvoidTTL)
	}

	raw1 := UpsertHostFaultRestoreNode(nil, "gpu-node-dead", FailureReasonHostGPURestoreFault, now, 15*time.Minute, MaxHostFaultRestoreNodes)
	activeAt5m := ActiveHostFaultRestoreNodeNames(raw1, now.Add(5*time.Minute))
	if !slices.Equal(activeAt5m, []string{"gpu-node-dead"}) {
		t.Fatalf("ActiveHostFaultRestoreNodeNames at +5m = %v, want [gpu-node-dead]", activeAt5m)
	}
	activeAt16m := ActiveHostFaultRestoreNodeNames(raw1, now.Add(16*time.Minute))
	if len(activeAt16m) != 0 {
		t.Fatalf("expected TTL expiry at +16m, got %v", activeAt16m)
	}

	// Expired entries are pruned on subsequent upsert and capLimit is respected.
	parsed1 := ParseHostFaultRestoreNodes(raw1)
	raw2 := UpsertHostFaultRestoreNode(parsed1, "gpu-node-repeat", FailureReasonRepeatSameNodeRestoreFailure, now.Add(20*time.Minute), 10*time.Minute, 2)
	activeAt21m := ActiveHostFaultRestoreNodeNames(raw2, now.Add(21*time.Minute))
	if !slices.Equal(activeAt21m, []string{"gpu-node-repeat"}) {
		t.Fatalf("expected expired gpu-node-dead pruned and gpu-node-repeat active, got %v", activeAt21m)
	}

	if rep := RepeatedNodeNames([]string{"node-a", "node-b", "node-a", "node-a"}); !slices.Equal(rep, []string{"node-a"}) {
		t.Fatalf("RepeatedNodeNames = %v, want [node-a]", rep)
	}
}

func TestMultiWorkerLWSBypassBeforeStatefulSetShadowing(t *testing.T) {
	// Real LWS Pods are owned by a StatefulSet and carry allow-statefulset or workload-key.
	// Multi-worker LWS (size > 1 or LWS_GROUP_SIZE > 1) MUST be rejected before StatefulSet resolution.
	stsOwner := metav1.OwnerReference{
		APIVersion:         "apps/v1",
		Kind:               KindStatefulSet,
		Name:               "vllm-lws-0",
		UID:                "uid-sts-lws",
		Controller:         ptr.To(true),
		BlockOwnerDeletion: ptr.To(true),
	}

	lwsByLabel := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "vllm-lws-0-0",
			Namespace: "default",
			Labels: map[string]string{
				LabelEnabled:            "true",
				LabelAllowStatefulSet:   "true",
				LabelLWSSize:            "2",
				LabelLWSName:            "vllm-lws",
				LabelStatefulSetPodName: "vllm-lws-0-0",
			},
			OwnerReferences: []metav1.OwnerReference{stsOwner},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "vllm", Image: "vllm:latest"}},
		},
	}
	if ok, _ := IsMultiWorkerLWSPod(lwsByLabel); !ok {
		t.Fatal("expected IsMultiWorkerLWSPod=true for leaderworkerset.sigs.k8s.io/size=2")
	}
	if _, ok := ResolvePodTarget(lwsByLabel); ok {
		t.Fatal("expected ResolvePodTarget to reject multi-worker LWS Pod before StatefulSet shadowing")
	}

	// Upstream LeaderWorkerSet sets leaderworkerset.sigs.k8s.io/size as an annotation.
	lwsByAnnotation := lwsByLabel.DeepCopy()
	delete(lwsByAnnotation.Labels, LabelLWSSize)
	lwsByAnnotation.Annotations = map[string]string{LabelLWSSize: "2"}
	if ok, _ := IsMultiWorkerLWSPod(lwsByAnnotation); !ok {
		t.Fatal("expected IsMultiWorkerLWSPod=true for leaderworkerset.sigs.k8s.io/size=2 annotation")
	}
	if _, ok := ResolvePodTarget(lwsByAnnotation); ok {
		t.Fatal("expected ResolvePodTarget to reject multi-worker LWS annotation Pod before StatefulSet shadowing")
	}

	lwsByEnv := lwsByLabel.DeepCopy()
	delete(lwsByEnv.Labels, LabelLWSSize)
	lwsByEnv.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "4"}}
	if ok, _ := IsMultiWorkerLWSPod(lwsByEnv); !ok {
		t.Fatal("expected IsMultiWorkerLWSPod=true for LWS_GROUP_SIZE=4")
	}
	if _, ok := ResolvePodTarget(lwsByEnv); ok {
		t.Fatal("expected ResolvePodTarget to reject LWS_GROUP_SIZE=4 Pod before StatefulSet shadowing")
	}

	// Single-worker LWS (size=1, LWS_GROUP_SIZE=1) with opt-in StatefulSet continues to resolve cleanly.
	lwsSingle := lwsByLabel.DeepCopy()
	lwsSingle.Labels[LabelLWSSize] = "1"
	lwsSingle.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "LWS_GROUP_SIZE", Value: "1"}}
	if ok, _ := IsMultiWorkerLWSPod(lwsSingle); ok {
		t.Fatal("expected IsMultiWorkerLWSPod=false for single-worker LWS size=1")
	}
	if tgt, ok := ResolvePodTarget(lwsSingle); !ok || tgt.WorkloadKind != KindStatefulSet {
		t.Fatalf("expected single-worker opted-in StatefulSet LWS Pod to resolve as StatefulSet, got ok=%v tgt=%+v", ok, tgt)
	}
}

func TestPodHasMultiNodeArgs(t *testing.T) {
	cases := []struct {
		name    string
		command []string
		args    []string
		env     []corev1.EnvVar
		want    bool
	}{
		{name: "equals_2", command: []string{"torchrun"}, args: []string{"--nnodes=2", "train.py"}, want: true},
		{name: "space_2", command: []string{"torchrun"}, args: []string{"--nnodes", "2", "train.py"}, want: true},
		{name: "elastic_range_1_to_4", command: []string{"torchrun", "--nnodes=1:4", "train.py"}, want: true},
		{name: "elastic_space_2_to_4", args: []string{"--nnodes", "2:4"}, want: true},
		{name: "shell_equals_2", command: []string{"sh", "-c"}, args: []string{"torchrun --nnodes=2 --nproc_per_node=8 train.py"}, want: true},
		{name: "shell_space_4", command: []string{"/bin/bash", "-c", "set -e\ntorchrun --nnodes 4 train.py"}, want: true},
		{name: "k8s_env_parens_expanded", command: []string{"torchrun"}, args: []string{"--nnodes=$(NUM_NODES)", "train.py"}, env: []corev1.EnvVar{{Name: "NUM_NODES", Value: "2"}}, want: true},
		{name: "shell_braces_env_expanded", command: []string{"torchrun"}, args: []string{"--nnodes", "${WORLD_NODES}", "train.py"}, env: []corev1.EnvVar{{Name: "WORLD_NODES", Value: "4"}}, want: true},
		{name: "shell_inline_dollar_env_expanded", command: []string{"sh", "-c", "torchrun --nnodes=$NNODES_VAL train.py"}, env: []corev1.EnvVar{{Name: "NNODES_VAL", Value: "2"}}, want: true},
		{name: "elastic_env_expanded", command: []string{"torchrun"}, args: []string{"--nnodes=$(MIN_N):$(MAX_N)"}, env: []corev1.EnvVar{{Name: "MIN_N", Value: "1"}, {Name: "MAX_N", Value: "4"}}, want: true},
		{name: "k8s_env_single_node", command: []string{"torchrun"}, args: []string{"--nnodes=$(NUM_NODES)"}, env: []corev1.EnvVar{{Name: "NUM_NODES", Value: "1"}}, want: false},
		{name: "valuefrom_env_not_expanded", command: []string{"torchrun"}, args: []string{"--nnodes=$(NUM_NODES)"}, env: []corev1.EnvVar{{Name: "NUM_NODES", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}}, want: false},
		{name: "single_node_equals_1", command: []string{"torchrun"}, args: []string{"--nnodes=1", "--nproc_per_node=8", "train.py"}, want: false},
		{name: "single_node_space_1", command: []string{"torchrun"}, args: []string{"--nnodes", "1", "train.py"}, want: false},
		{name: "single_node_elastic_1_1", command: []string{"torchrun", "--nnodes=1:1", "train.py"}, want: false},
		{name: "env_ref_unexpanded", command: []string{"sh", "-c", "torchrun --nnodes=$NNODES train.py"}, want: false},
		{name: "shell_comment_ignored", command: []string{"sh", "-c", "# torchrun --nnodes=4\ntorchrun --nnodes=1 train.py"}, want: false},
		{name: "unrelated_flag_suffix", command: []string{"python", "train.py", "--other-nnodes=4"}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:    "trainer",
						Command: tc.command,
						Args:    tc.args,
						Env:     tc.env,
					}},
				},
			}
			got, _ := PodHasMultiNodeArgs(pod)
			if got != tc.want {
				t.Fatalf("PodHasMultiNodeArgs(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestPodUsesRDMAAndNonRDMACoexistence(t *testing.T) {
	nonRDMAPodOnA3Ultra := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backfill-1gpu",
			Namespace: "default",
			Annotations: map[string]string{
				"networking.gke.io/interfaces": `[{"interfaceName":"eth0","network":"default"},{"interfaceName":"eth1","network":"public-lib-vpc"}]`,
				"networking.gke.io/rdma":       "false",
			},
		},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/gke-accelerator": "nvidia-h200-141gb",
				"node.kubernetes.io/instance-type": "a3-ultragpu-8g",
			},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:latest",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("1"),
						"rdma/hca":       resource.MustParse("0"),
					},
				},
			}},
		},
	}
	if ok, reason := PodUsesRDMA(nonRDMAPodOnA3Ultra); ok {
		t.Fatalf("expected non-RDMA 1-GPU Pod on a3-ultragpu-8g NOT to trigger RDMA bypass, got %q", reason)
	}
	nonRDMAMultiNetPod := nonRDMAPodOnA3Ultra.DeepCopy()
	nonRDMAMultiNetPod.Spec.Containers[0].Resources.Limits["networking.gke.io.networks/data-vpc-0"] = resource.MustParse("1")
	if ok, reason := PodUsesRDMA(nonRDMAMultiNetPod); ok {
		t.Fatalf("expected non-RDMA networking.gke.io.networks/data-vpc-0 NOT to trigger RDMA bypass, got %q", reason)
	}

	rdmaCases := []struct {
		name string
		mod  func(*corev1.Pod)
	}{
		{
			name: "rdma_shared_device_limit",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["rdma/rdma_shared_device_a"] = resource.MustParse("1")
			},
		},
		{
			name: "gke_networks_resource_request",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
					"networking.gke.io.networks/rdma-0": resource.MustParse("1"),
				}
			},
		},
		{
			name: "dev_infiniband_mount",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "ib", MountPath: "/dev/infiniband"}}
			},
		},
		{
			name: "dev_infiniband_hostpath",
			mod: func(p *corev1.Pod) {
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "ib",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/dev/infiniband/uverbs0"}},
				}}
			},
		},
		{
			name: "gke_interfaces_rdma_network",
			mod: func(p *corev1.Pod) {
				p.Annotations["networking.gke.io/interfaces"] = `[{"interfaceName":"eth0","network":"default"},{"interfaceName":"eth1","network":"rdma-0"}]`
			},
		},
		{
			name: "gke_interfaces_ib0_interface",
			mod: func(p *corev1.Pod) {
				p.Annotations["networking.gke.io/interfaces"] = `[{"interfaceName":"ib0","network":"gpu-fabric"}]`
			},
		},
		{
			name: "gke_rdma_annotation_true",
			mod: func(p *corev1.Pod) {
				p.Annotations["networking.gke.io/rdma"] = "true"
			},
		},
		{
			name: "nccl_fastrak_env",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_FASTRAK_USE_SNAP", Value: "1"}}
			},
		},
		{
			name: "nccl_gpudirecttcpx_env_valuefrom",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_GPUDIRECTTCPX_SOCKET_IFNAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}}}
			},
		},
		{
			name: "nccl_net_ib",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "IB"}}
			},
		},
		{
			name: "nccl_net_fastrak",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "FasTrak"}}
			},
		},
		{
			name: "nccl_net_gib_exact",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "gIB"}}
			},
		},
		{
			name: "aperture_devices_mount",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "ap", MountPath: "/dev/aperture_devices"}}
			},
		},
		{
			name: "dmabuf_import_helper_mount",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "dma", MountPath: "/dev/dmabuf_import_helper"}}
			},
		},
		{
			name: "usr_local_gib_mount",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "gib", MountPath: "/usr/local/gib/lib64"}}
			},
		},
		{
			name: "nccl_gib_mount",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "gib", MountPath: "/opt/nccl-gib"}}
			},
		},
		{
			name: "nvidia_rdma_resource",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["nvidia.com/rdma_hca"] = resource.MustParse("1")
			},
		},
		{
			name: "mellanox_resource",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["mellanox.com/cx7"] = resource.MustParse("1")
			},
		},
		{
			name: "tcpxo_daemon_sidecar",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "tcpxo-daemon", Image: "busybox"})
			},
		},
		{
			name: "rxdm_sidecar_init",
			mod: func(p *corev1.Pod) {
				p.Spec.InitContainers = append(p.Spec.InitContainers, corev1.Container{Name: "rxdm", Image: "busybox"})
			},
		},
		{
			name: "pod_resource_claim_mrdma",
			mod: func(p *corev1.Pod) {
				tmpl := "mrdma-nic-tmpl"
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "nic-0", ResourceClaimTemplateName: &tmpl}}
			},
		},
		{
			name: "pod_resource_claim_irdma_name",
			mod: func(p *corev1.Pod) {
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "irdma-0"}}
			},
		},
		{
			name: "container_resource_claim_roce",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "roce-vf"}}
			},
		},
		{
			name: "pod_resource_claim_rocev2_token",
			mod: func(p *corev1.Pod) {
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "rocev2-nic"}}
			},
		},
		{
			name: "pod_resource_claim_rocev1_template_token",
			mod: func(p *corev1.Pod) {
				tmpl := "rocev1"
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "net-0", ResourceClaimTemplateName: &tmpl}}
			},
		},
		{
			name: "pod_resource_claim_roce0_token",
			mod: func(p *corev1.Pod) {
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "roce0"}}
			},
		},
		{
			name: "pod_resource_claim_roce2_nic_token",
			mod: func(p *corev1.Pod) {
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "roce2-nic"}}
			},
		},
		{
			name: "pod_resource_claim_roce1_suffix_token",
			mod: func(p *corev1.Pod) {
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "gpu-roce1"}}
			},
		},
	}
	for _, tc := range rdmaCases {
		t.Run(tc.name, func(t *testing.T) {
			p := nonRDMAPodOnA3Ultra.DeepCopy()
			tc.mod(p)
			if ok, _ := PodUsesRDMA(p); !ok {
				t.Fatalf("expected PodUsesRDMA=true for %s", tc.name)
			}
		})
	}

	safeCases := []struct {
		name string
		mod  func(*corev1.Pod)
	}{
		{
			name: "nccl_net_socket",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "Socket"}}
			},
		},
		{
			name: "nccl_net_exclude_ib",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "^IB"}}
			},
		},
		{
			name: "bare_gib_in_path_not_matched",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "d", MountPath: "/usr/local/gibberish"}}
			},
		},
		{
			name: "generic_devices_gke_io_not_matched",
			mod: func(p *corev1.Pod) {
				p.Spec.Containers[0].Resources.Limits["devices.gke.io/custom-accel"] = resource.MustParse("1")
			},
		},
		{
			name: "generic_resource_claim_not_matched",
			mod: func(p *corev1.Pod) {
				tmpl := "mig-gpu-tmpl"
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "gpu-0", ResourceClaimTemplateName: &tmpl}}
				p.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "gpu-0"}}
			},
		},
		{
			name: "roce_substring_in_processing_claims_not_matched",
			mod: func(p *corev1.Pod) {
				tmpl := "gpu-processing-tmpl"
				claim := "preprocessor"
				p.Spec.ResourceClaims = []corev1.PodResourceClaim{
					{Name: "data-processing", ResourceClaimTemplateName: &tmpl},
					{Name: "worker", ResourceClaimName: &claim},
				}
				p.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "data-processing"}}
			},
		},
	}
	for _, tc := range safeCases {
		t.Run("safe_"+tc.name, func(t *testing.T) {
			p := nonRDMAPodOnA3Ultra.DeepCopy()
			tc.mod(p)
			if ok, reason := PodUsesRDMA(p); ok {
				t.Fatalf("expected PodUsesRDMA=false for %s, got %q", tc.name, reason)
			}
		})
	}
}

func TestRayAndTPUDetection(t *testing.T) {
	rayLabelPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "raycluster-head-abc",
			Labels: map[string]string{LabelRayNodeType: "head"},
		},
	}
	if ok, _ := IsRayPod(rayLabelPod); !ok {
		t.Fatal("expected IsRayPod=true for ray.io/node-type=head")
	}

	rayOwnerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "rayjob-worker-0",
			Annotations: map[string]string{AnnotationWorkloadKey: "explicit-ray"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ray.io/v1",
				Kind:       KindRayCluster,
				Name:       "my-ray",
				UID:        "uid-ray-1",
				Controller: ptr.To(true),
			}},
		},
	}
	if ok, _ := IsRayPod(rayOwnerPod); !ok {
		t.Fatal("expected IsRayPod=true for RayCluster-owned Pod")
	}
	if _, ok := ResolvePodTarget(rayOwnerPod); ok {
		t.Fatal("expected ResolvePodTarget to block RayCluster-owned Pod even with workload-key")
	}

	singleNodeRayJobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "single-node-ray-job-abc",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               KindJob,
				Name:               "single-node-ray-job",
				UID:                "uid-job-1",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	if ok, _ := IsRayPod(singleNodeRayJobPod); ok {
		t.Fatal("expected standalone batch/v1 Job Pod NOT to trigger direct IsRayPod")
	}

	// Exact ray.io / *.ray.io API group matching: xray.io/v1 must NOT false-match, while sub.ray.io/v1alpha1 must match.
	xrayPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "xray-pod-0",
			Annotations: map[string]string{AnnotationWorkloadKey: "xray-run"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "xray.io/v1",
				Kind:       "XRayPipeline",
				Name:       "pipe-1",
				UID:        "uid-xray-1",
				Controller: ptr.To(true),
			}},
		},
	}
	if ok, _ := IsRayPod(xrayPod); ok {
		t.Fatal("expected xray.io/v1 owner NOT to trigger IsRayPod")
	}
	if _, ok := ResolvePodTarget(xrayPod); !ok {
		t.Fatal("expected xray.io/v1 custom owner with workload-key NOT to be blocked as Ray")
	}
	subRayPod := xrayPod.DeepCopy()
	subRayPod.OwnerReferences[0].APIVersion = "cluster.ray.io/v1alpha1"
	if ok, _ := IsRayPod(subRayPod); !ok {
		t.Fatal("expected cluster.ray.io/v1alpha1 owner to trigger IsRayPod")
	}

	tpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"google.com/tpu": resource.MustParse("4")},
				},
			}},
		},
	}
	if !PodRequestsTPUs(tpuPod) {
		t.Fatal("expected PodRequestsTPUs=true for google.com/tpu=4")
	}
	if PodRequestsTPUs(singleNodeRayJobPod) {
		t.Fatal("expected PodRequestsTPUs=false for non-TPU Pod")
	}
}

func TestCPUOnlyNodeAndComputeClassValidation(t *testing.T) {
	cpuNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "cpu-spot-1",
			Labels: map[string]string{
				"hibernaut-enabled":      "true",
				"nvidia.com/gpu.present": "false",
			},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	if !IsNodeReadySchedulableNonAcceleratorNode(cpuNode) {
		t.Fatal("expected Ready CPU node with nvidia.com/gpu.present=false to pass IsNodeReadySchedulableNonAcceleratorNode")
	}

	gpuLabeled := cpuNode.DeepCopy()
	gpuLabeled.Labels["nvidia.com/gpu.present"] = "true"
	if IsNodeReadySchedulableNonAcceleratorNode(gpuLabeled) {
		t.Fatal("expected nvidia.com/gpu.present=true node to be rejected")
	}

	tpuNode := cpuNode.DeepCopy()
	tpuNode.Status.Allocatable = corev1.ResourceList{"google.com/tpu": resource.MustParse("4")}
	if IsNodeReadySchedulableNonAcceleratorNode(tpuNode) {
		t.Fatal("expected TPU node to be rejected")
	}

	cpuSel := map[string]string{"hibernaut-enabled": "true"}
	makeCC := func(autoCreate bool, nodeLabels map[string]interface{}, priorities []interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "cloud.google.com/v1",
				"kind":       "ComputeClass",
				"metadata":   map[string]interface{}{"name": "test-cc"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": autoCreate},
					"nodePoolConfig":       map[string]interface{}{"nodeLabels": nodeLabels},
					"priorities":           priorities,
				},
			},
		}
	}

	validCPUCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"machineFamily": "n2d", "spot": true},
		map[string]interface{}{"machineType": "c4d-standard-32", "spot": true},
	})
	if ok, reason := ValidateCPUOnlyComputeClass(validCPUCC, cpuSel); !ok {
		t.Fatalf("expected valid CPU ComputeClass to pass, got reason=%q", reason)
	}

	noAutoCreate := makeCC(false, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"machineFamily": "n2d", "spot": true},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(noAutoCreate, cpuSel); ok {
		t.Fatal("expected ComputeClass with nodePoolAutoCreation.enabled=false to be rejected")
	}

	missingLabel := makeCC(true, map[string]interface{}{"team": "ml"}, []interface{}{
		map[string]interface{}{"machineFamily": "n2d", "spot": true},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(missingLabel, cpuSel); ok {
		t.Fatal("expected ComputeClass missing effectiveCPUSelector label to be rejected")
	}

	gpuPriorityCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"machineType": "n2d-standard-16", "gpu": map[string]interface{}{"type": "nvidia-l4", "count": int64(1)}},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(gpuPriorityCC, cpuSel); ok {
		t.Fatal("expected ComputeClass with gpu priority to be rejected")
	}

	accelMachineCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"machineFamily": "g4", "spot": true},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(accelMachineCC, cpuSel); ok {
		t.Fatal("expected ComputeClass with accelerator machineFamily g4 to be rejected")
	}

	tpuMachineCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"machineType": "ct5lp-hightpu-4t", "spot": true},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(tpuMachineCC, cpuSel); ok {
		t.Fatal("expected ComputeClass with TPU machineType ct5lp-hightpu-4t to be rejected")
	}

	emptyPrioritiesCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, nil)
	if ok, _ := ValidateCPUOnlyComputeClass(emptyPrioritiesCC, cpuSel); ok {
		t.Fatal("expected ComputeClass with empty spec.priorities to be rejected")
	}

	nodepoolsPriorityCC := makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
		map[string]interface{}{"nodepools": []interface{}{"existing-gpu-pool"}},
	})
	if ok, _ := ValidateCPUOnlyComputeClass(nodepoolsPriorityCC, cpuSel); ok {
		t.Fatal("expected ComputeClass with spec.priorities[].nodepools to be rejected")
	}

	// Hardened ComputeClass edge cases: accelerator fields in nodePoolConfig, accelerator nodeLabels,
	// priorityDefaults nodepools/podFamily, TPU/GPU families (g2, g4, a2, a3, a4, a4x, ct*, tpu*, v6e).
	for _, accelSpec := range []struct {
		name string
		cc   *unstructured.Unstructured
	}{
		{
			name: "nodePoolConfig gpuDriverVersion",
			cc: &unstructured.Unstructured{Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "cc-npc-gpu"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
					"nodePoolConfig": map[string]interface{}{
						"nodeLabels":       map[string]interface{}{"hibernaut-enabled": "true"},
						"gpuDriverVersion": "DEFAULT",
					},
					"priorities": []interface{}{map[string]interface{}{"machineFamily": "n2d"}},
				},
			}},
		},
		{
			name: "nodePoolConfig accelerator nodeLabel",
			cc: makeCC(true, map[string]interface{}{
				"hibernaut-enabled":                "true",
				"cloud.google.com/gke-accelerator": "nvidia-l4",
			}, []interface{}{map[string]interface{}{"machineFamily": "n2d"}}),
		},
		{
			name: "nodePoolConfig gpu.present=true label",
			cc: makeCC(true, map[string]interface{}{
				"hibernaut-enabled":      "true",
				"nvidia.com/gpu.present": "true",
			}, []interface{}{map[string]interface{}{"machineFamily": "n2d"}}),
		},
		{
			name: "priorityDefaults nodepools",
			cc: &unstructured.Unstructured{Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "cc-defaults-np"},
				"spec": map[string]interface{}{
					"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
					"nodePoolConfig":       map[string]interface{}{"nodeLabels": map[string]interface{}{"hibernaut-enabled": "true"}},
					"priorityDefaults":     map[string]interface{}{"nodepools": []interface{}{"existing-pool"}},
					"priorities":           []interface{}{map[string]interface{}{"machineFamily": "n2d"}},
				},
			}},
		},
		{
			name: "priority podFamily g2-standard",
			cc: makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
				map[string]interface{}{"podFamily": "g2-standard"},
			}),
		},
		{
			name: "priority uppercase GPU key",
			cc: makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
				map[string]interface{}{"machineFamily": "n2", "GPU": map[string]interface{}{"type": "nvidia-l4"}},
			}),
		},
		{
			name: "priority TPU machineFamily tpu7x",
			cc: makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
				map[string]interface{}{"machineFamily": "tpu7x"},
			}),
		},
		{
			name: "priority a4x machineType",
			cc: makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
				map[string]interface{}{"machineType": "a4x-highgpu-4g"},
			}),
		},
		{
			name: "multi-key effectiveCPUSelector partial match rejected",
			cc: makeCC(true, map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{
				map[string]interface{}{"machineFamily": "e2"},
			}),
		},
	} {
		sel := cpuSel
		if accelSpec.name == "multi-key effectiveCPUSelector partial match rejected" {
			sel = map[string]string{"hibernaut-enabled": "true", "team": "ml"}
		}
		if ok, _ := ValidateCPUOnlyComputeClass(accelSpec.cc, sel); ok {
			t.Fatalf("expected %s ComputeClass to be rejected", accelSpec.name)
		}
	}

	// Verify CPU machine families (e2, n2, n2d, c3, c4, c4d, n4, t2d, t2a, g1-small) are never falsely flagged as accelerators.
	for _, fam := range []string{"e2", "n2", "n2d", "c3", "c3d", "c4", "c4d", "n4", "t2d", "t2a", "g1-small", "e2-standard-8"} {
		if IsAcceleratorMachineFamilyOrType(fam, fam) {
			t.Fatalf("CPU family/type %q falsely classified as accelerator", fam)
		}
	}
	for _, fam := range []string{"g2", "g2-standard-8", "g4", "g4-standard-48", "a2", "a2-highgpu-1g", "a3", "a3-megagpu-8g", "a4", "a4x", "ct4p", "ct5lp-hightpu-4t", "ct6e", "tpu-v5e", "tpu7x", "v6e"} {
		if !IsAcceleratorMachineFamilyOrType(fam, fam) {
			t.Fatalf("accelerator family/type %q failed to be classified as accelerator", fam)
		}
	}
}

func TestCycle1ZeroGPUArchOSAutoLabelsAndStaticBypass(t *testing.T) {
	t.Run("IsNodeReadySchedulableNonAcceleratorNode_arch_os_gates", func(t *testing.T) {
		makeNode := func(name string, labels map[string]string) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
				Status: corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				},
			}
		}
		if !IsNodeReadySchedulableNonAcceleratorNode(makeNode("amd64-linux", map[string]string{
			"hibernaut-enabled":  "true",
			"kubernetes.io/arch": "amd64",
			"kubernetes.io/os":   "linux",
		})) {
			t.Fatal("expected Ready amd64/linux non-accelerator node to pass")
		}
		if !IsNodeReadySchedulableNonAcceleratorNode(makeNode("missing-arch-os", map[string]string{
			"hibernaut-enabled": "true",
		})) {
			t.Fatal("expected Ready node without explicit arch/os labels to pass")
		}
		for _, tc := range []struct {
			name   string
			labels map[string]string
		}{
			{"arm64", map[string]string{"hibernaut-enabled": "true", "kubernetes.io/arch": "arm64", "kubernetes.io/os": "linux"}},
			{"beta_arm64", map[string]string{"hibernaut-enabled": "true", "beta.kubernetes.io/arch": "arm64"}},
			{"windows", map[string]string{"hibernaut-enabled": "true", "kubernetes.io/arch": "amd64", "kubernetes.io/os": "windows"}},
			{"beta_windows", map[string]string{"hibernaut-enabled": "true", "beta.kubernetes.io/os": "windows"}},
		} {
			if IsNodeReadySchedulableNonAcceleratorNode(makeNode(tc.name, tc.labels)) {
				t.Fatalf("expected non-amd64/non-linux node %s to be rejected", tc.name)
			}
		}
	})

	t.Run("ValidateCPUOnlyComputeClass_rejects_arm64_and_skips_gke_auto_system_labels", func(t *testing.T) {
		makeCC := func(nodeLabels map[string]interface{}, priorities []interface{}) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "cloud.google.com/v1",
					"kind":       "ComputeClass",
					"metadata":   map[string]interface{}{"name": "cc-test"},
					"spec": map[string]interface{}{
						"nodePoolAutoCreation": map[string]interface{}{"enabled": true},
						"nodePoolConfig":       map[string]interface{}{"nodeLabels": nodeLabels},
						"priorities":           priorities,
					},
				},
			}
		}
		cpuSel := map[string]string{"hibernaut-enabled": "true"}

		// ARM64 machine families/types/podFamilies (c4a, n4a, t2a) must be rejected.
		for _, p := range []map[string]interface{}{
			{"machineFamily": "c4a"},
			{"machineFamily": "n4a"},
			{"machineFamily": "t2a"},
			{"machineType": "c4a-standard-8"},
			{"machineType": "n4a-standard-4"},
			{"machineType": "t2a-standard-8"},
			{"podFamily": "c4a-standard"},
		} {
			cc := makeCC(map[string]interface{}{"hibernaut-enabled": "true"}, []interface{}{p})
			if ok, _ := ValidateCPUOnlyComputeClass(cc, cpuSel); ok {
				t.Fatalf("expected ARM64 priority %+v to be rejected", p)
			}
		}
		// Non-amd64 or non-linux nodeLabels in nodePoolConfig must be rejected.
		for _, badLabels := range []map[string]interface{}{
			{"hibernaut-enabled": "true", "kubernetes.io/arch": "arm64"},
			{"hibernaut-enabled": "true", "kubernetes.io/os": "windows"},
		} {
			cc := makeCC(badLabels, []interface{}{map[string]interface{}{"machineFamily": "n2d"}})
			if ok, _ := ValidateCPUOnlyComputeClass(cc, cpuSel); ok {
				t.Fatalf("expected non-amd64/non-linux nodePoolConfig.nodeLabels %+v to be rejected", badLabels)
			}
		}

		// U6: GKE auto-system labels in effectiveCPUSelector (gke-spot, gke-provisioning, os, arch)
		// must NOT fail ComputeClass validation just because they are omitted from nodePoolConfig.nodeLabels.
		validCC := makeCC(
			map[string]interface{}{"hibernaut-enabled": "true"},
			[]interface{}{map[string]interface{}{"machineFamily": "n2d", "spot": true}},
		)
		autoSel := map[string]string{
			"hibernaut-enabled":                 "true",
			"cloud.google.com/gke-spot":         "true",
			"cloud.google.com/gke-provisioning": "spot",
			"kubernetes.io/os":                  "linux",
			"kubernetes.io/arch":                "amd64",
		}
		if ok, reason := ValidateCPUOnlyComputeClass(validCC, autoSel); !ok {
			t.Fatalf("expected ComputeClass to pass when effectiveCPUSelector includes GKE auto-system keys, got reason=%q", reason)
		}
		// Non-amd64 or non-linux in effectiveCPUSelector must still be rejected.
		if ok, _ := ValidateCPUOnlyComputeClass(validCC, map[string]string{
			"hibernaut-enabled":  "true",
			"kubernetes.io/arch": "arm64",
		}); ok {
			t.Fatal("expected effectiveCPUSelector kubernetes.io/arch=arm64 to be rejected")
		}
		if ok, _ := ValidateCPUOnlyComputeClass(validCC, map[string]string{
			"hibernaut-enabled": "true",
			"kubernetes.io/os":  "windows",
		}); ok {
			t.Fatal("expected effectiveCPUSelector kubernetes.io/os=windows to be rejected")
		}
	})

	t.Run("EvaluateZeroGPUStaticBypass_U1a_rules_and_A1_gpu_guard", func(t *testing.T) {
		cpuSel := map[string]string{"hibernaut-enabled": "true", "pool": "cpu"}
		baseCPUPod := func() *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "cpu-job-0", Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "worker", Image: "python:3.12"}},
				},
			}
		}

		// Clean 0-GPU Pod passes static checks.
		if bypassed, reason := EvaluateZeroGPUStaticBypass(baseCPUPod(), cpuSel); bypassed {
			t.Fatalf("expected clean 0-GPU Pod not to be statically bypassed, got %q", reason)
		}

		// A1: GPU Pod (nvidia.com/gpu >= 1) MUST NEVER be bypassed by 0-GPU static rules,
		// even when carrying gke-accelerator, resourceClaims, and conflicting nodeSelector keys.
		gpuPod := baseCPUPod()
		gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
			corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
		}
		gpuPod.Spec.NodeSelector = map[string]string{
			"cloud.google.com/gke-accelerator": "nvidia-l4",
			"hibernaut-enabled":                "false",
		}
		gpuPod.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "gpu-claim"}}
		if bypassed, reason := EvaluateZeroGPUStaticBypass(gpuPod, cpuSel); bypassed {
			t.Fatalf("A1 violation: GPU Pod must NEVER hit 0-GPU static bypass, got %q", reason)
		}

		// U1a: All 0-GPU static bypass rules.
		cases := []struct {
			name   string
			mutate func(*corev1.Pod)
			sel    map[string]string
		}{
			{
				name:   "unset_cpu_selector",
				mutate: func(*corev1.Pod) {},
				sel:    nil,
			},
			{
				name: "pod_spec_resourceClaims",
				mutate: func(p *corev1.Pod) {
					p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "dra-gpu"}}
				},
				sel: cpuSel,
			},
			{
				name: "container_resource_claims",
				mutate: func(p *corev1.Pod) {
					p.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "dra-gpu"}}
				},
				sel: cpuSel,
			},
			{
				name: "initContainer_nvidia_gpu",
				mutate: func(p *corev1.Pod) {
					p.Spec.InitContainers = []corev1.Container{{
						Name:  "init-gpu",
						Image: "busybox",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
						},
					}}
				},
				sel: cpuSel,
			},
			{
				name: "container_nvidia_mig",
				mutate: func(p *corev1.Pod) {
					p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{
						corev1.ResourceName("nvidia.com/mig-1g.5gb"): resource.MustParse("1"),
					}
				},
				sel: cpuSel,
			},
			{
				name: "ephemeralContainer_nvidia_mig",
				mutate: func(p *corev1.Pod) {
					p.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
						EphemeralContainerCommon: corev1.EphemeralContainerCommon{
							Name:  "debug-mig",
							Image: "busybox",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceName("nvidia.com/mig-2g.10gb"): resource.MustParse("1")},
							},
						},
					}}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_gke_accelerator",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_gpu_present",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"nvidia.com/gpu.present": "true"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_tpu",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"cloud.google.com/gke-tpu-accelerator": "tpu-v5-lite-podslice"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_arm64",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"kubernetes.io/arch": "arm64"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_windows",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"kubernetes.io/os": "windows"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_arm64_machine_family",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{LabelMachineFamily: "c4a"}
				},
				sel: cpuSel,
			},
			{
				name: "nodeSelector_conflicts_with_effectiveCPUSelector",
				mutate: func(p *corev1.Pod) {
					p.Spec.NodeSelector = map[string]string{"pool": "other-cpu-pool"}
				},
				sel: cpuSel,
			},
			{
				name: "required_nodeAffinity_gke_accelerator",
				mutate: func(p *corev1.Pod) {
					p.Spec.Affinity = &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchExpressions: []corev1.NodeSelectorRequirement{{
										Key:      "cloud.google.com/gke-accelerator",
										Operator: corev1.NodeSelectorOpExists,
									}},
								}},
							},
						},
					}
				},
				sel: cpuSel,
			},
			{
				name: "required_nodeAffinity_arm64",
				mutate: func(p *corev1.Pod) {
					p.Spec.Affinity = &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchExpressions: []corev1.NodeSelectorRequirement{{
										Key:      "kubernetes.io/arch",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{"arm64"},
									}},
								}},
							},
						},
					}
				},
				sel: cpuSel,
			},
			{
				name: "required_nodeAffinity_conflicts_with_effectiveCPUSelector",
				mutate: func(p *corev1.Pod) {
					p.Spec.Affinity = &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{{
									MatchExpressions: []corev1.NodeSelectorRequirement{{
										Key:      "hibernaut-enabled",
										Operator: corev1.NodeSelectorOpDoesNotExist,
									}},
								}},
							},
						},
					}
				},
				sel: cpuSel,
			},
		}
		for _, tc := range cases {
			p := baseCPUPod()
			tc.mutate(p)
			if bypassed, _ := EvaluateZeroGPUStaticBypass(p, tc.sel); !bypassed {
				t.Fatalf("expected EvaluateZeroGPUStaticBypass=true for case %s", tc.name)
			}
		}
	})
}
