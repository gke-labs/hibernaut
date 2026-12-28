// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package workload

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func makeRayPodWithMount(mount corev1.VolumeMount, vol corev1.Volume, ray bool) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ml"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:         "ray-head",
				Image:        "example.invalid/ray:1",
				VolumeMounts: []corev1.VolumeMount{mount},
			}},
			Volumes: []corev1.Volume{vol},
		},
	}
	if ray {
		p.Labels = map[string]string{LabelRayNodeType: "head", LabelRayGroup: RayHeadGroupName}
		p.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "ray.io/v1", Kind: KindRayCluster, Name: "demo-ray", UID: "rc-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
		}}
	}
	return p
}

func TestRayTmpEmptyDirAllowlist(t *testing.T) {
	emptyVol := corev1.Volume{Name: "ray-logs", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	memVol := corev1.Volume{Name: "ray-logs", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}}
	hostVol := corev1.Volume{Name: "ray-logs", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/ray"}}}
	baseMount := corev1.VolumeMount{Name: "ray-logs", MountPath: "/tmp/ray"}

	allowed := makeRayPodWithMount(baseMount, emptyVol, true)
	if bypass, reason := PodRequiresSecurityBypass(allowed); !bypass {
		t.Fatalf("expected default PodRequiresSecurityBypass to reject /tmp/ray (reason=%q)", reason)
	}
	if reserved, _ := PodHasReservedHibernautMountOrVolume(allowed); !reserved {
		t.Fatalf("expected default PodHasReservedHibernautMountOrVolume to reject /tmp/ray")
	}
	if bypass, reason := PodRequiresSecurityBypassAllowingRayTmp(allowed); bypass {
		t.Fatalf("expected AllowingRayTmp to permit /tmp/ray emptyDir on Ray pod, got %q", reason)
	}
	if bypass, reason := PodRequiresSecurityBypassAllowingRayTmp(makeRayPodWithMount(baseMount, memVol, true)); bypass {
		t.Fatalf("expected AllowingRayTmp to permit Memory emptyDir on Ray pod, got %q", reason)
	}

	roMount := baseMount
	roMount.ReadOnly = true
	subMount := baseMount
	subMount.SubPath = "sub"
	parentMount := baseMount
	parentMount.MountPath = "/tmp"
	childMount := baseMount
	childMount.MountPath = "/tmp/ray/sub"
	cudaMount := baseMount
	cudaMount.MountPath = "/tmp/snapshot-cuda"

	shared := makeRayPodWithMount(baseMount, emptyVol, true)
	shared.Spec.Containers = append(shared.Spec.Containers, corev1.Container{
		Name: "sidecar", Image: "example.invalid/s:1", VolumeMounts: []corev1.VolumeMount{baseMount},
	})
	secondCtr := makeRayPodWithMount(baseMount, emptyVol, true)
	secondCtr.Spec.Containers[0].VolumeMounts = nil
	secondCtr.Spec.Containers = append(secondCtr.Spec.Containers, corev1.Container{
		Name: "sidecar", Image: "example.invalid/s:1", VolumeMounts: []corev1.VolumeMount{baseMount},
	})

	cases := []struct {
		name string
		pod  *corev1.Pod
	}{
		{"non-ray-pod", makeRayPodWithMount(baseMount, emptyVol, false)},
		{"hostPath", makeRayPodWithMount(baseMount, hostVol, true)},
		{"readOnly", makeRayPodWithMount(roMount, emptyVol, true)},
		{"subPath", makeRayPodWithMount(subMount, emptyVol, true)},
		{"parent-tmp", makeRayPodWithMount(parentMount, emptyVol, true)},
		{"child-sub", makeRayPodWithMount(childMount, emptyVol, true)},
		{"snapshot-cuda", makeRayPodWithMount(cudaMount, emptyVol, true)},
		{"shared-containers", shared},
		{"second-container", secondCtr},
	}
	for _, tc := range cases {
		if bypass, _ := PodRequiresSecurityBypassAllowingRayTmp(tc.pod); !bypass {
			t.Errorf("case %s: expected rejection by PodRequiresSecurityBypassAllowingRayTmp", tc.name)
		}
		if reserved, _ := PodHasReservedHibernautMountOrVolumeAllowingRayTmp(tc.pod); !reserved {
			t.Errorf("case %s: expected rejection by PodHasReservedHibernautMountOrVolumeAllowingRayTmp", tc.name)
		}
	}
}

func makeRayWorkerWithMount(mount corev1.VolumeMount, vol corev1.Volume, includePrimary bool) *corev1.Pod {
	p := makeRayPodWithMount(mount, vol, true)
	p.Labels[LabelRayNodeType] = "worker"
	p.Labels[LabelRayGroup] = "workers"
	p.Spec.Containers[0].Name = "ray-worker"
	if !includePrimary {
		p.Spec.Containers[0].VolumeMounts = nil
	}
	return p
}

func TestRayTmpEmptyDirAllowlistWaitGCSReady(t *testing.T) {
	emptyVol := corev1.Volume{Name: "ray-tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	memVol := corev1.Volume{Name: "ray-tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}}
	otherEmptyVol := corev1.Volume{Name: "other-tmp", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	hostVol := corev1.Volume{Name: "ray-tmp", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/ray"}}}
	cfgVol := corev1.Volume{Name: "ray-tmp", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cm"}}}}
	baseMount := corev1.VolumeMount{Name: "ray-tmp", MountPath: "/tmp/ray"}
	roMount := corev1.VolumeMount{Name: "ray-tmp", MountPath: "/tmp/ray", ReadOnly: true}
	subPathMount := corev1.VolumeMount{Name: "ray-tmp", MountPath: "/tmp/ray", SubPath: "sub"}
	childMount := corev1.VolumeMount{Name: "ray-tmp", MountPath: "/tmp/ray/sub"}
	otherMount := corev1.VolumeMount{Name: "other-tmp", MountPath: "/tmp/ray"}
	always := corev1.ContainerRestartPolicyAlways

	withInit := func(p *corev1.Pod, inits ...corev1.Container) *corev1.Pod {
		p.Spec.InitContainers = append(p.Spec.InitContainers, inits...)
		return p
	}
	waitInit := corev1.Container{Name: "wait-gcs-ready", Image: "example.invalid/ray:1", VolumeMounts: []corev1.VolumeMount{baseMount}}

	for _, vol := range []corev1.Volume{emptyVol, memVol} {
		okWorker := withInit(makeRayWorkerWithMount(baseMount, vol, true), waitInit)
		if bypass, _ := PodRequiresSecurityBypass(okWorker); !bypass {
			t.Fatalf("medium=%q: expected default PodRequiresSecurityBypass to reject worker /tmp/ray", vol.EmptyDir.Medium)
		}
		if reserved, _ := PodHasReservedHibernautMountOrVolume(okWorker); !reserved {
			t.Fatalf("medium=%q: expected default PodHasReservedHibernautMountOrVolume to reject worker /tmp/ray", vol.EmptyDir.Medium)
		}
		if bypass, reason := PodRequiresSecurityBypassAllowingRayTmp(okWorker); bypass {
			t.Fatalf("medium=%q: expected worker containers[0]+wait-gcs-ready to pass security check, got %q", vol.EmptyDir.Medium, reason)
		}
		if reserved, reason := PodHasReservedHibernautMountOrVolumeAllowingRayTmp(okWorker); reserved {
			t.Fatalf("medium=%q: expected worker containers[0]+wait-gcs-ready to pass reserved check, got %q", vol.EmptyDir.Medium, reason)
		}
	}

	sidecarWait := waitInit
	sidecarWait.RestartPolicy = &always

	otherInit := waitInit
	otherInit.Name = "custom-init"

	waitChild := waitInit
	waitChild.VolumeMounts = []corev1.VolumeMount{childMount}

	waitRO := waitInit
	waitRO.VolumeMounts = []corev1.VolumeMount{roMount}

	waitSubPath := waitInit
	waitSubPath.VolumeMounts = []corev1.VolumeMount{subPathMount}

	waitDiffVol := waitInit
	waitDiffVol.VolumeMounts = []corev1.VolumeMount{otherMount}

	workerSecondCtr := withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitInit)
	workerSecondCtr.Spec.Containers = append(workerSecondCtr.Spec.Containers, corev1.Container{
		Name: "sidecar", Image: "example.invalid/s:1", VolumeMounts: []corev1.VolumeMount{baseMount},
	})

	workerDiffVol := withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitDiffVol)
	workerDiffVol.Spec.Volumes = append(workerDiffVol.Spec.Volumes, otherEmptyVol)

	workerExtraMount := withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), corev1.Container{
		Name:         "wait-gcs-ready",
		Image:        "example.invalid/ray:1",
		VolumeMounts: []corev1.VolumeMount{baseMount, {Name: "ray-tmp", MountPath: "/extra"}},
	})

	workerDupWait := withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitInit, waitInit)

	rejectCases := []struct {
		name string
		pod  *corev1.Pod
	}{
		{"worker-sidecar-wait-gcs", withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), sidecarWait)},
		{"worker-other-init", withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), otherInit)},
		{"worker-second-container", workerSecondCtr},
		{"worker-hostPath", withInit(makeRayWorkerWithMount(baseMount, hostVol, true), waitInit)},
		{"worker-configMap", withInit(makeRayWorkerWithMount(baseMount, cfgVol, true), waitInit)},
		{"worker-wait-child-path", withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitChild)},
		{"worker-wait-readonly", withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitRO)},
		{"worker-wait-subpath", withInit(makeRayWorkerWithMount(baseMount, emptyVol, true), waitSubPath)},
		{"worker-wait-without-primary", withInit(makeRayWorkerWithMount(baseMount, emptyVol, false), waitInit)},
		{"worker-wait-different-volume", workerDiffVol},
		{"worker-wait-extra-mount", workerExtraMount},
		{"worker-duplicate-wait-init", workerDupWait},
		{"head-with-wait-gcs", withInit(makeRayPodWithMount(baseMount, emptyVol, true), waitInit)},
	}
	for _, tc := range rejectCases {
		if bypass, _ := PodRequiresSecurityBypassAllowingRayTmp(tc.pod); !bypass {
			t.Errorf("case %s: expected rejection by PodRequiresSecurityBypassAllowingRayTmp", tc.name)
		}
		if reserved, _ := PodHasReservedHibernautMountOrVolumeAllowingRayTmp(tc.pod); !reserved {
			t.Errorf("case %s: expected rejection by PodHasReservedHibernautMountOrVolumeAllowingRayTmp", tc.name)
		}
	}
}
