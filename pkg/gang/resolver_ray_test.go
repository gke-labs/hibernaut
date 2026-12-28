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

package gang

import (
	"context"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

type rayTestReader struct {
	rcs map[string]*unstructured.Unstructured
	rjs map[string]*unstructured.Unstructured
}

func (r rayTestReader) GetPod(context.Context, string, string, types.UID) (*corev1.Pod, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "")
}
func (r rayTestReader) GetJob(context.Context, string, string, types.UID) (*batchv1.Job, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, "")
}
func (r rayTestReader) GetStatefulSet(context.Context, string, string, types.UID) (*appsv1.StatefulSet, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "statefulsets"}, "")
}
func (r rayTestReader) GetJobSet(context.Context, string, string, types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "jobset.x-k8s.io", Resource: "jobsets"}, "")
}
func (r rayTestReader) GetPyTorchJob(context.Context, string, string, types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "kubeflow.org", Resource: "pytorchjobs"}, "")
}
func (r rayTestReader) GetTrainJob(context.Context, string, string, types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "trainer.kubeflow.org", Resource: "trainjobs"}, "")
}
func (r rayTestReader) GetLWS(context.Context, string, string, types.UID) (*unstructured.Unstructured, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "leaderworkerset.x-k8s.io", Resource: "leaderworkersets"}, "")
}
func (r rayTestReader) GetRayCluster(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if u, ok := r.rcs[ns+"/"+name]; ok {
		return u.DeepCopy(), nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "ray.io", Resource: "rayclusters"}, name)
}
func (r rayTestReader) GetRayJob(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if u, ok := r.rjs[ns+"/"+name]; ok {
		return u.DeepCopy(), nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "ray.io", Resource: "rayjobs"}, name)
}

func makeValidRayClusterSpec() map[string]interface{} {
	return map[string]interface{}{
		"headGroupSpec": map[string]interface{}{
			"rayStartParams": map[string]interface{}{},
			"template": map[string]interface{}{
				"metadata": map[string]interface{}{
					"labels":      map[string]interface{}{"hibernaut.gke.io/enabled": "true"},
					"annotations": map[string]interface{}{},
				},
				"spec": map[string]interface{}{
					"containers": []interface{}{map[string]interface{}{
						"name":  "ray-head",
						"image": "example.invalid/ray:1",
					}},
				},
			},
		},
		"workerGroupSpecs": []interface{}{
			map[string]interface{}{
				"groupName":      "zeta",
				"replicas":       int64(1),
				"rayStartParams": map[string]interface{}{},
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{
						"labels": map[string]interface{}{"hibernaut.gke.io/enabled": "true"},
					},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{
							"name":  "ray-worker",
							"image": "example.invalid/ray:1",
						}},
					},
				},
			},
			map[string]interface{}{
				"groupName":      "alpha",
				"replicas":       int64(2),
				"rayStartParams": map[string]interface{}{},
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{
						"labels": map[string]interface{}{"hibernaut.gke.io/enabled": "true"},
					},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{
							"name":  "ray-worker",
							"image": "example.invalid/ray:1",
						}},
					},
				},
			},
		},
	}
}

func makeValidRayCluster(ns, name, uid string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata": map[string]interface{}{
			"name":        name,
			"namespace":   ns,
			"uid":         uid,
			"annotations": map[string]interface{}{AnnMultiNode: "true", "ray.io/ft-enabled": "false"},
		},
		"spec": makeValidRayClusterSpec(),
	}}
}

func makeRayMemberPod(ns, rcName, rcUID, nodeType, group string) *corev1.Pod {
	cname := "ray-worker"
	if nodeType == "head" {
		cname = "ray-head"
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: rcName + "-" + nodeType + "-",
			Namespace:    ns,
			Labels: map[string]string{
				"hibernaut.gke.io/enabled": "true",
				workload.LabelRayCluster:   rcName,
				workload.LabelRayNodeType:  nodeType,
				workload.LabelRayGroup:     group,
			},
			Annotations: map[string]string{"ray.io/ft-enabled": "false"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "ray.io/v1",
				Kind:               workload.KindRayCluster,
				Name:               rcName,
				UID:                types.UID(rcUID),
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: cname, Image: "example.invalid/ray:1"}},
		},
	}
}

func TestRayClusterAndRayJobResolution(t *testing.T) {
	ctx := context.Background()
	rc := makeValidRayCluster("ml", "demo-ray", "rc-uid-1")
	reader := rayTestReader{rcs: map[string]*unstructured.Unstructured{"ml/demo-ray": rc}}
	reg := NewDefaultRegistryWithRay()

	// Default registry must not match Ray pods.
	headPod := makeRayMemberPod("ml", "demo-ray", "rc-uid-1", "head", workload.RayHeadGroupName)
	if s, d, err := NewDefaultRegistry().Resolve(ctx, reader, headPod); s != nil || d != nil || err != nil {
		t.Fatalf("default registry unexpectedly matched Ray pod: s=%v d=%v err=%v", s, d, err)
	}

	spec, dec, err := reg.Resolve(ctx, reader, headPod)
	if err != nil || dec != nil || spec == nil {
		t.Fatalf("head resolve failed: spec=%v dec=%v err=%v", spec, dec, err)
	}
	if spec.Size != 4 || spec.SlotOffset != 0 || spec.SlotCount != 1 || spec.SurvivorHold || !spec.AllowSilentGPU || !spec.DeferredResume {
		t.Fatalf("unexpected head spec: %+v", spec)
	}
	wantHosts := []string{
		"demo-ray-head-svc",
		"demo-ray-head-svc.ml",
		"demo-ray-head-svc.ml.svc",
		"demo-ray-head-svc.ml.svc.cluster.local",
	}
	if got := spec.Hostnames(0); !slices.Equal(got, wantHosts) {
		t.Fatalf("Hostnames(0)=%v, want %v", got, wantHosts)
	}

	// Lexicographic sorting puts alpha (1..2) before zeta (3).
	alphaPod := makeRayMemberPod("ml", "demo-ray", "rc-uid-1", "worker", "alpha")
	aSpec, aDec, aErr := reg.Resolve(ctx, reader, alphaPod)
	if aErr != nil || aDec != nil || aSpec == nil || aSpec.SlotOffset != 1 || aSpec.SlotCount != 2 {
		t.Fatalf("alpha resolve: spec=%+v dec=%v err=%v", aSpec, aDec, aErr)
	}
	zetaPod := makeRayMemberPod("ml", "demo-ray", "rc-uid-1", "worker", "zeta")
	zSpec, zDec, zErr := reg.Resolve(ctx, reader, zetaPod)
	if zErr != nil || zDec != nil || zSpec == nil || zSpec.SlotOffset != 3 || zSpec.SlotCount != 1 {
		t.Fatalf("zeta resolve: spec=%+v dec=%v err=%v", zSpec, zDec, zErr)
	}
	if aSpec.MemberIdentity != nil {
		n0, _ := aSpec.MemberIdentity(0)
		n1, _ := aSpec.MemberIdentity(1)
		n3, _ := aSpec.MemberIdentity(3)
		if n0 == n1 || n1 == n3 {
			t.Fatalf("expected unique MemberIdentity per slot: %q %q %q", n0, n1, n3)
		}
	}

	// UID mismatch declines.
	badUIDPod := makeRayMemberPod("ml", "demo-ray", "rc-wrong", "head", workload.RayHeadGroupName)
	if _, d, _ := reg.Resolve(ctx, reader, badUIDPod); d == nil {
		t.Fatalf("expected decline on RayCluster UID mismatch")
	}

	// RayJob owned child RayCluster resolves root to RayJob; ignores ray.io/originated-from-* without ownerRef.
	rj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayJob,
		"metadata": map[string]interface{}{
			"name":        "demo-rj",
			"namespace":   "ml",
			"uid":         "rj-uid-1",
			"annotations": map[string]interface{}{AnnMultiNode: "true"},
		},
		"spec": map[string]interface{}{
			"submissionMode": "HTTPMode",
			"rayClusterSpec": makeValidRayClusterSpec(),
		},
	}}
	childRC := makeValidRayCluster("ml", "demo-rj-child", "rc-child-1")
	childRC.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "demo-rj", UID: "rj-uid-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}})
	rjReader := rayTestReader{
		rcs: map[string]*unstructured.Unstructured{"ml/demo-rj-child": childRC},
		rjs: map[string]*unstructured.Unstructured{"ml/demo-rj": rj},
	}
	rjPod := makeRayMemberPod("ml", "demo-rj-child", "rc-child-1", "head", workload.RayHeadGroupName)
	rjSpec, rjDec, rjErr := reg.Resolve(ctx, rjReader, rjPod)
	if rjErr != nil || rjDec != nil || rjSpec == nil || rjSpec.RootKind != workload.KindRayJob || rjSpec.RootName != "demo-rj" || rjSpec.ChildRootName != "demo-rj-child" {
		t.Fatalf("RayJob resolve: spec=%+v dec=%v err=%v", rjSpec, rjDec, rjErr)
	}
	// Spoofed ray.io/originated-from-* labels without ownerRef stay RayCluster.
	spoofRC := makeValidRayCluster("ml", "demo-spoof", "rc-spoof-1")
	spoofRC.SetLabels(map[string]string{
		"ray.io/originated-from-crd":     "RayJob",
		"ray.io/originated-from-cr-name": "demo-rj",
	})
	rjReader.rcs["ml/demo-spoof"] = spoofRC
	spoofSpec, _, _ := reg.Resolve(ctx, rjReader, makeRayMemberPod("ml", "demo-spoof", "rc-spoof-1", "head", workload.RayHeadGroupName))
	if spoofSpec == nil || spoofSpec.RootKind != workload.KindRayCluster {
		t.Fatalf("expected originated-from labels without ownerRef to stay RayCluster, got %+v", spoofSpec)
	}
}

func TestRayConfigConflictRules(t *testing.T) {
	mutateSpec := func(fn func(s map[string]interface{}), rcAnns map[string]string) (*RayClusterLayout, *Decline) {
		s := makeValidRayClusterSpec()
		if fn != nil {
			fn(s)
		}
		anns := map[string]string{AnnMultiNode: "true"}
		for k, v := range rcAnns {
			anns[k] = v
		}
		return InspectRayClusterSpec(s, "demo", anns, nil, "hibernaut.gke.io/enabled", true)
	}

	// Accepted cases: ft-enabled=false, dashboard-host=0.0.0.0, minReplicas!=maxReplicas (with warning).
	if l, d := mutateSpec(func(s map[string]interface{}) {
		s["headGroupSpec"].(map[string]interface{})["rayStartParams"] = map[string]interface{}{"dashboard-host": "0.0.0.0"}
		wg := s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})
		wg["minReplicas"] = int64(1)
		wg["maxReplicas"] = int64(4)
	}, map[string]string{"ray.io/ft-enabled": "false"}); d != nil || l == nil || len(l.Warnings) == 0 {
		t.Fatalf("expected accepted with warning, got l=%v d=%v", l, d)
	}

	conflicts := []struct {
		name   string
		fn     func(s map[string]interface{})
		rcAnns map[string]string
	}{
		{"autoscaling", func(s map[string]interface{}) { s["enableInTreeAutoscaling"] = true }, nil},
		{"gcsFT", func(s map[string]interface{}) { s["gcsFaultToleranceOptions"] = map[string]interface{}{} }, nil},
		{"ftEnabledTrue", nil, map[string]string{"ray.io/ft-enabled": "true"}},
		{"overwriteCmd", nil, map[string]string{"ray.io/overwrite-container-cmd": "true"}},
		{"independentTasks", nil, map[string]string{AnnMultiNode: "true", AnnIndependentTasks: "true"}},
		{"dashboardHostNonWildcard", func(s map[string]interface{}) {
			s["headGroupSpec"].(map[string]interface{})["rayStartParams"] = map[string]interface{}{"dashboard-host": "127.0.0.1"}
		}, nil},
		{"conflictingNodeIPParam", func(s map[string]interface{}) {
			s["headGroupSpec"].(map[string]interface{})["rayStartParams"] = map[string]interface{}{"node-ip-address": "10.0.0.5"}
		}, nil},
		{"wrongHeadContainer", func(s map[string]interface{}) {
			ctrs := s["headGroupSpec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})["containers"].([]interface{})
			ctrs[0].(map[string]interface{})["name"] = "sidecar"
		}, nil},
		{"missingEnabledLabel", func(s map[string]interface{}) {
			s["headGroupSpec"].(map[string]interface{})["template"].(map[string]interface{})["metadata"].(map[string]interface{})["labels"] = map[string]interface{}{}
		}, nil},
		{"redisEnv", func(s map[string]interface{}) {
			ctrs := s["headGroupSpec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})["containers"].([]interface{})
			ctrs[0].(map[string]interface{})["env"] = []interface{}{map[string]interface{}{"name": "RAY_REDIS_ADDRESS", "value": "10.0.0.9:6379"}}
		}, nil},
		{"zeroReplicas", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["replicas"] = int64(0)
		}, nil},
		{"numOfHostsGt1", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["numOfHosts"] = int64(2)
		}, nil},
		{"emptyGroupName", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["groupName"] = ""
		}, nil},
		{"dupGroupName", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[1].(map[string]interface{})["groupName"] = "zeta"
		}, nil},
		{"groupSuspend", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["suspend"] = true
		}, nil},
		{"workersToDelete", func(s map[string]interface{}) {
			s["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["scaleStrategy"] = map[string]interface{}{
				"workersToDelete": []interface{}{"w-0"},
			}
		}, nil},
		{"sizeLessThan2", func(s map[string]interface{}) { s["workerGroupSpecs"] = []interface{}{} }, nil},
	}
	for _, tc := range conflicts {
		if _, d := mutateSpec(tc.fn, tc.rcAnns); d == nil || d.Reason != ReasonConfigConflict {
			t.Errorf("case %s: expected ReasonConfigConflict, got %+v", tc.name, d)
		}
	}

	// RayService owner ignored by InspectRayCluster (no desired CRs) and declined by Resolver when opted in.
	svcRC := makeValidRayCluster("ml", "svc-rc", "rc-svc")
	svcRC.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "ray.io/v1", Kind: "RayService", Name: "my-svc", UID: "rs-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}})
	if l, d := InspectRayCluster(svcRC, "hibernaut.gke.io/enabled"); l != nil || d != nil {
		t.Fatalf("expected InspectRayCluster to ignore RayService-owned RayCluster, got l=%v d=%+v", l, d)
	}
	svcReader := rayTestReader{rcs: map[string]*unstructured.Unstructured{"ml/svc-rc": svcRC}}
	svcPod := makeRayMemberPod("ml", "svc-rc", "rc-svc", "head", workload.RayHeadGroupName)
	if _, d, err := NewDefaultRegistryWithRay().Resolve(context.Background(), svcReader, svcPod); err != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected RayService decline from Resolve, got d=%+v err=%v", d, err)
	}

	// RayJob submissionMode & clusterSelector checks.
	makeRJ := func(mode string, kueue bool, selector bool) *unstructured.Unstructured {
		spec := map[string]interface{}{"rayClusterSpec": makeValidRayClusterSpec()}
		if mode != "" {
			spec["submissionMode"] = mode
		}
		if selector {
			spec["clusterSelector"] = map[string]interface{}{"ray.io/cluster": "existing"}
		}
		labels := map[string]interface{}{}
		if kueue {
			labels[workload.LabelKueueQueueName] = "lq-main"
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "ray.io/v1",
			"kind":       workload.KindRayJob,
			"metadata": map[string]interface{}{
				"name":        "rj",
				"namespace":   "ml",
				"uid":         "rj-1",
				"labels":      labels,
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": spec,
		}}
	}
	if _, d := InspectRayJob(makeRJ("K8sJobMode", false, false), "hibernaut.gke.io/enabled"); d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected standalone K8sJobMode decline, got %+v", d)
	}
	if _, d := InspectRayJob(makeRJ("", false, false), "hibernaut.gke.io/enabled"); d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected standalone default submissionMode decline, got %+v", d)
	}
	if l, d := InspectRayJob(makeRJ("K8sJobMode", true, false), "hibernaut.gke.io/enabled"); d != nil || l == nil {
		t.Fatalf("expected Kueue K8sJobMode accepted, got l=%v d=%v", l, d)
	}
	if l, d := InspectRayJob(makeRJ("", true, false), "hibernaut.gke.io/enabled"); d != nil || l == nil {
		t.Fatalf("expected Kueue default submissionMode accepted, got l=%v d=%v", l, d)
	}
	if _, d := InspectRayJob(makeRJ("HTTPMode", false, true), "hibernaut.gke.io/enabled"); d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected clusterSelector decline, got %+v", d)
	}
}

func TestRewriteRayStartNodeIPAndGhostLimitAndSilentGPU(t *testing.T) {
	headCmd := "ulimit -n 65536; ray start --head  --block  --dashboard-agent-listen-port=52365  --dashboard-host=0.0.0.0  --memory=1610612736  --metrics-export-port=8080  --num-cpus=1 "
	workerCmd := "ulimit -n 65536; ray start  --address=demo-ray-head-svc.ml.svc.cluster.local:6379  --block  --dashboard-agent-listen-port=52365  --memory=1610612736  --metrics-export-port=8080  --num-cpus=1 "

	gotHead, err := RewriteRayStartNodeIP(headCmd, "198.18.0.1")
	if err != nil {
		t.Fatalf("head rewrite failed: %v", err)
	}
	if !strings.Contains(gotHead, "--node-ip-address=198.18.0.1") || !strings.HasSuffix(gotHead, " ") || !strings.Contains(gotHead, "--head  --block") {
		t.Fatalf("head rewrite did not preserve spacing/inject VIP: %q", gotHead)
	}
	gotWorker, err := RewriteRayStartNodeIP(workerCmd, "198.18.0.2")
	if err != nil {
		t.Fatalf("worker rewrite failed: %v", err)
	}
	if !strings.Contains(gotWorker, "--node-ip-address=198.18.0.2") || !strings.HasSuffix(gotWorker, " ") {
		t.Fatalf("worker rewrite did not preserve spacing/inject VIP: %q", gotWorker)
	}

	for _, ph := range []string{
		"ray start --head --node-ip-address=$MY_POD_IP --block",
		"ray start --head --node-ip-address=$(MY_POD_IP) --block",
		"ray start --head --node-ip-address=${MY_POD_IP} --block",
		"ray start --head --node-ip-address $MY_POD_IP --block",
	} {
		if _, err := RewriteRayStartNodeIP(ph, ""); err != nil {
			t.Errorf("validation rejected placeholder %q: %v", ph, err)
		}
		rw, err := RewriteRayStartNodeIP(ph, "198.18.0.1")
		if err != nil || !strings.Contains(rw, "198.18.0.1") {
			t.Errorf("rewrite failed for %q: rw=%q err=%v", ph, rw, err)
		}
	}

	// Literal IP (including 198.18.0.1 and loopback) rejected during multi-node validation (vip == "").
	for _, bad := range []string{
		"ray start --head --node-ip-address=198.18.0.1",
		"ray start --head --node-ip-address 10.0.0.1",
		"ray start --head --node-ip-address=127.0.0.1",
		"ray start --head --node-ip-address=127.0.0.2",
		"ray start --head --node-ip-address=localhost",
		"echo hello",
		"ray start --head; ray start --block",
	} {
		if _, err := RewriteRayStartNodeIP(bad, ""); err == nil {
			t.Errorf("expected validation error for %q", bad)
		}
	}
	for _, bad := range []string{"127.0.0.1", "127.0.0.2", "localhost"} {
		if _, err := RewriteRayStartNodeIP("ray start --head --node-ip-address="+bad, "198.18.0.1"); err == nil {
			t.Errorf("expected multi-node VIP rewrite to reject %q", bad)
		}
	}

	// DeriveRayGhostLimitBytes precedence: object-store-memory (+ 64 MiB headroom) > /dev/shm sizeLimit > memory limit.
	shmSz := resource.MustParse("2Gi")
	memLim := resource.MustParse("4Gi")
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:         "ray-worker",
				VolumeMounts: []corev1.VolumeMount{{Name: "dshm", MountPath: "/dev/shm"}},
				Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: memLim}},
			}},
			Volumes: []corev1.Volume{{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: &shmSz}}}},
		},
	}
	const oneGiB uint64 = 1 << 30
	wantOneGiB := int64(oneGiB + RayGhostLimitHeadroomBytes)
	gotOneGiB := DeriveRayGhostLimitBytes(pod, nil, map[string]string{"object-store-memory": "1073741824"})
	if gotOneGiB != wantOneGiB {
		t.Fatalf("got %d, want %d", gotOneGiB, wantOneGiB)
	}
	if lim, clamped := ClampRayGhostLimitBytes(uint64(gotOneGiB)); clamped || uint64(lim) != oneGiB+RayGhostLimitHeadroomBytes || uint64(lim) < oneGiB+8 {
		t.Fatalf("expected 1 GiB + 64 MiB unclamped limit covering 1 GiB + 8B Plasma file, got lim=%d clamped=%v", lim, clamped)
	}
	nearCap := uint64(4<<30) - uint64(32<<20)
	gotNearCap := DeriveRayGhostLimitBytes(pod, nil, map[string]string{"object-store-memory": strconv.FormatUint(nearCap, 10)})
	if gotNearCap != int64(nearCap+RayGhostLimitHeadroomBytes) {
		t.Fatalf("near-cap derived = %d, want %d", gotNearCap, nearCap+RayGhostLimitHeadroomBytes)
	}
	if lim, clamped := ClampRayGhostLimitBytes(uint64(gotNearCap)); !clamped || lim != math.MaxUint32 {
		t.Fatalf("expected 4 GiB - 32 MiB object-store-memory to clamp to MaxUint32, got lim=%d clamped=%v", lim, clamped)
	}
	exactCap := uint64(math.MaxUint32) - RayGhostLimitHeadroomBytes
	gotExactCap := DeriveRayGhostLimitBytes(pod, nil, map[string]string{"object-store-memory": strconv.FormatUint(exactCap, 10)})
	if gotExactCap != math.MaxUint32 {
		t.Fatalf("exact-cap derived = %d, want %d", gotExactCap, uint64(math.MaxUint32))
	}
	if lim, clamped := ClampRayGhostLimitBytes(uint64(gotExactCap)); clamped || lim != math.MaxUint32 {
		t.Fatalf("expected MaxUint32 - headroom unclamped at MaxUint32, got lim=%d clamped=%v", lim, clamped)
	}
	overCap := exactCap + 1
	gotOverCap := DeriveRayGhostLimitBytes(pod, nil, map[string]string{"object-store-memory": strconv.FormatUint(overCap, 10)})
	if gotOverCap != int64(math.MaxUint32)+1 {
		t.Fatalf("over-cap derived = %d, want %d", gotOverCap, int64(math.MaxUint32)+1)
	}
	if lim, clamped := ClampRayGhostLimitBytes(uint64(gotOverCap)); !clamped || lim != math.MaxUint32 {
		t.Fatalf("expected MaxUint32 - headroom + 1 clamped to MaxUint32, got lim=%d clamped=%v", lim, clamped)
	}
	for _, huge := range []uint64{
		uint64(math.MaxInt64) - RayGhostLimitHeadroomBytes,
		uint64(math.MaxInt64) - RayGhostLimitHeadroomBytes + 1,
		uint64(math.MaxInt64) - 1,
		math.MaxUint64,
	} {
		if got := DeriveRayGhostLimitBytes(pod, nil, map[string]string{"object-store-memory": strconv.FormatUint(huge, 10)}); got != math.MaxInt64 {
			t.Fatalf("object-store-memory=%d: got %d, want MaxInt64", huge, got)
		}
	}
	if got := DeriveRayGhostLimitBytes(pod, nil, nil); got != shmSz.Value() {
		t.Fatalf("got %d, want %d", got, shmSz.Value())
	}
	fiveGiB := resource.MustParse("5Gi")
	pod.Spec.Volumes[0].EmptyDir.SizeLimit = &fiveGiB
	if got := DeriveRayGhostLimitBytes(pod, nil, nil); got != fiveGiB.Value() {
		t.Fatalf("5Gi /dev/shm fallback: got %d, want %d", got, fiveGiB.Value())
	} else if lim, clamped := ClampRayGhostLimitBytes(uint64(got)); !clamped || lim != math.MaxUint32 {
		t.Fatalf("5Gi /dev/shm fallback clamp: got lim=%d clamped=%v", lim, clamped)
	}
	pod.Spec.Volumes[0].EmptyDir.SizeLimit = nil
	if got := DeriveRayGhostLimitBytes(pod, nil, nil); got != memLim.Value() {
		t.Fatalf("got %d, want %d", got, memLim.Value())
	}

	// validateHeldCounters AllowSilentGPU contract.
	if r := validateHeldCounters(1, true, false, Counters{Ranks: 0, Flags: GateFlagSilentGPUVerified}); r == "" {
		t.Fatalf("expected rejection when AllowSilentGPU=false")
	}
	if r := validateHeldCounters(1, true, true, Counters{Ranks: 0}); r == "" {
		t.Fatalf("expected rejection without GateFlagSilentGPUVerified")
	}
	if r := validateHeldCounters(1, true, true, Counters{Ranks: 0, Flags: GateFlagSilentGPUVerified | GateFlagCmdUnmapped}); r == "" {
		t.Fatalf("expected rejection on GateFlagCmdUnmapped")
	}
	if r := validateHeldCounters(1, true, true, Counters{Ranks: 0, Flags: GateFlagSilentGPUVerified | GateFlagMultiProvider}); r != "member 1 detected multiple NCCL providers" {
		t.Fatalf("expected multi-provider rejection with AllowSilentGPU, got %q", r)
	}
	if r := validateHeldCounters(1, true, false, Counters{Ranks: 1, Min: 2, Max: 2, Flags: GateFlagNCCLSeen | GateFlagMultiProvider}); r != "member 1 detected multiple NCCL providers" {
		t.Fatalf("expected multi-provider rejection in validateHeldCounters, got %q", r)
	}
	if r := validateAlignedCounters(1, Counters{Ranks: 1, Flags: GateFlagNCCLSeen | GateFlagMultiProvider}); r != "member 1 detected multiple NCCL providers" {
		t.Fatalf("expected multi-provider rejection in validateAlignedCounters, got %q", r)
	}
	if r := validateHeldCounters(1, true, true, Counters{Ranks: 0, Flags: GateFlagSilentGPUVerified}); r != "" {
		t.Fatalf("expected acceptance for verified silent GPU, got %q", r)
	}
}
