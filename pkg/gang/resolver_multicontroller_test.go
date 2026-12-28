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
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

type multiReader struct {
	pods map[string]*corev1.Pod
	jobs map[string]*batchv1.Job
	stss map[string]*appsv1.StatefulSet
	jss  map[string]*unstructured.Unstructured
	ptjs map[string]*unstructured.Unstructured
	tjs  map[string]*unstructured.Unstructured
	lwss map[string]*unstructured.Unstructured
	rcs  map[string]*unstructured.Unstructured
	rjs  map[string]*unstructured.Unstructured
}

func (m *multiReader) GetPod(_ context.Context, ns, name string, _ types.UID) (*corev1.Pod, error) {
	if obj, ok := m.pods[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "", Resource: "pods"}, name)
}

func (m *multiReader) GetJob(_ context.Context, ns, name string, _ types.UID) (*batchv1.Job, error) {
	if obj, ok := m.jobs[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, name)
}

func (m *multiReader) GetStatefulSet(_ context.Context, ns, name string, _ types.UID) (*appsv1.StatefulSet, error) {
	if obj, ok := m.stss[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "statefulsets"}, name)
}

func (m *multiReader) GetJobSet(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.jss[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "jobset.x-k8s.io", Resource: "jobsets"}, name)
}

func (m *multiReader) GetPyTorchJob(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.ptjs[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "kubeflow.org", Resource: "pytorchjobs"}, name)
}

func (m *multiReader) GetTrainJob(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.tjs[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "trainer.kubeflow.org", Resource: "trainjobs"}, name)
}

func (m *multiReader) GetLWS(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.lwss[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "leaderworkerset.x-k8s.io", Resource: "leaderworkersets"}, name)
}

func (m *multiReader) GetRayCluster(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.rcs[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "ray.io", Resource: "rayclusters"}, name)
}

func (m *multiReader) GetRayJob(_ context.Context, ns, name string, _ types.UID) (*unstructured.Unstructured, error) {
	if obj, ok := m.rjs[ns+"/"+name]; ok {
		return obj, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Group: "ray.io", Resource: "rayjobs"}, name)
}

func makeReplicatedJob(name string, replicas, par, comp int64, compMode string, podAnns map[string]interface{}, deps []interface{}) map[string]interface{} {
	jobSpec := map[string]interface{}{
		"parallelism": par,
		"completions": comp,
		"template": map[string]interface{}{
			"metadata": map[string]interface{}{
				"annotations": podAnns,
			},
			"spec": map[string]interface{}{
				"containers": []interface{}{
					map[string]interface{}{"name": "train", "image": "example.com/train:v1"},
				},
			},
		},
	}
	if compMode != "" {
		jobSpec["completionMode"] = compMode
	}
	rj := map[string]interface{}{
		"name":     name,
		"replicas": replicas,
		"template": map[string]interface{}{
			"spec": jobSpec,
		},
	}
	if len(deps) > 0 {
		rj["dependsOn"] = deps
	}
	return rj
}

func makeJobSetFixtures(ns, name string, jsUID types.UID, rjs []interface{}, subdomain string, tjOwner *metav1.OwnerReference) (*unstructured.Unstructured, *multiReader) {
	js := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      name,
				"namespace": ns,
				"uid":       string(jsUID),
			},
			"spec": map[string]interface{}{
				"replicatedJobs": rjs,
			},
		},
	}
	if subdomain != "" {
		_ = unstructured.SetNestedField(js.Object, subdomain, "spec", "network", "subdomain")
	}
	if tjOwner != nil {
		js.SetOwnerReferences([]metav1.OwnerReference{*tjOwner})
	}
	rd := &multiReader{
		jobs: map[string]*batchv1.Job{},
		stss: map[string]*appsv1.StatefulSet{},
		jss:  map[string]*unstructured.Unstructured{ns + "/" + name: js},
		ptjs: map[string]*unstructured.Unstructured{},
		tjs:  map[string]*unstructured.Unstructured{},
		lwss: map[string]*unstructured.Unstructured{},
	}
	return js, rd
}

func addJobSetPod(rd *multiReader, ns, jsName string, jsUID types.UID, rjName, jobIdx, compIdx string, podAnns map[string]string) *corev1.Pod {
	childName := jsName + "-" + rjName + "-" + jobIdx
	childUID := types.UID("job-" + childName)
	rd.jobs[ns+"/"+childName] = &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      childName,
			Namespace: ns,
			UID:       childUID,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       workload.KindJobSet,
				Name:       jsName,
				UID:        jsUID,
				Controller: ptr.To(true),
			}},
		},
	}
	labels := map[string]string{
		workload.LabelJobSetName:        jsName,
		workload.LabelReplicatedJobName: rjName,
		workload.LabelJobIndex:          jobIdx,
	}
	if compIdx != "" {
		labels[workload.LabelCompletionIndex] = compIdx
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        childName + "-" + compIdx + "-abc",
			Namespace:   ns,
			Labels:      labels,
			Annotations: podAnns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Name:       childName,
				UID:        childUID,
				Controller: ptr.To(true),
			}},
		},
	}
}

func TestDefaultRegistryJobSetAndTrainJob(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistry()
	optAnns := map[string]interface{}{AnnMultiNode: "true"}

	// Standalone JobSet with Complete prerequisite initializer + two opted-in replicatedJobs.
	initRJ := makeReplicatedJob("dataset-init", 1, 1, 1, "Indexed", nil, nil)
	leaderRJ := makeReplicatedJob("leader", 1, 1, 1, "Indexed", optAnns, []interface{}{
		map[string]interface{}{"name": "dataset-init", "status": "Complete"},
	})
	workerRJ := makeReplicatedJob("worker", 1, 2, 2, "Indexed", optAnns, []interface{}{
		map[string]interface{}{"name": "dataset-init", "status": "Complete"},
	})
	js, rd := makeJobSetFixtures("ml", "run", "js-uid-1", []interface{}{initRJ, leaderRJ, workerRJ}, "headless", nil)

	initPod := addJobSetPod(rd, "ml", "run", "js-uid-1", "dataset-init", "0", "0", nil)
	spec, dec, err := reg.Resolve(ctx, rd, initPod)
	if err != nil || spec != nil || dec == nil || !dec.NonMember {
		t.Fatalf("expected initializer NonMember decline, got spec=%v dec=%+v err=%v", spec, dec, err)
	}

	wPod1 := addJobSetPod(rd, "ml", "run", "js-uid-1", "worker", "0", "1", map[string]string{AnnMultiNode: "true"})
	spec, dec, err = reg.Resolve(ctx, rd, wPod1)
	if err != nil || dec != nil || spec == nil {
		t.Fatalf("expected JobSet spec, got spec=%v dec=%+v err=%v", spec, dec, err)
	}
	if spec.RootKind != workload.KindJobSet || spec.ID != "js-uid-1" || spec.Size != 3 || spec.Index != 2 || !spec.SurvivorHold {
		t.Fatalf("unexpected JobSet spec: %+v", spec)
	}
	if spec.WKey != "ml/jobset/run" {
		t.Fatalf("unexpected JobSet WKey: %q", spec.WKey)
	}
	wantHosts := []string{
		"run-worker-0-1",
		"run-worker-0-1.headless",
		"run-worker-0-1.headless.ml",
		"run-worker-0-1.headless.ml.svc",
		"run-worker-0-1.headless.ml.svc.cluster.local",
	}
	if got := spec.Hostnames(2); !slices.Equal(got, wantHosts) {
		t.Fatalf("Hostnames(2)=%v, want %v", got, wantHosts)
	}
	smName, repKey := spec.MemberIdentity(2)
	if smName != "run-worker-0-1" || repKey != "worker-0-1" {
		t.Fatalf("MemberIdentity(2)=(%q,%q)", smName, repKey)
	}

	// Non-prerequisite non-opted-in replicatedJob (status=Ready) fails closed.
	readyRJ := makeReplicatedJob("sidecar", 1, 1, 1, "Indexed", nil, nil)
	badWorker := makeReplicatedJob("worker", 2, 1, 1, "Indexed", optAnns, []interface{}{
		map[string]interface{}{"name": "sidecar", "status": "Ready"},
	})
	_, badRD := makeJobSetFixtures("ml", "bad", "js-uid-bad", []interface{}{readyRJ, badWorker}, "", nil)
	badPod := addJobSetPod(badRD, "ml", "bad", "js-uid-bad", "worker", "0", "0", map[string]string{AnnMultiNode: "true"})
	if s, d, e := reg.Resolve(ctx, badRD, badPod); e != nil || s != nil || d == nil || d.NonMember {
		t.Fatalf("expected fail-closed decline for Ready dependency, got spec=%v dec=%+v err=%v", s, d, e)
	}

	// parallelism != completions fails closed.
	mmRJ := makeReplicatedJob("worker", 1, 2, 4, "Indexed", optAnns, nil)
	_, mmRD := makeJobSetFixtures("ml", "mm", "js-uid-mm", []interface{}{mmRJ}, "", nil)
	mmPod := addJobSetPod(mmRD, "ml", "mm", "js-uid-mm", "worker", "0", "0", map[string]string{AnnMultiNode: "true"})
	if s, d, e := reg.Resolve(ctx, mmRD, mmPod); e != nil || s != nil || d == nil || d.NonMember {
		t.Fatalf("expected decline for parallelism!=completions, got spec=%v dec=%+v err=%v", s, d, e)
	}

	// replicas <= 0 fails closed.
	zeroRJ := makeReplicatedJob("worker", 0, 2, 2, "Indexed", optAnns, nil)
	_, zRD := makeJobSetFixtures("ml", "zr", "js-uid-zr", []interface{}{zeroRJ}, "", nil)
	zPod := addJobSetPod(zRD, "ml", "zr", "js-uid-zr", "worker", "0", "0", map[string]string{AnnMultiNode: "true"})
	if s, d, e := reg.Resolve(ctx, zRD, zPod); e != nil || s != nil || d == nil || d.NonMember {
		t.Fatalf("expected decline for replicas=0, got spec=%v dec=%+v err=%v", s, d, e)
	}

	// independent-tasks + multi-node conflict.
	confRJ := makeReplicatedJob("worker", 2, 1, 1, "Indexed", map[string]interface{}{AnnMultiNode: "true", AnnIndependentTasks: "true"}, nil)
	_, cRD := makeJobSetFixtures("ml", "cf", "js-uid-cf", []interface{}{confRJ}, "", nil)
	cPod := addJobSetPod(cRD, "ml", "cf", "js-uid-cf", "worker", "0", "0", map[string]string{AnnMultiNode: "true"})
	if s, d, e := reg.Resolve(ctx, cRD, cPod); e != nil || s != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected ConfigConflict, got spec=%v dec=%+v err=%v", s, d, e)
	}

	// JobSet RootState: suspend + Completed.
	_ = unstructured.SetNestedField(js.Object, true, "spec", "suspend")
	_ = unstructured.SetNestedSlice(js.Object, []interface{}{map[string]interface{}{"type": "Completed", "status": "True"}}, "status", "conditions")
	rs, err := JobSetResolver{}.RootState(ctx, rd, spec)
	if err != nil || !rs.Exists || !rs.Suspended || !rs.Completed || rs.Failed {
		t.Fatalf("unexpected JobSet RootState: %+v err=%v", rs, err)
	}

	// TrainJob wraps a child JobSet with an initializer; TrainJobResolver takes precedence.
	tjOwner := &metav1.OwnerReference{
		APIVersion: "trainer.kubeflow.org/v1alpha1",
		Kind:       workload.KindTrainJob,
		Name:       "run",
		UID:        "tj-uid-1",
		Controller: ptr.To(true),
	}
	tj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]interface{}{
				"name":      "run",
				"namespace": "ml",
				"uid":       "tj-uid-1",
			},
			"spec": map[string]interface{}{},
		},
	}
	_, tjRD := makeJobSetFixtures("ml", "run", "js-child-uid", []interface{}{initRJ, workerRJ}, "", tjOwner)
	tjRD.tjs["ml/run"] = tj
	tjInitPod := addJobSetPod(tjRD, "ml", "run", "js-child-uid", "dataset-init", "0", "0", nil)
	if s, d, e := reg.Resolve(ctx, tjRD, tjInitPod); e != nil || s != nil || d == nil || !d.NonMember {
		t.Fatalf("expected TrainJob initializer NonMember decline, got spec=%v dec=%+v err=%v", s, d, e)
	}
	tjPod := addJobSetPod(tjRD, "ml", "run", "js-child-uid", "worker", "0", "0", map[string]string{AnnMultiNode: "true"})
	tjSpec, dec, err := reg.Resolve(ctx, tjRD, tjPod)
	if err != nil || dec != nil || tjSpec == nil {
		t.Fatalf("expected TrainJob spec, got spec=%v dec=%+v err=%v", tjSpec, dec, err)
	}
	if tjSpec.RootKind != workload.KindTrainJob || tjSpec.ID != "tj-uid-1" || tjSpec.ChildRootUID != "js-child-uid" || tjSpec.Size != 2 || tjSpec.Index != 0 {
		t.Fatalf("unexpected TrainJob spec: %+v", tjSpec)
	}
	if tjSpec.WKey != "ml/trainjob/run" {
		t.Fatalf("unexpected TrainJob WKey: %q", tjSpec.WKey)
	}
	// Default subdomain defaults to child JobSet name.
	if got := tjSpec.Hostnames(0); !slices.Contains(got, "run-worker-0-0.run.ml.svc.cluster.local") {
		t.Fatalf("missing default subdomain FQDN in %v", got)
	}
	_ = unstructured.SetNestedSlice(tj.Object, []interface{}{map[string]interface{}{"type": "Complete", "status": "True"}}, "status", "conditions")
	trs, err := TrainJobResolver{}.RootState(ctx, tjRD, tjSpec)
	if err != nil || !trs.Exists || !trs.Completed || trs.Failed {
		t.Fatalf("unexpected TrainJob RootState: %+v err=%v", trs, err)
	}
}

func TestPyTorchJobResolver(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistry()
	ptj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       "PyTorchJob",
			"metadata": map[string]interface{}{
				"name":        "run",
				"namespace":   "ml",
				"uid":         "ptj-uid-1",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"pytorchReplicaSpecs": map[string]interface{}{
					"Master": map[string]interface{}{"replicas": int64(1), "template": map[string]interface{}{"spec": map[string]interface{}{}}},
					"Worker": map[string]interface{}{"replicas": int64(2), "template": map[string]interface{}{"spec": map[string]interface{}{}}},
				},
			},
		},
	}
	rd := &multiReader{ptjs: map[string]*unstructured.Unstructured{"ml/run": ptj}}
	makePod := func(rt, idx string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-" + rt + "-" + idx,
				Namespace: "ml",
				Labels: map[string]string{
					workload.LabelPyTorchJobName:      "run",
					workload.LabelPyTorchReplicaType:  rt,
					workload.LabelPyTorchReplicaIndex: idx,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "kubeflow.org/v1",
					Kind:       workload.KindPyTorchJob,
					Name:       "run",
					UID:        "ptj-uid-1",
					Controller: ptr.To(true),
				}},
			},
		}
	}
	mSpec, dec, err := reg.Resolve(ctx, rd, makePod("master", "0"))
	if err != nil || dec != nil || mSpec == nil || mSpec.Index != 0 || mSpec.Size != 3 || !mSpec.SurvivorHold || mSpec.WKey != "ml/pytorchjob/run" {
		t.Fatalf("unexpected master spec=%+v dec=%+v err=%v", mSpec, dec, err)
	}
	wSpec, dec, err := reg.Resolve(ctx, rd, makePod("worker", "1"))
	if err != nil || dec != nil || wSpec == nil || wSpec.Index != 2 {
		t.Fatalf("unexpected worker spec=%+v dec=%+v err=%v", wSpec, dec, err)
	}
	if mSpec.SpecFingerprint != wSpec.SpecFingerprint {
		t.Fatalf("expected identical template fingerprint across master and worker")
	}
	wantHosts := []string{"run-worker-1", "run-worker-1.ml", "run-worker-1.ml.svc", "run-worker-1.ml.svc.cluster.local"}
	if got := wSpec.Hostnames(2); !slices.Equal(got, wantHosts) {
		t.Fatalf("Hostnames(2)=%v, want %v", got, wantHosts)
	}
	// Elastic PyTorchJob is declined cleanly with Elastic=true.
	_ = unstructured.SetNestedMap(ptj.Object, map[string]interface{}{"rdzvBackend": "c10d"}, "spec", "elasticPolicy")
	eSpec, eDec, eErr := reg.Resolve(ctx, rd, makePod("master", "0"))
	if eErr != nil || eDec == nil || eSpec == nil || !eSpec.Elastic {
		t.Fatalf("expected elastic decline with Elastic=true, got spec=%+v dec=%+v err=%v", eSpec, eDec, eErr)
	}
	// RootState suspend + Succeeded.
	_ = unstructured.SetNestedField(ptj.Object, true, "spec", "runPolicy", "suspend")
	_ = unstructured.SetNestedSlice(ptj.Object, []interface{}{map[string]interface{}{"type": "Succeeded", "status": "True"}}, "status", "conditions")
	rs, err := PyTorchJobResolver{}.RootState(ctx, rd, mSpec)
	if err != nil || !rs.Exists || !rs.Suspended || !rs.Completed || rs.Failed {
		t.Fatalf("unexpected PyTorchJob RootState: %+v err=%v", rs, err)
	}
}

func TestLWSResolver(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistry()
	lws := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       "LeaderWorkerSet",
			"metadata": map[string]interface{}{
				"name":        "run",
				"namespace":   "ml",
				"uid":         "lws-uid-1",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(2),
				"leaderWorkerTemplate": map[string]interface{}{
					"size":           int64(3),
					"restartPolicy":  "RecreateGroupOnPodRestart",
					"workerTemplate": map[string]interface{}{"spec": map[string]interface{}{}},
				},
			},
		},
	}
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run",
			Namespace: "ml",
			UID:       "sts-leader",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1",
				Kind:       workload.KindLWS,
				Name:       "run",
				UID:        "lws-uid-1",
				Controller: ptr.To(true),
			}},
		},
	}
	workerSTS1 := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-1",
			Namespace: "ml",
			UID:       "sts-w1",
			Labels: map[string]string{
				workload.LabelLWSName:       "run",
				workload.LabelLWSGroupIndex: "1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       workload.KindPod,
				Name:       "run-1",
				UID:        "pod-leader-1",
				Controller: ptr.To(true),
			}},
		},
	}
	leader0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-0",
			Namespace: "ml",
			UID:       "pod-leader-0",
			Labels: map[string]string{
				workload.LabelLWSName:       "run",
				workload.LabelLWSGroupIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Name:       "run",
				UID:        "sts-leader",
				Controller: ptr.To(true),
			}},
		},
	}
	leader1 := leader0.DeepCopy()
	leader1.Name = "run-1"
	leader1.UID = "pod-leader-1"
	leader1.Labels[workload.LabelLWSGroupIndex] = "1"
	rd := &multiReader{
		pods: map[string]*corev1.Pod{"ml/run-0": leader0, "ml/run-1": leader1},
		stss: map[string]*appsv1.StatefulSet{"ml/run": leaderSTS, "ml/run-1": workerSTS1},
		lwss: map[string]*unstructured.Unstructured{"ml/run": lws},
	}
	worker12 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-1-2",
			Namespace: "ml",
			Labels: map[string]string{
				workload.LabelLWSName:        "run",
				workload.LabelLWSGroupIndex:  "1",
				workload.LabelLWSWorkerIndex: "2",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Name:       "run-1",
				UID:        "sts-w1",
				Controller: ptr.To(true),
			}},
		},
	}

	s0, dec, err := reg.Resolve(ctx, rd, leader0)
	if err != nil || dec != nil || s0 == nil {
		t.Fatalf("unexpected leader0 result: spec=%+v dec=%+v err=%v", s0, dec, err)
	}
	s1, dec, err := reg.Resolve(ctx, rd, leader1)
	if err != nil || dec != nil || s1 == nil {
		t.Fatalf("unexpected leader1 result: spec=%+v dec=%+v err=%v", s1, dec, err)
	}
	sw, dec, err := reg.Resolve(ctx, rd, worker12)
	if err != nil || dec != nil || sw == nil {
		t.Fatalf("unexpected worker12 result: spec=%+v dec=%+v err=%v", sw, dec, err)
	}
	if s0.ID == s1.ID || s1.ID != sw.ID || s1.ID != LWSGroupGangID("lws-uid-1", 1) {
		t.Fatalf("unexpected per-group IDs: g0=%s g1=%s w12=%s", s0.ID, s1.ID, sw.ID)
	}
	if s0.WKey == s1.WKey || s1.WKey != "ml/lws/run/group-1" {
		t.Fatalf("unexpected WKeys: g0=%q g1=%q", s0.WKey, s1.WKey)
	}
	if s1.SurvivorHold {
		t.Fatalf("expected SurvivorHold=false for RecreateGroupOnPodRestart")
	}
	if sw.Index != 2 || sw.Size != 3 || sw.RootUID != "lws-uid-1" {
		t.Fatalf("unexpected worker12 spec: %+v", sw)
	}
	wantLeaderHost := "run-1.run.ml.svc.cluster.local"
	wantWorkerHost := "run-1-2.run.ml.svc.cluster.local"
	if !slices.Contains(sw.Hostnames(0), wantLeaderHost) || !slices.Contains(sw.Hostnames(2), wantWorkerHost) {
		t.Fatalf("unexpected LWS hostnames: h0=%v h2=%v", sw.Hostnames(0), sw.Hostnames(2))
	}

	// Only explicit restartPolicy=None enables SurvivorHold; omitted (CRD default RecreateGroupOnPodRestart),
	// Default, RecreateGroupAfterStart, and unknown policies stay false.
	for _, tc := range []struct {
		policy string
		want   bool
	}{
		{policy: "", want: false},
		{policy: "Default", want: false},
		{policy: "RecreateGroupOnPodRestart", want: false},
		{policy: "RecreateGroupAfterStart", want: false},
		{policy: "FuturePolicy", want: false},
		{policy: "None", want: true},
	} {
		if tc.policy == "" {
			unstructured.RemoveNestedField(lws.Object, "spec", "leaderWorkerTemplate", "restartPolicy")
		} else {
			_ = unstructured.SetNestedField(lws.Object, tc.policy, "spec", "leaderWorkerTemplate", "restartPolicy")
		}
		got, dec, rErr := reg.Resolve(ctx, rd, leader1)
		if rErr != nil || dec != nil || got == nil || got.SurvivorHold != tc.want {
			t.Fatalf("restartPolicy=%q: got spec=%+v dec=%+v err=%v, want SurvivorHold=%v", tc.policy, got, dec, rErr, tc.want)
		}
	}

	// replicas=0 maps to Suspended (not Deleted) for Kueue suspend safety.
	_ = unstructured.SetNestedField(lws.Object, int64(0), "spec", "replicas")
	rs, err := LWSResolver{}.RootState(ctx, rd, s1)
	if err != nil || !rs.Exists || !rs.Suspended || rs.Deleted {
		t.Fatalf("expected Suspended and not Deleted on replicas=0, got %+v err=%v", rs, err)
	}

	// Non-opted-in LWS returns NonMember untouched.
	lws.SetAnnotations(nil)
	sOff, dOff, eOff := reg.Resolve(ctx, rd, leader0)
	if eOff != nil || sOff != nil || dOff == nil || !dOff.NonMember {
		t.Fatalf("expected NonMember for non-opted-in LWS, got spec=%v dec=%+v err=%v", sOff, dOff, eOff)
	}

	// Spoofed leader Pod UID on workerSTS must be declined as NonMember.
	lws.SetAnnotations(map[string]string{AnnMultiNode: "true"})
	badWorkerSTS := workerSTS1.DeepCopy()
	badWorkerSTS.OwnerReferences[0].UID = "pod-leader-wrong"
	rd.stss["ml/run-1"] = badWorkerSTS
	if sBad, dBad, eBad := reg.Resolve(ctx, rd, worker12); eBad != nil || sBad != nil || dBad == nil || !dBad.NonMember {
		t.Fatalf("expected NonMember on leader Pod UID mismatch, got spec=%v dec=%+v err=%v", sBad, dBad, eBad)
	}

	// Explicit LWS workload key must stay within MaxExplicitWKeyBytes after appending /group-<idx>.
	_ = unstructured.SetNestedField(lws.Object, int64(2), "spec", "replicas")
	exact512 := "ml/" + strings.Repeat("k", MaxExplicitWKeyBytes-len("ml/"))
	lws.SetAnnotations(map[string]string{AnnMultiNode: "true", workload.AnnotationWorkloadKey: exact512})
	if sLong, dLong, eLong := reg.Resolve(ctx, rd, leader1); eLong != nil || sLong != nil || dLong == nil || dLong.Reason != ReasonConfigConflict {
		t.Fatalf("expected 512-byte explicit LWS key to fail post-suffix cap, got spec=%+v dec=%+v err=%v", sLong, dLong, eLong)
	}
	suffix := "/group-1"
	fitKey := "ml/" + strings.Repeat("k", MaxExplicitWKeyBytes-len("ml/")-len(suffix))
	lws.SetAnnotations(map[string]string{AnnMultiNode: "true", workload.AnnotationWorkloadKey: fitKey})
	if sFit, dFit, eFit := reg.Resolve(ctx, rd, leader1); eFit != nil || dFit != nil || sFit == nil || len(sFit.WKey) != MaxExplicitWKeyBytes {
		t.Fatalf("expected explicit LWS key fitting 512 bytes with suffix to succeed, got spec=%+v dec=%+v err=%v", sFit, dFit, eFit)
	}
	lws.SetAnnotations(map[string]string{AnnMultiNode: "true", workload.AnnotationWorkloadKey: fitKey + suffix})
	if sSuf, dSuf, eSuf := reg.Resolve(ctx, rd, leader1); eSuf != nil || dSuf != nil || sSuf == nil || sSuf.WKey != fitKey+suffix {
		t.Fatalf("expected already-suffixed 512-byte explicit LWS key to succeed, got spec=%+v dec=%+v err=%v", sSuf, dSuf, eSuf)
	}
}

func TestResolveGangWKeyScopingAndPodAnnotationIgnored(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistry()

	// Cross-namespace, traversal, backslash, and empty-segment keys decline with ReasonConfigConflict.
	for _, bad := range []string{"other/job", "../escape", "ml\\job", "ml/", "ml//job", "ml/a/ ", "/leading"} {
		if _, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: bad}); err == nil {
			t.Fatalf("expected resolveGangWKey to reject %q", bad)
		}
	}
	if got, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: "ml/team/run-1"}); err != nil || got != "ml/team/run-1" {
		t.Fatalf("expected ml/team/run-1, got %q err=%v", got, err)
	}
	if got, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: "run-1"}); err != nil || got != "ml/run-1" {
		t.Fatalf("expected ml/run-1, got %q err=%v", got, err)
	}
	maxRest := strings.Repeat("k", MaxExplicitWKeyBytes-len("ml/"))
	if got, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: maxRest}); err != nil || len(got) != MaxExplicitWKeyBytes {
		t.Fatalf("expected %d-byte resolved explicit key accepted, got len=%d err=%v", MaxExplicitWKeyBytes, len(got), err)
	}
	if _, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: maxRest + "x"}); err == nil {
		t.Fatalf("expected resolved explicit key exceeding %d bytes rejected", MaxExplicitWKeyBytes)
	}
	if _, err := resolveGangWKey("ml", "ml/default", map[string]string{workload.AnnotationWorkloadKey: "ml/" + maxRest + "x"}); err == nil {
		t.Fatalf("expected namespaced explicit key exceeding %d bytes rejected", MaxExplicitWKeyBytes)
	}

	// IndexedJob declines cross-namespace workload-key and ignores pod-only override.
	comp := int32(2)
	mode := batchv1.IndexedCompletion
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ix",
			Namespace:   "ml",
			UID:         "ix-uid",
			Annotations: map[string]string{AnnMultiNode: "true", workload.AnnotationWorkloadKey: "victim/ix"},
		},
		Spec: batchv1.JobSpec{Parallelism: &comp, Completions: &comp, CompletionMode: &mode},
	}
	ixPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "ix-0",
			Namespace:   "ml",
			Annotations: map[string]string{jobCompletionIndexAnn: "0", workload.AnnotationWorkloadKey: "ml/pod-only"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: "ix", UID: "ix-uid", Controller: ptr.To(true),
			}},
		},
	}
	rd := &multiReader{jobs: map[string]*batchv1.Job{"ml/ix": job}}
	if spec, dec, err := reg.Resolve(ctx, rd, ixPod); err != nil || spec != nil || dec == nil || dec.Reason != ReasonConfigConflict {
		t.Fatalf("expected ReasonConfigConflict for cross-ns IndexedJob key, got spec=%v dec=%+v err=%v", spec, dec, err)
	}
	delete(job.Annotations, workload.AnnotationWorkloadKey)
	spec, dec, err := reg.Resolve(ctx, rd, ixPod)
	if err != nil || dec != nil || spec == nil || spec.WKey != "ml/ix" {
		t.Fatalf("expected pod-only workload-key ignored for IndexedJob, got spec=%+v dec=%+v err=%v", spec, dec, err)
	}

	// JobSet ignores pod-only workload-key and rejects cross-ns root workload-key.
	js, jsRD := makeJobSetFixtures("ml", "js-wk", "js-uid", []interface{}{
		makeReplicatedJob("worker", 1, 2, 2, "Indexed", map[string]interface{}{}, nil),
	}, "js-wk", nil)
	js.SetAnnotations(map[string]string{AnnMultiNode: "true"})
	jsRD.jobs["ml/js-wk-worker-0"] = &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name: "js-wk-worker-0", Namespace: "ml", UID: "cj-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: "js-wk", UID: "js-uid", Controller: ptr.To(true),
			}},
		},
	}
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "js-wk-worker-0-0", Namespace: "ml",
			Labels: map[string]string{
				workload.LabelJobSetName: "js-wk", workload.LabelReplicatedJobName: "worker", workload.LabelJobIndex: "0",
			},
			Annotations: map[string]string{jobCompletionIndexAnn: "0", workload.AnnotationWorkloadKey: "other/spoof"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: workload.KindJob, Name: "js-wk-worker-0", UID: "cj-uid", Controller: ptr.To(true),
			}},
		},
	}
	if s, d, e := reg.Resolve(ctx, jsRD, jsPod); e != nil || d != nil || s == nil || s.WKey != "ml/jobset/js-wk" {
		t.Fatalf("expected pod-only workload-key ignored for JobSet, got spec=%+v dec=%+v err=%v", s, d, e)
	}
	js.SetAnnotations(map[string]string{AnnMultiNode: "true", workload.AnnotationWorkloadKey: "other/spoof"})
	if s, d, e := reg.Resolve(ctx, jsRD, jsPod); e != nil || s != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected ReasonConfigConflict for cross-ns JobSet key, got spec=%v dec=%+v err=%v", s, d, e)
	}

	// PyTorchJob ignores pod-only workload-key and declines missing replica-type label.
	ptj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       workload.KindPyTorchJob,
			"metadata": map[string]interface{}{
				"name": "pt", "namespace": "ml", "uid": "pt-uid",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"pytorchReplicaSpecs": map[string]interface{}{
					"Master": map[string]interface{}{"replicas": int64(1), "template": map[string]interface{}{"spec": map[string]interface{}{}}},
					"Worker": map[string]interface{}{"replicas": int64(1), "template": map[string]interface{}{"spec": map[string]interface{}{}}},
				},
			},
		},
	}
	ptRD := &multiReader{ptjs: map[string]*unstructured.Unstructured{"ml/pt": ptj}}
	ptPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pt-master-0", Namespace: "ml",
			Labels:      map[string]string{workload.LabelPyTorchJobName: "pt"},
			Annotations: map[string]string{workload.AnnotationWorkloadKey: "other/spoof"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "kubeflow.org/v1", Kind: workload.KindPyTorchJob, Name: "pt", UID: "pt-uid", Controller: ptr.To(true),
			}},
		},
	}
	if s, d, e := reg.Resolve(ctx, ptRD, ptPod); e != nil || s != nil || d == nil {
		t.Fatalf("expected decline when PyTorchJob replica-type label is missing, got spec=%+v dec=%+v err=%v", s, d, e)
	}
	ptPod.Labels[workload.LabelPyTorchReplicaType] = "master"
	if s, d, e := reg.Resolve(ctx, ptRD, ptPod); e != nil || d != nil || s == nil || s.WKey != "ml/pytorchjob/pt" {
		t.Fatalf("expected pod-only workload-key ignored for PyTorchJob, got spec=%+v dec=%+v err=%v", s, d, e)
	}

	// LWS ignores pod-only workload-key.
	lws := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata": map[string]interface{}{
				"name": "lw", "namespace": "ml", "uid": "lw-uid",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]interface{}{
					"size": int64(2), "workerTemplate": map[string]interface{}{"spec": map[string]interface{}{}},
				},
			},
		},
	}
	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lw", Namespace: "ml", UID: "lw-sts",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "lw", UID: "lw-uid", Controller: ptr.To(true),
			}},
		},
	}
	lwsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lw-0", Namespace: "ml",
			Labels:      map[string]string{workload.LabelLWSName: "lw", workload.LabelLWSGroupIndex: "0"},
			Annotations: map[string]string{workload.AnnotationWorkloadKey: "other/spoof"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "lw", UID: "lw-sts", Controller: ptr.To(true),
			}},
		},
	}
	lwsRD := &multiReader{
		stss: map[string]*appsv1.StatefulSet{"ml/lw": lwsSTS},
		lwss: map[string]*unstructured.Unstructured{"ml/lw": lws},
	}
	if s, d, e := reg.Resolve(ctx, lwsRD, lwsPod); e != nil || d != nil || s == nil || s.WKey != "ml/lws/lw/group-0" {
		t.Fatalf("expected pod-only workload-key ignored for LWS, got spec=%+v dec=%+v err=%v", s, d, e)
	}
}

func TestJobSetRootOptInExcludesTransitiveCompletePrereqs(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistry()
	js, rd := makeJobSetFixtures("ml", "train-init", "js-init-uid", []interface{}{
		makeReplicatedJob("fetch", 1, 1, 1, "Indexed", map[string]interface{}{}, nil),
		makeReplicatedJob("prep", 1, 1, 1, "Indexed", map[string]interface{}{}, []interface{}{
			map[string]interface{}{"name": "fetch", "status": "Complete"},
		}),
		makeReplicatedJob("node", 1, 2, 2, "Indexed", map[string]interface{}{}, []interface{}{
			map[string]interface{}{"name": "prep", "status": "Complete"},
		}),
	}, "train-init", nil)
	js.SetAnnotations(map[string]string{AnnMultiNode: "true"})
	for _, rj := range []string{"fetch", "prep", "node"} {
		jName := "train-init-" + rj + "-0"
		rd.jobs["ml/"+jName] = &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: jName, Namespace: "ml", UID: types.UID("uid-" + rj),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: workload.KindJobSet, Name: "train-init", UID: "js-init-uid", Controller: ptr.To(true),
				}},
			},
		}
	}
	mkPod := func(rj string) *corev1.Pod {
		jName := "train-init-" + rj + "-0"
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: jName + "-0", Namespace: "ml",
				Labels: map[string]string{
					workload.LabelJobSetName: "train-init", workload.LabelReplicatedJobName: rj, workload.LabelJobIndex: "0",
				},
				Annotations: map[string]string{jobCompletionIndexAnn: "0"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: workload.KindJob, Name: jName, UID: types.UID("uid-" + rj), Controller: ptr.To(true),
				}},
			},
		}
	}
	if opted := JobSetOptedInReplicatedJobs(js, nil); len(opted) != 1 || !opted["node"] {
		t.Fatalf("expected only node opted in, got %v", opted)
	}
	for _, initRJ := range []string{"fetch", "prep"} {
		if s, d, e := reg.Resolve(ctx, rd, mkPod(initRJ)); e != nil || s != nil || d == nil || !d.NonMember {
			t.Fatalf("expected %s to be NonMember, got spec=%v dec=%+v err=%v", initRJ, s, d, e)
		}
	}
	sNode, dNode, eNode := reg.Resolve(ctx, rd, mkPod("node"))
	if eNode != nil || dNode != nil || sNode == nil || sNode.Size != 2 {
		t.Fatalf("expected node enrolled with size 2, got spec=%+v dec=%+v err=%v", sNode, dNode, eNode)
	}

	// Explicit multi-node=true on a Complete prerequisite declines with ReasonConfigConflict.
	jsConflict, rdConflict := makeJobSetFixtures("ml", "train-init", "js-init-uid", []interface{}{
		makeReplicatedJob("prep", 1, 1, 1, "Indexed", map[string]interface{}{AnnMultiNode: "true"}, nil),
		makeReplicatedJob("node", 1, 2, 2, "Indexed", map[string]interface{}{AnnMultiNode: "true"}, []interface{}{
			map[string]interface{}{"name": "prep", "status": "Complete"},
		}),
	}, "train-init", nil)
	rdConflict.jobs = rd.jobs
	if opted := JobSetOptedInReplicatedJobs(jsConflict, nil); opted != nil {
		t.Fatalf("expected nil opted map when Complete prereq explicitly opts in, got %v", opted)
	}
	if s, d, e := reg.Resolve(ctx, rdConflict, mkPod("node")); e != nil || s != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected ReasonConfigConflict for explicit prereq opt-in, got spec=%v dec=%+v err=%v", s, d, e)
	}
}

func TestResolversRootStateCompletedVsFailed(t *testing.T) {
	ctx := context.Background()
	condTrue := func(typ string) []interface{} {
		return []interface{}{map[string]interface{}{"type": typ, "status": "True"}}
	}
	mkObj := func(apiVersion, kind, name, uid string, status map[string]interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": apiVersion,
			"kind":       kind,
			"metadata":   map[string]interface{}{"name": name, "namespace": "ml", "uid": uid},
			"spec":       map[string]interface{}{},
			"status":     status,
		}}
	}
	check := func(t *testing.T, label string, rs RootState, err error, wantCompleted, wantFailed bool) {
		t.Helper()
		if err != nil || !rs.Exists || rs.Completed != wantCompleted || rs.Failed != wantFailed {
			t.Fatalf("%s: got %+v err=%v, want Exists=true Completed=%v Failed=%v", label, rs, err, wantCompleted, wantFailed)
		}
	}

	// JobSet
	for _, tc := range []struct {
		name          string
		status        map[string]interface{}
		wantCompleted bool
		wantFailed    bool
	}{
		{"term_completed", map[string]interface{}{"terminalState": "Completed"}, true, false},
		{"cond_completed", map[string]interface{}{"conditions": condTrue("Completed")}, true, false},
		{"term_failed", map[string]interface{}{"terminalState": "Failed"}, false, true},
		{"cond_failed", map[string]interface{}{"conditions": condTrue("Failed")}, false, true},
		{"running", map[string]interface{}{}, false, false},
	} {
		rd := &multiReader{jss: map[string]*unstructured.Unstructured{"ml/js": mkObj("jobset.x-k8s.io/v1alpha2", workload.KindJobSet, "js", "u-js", tc.status)}}
		rs, err := JobSetResolver{}.RootState(ctx, rd, &Spec{ID: "u-js", Namespace: "ml", RootKind: workload.KindJobSet, RootName: "js"})
		check(t, "JobSet/"+tc.name, rs, err, tc.wantCompleted, tc.wantFailed)
	}

	// PyTorchJob
	for _, tc := range []struct {
		name          string
		status        map[string]interface{}
		wantCompleted bool
		wantFailed    bool
	}{
		{"succeeded", map[string]interface{}{"conditions": condTrue("Succeeded")}, true, false},
		{"failed", map[string]interface{}{"conditions": condTrue("Failed")}, false, true},
		{"running", map[string]interface{}{"conditions": condTrue("Running")}, false, false},
	} {
		rd := &multiReader{ptjs: map[string]*unstructured.Unstructured{"ml/pt": mkObj("kubeflow.org/v1", workload.KindPyTorchJob, "pt", "u-pt", tc.status)}}
		rs, err := PyTorchJobResolver{}.RootState(ctx, rd, &Spec{ID: "u-pt", Namespace: "ml", RootKind: workload.KindPyTorchJob, RootName: "pt"})
		check(t, "PyTorchJob/"+tc.name, rs, err, tc.wantCompleted, tc.wantFailed)
	}

	// TrainJob
	for _, tc := range []struct {
		name          string
		status        map[string]interface{}
		wantCompleted bool
		wantFailed    bool
	}{
		{"complete", map[string]interface{}{"conditions": condTrue("Complete")}, true, false},
		{"completed", map[string]interface{}{"conditions": condTrue("Completed")}, true, false},
		{"failed", map[string]interface{}{"conditions": condTrue("Failed")}, false, true},
		{"running", map[string]interface{}{}, false, false},
	} {
		rd := &multiReader{tjs: map[string]*unstructured.Unstructured{"ml/tj": mkObj("trainer.kubeflow.org/v1alpha1", workload.KindTrainJob, "tj", "u-tj", tc.status)}}
		rs, err := TrainJobResolver{}.RootState(ctx, rd, &Spec{ID: "u-tj", Namespace: "ml", RootKind: workload.KindTrainJob, RootName: "tj"})
		check(t, "TrainJob/"+tc.name, rs, err, tc.wantCompleted, tc.wantFailed)
	}

	// IndexedJob
	for _, tc := range []struct {
		name          string
		status        batchv1.JobStatus
		wantCompleted bool
		wantFailed    bool
	}{
		{"succeeded_count", batchv1.JobStatus{Succeeded: 2}, true, false},
		{"cond_complete", batchv1.JobStatus{Conditions: []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}}, true, false},
		{"cond_failed", batchv1.JobStatus{Failed: 2, Conditions: []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}}, false, true},
		{"transient_pod_fail", batchv1.JobStatus{Failed: 1}, false, false},
	} {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "ij", Namespace: "ml", UID: "u-ij"},
			Spec:       batchv1.JobSpec{Completions: ptr.To(int32(2)), Parallelism: ptr.To(int32(2)), CompletionMode: ptr.To(batchv1.IndexedCompletion)},
			Status:     tc.status,
		}
		rd := &multiReader{jobs: map[string]*batchv1.Job{"ml/ij": job}}
		rs, err := IndexedJobResolver{}.RootState(ctx, rd, &Spec{ID: "u-ij", Namespace: "ml", RootKind: workload.KindJob, RootName: "ij"})
		check(t, "IndexedJob/"+tc.name, rs, err, tc.wantCompleted, tc.wantFailed)
	}

	// RayJob
	for _, tc := range []struct {
		name          string
		deployStatus  string
		jobStatus     string
		wantCompleted bool
		wantFailed    bool
	}{
		{"complete_succeeded", "Complete", "SUCCEEDED", true, false},
		{"complete_failed", "Complete", "FAILED", false, true},
		{"complete_stopped", "Complete", "STOPPED", false, true},
		{"deploy_failed", "Failed", "", false, true},
		{"retrying_failed", "Retrying", "FAILED", false, false},
		{"running_failed", "Running", "FAILED", false, false},
		{"running", "Running", "RUNNING", false, false},
	} {
		rd := &multiReader{rjs: map[string]*unstructured.Unstructured{"ml/rj": mkObj("ray.io/v1", workload.KindRayJob, "rj", "u-rj", map[string]interface{}{
			"jobDeploymentStatus": tc.deployStatus,
			"jobStatus":           tc.jobStatus,
		})}}
		rs, err := RayJobResolver{}.RootState(ctx, rd, &Spec{ID: "u-rj", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "rj"})
		check(t, "RayJob/"+tc.name, rs, err, tc.wantCompleted, tc.wantFailed)
	}

	// RayCluster and LWS never report Completed or Failed.
	rcRD := &multiReader{rcs: map[string]*unstructured.Unstructured{"ml/rc": mkObj("ray.io/v1", workload.KindRayCluster, "rc", "u-rc", map[string]interface{}{"state": "failed", "conditions": condTrue("Failed")})}}
	rcRS, rcErr := RayClusterResolver{}.RootState(ctx, rcRD, &Spec{ID: "u-rc", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "rc"})
	check(t, "RayCluster", rcRS, rcErr, false, false)

	g0 := 0
	lwsRD := &multiReader{lwss: map[string]*unstructured.Unstructured{"ml/lws": mkObj("leaderworkerset.x-k8s.io/v1", workload.KindLWS, "lws", "u-lws", map[string]interface{}{"conditions": condTrue("Failed")})}}
	lwsRS, lwsErr := LWSResolver{}.RootState(ctx, lwsRD, &Spec{ID: LWSGroupGangID("u-lws", 0), RootUID: "u-lws", GroupIndex: &g0, Namespace: "ml", RootKind: workload.KindLWS, RootName: "lws"})
	check(t, "LWS", lwsRS, lwsErr, false, false)
}
