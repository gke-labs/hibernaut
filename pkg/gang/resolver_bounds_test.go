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

package gang

import (
	"context"
	"math"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestRayResolverIgnoresPodWorkloadKeyAndSupports508ByteKey(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistryWithRay()

	// Pod-only workload-key annotation (including a pass-1-stamped member key) is ignored.
	rc := makeValidRayCluster("default", "rc", "rc-uid-1")
	reader := rayTestReader{rcs: map[string]*unstructured.Unstructured{"default/rc": rc}}
	headPod := makeRayMemberPod("default", "rc", "rc-uid-1", "head", workload.RayHeadGroupName)
	headPod.Annotations[workload.AnnotationWorkloadKey] = "default/pod-only-override/headgroup-0"

	spec, dec, err := reg.Resolve(ctx, reader, headPod)
	if err != nil || dec != nil || spec == nil {
		t.Fatalf("expected Ray resolve to succeed, got spec=%v dec=%+v err=%v", spec, dec, err)
	}
	if spec.WKey != "default/raycluster/rc" {
		t.Fatalf("expected default WKey %q, got %q", "default/raycluster/rc", spec.WKey)
	}
	if spec.HasExplicitWKey() {
		t.Fatal("expected HasExplicitWKey() == false for Pod-only workload-key annotation")
	}

	// 508-byte resolved explicit key on root still resolves when Pod carries a 520-byte stamped member key.
	rootKey := "default/" + strings.Repeat("k", 500)
	if len(rootKey) != 508 {
		t.Fatalf("unexpected rootKey len %d", len(rootKey))
	}
	rcLong := makeValidRayCluster("default", "rc-long", "rc-uid-2")
	anns := rcLong.GetAnnotations()
	anns[workload.AnnotationWorkloadKey] = rootKey
	rcLong.SetAnnotations(anns)
	readerLong := rayTestReader{rcs: map[string]*unstructured.Unstructured{"default/rc-long": rcLong}}
	longPod := makeRayMemberPod("default", "rc-long", "rc-uid-2", "head", workload.RayHeadGroupName)
	longPod.Annotations[workload.AnnotationWorkloadKey] = rootKey + "/headgroup-0" // 520 bytes (> 512)
	longSpec, longDec, longErr := reg.Resolve(ctx, readerLong, longPod)
	if longErr != nil || longDec != nil || longSpec == nil {
		t.Fatalf("expected 508-byte root key to resolve despite 520-byte stamped pod annotation, got dec=%+v err=%v", longDec, longErr)
	}
	if longSpec.WKey != rootKey || !longSpec.HasExplicitWKey() {
		t.Fatalf("unexpected longSpec WKey=%q explicit=%v", longSpec.WKey, longSpec.HasExplicitWKey())
	}

	// Label-only member key is preserved in per-slot metadata without making WKey explicit.
	rcLbl := makeValidRayCluster("default", "rc-lbl", "rc-uid-3")
	if err := unstructured.SetNestedField(rcLbl.Object, "head-lbl-key", "spec", "headGroupSpec", "template", "metadata", "labels", workload.LabelWorkloadKey); err != nil {
		t.Fatal(err)
	}
	readerLbl := rayTestReader{rcs: map[string]*unstructured.Unstructured{"default/rc-lbl": rcLbl}}
	lblPod := makeRayMemberPod("default", "rc-lbl", "rc-uid-3", "head", workload.RayHeadGroupName)
	lblSpec, lblDec, lblErr := reg.Resolve(ctx, readerLbl, lblPod)
	if lblErr != nil || lblDec != nil || lblSpec == nil {
		t.Fatalf("expected label-only Ray resolve, got dec=%+v err=%v", lblDec, lblErr)
	}
	if lblSpec.HasExplicitWKey() {
		t.Fatal("label-only workload-key must not make gang WKey explicit")
	}
	hLbls, _ := lblSpec.MemberTemplateMetadata(0)
	wLbls, _ := lblSpec.MemberTemplateMetadata(1)
	if hLbls[workload.LabelWorkloadKey] != "head-lbl-key" || wLbls[workload.LabelWorkloadKey] != "" {
		t.Fatalf("expected per-slot template labels, got head=%v worker=%v", hLbls, wLbls)
	}
}

func TestRayPartialOptInDeclinedAndZeroWorkerUntouched(t *testing.T) {
	ctx := context.Background()
	reg := NewDefaultRegistryWithRay()

	setGroupOptIn := func(s map[string]interface{}, head bool, workers bool) {
		hMeta := s["headGroupSpec"].(map[string]interface{})["template"].(map[string]interface{})["metadata"].(map[string]interface{})
		hAnns := map[string]interface{}{}
		if head {
			hAnns[AnnMultiNode] = "true"
		}
		hMeta["annotations"] = hAnns
		for _, raw := range s["workerGroupSpecs"].([]interface{}) {
			wMeta := raw.(map[string]interface{})["template"].(map[string]interface{})["metadata"].(map[string]interface{})
			wAnns := map[string]interface{}{}
			if workers {
				wAnns[AnnMultiNode] = "true"
			}
			wMeta["annotations"] = wAnns
		}
	}

	// Head-only opt-in on standalone RayCluster and embedded RayJob, both arrival orders.
	for _, embedded := range []bool{false, true} {
		for _, headFirst := range []bool{true, false} {
			s := makeValidRayClusterSpec()
			setGroupOptIn(s, true, false)
			rc := &unstructured.Unstructured{Object: map[string]interface{}{
				"apiVersion": "ray.io/v1",
				"kind":       workload.KindRayCluster,
				"metadata": map[string]interface{}{
					"name":      "rc-part",
					"namespace": "ml",
					"uid":       "rc-part-uid",
				},
				"spec": s,
			}}
			reader := rayTestReader{rcs: map[string]*unstructured.Unstructured{"ml/rc-part": rc}}
			if embedded {
				rc.SetOwnerReferences([]metav1.OwnerReference{{
					APIVersion:         "ray.io/v1",
					Kind:               workload.KindRayJob,
					Name:               "rj-part",
					UID:                "rj-part-uid",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}})
				rjSpec := makeValidRayClusterSpec()
				setGroupOptIn(rjSpec, true, false)
				rj := &unstructured.Unstructured{Object: map[string]interface{}{
					"apiVersion": "ray.io/v1",
					"kind":       workload.KindRayJob,
					"metadata": map[string]interface{}{
						"name":      "rj-part",
						"namespace": "ml",
						"uid":       "rj-part-uid",
						"labels":    map[string]interface{}{workload.LabelKueueQueueName: "q"},
					},
					"spec": map[string]interface{}{
						"submissionMode": "K8sJobMode",
						"rayClusterSpec": rjSpec,
					},
				}}
				reader.rjs = map[string]*unstructured.Unstructured{"ml/rj-part": rj}
				if l, d := InspectRayJob(rj, "hibernaut.gke.io/enabled"); l != nil || d == nil || d.Reason != ReasonConfigConflict {
					t.Fatalf("embedded=%v: expected InspectRayJob conflict, got l=%v d=%+v", embedded, l, d)
				}
			} else {
				if l, d := InspectRayCluster(rc, "hibernaut.gke.io/enabled"); l != nil || d == nil || d.Reason != ReasonConfigConflict {
					t.Fatalf("expected InspectRayCluster conflict, got l=%v d=%+v", l, d)
				}
			}

			headPod := makeRayMemberPod("ml", "rc-part", "rc-part-uid", "head", workload.RayHeadGroupName)
			headPod.Annotations[AnnMultiNode] = "true"
			workerPod := makeRayMemberPod("ml", "rc-part", "rc-part-uid", "worker", "zeta")
			order := []*corev1.Pod{headPod, workerPod}
			if !headFirst {
				order = []*corev1.Pod{workerPod, headPod}
			}
			for _, p := range order {
				sp, dec, err := reg.Resolve(ctx, reader, p)
				if err != nil || sp != nil || dec == nil || dec.Reason != ReasonConfigConflict {
					t.Fatalf("embedded=%v headFirst=%v pod=%s: expected ReasonConfigConflict, got sp=%v dec=%+v err=%v",
						embedded, headFirst, p.Labels[workload.LabelRayNodeType], sp, dec, err)
				}
			}
		}
	}

	// Worker-only opt-in is also declined; all-groups opt-in without root annotation succeeds.
	sWorkerOnly := makeValidRayClusterSpec()
	setGroupOptIn(sWorkerOnly, false, true)
	if l, d := InspectRayClusterSpec(sWorkerOnly, "wo", nil, nil, "hibernaut.gke.io/enabled", true); l != nil || d == nil || d.Reason != ReasonConfigConflict {
		t.Fatalf("expected worker-only opt-in conflict, got l=%v d=%+v", l, d)
	}
	sAll := makeValidRayClusterSpec()
	setGroupOptIn(sAll, true, true)
	if l, d := InspectRayClusterSpec(sAll, "all", nil, nil, "hibernaut.gke.io/enabled", true); d != nil || l == nil {
		t.Fatalf("expected all-group opt-in accepted, got l=%v d=%+v", l, d)
	}

	// 0-worker RayCluster remains untouched as a non-gang size=1 workload.
	sZero := makeValidRayClusterSpec()
	sZero["workerGroupSpecs"] = []interface{}{}
	rcZero := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata":   map[string]interface{}{"name": "rc-zero", "namespace": "ml", "uid": "rc-zero-uid"},
		"spec":       sZero,
	}}
	if l, d := InspectZeroWorkerRayCluster(rcZero, "hibernaut.gke.io/enabled"); d != nil || l == nil || l.Size != 1 {
		t.Fatalf("expected 0-worker RayCluster accepted, got l=%v d=%+v", l, d)
	}
}

func TestGangSizeCapsOverflowSafe(t *testing.T) {
	makeJS := func(replicas, completions int64) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       workload.KindJobSet,
			"metadata": map[string]interface{}{
				"name":        "js",
				"namespace":   "default",
				"uid":         "js-uid",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "workers",
						"replicas": replicas,
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"completionMode": "Indexed",
								"parallelism":    completions,
								"completions":    completions,
								"template": map[string]interface{}{
									"spec": map[string]interface{}{
										"containers": []interface{}{map[string]interface{}{"name": "c", "image": "img"}},
									},
								},
							},
						},
					},
				},
			},
		}}
	}
	jsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "js-workers-0-0",
			Namespace: "default",
			Labels: map[string]string{
				workload.LabelJobSetName:        "js",
				workload.LabelReplicatedJobName: "workers",
				workload.LabelJobIndex:          "0",
				jobCompletionIndexAnn:           "0",
			},
		},
	}

	if got := JobSetOptedInReplicatedJobs(makeJS(1, 254), nil); !got["workers"] {
		t.Fatalf("expected JobSet size 254 opted in, got %v", got)
	}
	if sp, dec, err := resolveJobSetGraph(makeJS(1, 254), "js-workers-0", workload.KindJobSet, "js", types.UID("js-uid"), nil, nil, "default/jobset/js", jsPod); err != nil || dec != nil || sp == nil || sp.Size != 254 {
		t.Fatalf("expected JobSet size 254 resolved, got sp=%v dec=%+v err=%v", sp, dec, err)
	}
	for _, tc := range []struct {
		rep, comp int64
	}{
		{1, 255},
		{255, 1},
		{100, 3},
		{10000, 10000},
		{math.MaxInt64, math.MaxInt64},
	} {
		js := makeJS(tc.rep, tc.comp)
		if got := JobSetOptedInReplicatedJobs(js, nil); len(got) != 0 {
			t.Fatalf("JobSet(%d,%d): expected nil opted-in, got %v", tc.rep, tc.comp, got)
		}
		sp, dec, err := resolveJobSetGraph(js, "js-workers-0", workload.KindJobSet, "js", types.UID("js-uid"), nil, nil, "default/jobset/js", jsPod)
		if err != nil || sp != nil || dec == nil || dec.Reason != ReasonOptInDeclined {
			t.Fatalf("JobSet(%d,%d): expected ReasonOptInDeclined, got sp=%v dec=%+v err=%v", tc.rep, tc.comp, sp, dec, err)
		}
	}

	// JobSetHasIndependentTasksConflict detects root/TrainJob conflict.
	jsConf := makeJS(1, 2)
	if ok, rjName := JobSetHasIndependentTasksConflict(jsConf, map[string]string{AnnIndependentTasks: "true"}); !ok || rjName != "workers" {
		t.Fatalf("expected conflict on workers, got ok=%v rj=%q", ok, rjName)
	}
	if ok, _ := JobSetHasIndependentTasksConflict(jsConf, nil); ok {
		t.Fatal("expected no conflict without independent-tasks")
	}

	// PyTorchJob: 1+253=254 ok, 1+254=255 rejected, 1+MaxInt64 rejected without overflow.
	makePTJ := func(master, worker int64) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kubeflow.org/v1",
			"kind":       workload.KindPyTorchJob,
			"metadata": map[string]interface{}{
				"name":        "ptj",
				"namespace":   "default",
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"pytorchReplicaSpecs": map[string]interface{}{
					"Master": map[string]interface{}{"replicas": master},
					"Worker": map[string]interface{}{"replicas": worker},
				},
			},
		}}
	}
	if !IsMultiNodeOptedInPyTorchJob(makePTJ(1, 253)) {
		t.Fatal("expected PyTorchJob 1+253=254 opted in")
	}
	if IsMultiNodeOptedInPyTorchJob(makePTJ(1, 254)) {
		t.Fatal("expected PyTorchJob 1+254=255 rejected")
	}
	if IsMultiNodeOptedInPyTorchJob(makePTJ(1, math.MaxInt64)) {
		t.Fatal("expected PyTorchJob 1+MaxInt64 rejected without overflow")
	}

	// LWS: 254 ok, 255 and MaxInt64 rejected in both IsMultiNodeOptedInLWS and LWSWorkerMigrationGroup.
	makeLWS := func(size int64) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata": map[string]interface{}{
				"name":        "lws",
				"namespace":   "default",
				"labels":      map[string]interface{}{"hibernaut.gke.io/enabled": "true"},
				"annotations": map[string]interface{}{AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]interface{}{
					"size":           size,
					"workerTemplate": map[string]interface{}{"spec": map[string]interface{}{}},
				},
			},
		}}
	}
	sm253 := workload.FixedPodMigrationName(workload.KindStatefulSet, "lws-0-253")
	if !IsMultiNodeOptedInLWS(makeLWS(254)) {
		t.Fatal("expected LWS size 254 opted in")
	}
	if g, inRep, ok := LWSWorkerMigrationGroup(makeLWS(254), "lws-0", sm253, "hibernaut.gke.io/enabled"); !ok || !inRep || g != 0 {
		t.Fatalf("expected LWSWorkerMigrationGroup valid for size 254, got g=%d inRep=%v ok=%v", g, inRep, ok)
	}
	for _, sz := range []int64{255, math.MaxInt64} {
		if IsMultiNodeOptedInLWS(makeLWS(sz)) {
			t.Fatalf("expected LWS size %d rejected", sz)
		}
		if _, _, ok := LWSWorkerMigrationGroup(makeLWS(sz), "lws-0", sm253, "hibernaut.gke.io/enabled"); ok {
			t.Fatalf("expected LWSWorkerMigrationGroup rejected for size %d", sz)
		}
	}

	// Ray: huge replicas saturates without overflow and keeps layout for caller clamping.
	raySpec := makeValidRayClusterSpec()
	raySpec["workerGroupSpecs"].([]interface{})[0].(map[string]interface{})["replicas"] = int64(math.MaxInt64)
	layout, dec := InspectRayClusterSpec(raySpec, "huge", map[string]string{AnnMultiNode: "true"}, nil, "hibernaut.gke.io/enabled", true)
	if dec != nil || layout == nil || layout.Size != math.MaxInt {
		t.Fatalf("expected saturated Ray layout, got layout=%+v dec=%+v", layout, dec)
	}
	idFn := RayMemberIdentityFunc(workload.KindRayCluster, "huge", layout.Groups)
	if name, _ := idFn(10); name == "" {
		t.Fatal("expected RayMemberIdentityFunc to resolve slot 10 without overflow")
	}
}
