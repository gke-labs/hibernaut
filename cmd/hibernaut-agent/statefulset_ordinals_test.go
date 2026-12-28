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

package main

import (
	"context"
	"fmt"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestStatefulSetOrdinalsStartAndKueueEvictedCapture(t *testing.T) {
	t.Setenv("STORAGE_PROVIDER", "s3")
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = "http://127.0.0.1:1"
	defer func() { gceMetadataBaseURL = origMeta }()

	ctx := context.Background()
	now := metav1.Now()

	makeFixtures := func(start, replicas int32, ord int, stsAnns map[string]string, kueueEvicted bool, smAnns map[string]string, conds []corev1.PodCondition) (*appsv1.StatefulSet, *corev1.Pod, *unstructured.Unstructured) {
		podName := fmt.Sprintf("web-%d", ord)
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   "ml",
				Name:        "web",
				UID:         "uid-web",
				Annotations: stsAnns,
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To(replicas),
				Ordinals: &appsv1.StatefulSetOrdinals{Start: start},
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:         "ml",
				Name:              podName,
				UID:               "uid-pod",
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled:            "true",
					workload.LabelAllowStatefulSet:   "true",
					workload.LabelStatefulSetPodName: podName,
					workload.LabelAppsPodIndex:       fmt.Sprintf("%d", ord),
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               workload.KindStatefulSet,
					Name:               "web",
					UID:                "uid-web",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "example.com/trainer:v1"}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: conds,
			},
		}
		metaMap := map[string]interface{}{
			"name":      workload.FixedPodMigrationName(workload.KindStatefulSet, podName),
			"namespace": "ml",
		}
		if len(smAnns) > 0 {
			am := make(map[string]interface{}, len(smAnns))
			for k, v := range smAnns {
				am[k] = v
			}
			metaMap["annotations"] = am
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   metaMap,
				"spec": map[string]interface{}{
					"workloadKind": workload.KindStatefulSet,
					"workloadName": "web",
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"kueueEvicted": kueueEvicted,
				},
			},
		}
		return sts, pod, sm
	}

	// In-range ordinals [3, 5) are NOT treated as scaled down.
	for _, ord := range []int{3, 4} {
		sts, pod, sm := makeFixtures(3, 2, ord, nil, true, nil, nil)
		a := newAgentForDeployTest([]runtime.Object{sts, pod}, sm)
		intent := a.classifyCaptureIntent(ctx, pod, "")
		if !intent.shouldCapture || intent.postPhase != "Suspended" {
			t.Fatalf("in-range ord=%d intent = %+v, want shouldCapture=true Suspended", ord, intent)
		}
		if a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
			t.Fatalf("in-range ord=%d should not report scaled-down/suspended when replicas=2 start=3", ord)
		}
	}

	// Out-of-range ordinals (below start=3 or >= start+replicas=5) skip capture unless opted in.
	for _, ord := range []int{0, 2, 5} {
		sts, pod, sm := makeFixtures(3, 2, ord, nil, false, nil, nil)
		a := newAgentForDeployTest([]runtime.Object{sts, pod}, sm)
		if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
			t.Fatalf("out-of-range ord=%d without checkpoint-on-scale-down should skip, got %+v", ord, intent)
		}
		if !a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
			t.Fatalf("out-of-range ord=%d should report suspended/scaled-down", ord)
		}
	}

	// Out-of-range ordinal with checkpoint-on-scale-down=true captures as Suspended.
	sts, pod, sm := makeFixtures(3, 2, 5, map[string]string{"hibernaut.gke.io/checkpoint-on-scale-down": "true"}, false, nil, nil)
	a := newAgentForDeployTest([]runtime.Object{sts, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); !intent.shouldCapture || intent.postPhase != "Suspended" {
		t.Fatalf("out-of-range ord=5 with checkpoint-on-scale-down intent = %+v, want Suspended", intent)
	}

	// replicas=0 without Kueue eviction skips capture.
	sts, pod, sm = makeFixtures(3, 0, 3, nil, false, nil, nil)
	a = newAgentForDeployTest([]runtime.Object{sts, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("replicas=0 plain scale-down should skip, got %+v", intent)
	}

	// replicas=0 with Kueue eviction (status.kueueEvicted, annotation, or TerminationTarget) captures as Suspended.
	for _, tc := range []struct {
		name         string
		kueueEvicted bool
		smAnns       map[string]string
		conds        []corev1.PodCondition
	}{
		{name: "status_kueue_evicted", kueueEvicted: true},
		{name: "annotation_kueue_preempted", smAnns: map[string]string{workload.AnnotationKueuePreempted: "true"}},
		{name: "termination_target_condition", conds: []corev1.PodCondition{{Type: "TerminationTarget", Status: corev1.ConditionTrue}}},
	} {
		t.Run("reps0_"+tc.name, func(t *testing.T) {
			sts, pod, sm := makeFixtures(3, 0, 3, nil, tc.kueueEvicted, tc.smAnns, tc.conds)
			a := newAgentForDeployTest([]runtime.Object{sts, pod}, sm)
			intent := a.classifyCaptureIntent(ctx, pod, "")
			if !intent.shouldCapture || !intent.isKueueSuspend || intent.postPhase != "Suspended" {
				t.Fatalf("intent = %+v, want shouldCapture=true isKueueSuspend=true Suspended", intent)
			}
		})
	}
}
