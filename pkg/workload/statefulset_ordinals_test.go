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
	"math"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStatefulSetStartOrdinalAndRange(t *testing.T) {
	i32 := func(v int32) *int32 { return &v }

	if got := StatefulSetStartOrdinal(nil); got != 0 {
		t.Fatalf("StatefulSetStartOrdinal(nil) = %d, want 0", got)
	}
	if StatefulSetOrdinalInRange(nil, 0) {
		t.Fatal("StatefulSetOrdinalInRange(nil, 0) = true, want false")
	}

	defaultSTS := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "web"}}
	if got := StatefulSetStartOrdinal(defaultSTS); got != 0 {
		t.Fatalf("default start = %d, want 0", got)
	}
	if !StatefulSetOrdinalInRange(defaultSTS, 0) || StatefulSetOrdinalInRange(defaultSTS, 1) || StatefulSetOrdinalInRange(defaultSTS, -1) {
		t.Fatal("default StatefulSet should accept only ordinal 0")
	}

	negSTS := &appsv1.StatefulSet{
		Spec: appsv1.StatefulSetSpec{
			Replicas: i32(2),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: -5},
		},
	}
	if got := StatefulSetStartOrdinal(negSTS); got != 0 {
		t.Fatalf("negative start clamped = %d, want 0", got)
	}

	offsetSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "web"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: i32(2),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 3},
		},
	}
	if got := StatefulSetStartOrdinal(offsetSTS); got != 3 {
		t.Fatalf("offset start = %d, want 3", got)
	}
	for _, tc := range []struct {
		ord  int
		want bool
	}{
		{-1, false},
		{0, false},
		{2, false},
		{3, true},
		{4, true},
		{5, false},
	} {
		if got := StatefulSetOrdinalInRange(offsetSTS, tc.ord); got != tc.want {
			t.Errorf("StatefulSetOrdinalInRange(start=3, reps=2, ord=%d) = %v, want %v", tc.ord, got, tc.want)
		}
	}

	zeroSTS := &appsv1.StatefulSet{
		Spec: appsv1.StatefulSetSpec{
			Replicas: i32(0),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 3},
		},
	}
	if StatefulSetOrdinalInRange(zeroSTS, 3) || StatefulSetOrdinalInRange(zeroSTS, 0) {
		t.Fatal("zero-replica StatefulSet must not contain any ordinal")
	}

	// Ensure start + replicas does not wrap int32.
	highSTS := &appsv1.StatefulSet{
		Spec: appsv1.StatefulSetSpec{
			Replicas: i32(4),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: math.MaxInt32 - 1},
		},
	}
	if !StatefulSetOrdinalInRange(highSTS, math.MaxInt32) {
		t.Fatal("expected math.MaxInt32 in range for start=MaxInt32-1, reps=4")
	}
	if StatefulSetOrdinalInRange(highSTS, math.MaxInt32-2) {
		t.Fatal("expected math.MaxInt32-2 out of range")
	}

	// Absolute ordinal naming stays aligned with ResolvePodTarget.
	ctrl := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ml",
			Name:      "web-3",
			Labels: map[string]string{
				LabelAllowStatefulSet:   "true",
				LabelStatefulSetPodName: "web-3",
				LabelAppsPodIndex:       "3",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               KindStatefulSet,
				Name:               "web",
				UID:                "uid-web",
				Controller:         &ctrl,
				BlockOwnerDeletion: &ctrl,
			}},
		},
	}
	tgt, ok := ResolvePodTarget(pod)
	if !ok || tgt.HibernautName != "sts-web-3" || tgt.ReplicaKey != "web-3" || !tgt.FixedPodIdentity {
		t.Fatalf("ResolvePodTarget(web-3) = (%+v, %v), want sts-web-3", tgt, ok)
	}
}
