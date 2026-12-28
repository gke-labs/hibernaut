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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestComputeTemplateHashV2(t *testing.T) {
	if _, err := ComputeTemplateHashV2(nil); err == nil {
		t.Fatal("expected error for nil PodTemplateSpec")
	}
	base := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"app":                "svc",
				LabelPodTemplateHash: "5f7d9c8b4",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:  "app",
				Image: "example.com/svc:v1",
				Env:   []corev1.EnvVar{{Name: "A", Value: "1<2&3"}},
			}},
		},
	}
	h1, err := ComputeTemplateHashV2(base)
	if err != nil {
		t.Fatalf("ComputeTemplateHashV2: %v", err)
	}
	if !IsValidTemplateHashV2(h1) {
		t.Fatalf("invalid hash format: %q", h1)
	}
	if base.Labels[LabelPodTemplateHash] != "5f7d9c8b4" {
		t.Fatal("ComputeTemplateHashV2 must not mutate caller template")
	}

	// Different native pod-template-hash (simulating K8s minor-version drift) yields identical digest.
	drifted := base.DeepCopy()
	drifted.Labels[LabelPodTemplateHash] = "9a8b7c6d5"
	h2, err := ComputeTemplateHashV2(drifted)
	if err != nil || h2 != h1 {
		t.Fatalf("expected identical hash across pod-template-hash drift: h1=%s h2=%s err=%v", h1, h2, err)
	}

	// Only pod-template-hash label matches nil Labels.
	onlyHash := base.DeepCopy()
	onlyHash.Labels = map[string]string{LabelPodTemplateHash: "abc123"}
	nilLabels := base.DeepCopy()
	nilLabels.Labels = nil
	ho, _ := ComputeTemplateHashV2(onlyHash)
	hn, _ := ComputeTemplateHashV2(nilLabels)
	if ho != hn {
		t.Fatalf("expected empty-after-strip labels to match nil labels: %s vs %s", ho, hn)
	}

	// Fields stripped by informer slimming (such as TopologySpreadConstraints) must change the hash.
	withTSC := base.DeepCopy()
	withTSC.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
		MaxSkew:           1,
		TopologyKey:       "topology.kubernetes.io/zone",
		WhenUnsatisfiable: corev1.DoNotSchedule,
	}}
	h3, err := ComputeTemplateHashV2(withTSC)
	if err != nil || h3 == h1 {
		t.Fatalf("expected TopologySpreadConstraints change to alter hash: %s vs %s", h1, h3)
	}

	for _, bad := range []string{"", "th1-" + h1[4:], h1[:43], h1 + "0", "th2-ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ"} {
		if IsValidTemplateHashV2(bad) {
			t.Errorf("expected IsValidTemplateHashV2(%q) == false", bad)
		}
	}
}
