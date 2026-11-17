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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func TestCapacityAdvisorRecommendZonesAndPreferredTerms(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("example-gcp-project"))
		case "/computeMetadata/v1/instance/attributes/cluster-location":
			_, _ = w.Write([]byte("us-central1-a"))
		case "/compute/beta/projects/example-gcp-project/regions/us-central1/advice/capacity":
			require.Equal(t, http.MethodPost, r.Method)
			require.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"recommendations": []map[string]interface{}{
					{
						"scores":          map[string]interface{}{"obtainability": 0.91, "uptimeScore": 0.70},
						"estimatedUptime": "3600s",
						"shards":          []map[string]interface{}{{"zone": "https://www.googleapis.com/compute/beta/projects/example-gcp-project/zones/us-central1-a"}},
					},
					{
						"scores":          map[string]interface{}{"obtainability": 0.91, "uptimeScore": 0.88},
						"estimatedUptime": "28800s",
						"shards":          []map[string]interface{}{{"zone": "https://www.googleapis.com/compute/beta/projects/example-gcp-project/zones/us-central1-c"}},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ca := NewCapacityAdvisor(true, func(_ context.Context) (string, error) {
		return "test-token", nil
	}, logr.Discard())
	ca.computeBaseURL = srv.URL
	ca.metadataURL = srv.URL

	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class": "hibernaut-spot-l4",
			},
			Containers: []corev1.Container{
				{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
						},
					},
				},
			},
		},
	}

	terms := ca.PreferredZoneTermsForPod(context.Background(), pod)
	require.Len(t, terms, 2)
	require.Equal(t, int32(91), terms[0].Weight)
	require.Equal(t, []string{"us-central1-c"}, terms[0].Preference.MatchExpressions[0].Values)
	require.Equal(t, int32(91), terms[1].Weight)
	require.Equal(t, []string{"us-central1-a"}, terms[1].Preference.MatchExpressions[0].Values)
}

func TestCapacityAdvisorModernSKUsAndDynamicComputeClass(t *testing.T) {
	ctx := context.Background()
	ca := NewCapacityAdvisor(true, nil, logr.Discard())

	// G4 RTX PRO 6000, A3 Ultra H200, and A4 B200 mappings.
	require.Equal(t, []string{"g4-standard-192"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-rtx-pro-6000"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")}},
			}},
		},
	}))
	require.Equal(t, []string{"a3-ultragpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-h200"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))
	require.Equal(t, []string{"a4-highgpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-b200"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))

	// Custom user-named ComputeClass resolved dynamically from cloud.google.com/v1 ComputeClass CR.
	cc := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata": map[string]interface{}{
				"name": "customer-custom-spot-cc",
			},
			"spec": map[string]interface{}{
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "a3-megagpu-8g",
						"spot":        true,
					},
					map[string]interface{}{
						"machineFamily": "g4",
						"gpu": map[string]interface{}{
							"type":  "nvidia-rtx-pro-6000",
							"count": int64(8),
						},
					},
				},
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), cc)
	ca.SetDynamicClient(dynClient)

	got := ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "customer-custom-spot-cc"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	})
	require.Equal(t, []string{"a3-megagpu-8g", "g4-standard-384"}, got)

	// Wave 3: A3 Mega H100 (nvidia-h100-mega-80gb), A2 Mega A100 16g, and DWS Flex-Start ComputeClasses (spot: false).
	require.Equal(t, []string{"a3-megagpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-h100-mega"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))
	require.Equal(t, []string{"a3-megagpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-h100-mega-80gb"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))
	require.Equal(t, []string{"a2-megagpu-16g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-spot-a100-mega"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("16")}},
			}},
		},
	}))
	require.Equal(t, []string{"a3-highgpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "hibernaut-flex-start-h100"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))

	flexOnlyCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata": map[string]interface{}{
				"name": "custom-dws-flex-start-cc",
			},
			"spec": map[string]interface{}{
				"priorities": []interface{}{
					map[string]interface{}{
						"machineType": "a3-highgpu-8g",
						"spot":        false,
						"flexStart": map[string]interface{}{
							"enabled": true,
						},
						"gpu": map[string]interface{}{
							"type":  "nvidia-h100-80gb",
							"count": int64(8),
						},
					},
				},
			},
		},
	}
	ca.SetDynamicClient(dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), flexOnlyCC))
	require.Equal(t, []string{"a3-highgpu-8g"}, ca.resolveMachineTypesForPod(ctx, &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{"cloud.google.com/compute-class": "custom-dws-flex-start-cc"},
			Containers: []corev1.Container{{
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
			}},
		},
	}))
}
