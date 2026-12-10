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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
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

func TestCapacityAdvisorNonBlockingColdAndStaleRefresh(t *testing.T) {
	var adviceCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("example-gcp-project"))
		case "/computeMetadata/v1/instance/attributes/cluster-location":
			_, _ = w.Write([]byte("us-central1"))
		case "/compute/beta/projects/example-gcp-project/regions/us-central1/advice/capacity":
			adviceCalls.Add(1)
			time.Sleep(250 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"recommendations": []map[string]interface{}{
					{
						"scores":          map[string]interface{}{"obtainability": 0.92, "uptimeScore": 0.85},
						"estimatedUptime": "28800s",
						"shards":          []map[string]interface{}{{"zone": "zones/us-central1-c"}},
					},
					{
						"scores":          map[string]interface{}{"obtainability": 0.78, "uptimeScore": 0.70},
						"estimatedUptime": "7200s",
						"shards":          []map[string]interface{}{{"zone": "zones/us-central1-a"}},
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
				"cloud.google.com/compute-class": "hibernaut-spot-a100",
			},
			Containers: []corev1.Container{
				{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	// 1. Cold cache burst from 10 concurrent admission calls returns nil immediately without blocking
	// on the 250ms GCE REST call, and deduplicates the background refresh into 1 HTTP request.
	startCold := time.Now()
	var burstWG sync.WaitGroup
	for i := 0; i < 10; i++ {
		burstWG.Add(1)
		go func() {
			defer burstWG.Done()
			terms := ca.PreferredZoneTermsForPodNonBlocking(pod)
			require.Nil(t, terms)
		}()
	}
	burstWG.Wait()
	require.Less(t, time.Since(startCold), 100*time.Millisecond, "cold admission lookup must not block on GCE REST")

	ca.bgWG.Wait()
	require.Equal(t, int32(1), adviceCalls.Load(), "concurrent cold misses must collapse into 1 background refresh")

	// 2. Warm cache hit returns scored zone terms immediately with zero upstream HTTP calls.
	startWarm := time.Now()
	warmTerms := ca.PreferredZoneTermsForPodNonBlocking(pod)
	require.Less(t, time.Since(startWarm), 50*time.Millisecond)
	require.Len(t, warmTerms, 2)
	require.Equal(t, int32(92), warmTerms[0].Weight)
	require.Equal(t, []string{"us-central1-c"}, warmTerms[0].Preference.MatchExpressions[0].Values)
	require.Equal(t, int32(1), adviceCalls.Load())

	// 3. Expired cache entry returns stale terms immediately without blocking and refreshes in background.
	ca.mu.Lock()
	for k, e := range ca.cache {
		e.expiresAt = time.Now().Add(-1 * time.Minute)
		ca.cache[k] = e
	}
	ca.mu.Unlock()

	startStale := time.Now()
	staleTerms := ca.PreferredZoneTermsForPodNonBlocking(pod)
	require.Less(t, time.Since(startStale), 100*time.Millisecond, "stale cache refresh must not block admission")
	require.Len(t, staleTerms, 2)
	require.Equal(t, []string{"us-central1-c"}, staleTerms[0].Preference.MatchExpressions[0].Values)

	ca.bgWG.Wait()
	require.Equal(t, int32(2), adviceCalls.Load(), "stale cache hit must trigger 1 background refresh")
}

func TestCapacityAdvisorNonBlockingCustomPureFlexRefreshAndNilPod(t *testing.T) {
	ctx := context.Background()
	var ccGets atomic.Int32
	var adviceModelsMu sync.Mutex
	var adviceModels []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("example-gcp-project"))
		case "/computeMetadata/v1/instance/attributes/cluster-location":
			_, _ = w.Write([]byte("us-central1"))
		case "/compute/beta/projects/example-gcp-project/regions/us-central1/advice/capacity":
			var body struct {
				InstanceProperties struct {
					Scheduling struct {
						ProvisioningModel string `json:"provisioningModel"`
					} `json:"scheduling"`
				} `json:"instanceProperties"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			adviceModelsMu.Lock()
			adviceModels = append(adviceModels, body.InstanceProperties.Scheduling.ProvisioningModel)
			adviceModelsMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"recommendations": []map[string]interface{}{
					{
						"scores":          map[string]interface{}{"obtainability": 0.89, "uptimeScore": 0.90},
						"estimatedUptime": "28800s",
						"shards":          []map[string]interface{}{{"zone": "zones/us-central1-b"}},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	makeFlexCC := func(machineType string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "cloud.google.com/v1",
				"kind":       "ComputeClass",
				"metadata":   map[string]interface{}{"name": "custom-pure-flex-pool"},
				"spec": map[string]interface{}{
					"priorities": []interface{}{
						map[string]interface{}{
							"machineType": machineType,
							"spot":        false,
							"flexStart":   map[string]interface{}{"enabled": true},
							"gpu":         map[string]interface{}{"type": "nvidia-h100-80gb", "count": int64(8)},
						},
					},
				},
			},
		}
	}

	dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), makeFlexCC("a3-highgpu-8g"))
	dynClient.PrependReactor("get", "computeclasses", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ccGets.Add(1)
		return false, nil, nil
	})

	ca := NewCapacityAdvisor(true, func(_ context.Context) (string, error) {
		return "test-token", nil
	}, logr.Discard())
	ca.computeBaseURL = srv.URL
	ca.metadataURL = srv.URL
	ca.SetDynamicClient(dynClient)

	// Nil pod must return nil cleanly without panicking.
	require.Nil(t, ca.PreferredZoneTermsForPodNonBlocking(nil))

	// Pod references a custom pure-Flex ComputeClass without the hibernaut-flex-start- prefix
	// or explicit gke-provisioning=flex-start label, so explicitFlex is false and ccCache key is ":8:false".
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class": "custom-pure-flex-pool",
			},
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
					},
				},
			}},
		},
	}

	// 1. Cold lookup populates "custom-pure-flex-pool:8:false" with flexStart=true and FLEX_START advice.
	require.Nil(t, ca.PreferredZoneTermsForPodNonBlocking(pod))
	ca.bgWG.Wait()
	require.Equal(t, int32(1), ccGets.Load())

	falseKey := "custom-pure-flex-pool:8:false"
	trueKey := "custom-pure-flex-pool:8:true"
	ca.mu.Lock()
	entry1, ok1 := ca.ccCache[falseKey]
	_, hasTrue1 := ca.ccCache[trueKey]
	ca.mu.Unlock()
	require.True(t, ok1)
	require.False(t, hasTrue1)
	require.True(t, entry1.flexStart)
	require.Equal(t, []string{"a3-highgpu-8g"}, entry1.machineTypes)

	// 2. Update the ComputeClass machineType and expire the ":false" entry.
	// Refresh MUST rewrite the ":false" key (not ":true") so the updated machineType is observed
	// and subsequent warm admissions do not re-trigger background refreshes forever.
	_, err := dynClient.Resource(computeClassGVR).Update(ctx, makeFlexCC("a3-ultragpu-8g"), metav1.UpdateOptions{})
	require.NoError(t, err)

	ca.mu.Lock()
	expired := ca.ccCache[falseKey]
	expired.expiresAt = time.Now().Add(-1 * time.Minute)
	ca.ccCache[falseKey] = expired
	ca.mu.Unlock()

	staleTerms := ca.PreferredZoneTermsForPodNonBlocking(pod)
	require.Len(t, staleTerms, 1)
	ca.bgWG.Wait()
	require.Equal(t, int32(2), ccGets.Load())

	ca.mu.Lock()
	entry2, ok2 := ca.ccCache[falseKey]
	_, hasTrue2 := ca.ccCache[trueKey]
	ca.mu.Unlock()
	require.True(t, ok2)
	require.False(t, hasTrue2, "refresh must update the original :false cache key, not orphan it by writing :true")
	require.True(t, time.Now().Before(entry2.expiresAt), "refreshed :false cache entry must have a fresh TTL")
	require.True(t, entry2.flexStart)
	require.Equal(t, []string{"a3-ultragpu-8g"}, entry2.machineTypes)

	// 3. Subsequent warm admissions hit the refreshed ":false" entry with zero extra ComputeClass GETs.
	for i := 0; i < 3; i++ {
		warmTerms := ca.PreferredZoneTermsForPodNonBlocking(pod)
		require.Len(t, warmTerms, 1)
		require.Equal(t, []string{"us-central1-b"}, warmTerms[0].Preference.MatchExpressions[0].Values)
	}
	ca.bgWG.Wait()
	require.Equal(t, int32(2), ccGets.Load(), "warm admissions after refresh must not trigger a refresh storm")

	adviceModelsMu.Lock()
	defer adviceModelsMu.Unlock()
	require.NotEmpty(t, adviceModels)
	for _, m := range adviceModels {
		require.Equal(t, "DWS_FLEX_START", m)
	}
}

func TestCapacityAdvisorZeroGPUNoOp(t *testing.T) {
	ctx := context.Background()
	var httpCalls atomic.Int32
	var tokenCalls atomic.Int32
	var ccGets atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpCalls.Add(1)
		http.Error(w, "unexpected GCE capacity advisor call for 0-GPU Pod", http.StatusInternalServerError)
	}))
	defer srv.Close()

	cpuCC := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata":   map[string]interface{}{"name": "hibernaut-spot-cpu"},
			"spec": map[string]interface{}{
				"priorities": []interface{}{
					map[string]interface{}{"machineType": "n2d-standard-16", "spot": true},
				},
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), cpuCC)
	dynClient.PrependReactor("get", "computeclasses", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		ccGets.Add(1)
		return false, nil, nil
	})

	ca := NewCapacityAdvisor(true, func(_ context.Context) (string, error) {
		tokenCalls.Add(1)
		return "should-not-be-called", nil
	}, logr.Discard())
	ca.computeBaseURL = srv.URL
	ca.metadataURL = srv.URL
	ca.SetDynamicClient(dynClient)

	zeroGPUPods := []*corev1.Pod{
		{
			Spec: corev1.PodSpec{
				NodeSelector: map[string]string{
					"node.kubernetes.io/instance-type": "n2d-standard-16",
				},
				Containers: []corev1.Container{{
					Name: "worker",
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
					},
				}},
			},
		},
		{
			Spec: corev1.PodSpec{
				NodeSelector: map[string]string{
					"cloud.google.com/compute-class": "hibernaut-spot-cpu",
				},
				Containers: []corev1.Container{{
					Name: "worker",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("0")},
					},
				}},
			},
		},
		{
			Spec: corev1.PodSpec{
				NodeSelector: map[string]string{
					"cloud.google.com/compute-class":   "hibernaut-spot-l4",
					"cloud.google.com/gke-accelerator": "nvidia-l4",
				},
				Containers: []corev1.Container{{Name: "worker"}},
			},
		},
	}

	for i, pod := range zeroGPUPods {
		require.Nil(t, inferMachineTypesForPod(pod), "case %d: inferMachineTypesForPod", i)
		require.Nil(t, ca.resolveMachineTypesForPod(ctx, pod), "case %d: resolveMachineTypesForPod", i)
		require.Nil(t, ca.PreferredZoneTermsForPod(ctx, pod), "case %d: PreferredZoneTermsForPod", i)
		require.Nil(t, ca.PreferredZoneTermsForPodNonBlocking(pod), "case %d: PreferredZoneTermsForPodNonBlocking", i)
	}
	ca.bgWG.Wait()

	require.Equal(t, int32(0), httpCalls.Load(), "0-GPU Pods must never invoke GCE Capacity Advisor or metadata HTTP calls")
	require.Equal(t, int32(0), tokenCalls.Load(), "0-GPU Pods must never request OAuth tokens for Capacity Advisor")
	require.Equal(t, int32(0), ccGets.Load(), "0-GPU Pods must never query ComputeClass objects from Capacity Advisor")
}
